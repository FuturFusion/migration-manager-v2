package source

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi"
	"github.com/vmware/govmomi/find"
	"github.com/vmware/govmomi/simulator"
	"github.com/vmware/govmomi/vim25"
	"github.com/vmware/govmomi/vim25/mo"
	"github.com/vmware/govmomi/vim25/types"

	"github.com/FuturFusion/migration-manager/internal/properties"
	"github.com/FuturFusion/migration-manager/internal/util"
	"github.com/FuturFusion/migration-manager/shared/api"
)

func TestVMPropertyDumpCopyRedactsSecrets(t *testing.T) {
	const details = "distroName='Ubuntu' architecture='X86' bitness='64'"
	const annotation = "retained annotation"
	secrets := []string{
		"canary-guestinfo",
		"canary-other-option",
		"canary-lowercase-lookalike",
		"canary-vapp-value",
		"canary-vapp-default",
		"canary-vapp-ovf",
	}

	var typedNil *types.OptionValue
	vApp := &types.VmConfigInfo{
		Property: []types.VAppPropertyInfo{
			{Value: secrets[3], DefaultValue: secrets[4]},
			{},
		},
		OvfSection: []types.VAppOvfSectionInfo{
			{Contents: secrets[5]},
			{},
		},
	}

	vm := mo.VirtualMachine{
		Config: &types.VirtualMachineConfigInfo{
			Annotation: annotation,
			ExtraConfig: []types.BaseOptionValue{
				nil,
				typedNil,
				&types.OptionValue{Key: "guestinfo.password", Value: secrets[0]},
				&types.OptionValue{Key: "other.key", Value: secrets[1]},
				&types.OptionValue{Key: "guestinfo.detailed.data", Value: secrets[2]},
				&types.OptionValue{Key: "guestInfo.detailed.data", Value: details},
			},
			VAppConfig: vApp,
		},
	}

	before, err := json.Marshal(vm)
	require.NoError(t, err)

	sanitized := vmPropertyDumpCopy(vm)
	require.NotSame(t, vm.Config, sanitized.Config)
	require.Len(t, sanitized.Config.ExtraConfig, 4)
	data, err := json.Marshal(sanitized)
	require.NoError(t, err)
	for _, secret := range secrets {
		require.NotContains(t, string(data), secret)
	}

	for _, kept := range []string{
		details,
		annotation,
		"guestinfo.password",
		"other.key",
		"guestinfo.detailed.data",
		"guestInfo.detailed.data",
	} {
		require.Contains(t, string(data), kept)
	}

	sanitizedVApp := sanitized.Config.VAppConfig.GetVmConfigInfo()
	require.NotSame(t, vApp, sanitizedVApp)
	require.Equal(t, "[redacted]", sanitizedVApp.Property[0].Value)
	require.Equal(t, "[redacted]", sanitizedVApp.Property[0].DefaultValue)
	require.Empty(t, sanitizedVApp.Property[1].Value)
	require.Empty(t, sanitizedVApp.Property[1].DefaultValue)
	for _, section := range sanitizedVApp.OvfSection {
		require.Equal(t, "[redacted]", section.Contents)
	}

	after, err := json.Marshal(vm)
	require.NoError(t, err)
	require.Equal(t, before, after, "the inventory object must remain unchanged")
}

func TestVMPropertyDumpCopyNilConfig(t *testing.T) {
	vm := vmPropertyDumpCopy(mo.VirtualMachine{})
	require.Nil(t, vm.Config)
	require.NoError(t, writeVMPropertyDump(filepath.Join(t.TempDir(), "nil.json"), vm))
}

func TestWriteVMPropertyDumpPermissions(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows does not implement POSIX file permission bits")
	}

	for _, tt := range []struct {
		name     string
		existing bool
	}{
		{"new", false},
		{"existing", true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "vm.json")
			if tt.existing {
				require.NoError(t, os.WriteFile(path, []byte("old-content"), 0o600))
				require.NoError(t, os.Chmod(path, 0o644))
			}

			vm := mo.VirtualMachine{
				Config: &types.VirtualMachineConfigInfo{Annotation: "new-content"},
			}

			require.NoError(t, writeVMPropertyDump(path, vm))
			info, err := os.Stat(path)
			require.NoError(t, err)
			require.Equal(t, os.FileMode(0o600), info.Mode().Perm())
			data, err := os.ReadFile(path)
			require.NoError(t, err)
			require.True(t, json.Valid(data))
			require.Contains(t, string(data), "new-content")
			require.NotContains(t, string(data), "old-content")
		})
	}
}

func TestWriteVMPropertyDumpReplacesOpenFile(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows does not replace a file that is open")
	}

	path := filepath.Join(t.TempDir(), "vm.json")
	require.NoError(t, os.WriteFile(path, []byte("old-content"), 0o600))
	require.NoError(t, os.Chmod(path, 0o644))

	// A reader that opened the old world-readable dump does not see the new content.
	old, err := os.Open(path)
	require.NoError(t, err)
	defer func() { _ = old.Close() }()

	vm := mo.VirtualMachine{Config: &types.VirtualMachineConfigInfo{Annotation: "new-content"}}
	require.NoError(t, writeVMPropertyDump(path, vm))

	oldData, err := io.ReadAll(old)
	require.NoError(t, err)
	require.Equal(t, "old-content", string(oldData))

	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Contains(t, string(data), "new-content")
	info, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), info.Mode().Perm())

	// No temporary file stays behind.
	entries, err := os.ReadDir(filepath.Dir(path))
	require.NoError(t, err)
	require.Len(t, entries, 1)
}

func TestDumpWritesPrivateSanitizedFiles(t *testing.T) {
	t.Setenv("MIGRATION_MANAGER_DIR", t.TempDir())
	require.NoError(t, os.MkdirAll(util.CachePath(), 0o755))

	simulator.Test(func(ctx context.Context, c *vim25.Client) {
		vms, err := find.NewFinder(c).VirtualMachineList(ctx, "/...")
		require.NoError(t, err)
		require.NotEmpty(t, vms)

		task, err := vms[0].Reconfigure(ctx, types.VirtualMachineConfigSpec{ExtraConfig: []types.BaseOptionValue{&types.OptionValue{Key: "guestinfo.userdata", Value: "canary-dump-secret"}}})
		require.NoError(t, err)
		require.NoError(t, task.Wait(ctx))

		s := &InternalVMwareSource{}
		s.Name = "src"
		s.SyncTimeout = api.AsDuration(time.Minute)
		s.govmomiClient = &govmomi.Client{Client: c}
		require.NoError(t, s.Dump(ctx))

		dumpDir := util.CachePath("src_dump")
		info, err := os.Stat(dumpDir)
		require.NoError(t, err)
		require.Equal(t, os.FileMode(0o700), info.Mode().Perm())

		entries, err := os.ReadDir(dumpDir)
		require.NoError(t, err)
		require.Len(t, entries, len(vms))
		found := false
		for _, e := range entries {
			info, err := e.Info()
			require.NoError(t, err)
			require.Equal(t, os.FileMode(0o600), info.Mode().Perm(), e.Name())

			b, err := os.ReadFile(filepath.Join(dumpDir, e.Name()))
			require.NoError(t, err)
			require.NotContains(t, string(b), "canary-dump-secret")
			found = found || strings.Contains(string(b), `"guestinfo.userdata"`)
		}

		// The key name of the redacted option stays in the dump.
		require.True(t, found)
	})
}

func TestVMPropertyDumpCopyOtherFields(t *testing.T) {
	vm := mo.VirtualMachine{
		Config: &types.VirtualMachineConfigInfo{
			ExtraConfig: []types.BaseOptionValue{
				(*types.HostInternetScsiHbaParamValue)(nil),
				&types.OptionValue{Key: "other.number", Value: extraConfigCanary("canary-non-string")},
				&types.OptionValue{Key: "guestInfo.detailed.data.extra", Value: "canary-prefix-lookalike"},
			},
			VAppConfig: (*types.VAppConfigInfo)(nil),
		},
	}

	vm.ConfigIssue = []types.BaseEvent{&types.VmReconfiguredEvent{ConfigSpec: types.VirtualMachineConfigSpec{
		ExtraConfig: []types.BaseOptionValue{&types.OptionValue{Key: "guestinfo.userdata", Value: "canary-config-issue"}},
	}}}

	vm.CustomValue = []types.BaseCustomFieldValue{&types.CustomFieldStringValue{CustomFieldValue: types.CustomFieldValue{Key: 1}, Value: "custom-value-kept"}}

	var sanitized mo.VirtualMachine
	require.NotPanics(t, func() { sanitized = vmPropertyDumpCopy(vm) })
	require.NotNil(t, vm.ConfigIssue)

	data, err := json.Marshal(sanitized)
	require.NoError(t, err)
	for _, canary := range []string{"canary-non-string", "canary-prefix-lookalike", "canary-config-issue"} {
		require.NotContains(t, string(data), canary)
	}

	require.Contains(t, string(data), "custom-value-kept")
	require.Contains(t, string(data), "guestInfo.detailed.data.extra")

	// A VM without configuration also loses its configuration issue events.
	sanitized = vmPropertyDumpCopy(mo.VirtualMachine{ManagedEntity: mo.ManagedEntity{ConfigIssue: vm.ConfigIssue}})
	require.Nil(t, sanitized.ConfigIssue)
}

func TestGetVMErrorDumpIsPrivateAndSanitized(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows does not implement POSIX file permission bits")
	}

	t.Setenv("MIGRATION_MANAGER_DIR", t.TempDir())
	require.NoError(t, os.MkdirAll(util.CachePath(), 0o755))
	require.NoError(t, properties.InitDefinitions())

	simulator.Test(func(ctx context.Context, c *vim25.Client) {
		vms, err := find.NewFinder(c).VirtualMachineList(ctx, "/...")
		require.NoError(t, err)
		require.NotEmpty(t, vms)
		vm := vms[0]

		// A non-string OS report makes the property extraction fail, so getVM writes its error dump.
		task, err := vm.Reconfigure(ctx, types.VirtualMachineConfigSpec{ExtraConfig: []types.BaseOptionValue{
			&types.OptionValue{Key: "guestInfo.detailed.data", Value: int32(5)},
			&types.OptionValue{Key: "guestinfo.userdata", Value: "canary-error-dump"},
		}})
		require.NoError(t, err)
		require.NoError(t, task.Wait(ctx))

		s := &InternalVMwareSource{}
		s.Name = "src"
		s.SourceType = api.SOURCETYPE_VMWARE
		s.version = "8.0"
		s.SyncTimeout = api.AsDuration(time.Minute)
		s.govmomiClient = &govmomi.Client{Client: c}

		inst, warningType, err := s.getVM(ctx, vm, nil, map[string]string{}, map[string]string{})
		require.Error(t, err)
		require.Nil(t, inst)
		require.Equal(t, api.InstanceImportFailed, warningType)

		fileName := filepath.Join(util.CachePath(), strings.ReplaceAll(vm.InventoryPath, "/", "_"))
		info, err := os.Stat(fileName)
		require.NoError(t, err)
		require.Equal(t, os.FileMode(0o600), info.Mode().Perm())

		data, err := os.ReadFile(fileName)
		require.NoError(t, err)
		require.NotContains(t, string(data), "canary-error-dump")
		require.Contains(t, string(data), "guestinfo.userdata")
	})
}
