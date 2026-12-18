package worker

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	internalUtil "github.com/FuturFusion/migration-manager/internal/util"
)

// lvmReport builds an LVSOutput from JSON rows, as lvs and pvs print them.
func lvmReport(t *testing.T, kind string, rows string) LVSOutput {
	t.Helper()
	var out LVSOutput
	require.NoError(t, json.Unmarshal([]byte(`{"report":[{"`+kind+`":`+rows+`}]}`), &out))
	return out
}

// admissionDisks returns an lsblk report with the boot disk sda (two partitions), a second imported disk sdb, and the
// worker disk vda.
func admissionDisks() internalUtil.LSBLKOutput {
	return internalUtil.LSBLKOutput{BlockDevices: []internalUtil.LSBLKFields{
		{Name: "sda", Path: "/dev/sda", Serial: "incus_root", Children: []internalUtil.LSBLKFields{
			{Name: "sda1", Path: "/dev/sda1", PKName: "sda", PartN: 1},
			{Name: "sda2", Path: "/dev/sda2", PKName: "sda", PartN: 2},
		}},
		{Name: "sdb", Path: "/dev/sdb", Serial: "incus_disk1"},
		{Name: "vda", Path: "/dev/vda", Serial: "worker", Children: []internalUtil.LSBLKFields{
			{Name: "vda1", Path: "/dev/vda1", PKName: "vda", PartN: 1},
		}},
	}}
}

func TestAdmitStorage(t *testing.T) {
	sys := newFakeSys(t)
	sys.disk("sda", "0", "sda1", "sda2")
	sys.disk("sdb", "0")
	sys.disk("vda", "0", "vda1")
	identityResolve(t)
	scope := PostImportScope{Mode: PostImportWritesOriginals, Disks: []string{"/dev/sda", "/dev/sdb"}}
	lvs := lvmReport(t, "lv", `[{"vg_name":"guest","vg_uuid":"g","lv_name":"root"},{"vg_name":"data","vg_uuid":"d","lv_name":"var"},{"vg_name":"worker","vg_uuid":"w","lv_name":"x"}]`)

	t.Run("admitted, excluded and whole-disk PVs", func(t *testing.T) {
		pvs := lvmReport(t, "pv", `[{"vg_name":"guest","vg_uuid":"g","pv_name":"/dev/sda2"},{"vg_name":"data","vg_uuid":"d","pv_name":"/dev/sda1"},{"vg_name":"data","vg_uuid":"d","pv_name":"/dev/sdb"},{"vg_name":"worker","vg_uuid":"w","pv_name":"/dev/vda1"},{"vg_name":"","vg_uuid":"","pv_name":"/dev/vda"}]`)
		a, err := admitStorage(scope, admissionDisks(), lvs, pvs)
		require.NoError(t, err)
		require.Equal(t, []pvInfo{{Path: "/dev/sda2", Parent: "/dev/sda"}}, a.vgs["guest"])
		require.Equal(t, []pvInfo{{Path: "/dev/sda1", Parent: "/dev/sda"}, {Path: "/dev/sdb", Parent: "/dev/sdb"}}, a.vgs["data"])
		require.NotContains(t, a.vgs, "worker")

		names, err := a.activeNames(lvs)
		require.NoError(t, err)
		require.Equal(t, []string{"data", "guest"}, names)

		fl, fp := a.filter(lvs, pvs)
		require.Len(t, fl.Report[0].LV, 2)
		require.Len(t, fp.Report[0].PV, 3)
		require.Len(t, lvs.Report[0].LV, 3, "the input report is unchanged")

		parent, _, err := a.device("UUID=x", "/dev/sda1", PARTITION_TYPE_PLAIN)
		require.NoError(t, err)
		require.Equal(t, "/dev/sda", parent)
		parent, _, err = a.device("UUID=x", "/dev/sdb", PARTITION_TYPE_PLAIN)
		require.NoError(t, err)
		require.Equal(t, "/dev/sdb", parent)
		_, _, err = a.device("UUID=w", "/dev/vda1", PARTITION_TYPE_PLAIN)
		require.ErrorContains(t, err, `Refusing to mount "UUID=w" (/dev/vda1): it is not on an imported disk`)
		parent, got, err := a.device("UUID=v", "/dev/data/var", PARTITION_TYPE_LVM)
		require.NoError(t, err)
		require.Empty(t, parent)
		require.Equal(t, a.vgs["data"], got)
		_, _, err = a.device("UUID=y", "/dev/worker/x", PARTITION_TYPE_LVM)
		require.ErrorContains(t, err, "not a logical volume of an imported disk")
		_, _, err = a.device("UUID=z", "/dev/data", PARTITION_TYPE_LVM)
		require.Error(t, err)

		// Only a logical volume in the report of an admitted group counts, not any name in it.
		_, _, err = a.device("UUID=u", "/dev/data/other", PARTITION_TYPE_LVM)
		require.ErrorContains(t, err, "not a logical volume of an imported disk")
	})

	t.Run("boot disk count", func(t *testing.T) {
		pvs := lvmReport(t, "pv", `[{"vg_name":"guest","vg_uuid":"g","pv_name":"/dev/sda2"},{"vg_name":"data","vg_uuid":"d","pv_name":"/dev/sdb"},{"vg_name":"worker","vg_uuid":"w","pv_name":"/dev/vda1"}]`)
		disks := admissionDisks()
		disks.BlockDevices[0].Serial = "other"
		_, err := admitStorage(scope, disks, lvs, pvs)
		require.ErrorContains(t, err, "No disk with serial incus_root")
		disks.BlockDevices[0].Serial = "incus_root"
		disks.BlockDevices[1].Serial = "incus_root"
		_, err = admitStorage(scope, disks, lvs, pvs)
		require.ErrorContains(t, err, "Multiple disks with serial incus_root")
	})

	for _, tt := range []struct {
		name    string
		scope   PostImportScope
		pvs     string
		wantErr string
	}{
		{"mixed volume group", scope, `[{"vg_name":"data","vg_uuid":"d","pv_name":"/dev/sdb"},{"vg_name":"data","vg_uuid":"d","pv_name":"/dev/vda1"}]`, `Volume group "data" has physical volumes outside the imported disks: /dev/vda1`},
		{"missing physical volume", scope, `[{"vg_name":"data","vg_uuid":"d","pv_name":"[unknown]"}]`, `Volume group "data" has a missing or unresolvable physical volume "[unknown]"`},
		{"duplicate names", scope, `[{"vg_name":"guest","vg_uuid":"other","pv_name":"/dev/sdb"}]`, `Several volume groups have the name "guest"`},
		{"boot disk not imported", PostImportScope{Mode: PostImportWritesOriginals, Disks: []string{"/dev/sdb"}}, `[]`, `The boot disk "/dev/sda" is not an imported disk`},
		{"no PV record", scope, `[{"vg_name":"guest","vg_uuid":"g","pv_name":"/dev/sda2"},{"vg_name":"data","vg_uuid":"d","pv_name":"/dev/sdb"}]`, `No PV record for volume group "worker"`},
		{"PV name not a device path", scope, `[{"vg_name":"data","vg_uuid":"d","pv_name":"sdb"}]`, `Volume group "data" has a missing or unresolvable physical volume "sdb"`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if tt.name == "missing physical volume" {
				old := resolveDevice
				resolveDevice = func(path string) (string, error) {
					if path == "[unknown]" {
						return "", errors.New("no such file")
					}

					return path, nil
				}

				t.Cleanup(func() { resolveDevice = old })
			}

			_, err := admitStorage(tt.scope, admissionDisks(), lvs, lvmReport(t, "pv", tt.pvs))
			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}

func TestCloneRequests(t *testing.T) {
	plan := map[string]mountInfo{
		"/dev/sda2": {Parent: "/dev/sda", Path: "/dev/sda2", Type: PARTITION_TYPE_PLAIN, Root: true},
		"UUID=var": {Parent: "/dev/sda", Path: "/dev/data/var", Type: PARTITION_TYPE_LVM, PVs: []pvInfo{
			{Path: "/dev/sda1", Parent: "/dev/sda"}, {Path: "/dev/sdb", Parent: "/dev/sdb"},
		}},
		"UUID=log": {Parent: "/dev/sdb", Path: "/dev/data/log", Type: PARTITION_TYPE_LVM, PVs: []pvInfo{
			{Path: "/dev/sda1", Parent: "/dev/sda"}, {Path: "/dev/sdb", Parent: "/dev/sdb"},
		}},
	}

	requests, vgDisks, err := cloneRequests(plan)
	require.NoError(t, err)
	require.Equal(t, []cloneRequest{
		{disk: "/dev/sda", waits: []string{"/dev/sda1", "/dev/sda2"}},
		{disk: "/dev/sdb", waits: []string{"/dev/sdb"}},
	}, requests)
	require.Equal(t, map[string][]string{"data": {"/dev/sda", "/dev/sdb"}}, vgDisks)

	plan["UUID=bad"] = mountInfo{Path: "/dev/other/lv", Type: PARTITION_TYPE_LVM}
	_, _, err = cloneRequests(plan)
	require.ErrorContains(t, err, `No admitted physical volumes for "/dev/other/lv"`)
}

func TestResolveBlockDevice(t *testing.T) {
	// A regular file at a device name, or a link to one, is not a block device.
	dir := t.TempDir()
	file := filepath.Join(dir, "sdb")
	require.NoError(t, os.WriteFile(file, nil, 0o600))
	link := filepath.Join(dir, "link")
	require.NoError(t, os.Symlink(file, link))
	for _, path := range []string{file, link, dir, "/dev/null"} {
		_, err := resolveBlockDevice(path)
		require.ErrorContains(t, err, "is not a block device", path)
	}

	_, err := resolveBlockDevice(filepath.Join(dir, "missing"))
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestCheckRootPlan(t *testing.T) {
	opts := []string{"-o", "subvol=@"}
	plan := &linuxMountPlan{Devices: map[string]mountInfo{
		"/dev/sda3": {Parent: "/dev/sda", Path: "/dev/sda3", Type: PARTITION_TYPE_PLAIN, Options: opts, Root: true},
		"/dev/sda2": {Parent: "/dev/sda", Path: "/dev/sda2", Type: PARTITION_TYPE_PLAIN},
	}}

	require.NoError(t, checkRootPlan(plan, "/dev/sda", "/dev/sda3", PARTITION_TYPE_PLAIN, opts))

	// The plan's own discovery chose another root: the selected one is only an additional device there.
	require.ErrorContains(t, checkRootPlan(plan, "/dev/sda", "/dev/sda2", PARTITION_TYPE_PLAIN, nil), `Inconsistent mount plan for "/dev/sda2"`)
	for _, tt := range []struct {
		parent string
		kind   PartitionType
		opts   []string
	}{
		{"/dev/sdb", PARTITION_TYPE_PLAIN, opts},
		{"/dev/sda", PARTITION_TYPE_LVM, opts},
		{"/dev/sda", PARTITION_TYPE_PLAIN, nil},
		{"/dev/sda", PARTITION_TYPE_PLAIN, []string{"-o", "subvol=@other"}},
	} {
		require.Error(t, checkRootPlan(plan, tt.parent, "/dev/sda3", tt.kind, tt.opts), tt)
	}

	require.Error(t, checkRootPlan(plan, "/dev/sda", "/dev/sda9", PARTITION_TYPE_PLAIN, opts))
}

func TestParseCloneMappings(t *testing.T) {
	clones, err := parseCloneMappings("=/dev/sda=/dev/loop3 =/dev/sdb=/dev/loop4", 2)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"/dev/sda": "/dev/loop3", "/dev/sdb": "/dev/loop4"}, clones)

	for _, tt := range []struct {
		output  string
		want    int
		wantErr string
	}{
		{"=/dev/sda=/dev/loop3 =/dev/sdb=/dev/loop3", 2, "Duplicate clone mapping"},
		{"=/dev/sda=/dev/loop3 =/dev/sda=/dev/loop4", 2, "Duplicate clone mapping"},
		{"=/dev/sda=/dev/loop3", 2, "Expected 2 clones"},
		{"=/dev/sda=/dev/loop3 =/dev/sdb=/dev/loop4", 1, "Expected 1 clones"},
		{"vg=/dev/sda=/dev/loop3", 1, "Unable to determine disk mappings"},
		{"=sda=/dev/loop3", 1, "Unable to determine disk mappings"},
		{"=/dev/sda=/dev/mapper/x", 1, "Unable to determine disk mappings"},
		{"=/dev/sda=/dev/loop3=x", 1, "Unable to determine disk mappings"},
		{"", 1, "Unable to determine disk mappings"},
	} {
		_, err := parseCloneMappings(tt.output, tt.want)
		require.ErrorContains(t, err, tt.wantErr, tt.output)
	}
}

func TestActivateVGNeedsNames(t *testing.T) {
	// Without a name vgchange would activate every visible volume group: no command runs.
	t.Setenv("PATH", t.TempDir())
	for _, opts := range [][]string{nil, {"devices { filter = [] }"}, {"", "vg"}} {
		require.ErrorContains(t, ActivateVG(t.Context(), opts...), "No volume group to activate")
	}

	// An argument that vgchange would read as an option is never a name.
	for _, bad := range []string{"--", "-a", "", "vg/lv"} {
		require.ErrorContains(t, ActivateVG(t.Context(), "devices { filter = [] }", "vg", bad), "Unexpected volume group name", bad)
		require.ErrorContains(t, activateNamedVGs(t.Context(), []string{bad}), "Unexpected volume group name", bad)
		require.ErrorContains(t, DeactivateVG(t.Context(), []string{"vg", bad}), "Unexpected volume group name", bad)
	}

	require.NoError(t, DeactivateVG(t.Context(), nil))
	require.NoError(t, activateNamedVGs(t.Context(), nil))
}
