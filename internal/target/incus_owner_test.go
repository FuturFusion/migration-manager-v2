package target

import (
	"errors"
	"maps"
	"net/http"
	"slices"
	"testing"

	incusAPI "github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/osinfo"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/util"
	"github.com/FuturFusion/migration-manager/shared/api"
)

func ownerTestInstance(q migration.QueueEntry) migration.Instance {
	var inst migration.Instance
	inst.UUID = q.InstanceUUID
	inst.Properties.UUID = q.InstanceUUID
	inst.Properties.Location = "/source/vm"
	inst.Properties.Architecture = "x86_64"
	inst.Properties.Disks = slices.Grow(inst.Properties.Disks, 3)[:3]
	for index, name := range []string{"root", "one", "two"} {
		inst.Properties.Disks[index].Name = name
		inst.Properties.Disks[index].Supported = true
		inst.Properties.Disks[index].Capacity = 1024
	}

	return inst
}

func TestCreateVMRollback(t *testing.T) {
	for _, replace := range []bool{false, true} {
		tgt, c, q, owner := newOwnerTest(t)
		inst := ownerTestInstance(q)
		q.Placement.StoragePools = map[string]string{"root": "pool"}
		def, err := tgt.CreateVMDefinition(inst, nil, q, "", "", api.MigrationNetworkPlacement{})
		require.NoError(t, err)
		require.Equal(t, owner.ID, def.Config[ownerKey])
		wait, cleanup, err := tgt.CreateNewVM(t.Context(), inst, def, q.Placement, "worker")
		require.NoError(t, err)
		require.NoError(t, wait(t.Context()))
		require.Equal(t, owner.ID, c.vm.Config[ownerKey])
		if replace {
			c.vm.Config[ownerKey] = "foreign"
		}

		cleanup(tgt)
		if replace {
			require.Equal(t, []string{"create"}, c.calls)
			require.NotNil(t, c.vm)
		} else {
			require.Equal(t, []string{"create", "delete"}, c.calls)
			require.Nil(t, c.vm)
		}
	}
}

func TestSetupVMOwnership(t *testing.T) {
	for _, tc := range []struct {
		name        string
		foreign     bool
		collision   bool
		updateFails bool
		replace     bool
	}{
		{"foreign VM", true, false, false, false},
		{"collision", false, true, false, false},
		{"failed attach", false, false, true, false},
		{"replaced", false, false, true, true},
		{"success", false, false, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tgt, c, q, owner := newOwnerTest(t)
			inst := ownerTestInstance(q)
			q.Placement.StoragePools = map[string]string{"root": "pool", "one": "p1", "two": "p2"}
			def, err := tgt.CreateVMDefinition(inst, nil, q, "", "", api.MigrationNetworkPlacement{})
			require.NoError(t, err)
			c.vm.Name = def.Name
			c.vm.Config = maps.Clone(def.Config)
			delete(c.vm.Config, ownerKey)
			if tc.foreign {
				c.vm.Config[ownerKey] = "foreign"
			}

			first := "project/member/p1/custom/" + def.Name + "-disk1"
			second := "project/member/p2/custom/" + def.Name + "-disk2"
			if tc.collision {
				c.volumes[second] = map[string]string{ownerKey: owner.ID}
			}

			if tc.updateFails {
				c.updateErr = errors.New("attach failed")
			}

			if tc.replace {
				c.beforeUpdate = func() { c.volumes[first][ownerKey] = "foreign" }
			}

			err = tgt.SetupVM(t.Context(), inst, def, q.Placement)
			switch {
			case tc.foreign:
				require.ErrorIs(t, err, ErrOwnershipRefused)
				require.Empty(t, c.calls)
			case tc.collision:
				require.EqualError(t, err, "already exists")
				require.Equal(t, []string{"create " + first, "create " + second, "get " + first, "remove " + first}, c.calls)
				require.Contains(t, c.volumes, second)
				require.NotContains(t, c.volumes, first)
			case tc.updateFails:
				require.ErrorIs(t, err, c.updateErr)
				require.NotContains(t, c.volumes, second)
				if tc.replace {
					require.Equal(t, "foreign", c.volumes[first][ownerKey])
					require.NotContains(t, c.calls, "remove "+first)
				} else {
					require.Empty(t, c.volumes)
				}

			default:
				require.NoError(t, err)
				require.Equal(t, owner.ID, c.volumes[first][ownerKey])
				require.Equal(t, owner.ID, c.volumes[second][ownerKey])
				require.Equal(t, []string{"create " + first, "create " + second, "update 1"}, c.calls)
			}
		})
	}
}

func TestFinalizeOwnership(t *testing.T) {
	for _, replaceAt := range []int{1, 2, 3} {
		tgt, c, q, owner := newOwnerTest(t)
		inst := ownerTestInstance(q)
		c.vm.Name = inst.GetName()
		c.replaceAt = replaceAt
		q.Placement.Running = true
		err := tgt.SetPostMigrationVMConfig(t.Context(), inst, q)
		require.ErrorIs(t, err, ErrOwnershipRefused)
		require.Equal(t, []string{"stop", "update 2"}[:replaceAt-1], c.calls)
		require.NotContains(t, err.Error(), owner.Token)
		require.NotContains(t, err.Error(), owner.ID)
	}
}

func migratedDiskInstance(q migration.QueueEntry, vm *incusAPI.Instance, description string) migration.Instance {
	inst := ownerTestInstance(q)
	inst.SourceType = api.SOURCETYPE_VMWARE
	inst.Properties.OS = description
	inst.Properties.OSDescription = description

	vm.Name = inst.GetName()
	vm.Devices["root"]["user.migration_source"] = "root"
	vm.Devices["disk1"] = map[string]string{"type": "disk", "pool": "p1", "source": "vm-disk1", "user.migration_source": "one"}
	vm.Devices["ledger"] = map[string]string{"type": "disk", "pool": "p2", "source": "vm-disk2", "user.migration_source": "two", "io.bus": "virtio-scsi"}
	return inst
}

func requireDiskBusCompatibility(t *testing.T, inst migration.Instance, wantType api.OSType, wantDistro osinfo.Distro, wantVersion string, wantSCSI bool) {
	t.Helper()
	osType := inst.GetOSType(true)
	distro, version := inst.GetDistribution(true)
	require.Equal(t, wantType, osType)
	require.Equal(t, wantDistro, distro)
	require.Equal(t, wantVersion, version)
	supportsVioSCSI, _, _ := osinfo.GetOSQemuCompatibility(osType, distro, version)
	require.Equal(t, wantSCSI, supportsVioSCSI)
}

func TestFinalizeLegacyPromotionAndRetry(t *testing.T) {
	tgt, c, q, owner := newOwnerTest(t)
	inst := migratedDiskInstance(q, c.vm, "Red Hat Enterprise Linux 5 (64-bit)")
	requireDiskBusCompatibility(t, inst, api.OSTYPE_LINUX, osinfo.RedHatLinux, "5", false)
	requireBuses := func() {
		t.Helper()
		for _, name := range []string{"root", "disk1", "ledger"} {
			require.Equal(t, "virtio-blk", c.vm.Devices[name]["io.bus"], "device %s", name)
		}
	}

	c.vm.Config = map[string]string{"user.migration.token": owner.Token, "user.migration.uuid": owner.InstanceUUID, "user.migration.endpoint": "endpoint"}
	q.Placement.Running = true
	c.startErr = errors.New("start failed")
	err := tgt.SetPostMigrationVMConfig(t.Context(), inst, q)
	require.ErrorIs(t, err, c.startErr)
	require.Equal(t, []string{"stop", "update 2", "start"}, c.calls)
	requireBuses()
	require.Equal(t, owner.ID, c.vm.Config[ownerKey])
	if !util.InTestingMode() {
		require.Empty(t, c.vm.Config["user.migration.token"])
		require.Empty(t, c.vm.Config["user.migration.uuid"])
		require.Empty(t, c.vm.Config["user.migration.endpoint"])
	}

	c.startErr = nil
	require.NoError(t, tgt.SetPostMigrationVMConfig(t.Context(), inst, q))
	require.Equal(t, []string{"stop", "update 2", "start", "update 4", "start"}, c.calls)
	requireBuses()
	require.Equal(t, owner.ID, c.vm.Config[ownerKey])
}

func TestFinalizeMigratedDiskBus(t *testing.T) {
	for _, tc := range []struct {
		name            string
		description     string
		osType          api.OSType
		distro          osinfo.Distro
		version         string
		supportsVioSCSI bool
		unmarkedRoot    bool
	}{
		{"Windows Server 2003", "Microsoft Windows Server 2003 (32-bit)", api.OSTYPE_WINDOWS, osinfo.OtherDistro, "Server 2003", false, false},
		{"RHEL 5", "Red Hat Enterprise Linux 5 (64-bit)", api.OSTYPE_LINUX, osinfo.RedHatLinux, "5", false, false},
		{"RHEL 9", "Red Hat Enterprise Linux 9 (64-bit)", api.OSTYPE_LINUX, osinfo.RedHatLinux, "9", true, false},
		{"RHEL 5 unmarked root", "Red Hat Enterprise Linux 5 (64-bit)", api.OSTYPE_LINUX, osinfo.RedHatLinux, "5", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tgt, c, q, _ := newOwnerTest(t)
			inst := migratedDiskInstance(q, c.vm, tc.description)
			requireDiskBusCompatibility(t, inst, tc.osType, tc.distro, tc.version, tc.supportsVioSCSI)

			c.vm.Status = "Stopped"
			q.Placement.Running = false
			c.vm.Devices["scratch"] = map[string]string{"type": "disk"}
			c.vm.Devices["empty"] = map[string]string{"type": "disk", "user.migration_source": "", "io.bus": "virtio-scsi"}
			c.vm.Devices["agent"] = map[string]string{"type": "disk", "source": "agent:config"}
			c.vm.Devices["chip"] = map[string]string{"type": "tpm", "user.migration_source": "sentinel"}

			want := map[string]map[string]string{
				"root":    {"type": "disk", "pool": "pool", "path": "/", "user.migration_source": "root"},
				"disk1":   {"type": "disk", "pool": "p1", "source": "vm-disk1", "user.migration_source": "one", "io.bus": "virtio-blk"},
				"ledger":  {"type": "disk", "pool": "p2", "source": "vm-disk2", "user.migration_source": "two", "io.bus": "virtio-scsi"},
				"scratch": {"type": "disk"},
				"empty":   {"type": "disk", "user.migration_source": "", "io.bus": "virtio-scsi"},
				"agent":   {"type": "disk", "source": "agent:config"},
				"chip":    {"type": "tpm", "user.migration_source": "sentinel"},
			}

			if tc.supportsVioSCSI {
				c.vm.Devices["disk1"]["io.bus"] = "virtio-blk"
			} else {
				want["root"]["io.bus"] = "virtio-blk"
				want["ledger"]["io.bus"] = "virtio-blk"
			}

			if tc.unmarkedRoot {
				delete(c.vm.Devices["root"], "user.migration_source")
				delete(want["root"], "user.migration_source")
				delete(want["root"], "io.bus")
			}

			require.NoError(t, tgt.SetPostMigrationVMConfig(t.Context(), inst, q))
			require.Equal(t, []string{"update 1"}, c.calls)
			require.Equal(t, want, map[string]map[string]string(c.vm.Devices))
		})
	}
}

func TestFinalizeStoppedUpdateWaitNotFound(t *testing.T) {
	tgt, c, q, _ := newOwnerTest(t)
	inst := ownerTestInstance(q)
	c.vm.Name = inst.GetName()
	c.vm.Status = "Stopped"
	q.Placement.Running = false
	c.updateErr = incusAPI.StatusErrorf(http.StatusNotFound, "Update operation missing")
	err := tgt.SetPostMigrationVMConfig(t.Context(), inst, q)
	require.ErrorIs(t, err, c.updateErr)
	require.Equal(t, []string{"update 1"}, c.calls)
}

func TestCreateVMDefinitionWorkerMemory(t *testing.T) {
	for _, tc := range []struct {
		name        string
		os          string
		override    api.OSType
		background  bool
		unverified  bool
		unsupported bool
		want        string
	}{
		{name: "cold", os: "linux", want: "4GiB"},
		{name: "verified", os: "linux", background: true, want: "8GiB"},
		{name: "unverified disk", os: "linux", background: true, unverified: true, want: "4GiB"},
		{name: "unsupported disk", os: "linux", background: true, unverified: true, unsupported: true, want: "8GiB"},
		{name: "Windows", os: "windows", want: "8GiB"},
		{name: "Windows override", os: "linux", override: api.OSTYPE_WINDOWS, want: "8GiB"},
		{name: "Linux override", os: "windows", override: api.OSTYPE_LINUX, want: "4GiB"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tgt, _, q, _ := newOwnerTest(t)
			q.Placement.StoragePools = map[string]string{"root": "pool"}
			inst := ownerTestInstance(q)
			inst.Properties.OS = tc.os
			inst.Overrides.OSType = tc.override
			inst.Properties.BackgroundImport = tc.background
			for i := range inst.Properties.Disks {
				inst.Properties.Disks[i].BackgroundImportVerified = true
			}

			inst.Properties.Disks[2].BackgroundImportVerified = !tc.unverified
			inst.Properties.Disks[2].Supported = !tc.unsupported

			def, err := tgt.CreateVMDefinition(inst, nil, q, "", "", api.MigrationNetworkPlacement{})
			require.NoError(t, err)
			require.Equal(t, tc.want, def.Config["limits.memory"])
			require.Equal(t, map[string]int64{"4GiB": 4 << 30, "8GiB": 8 << 30}[tc.want], migration.WorkerMemoryLimit(inst))
		})
	}
}
