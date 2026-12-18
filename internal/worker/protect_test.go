package worker

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/shared/api"
)

// fakeSys builds a sysfs class directory: each entry is "<path relative to sysBlock>=<ro value>", and a path with a
// "/holders/" part adds a holder entry.
type fakeSys struct {
	t    *testing.T
	root string
}

func newFakeSys(t *testing.T) *fakeSys {
	t.Helper()
	root := t.TempDir()
	old := sysBlock
	sysBlock = root
	t.Cleanup(func() { sysBlock = old })

	return &fakeSys{t: t, root: root}
}

func (f *fakeSys) write(path string, value string) {
	f.t.Helper()
	full := filepath.Join(f.root, path)
	require.NoError(f.t, os.MkdirAll(filepath.Dir(full), 0o755))
	require.NoError(f.t, os.WriteFile(full, []byte(value+"\n"), 0o644))
}

// disk adds a disk and its partitions, all with the given read-only value.
func (f *fakeSys) disk(name string, ro string, parts ...string) {
	f.t.Helper()
	f.write(filepath.Join(name, "ro"), ro)
	require.NoError(f.t, os.MkdirAll(filepath.Join(f.root, name, "holders"), 0o755))
	for _, part := range parts {
		f.write(filepath.Join(name, part, "ro"), ro)
		f.write(filepath.Join(name, part, "partition"), "1")
		require.NoError(f.t, os.MkdirAll(filepath.Join(f.root, name, part, "holders"), 0o755))
	}
}

// holder stacks a device-mapper device on dev (a path relative to sysBlock).
func (f *fakeSys) holder(dev string, holder string, dmName string, ro string) {
	f.t.Helper()
	f.write(filepath.Join(dev, "holders", holder), "")
	f.write(filepath.Join(holder, "ro"), ro)
	f.write(filepath.Join(holder, "dm", "name"), dmName)
	require.NoError(f.t, os.MkdirAll(filepath.Join(f.root, holder, "holders"), 0o755))
}

func TestPostImportScopeCheck(t *testing.T) {
	sys := newFakeSys(t)
	sys.disk("sdb", "1", "sdb1", "sdb2")
	sys.disk("sdc", "1")

	_, err := PostImportScope{Disks: []string{"/dev/sdb"}}.check()
	require.ErrorContains(t, err, "Invalid post-import mode 0")

	_, err = PostImportScope{Mode: 3, Disks: []string{"/dev/sdb"}}.check()
	require.ErrorContains(t, err, "Invalid post-import mode 3")

	_, err = PostImportScope{Mode: PostImportWritesOriginals}.check()
	require.ErrorContains(t, err, "No imported disks")

	preview, err := PostImportScope{Mode: PostImportWritesOriginals, Disks: []string{"/dev/sdb"}}.check()
	require.NoError(t, err)
	require.False(t, preview)

	preview, err = PostImportScope{Mode: PostImportClonesOnly, Disks: []string{"/dev/sdb", "/dev/sdc"}}.check()
	require.NoError(t, err)
	require.True(t, preview)

	// A partition that is writable refuses the preview.
	sys.write("sdb/sdb2/ro", "0")
	_, err = PostImportScope{Mode: PostImportClonesOnly, Disks: []string{"/dev/sdb"}}.check()
	require.ErrorContains(t, err, `Device "sdb/sdb2" has read-only flag "0", expected "1"`)
	require.NotErrorIs(t, err, ErrOriginalsUnprotected)

	// A writable logical volume on a protected disk refuses the preview as an integrity error.
	sys.write("sdb/sdb2/ro", "1")
	sys.holder("sdb/sdb2", "dm-3", "gvg-var", "0")
	_, err = PostImportScope{Mode: PostImportClonesOnly, Disks: []string{"/dev/sdb"}}.check()
	require.ErrorIs(t, err, ErrOriginalsUnprotected)
	require.ErrorContains(t, err, `Writable device "dm-3" (gvg-var) is stacked on imported disk device "sdb/sdb2"`)
}

func TestCheckHolders(t *testing.T) {
	tests := []struct {
		name    string
		setup   func(sys *fakeSys)
		wantErr string
	}{
		{
			name: "no holders",
		},
		{
			name: "dry-run clone of the whole disk",
			setup: func(sys *fakeSys) {
				sys.holder("sdb", "dm-0", "clone_sdb", "0")
			},
		},
		{
			name: "writable descendant of an exempt clone",
			setup: func(sys *fakeSys) {
				sys.holder("sdb", "dm-0", "clone_sdb", "0")
				sys.holder("dm-0", "dm-1", "unexpected", "0")
			},
			wantErr: `Writable device "dm-1" (unexpected)`,
		},
		{
			name: "read-only logical volumes",
			setup: func(sys *fakeSys) {
				sys.holder("sdb/sdb2", "dm-1", "gvg-root", "1")
				sys.holder("sdb/sdb2", "dm-2", "gvg-var", "1")
			},
		},
		{
			name: "writable logical volume",
			setup: func(sys *fakeSys) {
				sys.holder("sdb/sdb2", "dm-1", "gvg-root", "1")
				sys.holder("sdb/sdb2", "dm-2", "gvg-var", "0")
			},
			wantErr: `Writable device "dm-2" (gvg-var) is stacked on imported disk device "sdb/sdb2"`,
		},
		{
			name: "logical volume of a volume group named like a clone",
			setup: func(sys *fakeSys) {
				sys.holder("sdb", "dm-4", "clone_sdb-x", "0")
			},
			wantErr: `Writable device "dm-4" (clone_sdb-x)`,
		},
		{
			name: "clone name with padding",
			setup: func(sys *fakeSys) {
				sys.holder("sdb", "dm-0", " clone_sdb", "0")
			},
			wantErr: `Writable device "dm-0" (clone_sdb)`,
		},
		{
			name: "clone name of another disk",
			setup: func(sys *fakeSys) {
				sys.holder("sdb", "dm-0", "clone_sdc", "0")
			},
			wantErr: `Writable device "dm-0" (clone_sdc)`,
		},
		{
			name: "clone name on a partition",
			setup: func(sys *fakeSys) {
				sys.holder("sdb/sdb1", "dm-0", "clone_sdb", "0")
			},
			wantErr: `Writable device "dm-0" (clone_sdb) is stacked on imported disk device "sdb/sdb1"`,
		},
		{
			name: "writable device stacked on a read-only logical volume",
			setup: func(sys *fakeSys) {
				sys.holder("sdb/sdb2", "dm-1", "gvg-pool", "1")
				sys.holder("dm-1", "dm-5", "gvg-thin", "0")
			},
			wantErr: `Writable device "dm-5" (gvg-thin) is stacked on imported disk device "dm-1"`,
		},
		{
			name: "second disk",
			setup: func(sys *fakeSys) {
				sys.holder("sdc", "dm-6", "dvg-data", "0")
			},
			wantErr: `Writable device "dm-6" (dvg-data) is stacked on imported disk device "sdc"`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			sys := newFakeSys(t)
			sys.disk("sdb", "1", "sdb1", "sdb2")
			sys.disk("sdc", "1")
			if tc.setup != nil {
				tc.setup(sys)
			}

			err := checkHolders([]string{"/dev/sdb", "/dev/sdc"})
			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}

			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

func TestImportedDisks(t *testing.T) {
	setup := func(t *testing.T, devices map[string]map[string]string, links map[string]string) {
		t.Helper()
		sys := newFakeSys(t)
		sys.disk("sdb", "0", "sdb1")
		sys.disk("sdc", "0")

		byID := t.TempDir()
		devDir := t.TempDir()
		for _, name := range []string{"sdb", "sdc", "sdb1"} {
			require.NoError(t, os.WriteFile(filepath.Join(devDir, name), nil, 0o644))
		}

		for link, target := range links {
			require.NoError(t, os.Symlink(filepath.Join(devDir, target), filepath.Join(byID, link)))
		}

		oldByID, oldDevices := diskByID, incusDevices
		diskByID = byID
		incusDevices = func(context.Context) (map[string]map[string]string, error) { return devices, nil }
		t.Cleanup(func() { diskByID, incusDevices = oldByID, oldDevices })
	}

	instance := api.Instance{}
	instance.Disks = []api.InstancePropertiesDisk{
		{Name: "[ds] vm/vm.vmdk", Supported: true},
		{Name: "[ds] vm/vm_1.vmdk", Supported: true},
		{Name: "[ds] vm/raw.vmdk", Supported: false},
	}

	devices := map[string]map[string]string{
		"root":     {"type": "disk", "user.migration_source": "[ds] vm/vm.vmdk"},
		"disk1":    {"type": "disk", "user.migration_source": "[ds] vm/vm_1.vmdk"},
		"worker":   {"type": "disk"},
		"agent":    {"type": "disk", "source": "agent:config"},
		"eth0":     {"type": "nic"},
		"datadisk": {"type": "disk", "user.migration_source": ""},
	}

	links := map[string]string{
		incusDiskPrefix + "root":  "sdb",
		incusDiskPrefix + "disk1": "sdc",
	}

	t.Run("all migrated disks", func(t *testing.T) {
		setup(t, devices, links)
		disks, err := ImportedDisks(context.Background(), instance)
		require.NoError(t, err)
		require.Len(t, disks, 2)
		require.Equal(t, "sdb", filepath.Base(disks[0]))
		require.Equal(t, "sdc", filepath.Base(disks[1]))

		// The disk copy gets the same devices from the same rule, with the source disk and the Incus device.
		resolved, err := ResolveImportedDisks(context.Background())
		require.NoError(t, err)
		require.Equal(t, []ImportedDisk{
			{Source: "[ds] vm/vm.vmdk", Device: "root", Path: disks[0]},
			{Source: "[ds] vm/vm_1.vmdk", Device: "disk1", Path: disks[1]},
		}, resolved)
	})

	t.Run("migrated disk without a device", func(t *testing.T) {
		setup(t, map[string]map[string]string{"root": devices["root"]}, links)
		_, err := ImportedDisks(context.Background(), instance)
		require.ErrorContains(t, err, `Migrated disk "[ds] vm/vm_1.vmdk" has no Incus device`)

		// The presence check belongs to the guard: the shared resolver still returns the tagged disks.
		resolved, err := ResolveImportedDisks(context.Background())
		require.NoError(t, err)
		require.Len(t, resolved, 1)
		require.Equal(t, "root", resolved[0].Device)
	})

	t.Run("root disk without a device", func(t *testing.T) {
		setup(t, map[string]map[string]string{"disk1": devices["disk1"]}, links)
		_, err := ImportedDisks(context.Background(), instance)
		require.ErrorContains(t, err, `Migrated disk "[ds] vm/vm.vmdk" has no Incus device`)
	})

	t.Run("no tagged device", func(t *testing.T) {
		setup(t, map[string]map[string]string{"worker": devices["worker"]}, links)
		_, err := ImportedDisks(context.Background(), api.Instance{})
		require.ErrorContains(t, err, "No Incus device has a migration source")
	})

	t.Run("two devices with one source", func(t *testing.T) {
		setup(t, map[string]map[string]string{"root": devices["root"], "disk1": devices["root"]}, links)
		_, err := ImportedDisks(context.Background(), instance)
		require.ErrorContains(t, err, `have the same migration source "[ds] vm/vm.vmdk"`)
	})

	t.Run("missing by-id link", func(t *testing.T) {
		setup(t, devices, map[string]string{incusDiskPrefix + "root": "sdb"})
		_, err := ImportedDisks(context.Background(), instance)
		require.ErrorContains(t, err, `Failed to find the worker device of Incus device "disk1"`)
	})

	t.Run("link to a partition", func(t *testing.T) {
		setup(t, devices, map[string]string{incusDiskPrefix + "root": "sdb1", incusDiskPrefix + "disk1": "sdc"})
		_, err := ImportedDisks(context.Background(), instance)
		require.ErrorContains(t, err, "is not a block device")
	})

	t.Run("two devices on one disk", func(t *testing.T) {
		setup(t, devices, map[string]string{incusDiskPrefix + "root": "sdb", incusDiskPrefix + "disk1": "sdb"})
		_, err := ImportedDisks(context.Background(), instance)
		require.ErrorContains(t, err, "belongs to more than one Incus device")
	})

	t.Run("device name with a path", func(t *testing.T) {
		setup(t, map[string]map[string]string{"root": devices["root"], "../sdc": {"user.migration_source": "[ds] vm/vm_1.vmdk"}}, links)
		_, err := ImportedDisks(context.Background(), instance)
		require.ErrorContains(t, err, `Unexpected Incus device name "../sdc"`)
	})

	t.Run("device API error", func(t *testing.T) {
		setup(t, devices, links)
		incusDevices = func(context.Context) (map[string]map[string]string, error) { return nil, errors.New("boom") }
		_, err := ImportedDisks(context.Background(), instance)
		require.ErrorContains(t, err, "Failed to get the Incus devices: boom")
	})
}

func TestImportedDisksPartitionLink(t *testing.T) {
	// A by-id link that resolves to a partition with sysfs data is refused as a partition.
	sys := newFakeSys(t)
	sys.disk("sdb", "0", "sdb1")
	sys.write("sdb1/partition", "1")

	byID := t.TempDir()
	devDir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(devDir, "sdb1"), nil, 0o644))
	require.NoError(t, os.Symlink(filepath.Join(devDir, "sdb1"), filepath.Join(byID, incusDiskPrefix+"root")))

	oldByID, oldDevices := diskByID, incusDevices
	diskByID = byID
	incusDevices = func(context.Context) (map[string]map[string]string, error) {
		return map[string]map[string]string{"root": {"user.migration_source": "a"}}, nil
	}

	t.Cleanup(func() { diskByID, incusDevices = oldByID, oldDevices })

	_, err := ImportedDisks(context.Background(), api.Instance{})
	require.ErrorContains(t, err, `is a partition, not a disk`)
}

// fakeFlags records the BLKROSET calls and keeps the fake sysfs flags in step, unless a disk is set to fail.
func fakeFlags(t *testing.T, sys *fakeSys, fail map[string]bool) *[]string {
	t.Helper()
	calls := []string{}
	oldSet, oldLVM := setDiskReadOnly, lvmAutoActivation
	setDiskReadOnly = func(dev string, readOnly bool) error {
		calls = append(calls, dev+"="+map[bool]string{true: "ro", false: "rw"}[readOnly])
		if fail[dev] {
			return errors.New("ioctl failed")
		}

		value := map[bool]string{true: "1", false: "0"}[readOnly]
		base := filepath.Base(dev)
		devices, err := diskAndPartitions(base)
		require.NoError(t, err)
		for _, d := range devices {
			sys.write(filepath.Join(d, "ro"), value)
		}

		return nil
	}

	lvmAutoActivation = func(context.Context) (string, error) { return lvmNoAutoActivation, nil }
	t.Cleanup(func() { setDiskReadOnly, lvmAutoActivation = oldSet, oldLVM })

	return &calls
}

func TestProtectImportedDisks(t *testing.T) {
	t.Run("protects every disk and partition", func(t *testing.T) {
		sys := newFakeSys(t)
		sys.disk("sdb", "0", "sdb1", "sdb2")
		sys.disk("sdc", "0")
		calls := fakeFlags(t, sys, nil)

		require.NoError(t, ProtectImportedDisks(t.Context(), []string{"/dev/sdb", "/dev/sdc"}))
		require.Equal(t, []string{"/dev/sdb=ro", "/dev/sdc=ro"}, *calls)
		require.NoError(t, checkReadOnly([]string{"/dev/sdb", "/dev/sdc"}, true))
	})

	t.Run("refuses a worker with LVM autoactivation", func(t *testing.T) {
		sys := newFakeSys(t)
		sys.disk("sdb", "0")
		calls := fakeFlags(t, sys, nil)
		for _, config := range []string{"", "auto_activation_volume_list=[\"vg\"]", "#auto_activation_volume_list=[]"} {
			lvmAutoActivation = func(context.Context) (string, error) { return config, nil }
			err := ProtectImportedDisks(t.Context(), []string{"/dev/sdb"})
			require.ErrorContains(t, err, "LVM autoactivation is not disabled")
		}

		lvmAutoActivation = func(context.Context) (string, error) { return "", errors.New("lvmconfig failed") }
		require.ErrorContains(t, ProtectImportedDisks(t.Context(), []string{"/dev/sdb"}), "Failed to read the LVM autoactivation setting")
		require.Empty(t, *calls)
	})

	t.Run("a failed disk leaves the others protected", func(t *testing.T) {
		sys := newFakeSys(t)
		sys.disk("sdb", "0")
		sys.disk("sdc", "0")
		sys.disk("sdd", "0")
		calls := fakeFlags(t, sys, map[string]bool{"/dev/sdc": true})

		err := ProtectImportedDisks(t.Context(), []string{"/dev/sdb", "/dev/sdc", "/dev/sdd"})
		require.ErrorContains(t, err, `Failed to make "/dev/sdc" read-only: ioctl failed`)
		require.Equal(t, []string{"/dev/sdb=ro", "/dev/sdc=ro"}, *calls)
		require.NoError(t, checkReadOnly([]string{"/dev/sdb"}, true))
	})

	t.Run("a flag that does not read back", func(t *testing.T) {
		sys := newFakeSys(t)
		sys.disk("sdb", "0", "sdb1")
		fakeFlags(t, sys, nil)
		inner := setDiskReadOnly
		setDiskReadOnly = func(dev string, readOnly bool) error {
			err := inner(dev, readOnly)
			sys.write("sdb/sdb1/ro", "0")
			return err
		}

		require.ErrorContains(t, ProtectImportedDisks(t.Context(), []string{"/dev/sdb"}), `Device "sdb/sdb1" has read-only flag "0", expected "1"`)
	})

	t.Run("no disks", func(t *testing.T) {
		require.ErrorContains(t, ProtectImportedDisks(t.Context(), nil), "No imported disks to protect")
	})
}

func TestSetImportedDisksWritable(t *testing.T) {
	sys := newFakeSys(t)
	sys.disk("sdb", "1", "sdb1")
	sys.disk("sdc", "1")
	calls := fakeFlags(t, sys, nil)

	require.NoError(t, SetImportedDisksWritable([]string{"/dev/sdb", "/dev/sdc"}))
	require.Equal(t, []string{"/dev/sdb=rw", "/dev/sdc=rw"}, *calls)
	require.NoError(t, checkReadOnly([]string{"/dev/sdb", "/dev/sdc"}, false))

	// Every disk is tried, and every failure is reported.
	sys.disk("sdb", "1", "sdb1")
	sys.disk("sdc", "1")
	calls = fakeFlags(t, sys, map[string]bool{"/dev/sdb": true})
	err := SetImportedDisksWritable([]string{"/dev/sdb", "/dev/sdc"})
	require.ErrorContains(t, err, `Failed to make "/dev/sdb" writable: ioctl failed`)
	require.Equal(t, []string{"/dev/sdb=rw", "/dev/sdc=rw"}, *calls)
	require.NoError(t, checkReadOnly([]string{"/dev/sdc"}, false))

	require.ErrorContains(t, SetImportedDisksWritable(nil), "No imported disks to make writable")
}

func TestReadOnlyVGConfig(t *testing.T) {
	require.Equal(t, `activation { read_only_volume_list = [ "gvg", "vg_data.1" ] }`, readOnlyVGConfig([]string{"gvg", "vg_data.1"}))

	for _, name := range []string{"gvg", "vg-data", "a+b_c.d", "_x"} {
		require.True(t, vgNameRegex.MatchString(name), name)
	}

	for _, name := range []string{"", "-vg", `v"g`, "v g", "vg]", "vg}", "v/g", "v'g"} {
		require.False(t, vgNameRegex.MatchString(name), name)
	}
}

func TestCloneFilter(t *testing.T) {
	_, err := cloneFilter(nil)
	require.ErrorContains(t, err, "No clone devices")

	for _, bad := range []string{"/dev/sdb", "/dev/loop1p2", "/dev/loop", "/dev/loop1|", "loop1", "/dev/mapper/clone_sdb"} {
		_, err := cloneFilter([]string{"/dev/loop1", bad})
		require.ErrorContains(t, err, "Unexpected clone device", bad)
	}

	filter, err := cloneFilter([]string{"/dev/loop1", "/dev/loop3"})
	require.NoError(t, err)
	require.Equal(t, "devices { filter = [ 'a|^/dev/loop1$|', 'a|^/dev/loop1p[0-9]+$|', 'a|^/dev/loop3$|', 'a|^/dev/loop3p[0-9]+$|', 'r|.*|' ] }", filter)
	require.True(t, strings.HasSuffix(filter, "'r|.*|' ] }"))

	// The accept rules match the clone devices and their partitions, never another loop or an imported disk.
	accept := regexp.MustCompile(`'a\|([^|]+)\|'`).FindAllStringSubmatch(filter, -1)
	matches := func(dev string) bool {
		for _, rule := range accept {
			if regexp.MustCompile(rule[1]).MatchString(dev) {
				return true
			}
		}

		return false
	}

	for _, dev := range []string{"/dev/loop1", "/dev/loop1p2", "/dev/loop3p10"} {
		require.True(t, matches(dev), dev)
	}

	for _, dev := range []string{"/dev/loop10", "/dev/loop10p1", "/dev/loop2", "/dev/sdb", "/dev/sdb2", "/dev/mapper/clone_sdb", "/dev/disk/by-id/lvm-pv-uuid-x"} {
		require.False(t, matches(dev), dev)
	}
}

func TestProtectionRejectsExistingWritableLV(t *testing.T) {
	sys := newFakeSys(t)
	sys.disk("sdb", "0", "sdb2")
	sys.holder("sdb/sdb2", "dm-1", "gvg-var", "0")
	fakeFlags(t, sys, nil)

	err := ProtectImportedDisks(t.Context(), []string{"/dev/sdb"})
	require.ErrorIs(t, err, ErrOriginalsUnprotected)
}

func TestPreviewFinish(t *testing.T) {
	sys := newFakeSys(t)
	sys.disk("sdb", "1", "sdb2")
	scope := PostImportScope{Mode: PostImportClonesOnly, Disks: []string{"/dev/sdb"}}
	conversionErr := errors.New("Conversion failed")

	run := func(result error) (err error) {
		defer scope.finish(&err)
		return result
	}

	require.NoError(t, run(nil))
	require.ErrorIs(t, run(conversionErr), conversionErr)

	sys.write("sdb/sdb2/ro", "0")
	require.ErrorIs(t, run(nil), ErrOriginalsUnprotected)
	sys.write("sdb/sdb2/ro", "1")

	sys.holder("sdb/sdb2", "dm-1", "gvg-var", "0")
	require.ErrorIs(t, run(nil), ErrOriginalsUnprotected)

	err := run(conversionErr)
	require.ErrorIs(t, err, conversionErr)
	require.ErrorIs(t, err, ErrOriginalsUnprotected)

	scope.Mode = PostImportWritesOriginals
	require.NoError(t, run(nil))
}

func TestImportedDiskPartitionInspectionFailure(t *testing.T) {
	sys := newFakeSys(t)
	sys.disk("sdb", "1", "sdb2")
	path := filepath.Join(sys.root, "sdb", "sdb2", "partition")
	require.NoError(t, os.Remove(path))
	require.NoError(t, os.Symlink("partition", path))
	_, err := diskAndPartitions("sdb")
	require.Error(t, err)
}
