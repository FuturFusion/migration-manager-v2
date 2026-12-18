package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	internalUtil "github.com/FuturFusion/migration-manager/internal/util"
)

func TestSelectRoot(t *testing.T) {
	const (
		boot = `{"serial":"incus_root","path":"/dev/sda","children":[
			{"name":"sda1","pkname":"sda","partn":1,"path":"/dev/sda1"},
			{"name":"sda2","pkname":"sda","partn":2,"path":"/dev/sda2","fstype":"btrfs"},
			{"name":"sda3","pkname":"sda","partn":3,"path":"/dev/sda3","children":[
				{"path":"/dev/mapper/crypt"}]}
		]}`

		data  = `{"serial":"incus_disk1","path":"/dev/sdb"}`
		raid  = `{"serial":"incus_disk1","path":"/dev/sdb","children":[{"path":"/dev/mapper/crypt"}]}`
		whole = `{"serial":"incus_root","path":"/dev/sda","children":[
			{"name":"sys-root","pkname":"sda","path":"/dev/mapper/sys-root","partn":0}
		]}`

		root   = `{"vg_name":"sys","lv_name":"root"}`
		snap   = `{"vg_name":"sys","lv_name":"root_snap"}`
		old    = `{"vg_name":"archive","lv_name":"old"}`
		copyLV = `{"vg_name":"archive","lv_name":"copy"}`
		sysPV  = `{"vg_name":"sys","pv_name":"/dev/sda3"}`
		oldPV  = `{"vg_name":"archive","pv_name":"/dev/sdb"}`
	)

	tests := []struct {
		name    string
		disks   string
		lvs     string
		pvs     string
		roots   []string
		top     []string
		fail    string
		first   bool
		want    string
		wantErr string
		opts    []string
		calls   []string
	}{
		{
			name: "plain root beats old OS on data LV", lvs: old, pvs: oldPV,
			roots: []string{"/dev/sda1", "/dev/archive/old"}, want: "/dev/sda1",
			calls: []string{"/dev/sda1", "/dev/sda3"},
		},
		{
			name: "boot LV beats earlier data VG", lvs: old + "," + root, pvs: oldPV + "," + sysPV,
			roots: []string{"/dev/sys/root", "/dev/archive/old"}, want: "/dev/sys/root",
			calls: []string{"/dev/sda1", "/dev/sda3", "/dev/sys/root"},
		},
		{
			name: "permuted reports", disks: data + "," + boot, lvs: root + "," + old, pvs: sysPV + "," + oldPV,
			roots: []string{"/dev/sys/root", "/dev/archive/old"}, want: "/dev/sys/root",
			calls: []string{"/dev/sda1", "/dev/sda3", "/dev/sys/root"},
		},
		{
			name: "plain and LV both on boot disk", lvs: root, pvs: sysPV,
			roots:   []string{"/dev/sys/root", "/dev/sda1"},
			wantErr: "Ambiguous guest root on the boot disk: /dev/sda1, /dev/sys/root",
		},
		{
			name: "multi-PV VG", lvs: root, pvs: sysPV + `,{"vg_name":"sys","pv_name":"/dev/sdb"}`,
			roots:   []string{"/dev/sys/root", "/dev/sda1"},
			wantErr: "Ambiguous guest root on the boot disk: /dev/sda1, /dev/sys/root",
		},
		{
			name: "device below the boot disk and a data disk", disks: boot + "," + raid, lvs: root + "," + old,
			pvs:   `{"vg_name":"sys","pv_name":"/dev/dm-7"},` + oldPV,
			roots: []string{"/dev/sys/root", "/dev/archive/old"}, want: "/dev/sys/root",
		},
		{
			name: "LVs are checked in sorted order", lvs: `{"vg_name":"sys","lv_name":"var"},` + root, pvs: sysPV,
			roots: []string{"/dev/sys/root"}, want: "/dev/sys/root",
			calls: []string{"/dev/sda1", "/dev/sda3", "/dev/sys/root", "/dev/sys/var"},
		},
		{
			name: "whole disk PV", disks: whole, lvs: root, pvs: `{"vg_name":"sys","pv_name":"/dev/sda"}`,
			roots: []string{"/dev/sys/root", "/dev/sys-root"}, want: "/dev/sys/root",
			calls: []string{"/dev/sys/root"},
		},
		{
			name: "nested mapper alias", lvs: root, pvs: `{"vg_name":"sys","pv_name":"/dev/dm-7"}`,
			roots:   []string{"/dev/sys/root", "/dev/sda1"},
			wantErr: "Ambiguous guest root on the boot disk: /dev/sda1, /dev/sys/root",
		},
		{
			name: "unmapped PV", lvs: root, pvs: `{"vg_name":"sys","pv_name":"/dev/sdc"}`,
			wantErr: `No backing disk for PV "/dev/sdc" in volume group "sys"`,
		},
		{
			name: "missing PV record", lvs: root, pvs: oldPV,
			wantErr: `No PV record for volume group "sys"`,
		},
		{
			name: "single off-disk root", lvs: old, pvs: oldPV,
			roots: []string{"/dev/archive/old"}, want: "/dev/archive/old",
		},
		{
			name: "multiple off-disk roots", lvs: old + "," + copyLV, pvs: oldPV,
			roots:   []string{"/dev/archive/old", "/dev/archive/copy"},
			wantErr: "Ambiguous guest root outside the boot disk: /dev/archive/copy, /dev/archive/old",
		},
		{
			name: "FortiGate stops at first partition", first: true, lvs: root, pvs: sysPV,
			roots: []string{"/dev/sda1", "/dev/sda3", "/dev/sys/root"}, want: "/dev/sda1",
			calls: []string{"/dev/sda1"},
		},
		{
			name: "inactive snapshot", lvs: snap + "," + root, pvs: sysPV,
			roots: []string{"/dev/sys/root", "/dev/sys/root_snap"}, want: "/dev/sys/root",
			calls: []string{"/dev/sda1", "/dev/sda3", "/dev/sys/root"},
		},
		{
			name: "btrfs home skipped", roots: []string{"/dev/sda1"}, want: "/dev/sda1",
			calls: []string{"/dev/sda1", "/dev/sda3"},
		},
		{
			name: "btrfs root", roots: []string{"/dev/sda2"}, want: "/dev/sda2",
		},
		{
			name: "btrfs top-level root", top: []string{"/dev/sda2"}, want: "/dev/sda2", opts: []string{"-o", "subvolid=5"},
			calls: []string{"/dev/sda1", "/dev/sda3", "/dev/sda2"},
		},
		{
			name: "btrfs top-level root after plain root", roots: []string{"/dev/sda1"}, top: []string{"/dev/sda2"},
			want: "/dev/sda1", calls: []string{"/dev/sda1", "/dev/sda3"},
		},
		{
			name: "btrfs top-level root after off-disk root", lvs: old, pvs: oldPV, roots: []string{"/dev/archive/old"},
			top: []string{"/dev/sda2"}, want: "/dev/archive/old", calls: []string{"/dev/sda1", "/dev/sda3", "/dev/archive/old"},
		},
		{
			name: "btrfs subvolume root beats off-disk root", lvs: old, pvs: oldPV, roots: []string{"/dev/sda2", "/dev/archive/old"},
			want: "/dev/sda2", calls: []string{"/dev/sda1", "/dev/sda2", "/dev/sda3"},
		},
		{
			name: "btrfs top-level root after off-disk root, first match", first: true, lvs: old, pvs: oldPV,
			roots: []string{"/dev/archive/old"}, top: []string{"/dev/sda2"}, want: "/dev/archive/old",
			calls: []string{"/dev/sda1", "/dev/sda3", "/dev/archive/old"},
		},
		{
			name: "btrfs top-level root not a root", top: []string{"/dev/sda2"}, fail: "top-no-match",
			wantErr: "Failed to determine the root partition", calls: []string{"/dev/sda1", "/dev/sda3", "/dev/sda2"},
		},
		{name: "resolver error", lvs: root, pvs: sysPV, fail: "resolve"},
		{name: "unresolved device skipped", lvs: root, pvs: sysPV, fail: "resolve-data", roots: []string{"/dev/sys/root"}, want: "/dev/sys/root"},
		{
			name: "shared device resolves once", disks: boot + "," + raid, lvs: root + "," + old,
			pvs: `{"vg_name":"sys","pv_name":"/dev/dm-7"},` + oldPV, fail: "resolve-once",
			roots:   []string{"/dev/sda1", "/dev/sys/root"},
			wantErr: `No backing disk for PV "/dev/dm-7" in volume group "sys"`,
		},
		{name: "LV permission error", lvs: root, pvs: sysPV, fail: "lstat"},
		{name: "btrfs error after match", roots: []string{"/dev/sda1"}, fail: "subvol"},
		{name: "predicate error before fallback", lvs: old, pvs: oldPV, fail: "match"},
		{name: "no matches", wantErr: "Failed to determine the root partition"},
		{name: "missing boot disk", disks: data, wantErr: "No disk with serial incus_root"},
		{name: "duplicate boot disk", disks: boot + "," + whole, wantErr: "Multiple disks with serial incus_root"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.disks == "" {
				tt.disks = boot + "," + data
			}

			var disks internalUtil.LSBLKOutput
			var lvs, pvs LVSOutput
			require.NoError(t, json.Unmarshal([]byte(`{"blockdevices":[`+tt.disks+`]}`), &disks))
			require.NoError(t, json.Unmarshal([]byte(`{"report":[{"lv":[`+tt.lvs+`]}]}`), &lvs))
			require.NoError(t, json.Unmarshal([]byte(`{"report":[{"pv":[`+tt.pvs+`]}]}`), &pvs))

			var calls []string
			probe := rootProbes{
				resolve: func(path string) (string, error) {
					if path == "/dev/mapper/crypt" {
						return "/dev/dm-7", nil
					}

					return path, nil
				},
				lstat: func(path string) (os.FileInfo, error) {
					if path == "/dev/sys/root_snap" {
						return nil, os.ErrNotExist
					}

					return nil, nil
				},
				subvol: func(_ context.Context, path string) (string, error) {
					if slices.Contains(tt.roots, path) {
						return "subvol=@", nil
					}

					if slices.Contains(tt.top, path) {
						return "subvolid=5", nil
					}

					return "", fmt.Errorf("%w: %s", errNoBTRFSRoot, path)
				},
				match: func(_ context.Context, path string, opts []string) (bool, error) {
					calls = append(calls, path)
					if slices.Contains(tt.top, path) {
						require.Equal(t, []string{"-o", "subvolid=5"}, opts)
						return tt.fail != "top-no-match", nil
					}

					return slices.Contains(tt.roots, path), nil
				},
			}

			switch tt.fail {
			case "resolve":
				probe.resolve = func(string) (string, error) { return "", os.ErrPermission }
			case "lstat":
				probe.lstat = func(string) (os.FileInfo, error) { return nil, os.ErrPermission }
			case "subvol":
				probe.subvol = func(context.Context, string) (string, error) { return "", os.ErrPermission }
			case "resolve-data":
				probe.resolve = func(path string) (string, error) {
					if path == "/dev/sdb" {
						return "", os.ErrPermission
					}

					return path, nil
				}

			case "resolve-once":
				// The first lookup of the shared device fails, later lookups succeed.
				failed := false
				probe.resolve = func(path string) (string, error) {
					if path == "/dev/mapper/crypt" {
						if !failed {
							failed = true
							return "", os.ErrPermission
						}

						return "/dev/dm-7", nil
					}

					return path, nil
				}

			case "match":
				probe.match = func(context.Context, string, []string) (bool, error) { return false, os.ErrPermission }
			}

			got, err := selectRoot(t.Context(), disks, lvs, pvs, !tt.first, probe)
			if tt.fail != "" && tt.want == "" && tt.wantErr == "" {
				require.ErrorIs(t, err, os.ErrPermission)
				return
			}

			if tt.calls != nil {
				require.Equal(t, tt.calls, calls)
			}

			if tt.wantErr != "" {
				require.EqualError(t, err, tt.wantErr)
				return
			}

			require.NoError(t, err)
			require.Equal(t, tt.want, got.path)
			if got.path == "/dev/sda1" || got.path == "/dev/sda2" {
				require.Equal(t, PARTITION_TYPE_PLAIN, got.kind)
				require.Equal(t, "/dev/sda", got.parent)
			} else {
				require.Equal(t, PARTITION_TYPE_LVM, got.kind)
				require.Equal(t, got.path, got.parent)
			}

			if tt.opts != nil {
				require.Equal(t, tt.opts, got.opts)
			} else if got.path == "/dev/sda2" {
				require.Equal(t, []string{"-o", "subvol=@"}, got.opts)
			}
		})
	}
}

func TestRootVGsAliasOrder(t *testing.T) {
	// Two lsblk paths of one device, one below the boot disk: the order of the paths must not decide.
	for _, alias := range []string{"/dev/mapper/crypt", "/dev/block/crypt"} {
		var disks internalUtil.LSBLKOutput
		var pvs LVSOutput
		require.NoError(t, json.Unmarshal([]byte(`{"blockdevices":[
			{"serial":"incus_root","path":"/dev/sda","children":[{"path":"`+alias+`"}]},
			{"serial":"incus_disk1","path":"/dev/sdb","children":[{"path":"/dev/dm-7"}]}
		]}`), &disks))
		require.NoError(t, json.Unmarshal([]byte(`{"report":[{"pv":[{"vg_name":"sys","pv_name":"/dev/dm-7"}]}]}`), &pvs))

		resolve := func(path string) (string, error) {
			if path == alias {
				return "/dev/dm-7", nil
			}

			return path, nil
		}

		for range 64 {
			groups, err := rootVGs(disks, pvs, resolve)
			require.NoError(t, err)
			require.Equal(t, map[string]bool{"sys": true}, groups, alias)
		}
	}
}

func TestRootVGsUnresolvedBootAlias(t *testing.T) {
	// The boot-disk alias of a PV does not resolve, its data-disk alias does: the VG must not become off-disk.
	var disks internalUtil.LSBLKOutput
	var pvs LVSOutput
	require.NoError(t, json.Unmarshal([]byte(`{"blockdevices":[
		{"serial":"incus_root","path":"/dev/sda","children":[{"path":"/dev/mapper/crypt"}]},
		{"serial":"incus_disk1","path":"/dev/sdb","children":[{"path":"/dev/dm-7"}]}
	]}`), &disks))
	require.NoError(t, json.Unmarshal([]byte(`{"report":[{"pv":[{"vg_name":"sys","pv_name":"/dev/dm-7"}]}]}`), &pvs))

	_, err := rootVGs(disks, pvs, func(path string) (string, error) {
		if path == "/dev/mapper/crypt" {
			return "", os.ErrPermission
		}

		return path, nil
	})
	require.ErrorIs(t, err, os.ErrPermission)
	require.ErrorContains(t, err, `Failed to resolve block device "/dev/mapper/crypt" of the boot disk`)
}

func TestRootCandidatesVGIdentity(t *testing.T) {
	disks := internalUtil.LSBLKOutput{}
	require.NoError(t, json.Unmarshal([]byte(`{"blockdevices":[
		{"serial":"incus_root","path":"/dev/sda","children":[{"name":"sda1","pkname":"sda","partn":1,"path":"/dev/sda1"}]},
		{"serial":"incus_disk1","path":"/dev/sdb"},
		{"serial":"incus_disk2","path":"/dev/sdc"}
	]}`), &disks))

	same := func(t *testing.T, lvs string, pvs string) ([]rootCandidate, []rootCandidate, error) {
		t.Helper()

		var lvReport, pvReport LVSOutput
		require.NoError(t, json.Unmarshal([]byte(`{"report":[{"lv":[`+lvs+`]}]}`), &lvReport))
		require.NoError(t, json.Unmarshal([]byte(`{"report":[{"pv":[`+pvs+`]}]}`), &pvReport))

		return rootCandidates(disks, lvReport, pvReport, func(path string) (string, error) { return path, nil })
	}

	// Two volume groups named ubuntu-vg, one on the boot disk and one on a data disk.
	_, _, err := same(t, `{"vg_name":"ubuntu-vg","vg_uuid":"A","lv_name":"swap"},{"vg_name":"ubuntu-vg","vg_uuid":"B","lv_name":"oldroot"}`,
		`{"vg_name":"ubuntu-vg","vg_uuid":"A","pv_name":"/dev/sda1"},{"vg_name":"ubuntu-vg","vg_uuid":"B","pv_name":"/dev/sdb"}`)
	require.EqualError(t, err, `Several volume groups have the name "ubuntu-vg"`)

	// The same name with another UUID only in the PV report.
	_, _, err = same(t, `{"vg_name":"sys","vg_uuid":"A","lv_name":"root"}`,
		`{"vg_name":"sys","vg_uuid":"A","pv_name":"/dev/sda1"},{"vg_name":"sys","vg_uuid":"C","pv_name":"/dev/sdc"}`)
	require.EqualError(t, err, `Several volume groups have the name "sys"`)

	// One UUID per name is accepted.
	boot, other, err := same(t, `{"vg_name":"sys","vg_uuid":"A","lv_name":"root"},{"vg_name":"data","vg_uuid":"D","lv_name":"old"}`,
		`{"vg_name":"sys","vg_uuid":"A","pv_name":"/dev/sda1"},{"vg_name":"data","vg_uuid":"D","pv_name":"/dev/sdb"}`)
	require.NoError(t, err)
	require.Equal(t, "/dev/sys/root", boot[len(boot)-1].path)
	require.Equal(t, "/dev/data/old", other[0].path)
}

func TestRootVGsOrphanPV(t *testing.T) {
	// A PV without a volume group on a data disk, with a boot alias that does not resolve: no VG is off-disk.
	var disks internalUtil.LSBLKOutput
	var pvs LVSOutput
	require.NoError(t, json.Unmarshal([]byte(`{"blockdevices":[
		{"serial":"incus_root","path":"/dev/sda","children":[{"path":"/dev/sda1"},{"path":"/dev/mapper/crypt"}]},
		{"serial":"incus_disk1","path":"/dev/sdb"}
	]}`), &disks))
	require.NoError(t, json.Unmarshal([]byte(`{"report":[{"pv":[{"vg_name":"sys","pv_name":"/dev/sda1"},{"vg_name":"","pv_name":"/dev/sdb"}]}]}`), &pvs))

	groups, err := rootVGs(disks, pvs, func(path string) (string, error) {
		if path == "/dev/mapper/crypt" {
			return "", os.ErrPermission
		}

		return path, nil
	})
	require.NoError(t, err)
	require.Equal(t, map[string]bool{"sys": true}, groups)
}
