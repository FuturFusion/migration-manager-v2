package target

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi/vim25/types"

	"github.com/FuturFusion/migration-manager/shared/api"
)

// noDataTarget is a disk target whose data does not exist.
type noDataTarget struct{ *DiskTarget }

func (noDataTarget) Exists(context.Context) (bool, error) { return false, nil }

func TestFullCopyForbidden(t *testing.T) {
	const name = "[ds] vm.vmdk"
	tests := []struct {
		name       string
		store      bool
		noData     bool
		cursor     string
		snapshot   string
		wantFull   bool
		wantClean  bool
		wantErr    string
		wantReason string
	}{
		{"store, no target data", true, true, "uuid/1", "uuid/2", true, true, "", ReasonNoTargetData},
		{"store, no cursor", true, false, "", "uuid/2", true, false, "", ReasonNoCursor},
		{"store, CBT reset", true, false, "uuid/1", "other/2", true, false, "", ReasonCBTReset},
		{"store, CBT off", true, false, "uuid/1", "", true, false, "", ReasonNoCBT},
		{"store, unreadable change ID", true, false, "uuid/1", "garbage", true, false, "", ReasonNoCBT},
		{"store, incremental", true, false, "uuid/1", "uuid/2", false, false, "", ""},
		{"legacy, CBT off", false, false, "uuid/1", "", true, false, "", ReasonNoCBT},
		{"legacy, unreadable change ID", false, false, "uuid/1", "garbage", true, false, "", ReasonNoCBT},
		{"legacy, CBT reset", false, false, "uuid/1", "other/2", true, false, "", ReasonCBTReset},
	}

	for i, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			device := filepath.Join(t.TempDir(), fmt.Sprintf("mmv2-final-%d-%d", os.Getpid(), i))
			require.NoError(t, os.WriteFile(device, nil, 0o600))
			ctx := context.Background()
			if tc.store {
				disks := map[string]api.CursorDisk{}
				if tc.cursor != "" {
					disks[name] = api.CursorDisk{State: api.CursorComplete, ChangeID: tc.cursor}
				}

				ctx = WithCursors(ctx, disks, nil)
			} else {
				cursor := ChangeIDPathForDevice(device)
				t.Cleanup(func() { _ = os.RemoveAll(cursor) })
				require.NoError(t, os.WriteFile(cursor, []byte(tc.cursor), 0o600))
			}

			disk := &types.VirtualDisk{}
			disk.Backing = &types.VirtualDiskFlatVer2BackingInfo{VirtualDeviceFileBackingInfo: types.VirtualDeviceFileBackingInfo{FileName: name}, ChangeId: tc.snapshot}
			var d Target = &DiskTarget{Disk: disk, DeviceTarget: device}
			if tc.noData {
				d = noDataTarget{&DiskTarget{Disk: disk, DeviceTarget: device}}
			}

			// Without the mark the decision is unchanged.
			full, clean, err := NeedsFullCopy(ctx, d)
			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
				require.Equal(t, tc.wantFull, full)
				require.Equal(t, tc.wantClean, clean)
			}

			// With the mark every full copy is refused with its reason.
			full, clean, err = NeedsFullCopy(WithFullCopyForbidden(ctx), d)
			require.False(t, full)
			require.False(t, clean)
			if tc.wantReason == "" {
				require.NoError(t, err)
				return
			}

			var refusal *FinalFullCopyError
			require.ErrorAs(t, err, &refusal)
			require.Equal(t, FinalFullCopyError{Disk: name, Reason: tc.wantReason}, *refusal)
		})
	}
}

// A disk whose backing has no change ID copies in full, and a pass that forbids a full copy refuses it.
func TestFullCopyWithoutChangeIDBacking(t *testing.T) {
	device := filepath.Join(t.TempDir(), fmt.Sprintf("mmv2-flat1-%d", os.Getpid()))
	require.NoError(t, os.WriteFile(device, nil, 0o600))
	cursor := ChangeIDPathForDevice(device)
	t.Cleanup(func() { _ = os.RemoveAll(cursor) })
	require.NoError(t, os.WriteFile(cursor, []byte("uuid/1"), 0o600))

	disk := &types.VirtualDisk{}
	disk.Backing = &types.VirtualDiskFlatVer1BackingInfo{VirtualDeviceFileBackingInfo: types.VirtualDeviceFileBackingInfo{FileName: "[ds] old.vmdk"}}
	d := &DiskTarget{Disk: disk, DeviceTarget: device}

	full, clean, err := NeedsFullCopy(context.Background(), d)
	require.NoError(t, err)
	require.True(t, full)
	require.False(t, clean)

	_, _, err = NeedsFullCopy(WithFullCopyForbidden(context.Background()), d)
	var refusal *FinalFullCopyError
	require.ErrorAs(t, err, &refusal)
	require.Equal(t, FinalFullCopyError{Disk: "[ds] old.vmdk", Reason: ReasonNoCBT}, *refusal)
}
