package vmware_nbdkit

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi/vim25/types"

	"github.com/FuturFusion/migration-manager/internal/migratekit/target"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// cursorTargets returns two disk targets with a COMPLETE cursor each; the CBT of the second was reset since.
func cursorTargets(t *testing.T) (context.Context, []*target.DiskTarget) {
	t.Helper()
	disks := map[string]api.CursorDisk{}
	targets := make([]*target.DiskTarget, 0, 2)
	for i, snapshot := range []string{"uuid/2", "other/2"} {
		name := fmt.Sprintf("[ds] disk%d.vmdk", i)
		disks[name] = api.CursorDisk{State: api.CursorComplete, ChangeID: "uuid/1"}
		device := filepath.Join(t.TempDir(), fmt.Sprintf("mmv2-refuse-%d-%d", os.Getpid(), i))
		require.NoError(t, os.WriteFile(device, nil, 0o600))
		disk := &types.VirtualDisk{}
		disk.Backing = &types.VirtualDiskFlatVer2BackingInfo{VirtualDeviceFileBackingInfo: types.VirtualDeviceFileBackingInfo{FileName: name}, ChangeId: snapshot}
		targets = append(targets, &target.DiskTarget{Disk: disk, DeviceTarget: device})
	}

	return target.WithCursors(context.Background(), disks, nil), targets
}

// A forbidden pass copies no disk when one disk is refused, in any position and also after the error of another disk.
func TestCopyJobsRefusesFullCopies(t *testing.T) {
	ctx, targets := cursorTargets(t)
	incremental, refused := targets[0], targets[1]
	missing := &target.DiskTarget{Disk: incremental.Disk, DeviceTarget: filepath.Join(t.TempDir(), "missing")}
	jobs := func(disks ...*target.DiskTarget) []diskJob {
		list := make([]diskJob, 0, len(disks))
		for _, d := range disks {
			list = append(list, diskJob{target: d})
		}

		return list
	}

	var copies atomic.Int32
	count := func(context.Context, diskJob) error {
		copies.Add(1)
		return nil
	}

	forbidden := target.WithFullCopyForbidden(ctx)
	for _, order := range [][]*target.DiskTarget{{incremental, refused}, {refused, incremental}, {missing, refused}} {
		var refusal *target.FinalFullCopyError
		require.ErrorAs(t, copyJobs(forbidden, jobs(order...), 2, func() {}, count), &refusal)
		require.Equal(t, target.FinalFullCopyError{Disk: "[ds] disk1.vmdk", Reason: target.ReasonCBTReset}, *refusal)
	}

	// Another error alone still stops the pass before any copy, without a refusal.
	err := copyJobs(forbidden, jobs(missing, incremental), 2, func() {}, count)
	require.ErrorIs(t, err, os.ErrNotExist)
	require.Zero(t, copies.Load())

	require.NoError(t, copyJobs(forbidden, jobs(incremental), 2, func() {}, count))
	require.Equal(t, int32(1), copies.Load())
	require.NoError(t, copyJobs(ctx, jobs(incremental, refused), 2, func() {}, count))
	require.Equal(t, int32(3), copies.Load())
}

// connectCounter counts the connections to a disk target.
type connectCounter struct {
	*target.DiskTarget
	connects int
}

func (c *connectCounter) Connect(context.Context) error {
	c.connects++
	return nil
}

// SyncToTarget refuses a forbidden full copy before it connects the target.
func TestSyncToTargetRefusesBeforeConnect(t *testing.T) {
	ctx, targets := cursorTargets(t)
	c := &connectCounter{DiskTarget: targets[1]}
	s := &NbdkitServer{Disk: targets[1].Disk}
	err := s.SyncToTarget(target.WithFullCopyForbidden(ctx), c, false, nil)
	require.ErrorAs(t, err, new(*target.FinalFullCopyError))
	require.Zero(t, c.connects)
}
