package vmware_nbdkit

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi/find"
	"github.com/vmware/govmomi/object"
	"github.com/vmware/govmomi/simulator"
	"github.com/vmware/govmomi/vim25"
	"github.com/vmware/govmomi/vim25/methods"
	"github.com/vmware/govmomi/vim25/mo"
	"github.com/vmware/govmomi/vim25/soap"
	"github.com/vmware/govmomi/vim25/types"

	"github.com/FuturFusion/migration-manager/internal/migratekit/target"
)

type snapshotHook struct {
	soap.RoundTripper

	createErr     error
	removals      int
	removeErr     error
	cancelWait    context.CancelFunc
	created       types.ManagedObjectReference
	removed       types.ManagedObjectReference
	waits         int
	waitsAtRemove int
}

func (h *snapshotHook) RoundTrip(ctx context.Context, req, res soap.HasFault) error {
	switch req.(type) {
	case *methods.CreateSnapshot_TaskBody:
		if h.createErr != nil {
			return h.createErr
		}
	case *methods.RemoveSnapshot_TaskBody:
		h.removals++
		h.waitsAtRemove = h.waits
		if h.removeErr != nil {
			return h.removeErr
		}
	case *methods.WaitForUpdatesExBody:
		h.waits++
		if h.cancelWait != nil {
			h.cancelWait()
			h.cancelWait = nil
			return ctx.Err()
		}
	}

	err := h.RoundTripper.RoundTrip(ctx, req, res)
	if err != nil {
		return err
	}

	switch b := res.(type) {
	case *methods.CreateSnapshot_TaskBody:
		h.created = b.Res.Returnval
	case *methods.RemoveSnapshot_TaskBody:
		h.removed = b.Res.Returnval
	}

	return nil
}

func runSnapshotServers(t *testing.T, test func(context.Context, *NbdkitServers, *snapshotHook)) {
	t.Helper()

	model := simulator.VPX()
	defer model.Remove()

	require.NoError(t, model.Run(func(ctx context.Context, c *vim25.Client) error {
		vms, err := find.NewFinder(c).VirtualMachineList(ctx, "/...")
		require.NoError(t, err)
		require.NotEmpty(t, vms)

		hook := &snapshotHook{RoundTripper: c.RoundTripper}
		c.RoundTripper = hook
		defer func() { c.RoundTripper = hook.RoundTripper }()

		servers := &NbdkitServers{
			VirtualMachine: vms[0],
			StatusCallback: func(string, bool) {},
		}
		test(ctx, servers, hook)
		return nil
	}))
}

func requireNoSnapshots(t *testing.T, ctx context.Context, vm *object.VirtualMachine) {
	t.Helper()

	var state mo.VirtualMachine
	require.NoError(t, vm.Properties(ctx, vm.Reference(), []string{"snapshot"}, &state))
	require.Nil(t, state.Snapshot)
}

func useRecoveryClock(t *testing.T) {
	t.Helper()

	saved := recoveryDefaults
	t.Cleanup(func() { recoveryDefaults = saved })
	var clock recoveryClock
	recoveryDefaults = clock.env()
}

func TestCreateSnapshotSubmission(t *testing.T) {
	useRecoveryClock(t)
	runSnapshotServers(t, func(ctx context.Context, s *NbdkitServers, h *snapshotHook) {
		h.createErr = errors.New("Lost create reply")
		err := s.Start(ctx, nil)
		require.ErrorIs(t, err, h.createErr)
		require.True(t, s.createUncertain)
		require.Nil(t, s.createTask)
		require.ErrorIs(t, err, ErrCreateOutcomeUnknown)
		var rec *StartRecovery
		require.ErrorAs(t, err, &rec)
		require.Equal(t, Recovery{Elapsed: 55 * time.Second, Confirmed: true, Unresolved: true}, rec.Recovery)

		h.createErr = soap.WrapSoapFault(&soap.Fault{Code: "ServerFaultCode", String: "Create refused"})
		err = s.Start(ctx, nil)
		require.ErrorIs(t, err, h.createErr)
		require.False(t, s.createUncertain)
		require.Nil(t, s.createTask)
		require.NotErrorIs(t, err, ErrCreateOutcomeUnknown)
		require.ErrorAs(t, err, &rec)
		require.Equal(t, Recovery{Confirmed: true}, rec.Recovery)
	})
}

func TestStartValidationFailure(t *testing.T) {
	runSnapshotServers(t, func(ctx context.Context, s *NbdkitServers, h *snapshotHook) {
		rejected := errors.New("Disk validation failed")
		err := s.Start(ctx, func([]*types.VirtualDisk) error { return rejected })
		require.ErrorIs(t, err, rejected)
		require.EqualError(t, err, "Failed to validate source disks: Disk validation failed")
		var rec *StartRecovery
		require.ErrorAs(t, err, &rec)
		require.True(t, rec.Confirmed)
		require.False(t, rec.Unresolved)
		requireNoSnapshots(t, ctx, s.VirtualMachine)
	})
}

func TestStartCleanupFailure(t *testing.T) {
	useRecoveryClock(t)
	runSnapshotServers(t, func(ctx context.Context, s *NbdkitServers, h *snapshotHook) {
		rejected := errors.New("Disk validation failed")
		h.removeErr = errors.New("Snapshot removal rejected")
		err := s.Start(target.WithFinalImport(ctx), func([]*types.VirtualDisk) error { return rejected })
		require.ErrorIs(t, err, rejected)
		require.ErrorIs(t, err, h.removeErr)
		require.ErrorIs(t, err, ErrSnapshotRemains)
		var rec *StartRecovery
		require.ErrorAs(t, err, &rec)
		require.Equal(t, Recovery{Elapsed: 55 * time.Second}, rec.Recovery)
		require.Equal(t, 7, h.removals)
	})
}

func TestStartCancelledCreate(t *testing.T) {
	useRecoveryClock(t)

	runSnapshotServers(t, func(ctx context.Context, s *NbdkitServers, h *snapshotHook) {
		startCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		h.cancelWait = cancel
		rewaits := 0
		waitTask := recoveryDefaults.waitTask
		recoveryDefaults.waitTask = func(ctx context.Context, task *object.Task) bool {
			// Only the original, interrupted wait should have run before recovery.
			rewaits++
			require.Equal(t, 1, h.waits)
			require.Equal(t, h.created, task.Reference())
			return waitTask(ctx, task)
		}

		s.StatusCallback = func(message string, _ bool) {
			require.NotEqual(t, "Done creating snapshot", message)
		}

		err := s.Start(startCtx, func([]*types.VirtualDisk) error { return errors.New("Unexpected disk validation") })
		require.NotEmpty(t, h.created)
		require.Equal(t, 1, rewaits)
		require.True(t, s.createUncertain)
		require.NotNil(t, s.createTask)
		require.Equal(t, h.created, s.createTask.Reference())
		var rec *StartRecovery
		require.ErrorAs(t, err, &rec)
		require.Equal(t, Recovery{Confirmed: true}, rec.Recovery)
		require.NoError(t, object.NewTask(s.VirtualMachine.Client(), h.created).Wait(ctx))
		require.ErrorIs(t, err, context.Canceled)
		requireNoSnapshots(t, ctx, s.VirtualMachine)
		require.GreaterOrEqual(t, h.waitsAtRemove, 2)
	})
}

func TestSnapshotRef(t *testing.T) {
	valid := types.ManagedObjectReference{Type: "VirtualMachineSnapshot", Value: "snapshot-1"}
	for _, tt := range []struct {
		name string
		info *types.TaskInfo
		ok   bool
	}{
		{"Nil info", nil, false},
		{"Nil result", &types.TaskInfo{}, false},
		{"Wrong result type", &types.TaskInfo{Result: "snapshot-1"}, false},
		{"Pointer result", &types.TaskInfo{Result: &valid}, false},
		{"Empty value", &types.TaskInfo{Result: types.ManagedObjectReference{Type: valid.Type}}, false},
		{"Wrong object type", &types.TaskInfo{Result: types.ManagedObjectReference{Type: "VirtualMachine", Value: valid.Value}}, false},
		{"Valid", &types.TaskInfo{Result: valid}, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ref, err := snapshotRef(tt.info)
			if !tt.ok {
				require.Error(t, err)
				return
			}

			require.NoError(t, err)
			require.Equal(t, valid, ref)
		})
	}
}

func TestRemoveSnapshotCancelledWait(t *testing.T) {
	runSnapshotServers(t, func(ctx context.Context, s *NbdkitServers, h *snapshotHook) {
		require.NoError(t, s.createSnapshot(ctx))
		removeCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		h.cancelWait = cancel
		s.StatusCallback = func(message string, _ bool) {
			require.NotEqual(t, "Done removing snapshot", message)
		}

		err := s.removeSnapshot(removeCtx)
		require.ErrorIs(t, err, context.Canceled)
		require.NotEmpty(t, h.removed)
		require.NoError(t, object.NewTask(s.VirtualMachine.Client(), h.removed).Wait(ctx))
	})
}
