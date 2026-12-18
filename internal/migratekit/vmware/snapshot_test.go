package vmware

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi/find"
	"github.com/vmware/govmomi/object"
	"github.com/vmware/govmomi/simulator"
	"github.com/vmware/govmomi/vim25"
	"github.com/vmware/govmomi/vim25/methods"
	"github.com/vmware/govmomi/vim25/mo"
	"github.com/vmware/govmomi/vim25/soap"
	"github.com/vmware/govmomi/vim25/types"
)

const testSnapshotName = "migration"

type snapshotHook struct {
	soap.RoundTripper

	readErr    error
	submitErr  error
	firstTask  *types.RemoveSnapshot_TaskResponse
	cancelWait context.CancelFunc

	removals []types.RemoveSnapshot_Task
	pending  types.ManagedObjectReference
	overlap  bool
}

func (h *snapshotHook) RoundTrip(ctx context.Context, req, res soap.HasFault) error {
	switch b := req.(type) {
	case *methods.RetrievePropertiesExBody:
		if h.readErr != nil {
			return h.readErr
		}
	case *methods.WaitForUpdatesExBody:
		if h.cancelWait != nil {
			h.cancelWait()
			h.cancelWait = nil
			return ctx.Err()
		}
	case *methods.RemoveSnapshot_TaskBody:
		h.overlap = h.overlap || h.pending.Value != ""
		h.removals = append(h.removals, *b.Req)
		if len(h.removals) == 1 {
			if h.submitErr != nil {
				return h.submitErr
			}

			if h.firstTask != nil {
				res.(*methods.RemoveSnapshot_TaskBody).Res = h.firstTask
				return nil
			}
		}
	}

	err := h.RoundTripper.RoundTrip(ctx, req, res)
	if err != nil {
		return err
	}

	switch b := res.(type) {
	case *methods.RemoveSnapshot_TaskBody:
		h.pending = b.Res.Returnval
	case *methods.WaitForUpdatesExBody:
		if h.pending.Value != "" && reportedSuccess(b.Res.Returnval, h.pending) {
			h.pending = types.ManagedObjectReference{}
		}
	}

	return nil
}

// Check the task update itself so a wait on a different task cannot satisfy the ordering check.
func reportedSuccess(set *types.UpdateSet, ref types.ManagedObjectReference) bool {
	if set == nil {
		return false
	}

	for _, filter := range set.FilterSet {
		for _, update := range filter.ObjectSet {
			if update.Obj != ref {
				continue
			}

			for _, change := range update.ChangeSet {
				info, ok := change.Val.(types.TaskInfo)
				if ok && info.State == types.TaskInfoStateSuccess {
					return true
				}
			}
		}
	}

	return false
}

func runSnapshotVM(t *testing.T, test func(context.Context, *object.VirtualMachine, *snapshotHook)) {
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

		test(ctx, vms[0], hook)
		return nil
	}))
}

func addSnapshot(t *testing.T, ctx context.Context, vm *object.VirtualMachine, name string) types.ManagedObjectReference {
	t.Helper()

	task, err := vm.CreateSnapshot(ctx, name, "", false, false)
	require.NoError(t, err)
	info, err := task.WaitForResult(ctx)
	require.NoError(t, err)
	require.NotNil(t, info)
	ref, ok := info.Result.(types.ManagedObjectReference)
	require.True(t, ok)
	return ref
}

func TestSweepSnapshots(t *testing.T) {
	runSnapshotVM(t, func(ctx context.Context, vm *object.VirtualMachine, h *snapshotHook) {
		addSnapshot(t, ctx, vm, testSnapshotName)
		addSnapshot(t, ctx, vm, "user")
		addSnapshot(t, ctx, vm, testSnapshotName)

		h.readErr = errors.New("Snapshot read failed")
		found, err := SweepSnapshots(ctx, vm, testSnapshotName)
		require.ErrorIs(t, err, h.readErr)
		require.Zero(t, found)
		h.readErr = nil

		h.submitErr = errors.New("Removal refused")
		found, err = SweepSnapshots(ctx, vm, testSnapshotName)
		require.ErrorIs(t, err, h.submitErr)
		require.Equal(t, 2, found)
		require.Len(t, h.removals, 1)
		h.submitErr = nil

		found, err = SweepSnapshots(ctx, vm, testSnapshotName)
		require.NoError(t, err)
		require.Equal(t, 2, found)
		found, err = SweepSnapshots(ctx, vm, testSnapshotName)
		require.NoError(t, err)
		require.Zero(t, found)
	})
}

func TestRemoveSnapshotsTree(t *testing.T) {
	runSnapshotVM(t, func(ctx context.Context, vm *object.VirtualMachine, h *snapshotHook) {
		root := addSnapshot(t, ctx, vm, testSnapshotName)
		user := addSnapshot(t, ctx, vm, "user")
		nested := addSnapshot(t, ctx, vm, testSnapshotName)
		leaf := addSnapshot(t, ctx, vm, "leaf")

		require.NoError(t, RemoveSnapshots(ctx, vm, testSnapshotName))
		require.Len(t, h.removals, 2)
		require.Equal(t, nested, h.removals[0].This)
		require.Equal(t, root, h.removals[1].This)
		require.False(t, h.overlap)
		require.Empty(t, h.pending)
		for _, req := range h.removals {
			require.False(t, req.RemoveChildren)
			require.NotNil(t, req.Consolidate)
			require.True(t, *req.Consolidate)
		}

		var state mo.VirtualMachine
		require.NoError(t, vm.Properties(ctx, vm.Reference(), []string{"snapshot"}, &state))
		require.NotNil(t, state.Snapshot)
		roots := state.Snapshot.RootSnapshotList
		require.Len(t, roots, 1)
		require.Equal(t, user, roots[0].Snapshot)
		children := roots[0].ChildSnapshotList
		require.Len(t, children, 1)
		require.Equal(t, leaf, children[0].Snapshot)
		require.Empty(t, children[0].ChildSnapshotList)
	})
}

func TestRemoveSnapshotsRead(t *testing.T) {
	runSnapshotVM(t, func(ctx context.Context, vm *object.VirtualMachine, h *snapshotHook) {
		require.NoError(t, RemoveSnapshots(ctx, vm, testSnapshotName))
		h.readErr = errors.New("Failed to read the snapshot property")
		require.ErrorIs(t, RemoveSnapshots(ctx, vm, testSnapshotName), h.readErr)
		require.Empty(t, h.removals)
	})
}

func TestRemoveSnapshotsSubmissionError(t *testing.T) {
	runSnapshotVM(t, func(ctx context.Context, vm *object.VirtualMachine, h *snapshotHook) {
		addSnapshot(t, ctx, vm, testSnapshotName)
		addSnapshot(t, ctx, vm, testSnapshotName)

		h.submitErr = errors.New("Removal rejected")
		require.ErrorIs(t, RemoveSnapshots(ctx, vm, testSnapshotName), h.submitErr)
		require.Len(t, h.removals, 1)
	})
}

func TestRemoveSnapshotsTaskError(t *testing.T) {
	runSnapshotVM(t, func(ctx context.Context, vm *object.VirtualMachine, h *snapshotHook) {
		root := addSnapshot(t, ctx, vm, testSnapshotName)
		nested := addSnapshot(t, ctx, vm, testSnapshotName)

		// Supply a failed task because the simulated removal returns success (simulator_snapshot.go:101-135): a
		// power-on of the running VM ends with an error (simulator/virtual_machine.go:2243-2252).
		power, err := methods.PowerOnVM_Task(ctx, h.RoundTripper, &types.PowerOnVM_Task{This: vm.Reference()})
		require.NoError(t, err)
		h.firstTask = &types.RemoveSnapshot_TaskResponse{Returnval: power.Returnval}

		require.Error(t, RemoveSnapshots(ctx, vm, testSnapshotName))
		require.Len(t, h.removals, 2)
		require.Equal(t, root, h.removals[1].This)
		remaining, err := vm.FindSnapshot(ctx, testSnapshotName)
		require.NoError(t, err)
		require.Equal(t, &nested, remaining)
	})
}

func TestRemoveSnapshotsCancelledWait(t *testing.T) {
	runSnapshotVM(t, func(ctx context.Context, vm *object.VirtualMachine, h *snapshotHook) {
		addSnapshot(t, ctx, vm, testSnapshotName)
		addSnapshot(t, ctx, vm, testSnapshotName)

		waitCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		h.cancelWait = cancel
		err := RemoveSnapshots(waitCtx, vm, testSnapshotName)
		require.ErrorIs(t, err, context.Canceled)
		require.Len(t, h.removals, 1)
		require.NotEmpty(t, h.pending)
		require.NoError(t, object.NewTask(vm.Client(), h.pending).Wait(ctx))
	})
}

func TestWaitTaskCancelled(t *testing.T) {
	runSnapshotVM(t, func(ctx context.Context, vm *object.VirtualMachine, h *snapshotHook) {
		task, err := vm.CreateSnapshot(ctx, testSnapshotName, "", false, false)
		require.NoError(t, err)

		waitCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		h.cancelWait = cancel
		_, err = WaitTask(waitCtx, task)
		require.ErrorIs(t, err, context.Canceled)
		require.NoError(t, task.Wait(ctx))
	})
}
