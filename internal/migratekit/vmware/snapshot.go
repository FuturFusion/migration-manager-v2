package vmware

import (
	"context"
	"errors"
	"fmt"

	"github.com/vmware/govmomi/object"
	"github.com/vmware/govmomi/vim25/methods"
	"github.com/vmware/govmomi/vim25/mo"
	"github.com/vmware/govmomi/vim25/progress"
	"github.com/vmware/govmomi/vim25/types"
)

// WaitTask waits for the task and returns an error unless the task ended with success. govmomi returns no error for a
// wait whose context was cancelled, so the context is checked after the wait. The task info is returned on every path.
func WaitTask(ctx context.Context, task *object.Task, s ...progress.Sinker) (*types.TaskInfo, error) {
	info, err := task.WaitForResult(ctx, s...)
	if err != nil {
		return info, err
	}

	err = ctx.Err()
	if err != nil {
		return info, err
	}

	if info == nil || info.State != types.TaskInfoStateSuccess {
		return info, errors.New("Task did not complete")
	}

	return info, nil
}

// TaskFinished reports whether the task info shows that the task ended, with success or with an error.
func TaskFinished(info *types.TaskInfo) bool {
	return info != nil && (info.State == types.TaskInfoStateSuccess || info.State == types.TaskInfoStateError)
}

// RemoveSnapshots removes every snapshot of the VM with the given name.
func RemoveSnapshots(ctx context.Context, vm *object.VirtualMachine, name string) error {
	_, err := SweepSnapshots(ctx, vm, name)
	return err
}

// SweepSnapshots counts all matches before removing them, children first, and waits for each removal
// before it starts the next one. A removal keeps the children of the snapshot and consolidates the disks.
// A removal that ended with an error does not prevent the next removal. A submission error or a wait error
// without a finished task stops the loop, so that no removal overlaps a removal in an unknown state.
func SweepSnapshots(ctx context.Context, vm *object.VirtualMachine, name string) (found int, err error) {
	var o mo.VirtualMachine
	err = vm.Properties(ctx, vm.Reference(), []string{"snapshot"}, &o)
	if err != nil {
		return 0, fmt.Errorf("Failed to list the snapshots of VM %q: %w", vm.Reference().Value, err)
	}

	if o.Snapshot == nil {
		return 0, nil
	}

	refs := snapshotsNamed(o.Snapshot.RootSnapshotList, name)
	var errs []error
	for _, ref := range refs {
		req := types.RemoveSnapshot_Task{This: ref, RemoveChildren: false, Consolidate: types.NewBool(true)}
		res, err := methods.RemoveSnapshot_Task(ctx, vm.Client(), &req)
		if err != nil {
			errs = append(errs, fmt.Errorf("Failed to remove snapshot %q: %w", ref.Value, err))
			break
		}

		info, err := WaitTask(ctx, object.NewTask(vm.Client(), res.Returnval))
		if err != nil {
			errs = append(errs, fmt.Errorf("Failed to remove snapshot %q: %w", ref.Value, err))
			if !TaskFinished(info) {
				break
			}
		}
	}

	return len(refs), errors.Join(errs...)
}

// snapshotsNamed returns the snapshots in the tree with the given name, each child before its parent.
func snapshotsNamed(tree []types.VirtualMachineSnapshotTree, name string) []types.ManagedObjectReference {
	var refs []types.ManagedObjectReference
	for _, node := range tree {
		refs = append(refs, snapshotsNamed(node.ChildSnapshotList, name)...)
		if node.Name == name {
			refs = append(refs, node.Snapshot)
		}
	}

	return refs
}
