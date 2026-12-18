package source

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi/find"
	"github.com/vmware/govmomi/object"
	"github.com/vmware/govmomi/simulator"
	"github.com/vmware/govmomi/vim25"
	"github.com/vmware/govmomi/vim25/methods"
	"github.com/vmware/govmomi/vim25/mo"
	"github.com/vmware/govmomi/vim25/soap"
	"github.com/vmware/govmomi/vim25/types"

	"github.com/FuturFusion/migration-manager/internal"
	"github.com/FuturFusion/migration-manager/internal/ptr"
)

// methods returns the vSphere methods called since the last set.
func (r *methodHook) methods() []string {
	r.mu.Lock()
	defer r.mu.Unlock()

	return slices.Clone(r.calls)
}

// identityTestVM is a VM of the simulator with its instance UUID and inventory path.
type identityTestVM struct {
	vm   *object.VirtualMachine
	id   uuid.UUID
	path string
}

// runIdentityTest runs f with a source, two VMs of the same folder and a method hook.
func runIdentityTest(t *testing.T, f func(ctx context.Context, c *vim25.Client, s *InternalVMwareSource, a identityTestVM, b identityTestVM, rt *methodHook)) {
	t.Helper()

	runInventoryModel(t, func(ctx context.Context, c *vim25.Client, _ *simulator.Model) {
		s := inventoryTestSource(t, c)
		vms, err := find.NewFinder(c).VirtualMachineList(ctx, "/DC0/vm/*")
		require.NoError(t, err)
		require.GreaterOrEqual(t, len(vms), 2)

		pick := func(vm *object.VirtualMachine) identityTestVM {
			var props mo.VirtualMachine
			require.NoError(t, vm.Properties(ctx, vm.Reference(), []string{"config.instanceUuid"}, &props))
			return identityTestVM{vm: vm, id: uuid.MustParse(props.Config.InstanceUuid), path: vm.InventoryPath}
		}

		a, b := pick(vms[0]), pick(vms[1])
		require.NotEqual(t, a.id, b.id)
		require.NotEqual(t, a.vm.Reference(), b.vm.Reference())

		rt := &methodHook{RoundTripper: c.RoundTripper}
		c.RoundTripper = rt
		defer func() { c.RoundTripper = rt.RoundTripper }()

		f(ctx, c, s, a, b, rt)
	})
}

// shareInstanceUUID gives VM b the instance UUID of VM a.
func shareInstanceUUID(ctx context.Context, t *testing.T, c *vim25.Client, a identityTestVM, b identityTestVM) {
	t.Helper()

	task, err := b.vm.Reconfigure(ctx, types.VirtualMachineConfigSpec{InstanceUuid: a.id.String()})
	require.NoError(t, err)
	require.NoError(t, task.Wait(ctx))

	refs, err := object.NewSearchIndex(c).FindAllByUuid(ctx, nil, a.id.String(), true, ptr.To(true))
	require.NoError(t, err)
	require.Len(t, refs, 2)
}

func powerState(ctx context.Context, t *testing.T, vm *object.VirtualMachine) types.VirtualMachinePowerState {
	t.Helper()

	state, err := vm.PowerState(ctx)
	require.NoError(t, err)
	return state
}

func snapshotCount(ctx context.Context, t *testing.T, vm *object.VirtualMachine) int {
	t.Helper()

	var props mo.VirtualMachine
	require.NoError(t, vm.Properties(ctx, vm.Reference(), []string{"snapshot"}, &props))
	if props.Snapshot == nil {
		return 0
	}

	return len(props.Snapshot.RootSnapshotList)
}

func TestVMOperationsFollowInstanceUUID(t *testing.T) {
	runIdentityTest(t, func(ctx context.Context, c *vim25.Client, s *InternalVMwareSource, a identityTestVM, b identityTestVM, rt *methodHook) {
		for _, vm := range []*object.VirtualMachine{a.vm, b.vm} {
			task, err := vm.CreateSnapshot(ctx, internal.IncusSnapshotName, "", false, false)
			require.NoError(t, err)
			require.NoError(t, task.Wait(ctx))
		}

		// VM a moves away from its path, and VM b takes that path.
		for _, step := range []struct {
			vm   *object.VirtualMachine
			name string
		}{{a.vm, "moved-away"}, {b.vm, a.vm.Name()}} {
			task, err := step.vm.Rename(ctx, step.name)
			require.NoError(t, err)
			require.NoError(t, task.Wait(ctx))
		}

		atOldPath, err := find.NewFinder(c).VirtualMachine(ctx, a.path)
		require.NoError(t, err)
		require.Equal(t, b.vm.Reference(), atOldPath.Reference())

		require.Equal(t, types.VirtualMachinePowerStatePoweredOn, powerState(ctx, t, a.vm))
		require.Equal(t, types.VirtualMachinePowerStatePoweredOn, powerState(ctx, t, b.vm))

		require.NoError(t, s.PowerOffVM(ctx, a.id))
		require.Equal(t, types.VirtualMachinePowerStatePoweredOff, powerState(ctx, t, a.vm))
		require.Equal(t, types.VirtualMachinePowerStatePoweredOn, powerState(ctx, t, b.vm))

		running, err := s.IsRunning(ctx, a.id)
		require.NoError(t, err)
		require.False(t, running)

		// With VM b off, a power-on of VM a must not start VM b.
		task, err := b.vm.PowerOff(ctx)
		require.NoError(t, err)
		require.NoError(t, task.Wait(ctx))
		require.NoError(t, s.PowerOnVM(ctx, a.id))
		require.Equal(t, types.VirtualMachinePowerStatePoweredOn, powerState(ctx, t, a.vm))
		require.Equal(t, types.VirtualMachinePowerStatePoweredOff, powerState(ctx, t, b.vm))

		running, err = s.IsRunning(ctx, a.id)
		require.NoError(t, err)
		require.True(t, running)

		require.NoError(t, s.DeleteVMSnapshot(ctx, a.id, internal.IncusSnapshotName))
		require.Equal(t, 0, snapshotCount(ctx, t, a.vm))
		require.Equal(t, 1, snapshotCount(ctx, t, b.vm))

		dump, err := s.DumpVM(ctx, a.id)
		require.NoError(t, err)
		require.Equal(t, a.vm.Reference(), dump.Self)
	})
}

func TestVMInstanceUUIDResolution(t *testing.T) {
	t.Run("Unique", func(t *testing.T) {
		runIdentityTest(t, func(ctx context.Context, _ *vim25.Client, s *InternalVMwareSource, a identityTestVM, _ identityTestVM, rt *methodHook) {
			var search *types.FindAllByUuid
			rt.set(func(_ context.Context, method string, req soap.HasFault) error {
				body, ok := req.(*methods.FindAllByUuidBody)
				if ok {
					search = body.Req
				}

				return nil
			})

			vm, err := s.resolveVMByInstanceUUID(ctx, a.id)
			require.NoError(t, err)
			require.Equal(t, a.vm.Reference(), vm.Reference())
			require.Equal(t, []string{"FindAllByUuid"}, rt.methods())
			require.NotNil(t, search)
			require.Equal(t, a.id.String(), search.Uuid)
			require.Nil(t, search.Datacenter)
			require.True(t, search.VmSearch)
			require.Equal(t, ptr.To(true), search.InstanceUuid)
		})
	})

	t.Run("Missing", func(t *testing.T) {
		runIdentityTest(t, func(ctx context.Context, _ *vim25.Client, s *InternalVMwareSource, _ identityTestVM, _ identityTestVM, _ *methodHook) {
			id := uuid.New()
			vm, err := s.resolveVMByInstanceUUID(ctx, id)
			require.Nil(t, vm)
			require.ErrorIs(t, err, errVMNotFound)
			require.ErrorContains(t, err, id.String())
			require.True(t, IsVMwareNotFoundErr(err))
			require.True(t, IsVMwareNotFoundErr(fmt.Errorf("Wrapped: %w", err)))
			require.NotErrorIs(t, err, errVMAmbiguous)
		})
	})

	t.Run("Ambiguous", func(t *testing.T) {
		runIdentityTest(t, func(ctx context.Context, c *vim25.Client, s *InternalVMwareSource, a identityTestVM, b identityTestVM, _ *methodHook) {
			shareInstanceUUID(ctx, t, c, a, b)
			vm, err := s.resolveVMByInstanceUUID(ctx, a.id)
			require.Nil(t, vm)
			require.ErrorIs(t, err, errVMAmbiguous)
			require.ErrorContains(t, err, a.id.String())
			require.ErrorContains(t, err, "(2 matches)")
			require.False(t, IsVMwareNotFoundErr(err))
		})
	})

	t.Run("Search failure", func(t *testing.T) {
		runIdentityTest(t, func(ctx context.Context, _ *vim25.Client, s *InternalVMwareSource, a identityTestVM, _ identityTestVM, rt *methodHook) {
			failure := errors.New("search failed")
			rt.set(func(_ context.Context, method string, _ soap.HasFault) error {
				if method == "FindAllByUuid" {
					return failure
				}

				return nil
			})

			vm, err := s.resolveVMByInstanceUUID(ctx, a.id)
			require.Nil(t, vm)
			require.ErrorIs(t, err, failure)
			require.False(t, IsVMwareNotFoundErr(err))
		})
	})

	t.Run("Other errors", func(t *testing.T) {
		require.True(t, IsVMwareNotFoundErr(fmt.Errorf("Wrapped: %w", &find.NotFoundError{})))
		require.False(t, IsVMwareNotFoundErr(nil))
		require.False(t, IsVMwareNotFoundErr(errors.New("other")))
	})
}

// identityConsumers calls every source operation that selects a VM by its instance UUID.
func identityConsumers(s *InternalVMwareSource) map[string]func(ctx context.Context, id uuid.UUID) error {
	return map[string]func(ctx context.Context, id uuid.UUID) error{
		"PowerOffVM": s.PowerOffVM,
		"PowerOnVM":  s.PowerOnVM,
		"IsRunning": func(ctx context.Context, id uuid.UUID) error {
			_, err := s.IsRunning(ctx, id)
			return err
		},
		"DeleteVMSnapshot": func(ctx context.Context, id uuid.UUID) error {
			return s.DeleteVMSnapshot(ctx, id, internal.IncusSnapshotName)
		},
		"DumpVM": func(ctx context.Context, id uuid.UUID) error {
			_, err := s.DumpVM(ctx, id)
			return err
		},
		"EnableBackgroundImport": s.EnableBackgroundImport,
		"GetBackgroundImport": func(ctx context.Context, id uuid.UUID) error {
			_, err := s.GetBackgroundImport(ctx, id)
			return err
		},
		"vmDatastores": func(ctx context.Context, id uuid.UUID) error {
			_, err := s.vmDatastores(ctx, id)
			return err
		},
	}
}

func TestVMOperationsRejectAmbiguousUUID(t *testing.T) {
	runIdentityTest(t, func(ctx context.Context, c *vim25.Client, s *InternalVMwareSource, a identityTestVM, b identityTestVM, rt *methodHook) {
		for _, vm := range []*object.VirtualMachine{a.vm, b.vm} {
			task, err := vm.CreateSnapshot(ctx, internal.IncusSnapshotName, "", false, false)
			require.NoError(t, err)
			require.NoError(t, task.Wait(ctx))
		}

		shareInstanceUUID(ctx, t, c, a, b)
		for name, call := range identityConsumers(s) {
			rt.set(nil)
			err := call(ctx, a.id)
			require.ErrorIs(t, err, errVMAmbiguous, name)
			require.False(t, IsVMwareNotFoundErr(err), name)
			require.Equal(t, []string{"FindAllByUuid"}, rt.methods(), name)
		}

		// Neither VM changed.
		for _, vm := range []*object.VirtualMachine{a.vm, b.vm} {
			require.Equal(t, types.VirtualMachinePowerStatePoweredOn, powerState(ctx, t, vm))
			require.Equal(t, 1, snapshotCount(ctx, t, vm))
		}
	})
}

func TestVMOperationsMissingUUID(t *testing.T) {
	runIdentityTest(t, func(ctx context.Context, _ *vim25.Client, s *InternalVMwareSource, _ identityTestVM, _ identityTestVM, rt *methodHook) {
		id := uuid.New()
		for name, call := range identityConsumers(s) {
			rt.set(nil)
			err := call(ctx, id)
			require.ErrorIs(t, err, errVMNotFound, name)
			require.True(t, IsVMwareNotFoundErr(err), name)
			require.Equal(t, []string{"FindAllByUuid"}, rt.methods(), name)
		}
	})
}
