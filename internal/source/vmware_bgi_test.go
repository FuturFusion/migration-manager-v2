package source

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi/find"
	"github.com/vmware/govmomi/object"
	"github.com/vmware/govmomi/simulator"
	"github.com/vmware/govmomi/vim25"
	"github.com/vmware/govmomi/vim25/mo"
	"github.com/vmware/govmomi/vim25/soap"
	"github.com/vmware/govmomi/vim25/types"
)

// methodHook records the vSphere methods that a test client calls, and lets the test fail or cancel one of them.
type methodHook struct {
	soap.RoundTripper

	mu    sync.Mutex
	calls []string
	hook  func(ctx context.Context, method string, req soap.HasFault) error
}

func (r *methodHook) RoundTrip(ctx context.Context, req, res soap.HasFault) error {
	method := strings.TrimSuffix(strings.TrimPrefix(fmt.Sprintf("%T", req), "*methods."), "Body")

	r.mu.Lock()
	r.calls = append(r.calls, method)
	hook := r.hook
	r.mu.Unlock()

	if hook != nil {
		err := hook(ctx, method, req)
		if err != nil {
			return err
		}
	}

	return r.RoundTripper.RoundTrip(ctx, req, res)
}

func (r *methodHook) set(hook func(ctx context.Context, method string, req soap.HasFault) error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.calls = nil
	r.hook = hook
}

func (r *methodHook) called(method string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	return slices.Contains(r.calls, method)
}

// runBackgroundImportTest runs f with a source, the first VM of a vcsim vCenter, its instance UUID and a method hook.
func runBackgroundImportTest(t *testing.T, f func(ctx context.Context, s *InternalVMwareSource, vm *object.VirtualMachine, id uuid.UUID, rt *methodHook)) {
	t.Helper()

	runInventoryModel(t, func(ctx context.Context, c *vim25.Client, model *simulator.Model) {
		s := inventoryTestSource(t, c)

		vms, err := find.NewFinder(c).VirtualMachineList(ctx, "/...")
		require.NoError(t, err)
		vm := vms[0]

		var props mo.VirtualMachine
		require.NoError(t, vm.Properties(ctx, vm.Reference(), []string{"config.instanceUuid"}, &props))

		rt := &methodHook{RoundTripper: c.RoundTripper}
		c.RoundTripper = rt
		defer func() { c.RoundTripper = rt.RoundTripper }()

		f(ctx, s, vm, uuid.MustParse(props.Config.InstanceUuid), rt)
	})
}

func vmPowerState(ctx context.Context, t *testing.T, vm *object.VirtualMachine) types.VirtualMachinePowerState {
	t.Helper()

	state, err := vm.PowerState(ctx)
	require.NoError(t, err)

	return state
}

func TestEnableBackgroundImportWithoutEligibleDisk(t *testing.T) {
	runBackgroundImportTest(t, func(ctx context.Context, s *InternalVMwareSource, vm *object.VirtualMachine, id uuid.UUID, rt *methodHook) {
		devices, err := vm.Device(ctx)
		require.NoError(t, err)
		disks := devices.SelectByType((*types.VirtualDisk)(nil))
		require.NotEmpty(t, disks)
		require.NoError(t, vm.RemoveDevice(ctx, true, disks...))

		rt.set(nil)
		require.NoError(t, s.EnableBackgroundImport(ctx, id))

		// Nothing to change, so the VM was never powered off.
		require.False(t, rt.called("ShutdownGuest"))
		require.False(t, rt.called("PowerOffVM_Task"))
		require.Equal(t, types.VirtualMachinePowerStatePoweredOn, vmPowerState(ctx, t, vm))
	})
}

func TestEnableBackgroundImportEnablesChangeTracking(t *testing.T) {
	runBackgroundImportTest(t, func(ctx context.Context, s *InternalVMwareSource, vm *object.VirtualMachine, id uuid.UUID, rt *methodHook) {
		require.NoError(t, s.EnableBackgroundImport(ctx, id))
		require.Equal(t, types.VirtualMachinePowerStatePoweredOn, vmPowerState(ctx, t, vm))

		var props mo.VirtualMachine
		require.NoError(t, vm.Properties(ctx, vm.Reference(), []string{"config.extraConfig"}, &props))
		values := map[string]any{}
		for _, opt := range props.Config.ExtraConfig {
			values[opt.GetOptionValue().Key] = opt.GetOptionValue().Value
		}

		require.Equal(t, "TRUE", values["ctkEnabled"])
		require.Equal(t, "TRUE", values["scsi0:0.ctkEnabled"])
	})
}

// failOnce fails the first call of each given method with its error.
func failOnce(errs map[string]error) func(ctx context.Context, method string, req soap.HasFault) error {
	failed := map[string]bool{}
	return func(ctx context.Context, method string, req soap.HasFault) error {
		err, ok := errs[method]
		if !ok || failed[method] {
			return nil
		}

		failed[method] = true
		return err
	}
}

func TestEnableBackgroundImportRestoresPowerState(t *testing.T) {
	errSnapshot := errors.New("injected snapshot failure")
	errReconfigure := errors.New("injected reconfigure failure")
	errPowerOn := errors.New("injected power-on failure")
	errWait := errors.New("injected wait failure")
	errState := errors.New("injected power state failure")

	cases := []struct {
		name      string
		hook      func(cancel context.CancelFunc) func(ctx context.Context, method string, req soap.HasFault) error
		wantErrs  []error
		wantAgain bool
		wantState types.VirtualMachinePowerState
	}{
		{
			name: "snapshot removal fails",
			hook: func(context.CancelFunc) func(context.Context, string, soap.HasFault) error {
				return failOnce(map[string]error{"RemoveAllSnapshots_Task": errSnapshot})
			},
			wantErrs:  []error{errSnapshot},
			wantState: types.VirtualMachinePowerStatePoweredOn,
		},
		{
			name: "reconfigure fails",
			hook: func(context.CancelFunc) func(context.Context, string, soap.HasFault) error {
				return failOnce(map[string]error{"ReconfigVM_Task": errReconfigure})
			},
			wantErrs:  []error{errReconfigure},
			wantState: types.VirtualMachinePowerStatePoweredOn,
		},
		{
			name: "the caller's context ends after the power-off",
			hook: func(cancel context.CancelFunc) func(context.Context, string, soap.HasFault) error {
				return func(ctx context.Context, method string, _ soap.HasFault) error {
					if method != "RemoveAllSnapshots_Task" {
						return nil
					}

					cancel()
					return ctx.Err()
				}
			},
			wantErrs:  []error{context.Canceled},
			wantState: types.VirtualMachinePowerStatePoweredOn,
		},
		{
			name: "the power-off reports an error after the VM went off",
			hook: func(context.CancelFunc) func(context.Context, string, soap.HasFault) error {
				var shutdown, waitFailed, stateFailed bool
				return func(ctx context.Context, method string, _ soap.HasFault) error {
					switch {
					case method == "ShutdownGuest":
						shutdown = true
					case shutdown && !waitFailed && method == "WaitForUpdatesEx":
						waitFailed = true
						return errWait
					case shutdown && !stateFailed && method == "RetrievePropertiesEx":
						stateFailed = true
						return errState
					}

					return nil
				}
			},
			wantErrs:  []error{errWait},
			wantState: types.VirtualMachinePowerStatePoweredOn,
		},
		{
			name: "the restore fails",
			hook: func(context.CancelFunc) func(context.Context, string, soap.HasFault) error {
				return failOnce(map[string]error{"PowerOnVM_Task": errPowerOn})
			},
			wantErrs:  []error{errPowerOn},
			wantAgain: true,
			wantState: types.VirtualMachinePowerStatePoweredOff,
		},
		{
			name: "the operation and the restore fail",
			hook: func(context.CancelFunc) func(context.Context, string, soap.HasFault) error {
				return failOnce(map[string]error{"RemoveAllSnapshots_Task": errSnapshot, "PowerOnVM_Task": errPowerOn})
			},
			wantErrs:  []error{errSnapshot, errPowerOn},
			wantAgain: true,
			wantState: types.VirtualMachinePowerStatePoweredOff,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			runBackgroundImportTest(t, func(ctx context.Context, s *InternalVMwareSource, vm *object.VirtualMachine, id uuid.UUID, rt *methodHook) {
				callCtx, cancel := context.WithCancel(ctx)
				defer cancel()

				rt.set(tc.hook(cancel))
				err := s.EnableBackgroundImport(callCtx, id)
				restoreTried := rt.called("PowerOnVM_Task")
				rt.set(nil)

				// The VM was on, so every exit after the power-off tries to power it on again.
				require.True(t, restoreTried)

				require.Error(t, err)
				for _, want := range tc.wantErrs {
					require.ErrorIs(t, err, want)
				}

				if tc.wantAgain {
					require.ErrorContains(t, err, "again")
				}

				require.Equal(t, tc.wantState, vmPowerState(ctx, t, vm))
			})
		})
	}
}

func TestEnableBackgroundImportKeepsPoweredOffVM(t *testing.T) {
	runBackgroundImportTest(t, func(ctx context.Context, s *InternalVMwareSource, vm *object.VirtualMachine, id uuid.UUID, rt *methodHook) {
		task, err := vm.PowerOff(ctx)
		require.NoError(t, err)
		require.NoError(t, task.Wait(ctx))

		rt.set(nil)
		require.NoError(t, s.EnableBackgroundImport(ctx, id))
		require.True(t, rt.called("ReconfigVM_Task"))
		require.False(t, rt.called("PowerOnVM_Task"))
		require.Equal(t, types.VirtualMachinePowerStatePoweredOff, vmPowerState(ctx, t, vm))
	})
}

func TestEnableBackgroundImportRefusesSuspendedVM(t *testing.T) {
	runBackgroundImportTest(t, func(ctx context.Context, s *InternalVMwareSource, vm *object.VirtualMachine, id uuid.UUID, rt *methodHook) {
		task, err := vm.Suspend(ctx)
		require.NoError(t, err)
		require.NoError(t, task.Wait(ctx))

		rt.set(nil)
		err = s.EnableBackgroundImport(ctx, id)
		require.ErrorContains(t, err, "power state")
		for _, method := range []string{"ShutdownGuest", "PowerOffVM_Task", "PowerOnVM_Task", "RemoveAllSnapshots_Task", "ReconfigVM_Task"} {
			require.False(t, rt.called(method), method)
		}

		require.Equal(t, types.VirtualMachinePowerStateSuspended, vmPowerState(ctx, t, vm))
	})
}
