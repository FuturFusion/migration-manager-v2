package source

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi/object"
	"github.com/vmware/govmomi/vim25/methods"
	"github.com/vmware/govmomi/vim25/soap"
	"github.com/vmware/govmomi/vim25/types"
)

// ignoredShutdown acknowledges the shutdown request but leaves the VM running.
type ignoredShutdown struct {
	soap.RoundTripper

	ctx      context.Context
	req      soap.HasFault
	received time.Time
	deadline time.Time
}

func (r *ignoredShutdown) RoundTrip(ctx context.Context, req, res soap.HasFault) error {
	body, ok := res.(*methods.ShutdownGuestBody)
	if !ok {
		return r.RoundTripper.RoundTrip(ctx, req, res)
	}

	r.ctx = ctx
	r.req = req
	r.received = time.Now()
	r.deadline, _ = ctx.Deadline()
	body.Res = &types.ShutdownGuestResponse{}
	return nil
}

func (r *ignoredShutdown) requireTimeout(t *testing.T, err error, start time.Time, timeout time.Duration) {
	t.Helper()

	require.ErrorContains(t, err, fmt.Sprintf("Could not confirm that the source VM was powered off within %s (source connection_timeout). The VM may still shut down later. Check its power state in vSphere before retrying: ", timeout))
	require.WithinRange(t, r.deadline, start.Add(timeout), r.received.Add(timeout))
}

func runPowerOffTest(t *testing.T, timeout time.Duration, f func(ctx context.Context, s *InternalVMwareSource, vm *object.VirtualMachine, id uuid.UUID, rt *methodHook, shutdown *ignoredShutdown)) {
	t.Helper()

	runBackgroundImportTest(t, func(ctx context.Context, s *InternalVMwareSource, vm *object.VirtualMachine, id uuid.UUID, rt *methodHook) {
		ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()

		s.connectionTimeout = timeout
		shutdown := &ignoredShutdown{RoundTripper: rt.RoundTripper}
		rt.RoundTripper = shutdown
		defer func() { rt.RoundTripper = shutdown.RoundTripper }()

		f(ctx, s, vm, id, rt, shutdown)
	})
}

func TestPowerOffVMTimeout(t *testing.T) {
	const timeout = time.Second
	runPowerOffTest(t, timeout, func(ctx context.Context, s *InternalVMwareSource, vm *object.VirtualMachine, _ uuid.UUID, rt *methodHook, shutdown *ignoredShutdown) {
		start := time.Now()
		err := s.powerOffVM(ctx, vm)
		shutdown.requireTimeout(t, err, start, timeout)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.NoError(t, ctx.Err())
		require.True(t, rt.called("ShutdownGuest"))
		require.True(t, rt.called("WaitForUpdatesEx"))
		require.False(t, rt.called("PowerOffVM_Task"))
		require.Equal(t, types.VirtualMachinePowerStatePoweredOn, vmPowerState(ctx, t, vm))
	})
}

func TestPowerOffVMCallerCanceled(t *testing.T) {
	runPowerOffTest(t, time.Minute, func(ctx context.Context, s *InternalVMwareSource, vm *object.VirtualMachine, _ uuid.UUID, rt *methodHook, _ *ignoredShutdown) {
		caller, cancel := context.WithCancel(ctx)
		defer cancel()

		rt.set(func(ctx context.Context, method string, _ soap.HasFault) error {
			if method == "WaitForUpdatesEx" {
				cancel()
				return ctx.Err()
			}

			return nil
		})

		err := s.powerOffVM(caller, vm)
		require.ErrorIs(t, err, context.Canceled)
		require.NotContains(t, err.Error(), "source connection_timeout")
		require.True(t, rt.called("CancelWaitForUpdates"))
		require.Equal(t, types.VirtualMachinePowerStatePoweredOn, vmPowerState(ctx, t, vm))
	})
}

func TestPowerOffVMLateShutdown(t *testing.T) {
	runPowerOffTest(t, time.Second, func(ctx context.Context, s *InternalVMwareSource, vm *object.VirtualMachine, _ uuid.UUID, rt *methodHook, shutdown *ignoredShutdown) {
		var checks int
		var firstDeadline time.Time
		rt.set(func(checkCtx context.Context, method string, _ soap.HasFault) error {
			if method != "RetrievePropertiesEx" {
				return nil
			}

			checks++
			deadline, ok := checkCtx.Deadline()
			require.True(t, ok)
			require.NoError(t, checkCtx.Err())
			if checks == 1 {
				firstDeadline = deadline
				return nil
			}

			require.NotNil(t, shutdown.ctx)
			require.Equal(t, firstDeadline, shutdown.deadline)
			require.ErrorIs(t, shutdown.ctx.Err(), context.DeadlineExceeded)
			require.WithinRange(t, deadline, firstDeadline.Add(s.connectionTimeout), time.Now().Add(s.connectionTimeout))

			// Complete the saved shutdown before the re-check (simulator/virtual_machine.go:3293-3323).
			return shutdown.RoundTripper.RoundTrip(ctx, shutdown.req, &methods.ShutdownGuestBody{})
		})

		require.NoError(t, s.powerOffVM(ctx, vm))
		require.Equal(t, 2, checks)
		rt.set(nil)
		require.Equal(t, types.VirtualMachinePowerStatePoweredOff, vmPowerState(ctx, t, vm))
	})
}

func TestEnableBackgroundImportPowerOffTimeout(t *testing.T) {
	const timeout = 2 * time.Second
	runPowerOffTest(t, timeout, func(ctx context.Context, s *InternalVMwareSource, vm *object.VirtualMachine, id uuid.UUID, rt *methodHook, shutdown *ignoredShutdown) {
		start := time.Now()
		err := s.EnableBackgroundImport(ctx, id)
		shutdown.requireTimeout(t, err, start, timeout)
		require.False(t, rt.called("RemoveAllSnapshots_Task"))
		require.False(t, rt.called("ReconfigVM_Task"))
		require.Equal(t, types.VirtualMachinePowerStatePoweredOn, vmPowerState(ctx, t, vm))
	})
}
