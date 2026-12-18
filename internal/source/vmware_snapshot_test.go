package source

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi/find"
	"github.com/vmware/govmomi/simulator"
	"github.com/vmware/govmomi/vim25"
	"github.com/vmware/govmomi/vim25/mo"

	"github.com/FuturFusion/migration-manager/internal"
)

func TestDeleteVMSnapshotDuplicates(t *testing.T) {
	runInventoryModel(t, func(ctx context.Context, c *vim25.Client, _ *simulator.Model) {
		s := inventoryTestSource(t, c)
		vms, err := find.NewFinder(c).VirtualMachineList(ctx, "/...")
		require.NoError(t, err)
		require.NotEmpty(t, vms)
		vm := vms[0]
		var props mo.VirtualMachine
		require.NoError(t, vm.Properties(ctx, vm.Reference(), []string{"config.instanceUuid"}, &props))
		id := uuid.MustParse(props.Config.InstanceUuid)
		for range 2 {
			task, err := vm.CreateSnapshot(ctx, internal.IncusSnapshotName, "", false, false)
			require.NoError(t, err)
			require.NoError(t, task.Wait(ctx))
		}

		hook := &methodHook{RoundTripper: c.RoundTripper}
		c.RoundTripper = hook
		defer func() { c.RoundTripper = hook.RoundTripper }()

		require.NoError(t, s.DeleteVMSnapshot(ctx, id, internal.IncusSnapshotName))
		require.True(t, hook.called("RemoveSnapshot_Task"))
		require.True(t, hook.called("WaitForUpdatesEx"))

		var state mo.VirtualMachine
		require.NoError(t, vm.Properties(ctx, vm.Reference(), []string{"snapshot"}, &state))
		require.Nil(t, state.Snapshot)
	})
}
