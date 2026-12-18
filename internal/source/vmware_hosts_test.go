package source

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi"
	"github.com/vmware/govmomi/find"
	"github.com/vmware/govmomi/simulator"
	"github.com/vmware/govmomi/vim25"
	"github.com/vmware/govmomi/vim25/soap"
	"github.com/vmware/govmomi/vim25/types"

	"github.com/FuturFusion/migration-manager/shared/api"
)

// countingRoundTripper counts the requests that are sent to the source.
type countingRoundTripper struct {
	soap.RoundTripper
	calls int
}

func (r *countingRoundTripper) RoundTrip(ctx context.Context, req, res soap.HasFault) error {
	r.calls++
	return r.RoundTripper.RoundTrip(ctx, req, res)
}

func TestInternalVMwareSource_GetVMHosts(t *testing.T) {
	simulator.Test(func(ctx context.Context, c *vim25.Client) {
		s := &InternalVMwareSource{
			InternalSource: InternalSource{
				Source:      api.Source{SourcePut: api.SourcePut{Name: "src"}, SourceType: api.SOURCETYPE_VMWARE},
				isConnected: true,
			},
			InternalVMwareSourceSpecific: InternalVMwareSourceSpecific{
				govmomiClient: &govmomi.Client{Client: c},
			},
		}

		vms, err := find.NewFinder(c).VirtualMachineList(ctx, "/...")
		require.NoError(t, err)
		require.GreaterOrEqual(t, len(vms), 2)

		ids := make([]string, 0, len(vms))
		want := make(map[string]string, len(vms))
		for _, vm := range vms {
			host, err := vm.HostSystem(ctx)
			require.NoError(t, err)

			id := vm.Reference().String()
			ids = append(ids, id)
			want[id] = host.Reference().Value
			require.NotEmpty(t, want[id])
		}

		// All VMs are read; IDs that name no VM and repeated IDs are left out.
		hosts, err := s.GetVMHosts(ctx, append([]string{"no reference", "HostSystem:host-1", ids[0]}, ids...))
		require.NoError(t, err)
		require.Equal(t, want, hosts)

		// No VM, no request.
		hosts, err = s.GetVMHosts(ctx, nil)
		require.NoError(t, err)
		require.Empty(t, hosts)

		// A deleted VM is left out, and the other VMs are still read.
		gone := vms[0]
		state, err := gone.PowerState(ctx)
		require.NoError(t, err)
		if state != types.VirtualMachinePowerStatePoweredOff {
			task, err := gone.PowerOff(ctx)
			require.NoError(t, err)
			require.NoError(t, task.Wait(ctx))
		}

		task, err := gone.Destroy(ctx)
		require.NoError(t, err)
		require.NoError(t, task.Wait(ctx))

		delete(want, gone.Reference().String())
		counter := &countingRoundTripper{RoundTripper: c.RoundTripper}
		c.RoundTripper = counter
		hosts, err = s.GetVMHosts(ctx, ids)
		c.RoundTripper = counter.RoundTripper
		require.NoError(t, err)
		require.Equal(t, want, hosts)

		// The removed VM costs one more request, not one request per VM.
		require.Equal(t, 2, counter.calls)

		// Only deleted VMs.
		hosts, err = s.GetVMHosts(ctx, []string{gone.Reference().String()})
		require.NoError(t, err)
		require.Empty(t, hosts)
	})
}
