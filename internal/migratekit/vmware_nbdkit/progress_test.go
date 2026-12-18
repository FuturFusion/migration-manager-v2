package vmware_nbdkit

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi/object"
	"github.com/vmware/govmomi/vim25"
	"github.com/vmware/govmomi/vim25/soap"
	"github.com/vmware/govmomi/vim25/types"

	"github.com/FuturFusion/migration-manager/internal/migratekit/passprogress"
	"github.com/FuturFusion/migration-manager/shared/api"
)

type blockedSnapshot struct {
	submitted chan struct{}
	release   chan struct{}
}

func (b *blockedSnapshot) RoundTrip(context.Context, soap.HasFault, soap.HasFault) error {
	close(b.submitted)
	<-b.release
	return errors.New("submission failed")
}

func TestSnapshotProgress(t *testing.T) {
	for _, remove := range []bool{false, true} {
		p := passprogress.New(api.WorkerStageCopy)
		ctx := passprogress.With(t.Context(), p)
		rpc := &blockedSnapshot{submitted: make(chan struct{}), release: make(chan struct{})}
		client := &vim25.Client{RoundTripper: rpc}
		vm := object.NewVirtualMachine(client, types.ManagedObjectReference{Type: "VirtualMachine", Value: "vm-1"})
		s := &NbdkitServers{VirtualMachine: vm, SnapshotRef: types.ManagedObjectReference{Type: "VirtualMachineSnapshot", Value: "snapshot-1"}}
		submit := s.createSnapshot
		if remove {
			submit = s.removeSnapshot
		}

		result := make(chan error, 1)
		go func() { result <- submit(ctx) }()
		<-rpc.submitted
		sample := p.Snapshot()
		close(rpc.release)
		require.Error(t, <-result)
		require.Equal(t, passprogress.Snapshot{Stage: api.WorkerStageVCenterTask, Sequence: 1}, sample)
	}
}

func TestConsolidationProgress(t *testing.T) {
	p := passprogress.New(api.WorkerStageCopy)
	ctx := passprogress.With(t.Context(), p)
	waiting := make(chan bool)
	release := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- removeAndConsolidate(ctx, func(_ context.Context, consolidate bool) error {
			waiting <- consolidate
			<-release
			return nil
		})
	}()

	consolidate := <-waiting
	sample := p.Snapshot()
	close(release)
	require.NoError(t, <-done)
	require.True(t, consolidate)
	require.Equal(t, passprogress.Snapshot{Stage: api.WorkerStageVCenterTask, Sequence: 1}, sample)
	require.Equal(t, passprogress.Snapshot{Stage: api.WorkerStageCopy, Sequence: 2}, p.Snapshot())
}

func TestSnapshotReplay(t *testing.T) {
	p := passprogress.New(api.WorkerStageCopy)
	ctx := passprogress.With(t.Context(), p)
	attempt := func() {
		passprogress.Enter(ctx, api.WorkerStageVCenterTask)
		passprogress.Enter(ctx, api.WorkerStageCopy)
		passprogress.Enter(ctx, api.WorkerStageVCenterTask)
		passprogress.Enter(ctx, api.WorkerStageCopy)
	}

	attempt()
	require.Equal(t, passprogress.Snapshot{Stage: api.WorkerStageCopy, Sequence: 4}, p.Snapshot())

	// A retry attempt publishes each step that it enters again, so the migration manager always applies the limit of
	// the current step; a retry is bounded, so this delays the detection of a later hang by the replay only.
	attempt()
	require.Equal(t, passprogress.Snapshot{Stage: api.WorkerStageCopy, Sequence: 8}, p.Snapshot())
	passprogress.Enter(ctx, api.WorkerStageVCenterTask)
	require.Equal(t, passprogress.Snapshot{Stage: api.WorkerStageVCenterTask, Sequence: 9}, p.Snapshot())
}
