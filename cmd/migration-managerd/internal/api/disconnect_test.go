package api

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/queue"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// Serial operations must release one source before connecting the next.
func trackSourceConnections(t *testing.T) (func(context.Context) error, func(context.Context) error) {
	t.Helper()
	var active atomic.Bool
	t.Cleanup(func() { require.False(t, active.Load()) })

	connect := func(context.Context) error {
		if active.Swap(true) {
			t.Error("Previous source is still connected")
		}

		return nil
	}

	disconnect := func(ctx context.Context) error {
		if !active.Swap(false) || ctx.Err() != nil {
			t.Error("Unexpected disconnect or cancelled logout context")
		}

		return nil
	}

	return connect, disconnect
}

// Track one target from a successful connection through its release.
func trackTargetConnections(t *testing.T) (func(context.Context) error, func(context.Context) error, func() bool) {
	t.Helper()

	var active atomic.Bool
	var connects, disconnects atomic.Int32
	t.Cleanup(func() {
		require.Equal(t, int32(1), connects.Load(), "target connects")
		require.Equal(t, int32(1), disconnects.Load(), "target disconnects")
		require.False(t, active.Load())
	})

	connect := func(ctx context.Context) error {
		require.NoError(t, ctx.Err())
		require.False(t, active.Swap(true), "target already connected")
		connects.Add(1)
		return nil
	}

	disconnect := func(ctx context.Context) error {
		require.NoError(t, ctx.Err())
		require.True(t, active.Swap(false), "target already disconnected")
		disconnects.Add(1)
		return nil
	}

	return connect, disconnect, active.Load
}

func TestDisconnectSource(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	for _, timeout := range []time.Duration{3 * time.Second, time.Minute} {
		t.Run(timeout.String(), func(t *testing.T) {
			limit := min(timeout, 10*time.Second)
			var start time.Time
			client := &source.SourceMock{
				TimeoutFunc: func() time.Duration { return timeout },
				DisconnectFunc: func(logoutCtx context.Context) error {
					require.NoError(t, logoutCtx.Err())
					deadline, ok := logoutCtx.Deadline()
					require.True(t, ok)
					require.False(t, deadline.Before(start.Add(limit)))
					require.False(t, deadline.After(time.Now().Add(limit)))
					return errors.New("Logout failed")
				},
			}

			operation := errors.New("Operation failed")
			err := func() error {
				defer disconnectSource(ctx, client, "src")
				start = time.Now()
				return operation
			}()
			require.ErrorIs(t, err, operation)
			require.Len(t, client.DisconnectCalls(), 1)
		})
	}
}

func TestFinalChecksReleaseAfterAFailedInventory(t *testing.T) {
	d := daemonSetup(t)
	src := createInventorySource(t, d, "src")
	vm := createInventoryInstance(t, d, src.Name, "vm", "vm-1")
	state := queue.BatchMigrationState{
		"batch": {
			Instances:    map[uuid.UUID]migration.Instance{vm.UUID: vm},
			Sources:      map[uuid.UUID]migration.Source{vm.UUID: src},
			QueueEntries: map[uuid.UUID]migration.QueueEntry{vm.UUID: {MigrationStatus: api.MIGRATIONSTATUS_WORKER_DONE}},
		},
	}

	original := source.NewVMSource
	t.Cleanup(func() { source.NewVMSource = original })
	failure := errors.New("Inventory failed")
	var clients []*source.SourceMock
	source.NewVMSource = func(api.Source) (source.Source, error) {
		client := &source.SourceMock{
			TimeoutFunc: func() time.Duration { return time.Minute },
			ConnectFunc: func(context.Context) error { return nil },
			GetAllVMsFunc: func(context.Context, ...string) (migration.Instances, migration.Networks, migration.Warnings, error) {
				return nil, nil, nil, failure
			},
			DisconnectFunc: func(context.Context) error { return nil },
		}

		clients = append(clients, client)
		return client, nil
	}

	// The client that connected is released, also when its inventory failed.
	require.ErrorIs(t, d.finalSourceAndTargetChecks(t.Context(), state), failure)
	require.Len(t, clients, 1)
	require.Len(t, clients[0].DisconnectCalls(), 1)
}

func TestFinalChecksReleaseEveryClient(t *testing.T) {
	d := daemonSetup(t)
	srcA := createInventorySource(t, d, "a")
	srcB := createInventorySource(t, d, "b")
	vmA := createInventoryInstance(t, d, srcA.Name, "vm-a", "vm-1")
	vmB := createInventoryInstance(t, d, srcB.Name, "vm-b", "vm-2")
	vmA.Properties.Running = true
	vmB.Properties.Running = true
	state := queue.BatchMigrationState{
		"batch": {
			Instances: map[uuid.UUID]migration.Instance{vmA.UUID: vmA, vmB.UUID: vmB},
			Sources:   map[uuid.UUID]migration.Source{vmA.UUID: srcA, vmB.UUID: srcB},
			QueueEntries: map[uuid.UUID]migration.QueueEntry{
				vmA.UUID: {MigrationStatus: api.MIGRATIONSTATUS_WORKER_DONE},
				vmB.UUID: {MigrationStatus: api.MIGRATIONSTATUS_WORKER_DONE},
			},
		},
	}

	original := source.NewVMSource
	t.Cleanup(func() { source.NewVMSource = original })
	clients := map[string]*source.SourceMock{}
	source.NewVMSource = func(s api.Source) (source.Source, error) {
		vm := vmA
		if s.Name == srcB.Name {
			vm = vmB
		}

		// A PowerOffVM call would panic: the final checks never stop a source VM.
		client := &source.SourceMock{
			TimeoutFunc: func() time.Duration { return time.Minute },
			ConnectFunc: func(context.Context) error { return nil },
			GetAllVMsFunc: func(context.Context, ...string) (migration.Instances, migration.Networks, migration.Warnings, error) {
				return migration.Instances{vm}, nil, nil, nil
			},
			DisconnectFunc: func(context.Context) error { return nil },
		}

		clients[s.Name] = client
		return client, nil
	}

	// Both sources connected; the status write of the two unknown entries fails, which concerns each entry only: the
	// pass ends, both entries wait for a later pass, and each client is released exactly once.
	require.NoError(t, d.finalSourceAndTargetChecks(t.Context(), state))
	require.Empty(t, state)
	require.Len(t, clients, 2)
	for name, client := range clients {
		require.Len(t, client.DisconnectCalls(), 1, name)
	}
}

// The final checks never power off a source VM: a migrated VM that runs again and a fresh inventory record with another
// instance UUID at the same managed object reference both stop the migration, and the stored record stays.
func TestFinalChecksVMIdentity(t *testing.T) {
	for _, tc := range []struct {
		name     string
		sameUUID bool
		running  bool
	}{
		{"same UUID, running", true, true},
		{"same UUID, stopped", true, false},
		{"other UUID, running", false, true},
		{"other UUID, stopped", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := daemonSetup(t)
			src := createInventorySource(t, d, "src")
			vm := createInventoryInstance(t, d, src.Name, "vm", "vm-1")
			_, err := d.batch.Create(t.Context(), migration.Batch{
				Name:              "batch",
				Defaults:          api.BatchDefaults{Placement: api.BatchPlacement{Target: "default", TargetProject: "default", StoragePool: "default"}},
				Status:            api.BATCHSTATUS_DEFINED,
				IncludeExpression: "true",
				Config: api.BatchConfig{
					BackgroundSyncInterval:   api.AsDuration(10 * time.Minute),
					FinalBackgroundSyncLimit: api.AsDuration(10 * time.Minute),
				},
			})
			require.NoError(t, err)

			q, err := d.queue.CreateEntry(t.Context(), migration.QueueEntry{
				InstanceUUID:    vm.UUID,
				BatchName:       "batch",
				MigrationStatus: api.MIGRATIONSTATUS_WORKER_DONE,
				ImportStage:     migration.IMPORTSTAGE_FINAL,
				SecretToken:     uuid.New(),
				Placement:       api.Placement{TargetName: "tgt", TargetProject: "default", StoragePools: map[string]string{"root": "default"}, Networks: map[string]api.NetworkPlacement{}},
			})
			require.NoError(t, err)

			state := queue.BatchMigrationState{
				"batch": {
					Batch:        migration.Batch{Name: "batch"},
					Instances:    map[uuid.UUID]migration.Instance{vm.UUID: vm},
					Sources:      map[uuid.UUID]migration.Source{vm.UUID: src},
					QueueEntries: map[uuid.UUID]migration.QueueEntry{vm.UUID: q},
				},
			}

			fresh := vm
			fresh.Properties.Running = tc.running
			other := uuid.New()
			if !tc.sameUUID {
				fresh.UUID = other
				fresh.Properties.UUID = other
			}

			original := source.NewVMSource
			t.Cleanup(func() { source.NewVMSource = original })

			// A PowerOffVM call would panic: the final checks never stop a source VM.
			source.NewVMSource = func(api.Source) (source.Source, error) {
				return &source.SourceMock{
					TimeoutFunc: func() time.Duration { return time.Minute },
					ConnectFunc: func(context.Context) error { return nil },
					GetAllVMsFunc: func(context.Context, ...string) (migration.Instances, migration.Networks, migration.Warnings, error) {
						return migration.Instances{fresh}, nil, nil, nil
					},
					DisconnectFunc: func(context.Context) error { return nil },
				}, nil
			}

			require.NoError(t, d.finalSourceAndTargetChecks(t.Context(), state))
			stored, err := d.queue.GetByInstanceUUID(t.Context(), vm.UUID)
			require.NoError(t, err)
			record, err := d.instance.GetByUUID(t.Context(), vm.UUID)
			require.NoError(t, err)
			switch {
			case !tc.sameUUID:
				require.Equal(t, api.MIGRATIONSTATUS_ERROR, stored.MigrationStatus)
				require.Equal(t, fmt.Sprintf("Instance source UUID has changed (expected %q, found %q). The migrated VM's power state is unknown. Check both VMs before starting either.", vm.UUID, other), stored.MigrationStatusMessage)
				require.Equal(t, vm.Properties, record.Properties)
			case tc.running:
				require.Equal(t, api.MIGRATIONSTATUS_ERROR, stored.MigrationStatus)
				require.Equal(t, "The source VM is running again after the final copy. Its later writes are not in the copy. The source VM was left running. Check the target state, then cancel and retry.", stored.MigrationStatusMessage)
				require.Equal(t, vm.Properties, record.Properties)
			default:
				// The target of the state is unknown, so the entry waits for a later pass.
				require.Equal(t, api.MIGRATIONSTATUS_WORKER_DONE, stored.MigrationStatus)
			}
		})
	}
}
