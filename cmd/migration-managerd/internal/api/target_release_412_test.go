package api

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	incusAPI "github.com/lxc/incus/v7/shared/api"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/target"
	"github.com/FuturFusion/migration-manager/shared/api"
)

func newTrackedTarget(t *testing.T) *target.TargetMock {
	t.Helper()

	connect, disconnect, active := trackTargetConnections(t)
	return &target.TargetMock{
		ConnectFunc:     connect,
		DisconnectFunc:  disconnect,
		IsConnectedFunc: active,
		TimeoutFunc:     func() time.Duration { return time.Minute },
		GetNameFunc:     func() string { return "tgt" },
		SetProjectFunc: func(string) error {
			require.True(t, active())
			return nil
		},
	}
}

func useReleaseTargets(t *testing.T, clients ...target.Target) {
	t.Helper()

	original := target.NewTarget
	t.Cleanup(func() { target.NewTarget = original })
	target.NewTarget = func(api.Target) (target.Target, error) {
		require.NotEmpty(t, clients, "unexpected target construction")
		client := clients[0]
		clients = clients[1:]
		return client, nil
	}
}

func TestCleanupStrandedCreationReleasesTarget(t *testing.T) {
	client := newTrackedTarget(t)
	useReleaseTargets(t, client)
	failure := errors.New("project unavailable")
	client.SetProjectFunc = func(string) error {
		require.True(t, client.IsConnected())
		return failure
	}

	err := cleanupStrandedCreation(t.Context(), migration.Target{Name: "tgt"}, migration.Instance{}, api.Placement{}, target.Owner{})
	require.ErrorIs(t, err, failure)
}

func TestReadTargetPoolSpacesReleasesTarget(t *testing.T) {
	want := []migration.PoolSpace{{Target: "tgt", Pool: "p", Status: migration.CapacityRead}}
	reader := &poolReaderTarget{TargetMock: newTrackedTarget(t), spaces: want}
	useReleaseTargets(t, reader)

	got, err := readTargetPoolSpaces(t.Context(), migration.Target{Name: "tgt"}, []string{"p"})
	require.NoError(t, err)
	require.Equal(t, want, got)
}

func TestEnsureISOImagesExistInStoragePoolReleasesTarget(t *testing.T) {
	d := daemonSetup(t)
	client := newTrackedTarget(t)
	useReleaseTargets(t, client)
	client.WorkerVolumeCompleteFunc = func(ctx context.Context, pool, volume string) (bool, error) {
		require.True(t, client.IsConnected())
		require.Equal(t, "p", pool)
		require.Equal(t, "worker", volume)
		return true, nil
	}

	err := d.ensureISOImagesExistInStoragePool(t.Context(), migration.Instance{}, migration.Target{Name: "tgt"}, migration.Batch{}, "p", "default", workerIdentity{volume: "worker"})
	require.NoError(t, err)
	require.Len(t, client.WorkerVolumeCompleteCalls(), 1)
}

func createWithReleaseTargets(t *testing.T, clients ...target.Target) error {
	t.Helper()

	f := storageFixture(t, "")
	_, _ = startTestDaemon(t, f.d, nil, nil)
	id := f.vm(t, "vm", "src", "b1", true)
	states, err := f.admit(t)
	require.NoError(t, err)
	s := states["b1"]
	require.Contains(t, s.QueueEntries, id)

	useReleaseTargets(t, clients...)
	return f.d.createTargetVM(t.Context(), s.Batch, s.Instances[id], s.Targets[id], s.Sources[id], s.QueueEntries[id], nil, s.Windows, true, "worker")
}

func TestCreateTargetVMReleasesOuterTarget(t *testing.T) {
	outer := newTrackedTarget(t)
	failure := errors.New("project unavailable")
	outer.SetProjectFunc = func(string) error {
		require.True(t, outer.IsConnected())
		return failure
	}

	require.ErrorIs(t, createWithReleaseTargets(t, outer), failure)
}

func TestCreateTargetVMReleasesCleanupTarget(t *testing.T) {
	outer := newTrackedTarget(t)
	cleaner := newTrackedTarget(t)
	failure := errors.New("create operation failed")
	outer.CreateVMDefinitionFunc = func(migration.Instance, migration.Networks, migration.QueueEntry, string, string, api.MigrationNetworkPlacement) (incusAPI.InstancesPost, error) {
		return incusAPI.InstancesPost{Name: "vm"}, nil
	}

	outer.GetInstanceFunc = func(string) (*incusAPI.Instance, string, error) {
		return nil, "", incusAPI.StatusErrorf(http.StatusNotFound, "missing")
	}

	outer.FindOwnedVolumesFunc = func(context.Context, target.Owner) ([]target.OwnedVolume, error) {
		return nil, nil
	}

	cleanups := 0
	outer.CreateNewVMFunc = func(context.Context, migration.Instance, incusAPI.InstancesPost, api.Placement, string) (func(context.Context) error, func(target.Target), error) {
		wait := func(context.Context) error {
			require.True(t, outer.IsConnected())
			return failure
		}

		cleanup := func(it target.Target) {
			require.Same(t, cleaner, it)
			require.True(t, it.IsConnected())
			cleanups++
		}

		return wait, cleanup, nil
	}

	require.ErrorIs(t, createWithReleaseTargets(t, outer, cleaner), failure)
	require.Equal(t, 1, cleanups)
}

func TestResetQueueEntryReleasesTarget(t *testing.T) {
	f := newWatchdogFixture(t)
	d, id, ctx := f.d, f.vm2, t.Context()
	q := f.expiredFinalImport(t, false)
	batch, err := d.batch.GetByName(ctx, q.BatchName)
	require.NoError(t, err)
	states, err := d.queueHandler.GetMigrationState(ctx, batch.Status, api.MIGRATIONSTATUS_FINAL_IMPORT)
	require.NoError(t, err)
	owner, err := d.owners.TryAcquire(id, migration.OwnerFinalize)
	require.NoError(t, err)
	defer d.owners.Release(owner)

	state := states[q.BatchName]
	entry := state.QueueEntries[id]
	ownerID, err := entry.OwnerID()
	require.NoError(t, err)
	client := newTrackedTarget(t)
	useReleaseTargets(t, client)
	client.GetInstanceFunc = func(string) (*incusAPI.Instance, string, error) {
		require.True(t, client.IsConnected())
		vm := &incusAPI.Instance{}
		vm.Config = map[string]string{"user.migration_owner": ownerID}
		return vm, "", nil
	}

	var actions []string
	client.ExecCheckedFunc = func(ctx context.Context, name string, cmd []string) error {
		require.True(t, client.IsConnected())
		actions = append(actions, cmd[1])
		return nil
	}

	require.NoError(t, d.resetQueueEntry(ctx, id, state, owner))
	require.Equal(t, []string{"stop", "restart"}, actions)
	require.Equal(t, api.MIGRATIONSTATUS_IDLE, f.entry(t, id).MigrationStatus)
}

func TestConfigureMigratedInstancesReleasesAfterInspection(t *testing.T) {
	f := newPostMigrationFixture(t, true, 1)
	d, ctx := f.d, t.Context()
	d.instance.RecordPostMigrationRetry(f.inst.UUID)
	batch, err := d.batch.GetByName(ctx, f.q.BatchName)
	require.NoError(t, err)
	src, err := d.source.GetByName(ctx, f.inst.Source)
	require.NoError(t, err)
	tgt, err := d.target.GetByName(ctx, f.q.Placement.TargetName)
	require.NoError(t, err)
	require.True(t, f.q.ShouldRestoreSource())

	client := newTrackedTarget(t)
	useReleaseTargets(t, client)
	connect, disconnect := client.ConnectFunc, client.DisconnectFunc
	var connected context.Context
	var events []string
	client.ConnectFunc = func(ctx context.Context) error {
		connected = ctx
		events = append(events, "connect")
		return connect(ctx)
	}

	client.DisconnectFunc = func(ctx context.Context) error {
		require.NoError(t, connected.Err())
		events = append(events, "disconnect")
		return disconnect(ctx)
	}

	failure := errors.New("setter failed")
	failed := false
	client.SetPostMigrationVMConfigFunc = func(context.Context, migration.Instance, migration.QueueEntry) error {
		failed = true
		return failure
	}

	client.GetInstanceFunc = func(string) (*incusAPI.Instance, string, error) {
		require.True(t, client.IsConnected())
		require.NoError(t, connected.Err())
		if failed {
			events = append(events, "reverter inspection")
		}

		return f.vm, "", nil
	}

	err = d.configureMigratedInstances(ctx, f.q, migration.Window{}, f.inst, *src, *tgt, *batch)
	require.ErrorIs(t, err, failure)
	require.Equal(t, []string{"connect", "reverter inspection", "disconnect"}, events)
	require.ErrorIs(t, connected.Err(), context.Canceled)
}
