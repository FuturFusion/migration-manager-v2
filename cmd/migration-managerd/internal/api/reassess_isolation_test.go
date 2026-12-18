package api

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/migration/endpoint/mock"
	"github.com/FuturFusion/migration-manager/internal/properties"
	"github.com/FuturFusion/migration-manager/internal/queue"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/internal/transaction"
	"github.com/FuturFusion/migration-manager/internal/util"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// splitFixture is a daemon with the VMware source "src", the target "tgt" and the local files that an import pass
// needs. A test adds batches and VMs.
type splitFixture struct {
	d     *Daemon
	uuids uuidCache
}

func newSplitFixture(t *testing.T) *splitFixture {
	t.Helper()

	require.NoError(t, properties.InitDefinitions())
	d := daemonSetup(t)

	// The helper creates the directories of the daemon.
	_, _ = startTestDaemon(t, d, nil, nil)

	// The artifact and the worker files that the reassessment looks for.
	art := migration.Artifact{UUID: uuid.New(), Type: api.ARTIFACTTYPE_SDK, Properties: api.ArtifactPut{SourceType: api.SOURCETYPE_VMWARE}}
	_, err := d.artifact.Create(t.Context(), art)
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(d.artifact.FileDirectory(art.UUID), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(d.artifact.FileDirectory(art.UUID), "vmware-sdk.tar.gz"), nil, 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(d.os.UsrDir, "migration-manager-worker"), nil, 0o660))
	require.NoError(t, os.WriteFile(filepath.Join(d.os.CacheDir, util.RawWorkerImage("x86_64")), nil, 0o660))

	f := &splitFixture{d: d, uuids: uuidCache{}}
	f.source(t, "src")

	_, err = d.target.Create(t.Context(), migration.Target{
		Name:       "tgt",
		TargetType: api.TARGETTYPE_INCUS,
		Properties: json.RawMessage(`{"endpoint": "bar", "connection_timeout": "30s"}`),
		EndpointFunc: func(api.Target) (migration.TargetEndpoint, error) {
			return &mock.TargetEndpointMock{
				DisconnectFunc:             func(context.Context) error { return nil },
				ConnectFunc:                func(ctx context.Context) error { return nil },
				IsWaitingForOIDCTokensFunc: func() bool { return false },
				DoBasicConnectivityCheckFunc: func() (api.ExternalConnectivityStatus, *x509.Certificate) {
					return api.EXTERNALCONNECTIVITYSTATUS_OK, nil
				},
			}, nil
		},
	})
	require.NoError(t, err)

	return f
}

func (f *splitFixture) source(t *testing.T, name string) {
	t.Helper()

	_, err := f.d.source.Create(t.Context(), migration.Source{
		Name:         name,
		SourceType:   api.SOURCETYPE_VMWARE,
		Properties:   json.RawMessage(`{"endpoint": "bar", "username":"u", "password":"p", "disk_library": "vmware"}`),
		EndpointFunc: okSourceEndpoint,
	})
	require.NoError(t, err)
}

// noVCenter makes every source connection fail: the privilege check of an import pass then ends at once.
func noVCenter(t *testing.T) {
	t.Helper()

	orig := source.NewVMSource
	t.Cleanup(func() { source.NewVMSource = orig })
	source.NewVMSource = func(api.Source) (source.Source, error) {
		return nil, errors.New("No vCenter in this test")
	}
}

// instance adds a VM of the source that no restriction blocks. It is not queued.
func (f *splitFixture) instance(t *testing.T, name string, src string) migration.Instance {
	t.Helper()

	inst := f.uuids.newTestInstance(name, map[int]bool{1: true}, map[int]string{1: "10.0.0.10"}, api.OSTYPE_LINUX, true)
	inst.Source = src
	inst, err := f.d.instance.Create(t.Context(), inst)
	require.NoError(t, err)

	networks, err := f.d.network.GetAllBySource(t.Context(), src)
	require.NoError(t, err)
	if len(networks) == 0 {
		nic := inst.Properties.NICs[0]
		_, err = f.d.network.Create(t.Context(), migration.Network{UUID: nic.UUID, Type: api.NETWORKTYPE_VMWARE_STANDARD, SourceSpecificID: nic.SourceSpecificID, Location: "path/to/" + nic.Location, Source: src})
		require.NoError(t, err)
	}

	return inst
}

// batch adds a batch with the given status. Create the instances first: the new batch takes every instance.
func (f *splitFixture) batch(t *testing.T, name string, status api.BatchStatusType, rerun bool, scriptlet string) {
	t.Helper()

	_, err := f.d.batch.Create(t.Context(), migration.Batch{
		Name:              name,
		Defaults:          api.BatchDefaults{Placement: api.BatchPlacement{Target: "default", TargetProject: "default", StoragePool: "default"}},
		Status:            api.BATCHSTATUS_DEFINED,
		IncludeExpression: "true",
		Config: api.BatchConfig{
			RerunScriptlets:          rerun,
			PlacementScriptlet:       scriptlet,
			BackgroundSyncInterval:   api.AsDuration(10 * time.Minute),
			FinalBackgroundSyncLimit: api.AsDuration(10 * time.Minute),
		},
	})
	require.NoError(t, err)
	if status != api.BATCHSTATUS_DEFINED {
		_, err = f.d.batch.UpdateStatusByName(t.Context(), name, status, string(status))
		require.NoError(t, err)
	}
}

func splitPlacement(inst migration.Instance) api.Placement {
	return api.Placement{
		TargetName:    "tgt",
		TargetProject: "project1",
		StoragePools:  map[string]string{inst.Properties.Name + "_disk_1": "pool1"},
		Networks:      map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}},
	}
}

// queue adds a queue entry of the instance in the batch.
// queue creates the queue entry of inst in the batch b1.
func (f *splitFixture) queue(t *testing.T, inst migration.Instance, status api.MigrationStatusType, message string) {
	t.Helper()

	_, err := f.d.queue.CreateEntry(t.Context(), migration.QueueEntry{
		InstanceUUID:           inst.UUID,
		BatchName:              "b1",
		SecretToken:            uuid.New(),
		ImportStage:            migration.IMPORTSTAGE_BACKGROUND,
		MigrationStatus:        status,
		MigrationStatusMessage: message,
		Placement:              splitPlacement(inst),
	})
	require.NoError(t, err)
}

func (f *splitFixture) entry(t *testing.T, id uuid.UUID) *migration.QueueEntry {
	t.Helper()

	q, err := f.d.queue.GetByInstanceUUID(t.Context(), id)
	require.NoError(t, err)

	return q
}

// requireDatabaseAnswers reads from the database with a short deadline: an open transaction of the operation under test
// holds the only database connection and makes the read fail.
func requireDatabaseAnswers(t *testing.T, d *Daemon) {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	_, err := d.source.GetAll(ctx)
	require.NoError(t, err, "an operation holds the database connection during its remote call")
}

func waitDone(t *testing.T, done chan error) error {
	t.Helper()

	select {
	case err := <-done:
		return err
	case <-time.After(20 * time.Second):
		t.Fatal("The operation did not end")
		return nil
	}
}

// blockingBatch is a batch service whose placement blocks until the test releases it, and then fails.
type blockingBatch struct {
	migration.BatchService

	entered       chan struct{}
	release       chan struct{}
	once          sync.Once
	inTransaction bool
	err           error
}

func (b *blockingBatch) DeterminePlacement(ctx context.Context, instance migration.Instance, usedNetworks migration.Networks, batch migration.Batch, windows migration.Windows) (*api.Placement, error) {
	b.once.Do(func() {
		b.inTransaction = transaction.InTransaction(ctx)
		close(b.entered)
	})

	<-b.release
	return nil, b.err
}

// A stored placement that changes during the placement scriptlet is not overwritten: the pass writes nothing for
// the entry, also when its scriptlet fails and the pass would block it.
func TestBeginImportsKeepsAPlacementThatChangedDuringTheScriptlet(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(t *testing.T, f *splitFixture, inst migration.Instance)
		status api.MigrationStatusType
	}{
		{
			name: "stored placement",
			change: func(t *testing.T, f *splitFixture, inst migration.Instance) {
				t.Helper()
				placement := splitPlacement(inst)
				placement.TargetProject = "project2"
				_, err := f.d.queue.UpdatePlacementByUUID(t.Context(), inst.UUID, placement)
				require.NoError(t, err)
				_, err = f.d.queue.UpdateStatusByUUID(t.Context(), inst.UUID, api.MIGRATIONSTATUS_WAITING, "changed by the test", migration.IMPORTSTAGE_BACKGROUND, nil)
				require.NoError(t, err)
			},
			status: api.MIGRATIONSTATUS_WAITING,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newSplitFixture(t)
			noVCenter(t)
			inst := f.instance(t, "vm1", "src")
			f.batch(t, "b1", api.BATCHSTATUS_RUNNING, true, "")
			f.queue(t, inst, api.MIGRATIONSTATUS_WAITING, "queued")

			blocking := &blockingBatch{BatchService: f.d.batch, entered: make(chan struct{}), release: make(chan struct{}), err: errors.New("the scriptlet failed")}
			f.d.batch = blocking

			done := make(chan error, 1)
			go func() { done <- f.d.beginImports(context.WithoutCancel(t.Context()), true) }()
			waitEntered(t, blocking.entered, blocking.release)
			tc.change(t, f, inst)
			close(blocking.release)

			// The pass writes neither the BLOCKED status nor its message over the change.
			require.NoError(t, waitDone(t, done))
			q := f.entry(t, inst.UUID)
			require.Equal(t, tc.status, q.MigrationStatus)
			require.Equal(t, "changed by the test", q.MigrationStatusMessage)
		})
	}
}

// A source that fails leaves its entries as they are, and the entries of another source are assessed. The source call
// runs with no open transaction.
func TestReassessmentIsolatesAFailedSource(t *testing.T) {
	f := newSplitFixture(t)
	f.source(t, "down")
	good := f.instance(t, "vm1", "src")
	bad := f.instance(t, "vm2", "down")
	for _, inst := range []migration.Instance{good, bad} {
		inst.Properties.Disks[0].BackgroundImportVerified = false
		require.NoError(t, f.d.instance.Update(t.Context(), &inst, true))
	}

	f.batch(t, "b1", api.BATCHSTATUS_RUNNING, false, "")
	f.queue(t, good, api.MIGRATIONSTATUS_BLOCKED, "blocked before")
	f.queue(t, bad, api.MIGRATIONSTATUS_BLOCKED, "blocked before")

	entered, release := make(chan struct{}), make(chan struct{})
	var inTransaction bool
	var disconnects int
	failure := errors.New("The source is down")
	orig := source.NewVMSource
	t.Cleanup(func() { source.NewVMSource = orig })
	source.NewVMSource = func(s api.Source) (source.Source, error) {
		return &source.SourceMock{
			TimeoutFunc: func() time.Duration { return time.Minute },
			ConnectFunc: func(ctx context.Context) error {
				if s.Name == "down" {
					return failure
				}

				return nil
			},
			VerifyBackgroundImportFunc: func(ctx context.Context, instances migration.Instances) (migration.Instances, error) {
				inTransaction = transaction.InTransaction(ctx)
				close(entered)
				<-release
				return instances, nil
			},
			DisconnectFunc: func(context.Context) error {
				disconnects++
				return nil
			},
		}, nil
	}

	var ready queue.BatchMigrationState
	done := make(chan error, 1)
	go func() {
		var err error
		ready, err = f.d.reassessBlockedInstances(context.WithoutCancel(t.Context()), new([]loginKey))
		done <- err
	}()

	waitEntered(t, entered, release)
	requireDatabaseAnswers(t, f.d)
	close(release)

	require.NoError(t, waitDone(t, done))
	require.Len(t, ready.Queue(), 1)
	require.Contains(t, ready.Queue(), good.UUID)
	require.False(t, inTransaction)
	require.Equal(t, 1, disconnects)

	q := f.entry(t, good.UUID)
	require.Equal(t, api.MIGRATIONSTATUS_WAITING, q.MigrationStatus)
	require.Equal(t, "Instance has been unblocked", q.MigrationStatusMessage)
	stored, err := f.d.instance.GetByUUID(t.Context(), good.UUID)
	require.NoError(t, err)
	require.True(t, stored.Properties.Disks[0].BackgroundImportVerified)

	q = f.entry(t, bad.UUID)
	require.Equal(t, api.MIGRATIONSTATUS_BLOCKED, q.MigrationStatus)
	require.Equal(t, "blocked before", q.MigrationStatusMessage)
	stored, err = f.d.instance.GetByUUID(t.Context(), bad.UUID)
	require.NoError(t, err)
	require.False(t, stored.Properties.Disks[0].BackgroundImportVerified)
}

// A change of the entry during the source call of the reassessment is not overwritten.
func TestReassessmentDropsAStaleResult(t *testing.T) {
	f := newSplitFixture(t)
	inst := f.instance(t, "vm1", "src")
	inst.Properties.Disks[0].BackgroundImportVerified = false
	require.NoError(t, f.d.instance.Update(t.Context(), &inst, true))
	f.batch(t, "b1", api.BATCHSTATUS_RUNNING, false, "")
	f.queue(t, inst, api.MIGRATIONSTATUS_BLOCKED, "blocked before")

	entered, release := make(chan struct{}), make(chan struct{})
	orig := source.NewVMSource
	t.Cleanup(func() { source.NewVMSource = orig })
	source.NewVMSource = func(api.Source) (source.Source, error) {
		return &source.SourceMock{
			TimeoutFunc: func() time.Duration { return time.Minute },
			ConnectFunc: func(context.Context) error { return nil },
			VerifyBackgroundImportFunc: func(_ context.Context, instances migration.Instances) (migration.Instances, error) {
				close(entered)
				<-release
				return instances, nil
			},
			DisconnectFunc: func(context.Context) error { return nil },
		}, nil
	}

	done := make(chan error, 1)
	go func() {
		_, err := f.d.reassessBlockedInstances(context.WithoutCancel(t.Context()), new([]loginKey))
		done <- err
	}()

	waitEntered(t, entered, release)
	_, err := f.d.queue.UpdateStatusByUUID(t.Context(), inst.UUID, api.MIGRATIONSTATUS_CANCELED, "changed by the test", migration.IMPORTSTAGE_BACKGROUND, nil)
	require.NoError(t, err)
	close(release)

	require.NoError(t, waitDone(t, done))
	q := f.entry(t, inst.UUID)
	require.Equal(t, api.MIGRATIONSTATUS_CANCELED, q.MigrationStatus)
	require.Equal(t, "changed by the test", q.MigrationStatusMessage)

	stored, err := f.d.instance.GetByUUID(t.Context(), inst.UUID)
	require.NoError(t, err)
	require.False(t, stored.Properties.Disks[0].BackgroundImportVerified)
}
