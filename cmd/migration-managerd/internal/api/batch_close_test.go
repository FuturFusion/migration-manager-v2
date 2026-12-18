package api

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/migration/repo/sqlite"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/internal/transaction"
	"github.com/FuturFusion/migration-manager/shared/api"
)

type closeBatchList struct {
	migration.BatchService
	list func(context.Context, api.BatchStatusType) ([]string, error)
}

func (s closeBatchList) GetAllNamesByState(ctx context.Context, status api.BatchStatusType) ([]string, error) {
	return s.list(ctx, status)
}

type closeBatchRead struct {
	migration.BatchService
	read func(context.Context, string) (*migration.Batch, error)
}

func (s closeBatchRead) GetByName(ctx context.Context, name string) (*migration.Batch, error) {
	return s.read(ctx, name)
}

type closeQueueRead struct {
	migration.QueueService
	read func(context.Context, string) (migration.QueueEntries, error)
}

func (s closeQueueRead) GetAllByBatch(ctx context.Context, name string) (migration.QueueEntries, error) {
	return s.read(ctx, name)
}

type closeBatchWrites struct {
	migration.BatchService
	names []string
	write func(context.Context, string, api.BatchStatusType, string) (*migration.Batch, error)
}

func (s *closeBatchWrites) UpdateStatusByName(ctx context.Context, name string, status api.BatchStatusType, message string) (*migration.Batch, error) {
	s.names = append(s.names, name)
	if s.write != nil {
		return s.write(ctx, name, status, message)
	}

	return s.BatchService.UpdateStatusByName(ctx, name, status, message)
}

func installCloseBatches(t *testing.T, d *Daemon, batches migration.BatchService) {
	t.Helper()
	old := d.batch
	t.Cleanup(func() { d.batch = old })
	d.batch = batches
}

func checkCloseBatch(t *testing.T, d *Daemon, name string, status api.BatchStatusType, message string) {
	t.Helper()
	batch, err := d.batch.GetByName(t.Context(), name)
	require.NoError(t, err)
	require.Equal(t, status, batch.Status)
	require.Equal(t, message, batch.StatusMessage)
}

func (f *watchdogFixture) closePair(t *testing.T, first, second api.MigrationStatusType) {
	t.Helper()
	f.setEntry(t, f.vm1, first, migration.IMPORTSTAGE_COMPLETE, false)
	f.setEntry(t, f.vm2, second, migration.IMPORTSTAGE_COMPLETE, false)
}

func (f *watchdogFixture) startCloseControl(t *testing.T, status api.MigrationStatusType) {
	t.Helper()
	f.setEntry(t, f.vm3, status, migration.IMPORTSTAGE_COMPLETE, false)
	_, err := f.d.batch.UpdateStatusByName(t.Context(), "b2", api.BATCHSTATUS_RUNNING, "Running")
	require.NoError(t, err)
}

func (f *watchdogFixture) addCloseBatch(t *testing.T) {
	t.Helper()
	ctx := t.Context()
	b, err := f.d.batch.GetByName(ctx, "b1")
	require.NoError(t, err)
	_, err = f.d.batch.Create(ctx, migration.Batch{
		Name:              "b3",
		Status:            api.BATCHSTATUS_DEFINED,
		IncludeExpression: "false",
		Defaults:          b.Defaults,
		Config:            b.Config,
	})
	require.NoError(t, err)
	_, err = f.d.batch.UpdateStatusByName(ctx, "b3", api.BATCHSTATUS_RUNNING, "Running")
	require.NoError(t, err)
}

func addCloseMember(t *testing.T, d *Daemon, batch string, model uuid.UUID, number int, status api.MigrationStatusType) {
	t.Helper()
	ctx := t.Context()
	src, err := d.instance.GetByUUID(ctx, model)
	require.NoError(t, err)
	q, err := d.queue.GetByInstanceUUID(ctx, model)
	require.NoError(t, err)
	id := uuid.New()
	name := fmt.Sprintf("extra%d", number)
	_, err = d.instance.Create(ctx, migration.Instance{
		UUID:                 id,
		Source:               src.Source,
		SourceType:           src.SourceType,
		LastUpdateFromSource: src.LastUpdateFromSource,
		Properties: api.InstanceProperties{
			InstancePropertiesConfigurable: api.InstancePropertiesConfigurable{Name: name},
			Location:                       "/dc/vm/" + name,
			SourceSpecificID:               fmt.Sprintf("VirtualMachine:vm-%d", number),
		},
	})
	require.NoError(t, err)
	_, err = d.queue.CreateEntry(ctx, migration.QueueEntry{
		InstanceUUID:           id,
		BatchName:              batch,
		SecretToken:            uuid.New(),
		Placement:              q.Placement,
		MigrationStatus:        status,
		MigrationStatusMessage: name,
		ImportStage:            migration.IMPORTSTAGE_COMPLETE,
	})
	require.NoError(t, err)
}

func TestFinalizeInstancesClosesTerminalRunningBatch(t *testing.T) {
	done, failed, canceled := api.MIGRATIONSTATUS_FINISHED, api.MIGRATIONSTATUS_ERROR, api.MIGRATIONSTATUS_CANCELED
	for _, tc := range []struct {
		name    string
		states  []api.MigrationStatusType
		message string
	}{
		{"success", []api.MigrationStatusType{done, done}, "Finished"},
		{"error", []api.MigrationStatusType{failed}, "Finished: 0 of 1 migrated, 1 failed, 0 canceled"},
		{"canceled", []api.MigrationStatusType{canceled}, "Finished: 0 of 1 migrated, 0 failed, 1 canceled"},
		{"both errors", []api.MigrationStatusType{failed, failed}, "Finished: 0 of 2 migrated, 2 failed, 0 canceled"},
		{"both canceled", []api.MigrationStatusType{canceled, canceled}, "Finished: 0 of 2 migrated, 0 failed, 2 canceled"},
		{"one error", []api.MigrationStatusType{done, failed}, "Finished: 1 of 2 migrated, 1 failed, 0 canceled"},
		{"one canceled", []api.MigrationStatusType{done, canceled}, "Finished: 1 of 2 migrated, 0 failed, 1 canceled"},
		{"no successes", []api.MigrationStatusType{failed, canceled}, "Finished: 0 of 2 migrated, 1 failed, 1 canceled"},
		{"three", []api.MigrationStatusType{done, failed, canceled}, "Finished: 1 of 3 migrated, 1 failed, 1 canceled"},
		{"five", []api.MigrationStatusType{done, done, done, failed, canceled}, "Finished: 3 of 5 migrated, 1 failed, 1 canceled"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newWatchdogFixture(t)
			ctx := t.Context()
			name, id := "b1", f.vm1
			if len(tc.states) == 1 {
				name, id = "b2", f.vm3
				f.startCloseControl(t, tc.states[0])
			} else {
				f.closePair(t, tc.states[0], tc.states[1])
				for i, status := range tc.states[2:] {
					addCloseMember(t, f.d, name, id, i+4, status)
				}
			}

			q := f.entry(t, id)
			q.MigrationStatusMessage = "original detail"
			require.NoError(t, f.d.queue.Update(ctx, q))
			before, err := f.d.queue.GetAllByBatch(ctx, name)
			require.NoError(t, err)
			require.Len(t, before, len(tc.states))
			sources, targets := f.sourceConnects, f.targetConnects
			require.NoError(t, f.d.finalizeCompleteInstances(ctx))
			require.Equal(t, sources, f.sourceConnects)
			require.Equal(t, targets, f.targetConnects)
			checkCloseBatch(t, f.d, name, api.BATCHSTATUS_FINISHED, tc.message)
			after, err := f.d.queue.GetAllByBatch(ctx, name)
			require.NoError(t, err)
			require.ElementsMatch(t, before, after)
		})
	}
}

func prepareCloseFinalizer(t *testing.T, status api.BatchStatusType) (*Daemon, uuid.UUID, string) {
	t.Helper()
	f := newPostMigrationFixture(t, true, 1)
	ctx := t.Context()
	d, id, name := f.d, f.inst.UUID, f.q.BatchName
	w, err := d.window.Create(ctx, migration.Window{Name: "night", Batch: name})
	require.NoError(t, err)
	_, err = d.queue.UpdateStatusByUUID(ctx, id, api.MIGRATIONSTATUS_WORKER_DONE, "", migration.IMPORTSTAGE_COMPLETE, &w.Name)
	require.NoError(t, err)
	_, err = d.batch.UpdateStatusByName(ctx, name, status, string(status))
	require.NoError(t, err)
	f.set = func() error { return nil }
	return d, id, name
}

func TestFinalizeInstancesClosesMixedBatchInSamePass(t *testing.T) {
	d, id, name := prepareCloseFinalizer(t, api.BATCHSTATUS_RUNNING)
	addCloseMember(t, d, name, id, 4, api.MIGRATIONSTATUS_ERROR)
	require.NoError(t, d.finalizeInstances(t.Context(), nil))
	q, err := d.queue.GetByInstanceUUID(t.Context(), id)
	require.NoError(t, err)
	require.Equal(t, api.MIGRATIONSTATUS_FINISHED, q.MigrationStatus)
	checkCloseBatch(t, d, name, api.BATCHSTATUS_FINISHED, "Finished: 1 of 2 migrated, 1 failed, 0 canceled")
}

func TestFinalizeInstancesReconcilesOnlyOnPeriodicPass(t *testing.T) {
	f := newWatchdogFixture(t)
	f.closePair(t, api.MIGRATIONSTATUS_ERROR, api.MIGRATIONSTATUS_CANCELED)
	batches := f.d.batch
	calls := 0
	installCloseBatches(t, f.d, closeBatchList{batches, func(ctx context.Context, status api.BatchStatusType) ([]string, error) {
		require.True(t, transaction.InTransaction(ctx))
		require.Equal(t, api.BATCHSTATUS_RUNNING, status)
		calls++
		return batches.GetAllNamesByState(ctx, status)
	}})

	for _, only := range []map[uuid.UUID]bool{{f.vm1: true}, {}} {
		require.NoError(t, f.d.finalizeInstances(t.Context(), only))
		require.Zero(t, calls)
		checkCloseBatch(t, f.d, "b1", api.BATCHSTATUS_RUNNING, "")
	}

	require.NoError(t, f.d.finalizeInstances(t.Context(), nil))
	require.Equal(t, 1, calls)
	checkCloseBatch(t, f.d, "b1", api.BATCHSTATUS_FINISHED, "Finished: 0 of 2 migrated, 1 failed, 1 canceled")
}

func (f *watchdogFixture) reconcileClose(t *testing.T) {
	t.Helper()
	workerLock.RLock()
	defer workerLock.RUnlock()
	require.NoError(t, f.d.closeEndedBatches(t.Context()))
}

// A restored database keeps no unfinished work: a batch that ended with a canceled entry loses that entry and becomes an
// ERROR batch that can be started again for it, like a running batch; a batch whose entries all migrated stays FINISHED.
func TestCancelUnfinishedWorkAfterRestore(t *testing.T) {
	f := newWatchdogFixture(t)
	ctx := t.Context()
	f.closePair(t, api.MIGRATIONSTATUS_FINISHED, api.MIGRATIONSTATUS_CANCELED)
	f.reconcileClose(t)
	checkCloseBatch(t, f.d, "b1", api.BATCHSTATUS_FINISHED, "Finished: 1 of 2 migrated, 0 failed, 1 canceled")
	f.setEntry(t, f.vm3, api.MIGRATIONSTATUS_FINISHED, migration.IMPORTSTAGE_COMPLETE, false)
	_, err := f.d.batch.UpdateStatusByName(ctx, "b2", api.BATCHSTATUS_FINISHED, string(api.BATCHSTATUS_FINISHED))
	require.NoError(t, err)

	require.NoError(t, f.d.db.Transaction(ctx, func(ctx context.Context, tx *sql.Tx) error { return cancelUnfinishedWork(ctx, tx) }))

	checkCloseBatch(t, f.d, "b1", api.BATCHSTATUS_ERROR, "Canceled by backup restore")
	entries, err := f.d.queue.GetAllByBatch(ctx, "b1")
	require.NoError(t, err)
	require.Len(t, entries, 1)
	require.Equal(t, f.vm1, entries[0].InstanceUUID)
	checkCloseBatch(t, f.d, "b2", api.BATCHSTATUS_FINISHED, string(api.BATCHSTATUS_FINISHED))
	b, err := f.d.batch.GetByName(ctx, "b1")
	require.NoError(t, err)
	require.True(t, b.CanStart())
}

func TestFinalizeInstancesDefersNonterminalEntries(t *testing.T) {
	for _, status := range []api.MigrationStatusType{
		api.MIGRATIONSTATUS_CONFLICT, api.MIGRATIONSTATUS_BLOCKED, api.MIGRATIONSTATUS_WAITING,
		api.MIGRATIONSTATUS_WAITING_IMPORT,
		api.MIGRATIONSTATUS_CREATING, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, api.MIGRATIONSTATUS_IDLE,
		api.MIGRATIONSTATUS_FINAL_IMPORT, api.MIGRATIONSTATUS_POST_IMPORT, api.MIGRATIONSTATUS_WORKER_DONE,
	} {
		t.Run(string(status), func(t *testing.T) {
			f := newWatchdogFixture(t)
			f.closePair(t, api.MIGRATIONSTATUS_ERROR, status)
			f.reconcileClose(t)
			checkCloseBatch(t, f.d, "b1", api.BATCHSTATUS_RUNNING, "")
			f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_FINISHED, migration.IMPORTSTAGE_COMPLETE, false)
			f.reconcileClose(t)
			checkCloseBatch(t, f.d, "b1", api.BATCHSTATUS_FINISHED, "Finished: 1 of 2 migrated, 1 failed, 0 canceled")
		})
	}
}

func checkCloseDuty(t *testing.T, status api.MigrationStatusType, mask int, recovery sql.NullTime) {
	t.Helper()
	f := newWatchdogFixture(t)
	f.closePair(t, api.MIGRATIONSTATUS_ERROR, status)
	q := f.entry(t, f.vm2)
	q.Obligations = mask
	q.WorkerRecoverySince = recovery
	require.NoError(t, f.d.queue.Update(t.Context(), q))
	f.reconcileClose(t)
	checkCloseBatch(t, f.d, "b1", api.BATCHSTATUS_RUNNING, "")
	q.Obligations = 0
	q.WorkerRecoverySince = sql.NullTime{}
	require.NoError(t, f.d.queue.Update(t.Context(), q))
	f.reconcileClose(t)
	batch, err := f.d.batch.GetByName(t.Context(), "b1")
	require.NoError(t, err)
	require.Equal(t, api.BATCHSTATUS_FINISHED, batch.Status)
}

func TestFinalizeInstancesDefersOutstandingObligations(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status api.MigrationStatusType
		mask   int
	}{
		{"cleanup", api.MIGRATIONSTATUS_CANCELED, migration.CleanupOwed},
		{"restore", api.MIGRATIONSTATUS_CANCELED, migration.RestoreOwed},
		{"volume", api.MIGRATIONSTATUS_CANCELED, migration.RequireWorkerVolume},
		{"error restore", api.MIGRATIONSTATUS_ERROR, migration.RestoreOwed},
		{"finished", api.MIGRATIONSTATUS_FINISHED, migration.CleanupOwed},
		{"finished volume", api.MIGRATIONSTATUS_FINISHED, migration.RequireWorkerVolume},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkCloseDuty(t, tc.status, tc.mask, sql.NullTime{})
		})
	}
}

func TestFinalizeInstancesDefersWorkerRecovery(t *testing.T) {
	for _, status := range []api.MigrationStatusType{api.MIGRATIONSTATUS_ERROR, api.MIGRATIONSTATUS_CANCELED, api.MIGRATIONSTATUS_FINISHED} {
		t.Run(string(status), func(t *testing.T) {
			checkCloseDuty(t, status, 0, sql.NullTime{Time: time.Unix(100, 0).UTC(), Valid: true})
		})
	}
}

func TestFinalizeInstancesDefersOwnedMember(t *testing.T) {
	f := newWatchdogFixture(t)
	f.closePair(t, api.MIGRATIONSTATUS_ERROR, api.MIGRATIONSTATUS_FINISHED)
	checkOwned := func(owner *migration.Owner, err error) {
		t.Helper()
		require.NoError(t, err)
		release := sync.OnceFunc(func() { f.d.owners.Release(owner) })
		defer release()
		timer := time.AfterFunc(time.Minute, release)
		defer timer.Stop()

		f.reconcileClose(t)
		require.True(t, f.d.owners.Holds(owner), "reconciliation lost the owner or waited for its release")
		checkCloseBatch(t, f.d, "b1", api.BATCHSTATUS_RUNNING, "")
	}

	checkOwned(f.d.owners.TryAcquire(f.vm2, migration.OwnerFinalize))
	checkOwned(f.d.owners.TryAcquire(f.vm2, migration.OwnerAdmin))

	f.reconcileClose(t)
	checkCloseBatch(t, f.d, "b1", api.BATCHSTATUS_FINISHED, "Finished: 1 of 2 migrated, 1 failed, 0 canceled")
}

func checkCloseRecheck(t *testing.T, change func(*migration.Batch)) {
	t.Helper()
	f := newWatchdogFixture(t)
	f.closePair(t, api.MIGRATIONSTATUS_ERROR, api.MIGRATIONSTATUS_FINISHED)
	f.startCloseControl(t, api.MIGRATIONSTATUS_CANCELED)
	batches := f.d.batch
	altered := true
	reader := closeBatchRead{batches, func(ctx context.Context, name string) (*migration.Batch, error) {
		b, err := batches.GetByName(ctx, name)
		if err == nil && name == "b1" && altered {
			require.True(t, transaction.InTransaction(ctx))
			change(b)
		}

		return b, err
	}}
	writes := &closeBatchWrites{BatchService: reader}
	installCloseBatches(t, f.d, writes)
	f.reconcileClose(t)
	require.Equal(t, []string{"b2"}, writes.names)
	checkCloseBatch(t, f.d, "b2", api.BATCHSTATUS_FINISHED, "Finished: 0 of 1 migrated, 0 failed, 1 canceled")
	altered = false
	checkCloseBatch(t, f.d, "b1", api.BATCHSTATUS_RUNNING, "")
	f.reconcileClose(t)
	require.Equal(t, []string{"b2", "b1"}, writes.names)
	checkCloseBatch(t, f.d, "b1", api.BATCHSTATUS_FINISHED, "Finished: 1 of 2 migrated, 1 failed, 0 canceled")
}

func TestFinalizeInstancesDefersBatchReset(t *testing.T) {
	checkCloseRecheck(t, func(b *migration.Batch) { b.ResetSince.Valid = true })
}

func TestFinalizeInstancesLeavesEmptyRunningBatch(t *testing.T) {
	f := newWatchdogFixture(t)
	f.addCloseBatch(t)
	f.reconcileClose(t)
	checkCloseBatch(t, f.d, "b3", api.BATCHSTATUS_RUNNING, "Running")
	addCloseMember(t, f.d, "b3", f.vm1, 4, api.MIGRATIONSTATUS_CANCELED)
	f.reconcileClose(t)
	checkCloseBatch(t, f.d, "b3", api.BATCHSTATUS_FINISHED, "Finished: 0 of 1 migrated, 0 failed, 1 canceled")
}

func TestFinalizeInstancesRechecksRunningStatus(t *testing.T) {
	t.Run("stale candidate", func(t *testing.T) {
		checkCloseRecheck(t, func(b *migration.Batch) { b.Status = api.BATCHSTATUS_STOPPED })
	})
	for _, status := range []api.BatchStatusType{api.BATCHSTATUS_STOPPED, api.BATCHSTATUS_ERROR} {
		t.Run(string(status), func(t *testing.T) {
			f := newWatchdogFixture(t)
			f.closePair(t, api.MIGRATIONSTATUS_FINISHED, api.MIGRATIONSTATUS_ERROR)
			_, err := f.d.batch.UpdateStatusByName(t.Context(), "b1", status, "keep this")
			require.NoError(t, err)
			require.NoError(t, f.d.finalizeInstances(t.Context(), nil))
			checkCloseBatch(t, f.d, "b1", status, "keep this")
		})
	}
}

func TestFinalizeInstancesPreservesFinishedMessages(t *testing.T) {
	f := newWatchdogFixture(t)
	f.closePair(t, api.MIGRATIONSTATUS_FINISHED, api.MIGRATIONSTATUS_CANCELED)
	f.startCloseControl(t, api.MIGRATIONSTATUS_FINISHED)
	writes := &closeBatchWrites{BatchService: f.d.batch}
	installCloseBatches(t, f.d, writes)
	require.NoError(t, f.d.finalizeInstances(t.Context(), nil))
	require.ElementsMatch(t, []string{"b1", "b2"}, writes.names)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_ERROR, migration.IMPORTSTAGE_COMPLETE, false)
	f.setEntry(t, f.vm3, api.MIGRATIONSTATUS_CANCELED, migration.IMPORTSTAGE_COMPLETE, false)
	for _, only := range []map[uuid.UUID]bool{nil, {f.vm2: true, f.vm3: true}, nil} {
		require.NoError(t, f.d.finalizeInstances(t.Context(), only))
		require.Len(t, writes.names, 2)
		checkCloseBatch(t, f.d, "b1", api.BATCHSTATUS_FINISHED, "Finished: 1 of 2 migrated, 0 failed, 1 canceled")
		checkCloseBatch(t, f.d, "b2", api.BATCHSTATUS_FINISHED, "Finished")
	}
}

func TestFinalizeInstancesKeepsPlainSuccessfulCompletion(t *testing.T) {
	for _, status := range []api.BatchStatusType{api.BATCHSTATUS_RUNNING, api.BATCHSTATUS_STOPPED, api.BATCHSTATUS_ERROR} {
		t.Run(string(status), func(t *testing.T) {
			d, id, name := prepareCloseFinalizer(t, status)
			require.NoError(t, d.finalizeInstances(t.Context(), map[uuid.UUID]bool{id: true}))
			checkCloseBatch(t, d, name, api.BATCHSTATUS_FINISHED, "Finished")
		})
	}
}

func TestFinalizeInstancesReconcilesDespiteFinalizerErrors(t *testing.T) {
	for _, tc := range []struct {
		name    string
		running bool
		held    bool
	}{
		{"running", true, false},
		{"held", false, true},
		{"both", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			originalSource := source.NewVMSource
			t.Cleanup(func() { source.NewVMSource = originalSource })
			f := newWatchdogFixture(t)
			f.addCloseBatch(t)
			addCloseMember(t, f.d, "b3", f.vm1, 4, api.MIGRATIONSTATUS_ERROR)
			running, held := errors.New("running check"), errors.New("held check")
			if tc.running {
				f.setEntry(t, f.vm1, api.MIGRATIONSTATUS_WORKER_DONE, migration.IMPORTSTAGE_COMPLETE, true)
			}

			if tc.held {
				f.setEntry(t, f.vm3, api.MIGRATIONSTATUS_WORKER_DONE, migration.IMPORTSTAGE_COMPLETE, true)
				_, err := f.d.batch.UpdateStatusByName(t.Context(), "b2", api.BATCHSTATUS_STOPPED, "held")
				require.NoError(t, err)
			}

			source.NewVMSource = func(api.Source) (source.Source, error) {
				return &source.SourceMock{
					TimeoutFunc:    func() time.Duration { return time.Second },
					ConnectFunc:    func(context.Context) error { return nil },
					DisconnectFunc: func(context.Context) error { return nil },
					GetAllVMsFunc: func(_ context.Context, ids ...string) (migration.Instances, migration.Networks, migration.Warnings, error) {
						if len(ids) == 1 && ids[0] == "VirtualMachine:vm-3" {
							return nil, nil, nil, held
						}

						return nil, nil, nil, running
					},
				}, nil
			}

			err := f.d.finalizeInstances(t.Context(), nil)
			require.Equal(t, tc.running, errors.Is(err, running))
			require.Equal(t, tc.held, errors.Is(err, held))
			checkCloseBatch(t, f.d, "b3", api.BATCHSTATUS_FINISHED, "Finished: 0 of 1 migrated, 1 failed, 0 canceled")
		})
	}
}

func TestFinalizeInstancesReportsEnumerationFailure(t *testing.T) {
	f := newWatchdogFixture(t)
	f.closePair(t, api.MIGRATIONSTATUS_ERROR, api.MIGRATIONSTATUS_ERROR)
	failure := errors.New("enumeration")
	reads := 0
	batches := f.d.batch
	reader := closeBatchRead{batches, func(ctx context.Context, name string) (*migration.Batch, error) {
		reads++
		return batches.GetByName(ctx, name)
	}}
	installCloseBatches(t, f.d, closeBatchList{reader, func(context.Context, api.BatchStatusType) ([]string, error) {
		return []string{"b1"}, failure
	}})

	err := f.d.finalizeInstances(t.Context(), nil)
	require.ErrorIs(t, err, failure)
	require.EqualError(t, err, "Failed to get running batches: enumeration")
	require.Zero(t, reads)
	checkCloseBatch(t, f.d, "b1", api.BATCHSTATUS_RUNNING, "")
}

func TestFinalizeInstancesIsolatesReconciliationFailures(t *testing.T) {
	for _, step := range []string{"parent read", "entry read", "write", "after write", "two failures"} {
		t.Run(step, func(t *testing.T) {
			f := newWatchdogFixture(t)
			f.closePair(t, api.MIGRATIONSTATUS_ERROR, api.MIGRATIONSTATUS_ERROR)
			f.startCloseControl(t, api.MIGRATIONSTATUS_CANCELED)
			f.addCloseBatch(t)
			addCloseMember(t, f.d, "b3", f.vm1, 4, api.MIGRATIONSTATUS_FINISHED)
			d := f.d
			first, middle := errors.New("first"), errors.New("middle")
			batches, entries := d.batch, d.queue
			var reads []string
			list := closeBatchList{batches, func(context.Context, api.BatchStatusType) ([]string, error) {
				return []string{"b1", "b2", "b3"}, nil
			}}
			reader := closeBatchRead{list, func(ctx context.Context, name string) (*migration.Batch, error) {
				reads = append(reads, name)
				if name == "b1" && step == "two failures" {
					return nil, first
				}

				if name == "b2" && step == "parent read" {
					return nil, middle
				}

				return batches.GetByName(ctx, name)
			}}
			t.Cleanup(func() { d.queue = entries })
			d.queue = closeQueueRead{entries, func(ctx context.Context, name string) (migration.QueueEntries, error) {
				if name == "b2" && step == "entry read" {
					return nil, middle
				}

				return entries.GetAllByBatch(ctx, name)
			}}
			writes := &closeBatchWrites{BatchService: reader}
			writes.write = func(ctx context.Context, name string, status api.BatchStatusType, message string) (*migration.Batch, error) {
				if name == "b2" && step == "write" {
					return nil, middle
				}

				b, err := batches.UpdateStatusByName(ctx, name, status, message)
				if err == nil && name == "b2" && (step == "after write" || step == "two failures") {
					return nil, middle
				}

				return b, err
			}

			installCloseBatches(t, d, writes)
			err := d.finalizeInstances(t.Context(), nil)
			require.Equal(t, []string{"b1", "b2", "b3"}, reads)
			require.ErrorIs(t, err, middle)
			require.ErrorContains(t, err, `Failed to close batch "b2": middle`)
			d.batch = batches
			if step == "two failures" {
				require.ErrorIs(t, err, first)
				require.ErrorContains(t, err, `Failed to close batch "b1": first`)
				checkCloseBatch(t, d, "b1", api.BATCHSTATUS_RUNNING, "")
			} else {
				checkCloseBatch(t, d, "b1", api.BATCHSTATUS_FINISHED, "Finished: 0 of 2 migrated, 2 failed, 0 canceled")
			}

			checkCloseBatch(t, d, "b2", api.BATCHSTATUS_RUNNING, "Running")
			checkCloseBatch(t, d, "b3", api.BATCHSTATUS_FINISHED, "Finished")
		})
	}
}

func newCloseRetry(t *testing.T) *watchdogFixture {
	t.Helper()
	f := newWatchdogFixture(t)
	d, ctx := f.d, t.Context()
	_, err := d.batch.StopBatchByName(ctx, "b1")
	require.NoError(t, err)
	b, err := d.batch.StartBatchByName(ctx, "b1", d.window, d.network, d.queue)
	require.NoError(t, err)
	require.NotZero(t, b.StartDate)
	f.closePair(t, api.MIGRATIONSTATUS_FINISHED, api.MIGRATIONSTATUS_CANCELED)
	return f
}

func (f *watchdogFixture) finishForRetry(t *testing.T) {
	t.Helper()
	require.NoError(t, f.d.finalizeInstances(t.Context(), nil))
	checkCloseBatch(t, f.d, "b1", api.BATCHSTATUS_FINISHED, "Finished: 1 of 2 migrated, 0 failed, 1 canceled")
}

func (f *watchdogFixture) seedClosedRetry(t *testing.T) {
	t.Helper()
	_, err := f.d.batch.UpdateStatusByName(t.Context(), "b1", api.BATCHSTATUS_FINISHED, "Finished: 1 of 2 migrated, 0 failed, 1 canceled")
	require.NoError(t, err)
	checkCloseBatch(t, f.d, "b1", api.BATCHSTATUS_FINISHED, "Finished: 1 of 2 migrated, 0 failed, 1 canceled")
}

func TestRetryReopensFinishedBatchWithBlockedEntry(t *testing.T) {
	f := newCloseRetry(t)
	f.seedClosedRetry(t)
	d, ctx := f.d, t.Context()
	inst, err := d.instance.GetByUUID(ctx, f.vm2)
	require.NoError(t, err)
	batch, err := d.batch.GetByName(ctx, "b1")
	require.NoError(t, err)
	reason := inst.DisabledReason(batch.Config.RestrictionOverrides)
	require.Error(t, reason)

	q, err := d.queue.RetryByUUID(ctx, f.vm2, d.network)
	require.NoError(t, err)
	require.Equal(t, api.MIGRATIONSTATUS_BLOCKED, q.MigrationStatus)
	require.Equal(t, reason.Error(), q.MigrationStatusMessage)
	stored := f.entry(t, f.vm2)
	require.Equal(t, api.MIGRATIONSTATUS_BLOCKED, stored.MigrationStatus)
	require.Equal(t, reason.Error(), stored.MigrationStatusMessage)
	checkCloseBatch(t, d, "b1", api.BATCHSTATUS_RUNNING, "Running")
	require.NoError(t, d.finalizeInstances(ctx, nil))
	checkCloseBatch(t, d, "b1", api.BATCHSTATUS_RUNNING, "Running")
}

func TestApplyRetryRejectsStaleClosedBatchPlan(t *testing.T) {
	f := newCloseRetry(t)
	d, ctx := f.d, t.Context()
	plan, err := d.queue.PrepareRetry(ctx, f.vm2, d.network)
	require.NoError(t, err)
	before := f.entry(t, f.vm2)
	f.finishForRetry(t)
	q, err := d.queue.ApplyRetry(ctx, plan, d.network)
	require.Nil(t, q)
	require.ErrorIs(t, err, migration.ErrOperationNotPermitted)
	require.EqualError(t, err, fmt.Sprintf("Queue entry %q or its placement inputs changed, try again: %v", f.vm2, migration.ErrOperationNotPermitted))
	require.Equal(t, before, f.entry(t, f.vm2))
	checkCloseBatch(t, d, "b1", api.BATCHSTATUS_FINISHED, "Finished: 1 of 2 migrated, 0 failed, 1 canceled")

	plan, err = d.queue.PrepareRetry(ctx, f.vm2, d.network)
	require.NoError(t, err)
	q, err = d.queue.ApplyRetry(ctx, plan, d.network)
	require.NoError(t, err)
	require.NotNil(t, q)
	checkCloseBatch(t, d, "b1", api.BATCHSTATUS_RUNNING, "Running")
}

func TestApplyRetryRollsBackFailedReopen(t *testing.T) {
	checkReopenRollback(t, true)
}

func TestApplyRetrySharesOuterTransaction(t *testing.T) {
	checkReopenRollback(t, false)
}

func checkReopenRollback(t *testing.T, failWrite bool) {
	t.Helper()
	f := newCloseRetry(t)
	d, ctx := f.d, t.Context()
	q := f.entry(t, f.vm2)
	q.MigrationStatusMessage = "old cancellation"
	q.BackgroundPasses = 3
	q.LastPassChangedBytes = sql.NullInt64{Int64: 42, Valid: true}
	q.FinalGuardDiverted = true
	q.FailedExecutionID = uuid.NewString()
	q.FailedCommand = api.WORKERCOMMAND_IMPORT_DISKS
	require.NoError(t, d.queue.Update(ctx, q))
	f.seedClosedRetry(t)

	tx := transaction.Enable(d.db.DB)
	cursors := sqlite.NewQueueCursors(tx)
	type snapshot struct {
		batch      *migration.Batch
		entry      *migration.QueueEntry
		cursor     migration.QueueCursor
		deliveries int64
	}

	read := func(ctx context.Context, s *snapshot) error {
		var err error
		s.batch, err = d.batch.GetByName(ctx, "b1")
		if err != nil {
			return err
		}

		s.entry, err = d.queue.GetByInstanceUUID(ctx, f.vm2)
		if err != nil {
			return err
		}

		s.cursor, err = cursors.Get(ctx, q.ID)
		if err != nil {
			return err
		}

		s.deliveries, err = cursors.Deliveries(ctx, q.ID)
		return err
	}

	var before, inside, after snapshot
	require.NoError(t, transaction.Do(ctx, func(ctx context.Context) error {
		err := cursors.Invalidate(ctx, q.ID, uuid.NewString())
		if err != nil {
			return err
		}

		err = cursors.RecordDelivery(ctx, q.ID, true, false)
		if err != nil {
			return err
		}

		return read(ctx, &before)
	}))
	require.NotZero(t, before.batch.StartDate)
	require.Equal(t, 3, before.entry.BackgroundPasses)
	require.True(t, before.cursor.Generation != "" || before.deliveries > 0)

	failure := errors.New("parent write")
	abort := errors.New("abort outer transaction")
	batches := &closeBatchWrites{BatchService: d.batch}
	if failWrite {
		batches.write = func(ctx context.Context, name string, status api.BatchStatusType, message string) (*migration.Batch, error) {
			b, err := d.batch.UpdateStatusByName(ctx, name, status, message)
			if err != nil {
				return nil, err
			}

			err = read(ctx, &inside)
			if err != nil {
				return nil, err
			}

			return b, failure
		}
	}

	svc := migration.NewQueueService(sqlite.NewQueue(tx), sqlite.NewQueueCursors(tx), batches, d.instance, d.source, d.target, d.window, migration.WithQueueEntryOwners(d.owners))
	plan, err := svc.PrepareRetry(ctx, f.vm2, d.network)
	require.NoError(t, err)
	if failWrite {
		result, err := svc.ApplyRetry(ctx, plan, d.network)
		require.Nil(t, result)
		require.ErrorIs(t, err, failure)
		require.EqualError(t, err, `Failed to reopen batch "b1": parent write`)
	} else {
		err = transaction.Do(ctx, func(ctx context.Context) error {
			_, err := svc.ApplyRetry(ctx, plan, d.network)
			if err != nil {
				return err
			}

			err = read(ctx, &inside)
			if err != nil {
				return err
			}

			return abort
		})
		require.ErrorIs(t, err, abort)
	}

	require.Equal(t, []string{"b1"}, batches.names)
	require.Equal(t, api.BATCHSTATUS_RUNNING, inside.batch.Status)
	require.Equal(t, "Running", inside.batch.StatusMessage)
	require.Equal(t, before.batch.StartDate, inside.batch.StartDate)
	require.NotEqual(t, before.entry.SecretToken, inside.entry.SecretToken)
	require.Zero(t, inside.entry.BackgroundPasses)
	require.True(t, !reflect.DeepEqual(before.cursor, inside.cursor) || before.deliveries != inside.deliveries)
	require.NoError(t, transaction.Do(ctx, func(ctx context.Context) error { return read(ctx, &after) }))
	require.Equal(t, before, after)
}

func TestRetryAndReconcileNextOutcome(t *testing.T) {
	f := newCloseRetry(t)
	d, ctx := f.d, t.Context()
	b, err := d.batch.GetByName(ctx, "b1")
	require.NoError(t, err)
	inst, err := d.instance.GetByUUID(ctx, f.vm2)
	require.NoError(t, err)

	// Allow the minimal fixture VM through the batch restrictions.
	b.Config.RestrictionOverrides = api.InstanceRestrictionOverride{AllowUnknownOS: true, AllowNoIPv4: true, AllowNoBackgroundImport: true, AllowExistingSnapshots: true}

	require.NoError(t, inst.DisabledReason(b.Config.RestrictionOverrides))
	batches := sqlite.NewBatch(transaction.Enable(d.db.DB))
	require.NoError(t, transaction.Do(ctx, func(ctx context.Context) error { return batches.Update(ctx, b.Name, *b) }))
	f.finishForRetry(t)
	sibling := f.entry(t, f.vm1)
	plan, err := d.queue.PrepareRetry(ctx, f.vm2, d.network)
	require.NoError(t, err)
	q, err := d.queue.ApplyRetry(ctx, plan, d.network)
	require.NoError(t, err)
	require.Equal(t, api.MIGRATIONSTATUS_WAITING, q.MigrationStatus)
	require.Equal(t, "Performing initial migration checks", q.MigrationStatusMessage)
	checkCloseBatch(t, d, "b1", api.BATCHSTATUS_RUNNING, "Running")
	reopened, err := d.batch.GetByName(ctx, "b1")
	require.NoError(t, err)
	require.Equal(t, b.StartDate, reopened.StartDate)
	require.Equal(t, sibling, f.entry(t, f.vm1))
	require.Equal(t, api.MIGRATIONSTATUS_WAITING, f.entry(t, f.vm2).MigrationStatus)
	require.NoError(t, d.finalizeInstances(ctx, nil))
	checkCloseBatch(t, d, "b1", api.BATCHSTATUS_RUNNING, "Running")

	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_ERROR, migration.IMPORTSTAGE_COMPLETE, false)
	require.NoError(t, d.finalizeInstances(ctx, nil))
	checkCloseBatch(t, d, "b1", api.BATCHSTATUS_FINISHED, "Finished: 1 of 2 migrated, 1 failed, 0 canceled")
}
