package api

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/migration/repo/sqlite"
	"github.com/FuturFusion/migration-manager/internal/transaction"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// Start creation to open a fresh cursor generation with no completed disks.
func newGuardedRestore(t *testing.T) (*watchdogFixture, migration.QueueEntry, time.Time) {
	t.Helper()
	f := newWatchdogFixture(t)
	ctx := t.Context()
	inst, err := f.d.instance.GetByUUID(ctx, f.vm2)
	require.NoError(t, err)
	inst.Properties.BackgroundImport = true
	inst.Properties.Disks = []api.InstancePropertiesDisk{{Name: "disk-0", Supported: true, BackgroundImportVerified: true}}
	require.NoError(t, f.d.instance.Update(ctx, inst, true))
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_WAITING, migration.IMPORTSTAGE_BACKGROUND, true)
	created, err := f.d.queue.UpdateStatusByUUID(ctx, f.vm2, api.MIGRATIONSTATUS_CREATING, "Creating target", migration.IMPORTSTAGE_BACKGROUND, nil)
	require.NoError(t, err)
	require.NotEmpty(t, created.CursorGeneration)

	q := f.entry(t, f.vm2)
	q.MigrationStatus = api.MIGRATIONSTATUS_ERROR
	q.MigrationStatusMessage = "copy failed"
	q.ImportStage = migration.IMPORTSTAGE_FINAL
	q.BackgroundPasses = 1
	q.LastBackgroundSync = time.Unix(100, 0).UTC()
	q.LastPassChangedBytes = sql.NullInt64{Int64: 42, Valid: true}
	q.FailedExecutionID = "F1"
	q.FailedCommand = api.WORKERCOMMAND_FINALIZE_IMPORT
	q.LastWorkerStatus = api.WORKERRESPONSE_FAILED
	q.Obligations = migration.RestoreOwed
	q.FinalPowerCheckPending = false
	q.FinalRestoreSuppressed = false
	q.FinalGuardDiverted = false
	require.NoError(t, f.d.queue.Update(ctx, q))

	old := time.Unix(200, 0).UTC()
	require.NoError(t, f.d.queueHandler.InitWorkerCache(map[uuid.UUID]time.Time{f.vm2: old}))
	return f, *f.entry(t, f.vm2), old
}

func TestReconcileErrorRestore_ReturnsGuardedFinal(t *testing.T) {
	f, q, old := newGuardedRestore(t)
	now := time.Unix(3600, 0).UTC()
	useClock(t, &now)
	observe := func() {
		t.Helper()
		f.d.reconcileErrorRestore(t.Context(), q)
		require.Zero(t, f.d.owners.Len())
		require.Equal(t, f.sourceConnects, f.sourceDisconnects)
	}

	pending := func() {
		t.Helper()
		observe()
		require.Equal(t, q, *f.entry(t, f.vm2))
		require.Equal(t, old, f.d.queueHandler.LastWorkerUpdate(f.vm2))
	}

	pending()
	require.Equal(t, 1, f.powerOns)
	require.True(t, f.sourceOn)
	now = now.Add(time.Minute)
	pending()
	now = now.Add(sourceRestoreSettle - time.Nanosecond)
	pending()
	now = now.Add(time.Nanosecond)
	observe()

	require.Equal(t, 1, f.powerOns)
	require.Equal(t, 4, f.sourceConnects)
	got := f.entry(t, f.vm2)
	require.Equal(t, api.MIGRATIONSTATUS_IDLE, got.MigrationStatus)
	require.Equal(t, migration.IMPORTSTAGE_BACKGROUND, got.ImportStage)
	require.True(t, got.FinalGuardDiverted)
	require.Zero(t, got.Obligations)
	require.Equal(t, q.BackgroundPasses, got.BackgroundPasses)
	require.Equal(t, q.LastPassChangedBytes, got.LastPassChangedBytes)
	require.Equal(t, q.LastBackgroundSync, got.LastBackgroundSync)
	require.Equal(t, q.FailedExecutionID, got.FailedExecutionID)
	require.Equal(t, q.FailedCommand, got.FailedCommand)
	require.True(t, f.d.queueHandler.LastWorkerUpdate(f.vm2).After(old))
}

func TestRestoreReturn_RecoveryDomains(t *testing.T) {
	for _, kind := range []migration.OwnerKind{migration.OwnerCancel, migration.OwnerWatchdog, migration.OwnerRecovery} {
		name := string(kind)
		if kind != migration.OwnerRecovery {
			name = "GUARD/" + name
		}

		t.Run(name, func(t *testing.T) {
			f, q, old := newGuardedRestore(t)
			ctx := t.Context()
			now := time.Unix(3600, 0).UTC()
			useClock(t, &now)
			f.sourceOn = true
			var observe func()
			switch kind {
			case migration.OwnerCancel:
				owner, err := f.d.owners.TryAcquire(f.vm2, kind)
				require.NoError(t, err)
				defer f.d.owners.Release(owner)
				observe = func() {
					f.d.recoverOwnedSource(owner)
					require.True(t, f.d.owners.Holds(owner))
				}

			case migration.OwnerWatchdog:
				q.Obligations = 0
				q.WorkerRecoverySince = sql.NullTime{Time: now, Valid: true}
				require.NoError(t, f.d.queue.Update(ctx, &q))
				q = *f.entry(t, f.vm2)
				observe = func() { require.NoError(t, f.d.restoreSource(ctx, q)) }
			case migration.OwnerRecovery:
				observe = func() { f.d.reconcileErrorRestore(ctx, q) }
			}

			observe()
			require.Equal(t, q, *f.entry(t, f.vm2))
			require.Equal(t, old, f.d.queueHandler.LastWorkerUpdate(f.vm2))
			now = now.Add(sourceRestoreSettle)
			observe()
			got := f.entry(t, f.vm2)
			require.Zero(t, got.Obligations)
			require.False(t, got.WorkerRecoverySince.Valid)
			if kind == migration.OwnerRecovery {
				require.Equal(t, api.MIGRATIONSTATUS_IDLE, got.MigrationStatus)
				require.True(t, got.FinalGuardDiverted)
				require.True(t, f.d.queueHandler.LastWorkerUpdate(f.vm2).After(old))
				return
			}

			require.Equal(t, api.MIGRATIONSTATUS_ERROR, got.MigrationStatus)
			require.False(t, got.FinalGuardDiverted)
			require.Equal(t, old, f.d.queueHandler.LastWorkerUpdate(f.vm2))
		})
	}
}

func TestRestoreReturn_GUARDTransaction(t *testing.T) {
	f, q, old := newGuardedRestore(t)
	owner, err := f.d.owners.TryAcquire(f.vm2, migration.OwnerRecovery)
	require.NoError(t, err)
	defer f.d.owners.Release(owner)
	ctx := t.Context()
	err = transaction.Do(ctx, func(tx context.Context) error {
		err := f.d.queue.CompleteErrorRestore(tx, owner, q)
		require.ErrorContains(t, err, "inside an open transaction")
		return nil
	})
	require.NoError(t, err)

	// Let the update succeed and reject its commit.
	_, err = f.d.db.DB.ExecContext(ctx, `PRAGMA foreign_keys = ON;
CREATE TEMP TABLE restore_parent (id INTEGER PRIMARY KEY);
CREATE TEMP TABLE restore_child (id INTEGER REFERENCES restore_parent(id) DEFERRABLE INITIALLY DEFERRED);
CREATE TEMP TRIGGER reject_restore AFTER UPDATE ON queue
BEGIN INSERT INTO restore_child VALUES (1); END`)
	require.NoError(t, err)
	var log bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&log, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })

	err = f.d.queue.CompleteErrorRestore(ctx, owner, q)
	require.ErrorContains(t, err, "FOREIGN KEY")
	require.Equal(t, q, *f.entry(t, f.vm2))
	require.Equal(t, old, f.d.queueHandler.LastWorkerUpdate(f.vm2))
	require.NotContains(t, log.String(), "Queued one corrective background pass after source restore")
}

func TestRestoreReturn_AfterCorrection(t *testing.T) {
	for _, name := range []string{"still missing", "later final fails"} {
		t.Run(name, func(t *testing.T) {
			f, q, _ := newGuardedRestore(t)
			ctx := migration.WithWorkerAttempt(t.Context(), q.SecretToken)
			owner, err := f.d.owners.TryAcquire(f.vm2, migration.OwnerRecovery)
			require.NoError(t, err)
			err = f.d.queue.CompleteErrorRestore(ctx, owner, q)
			f.d.owners.Release(owner)
			require.NoError(t, err)
			require.Equal(t, api.MIGRATIONSTATUS_IDLE, f.entry(t, f.vm2).MigrationStatus)

			if name == "later final fails" {
				f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_FINAL_IMPORT, migration.IMPORTSTAGE_FINAL, true)
				report := api.WorkerResponse{Status: api.WORKERRESPONSE_FAILED, Command: api.WORKERCOMMAND_FINALIZE_IMPORT, ExecutionID: "F2", StatusMessage: "second failure"}
				failed, err := f.d.queue.ProcessWorkerUpdate(ctx, f.vm2, report)
				require.NoError(t, err)
				require.NotNil(t, failed.Recovery)
				defer f.d.owners.Release(failed.Recovery)
				seen := f.entry(t, f.vm2)
				require.True(t, seen.ErrorRestoreOwed())
				require.NoError(t, f.d.queue.CompleteErrorRestore(ctx, failed.Recovery, *seen))
				seen.Obligations &^= migration.RestoreOwed
				require.Equal(t, seen, f.entry(t, f.vm2))
				return
			}

			f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, true)
			report := api.WorkerResponse{Status: api.WORKERRESPONSE_SUCCESS, Command: api.WORKERCOMMAND_IMPORT_DISKS, ExecutionID: "B1"}
			done, err := f.d.queue.ProcessWorkerUpdate(ctx, f.vm2, report)
			require.NoError(t, err)
			require.Equal(t, 2, done.BackgroundPasses)
			require.True(t, done.FinalGuardDiverted)
			require.Equal(t, api.MIGRATIONSTATUS_IDLE, done.MigrationStatus)
			require.Equal(t, migration.IMPORTSTAGE_FINAL, done.ImportStage)
			_, err = f.d.queue.BeginWorkerPoll(ctx, f.vm2)
			require.NoError(t, err)
			stopped := f.entry(t, f.vm2)
			require.Equal(t, api.MIGRATIONSTATUS_ERROR, stopped.MigrationStatus)
			require.Equal(t, `Final import stopped before a full copy of disk "disk-0": it has no valid change-tracking cursor and the guard already ran one background pass for it. The source VM keeps running. Check change tracking (CBT) on the source VM, then cancel and retry the migration, or allow a full copy at finalize in the batch configuration, which can keep the source VM off for hours.`, stopped.MigrationStatusMessage)
			require.True(t, stopped.FinalGuardDiverted)
			require.Zero(t, f.d.owners.Len())
		})
	}
}

// lifecycleCapture records the actions of the lifecycle events that the daemon sends.
type lifecycleCapture struct {
	mu      sync.Mutex
	actions []string
}

func (c *lifecycleCapture) Enabled(context.Context, slog.Level) bool { return true }

func (c *lifecycleCapture) Handle(_ context.Context, r slog.Record) error {
	r.Attrs(func(a slog.Attr) bool {
		event, ok := a.Value.Any().(api.EventLifecycle)
		if ok {
			c.mu.Lock()
			c.actions = append(c.actions, event.Action)
			c.mu.Unlock()
		}

		return true
	})

	return nil
}

func (c *lifecycleCapture) WithAttrs([]slog.Attr) slog.Handler { return c }

func (c *lifecycleCapture) WithGroup(string) slog.Handler { return c }

func (c *lifecycleCapture) seen() []string {
	c.mu.Lock()
	defer c.mu.Unlock()

	return append([]string(nil), c.actions...)
}

// GetNextWindow runs in the handler's lifecycle callback.
type restoreLifecycleQueue struct {
	migration.QueueService
	loads int
	entry migration.QueueEntry
}

func (q *restoreLifecycleQueue) GetNextWindow(ctx context.Context, entry migration.QueueEntry) (*migration.Window, error) {
	q.loads++
	q.entry = entry
	return q.QueueService.GetNextWindow(ctx, entry)
}

func TestWorkerUpdate_RepeatedFinalFailureHasNoLifecycleEffect(t *testing.T) {
	const final = api.WORKERCOMMAND_FINALIZE_IMPORT
	for _, tc := range []struct {
		name   string
		status api.MigrationStatusType
		stage  migration.ImportStage
	}{
		{"idle", api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_FINAL},
		{"reopened final", api.MIGRATIONSTATUS_FINAL_IMPORT, migration.IMPORTSTAGE_FINAL},
		{"done", api.MIGRATIONSTATUS_WORKER_DONE, migration.IMPORTSTAGE_COMPLETE},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newWatchdogFixture(t)
			close(f.d.migrationCh)
			f.setEntry(t, f.vm2, tc.status, tc.stage, true)
			q := f.entry(t, f.vm2)
			q.BackgroundPasses = 2
			q.FinalGuardDiverted = true
			q.FailedExecutionID = "F1"
			q.FailedCommand = final
			require.NoError(t, f.d.queue.Update(t.Context(), q))
			if tc.status == api.MIGRATIONSTATUS_FINAL_IMPORT {
				f.reopenFailureDB(t)
			}

			capture := &lifecycleCapture{}
			f.d.logHandler.AddHandler(capture)
			require.Empty(t, f.d.wakeState().take())
			probe := &restoreLifecycleQueue{QueueService: f.d.queue}
			f.d.queue = probe
			before := f.entry(t, f.vm2)
			contact := f.silent(t, f.vm2, time.Hour, false)
			require.Equal(t, http.StatusOK, f.postFailure(t, before.SecretToken, "F1", final))
			require.Empty(t, capture.seen())
			require.Empty(t, f.d.wakeState().take())
			require.Equal(t, before, f.entry(t, f.vm2))
			require.Zero(t, f.sourceConnects)
			require.Zero(t, f.d.owners.Len())
			require.Zero(t, probe.loads)
			require.Equal(t, contact, f.d.queueHandler.LastWorkerUpdate(f.vm2))
		})
	}

	t.Run("GUARD/genuine failure", func(t *testing.T) {
		f := newWatchdogFixture(t)
		close(f.d.migrationCh)
		f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_FINAL_IMPORT, migration.IMPORTSTAGE_FINAL, true)
		token := f.entry(t, f.vm2).SecretToken
		probe := &restoreLifecycleQueue{QueueService: f.d.queue}
		f.d.queue = probe
		require.Equal(t, http.StatusOK, f.postFailure(t, token, "F1", final))
		require.Equal(t, 1, f.powerOns)
		require.True(t, f.entry(t, f.vm2).ErrorRestoreOwed())
		require.Zero(t, f.d.owners.Len())
		require.Zero(t, probe.loads)
	})

	for _, tc := range []struct {
		name    string
		status  api.MigrationStatusType
		stage   migration.ImportStage
		command api.WorkerCommandType
	}{
		{"sync", api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, api.WORKERCOMMAND_IMPORT_DISKS},
		{"final", api.MIGRATIONSTATUS_POST_IMPORT, migration.IMPORTSTAGE_COMPLETE, api.WORKERCOMMAND_POST_IMPORT},
	} {
		t.Run("GUARD/"+tc.name, func(t *testing.T) {
			f := newWatchdogFixture(t)
			close(f.d.migrationCh)
			f.setEntry(t, f.vm2, tc.status, tc.stage, true)
			capture := &lifecycleCapture{}
			f.d.logHandler.AddHandler(capture)
			probe := &restoreLifecycleQueue{QueueService: f.d.queue}
			f.d.queue = probe
			ctx := migration.WithWorkerAttempt(t.Context(), f.entry(t, f.vm2).SecretToken)
			body, err := json.Marshal(api.WorkerResponse{Status: api.WORKERRESPONSE_SUCCESS, Command: tc.command, ExecutionID: "success"})
			require.NoError(t, err)
			req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/:update", bytes.NewReader(body))
			req.SetPathValue("uuid", f.vm2.String())
			w := httptest.NewRecorder()
			require.NoError(t, workerUpdatePost(f.d, req).Render(w))
			require.Equal(t, http.StatusOK, w.Code)
			require.Equal(t, 1, probe.loads)
			require.Len(t, capture.seen(), 1)
		})
	}
}

func TestRestoreReturn_ReportedFinal(t *testing.T) {
	for _, name := range []string{"first return", "GUARD/already diverted"} {
		t.Run(name, func(t *testing.T) {
			f := newWatchdogFixture(t)
			ctx := t.Context()
			now := time.Now().UTC()
			useClock(t, &now)
			close(f.d.migrationCh)

			diverted := name == "GUARD/already diverted"
			f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_FINAL_IMPORT, migration.IMPORTSTAGE_FINAL, true)
			q := f.entry(t, f.vm2)
			q.BackgroundPasses = 1
			q.FinalGuardDiverted = diverted
			require.NoError(t, f.d.queue.Update(ctx, q))

			inst, err := f.d.instance.GetByUUID(ctx, f.vm2)
			require.NoError(t, err)
			inst.Properties.BackgroundImport = true
			inst.Properties.Disks = []api.InstancePropertiesDisk{{Name: "root", Supported: true, BackgroundImportVerified: true}}
			require.NoError(t, f.d.instance.Update(ctx, inst, true))

			cursors := sqlite.NewQueueCursors(transaction.Enable(f.d.db.DB))
			require.NoError(t, transaction.Do(ctx, func(ctx context.Context) error {
				return cursors.Invalidate(ctx, q.ID, "g1")
			}))

			token := q.SecretToken
			require.Equal(t, http.StatusOK, f.postFailure(t, token, "run", api.WORKERCOMMAND_FINALIZE_IMPORT))
			failed := f.entry(t, f.vm2)
			require.Equal(t, api.MIGRATIONSTATUS_ERROR, failed.MigrationStatus)
			require.Equal(t, migration.RestoreOwed, failed.Obligations)
			require.Equal(t, 1, f.powerOns)

			var old time.Time
			if !diverted {
				old = f.silent(t, f.vm2, 30*time.Minute, false)
			}

			f.pass(t)
			now = now.Add(sourceRestoreSettle)
			f.pass(t)

			got := f.entry(t, f.vm2)
			require.Zero(t, got.Obligations)
			require.Zero(t, f.d.owners.Len())
			require.Equal(t, "run", got.FailedExecutionID)
			require.Equal(t, api.WORKERCOMMAND_FINALIZE_IMPORT, got.FailedCommand)
			require.True(t, got.FinalGuardDiverted)
			if diverted {
				require.Equal(t, api.MIGRATIONSTATUS_ERROR, got.MigrationStatus)
				require.Equal(t, "copy failed", got.MigrationStatusMessage)
				return
			}

			require.Equal(t, api.MIGRATIONSTATUS_IDLE, got.MigrationStatus)
			require.Equal(t, migration.IMPORTSTAGE_BACKGROUND, got.ImportStage)
			require.Equal(t, 1, got.BackgroundPasses)
			require.Equal(t, `Final import deferred. Disk "root" has no valid change-tracking cursor. The source VM was observed running. One corrective background pass is queued (1/1).`, got.MigrationStatusMessage)
			require.True(t, f.d.queueHandler.LastWorkerUpdate(f.vm2).After(old))

			require.Equal(t, http.StatusOK, f.postFailure(t, token, "run", api.WORKERCOMMAND_FINALIZE_IMPORT))
			require.Equal(t, got, f.entry(t, f.vm2))
			require.Zero(t, f.d.owners.Len())
		})
	}
}

// Kills a return that keeps the contact of the failure report: the IDLE watchdog of #271 would act on the returned
// worker at once. The return starts a fresh interval; with no poll, the restart comes after 5 minutes (#21).
func TestRestoreReturn_WatchdogFreshInterval(t *testing.T) {
	f := newWatchdogFixture(t)
	ctx := t.Context()
	now := time.Now().UTC()
	useClock(t, &now)
	close(f.d.migrationCh)

	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_FINAL_IMPORT, migration.IMPORTSTAGE_FINAL, true)
	q := f.entry(t, f.vm2)
	q.BackgroundPasses = 1
	require.NoError(t, f.d.queue.Update(ctx, q))

	inst, err := f.d.instance.GetByUUID(ctx, f.vm2)
	require.NoError(t, err)
	inst.Properties.BackgroundImport = true
	inst.Properties.Disks = []api.InstancePropertiesDisk{{Name: "root", Supported: true, BackgroundImportVerified: true}}
	require.NoError(t, f.d.instance.Update(ctx, inst, true))

	cursors := sqlite.NewQueueCursors(transaction.Enable(f.d.db.DB))
	require.NoError(t, transaction.Do(ctx, func(ctx context.Context) error {
		return cursors.Invalidate(ctx, q.ID, "g1")
	}))

	require.Equal(t, http.StatusOK, f.postFailure(t, q.SecretToken, "run", api.WORKERCOMMAND_FINALIZE_IMPORT))
	old := f.silent(t, f.vm2, 30*time.Minute, false)
	f.pass(t)
	now = now.Add(sourceRestoreSettle)
	f.pass(t)

	got := f.entry(t, f.vm2)
	require.Equal(t, api.MIGRATIONSTATUS_IDLE, got.MigrationStatus)
	require.Equal(t, migration.IMPORTSTAGE_BACKGROUND, got.ImportStage)
	start := f.d.queueHandler.LastWorkerUpdate(f.vm2)
	require.True(t, start.After(old))
	require.False(t, f.d.queueHandler.HeartbeatSeen(f.vm2))
	require.Zero(t, f.d.owners.Len())

	// The production clock of the return: the old contact is 30 minutes old by now.
	now = time.Now().UTC()
	f.pass(t)
	now = start.Add(5*time.Minute - time.Nanosecond)
	f.pass(t)
	require.Zero(t, restarts(f))
	require.Equal(t, got, f.entry(t, f.vm2))
	now = start.Add(5 * time.Minute)
	f.pass(t)
	require.Equal(t, 1, restarts(f))
	require.Equal(t, "Restarted the migration worker: no contact from its worker for 5m0s", f.entry(t, f.vm2).MigrationStatusMessage)
	require.Equal(t, api.MIGRATIONSTATUS_IDLE, f.entry(t, f.vm2).MigrationStatus)
	require.Zero(t, f.d.owners.Len())
}
