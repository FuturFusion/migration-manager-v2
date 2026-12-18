package api

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi/find"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/server/response"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/internal/transaction"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// reopenFailureDB replaces the daemon of the fixture with a new daemon on the same database: the owners, the execution
// state and the restore observations are lost, as after a daemon restart.
func (f *watchdogFixture) reopenFailureDB(t *testing.T) {
	t.Helper()
	require.Zero(t, f.d.owners.Len())
	dir := f.d.db.Dir
	require.NoError(t, f.d.db.Close())
	f.d = daemonSetupAt(t, dir)
	close(f.d.migrationCh)
	t.Cleanup(func() { require.NoError(t, f.d.db.Close()) })
}

// postFailure posts a FAILED report of execution and command for vm2 to the worker update handler, for the attempt
// token, and returns the status code.
func (f *watchdogFixture) postFailure(t *testing.T, token uuid.UUID, execution string, command api.WorkerCommandType) int {
	t.Helper()
	body, err := json.Marshal(api.WorkerResponse{
		Status: api.WORKERRESPONSE_FAILED, ExecutionID: execution, Command: command, StatusMessage: "copy failed",
	})
	require.NoError(t, err)
	ctx := migration.WithWorkerAttempt(t.Context(), token)
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/:update", bytes.NewReader(body))
	req.SetPathValue("uuid", f.vm2.String())
	w := httptest.NewRecorder()
	require.NoError(t, workerUpdatePost(f.d, req).Render(w))
	return w.Code
}

// A FAILED report stores ERROR, the failure record and the restore duty in one write (#236). The first failed restore
// keeps 500 and delays the next automatic one; the repeat of the report gets 200 with no new effect, also after a
// daemon restart; the watchdog completes the restore after the settle time.
func TestFailedRecoveryReopen(t *testing.T) {
	f := newWatchdogFixture(t)
	now := time.Now().UTC()
	useClock(t, &now)
	close(f.d.migrationCh)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, true)
	token := f.entry(t, f.vm2).SecretToken
	const cmd = api.WORKERCOMMAND_IMPORT_DISKS

	_, err := f.d.db.DB.ExecContext(t.Context(), `CREATE TEMP TRIGGER reject_failure BEFORE UPDATE ON queue
BEGIN SELECT RAISE(ABORT, 'reject failure'); END`)
	require.NoError(t, err)
	require.NotEqual(t, 200, f.postFailure(t, token, "rolled-back", cmd))
	require.Zero(t, f.d.owners.Len())
	require.Zero(t, f.d.queueHandler.LastWorkerUpdate(f.vm2))
	require.Zero(t, f.sourceConnects)
	require.Equal(t, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, f.entry(t, f.vm2).MigrationStatus)

	// Reject an intermediate ERROR without its duty or replay identity.
	_, err = f.d.db.DB.ExecContext(t.Context(), `DROP TRIGGER reject_failure;
CREATE TEMP TRIGGER atomic_failure BEFORE UPDATE ON queue
WHEN NEW.migration_status = 'Error' AND (NEW.obligations != 4 OR NEW.failed_execution_id != 'run' OR NEW.failed_command != 2)
BEGIN SELECT RAISE(ABORT, 'partial failure'); END`)
	require.NoError(t, err)
	factory := source.NewVMSource
	source.NewVMSource = func(src api.Source) (source.Source, error) {
		s, err := factory(src)
		require.NoError(t, err)
		m, ok := s.(*source.SourceMock)
		require.True(t, ok)
		m.PowerOnVMFunc = func(context.Context, uuid.UUID) error {
			require.ErrorContains(t, f.d.owners.Busy(f.vm2), "(recovery,")
			q := f.entry(t, f.vm2)
			require.Equal(t, api.MIGRATIONSTATUS_ERROR, q.MigrationStatus)
			require.Equal(t, migration.RestoreOwed, q.Obligations)
			f.powerOns++
			return &find.NotFoundError{}
		}

		return m, nil
	}

	require.Equal(t, 500, f.postFailure(t, token, "run", cmd))
	require.Equal(t, 1, f.powerOns)
	require.Zero(t, f.d.owners.Len())
	q := f.entry(t, f.vm2)
	require.Equal(t, migration.RestoreOwed, q.Obligations)
	require.Equal(t, "run", q.FailedExecutionID)
	require.Equal(t, cmd, q.FailedCommand)
	err = f.d.queue.DeleteByUUID(t.Context(), f.vm2)
	require.Equal(t, 400, response.SmartError(err).Code())
	require.ErrorContains(t, err, "Source recovery pending. The daemon retries the restore.")

	contact := f.silent(t, f.vm2, time.Minute, false)
	require.Equal(t, 200, f.postFailure(t, token, "run", cmd))
	require.Equal(t, 400, f.postFailure(t, token, "other", cmd))
	require.Equal(t, 400, f.postFailure(t, token, "run", api.WORKERCOMMAND_FINALIZE_IMPORT))
	require.Equal(t, 400, f.postFailure(t, token, "", cmd))
	require.True(t, contact.Equal(f.d.queueHandler.LastWorkerUpdate(f.vm2)))
	require.Equal(t, q, f.entry(t, f.vm2))
	f.pass(t)
	require.Equal(t, 1, f.sourceConnects)

	source.NewVMSource = factory
	f.reopenFailureDB(t)
	require.Equal(t, 200, f.postFailure(t, token, "run", cmd))
	require.Zero(t, f.d.queueHandler.LastWorkerUpdate(f.vm2))
	require.Equal(t, 1, f.sourceConnects)
	release := f.acquire(t, migration.OwnerFinalize, f.vm2)
	f.pass(t)
	require.Equal(t, 1, f.sourceConnects)
	release()

	f.pass(t)
	require.Equal(t, 2, f.powerOns)
	require.Equal(t, 2, f.sourceConnects)
	now = now.Add(sourceRestoreSettle)
	f.pass(t)
	require.Equal(t, migration.RestoreOwed, f.entry(t, f.vm2).Obligations)
	now = now.Add(sourceRestoreSettle)
	f.pass(t)
	q = f.entry(t, f.vm2)
	require.Zero(t, q.Obligations)
	require.Equal(t, api.MIGRATIONSTATUS_ERROR, q.MigrationStatus)
	require.Equal(t, "copy failed", q.MigrationStatusMessage)
	require.Equal(t, 200, f.postFailure(t, token, "run", cmd))
	require.Equal(t, 4, f.sourceConnects)
	require.Equal(t, f.sourceConnects, f.sourceDisconnects)
	require.Zero(t, f.d.owners.Len())
}

// The repeat of a FAILED report is recognized on its CANCELED row too, never for another attempt and never under a
// watchdog claim. A retry clears the failure record, the suppression and the pending power check.
func TestFailedReplayRotation(t *testing.T) {
	f := newWatchdogFixture(t)
	close(f.d.migrationCh)
	ctx, id := t.Context(), f.vm2
	f.setEntry(t, id, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, true)
	q := f.entry(t, id)
	q.FinalPowerCheckPending = true
	require.NoError(t, f.d.queue.Update(ctx, q))
	old := q.SecretToken
	const cmd = api.WORKERCOMMAND_IMPORT_DISKS
	require.Equal(t, 200, f.postFailure(t, old, "run", cmd))
	q = f.entry(t, id)
	require.False(t, q.FinalPowerCheckPending)
	require.Zero(t, q.Obligations)
	require.Equal(t, 200, f.cancelMember(t, "0"))
	require.Equal(t, 200, f.postFailure(t, old, "run", cmd))
	require.Zero(t, f.sourceConnects)
	q = f.entry(t, id)
	q.FinalRestoreSuppressed = true
	q.FinalPowerCheckPending = true
	require.NoError(t, f.d.queue.Update(ctx, q))
	_, err := f.d.queue.RetryByUUID(ctx, id, f.d.network)
	require.NoError(t, err)
	q = f.entry(t, id)
	require.NotEqual(t, old, q.SecretToken)
	require.False(t, q.FinalPowerCheckPending)
	require.False(t, q.FinalRestoreSuppressed)
	require.Empty(t, q.FailedExecutionID)
	require.Equal(t, api.WORKERCOMMAND_UNKNOWN, q.FailedCommand)

	// Even an identical tuple in the new attempt cannot acknowledge the old request.
	f.reopenFailureDB(t)
	f.setEntry(t, id, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, false)
	require.Equal(t, 200, f.postFailure(t, q.SecretToken, "run", cmd))
	require.Equal(t, 401, f.postFailure(t, old, "run", cmd))
	q = f.entry(t, id)
	q.WorkerRecoverySince = sql.NullTime{Valid: true, Time: watchdogNow()}
	require.NoError(t, f.d.queue.Update(ctx, q))
	require.Equal(t, 400, f.postFailure(t, q.SecretToken, "run", cmd))
	require.Zero(t, f.d.owners.Len())
}

// A source that was off owes no restore; the failure record is still stored for the repeat.
func TestFailedReportOfAStoppedSource(t *testing.T) {
	f := newWatchdogFixture(t)
	close(f.d.migrationCh)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_FINAL_IMPORT, migration.IMPORTSTAGE_FINAL, false)
	token := f.entry(t, f.vm2).SecretToken
	require.Equal(t, http.StatusOK, f.postFailure(t, token, "exec-1", api.WORKERCOMMAND_FINALIZE_IMPORT))
	q := f.entry(t, f.vm2)
	require.Zero(t, q.Obligations)
	require.Equal(t, "exec-1", q.FailedExecutionID)
	require.Zero(t, f.sourceConnects)
	require.Equal(t, http.StatusOK, f.postFailure(t, token, "exec-1", api.WORKERCOMMAND_FINALIZE_IMPORT))
	require.Equal(t, q, f.entry(t, f.vm2))
}

// A missing source VM does not end the restore of a failed migration: only a cancellation can end it so.
func TestErrorRestoreKeepsAMissingSource(t *testing.T) {
	f := newWatchdogFixture(t)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_ERROR, migration.IMPORTSTAGE_FINAL, true)
	q := f.entry(t, f.vm2)
	q.Obligations = migration.RestoreOwed
	require.NoError(t, f.d.queue.Update(t.Context(), q))
	source.NewVMSource = func(api.Source) (source.Source, error) {
		return &source.SourceMock{
			TimeoutFunc:    func() time.Duration { return time.Second },
			ConnectFunc:    func(context.Context) error { return nil },
			DisconnectFunc: func(context.Context) error { return nil },
			IsRunningFunc: func(context.Context, uuid.UUID) (bool, error) {
				return false, &find.NotFoundError{}
			},
		}, nil
	}

	f.pass(t)
	require.Equal(t, migration.RestoreOwed, f.entry(t, f.vm2).Obligations)
	require.Zero(t, f.d.owners.Len())
}

// noDuty makes every queue write that stores an obligation fail.
func noDuty(t *testing.T, f *watchdogFixture) {
	t.Helper()
	_, err := f.d.db.DB.ExecContext(t.Context(), `CREATE TEMP TRIGGER no_duty BEFORE UPDATE ON queue
WHEN NEW.obligations != 0 BEGIN SELECT RAISE(ABORT, 'duty written'); END`)
	require.NoError(t, err)
}

// A periodic pass acts only on the attempt that it read: an entry of another attempt waits for the next pass.
func TestErrorRestoreOfAnotherAttempt(t *testing.T) {
	f := newWatchdogFixture(t)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_ERROR, migration.IMPORTSTAGE_FINAL, true)
	q := f.entry(t, f.vm2)
	q.Obligations = migration.RestoreOwed
	require.NoError(t, f.d.queue.Update(t.Context(), q))
	observed := *q
	observed.SecretToken = uuid.New()
	f.d.reconcileErrorRestore(t.Context(), observed)
	require.Zero(t, f.sourceConnects)
	require.Equal(t, migration.RestoreOwed, f.entry(t, f.vm2).Obligations)
	f.d.reconcileErrorRestore(t.Context(), *q)
	require.Equal(t, 1, f.powerOns)
	require.Zero(t, f.d.owners.Len())
}

// A worker update in an enclosing transaction is refused: its owner and contact could outlive a rollback.
func TestWorkerUpdateNeedsItsOwnTransaction(t *testing.T) {
	f := newWatchdogFixture(t)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_FINAL_IMPORT, migration.IMPORTSTAGE_FINAL, true)
	err := transaction.Do(t.Context(), func(ctx context.Context) error {
		_, err := f.d.queue.ProcessWorkerUpdate(ctx, f.vm2, api.WorkerResponse{Command: api.WORKERCOMMAND_FINALIZE_IMPORT, Status: api.WORKERRESPONSE_FAILED, ExecutionID: "run"})
		return err
	})
	require.ErrorContains(t, err, "Worker updates require their own transaction")
	require.Equal(t, api.MIGRATIONSTATUS_FINAL_IMPORT, f.entry(t, f.vm2).MigrationStatus)
	require.Zero(t, f.d.owners.Len())
}

// A suppressed restore completes with no source call: the cutover never powered the source off (#61). The FAILED report
// and the cancellation store no duty for it.
func TestSuppressedRestore(t *testing.T) {
	t.Run("stored", func(t *testing.T) {
		f := newWatchdogFixture(t)
		f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_ERROR, migration.IMPORTSTAGE_FINAL, true)
		q := f.entry(t, f.vm2)
		q.Obligations = migration.RestoreOwed
		q.FinalRestoreSuppressed = true
		require.NoError(t, f.d.queue.Update(t.Context(), q))
		f.pass(t)
		require.Zero(t, f.entry(t, f.vm2).Obligations)
		require.Zero(t, f.sourceConnects)
		require.Zero(t, f.d.owners.Len())
	})

	t.Run("failed", func(t *testing.T) {
		f := newWatchdogFixture(t)
		close(f.d.migrationCh)
		f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_FINAL_IMPORT, migration.IMPORTSTAGE_FINAL, true)
		q := f.entry(t, f.vm2)
		q.FinalRestoreSuppressed = true
		require.NoError(t, f.d.queue.Update(t.Context(), q))
		noDuty(t, f)
		require.Equal(t, http.StatusOK, f.postFailure(t, q.SecretToken, "run", api.WORKERCOMMAND_FINALIZE_IMPORT))
		require.Zero(t, f.entry(t, f.vm2).Obligations)
		require.Zero(t, f.sourceConnects)
	})

	t.Run("cancel", func(t *testing.T) {
		f := newWatchdogFixture(t)
		f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_WORKER_DONE, migration.IMPORTSTAGE_COMPLETE, true)
		q := f.entry(t, f.vm2)
		q.FinalRestoreSuppressed = true
		require.NoError(t, f.d.queue.Update(t.Context(), q))
		noDuty(t, f)
		require.Equal(t, http.StatusOK, f.cancelMember(t, "0"))
		require.Zero(t, f.entry(t, f.vm2).Obligations)
		require.Zero(t, f.sourceConnects)
	})
}

// A cancellation carries the stored duty of an ERROR entry into CANCELED, with and without cleanup, and infers none.
func TestCancelErrorDuty(t *testing.T) {
	for _, cleanup := range []string{"0", "1"} {
		for _, bits := range []int{0, migration.RestoreOwed} {
			t.Run(fmt.Sprintf("cleanup=%s/bits=%d", cleanup, bits), func(t *testing.T) {
				f := newWatchdogFixture(t)
				f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_ERROR, migration.IMPORTSTAGE_FINAL, true)
				q := f.entry(t, f.vm2)
				q.Obligations = bits
				require.NoError(t, f.d.queue.Update(t.Context(), q))
				require.Equal(t, 200, f.cancelMember(t, cleanup))
				q = f.entry(t, f.vm2)
				require.Equal(t, api.MIGRATIONSTATUS_CANCELED, q.MigrationStatus)
				require.Equal(t, bits, q.Obligations)
				require.Equal(t, bits/migration.RestoreOwed, f.powerOns)
				require.Zero(t, f.d.owners.Len())
			})
		}
	}
}

// The carried duty of a cancellation completes after the settle time, with no power-on of a running source.
func TestCancelCarriesTheErrorRestore(t *testing.T) {
	for _, cleanup := range []string{"0", "1"} {
		t.Run("cleanup="+cleanup, func(t *testing.T) {
			f := newWatchdogFixture(t)
			now := time.Now().UTC()
			useClock(t, &now)
			f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_ERROR, migration.IMPORTSTAGE_FINAL, true)
			q := f.entry(t, f.vm2)
			q.Obligations = migration.RestoreOwed
			require.NoError(t, f.d.queue.Update(t.Context(), q))
			f.sourceOn = true

			require.Equal(t, http.StatusOK, f.cancelMember(t, cleanup))
			q = f.entry(t, f.vm2)
			require.Equal(t, api.MIGRATIONSTATUS_CANCELED, q.MigrationStatus)
			require.Equal(t, migration.RestoreOwed, q.Obligations)
			now = now.Add(sourceRestoreSettle)
			f.pass(t)
			require.Zero(t, f.entry(t, f.vm2).Obligations)
			require.Zero(t, f.powerOns)
			require.Zero(t, f.d.owners.Len())
		})
	}
}

// A worker failure that commits during a deadline reset ends the reset, with and without a restore duty: the rewind never
// overwrites the ERROR and the worker is not restarted. The finalizer owner restores a running source before its
// release.
func TestDeadlineKeepsAWorkerFailure(t *testing.T) {
	for _, running := range []bool{true, false} {
		t.Run(fmt.Sprintf("running=%t", running), func(t *testing.T) {
			f := newWatchdogFixture(t)
			f.expiredFinalImport(t, running)
			d, id, ctx := f.d, f.vm2, t.Context()
			var reportErr error
			f.vm.onStop = func() {
				_, reportErr = d.queue.ProcessWorkerUpdate(ctx, id, api.WorkerResponse{
					Command:       api.WORKERCOMMAND_FINALIZE_IMPORT,
					Status:        api.WORKERRESPONSE_FAILED,
					StatusMessage: "copy failed",
					ExecutionID:   "exec-1",
				})
			}

			require.NoError(t, d.finalizeCompleteInstances(ctx))
			require.NoError(t, reportErr)
			q := f.entry(t, id)
			require.Equal(t, api.MIGRATIONSTATUS_ERROR, q.MigrationStatus)
			require.Equal(t, "copy failed", q.MigrationStatusMessage)
			require.Equal(t, "exec-1", q.FailedExecutionID)
			require.Len(t, f.vm.execs, 1)
			require.True(t, stopCommand(f.vm.execs[0]))
			require.Equal(t, f.sourceConnects, f.sourceDisconnects)
			require.Zero(t, d.owners.Len())
			if !running {
				require.Zero(t, q.Obligations)
				require.Zero(t, f.powerOns)
				return
			}

			// The deadline powered the source on; the hand-over observation sees it on and lets it settle.
			require.Equal(t, migration.RestoreOwed, q.Obligations)
			require.Equal(t, 1, f.powerOns)

			// No status write moves the duty out of ERROR.
			_, err := d.queue.UpdateStatusByUUID(ctx, id, api.MIGRATIONSTATUS_IDLE, "", migration.IMPORTSTAGE_FINAL, nil)
			require.ErrorIs(t, err, migration.ErrOperationNotPermitted)
			require.Equal(t, api.MIGRATIONSTATUS_ERROR, f.entry(t, id).MigrationStatus)
		})
	}
}
