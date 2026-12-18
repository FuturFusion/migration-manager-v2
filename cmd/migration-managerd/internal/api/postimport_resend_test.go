package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/migration/repo/sqlite"
	"github.com/FuturFusion/migration-manager/internal/transaction"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// pollWorkerCommand polls the command of vm2 through the API handler.
func (f *watchdogFixture) pollWorkerCommand(t *testing.T) api.WorkerCommand {
	t.Helper()

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/internal/worker/"+f.vm2.String()+"/:command", nil)
	req.SetPathValue("uuid", f.vm2.String())
	rec := httptest.NewRecorder()
	require.NoError(t, workerCommandPost(f.d, req).Render(rec))
	require.Equal(t, http.StatusOK, rec.Code)

	var resp struct {
		Metadata api.WorkerCommand `json:"metadata"`
	}

	require.NoError(t, json.NewDecoder(rec.Body).Decode(&resp))
	require.NotEmpty(t, resp.Metadata.ExecutionID)
	return resp.Metadata
}

// A conversion whose command did not reach the worker is sent again, writes nothing and is no contact, until one of
// its RUNNING updates is accepted.
func TestPostImportResendNoContact(t *testing.T) {
	f := newWatchdogFixture(t)
	ctx, id := t.Context(), f.vm2
	close(f.d.migrationCh)
	f.setEntry(t, id, api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_COMPLETE, true)
	q := f.entry(t, id)
	q.LastWorkerStatus = api.WORKERRESPONSE_RUNNING
	q.ChargedHost, q.ChargedSessions = "original", 3
	require.NoError(t, f.d.queue.Update(ctx, q))

	f.d.queueHandler.RemoveFromCache(id)
	first := f.pollWorkerCommand(t)
	require.Equal(t, api.WORKERCOMMAND_POST_IMPORT, first.Command)
	require.NotZero(t, f.d.queueHandler.LastWorkerUpdate(id))
	before := f.entry(t, id)
	require.Equal(t, api.WORKERRESPONSE_SUCCESS, before.LastWorkerStatus)
	require.Equal(t, "original", before.ChargedHost)
	require.Equal(t, 3, before.ChargedSessions)

	// A second cursor invalidation would also update the queue row.
	_, err := f.d.db.DB.ExecContext(ctx, `CREATE TRIGGER no_resend_write BEFORE UPDATE ON queue BEGIN SELECT RAISE(ABORT, 'unexpected queue update'); END`)
	require.NoError(t, err)
	contact := time.Now().UTC().Add(-time.Minute)
	require.NoError(t, f.d.queueHandler.InitWorkerCache(map[uuid.UUID]time.Time{id: contact}))
	second := f.pollWorkerCommand(t)
	require.Equal(t, first.Command, second.Command)
	require.NotEqual(t, first.ExecutionID, second.ExecutionID)
	require.Equal(t, contact, f.d.queueHandler.LastWorkerUpdate(id))
	require.Equal(t, before, f.entry(t, id))
	_, err = f.d.db.DB.ExecContext(ctx, "DROP TRIGGER no_resend_write")
	require.NoError(t, err)

	// The lost delivery cannot authorize the conversion; the current one can, also again.
	running := api.WorkerResponse{Command: first.Command, ExecutionID: first.ExecutionID, Status: api.WORKERRESPONSE_RUNNING}
	_, err = f.d.queue.ProcessWorkerUpdate(ctx, id, running)
	require.ErrorIs(t, err, migration.ErrOperationNotPermitted)
	running.ExecutionID = second.ExecutionID
	for range 2 {
		_, err = f.d.queue.ProcessWorkerUpdate(ctx, id, running)
		require.NoError(t, err)
	}

	// A same-phase message change must preserve the accepted RUNNING.
	_, err = f.d.queue.UpdateStatusByUUID(ctx, id, api.MIGRATIONSTATUS_POST_IMPORT, "converting", migration.IMPORTSTAGE_COMPLETE, nil)
	require.NoError(t, err)
	require.Equal(t, api.WORKERRESPONSE_RUNNING, f.entry(t, id).LastWorkerStatus)
	_, err = issueTestCommand(ctx, f.d.queue, id)
	require.ErrorIs(t, err, migration.ErrOperationNotPermitted)
}

// A re-send and a RUNNING of the first delivery are serialized: exactly one of them wins.
func TestPostImportAuthorizationRace(t *testing.T) {
	f := newWatchdogFixture(t)
	ctx, id := t.Context(), f.vm2
	f.setEntry(t, id, api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_COMPLETE, true)
	first, err := issueTestCommand(ctx, f.d.queue, id)
	require.NoError(t, err)
	require.Equal(t, api.WORKERCOMMAND_POST_IMPORT, first.Command)

	result := make(chan error, 1)
	go func() {
		_, err := f.d.queue.ProcessWorkerUpdate(ctx, id, api.WorkerResponse{Command: first.Command, ExecutionID: first.ExecutionID, Status: api.WORKERRESPONSE_RUNNING})
		result <- err
	}()

	second, pollErr := issueTestCommand(ctx, f.d.queue, id)
	updateErr := <-result
	if pollErr == nil {
		require.ErrorIs(t, updateErr, migration.ErrOperationNotPermitted)
		require.True(t, second.PostImportResend)
		require.NotEqual(t, first.ExecutionID, second.ExecutionID)
		require.Equal(t, api.WORKERRESPONSE_SUCCESS, f.entry(t, id).LastWorkerStatus)
		return
	}

	require.NoError(t, updateErr)
	require.ErrorIs(t, pollErr, migration.ErrOperationNotPermitted)
	require.Equal(t, api.WORKERRESPONSE_RUNNING, f.entry(t, id).LastWorkerStatus)
}

// After a daemon restart no execution is known: only a RUNNING can authorize a conversion, and only one that is not
// authorized yet.
func TestPostImportAuthorizationAfterRestart(t *testing.T) {
	f := newWatchdogFixture(t)
	ctx, id := t.Context(), f.vm2
	f.setEntry(t, id, api.MIGRATIONSTATUS_POST_IMPORT, migration.IMPORTSTAGE_COMPLETE, true)

	restart := func() migration.QueueService {
		tx := transaction.Enable(f.d.db.DB)
		return migration.NewQueueService(sqlite.NewQueue(tx), sqlite.NewQueueCursors(tx), f.d.batch, f.d.instance, f.d.source, f.d.target, f.d.window)
	}

	update := func(svc migration.QueueService, status api.WorkerResponseType, command api.WorkerCommandType, execution string) error {
		_, err := svc.ProcessWorkerUpdate(ctx, id, api.WorkerResponse{Command: command, ExecutionID: execution, Status: status})
		return err
	}

	svc := restart()

	// A RUNNING needs its execution and its command.
	require.ErrorIs(t, update(svc, api.WORKERRESPONSE_RUNNING, api.WORKERCOMMAND_POST_IMPORT, ""), migration.ErrOperationNotPermitted)
	require.ErrorIs(t, update(svc, api.WORKERRESPONSE_RUNNING, api.WORKERCOMMAND_FINALIZE_IMPORT, "a"), migration.ErrOperationNotPermitted)
	require.ErrorIs(t, update(svc, api.WORKERRESPONSE_RUNNING, api.WORKERCOMMAND_UNKNOWN, "a"), migration.ErrOperationNotPermitted)

	// A heartbeat is contact, but it does not establish the execution.
	require.NoError(t, update(svc, api.WORKERRESPONSE_HEARTBEAT, api.WORKERCOMMAND_POST_IMPORT, "h"))

	// A RUNNING whose commit fails, after its UPDATE succeeded, authorizes nothing.
	_, err := f.d.db.DB.ExecContext(ctx, `CREATE TABLE bad_commit (ref INTEGER REFERENCES queue(id) DEFERRABLE INITIALLY DEFERRED)`)
	require.NoError(t, err)
	_, err = f.d.db.DB.ExecContext(ctx, `CREATE TRIGGER fail_commit AFTER UPDATE ON queue BEGIN INSERT INTO bad_commit VALUES (-1); END`)
	require.NoError(t, err)
	require.ErrorContains(t, update(svc, api.WORKERRESPONSE_RUNNING, api.WORKERCOMMAND_POST_IMPORT, "a"), "FOREIGN KEY")
	_, err = f.d.db.DB.ExecContext(ctx, "DROP TRIGGER fail_commit")
	require.NoError(t, err)
	require.NotEqual(t, api.WORKERRESPONSE_RUNNING, f.entry(t, id).LastWorkerStatus)

	// The first accepted RUNNING authorizes its execution, which may send it again.
	require.NoError(t, update(svc, api.WORKERRESPONSE_RUNNING, api.WORKERCOMMAND_POST_IMPORT, "b"))
	require.NoError(t, update(svc, api.WORKERRESPONSE_RUNNING, api.WORKERCOMMAND_POST_IMPORT, "b"))
	require.ErrorIs(t, update(svc, api.WORKERRESPONSE_RUNNING, api.WORKERCOMMAND_POST_IMPORT, "a"), migration.ErrOperationNotPermitted)

	// After another restart no execution can take the authorization over.
	svc = restart()
	require.ErrorIs(t, update(svc, api.WORKERRESPONSE_RUNNING, api.WORKERCOMMAND_POST_IMPORT, "b"), migration.ErrOperationNotPermitted)
	require.ErrorIs(t, update(svc, api.WORKERRESPONSE_RUNNING, api.WORKERCOMMAND_POST_IMPORT, "c"), migration.ErrOperationNotPermitted)
	require.Equal(t, api.WORKERRESPONSE_RUNNING, f.entry(t, id).LastWorkerStatus)
}
