package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	incusAPI "github.com/lxc/incus/v7/shared/api"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/migration/repo/sqlite"
	"github.com/FuturFusion/migration-manager/internal/transaction"
	"github.com/FuturFusion/migration-manager/shared/api"
)

func TestFailedWorkerPoll526(t *testing.T) {
	f, cmd := newLargeWindowsWatchdog(t, migration.IMPORTSTAGE_FINAL)
	d, id, ctx := f.d, f.vm2, t.Context()
	close(d.migrationCh)
	require.NotNil(t, cmd.Cursor)

	// Fail the dispatched copy with a source restore still owed.
	f.setEntry(t, id, api.MIGRATIONSTATUS_FINAL_IMPORT, migration.IMPORTSTAGE_FINAL, true)
	f.heartbeat(t, newStallClock(t), id, cmd.ExecutionID, api.WorkerStageCopy, 1)
	failed, err := d.queue.ProcessWorkerUpdate(ctx, id, api.WorkerResponse{
		Command: cmd.Command, ExecutionID: cmd.ExecutionID, Status: api.WORKERRESPONSE_FAILED, StatusMessage: "copy failed",
	})
	require.NoError(t, err)
	d.owners.Release(failed.Recovery)
	before := f.entry(t, id)
	require.True(t, before.ErrorRestoreOwed())

	// A poll that reaches the interrupted preview would invalidate the disk cursor.
	cursors := sqlite.NewQueueCursors(transaction.Enable(d.db.DB))
	require.NoError(t, cursors.Publish(ctx, migration.DiskCursor{
		QueueID: before.ID, SourceDisk: "win-b1_disk", State: migration.CursorComplete,
		Generation: cmd.Cursor.Generation, ChangeID: "uuid/1", PublishSeq: cmd.Cursor.Seq,
	}))
	require.NoError(t, cursors.SetPreview(ctx, before.ID, true))
	cursor, err := cursors.Get(ctx, before.ID)
	require.NoError(t, err)

	progress, ok := d.queue.(workerProgressRegistry)
	require.True(t, ok)
	execution, ok := progress.WorkerProgress(id)
	require.True(t, ok)
	require.Equal(t, cmd.ExecutionID, execution.ExecutionID)
	dispatches, ok := d.queue.(workerDispatchRegistry)
	require.True(t, ok)
	contact := f.silent(t, id, time.Minute, false)
	events := lifecycleEvents(f)

	for range 2 {
		code, idle := f.postCommand(t, id)
		assert.Equal(t, http.StatusOK, code)
		assert.Equal(t, api.WorkerCommand{Command: api.WORKERCOMMAND_IDLE, Source: json.RawMessage("null")}, idle)

		require.Equal(t, before, f.entry(t, id))
		got, err := cursors.Get(ctx, before.ID)
		require.NoError(t, err)
		require.Equal(t, cursor, got)
		disks, err := cursors.Complete(ctx, before.ID, cursor.Generation)
		require.NoError(t, err)
		require.Equal(t, map[string]string{"win-b1_disk": "uuid/1"}, disks)
		require.Equal(t, contact, d.queueHandler.LastWorkerUpdate(id))
		current, ok := progress.WorkerProgress(id)
		require.True(t, ok)
		require.Equal(t, execution, current)
		count, exhausted := dispatches.DispatchesExhausted(id, execution.Visit)
		require.Equal(t, 1, count)
		require.False(t, exhausted)
		require.Empty(t, events.String())
	}
}

// Wrap the actual refusal as transaction.Do does when rollback fails.
type rollbackPollQueue struct{ migration.QueueService }

func (q rollbackPollQueue) BeginWorkerPoll(ctx context.Context, id uuid.UUID) (migration.WorkerPoll, error) {
	poll, err := q.QueueService.BeginWorkerPoll(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("Transaction rollback failed: injected, reason: %w", err)
	}

	return poll, nil
}

func TestWorkerPollRefusals526(t *testing.T) {
	f, cmd := newLargeWindowsWatchdog(t, migration.IMPORTSTAGE_BACKGROUND)
	d, id := f.d, f.vm2
	close(d.migrationCh)
	q := f.entry(t, id)
	ctx := migration.WithWorkerAttempt(t.Context(), q.SecretToken)
	check := func(message string) {
		t.Helper()
		rec := httptest.NewRecorder()
		require.NoError(t, workerCommandPost(d, newWorkerCommandRequest(ctx, id)).Render(rec))
		require.Equal(t, http.StatusBadRequest, rec.Code)
		want, err := json.Marshal(incusAPI.ResponseRaw{Type: incusAPI.ErrorResponse, Code: http.StatusBadRequest, Error: message})
		require.NoError(t, err)
		require.Equal(t, string(want)+"\n", rec.Body.String())
	}

	q.MigrationStatus = api.MIGRATIONSTATUS_CONFLICT
	q.MigrationStatusMessage = "another migration"
	require.NoError(t, d.queue.Update(ctx, q))
	check("Instance '" + cmd.Location + "' isn't idle: Conflict (another migration): Operation not permitted")

	q.MigrationStatus = api.MIGRATIONSTATUS_ERROR
	require.NoError(t, d.queue.Update(ctx, q))
	d.queue = rollbackPollQueue{d.queue}
	check("Transaction rollback failed: injected, reason: The queue entry of this worker has failed: Operation not permitted")
}
