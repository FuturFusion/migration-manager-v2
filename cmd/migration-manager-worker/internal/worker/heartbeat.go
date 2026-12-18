package worker

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"time"

	"github.com/FuturFusion/migration-manager/internal/logger"
	"github.com/FuturFusion/migration-manager/internal/migratekit/passprogress"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// A worker sends a heartbeat during every active command, independently of the progress updates, so that the
// migration manager can tell a silent worker from a slow copy.
var (
	heartbeatInterval = 10 * time.Second
	heartbeatTimeout  = 5 * time.Second
)

// Conversion reports retry indefinitely. Limit contact so silence recovery can still run.
const postImportContactBudget = 15 * time.Minute

// startHeartbeat sends a HEARTBEAT for the current command and execution every heartbeatInterval, one request at a
// time, until stopHeartbeat runs or ctx ends. Delivery heartbeats omit progress.
func (w *Worker) startHeartbeat(ctx context.Context) {
	w.stopHeartbeat()

	command, executionID, tracker := w.command, w.executionID, passprogress.From(ctx)
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)

		ticker := time.NewTicker(heartbeatInterval)
		defer ticker.Stop()

		deadline, hasDeadline := ctx.Deadline()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}

			content, err := heartbeatContent(command, executionID, tracker)
			if err != nil {
				slog.Error("Failed to marshal the heartbeat", logger.Err(err))
				continue
			}

			// A tick can be ready at shutdown or at the contact deadline.
			if ctx.Err() != nil || (hasDeadline && !time.Now().Before(deadline)) {
				return
			}

			requestCtx, requestCancel := context.WithTimeout(ctx, heartbeatTimeout)
			_, err = w.doHTTPRequestV1Context(requestCtx, "/internal/worker/"+w.uuid+"/:update", http.MethodPost, "", content)
			requestCancel()
			if err != nil && ctx.Err() == nil {
				slog.Warn("Failed to send a heartbeat to the migration manager", logger.Err(err))
			}
		}
	}()

	w.heartbeatStop = func() {
		cancel()
		<-done
	}
}

// heartbeatContent returns the HEARTBEAT of the execution with the progress of tracker; a nil tracker sends none.
func heartbeatContent(command api.WorkerCommandType, executionID string, tracker *passprogress.Tracker) ([]byte, error) {
	resp := api.WorkerResponse{Command: command, Status: api.WORKERRESPONSE_HEARTBEAT, ExecutionID: executionID}
	if tracker != nil {
		snapshot := tracker.Snapshot()
		resp.Progress = &api.WorkerProgress{Version: api.WorkerProgressVersion, Stage: snapshot.Stage, Sequence: &snapshot.Sequence}
	}

	return json.Marshal(resp)
}

// stopHeartbeat cancels the loop and waits for any request in flight.
func (w *Worker) stopHeartbeat() {
	if w.heartbeatStop == nil {
		return
	}

	w.heartbeatStop()
	w.heartbeatStop = nil
}
