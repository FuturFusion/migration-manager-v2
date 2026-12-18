package worker

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/FuturFusion/migration-manager/internal/logger"
	"github.com/FuturFusion/migration-manager/internal/migratekit/target"
	"github.com/FuturFusion/migration-manager/shared/api"
)

const workerStatusMessageLimit = 64 << 10

func boundedStatusMessage(message string) string {
	const suffix = "... [truncated]"

	// Normalize only a bounded prefix, retaining one extra byte to detect truncation.
	message = message[:min(len(message), workerStatusMessageLimit+1)]
	if !utf8.ValidString(message) {
		message = string([]rune(message))
	}

	if len(message) <= workerStatusMessageLimit {
		return message
	}

	end := workerStatusMessageLimit - len(suffix)
	for !utf8.RuneStart(message[end]) {
		end--
	}

	return message[:end] + suffix
}

// statusSendTimeout bounds one progress update, so a stalled daemon cannot hold the mailbox.
var statusSendTimeout = 5 * time.Second

// statusInterval is the minimum time between two progress updates that are not important.
const statusInterval = 5 * time.Second

// statusMailbox sends progress updates from one goroutine; the copy never waits for HTTP.
type statusMailbox struct {
	mu      sync.Mutex
	pending *string
	last    time.Time
	closed  bool
	wake    chan struct{}
	stop    chan struct{}
	done    chan struct{}
}

func newStatusMailbox(send func(string)) *statusMailbox {
	m := &statusMailbox{
		wake: make(chan struct{}, 1),
		stop: make(chan struct{}),
		done: make(chan struct{}),
	}

	go m.run(send)
	return m
}

// publish keeps the latest update and never blocks.
func (m *statusMailbox) publish(status string, isImportant bool) {
	m.mu.Lock()
	if m.closed || (!isImportant && time.Since(m.last) < statusInterval) {
		m.mu.Unlock()
		return
	}

	m.last = time.Now()
	m.pending = &status
	m.mu.Unlock()

	select {
	case m.wake <- struct{}{}:
	default:
	}
}

func (m *statusMailbox) run(send func(string)) {
	defer close(m.done)
	for {
		select {
		case <-m.stop:
			return
		case <-m.wake:
		}

		// closeAndWait clears pending under the lock, so nothing is sent after it.
		m.mu.Lock()
		status := m.pending
		m.pending = nil
		m.mu.Unlock()

		if status != nil {
			send(*status)
		}
	}
}

// closeAndWait drops a pending update and waits for an update that is being sent.
func (m *statusMailbox) closeAndWait() {
	m.mu.Lock()
	m.closed = true
	m.pending = nil
	m.mu.Unlock()

	close(m.stop)
	<-m.done
}

// newProgressMailbox sends the progress updates of one command, each bounded by statusSendTimeout.
func (w *Worker) newProgressMailbox(ctx context.Context) *statusMailbox {
	return newStatusMailbox(func(status string) {
		sendCtx, cancel := context.WithTimeout(ctx, statusSendTimeout)
		defer cancel()
		w.sendRunning(sendCtx, status)
	})
}

// reportFailure reports a failed import, but not when the worker itself is shutting down: the daemon then sends
// the command again to the restarted worker, as it did when the copy handlers ended the process.
func (w *Worker) reportFailure(ctx context.Context, err error) {
	if ctx.Err() != nil {
		w.markInterrupted("the failure is not reported", err)
		return
	}

	sendErr := w.sendErrorResponse(ctx, operatorError(err))
	if sendErr != nil && ctx.Err() != nil {
		w.markInterrupted("the failure report is not confirmed", sendErr)
	}
}

// operatorError words a refused full copy for the operator, keeps the errors joined to it, and returns any other error unchanged.
func operatorError(err error) error {
	var refusal *target.FinalFullCopyError
	if !errors.As(err, &refusal) {
		return err
	}

	message := refusal.Error() + ". A full copy while the source is powered off is not allowed. If the source was powered off, the migration manager tries to power it on again; check its power state before you retry. Fix the cause, or allow a full copy at finalize in the batch configuration."
	if err.Error() != refusal.Error() {
		message += " Full error: " + strings.ReplaceAll(err.Error(), "\n", "; ")
	}

	return errors.New(message)
}

// reportSuccess reports a completed import with the changed bytes of the pass (nil when not known). A report that
// fails while the worker shuts down marks the import as interrupted, so that the restarted worker asks for its
// command again. It returns whether the report arrived.
func (w *Worker) reportSuccess(ctx context.Context, message string, changedBytes *int64) bool {
	err := w.sendResponse(ctx, api.WorkerResponse{
		Command:       w.command,
		Status:        api.WORKERRESPONSE_SUCCESS,
		StatusMessage: message,
		ChangedBytes:  changedBytes,
	})
	if err != nil && ctx.Err() != nil {
		w.markInterrupted("the success report is not confirmed", err)
	}

	return err == nil
}

// markInterrupted records that a shutdown interrupted an import: the worker then ends with an error, so that
// systemd starts it again (Restart=on-failure) and the daemon gives it the same command.
func (w *Worker) markInterrupted(reason string, err error) {
	if w.interrupted.Swap(true) {
		return
	}

	slog.Warn("Worker is shutting down during an import", slog.String("reason", reason), slog.Any("command", w.command), logger.Err(err))
}

// Interrupted reports whether a shutdown interrupted an import. Read it after Run returned.
func (w *Worker) Interrupted() bool {
	return w.interrupted.Load()
}

// sendRunning posts one progress update; ctx bounds the request.
func (w *Worker) sendRunning(ctx context.Context, status string) {
	content, err := json.Marshal(api.WorkerResponse{
		Command:       w.command,
		ExecutionID:   w.executionID,
		Status:        api.WORKERRESPONSE_RUNNING,
		StatusMessage: boundedStatusMessage(status),
	})
	if err != nil {
		slog.Error("Failed to marshal status response for migration manager", logger.Err(err))
		return
	}

	_, err = w.doHTTPRequestV1Context(ctx, "/internal/worker/"+w.uuid+"/:update", http.MethodPost, "", content)
	if err != nil {
		slog.Error("Failed to send status back to migration manager", logger.Err(err))
	}
}
