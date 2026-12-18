package api

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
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

// Service tests simulate a successful preparation with the source off.
func issueTestCommand(ctx context.Context, svc migration.QueueService, id uuid.UUID) (migration.WorkerCommand, error) {
	poll, err := svc.BeginWorkerPoll(ctx, id)
	if err != nil {
		return migration.WorkerCommand{}, err
	}

	defer poll.Abort()
	if poll.PowerCheckPending() {
		err = poll.MergePower(ctx, false)
		if err != nil {
			return migration.WorkerCommand{}, err
		}
	}

	return poll.Command(), poll.Complete(ctx)
}

const finalDispatchClaim = "Stopping the migration worker after 3 command dispatches in this phase without a committed completion report."

// finalDispatchStopped is the ERROR message of an exhausted final import whose source needs no restore.
const finalDispatchStopped = finalDispatchClaim + " Stopped the migration worker"

func (f *watchdogFixture) checkDispatches(t *testing.T, id uuid.UUID, want int, marked bool) {
	t.Helper()

	registry, ok := f.d.queue.(workerDispatchRegistry)
	require.True(t, ok)
	count, exhausted := registry.DispatchesExhausted(id, migration.VisitOf(*f.entry(t, id)))
	require.Equal(t, want, count)
	require.Equal(t, marked, exhausted)
}

func (f *watchdogFixture) refuseImport(t *testing.T, id uuid.UUID, count int) {
	t.Helper()

	before := *f.entry(t, id)
	contact := f.d.queueHandler.LastWorkerUpdate(id)
	name := "FINALIZE_IMPORT"
	if before.MigrationStatus == api.MIGRATIONSTATUS_BACKGROUND_IMPORT {
		name = "IMPORT_DISKS"
	}

	cmd, err := issueTestCommand(t.Context(), f.d.queue, id)
	require.ErrorIs(t, err, migration.ErrOperationNotPermitted)
	require.ErrorContains(t, err, fmt.Sprintf("Instance %q: refusing another %s command after %d dispatches in this phase:", id, name, count))
	require.Empty(t, cmd.ExecutionID)
	require.Equal(t, before, *f.entry(t, id))
	require.Equal(t, contact, f.d.queueHandler.LastWorkerUpdate(id))
	f.checkDispatches(t, id, count, true)
}

func (f *watchdogFixture) finalAtLimit(t *testing.T, running bool) string {
	t.Helper()

	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_FINAL_IMPORT, migration.IMPORTSTAGE_FINAL, running)
	var exec string
	for i := range 3 {
		next := f.dispatch(t, f.vm2)
		require.NotEqual(t, exec, next)
		exec = next
		f.checkDispatches(t, f.vm2, i+1, false)
	}

	return exec
}

func TestImportDispatchConcurrentPolls(t *testing.T) {
	f := newWatchdogFixture(t)
	c := newStallClock(t)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_FINAL_IMPORT, migration.IMPORTSTAGE_FINAL, false)
	f.dispatch(t, f.vm2)
	old := f.dispatch(t, f.vm2)

	type result struct {
		cmd migration.WorkerCommand
		err error
	}

	ctx := t.Context()
	start := make(chan struct{})
	results := make(chan result, 2)
	for range 2 {
		go func() {
			<-start
			cmd, err := issueTestCommand(ctx, f.d.queue, f.vm2)
			results <- result{cmd, err}
		}()
	}

	close(start)
	first, second := <-results, <-results
	if first.cmd.ExecutionID == "" {
		first, second = second, first
	}

	require.NoError(t, first.err)
	require.NotEmpty(t, first.cmd.ExecutionID)
	require.NotEqual(t, old, first.cmd.ExecutionID)
	// The competing service call can see the dispatch owner before completion.
	if second.err == nil {
		require.Equal(t, api.WORKERCOMMAND_IDLE, second.cmd.Command)
		f.checkDispatches(t, f.vm2, 3, false)
	} else {
		require.ErrorIs(t, second.err, migration.ErrOperationNotPermitted)
	}

	require.Empty(t, second.cmd.ExecutionID)
	f.refuseImport(t, f.vm2, 3)
	f.heartbeat(t, c, f.vm2, first.cmd.ExecutionID, api.WorkerStageCopy, 5)
}

func TestImportDispatchStallRestart(t *testing.T) {
	f := newWatchdogFixture(t)
	c := newStallClock(t)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_FINAL_IMPORT, migration.IMPORTSTAGE_FINAL, false)
	exec := f.dispatch(t, f.vm2)
	f.heartbeat(t, c, f.vm2, exec, api.WorkerStageCopy, 1)
	f.stallAt(t, c, f.vm2, exec, api.WorkerStageCopy, 1, 30*time.Minute)
	require.Equal(t, 1, restarts(f))
	f.checkDispatches(t, f.vm2, 1, false)

	exec = f.dispatch(t, f.vm2)
	f.heartbeat(t, c, f.vm2, exec, api.WorkerStageCopy, 2)
	f.heartbeat(t, c, f.vm2, exec, api.WorkerStageCopy, 3)
	f.checkDispatches(t, f.vm2, 2, false)
	registry, ok := f.d.queue.(workerProgressRegistry)
	require.True(t, ok)
	require.Equal(t, 1, registry.StallRestarts(f.vm2, migration.VisitOf(*f.entry(t, f.vm2))))
	f.dispatch(t, f.vm2)
	f.refuseImport(t, f.vm2, 3)
}

func TestExhaustedImportContact(t *testing.T) {
	for _, mode := range []string{"zero", "recent", "advancing", "missing progress"} {
		t.Run(mode, func(t *testing.T) {
			f := newWatchdogFixture(t)
			c := newStallClock(t)
			exec := f.finalAtLimit(t, false)
			switch mode {
			case "zero":
				require.NoError(t, f.d.queueHandler.InitWorkerCache(map[uuid.UUID]time.Time{f.vm2: {}}))
				require.True(t, f.d.queueHandler.LastWorkerUpdate(f.vm2).IsZero())
			case "recent":
				require.NoError(t, f.d.queueHandler.InitWorkerCache(map[uuid.UUID]time.Time{f.vm2: c.now}))
			default:
				f.heartbeat(t, c, f.vm2, exec, api.WorkerStageCopy, 1)
			}

			f.refuseImport(t, f.vm2, 3)
			c.now = c.now.Add(time.Second)
			switch mode {
			case "advancing":
				f.heartbeat(t, c, f.vm2, exec, api.WorkerStageCopy, 2)
			case "missing progress":
				resp := api.WorkerResponse{Command: api.WORKERCOMMAND_FINALIZE_IMPORT, ExecutionID: exec, Status: api.WORKERRESPONSE_HEARTBEAT}
				_, err := f.d.queue.ProcessWorkerUpdate(t.Context(), f.vm2, resp)
				require.NoError(t, err)
			}

			f.pass(t)
			q := f.entry(t, f.vm2)
			require.Equal(t, api.MIGRATIONSTATUS_ERROR, q.MigrationStatus)
			require.Equal(t, finalDispatchStopped, q.MigrationStatusMessage)
			require.False(t, q.WorkerRecoverySince.Valid)
			require.Len(t, f.vm.execs, 1)
			require.True(t, stopCommand(f.vm.execs[0]))
			require.Zero(t, f.vm.starts)
			require.Zero(t, f.sourceConnects)
		})
	}
}

func TestExhaustedBackgroundImport(t *testing.T) {
	f := newWatchdogFixture(t)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, true)
	for range 6 {
		f.dispatch(t, f.vm2)
	}

	f.checkDispatches(t, f.vm2, 6, false)
	f.silent(t, f.vm2, time.Second, false)
	f.pass(t)
	require.Empty(t, f.vm.execs)
	f.refuseImport(t, f.vm2, 6)
	f.pass(t)
	q := f.entry(t, f.vm2)
	require.Equal(t, api.MIGRATIONSTATUS_ERROR, q.MigrationStatus)
	require.Equal(t, "Stopping the migration worker after 6 command dispatches in this phase without a committed completion report. Stopped the migration worker", q.MigrationStatusMessage)
	require.False(t, q.WorkerRecoverySince.Valid)
	require.Zero(t, f.sourceConnects)
	require.Len(t, f.vm.execs, 1)
	require.True(t, stopCommand(f.vm.execs[0]))
}

func TestExhaustionWinsAtLockedRecheck(t *testing.T) {
	for _, mode := range []string{"silence", "stall"} {
		t.Run(mode, func(t *testing.T) {
			f := newWatchdogFixture(t)
			c := newStallClock(t)
			exec := f.finalAtLimit(t, false)
			q := *f.entry(t, f.vm2)
			f.heartbeat(t, c, f.vm2, exec, api.WorkerStageCopy, 1)
			if mode == "silence" {
				contact := f.d.queueHandler.LastWorkerUpdate(f.vm2)
				c.now = c.now.Add(workerRestartSilence)
				f.refuseImport(t, f.vm2, 3)
				require.NoError(t, f.d.handleSilentWorker(t.Context(), q, contact))
			} else {
				c.now = c.now.Add(30 * time.Minute)
				f.heartbeat(t, c, f.vm2, exec, api.WorkerStageCopy, 1)
				observation, limit, ok := f.d.stallCandidate(q)
				require.True(t, ok)
				require.True(t, stalled(observation, limit))
				f.refuseImport(t, f.vm2, 3)
				require.NoError(t, f.d.handleStalledWorker(t.Context(), q, observation))
			}

			require.Zero(t, restarts(f))
			require.Equal(t, finalDispatchStopped, f.entry(t, f.vm2).MigrationStatusMessage)
			require.Equal(t, api.MIGRATIONSTATUS_ERROR, f.entry(t, f.vm2).MigrationStatus)
		})
	}
}

// hostRead gives id an ESXi host read of the given age: a poll admits a new import only after a recent read.
func (f *watchdogFixture) hostRead(t *testing.T, id uuid.UUID, age time.Duration) {
	t.Helper()

	require.NoError(t, f.d.queue.UpdateSourceHosts(t.Context(), map[uuid.UUID]string{id: "host-" + id.String()}, time.Now().UTC().Add(-age)))
}

func newWorkerCommandRequest(ctx context.Context, id uuid.UUID) *http.Request {
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/internal/worker/"+id.String()+"/:command", nil)
	req.SetPathValue("uuid", id.String())

	return req
}

// postCommand runs the command handler for id and returns its status code and the command in its response, also for
// an error response.
func (f *watchdogFixture) postCommand(t *testing.T, id uuid.UUID) (int, api.WorkerCommand) {
	t.Helper()

	req := newWorkerCommandRequest(t.Context(), id)
	rec := httptest.NewRecorder()
	require.NoError(t, workerCommandPost(f.d, req).Render(rec))
	var resp struct {
		Metadata api.WorkerCommand `json:"metadata"`
	}

	require.NoError(t, json.NewDecoder(rec.Body).Decode(&resp))
	return rec.Code, resp.Metadata
}

// Failed power checks count as contact and leave all three dispatches available. A refusal gives no contact.
func TestImportDispatchHandler(t *testing.T) {
	f := newWatchdogFixture(t)
	close(f.d.migrationCh)
	f.pendingFinal(t, true)

	// The final power state check of the source fails after the command transaction committed.
	f.sourceErr = errors.New("source unavailable")
	for range 5 {
		contact := f.silent(t, f.vm2, time.Second, false)
		code, cmd := f.postCommand(t, f.vm2)
		require.Equal(t, http.StatusInternalServerError, code)
		require.Empty(t, cmd.ExecutionID)
		require.True(t, f.d.queueHandler.LastWorkerUpdate(f.vm2).After(contact))
		require.False(t, f.d.queueHandler.HeartbeatSeen(f.vm2))
		f.checkDispatches(t, f.vm2, 0, false)
	}

	require.Equal(t, 5, f.sourceConnects)
	f.pass(t)
	require.Empty(t, f.vm.execs)
	require.Zero(t, f.vm.stops)
	require.Equal(t, api.MIGRATIONSTATUS_FINAL_IMPORT, f.entry(t, f.vm2).MigrationStatus)

	f.sourceErr = nil
	ids := make([]string, 0, 3)
	for i := range 3 {
		code, cmd := f.postCommand(t, f.vm2)
		require.Equal(t, http.StatusOK, code)
		require.Equal(t, api.WORKERCOMMAND_FINALIZE_IMPORT, cmd.Command)
		require.NotEmpty(t, cmd.ExecutionID)
		require.Equal(t, 6, f.sourceConnects)
		require.NotContains(t, ids, cmd.ExecutionID)
		f.checkDispatches(t, f.vm2, i+1, false)
		ids = append(ids, cmd.ExecutionID)
	}

	contact := f.d.queueHandler.LastWorkerUpdate(f.vm2)
	code, cmd := f.postCommand(t, f.vm2)
	require.Equal(t, http.StatusBadRequest, code)
	require.Empty(t, cmd.ExecutionID)
	require.Equal(t, contact, f.d.queueHandler.LastWorkerUpdate(f.vm2))
	f.checkDispatches(t, f.vm2, 3, true)
}

// The first failed power read explains the wait. Another poll refreshes contact without rewriting the message.
func TestPowerCheckWait(t *testing.T) {
	f := newIdleLargeWindowsWorker(t, migration.IMPORTSTAGE_FINAL)
	d, id := f.d, f.vm2
	close(d.migrationCh)

	// Read the committed admission at the source check, before the handler sees its result.
	var reads []migration.QueueEntry
	installPrivilegeSource(t, func(api.Source) (source.Source, error) {
		return &source.SourceMock{
			TimeoutFunc:    func() time.Duration { return time.Minute },
			ConnectFunc:    func(context.Context) error { return nil },
			DisconnectFunc: func(context.Context) error { return nil },
			IsRunningFunc: func(context.Context, uuid.UUID) (bool, error) {
				reads = append(reads, *f.entry(t, id))
				if len(reads) <= 2 {
					return false, errors.New("source unavailable")
				}

				return true, nil
			},
		}, nil
	})

	var events []api.EventLifecycle
	d.logHandler.AddHandler(lifecycleRecorder{mu: &sync.Mutex{}, events: &events})
	failedPoll := func() {
		t.Helper()
		contact := f.silent(t, id, time.Minute, false)
		code, cmd := f.postCommand(t, id)
		require.Equal(t, http.StatusInternalServerError, code)
		require.Empty(t, cmd.ExecutionID)
		require.True(t, d.queueHandler.LastWorkerUpdate(id).After(contact))
		require.False(t, d.queueHandler.HeartbeatSeen(id))
		require.Empty(t, events)
		require.Zero(t, d.owners.Len())
		f.checkDispatches(t, id, 0, false)
	}

	failedPoll()
	require.Len(t, reads, 1)
	want := reads[0]
	require.Equal(t, api.MIGRATIONSTATUS_FINAL_IMPORT, want.MigrationStatus)
	require.Equal(t, string(api.MIGRATIONSTATUS_FINAL_IMPORT), reads[0].MigrationStatusMessage)
	require.False(t, want.MigrationWindowName.Valid)
	require.NotEmpty(t, want.ChargedHost)
	require.Positive(t, want.ChargedSessions)
	require.True(t, want.FinalPowerCheckPending)
	require.False(t, want.Placement.Running)
	want.MigrationStatusMessage = migration.PowerCheckWaitMessage
	require.Equal(t, &want, f.entry(t, id))

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/1.0/queue/"+id.String(), nil)
	req.SetPathValue("uuid", id.String())
	rec := httptest.NewRecorder()
	require.NoError(t, queueGet(d, req).Render(rec))
	require.Equal(t, http.StatusOK, rec.Code)
	var resp struct {
		Metadata api.QueueEntry `json:"metadata"`
	}

	require.NoError(t, json.NewDecoder(rec.Body).Decode(&resp))
	require.Equal(t, "The migration manager cannot read the power state of the source VM. The final import will start when the power state can be read.", resp.Metadata.MigrationStatusMessage)

	exec466(t, d, "CREATE TEMP TRIGGER no_wait_update BEFORE UPDATE OF migration_status_message ON queue BEGIN SELECT RAISE(ABORT, 'duplicate wait'); END")
	failedPoll()
	require.Len(t, reads, 2)
	require.Equal(t, want, reads[1])
	require.Equal(t, &want, f.entry(t, id))
	exec466(t, d, "DROP TRIGGER no_wait_update")

	// The start event and the published entry agree before the worker sends RUNNING.
	probe := &restoreLifecycleQueue{QueueService: d.queue}
	d.queue = probe
	cmd := f.pollWorkerCommand(t)
	d.queue = probe.QueueService
	require.Equal(t, api.WORKERCOMMAND_FINALIZE_IMPORT, cmd.Command)
	require.Len(t, reads, 3)
	require.Equal(t, want, reads[2])
	want.Placement.Running = true
	want.FinalPowerCheckPending = false
	want.MigrationStatusMessage = string(api.MIGRATIONSTATUS_FINAL_IMPORT)
	require.Equal(t, &want, f.entry(t, id))
	require.Equal(t, 1, probe.loads)
	require.Equal(t, want, probe.entry)
	require.Len(t, events, 1)
	require.NotContains(t, string(events[0].Metadata), migration.PowerCheckWaitMessage)
	f.checkDispatches(t, id, 1, false)
}

func TestPowerCheckWaitPublication(t *testing.T) {
	t.Run("failed publication", func(t *testing.T) {
		f := failedCutover(t)
		d, id := f.d, f.vm2
		before := f.entry(t, id)
		contact := f.silent(t, id, time.Minute, false)
		events := lifecycleEvents(f)
		merged := false
		d.queue = fenceQueue{d.queue, func() {
			merged = true
			require.Equal(t, before, f.entry(t, id))
			d.queue.RevokeWorkerExecution(id)
		}}

		code, cmd := f.postCommand(t, id)
		require.True(t, merged)
		require.Equal(t, http.StatusBadRequest, code)
		require.Empty(t, cmd.ExecutionID)
		require.Empty(t, events.String())
		require.Equal(t, before, f.entry(t, id))
		require.Equal(t, contact, d.queueHandler.LastWorkerUpdate(id))
		require.Zero(t, d.owners.Len())
	})

	t.Run("worker progress", func(t *testing.T) {
		f := failedCutover(t)
		d, id := f.d, f.vm2
		report := api.WorkerResponse{Status: api.WORKERRESPONSE_RUNNING, StatusMessage: "Copying disk 1"}
		_, err := d.queue.ProcessWorkerUpdate(t.Context(), id, report)
		require.NoError(t, err)
		probe := &restoreLifecycleQueue{QueueService: d.queue}
		d.queue = probe
		require.Equal(t, api.WORKERCOMMAND_FINALIZE_IMPORT, f.pollWorkerCommand(t).Command)
		q := f.entry(t, id)
		require.False(t, q.FinalPowerCheckPending)
		require.Equal(t, report.StatusMessage, q.MigrationStatusMessage)
		require.Equal(t, report.StatusMessage, probe.entry.MigrationStatusMessage)
	})
}

// A final import without a window or constraint can wait for the source while the worker keeps polling (#469).
func TestFailedPowerCheckWatchdog(t *testing.T) {
	t.Run("polling", func(t *testing.T) {
		f := phase466(t, "pending", api.DISKLIBRARY_OPENVDDK)
		d, id := f.d, f.vm2
		before := f.entry(t, id)
		require.False(t, before.MigrationWindowName.Valid)
		require.NotEmpty(t, before.ChargedHost)
		require.Positive(t, before.ChargedSessions)
		contact := f.silent(t, id, 16*time.Minute, true)
		f.sourceErr = errors.New("source unavailable")
		code, cmd := f.postCommand(t, id)
		require.Equal(t, http.StatusInternalServerError, code)
		require.Empty(t, cmd.ExecutionID)
		require.True(t, d.queueHandler.LastWorkerUpdate(id).After(contact))
		require.True(t, d.queueHandler.HeartbeatSeen(id))
		f.pass(t)
		require.Empty(t, f.vm.execs)
		require.Zero(t, f.vm.starts)
		require.Zero(t, f.vm.stops)
		q := f.entry(t, id)
		require.False(t, q.WorkerRecoverySince.Valid)
		require.Equal(t, api.MIGRATIONSTATUS_FINAL_IMPORT, q.MigrationStatus)
		require.True(t, q.FinalPowerCheckPending)
		before.MigrationStatusMessage = migration.PowerCheckWaitMessage
		require.Equal(t, before, q)
		f.checkDispatches(t, id, 0, false)

		f.sourceErr = nil
		require.Equal(t, api.WORKERCOMMAND_FINALIZE_IMPORT, f.pollWorkerCommand(t).Command)
		require.Equal(t, 2, f.sourceConnects)
		require.False(t, f.entry(t, id).FinalPowerCheckPending)
		f.checkDispatches(t, id, 1, false)
	})

	t.Run("silent", func(t *testing.T) {
		f := phase466(t, "pending", api.DISKLIBRARY_OPENVDDK)
		id := f.vm2
		contact := f.silent(t, id, 16*time.Minute, true)
		now := contact.Add(5 * time.Minute)
		useClock(t, &now)
		f.pass(t)
		require.Equal(t, 1, restarts(f))
		require.True(t, f.entry(t, id).FinalPowerCheckPending)
		now = contact.Add(16 * time.Minute)
		f.pass(t)
		require.Len(t, f.vm.execs, 2)
		require.True(t, stopCommand(f.vm.execs[1]))
		require.Equal(t, api.MIGRATIONSTATUS_ERROR, f.entry(t, id).MigrationStatus)
		require.Equal(t, contact, f.d.queueHandler.LastWorkerUpdate(id))
	})
}

// Fail IsRunning after a successful login so a stored refusal cannot mask the checks in the handler.
func TestFailedPowerCheckNoContact(t *testing.T) {
	for _, mode := range []string{"refused login", "skipped login", "stale poll", "cancelled request"} {
		t.Run(mode, func(t *testing.T) {
			f := newCutover(t, migration.IMPORTSTAGE_FINAL)
			d, id := f.d, f.vm2
			contact := f.silent(t, id, time.Minute, false)
			g := newS5Gate()
			installPrivilegeSource(t, func(api.Source) (source.Source, error) {
				return &source.SourceMock{
					TimeoutFunc:    func() time.Duration { return time.Minute },
					ConnectFunc:    func(context.Context) error { return nil },
					DisconnectFunc: func(context.Context) error { return nil },
					IsRunningFunc: func(context.Context, uuid.UUID) (bool, error) {
						g.block()
						switch mode {
						case "refused login":
							return false, refusedLogin()
						case "skipped login":
							return false, fmt.Errorf("Cannot check power: %w", errLoginSkipped)
						default:
							return false, errors.New("source unavailable")
						}
					},
				}, nil
			})

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			req := newWorkerCommandRequest(ctx, id)
			rec := httptest.NewRecorder()
			finish := g.run(t, func() error {
				return workerCommandPost(d, req).Render(rec)
			})
			g.wait(t)
			switch mode {
			case "stale poll":
				q := f.entry(t, id)
				require.True(t, q.FinalPowerCheckPending)
				q.FinalPowerCheckPending = false
				require.NoError(t, d.queue.Update(t.Context(), q))
			case "cancelled request":
				cancel()
			}

			finish()
			require.GreaterOrEqual(t, rec.Code, http.StatusBadRequest)
			if mode == "stale poll" || mode == "cancelled request" {
				require.Equal(t, http.StatusInternalServerError, rec.Code)
			}

			require.Equal(t, string(api.MIGRATIONSTATUS_FINAL_IMPORT), f.entry(t, id).MigrationStatusMessage)
			require.Equal(t, contact, d.queueHandler.LastWorkerUpdate(id))
			require.False(t, d.queueHandler.HeartbeatSeen(id))
			require.Zero(t, d.owners.Len())
			f.checkDispatches(t, id, 0, false)
		})
	}
}

func TestPowerCheckFailedOnce(t *testing.T) {
	f := newCutover(t, migration.IMPORTSTAGE_FINAL)
	d, id, ctx := f.d, f.vm2, t.Context()
	contact := f.silent(t, id, time.Minute, false)
	poll, err := d.queue.BeginWorkerPoll(ctx, id)
	require.NoError(t, err)
	defer func() {
		poll.Abort()
		f.checkDispatches(t, id, 0, false)
		require.Zero(t, d.owners.Len())
		require.Equal(t, contact, d.queueHandler.LastWorkerUpdate(id))
	}()

	before := f.entry(t, id)
	require.ErrorContains(t, transaction.Do(ctx, poll.PowerCheckFailed), "inside a transaction")
	require.Error(t, poll.PowerCheckFailed(migration.WithWorkerAttempt(ctx, uuid.New())))
	require.Equal(t, contact, d.queueHandler.LastWorkerUpdate(id))
	require.Equal(t, before, f.entry(t, id))

	require.NoError(t, poll.PowerCheckFailed(ctx))
	exec466(t, d, "CREATE TEMP TRIGGER no_poll_update BEFORE UPDATE ON queue BEGIN SELECT RAISE(ABORT, 'unexpected queue update'); END")
	require.True(t, d.queueHandler.LastWorkerUpdate(id).After(contact))
	contact = d.queueHandler.LastWorkerUpdate(id)
	require.ErrorIs(t, poll.PowerCheckFailed(ctx), migration.ErrOperationNotPermitted)
	require.Equal(t, contact, d.queueHandler.LastWorkerUpdate(id))
	require.True(t, poll.PowerCheckPending())
	before.MigrationStatusMessage = migration.PowerCheckWaitMessage
	require.Equal(t, before, f.entry(t, id))
	require.ErrorIs(t, d.queue.EntryBusy(id), migration.ErrEntryBusy)
	f.checkDispatches(t, id, 1, false)
}

func TestPowerCheckWaitTransaction(t *testing.T) {
	for _, tc := range []struct {
		name    string
		setup   string
		wantErr string
	}{
		{"update", `CREATE TEMP TRIGGER reject_wait BEFORE UPDATE OF migration_status_message ON queue
BEGIN SELECT RAISE(ABORT, 'reject wait'); END`, "reject wait"},
		{"commit", `PRAGMA foreign_keys = ON;
CREATE TEMP TABLE wait_parent (id INTEGER PRIMARY KEY);
CREATE TEMP TABLE wait_child (id INTEGER REFERENCES wait_parent(id) DEFERRABLE INITIALLY DEFERRED);
CREATE TEMP TRIGGER reject_wait AFTER UPDATE OF migration_status_message ON queue
BEGIN INSERT INTO wait_child VALUES (1); END`, "FOREIGN KEY"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newCutover(t, migration.IMPORTSTAGE_FINAL)
			d, id, ctx := f.d, f.vm2, t.Context()
			contact := f.silent(t, id, time.Minute, false)
			poll, err := d.queue.BeginWorkerPoll(ctx, id)
			require.NoError(t, err)
			defer poll.Abort()
			before := f.entry(t, id)
			require.True(t, before.FinalPowerCheckPending)
			exec466(t, d, tc.setup)
			require.ErrorContains(t, poll.PowerCheckFailed(ctx), tc.wantErr)
			poll.Abort()

			checkFailure := func() {
				t.Helper()
				require.Equal(t, before, f.entry(t, id))
				require.Equal(t, contact, d.queueHandler.LastWorkerUpdate(id))
				require.False(t, d.queueHandler.HeartbeatSeen(id))
				require.Zero(t, d.owners.Len())
				f.checkDispatches(t, id, 0, false)
			}

			checkFailure()

			// The handler still answers with the source error and aborts the poll.
			f.sourceErr = errors.New("source unavailable")
			rec := httptest.NewRecorder()
			require.NoError(t, workerCommandPost(d, newWorkerCommandRequest(ctx, id)).Render(rec))
			require.Equal(t, http.StatusInternalServerError, rec.Code)
			var resp struct {
				Error string `json:"error"`
			}

			require.NoError(t, json.NewDecoder(rec.Body).Decode(&resp))
			require.Equal(t, f.sourceErr.Error(), resp.Error)
			checkFailure()

			exec466(t, d, "DROP TRIGGER reject_wait")
			code, cmd := f.postCommand(t, id)
			require.Equal(t, http.StatusInternalServerError, code)
			require.Empty(t, cmd.ExecutionID)
			before.MigrationStatusMessage = migration.PowerCheckWaitMessage
			require.Equal(t, before, f.entry(t, id))
			require.True(t, d.queueHandler.LastWorkerUpdate(id).After(contact))
			require.Zero(t, d.owners.Len())
			f.checkDispatches(t, id, 0, false)

			f.sourceErr = nil
			require.Equal(t, api.WORKERCOMMAND_FINALIZE_IMPORT, f.pollWorkerCommand(t).Command)
			require.Equal(t, string(api.MIGRATIONSTATUS_FINAL_IMPORT), f.entry(t, id).MigrationStatusMessage)
			f.checkDispatches(t, id, 1, false)
		})
	}
}

func TestImportDispatchOverlappingPoll(t *testing.T) {
	f := newWatchdogFixture(t)
	close(f.d.migrationCh)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_FINAL_IMPORT, migration.IMPORTSTAGE_FINAL, true)
	for range 2 {
		code, _ := f.postCommand(t, f.vm2)
		require.Equal(t, http.StatusOK, code)
	}

	// Model a still-unprepared visit with only one allowance left.
	f.pendingFinal(t, true)
	f.checkDispatches(t, f.vm2, 2, false)
	contact := f.silent(t, f.vm2, time.Second, false)

	// Read the visit before the third request starts its power check.
	visit := migration.VisitOf(*f.entry(t, f.vm2))
	registry, ok := f.d.queue.(workerDispatchRegistry)
	require.True(t, ok)
	checkPending := func() {
		t.Helper()

		count, marked := registry.DispatchesExhausted(f.vm2, visit)
		require.Equal(t, 3, count)
		require.False(t, marked)
		require.Equal(t, contact, f.d.queueHandler.LastWorkerUpdate(f.vm2))
	}

	connecting := make(chan struct{}, 1)
	release := make(chan struct{})
	origSource := source.NewVMSource
	t.Cleanup(func() { source.NewVMSource = origSource })
	source.NewVMSource = func(api.Source) (source.Source, error) {
		return &source.SourceMock{
			TimeoutFunc: func() time.Duration { return 30 * time.Second },
			ConnectFunc: func(ctx context.Context) error {
				connecting <- struct{}{}
				select {
				case <-release:
					return errors.New("source unavailable")
				case <-ctx.Done():
					return ctx.Err()
				}
			},
		}, nil
	}

	req := newWorkerCommandRequest(t.Context(), f.vm2)
	rec := httptest.NewRecorder()
	done := make(chan struct{})
	var renderErr error
	go func() {
		defer close(done)
		renderErr = workerCommandPost(f.d, req).Render(rec)
	}()

	// Join the handler before restoring the source factory, even if an assertion fails.
	finish := sync.OnceFunc(func() {
		close(release)
		<-done
	})
	defer finish()

	select {
	case <-connecting:
	case <-done:
		t.Fatal("third poll returned before connecting to the source")
	case <-time.After(5 * time.Second):
		t.Fatal("third poll did not reach the power check")
	}

	checkPending()
	code, cmd := f.postCommand(t, f.vm2)
	require.Equal(t, http.StatusBadRequest, code)
	require.Empty(t, cmd.ExecutionID)
	checkPending()

	finish()
	require.NoError(t, renderErr)
	require.Equal(t, http.StatusInternalServerError, rec.Code)
	require.True(t, f.d.queueHandler.LastWorkerUpdate(f.vm2).After(contact))
	f.checkDispatches(t, f.vm2, 2, false)
}

func TestExhaustionRechecksVisit(t *testing.T) {
	t.Run("completion", func(t *testing.T) {
		// The final import committed completion while the scan was waiting for the lock.
		f := newWatchdogFixture(t)
		f.finalAtLimit(t, false)
		f.refuseImport(t, f.vm2, 3)
		observed := *f.entry(t, f.vm2)
		f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_COMPLETE, false)
		require.NoError(t, f.d.handleExhaustedWorker(t.Context(), observed))
		require.Empty(t, f.vm.execs)
	})

	t.Run("fresh visit", func(t *testing.T) {
		// A fresh admission returns to the exact tuple that the old scan saw: it starts a new visit, and the old
		// exhaustion does not stop the new worker.
		f := newWatchdogFixture(t)
		f.finalAtLimit(t, false)
		f.refuseImport(t, f.vm2, 3)
		observed := *f.entry(t, f.vm2)
		f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_FINAL, false)

		// An admission that waits for a new host read gives IDLE and charges nothing.
		f.hostRead(t, f.vm2, time.Hour)
		cmd, err := issueTestCommand(t.Context(), f.d.queue, f.vm2)
		require.NoError(t, err)
		require.Equal(t, api.WORKERCOMMAND_IDLE, cmd.Command)
		require.Empty(t, cmd.ExecutionID)
		registry, ok := f.d.queue.(workerDispatchRegistry)
		require.True(t, ok)
		count, exhausted := registry.DispatchesExhausted(f.vm2, migration.VisitOf(observed))
		require.Equal(t, 3, count)
		require.True(t, exhausted)

		f.hostRead(t, f.vm2, 0)
		f.dispatch(t, f.vm2)
		require.Equal(t, migration.VisitOf(observed), migration.VisitOf(*f.entry(t, f.vm2)))
		f.checkDispatches(t, f.vm2, 1, false)
		require.NoError(t, f.d.handleExhaustedWorker(t.Context(), observed))
		require.Empty(t, f.vm.execs)
		require.False(t, f.entry(t, f.vm2).WorkerRecoverySince.Valid)
	})

	t.Run("race", func(t *testing.T) {
		// Two handlers of one scan race for the lock: one stops the worker, the other finds the claim.
		f := newWatchdogFixture(t)
		f.finalAtLimit(t, false)
		f.refuseImport(t, f.vm2, 3)
		observed := *f.entry(t, f.vm2)
		ctx := t.Context()
		results := make(chan error, 2)
		for range 2 {
			go func() { results <- f.d.handleExhaustedWorker(ctx, observed) }()
		}

		a, b := <-results, <-results
		require.NoError(t, a)
		require.NoError(t, b)
		require.Len(t, f.vm.execs, 1)
		require.True(t, stopCommand(f.vm.execs[0]))
	})
}

func TestDispatchClaimAndRestore(t *testing.T) {
	f := newWatchdogFixture(t)
	c := newStallClock(t)
	f.finalAtLimit(t, true)
	f.refuseImport(t, f.vm2, 3)
	f.vm.onStop = func() {
		require.Positive(t, f.targetConnects)
		q := f.entry(t, f.vm2)
		require.True(t, q.WorkerRecoveryClaimed())
		require.Equal(t, finalDispatchClaim, q.MigrationStatusMessage)
	}

	f.pass(t)
	q := f.entry(t, f.vm2)
	require.Equal(t, api.MIGRATIONSTATUS_ERROR, q.MigrationStatus)
	require.True(t, q.SourceRestorePending())
	require.Equal(t, finalDispatchClaim+" Stopped the migration worker; powering on the source VM", q.MigrationStatusMessage)
	require.Equal(t, 1, f.powerOns)
	f.pass(t)
	c.now = c.now.Add(sourceRestoreSettle)
	f.pass(t)
	q = f.entry(t, f.vm2)
	require.False(t, q.WorkerRecoverySince.Valid)
	require.Equal(t, finalDispatchClaim+" Stopped the migration worker; the source VM is powered on again", q.MigrationStatusMessage)
	require.Equal(t, 1, f.powerOns)
	require.Len(t, f.vm.execs, 1)
}

func TestDispatchClaimRetry(t *testing.T) {
	f := newWatchdogFixture(t)
	c := newStallClock(t)
	f.finalAtLimit(t, true)
	f.refuseImport(t, f.vm2, 3)
	f.vm.execErr = errors.New("service unavailable")
	f.vm.stopLeavesRunning = true
	f.pass(t)
	q := f.entry(t, f.vm2)
	require.True(t, q.WorkerRecoveryClaimed())
	require.Equal(t, api.MIGRATIONSTATUS_FINAL_IMPORT, q.MigrationStatus)
	require.True(t, strings.HasPrefix(q.MigrationStatusMessage, finalDispatchClaim+" The stop of the migration worker is not confirmed, retrying: "), q.MigrationStatusMessage)
	require.Zero(t, f.sourceConnects)
	_, err := issueTestCommand(t.Context(), f.d.queue, f.vm2)
	require.ErrorIs(t, err, migration.ErrOperationNotPermitted)
	require.ErrorContains(t, err, "recovery of its worker is in progress")

	// Expose only the durable queue API to the watchdog, as after losing the in-memory registry.
	f.d.queue = struct{ migration.QueueService }{f.d.queue}
	require.Zero(t, f.d.exhaustedImport(*q))
	f.vm.execErr = nil
	f.sourceErr = errors.New("source unavailable")
	f.pass(t)
	q = f.entry(t, f.vm2)
	require.True(t, q.SourceRestorePending())
	require.Equal(t, finalDispatchClaim+" Stopped the migration worker; powering on the source VM", q.MigrationStatusMessage)
	require.Zero(t, f.powerOns)
	require.Equal(t, 1, f.sourceConnects)
	f.sourceErr = nil
	f.pass(t)
	require.Equal(t, 1, f.powerOns)
	f.pass(t)
	c.now = c.now.Add(sourceRestoreSettle)
	f.pass(t)
	q = f.entry(t, f.vm2)
	require.False(t, q.WorkerRecoverySince.Valid)
	require.Equal(t, finalDispatchClaim+" Stopped the migration worker; the source VM is powered on again", q.MigrationStatusMessage)
	require.Zero(t, restarts(f))
}

// Kills replacing a pending silence claim with dispatch exhaustion.
func TestExistingWorkerClaimWins(t *testing.T) {
	for name, claim := range map[string]string{
		"legacy":  "Stopping the migration worker: no contact from its worker for 15m0s",
		"current": silence15m + " Stopping the migration worker",
	} {
		t.Run(name, func(t *testing.T) {
			f := newWatchdogFixture(t)
			f.finalAtLimit(t, false)
			f.refuseImport(t, f.vm2, 3)
			q := f.entry(t, f.vm2)
			q.WorkerRecoverySince = sql.NullTime{Valid: true, Time: watchdogNow()}
			q.MigrationStatusMessage = claim
			require.NoError(t, f.d.queue.Update(t.Context(), q))
			f.pass(t)
			q = f.entry(t, f.vm2)
			require.Equal(t, silence15m+" Stopped the migration worker", q.MigrationStatusMessage)
			require.False(t, q.WorkerRecoverySince.Valid)
			require.Len(t, f.vm.execs, 1)
			require.Zero(t, f.d.owners.Len())
		})
	}
}

// The reply fails after the command transaction committed. The next poll gets the last execution.
func TestImportCommandLostReply(t *testing.T) {
	f := newWatchdogFixture(t)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_FINAL_IMPORT, migration.IMPORTSTAGE_FINAL, false)
	f.dispatch(t, f.vm2)
	cmd, err := issueTestCommand(t.Context(), f.d.queue, f.vm2)
	require.NoError(t, err)
	reader, writer := io.Pipe()
	require.NoError(t, reader.Close())
	err = json.NewEncoder(writer).Encode(cmd)
	require.NoError(t, writer.Close())
	require.ErrorIs(t, err, io.ErrClosedPipe)
	f.checkDispatches(t, f.vm2, 2, false)
	require.NotEqual(t, cmd.ExecutionID, f.dispatch(t, f.vm2))
	f.refuseImport(t, f.vm2, 3)
}

func TestDispatchOwnershipBeforeClaim(t *testing.T) {
	f := newWatchdogFixture(t)
	f.finalAtLimit(t, true)
	f.refuseImport(t, f.vm2, 3)
	owner := f.vm.owner
	f.vm.owner = uuid.NewString()
	f.pass(t)
	q := f.entry(t, f.vm2)
	require.False(t, q.WorkerRecoverySince.Valid)
	require.Equal(t, api.MIGRATIONSTATUS_FINAL_IMPORT, q.MigrationStatus)
	require.Empty(t, f.vm.execs)
	require.Zero(t, f.powerOns)
	f.checkDispatches(t, f.vm2, 3, true)

	f.vm.owner = owner
	f.pass(t)
	require.True(t, f.entry(t, f.vm2).SourceRestorePending())
	require.Equal(t, 1, f.powerOns)
}

func TestDispatchClaim(t *testing.T) {
	for _, tc := range []struct {
		message string
		ok      bool
	}{
		{finalDispatchClaim, true},
		{finalDispatchStopped + "; the source VM is powered on again", true},
		{"Stopping the migration worker after  3  command dispatches in this phase without a committed completion report.", false},
		{"Stopping the migration worker after 0 command dispatches in this phase without a committed completion report.", false},
		{"Stopping the migration worker after 3 command dispatches in this phase without a committed completion report", false},
		{"Stopping the migration worker: no contact from its worker for 15m0s", false},
	} {
		claim, ok := dispatchClaim(tc.message)
		require.Equal(t, tc.ok, ok, tc.message)
		if ok {
			require.Equal(t, finalDispatchClaim, claim)
		}
	}
}

// A final import that the final guard diverts to the background is a background visit: the admission counts it for the
// effective phase and import stage, not for the stage that the entry had before.
func TestImportDispatchDivertedVisit(t *testing.T) {
	ctx := t.Context()
	f := newAdmissionFixture(t, "")
	f.source(t, "src", `{"endpoint":"bar","username":"u","password":"p","host_session_limit":4}`)
	f.batch(t, "batch", time.Time{})
	id := f.vm(t, "vm", "src", "batch", true)
	qid := f.entry(t, id).ID
	svc := f.d.queue
	_, err := f.admit(t)
	require.NoError(t, err)
	_, err = svc.UpdateStatusByUUID(ctx, id, api.MIGRATIONSTATUS_IDLE, "ready", migration.IMPORTSTAGE_BACKGROUND, nil)
	require.NoError(t, err)
	require.NoError(t, svc.UpdateSourceHosts(ctx, map[uuid.UUID]string{id: "host"}, time.Now().UTC()))

	// One background pass makes the entry warm.
	cmd, err := issueTestCommand(ctx, svc, id)
	require.NoError(t, err)
	require.Equal(t, api.WORKERCOMMAND_IMPORT_DISKS, cmd.Command)
	_, err = svc.ProcessWorkerUpdate(ctx, id, api.WorkerResponse{Command: cmd.Command, ExecutionID: cmd.ExecutionID, Status: api.WORKERRESPONSE_SUCCESS})
	require.NoError(t, err)
	require.Equal(t, migration.IMPORTSTAGE_FINAL, f.entry(t, id).ImportStage)

	_, err = f.d.db.DB.ExecContext(ctx, `INSERT INTO queue_cursors (queue_id, source_disk, version, state, change_id, generation, revision, publish_seq)
SELECT id, 'vm_disk', 1, 'INVALID', 'uuid/1', cursor_generation, 1, cursor_seq FROM queue WHERE id = ?`, qid)
	require.NoError(t, err)
	cmd, err = issueTestCommand(ctx, svc, id)
	require.NoError(t, err)
	require.Equal(t, api.WORKERCOMMAND_IMPORT_DISKS, cmd.Command)
	entry := f.entry(t, id)
	require.True(t, entry.FinalGuardDiverted)
	require.False(t, entry.FinalPowerCheckPending)
	require.Equal(t, migration.IMPORTSTAGE_BACKGROUND, entry.ImportStage)
	registry, ok := svc.(workerDispatchRegistry)
	require.True(t, ok)
	count, exhausted := registry.DispatchesExhausted(id, migration.VisitOf(*entry))
	require.Equal(t, 1, count)
	require.False(t, exhausted)
}

type fenceQueue struct {
	migration.QueueService
	before func()
}

type fencePoll struct {
	migration.WorkerPoll
	before func()
}

func (q fenceQueue) BeginWorkerPoll(ctx context.Context, id uuid.UUID) (migration.WorkerPoll, error) {
	p, err := q.QueueService.BeginWorkerPoll(ctx, id)
	if err != nil {
		return nil, err
	}

	return fencePoll{p, q.before}, nil
}

func (p fencePoll) Complete(ctx context.Context) error {
	p.before()
	return p.WorkerPoll.Complete(ctx)
}

type failedLifecycle struct{ migration.QueueService }

func (failedLifecycle) GetNextWindow(context.Context, migration.QueueEntry) (*migration.Window, error) {
	return nil, errors.New("cannot prepare event")
}

type failingDelivery struct {
	migration.CursorRepo
	check func(context.Context)
}

func (c failingDelivery) RecordDelivery(ctx context.Context, _ int64, _, _ bool) error {
	c.check(ctx)
	return errors.New("reject delivery")
}

type lostReply struct{ *httptest.ResponseRecorder }

func (lostReply) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }

func TestPollCompletionFence(t *testing.T) {
	for _, tc := range []struct {
		name    string
		status  api.MigrationStatusType
		stage   migration.ImportStage
		command api.WorkerCommandType
		kind    migration.OwnerKind
	}{
		{"background", api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, api.WORKERCOMMAND_IMPORT_DISKS, migration.OwnerDispatch},
		{"final", api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_FINAL, api.WORKERCOMMAND_FINALIZE_IMPORT, migration.OwnerFinalPrep},
		{"conversion", api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_COMPLETE, api.WORKERCOMMAND_POST_IMPORT, migration.OwnerDispatch},
		{"resend", api.MIGRATIONSTATUS_POST_IMPORT, migration.IMPORTSTAGE_COMPLETE, api.WORKERCOMMAND_POST_IMPORT, migration.OwnerDispatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newCutover(t, tc.stage)
			d, id := f.d, f.vm2
			f.setEntry(t, id, tc.status, tc.stage, true)
			before := f.silent(t, id, time.Minute, false)
			events := lifecycleEvents(f)
			paused := false
			d.queue = fenceQueue{d.queue, func() {
				paused = true
				err := d.queue.EntryBusy(id)
				require.ErrorIs(t, err, migration.ErrEntryBusy)
				require.ErrorContains(t, err, string(tc.kind))
				require.True(t, before.Equal(d.queueHandler.LastWorkerUpdate(id)))
				require.Empty(t, events.String())
				require.Equal(t, tc.command == api.WORKERCOMMAND_FINALIZE_IMPORT, f.entry(t, id).FinalPowerCheckPending)
			}}
			require.Equal(t, tc.command, f.pollWorkerCommand(t).Command)
			require.True(t, paused)
			require.Equal(t, tc.name == "resend", before.Equal(d.queueHandler.LastWorkerUpdate(id)))
			require.Zero(t, d.owners.Len())
		})
	}

	t.Run("rollback", func(t *testing.T) {
		f := newCutover(t, migration.IMPORTSTAGE_FINAL)
		d, id := f.d, f.vm2
		tx := transaction.Enable(d.db.DB)
		entries := sqlite.NewQueue(tx)
		checked := false
		cursors := failingDelivery{sqlite.NewQueueCursors(tx), func(ctx context.Context) {
			q, err := entries.GetByInstanceUUID(ctx, id)
			require.NoError(t, err)
			require.True(t, q.FinalPowerCheckPending)
			require.ErrorIs(t, d.owners.Busy(id), migration.ErrEntryBusy)
			checked = true
		}}
		d.queue = migration.NewQueueService(entries, cursors, d.batch, d.instance, d.source, d.target, d.window,
			migration.WithQueueEntryOwners(d.owners), migration.WithWorkerContact(d.workerContact))
		before := f.entry(t, id)
		_, err := d.queue.BeginWorkerPoll(t.Context(), id)
		require.ErrorContains(t, err, "reject delivery")
		require.True(t, checked)
		require.Equal(t, before, f.entry(t, id))
		require.Zero(t, d.owners.Len())
		require.Zero(t, d.queueHandler.LastWorkerUpdate(id))
		visit := migration.VisitOf(*before)
		visit.MigrationStatus = api.MIGRATIONSTATUS_FINAL_IMPORT
		registry, ok := d.queue.(workerDispatchRegistry)
		require.True(t, ok)
		count, _ := registry.DispatchesExhausted(id, visit)
		require.Zero(t, count)
	})

	t.Run("lost reply and failed preparation", func(t *testing.T) {
		f := newCutover(t, migration.IMPORTSTAGE_FINAL)
		d, id, ctx := f.d, f.vm2, t.Context()
		res := workerCommandPost(d, newWorkerCommandRequest(ctx, id))
		require.ErrorIs(t, res.Render(lostReply{httptest.NewRecorder()}), io.ErrClosedPipe)
		f.checkDispatches(t, id, 1, false)
		require.NotZero(t, d.queueHandler.LastWorkerUpdate(id))
		require.Zero(t, d.owners.Len())
		before := f.silent(t, id, time.Minute, false)
		events := lifecycleEvents(f)
		original := d.queue
		d.queue = failedLifecycle{original}
		code, cmd := f.postCommand(t, id)
		require.NotEqual(t, http.StatusOK, code)
		require.Empty(t, cmd.ExecutionID)
		require.Empty(t, events.String())
		require.True(t, before.Equal(d.queueHandler.LastWorkerUpdate(id)))
		require.Zero(t, d.owners.Len())
		d.queue = original
		f.checkDispatches(t, id, 1, false)
		d.queue = fenceQueue{original, func() {
			q := f.entry(t, id)
			q.ImportStage = migration.IMPORTSTAGE_BACKGROUND
			require.NoError(t, d.queue.Update(ctx, q))
		}}
		code, cmd = f.postCommand(t, id)
		require.Equal(t, http.StatusBadRequest, code)
		require.Empty(t, cmd.ExecutionID)
		require.Empty(t, events.String())
		d.queue = original
		f.setEntry(t, id, api.MIGRATIONSTATUS_FINAL_IMPORT, migration.IMPORTSTAGE_FINAL, true)
		f.checkDispatches(t, id, 1, false)
		p, err := d.queue.BeginWorkerPoll(ctx, id)
		require.NoError(t, err)
		f.checkDispatches(t, id, 2, false)
		p.Abort()
		p.Abort()
		f.checkDispatches(t, id, 1, false)
		require.True(t, before.Equal(d.queueHandler.LastWorkerUpdate(id)))
		require.Zero(t, d.owners.Len())
	})

	t.Run("revoked", func(t *testing.T) {
		f := newCutover(t, migration.IMPORTSTAGE_FINAL)
		d, id := f.d, f.vm2
		d.queue = fenceQueue{d.queue, func() { d.queue.RevokeWorkerExecution(id) }}
		code, cmd := f.postCommand(t, id)
		require.Equal(t, http.StatusBadRequest, code)
		require.Empty(t, cmd.ExecutionID)
		require.Zero(t, d.queueHandler.LastWorkerUpdate(id))
		require.Zero(t, d.owners.Len())
	})

	t.Run("idle rotation", func(t *testing.T) {
		f := newCutover(t, migration.IMPORTSTAGE_FINAL)
		d, id := f.d, f.vm2
		release := f.acquire(t, migration.OwnerCancel, id)
		defer release()
		d.queue = fenceQueue{d.queue, func() {
			q := f.entry(t, id)
			q.SecretToken = uuid.New()
			require.NoError(t, d.queue.Update(t.Context(), q))
		}}
		code, cmd := f.postCommand(t, id)
		require.Equal(t, http.StatusBadRequest, code)
		require.Empty(t, cmd.ExecutionID)
		require.Zero(t, d.queueHandler.LastWorkerUpdate(id))
		require.ErrorIs(t, d.queue.EntryBusy(id), migration.ErrEntryBusy)

		// A worker that authenticated with the attempt before the rotation is refused at completion.
		ctx := migration.WithWorkerAttempt(t.Context(), f.entry(t, id).SecretToken)
		req := newWorkerCommandRequest(ctx, id)
		require.Equal(t, http.StatusUnauthorized, workerCommandPost(d, req).Code())
		require.Zero(t, d.queueHandler.LastWorkerUpdate(id))
		require.ErrorIs(t, d.queue.EntryBusy(id), migration.ErrEntryBusy)
	})
}
