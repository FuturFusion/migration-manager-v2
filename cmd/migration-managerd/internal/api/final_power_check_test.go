package api

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// finalCheckWait bounds every wait of the final power check tests.
const finalCheckWait = 5 * time.Second

// A hanging login waits for release or for its context to end.
type hangingSource struct {
	entered chan context.Context
	gate    chan struct{}
	once    sync.Once
	err     error
}

func (h *hangingSource) release() {
	h.once.Do(func() { close(h.gate) })
}

func hangingLogin(t *testing.T, running bool) *hangingSource {
	t.Helper()

	h := &hangingSource{entered: make(chan context.Context, 1), gate: make(chan struct{})}
	fixtureSource := source.NewVMSource
	t.Cleanup(func() { source.NewVMSource = fixtureSource })
	source.NewVMSource = func(api.Source) (source.Source, error) {
		return &source.SourceMock{
			TimeoutFunc: func() time.Duration { return 10 * time.Minute },
			ConnectFunc: func(ctx context.Context) error {
				h.entered <- ctx
				select {
				case <-h.gate:
					return h.err
				case <-ctx.Done():
					return ctx.Err()
				}
			},
			DisconnectFunc: func(ctx context.Context) error { return nil },
			IsRunningFunc:  func(ctx context.Context, instUUID uuid.UUID) (bool, error) { return running, nil },
		}, nil
	}

	return h
}

// waitLogin waits until the source login of the running final power check starts.
func (h *hangingSource) waitLogin(t *testing.T) context.Context {
	t.Helper()

	select {
	case ctx := <-h.entered:
		return ctx
	case <-time.After(finalCheckWait):
		t.Fatal("The final power check did not log in to the source")
	}

	return nil
}

// commandResult is the answer of a command request that runs in the background.
type commandResult struct {
	code int
	body string
	err  error
}

// Release the login before waiting for a check that can outlive the request.
func (f *watchdogFixture) postCommandAsync(t *testing.T, id uuid.UUID, h *hangingSource) (chan commandResult, context.CancelFunc) {
	t.Helper()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan commandResult, 1)
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		rec := httptest.NewRecorder()
		err := workerCommandPost(f.d, newWorkerCommandRequest(ctx, id)).Render(rec)
		done <- commandResult{code: rec.Code, body: rec.Body.String(), err: err}
	}()

	t.Cleanup(func() {
		cancel()
		h.release()
		select {
		case <-finished:
		case <-time.After(finalCheckWait):
			t.Error("The command request did not end after the test")
		}
	})

	return done, cancel
}

// result waits for the answer of a background command request.
func result(t *testing.T, done chan commandResult) commandResult {
	t.Helper()

	select {
	case r := <-done:
		require.NoError(t, r.err)
		return r
	case <-time.After(finalCheckWait):
		t.Fatal("The command request did not answer")
	}

	return commandResult{}
}

// whileLoginHangs runs fn while the source login hangs and fails the test when fn does not finish in time: the database
// work then waits for the login. On a failure it cancels fn, releases the login and waits (bounded) for fn.
func whileLoginHangs(t *testing.T, h *hangingSource, fn func(ctx context.Context) error) {
	t.Helper()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errs := make(chan error, 1)
	go func() { errs <- fn(ctx) }()

	select {
	case err := <-errs:
		require.NoError(t, err)
	case <-time.After(finalCheckWait):
		cancel()
		h.release()
		var late error
		select {
		case late = <-errs:
		case <-time.After(finalCheckWait):
		}

		t.Fatalf("Database work waited for the source login of a final power check (its result after the login: %v)", late)
	}
}

// lifecycleEvents records the lifecycle events that the daemon sends.
func lifecycleEvents(f *watchdogFixture) *bytes.Buffer {
	var events bytes.Buffer
	// SendLifecycle skips plain text and JSON handlers.
	f.d.logHandler.AddHandler(struct{ slog.Handler }{slog.NewTextHandler(&events, nil)})
	return &events
}

func (f *watchdogFixture) pendingFinal(t *testing.T, running bool) {
	t.Helper()
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_FINAL_IMPORT, migration.IMPORTSTAGE_FINAL, running)
	q := f.entry(t, f.vm2)
	q.FinalPowerCheckPending = true
	require.NoError(t, f.d.queue.Update(t.Context(), q))
}

// The final power check holds no database transaction while it waits for the source: while the login of one worker
// hangs, the daemon reads and writes another queue entry (#406). On the old code the read waits for the only database
// connection until the login ends.
func TestFinalPowerCheckHoldsNoTransaction(t *testing.T) {
	f := newWatchdogFixture(t)
	close(f.d.migrationCh)
	f.pendingFinal(t, false)
	h := hangingLogin(t, true)
	done, _ := f.postCommandAsync(t, f.vm2, h)
	h.waitLogin(t)

	whileLoginHangs(t, h, func(ctx context.Context) error {
		q, err := f.d.queue.GetByInstanceUUID(ctx, f.vm1)
		if err != nil {
			return err
		}

		return f.d.queue.Update(ctx, q)
	})

	h.release()
	require.Equal(t, http.StatusOK, result(t, done).code)

	// The check still records that the source VM ran.
	require.True(t, f.entry(t, f.vm2).Placement.Running)
}

// A change of the entry while the final power check waits for the source ends the request with an error: the worker
// gets no stale command, the placement is not written, no contact is recorded, no lifecycle event is sent, and its
// dispatch is given back (#405, #406).
func TestFinalPowerCheckRevalidatesTheEntry(t *testing.T) {
	tests := []struct {
		name    string
		running bool
		change  func(ctx context.Context, f *watchdogFixture, q *migration.QueueEntry) error
	}{
		{"status", true, updateEntry(func(q *migration.QueueEntry) { q.MigrationStatus = api.MIGRATIONSTATUS_ERROR })},
		{"token", true, updateEntry(func(q *migration.QueueEntry) { q.SecretToken = uuid.New() })},
		{"import stage", true, updateEntry(func(q *migration.QueueEntry) { q.ImportStage = migration.IMPORTSTAGE_BACKGROUND })},
		{"recovery claim", true, updateEntry(func(q *migration.QueueEntry) {
			q.WorkerRecoverySince = sql.NullTime{Time: time.Now().UTC(), Valid: true}
		})},
		{"pending cleared", true, updateEntry(func(q *migration.QueueEntry) { q.FinalPowerCheckPending = false })},
		{"source configuration", true, func(ctx context.Context, f *watchdogFixture, q *migration.QueueEntry) error {
			_, err := f.d.db.DB.ExecContext(ctx, "UPDATE sources SET properties = ? WHERE name = 'src'", []byte("{}"))
			return err
		}},
		{"status, source VM off", false, updateEntry(func(q *migration.QueueEntry) { q.MigrationStatus = api.MIGRATIONSTATUS_ERROR })},
		{"deleted", true, func(ctx context.Context, f *watchdogFixture, q *migration.QueueEntry) error {
			// Normal deletion is fenced. Inject loss of the row below the service.
			_, err := f.d.db.DB.ExecContext(ctx, "DELETE FROM queue WHERE id = ?", q.ID)
			return err
		}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newWatchdogFixture(t)
			close(f.d.migrationCh)
			f.pendingFinal(t, false)
			contact := f.silent(t, f.vm2, time.Second, false)
			before := f.entry(t, f.vm2)
			visit := migration.VisitOf(*before)
			events := lifecycleEvents(f)
			registry, ok := f.d.queue.(workerDispatchRegistry)
			require.True(t, ok)
			h := hangingLogin(t, tc.running)
			done, _ := f.postCommandAsync(t, f.vm2, h)
			h.waitLogin(t)

			whileLoginHangs(t, h, func(ctx context.Context) error {
				// The command was issued and counted before the check.
				count, _ := registry.DispatchesExhausted(f.vm2, visit)
				if count != 1 {
					return fmt.Errorf("dispatches during the check: %d, want 1", count)
				}

				q, err := f.d.queue.GetByInstanceUUID(ctx, f.vm2)
				if err != nil {
					return err
				}

				return tc.change(ctx, f, q)
			})

			h.release()
			r := result(t, done)
			require.Equal(t, http.StatusBadRequest, r.code)
			require.Contains(t, r.body, "changed during worker command preparation")
			require.Equal(t, contact, f.d.queueHandler.LastWorkerUpdate(f.vm2))
			require.Empty(t, events.String())
			count, exhausted := registry.DispatchesExhausted(f.vm2, visit)
			require.Zero(t, count)
			require.False(t, exhausted)
			if tc.name != "deleted" {
				require.Equal(t, before.Placement, f.entry(t, f.vm2).Placement)
			}
		})
	}
}

// updateEntry returns an entry change that writes the result of change.
func updateEntry(change func(q *migration.QueueEntry)) func(ctx context.Context, f *watchdogFixture, q *migration.QueueEntry) error {
	return func(ctx context.Context, f *watchdogFixture, q *migration.QueueEntry) error {
		change(q)
		return f.d.queue.Update(ctx, q)
	}
}

// The public delete is fenced until the poll aborts.
func TestFinalPowerCheckDeletedEntry(t *testing.T) {
	f := newWatchdogFixture(t)
	f.pendingFinal(t, false)
	ctx := t.Context()
	poll, err := f.d.queue.BeginWorkerPoll(ctx, f.vm2)
	require.NoError(t, err)
	defer poll.Abort()
	require.ErrorIs(t, f.d.queue.DeleteByUUID(ctx, f.vm2), migration.ErrEntryBusy)
	_, err = f.d.db.DB.ExecContext(ctx, "DELETE FROM queue WHERE id = ?", f.entry(t, f.vm2).ID)
	require.NoError(t, err)
	require.ErrorIs(t, poll.MergePower(ctx, true), migration.ErrOperationNotPermitted)
}

// A placement change that does not change the entry during the check is kept: the check sets Running on the placement
// that it reads again, not on the one that it read before the login. The command and its lifecycle event go out.
func TestFinalPowerCheckKeepsTheCurrentPlacement(t *testing.T) {
	f := newWatchdogFixture(t)
	close(f.d.migrationCh)
	f.pendingFinal(t, false)
	events := lifecycleEvents(f)
	h := hangingLogin(t, true)
	done, _ := f.postCommandAsync(t, f.vm2, h)
	h.waitLogin(t)

	whileLoginHangs(t, h, func(ctx context.Context) error {
		q, err := f.d.queue.GetByInstanceUUID(ctx, f.vm2)
		if err != nil {
			return err
		}

		q.Placement.TargetProject = "changed-during-the-check"
		_, err = f.d.queue.UpdatePlacementByUUID(ctx, f.vm2, q.Placement)
		return err
	})

	h.release()
	require.Equal(t, http.StatusOK, result(t, done).code)
	q := f.entry(t, f.vm2)
	require.True(t, q.Placement.Running)
	require.Equal(t, "changed-during-the-check", q.Placement.TargetProject)
	require.NotEmpty(t, events.String())
}

func TestFinalPowerCheckSurvivesRequestCancel(t *testing.T) {
	for _, tc := range []struct {
		name       string
		running    bool
		afterMerge bool
	}{
		{"during login", true, false},
		{"after merge", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newWatchdogFixture(t)
			close(f.d.migrationCh)
			f.pendingFinal(t, !tc.running)
			contact := f.silent(t, f.vm2, time.Minute, false)
			var events []api.EventLifecycle
			f.d.logHandler.AddHandler(lifecycleRecorder{mu: &sync.Mutex{}, events: &events})

			// The lifecycle read runs between MergePower and Complete.
			merged := newS5Gate()
			if tc.afterMerge {
				f.d.instance = workerUpdateInstances{InstanceService: f.d.instance, check: func(ctx context.Context) error {
					merged.block()
					return ctx.Err()
				}}
			}

			h := hangingLogin(t, tc.running)
			done, cancel := f.postCommandAsync(t, f.vm2, h)
			t.Cleanup(merged.open)
			login := h.waitLogin(t)
			if tc.afterMerge {
				h.release()
				merged.wait(t)
				cancel()
				merged.open()
			} else {
				cancel()
				require.NoError(t, login.Err())
				h.release()
			}

			r := result(t, done)
			require.Equal(t, http.StatusOK, r.code)
			var first struct {
				Metadata api.WorkerCommand `json:"metadata"`
			}

			require.NoError(t, json.Unmarshal([]byte(r.body), &first))
			require.Equal(t, api.WORKERCOMMAND_FINALIZE_IMPORT, first.Metadata.Command)
			require.NotEmpty(t, first.Metadata.ExecutionID)
			q := f.entry(t, f.vm2)
			require.False(t, q.FinalPowerCheckPending)
			require.Equal(t, tc.running, q.Placement.Running)
			require.True(t, f.d.queueHandler.LastWorkerUpdate(f.vm2).After(contact))
			f.checkDispatches(t, f.vm2, 1, false)
			require.Zero(t, f.d.owners.Len())

			require.Len(t, events, 1)
			var details struct {
				Placement api.Placement `json:"placement"`
			}

			require.NoError(t, json.Unmarshal(events[0].Metadata, &details))
			require.Equal(t, tc.running, details.Placement.Running)

			next := f.pollWorkerCommand(t)
			require.Equal(t, api.WORKERCOMMAND_FINALIZE_IMPORT, next.Command)
			require.NotEqual(t, first.Metadata.ExecutionID, next.ExecutionID)
			require.Empty(t, h.entered)
		})
	}
}

func TestFinalPowerRefusalSurvivesRequestCancel(t *testing.T) {
	f := newCutover(t, migration.IMPORTSTAGE_FINAL)
	h := hangingLogin(t, false)
	h.err = refusedLogin()
	done, cancel := f.postCommandAsync(t, f.vm2, h)
	login := h.waitLogin(t)
	cancel()
	require.NoError(t, login.Err())
	h.release()

	require.Equal(t, http.StatusInternalServerError, result(t, done).code)
	require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_AUTH_ERROR, storedSource(t, f).GetExternalConnectivityStatus())
	require.True(t, f.entry(t, f.vm2).FinalPowerCheckPending)
	require.Zero(t, f.d.queueHandler.LastWorkerUpdate(f.vm2))
	f.checkDispatches(t, f.vm2, 0, false)
	held466(t, f, h1)
	require.Empty(t, h.entered)
}

func TestFinalPowerLoginDeferred(t *testing.T) {
	f := newWatchdogFixture(t)
	close(f.d.migrationCh)
	f.pendingFinal(t, false)
	f.setEntry(t, f.vm1, api.MIGRATIONSTATUS_FINAL_IMPORT, migration.IMPORTSTAGE_FINAL, true)
	q := f.entry(t, f.vm1)
	q.FinalPowerCheckPending = true
	q.ChargedHost, q.ChargedSessions = "original", 2
	require.NoError(t, f.d.queue.Update(t.Context(), q))

	now := time.Date(2026, 12, 15, 10, 0, 0, 0, time.FixedZone("UTC-5", -5*60*60))
	usePowerLoginClock(t, &now)
	f.sourceErr = &source.LoginError{Err: context.DeadlineExceeded}
	code, cmd := f.postCommand(t, f.vm2)
	require.Equal(t, http.StatusInternalServerError, code)
	require.Empty(t, cmd.ExecutionID)
	require.Equal(t, 1, f.sourceConnects)
	f.sourceErr = nil

	now = now.Add(time.Minute)
	for _, id := range []uuid.UUID{f.vm1, f.vm2} {
		// The deferred check is a daemon-side failure: the polling worker keeps its contact (#469).
		contact := f.silent(t, id, time.Second, false)
		rec := httptest.NewRecorder()
		require.NoError(t, workerCommandPost(f.d, newWorkerCommandRequest(t.Context(), id)).Render(rec))
		require.Equal(t, http.StatusServiceUnavailable, rec.Code)
		var resp struct {
			Error string `json:"error"`
		}

		require.NoError(t, json.NewDecoder(rec.Body).Decode(&resp))
		require.Equal(t, `Final power check deferred: the outcome of the last VMware login to source "src" is unknown; the next login is allowed after 2026-12-15T15:02:00Z`, resp.Error)
		require.Equal(t, 1, f.sourceConnects)
		require.True(t, f.entry(t, id).FinalPowerCheckPending)
		require.Equal(t, migration.PowerCheckWaitMessage, f.entry(t, id).MigrationStatusMessage)
		require.True(t, f.d.queueHandler.LastWorkerUpdate(id).After(contact))
		require.False(t, f.d.queueHandler.HeartbeatSeen(id))
		f.checkDispatches(t, id, 0, false)
	}

	require.Zero(t, f.d.owners.Len())
	require.Equal(t, q.ChargedHost, f.entry(t, f.vm1).ChargedHost)
	require.Equal(t, q.ChargedSessions, f.entry(t, f.vm1).ChargedSessions)
	require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_OK, storedSource(t, f).GetExternalConnectivityStatus())

	now = now.Add(time.Minute)
	require.Equal(t, api.WORKERCOMMAND_FINALIZE_IMPORT, f.pollWorkerCommand(t).Command)
	require.False(t, f.entry(t, f.vm2).FinalPowerCheckPending)
	require.Equal(t, 2, f.sourceConnects)
}

func TestPowerLoginWaitAllowsOtherCommands(t *testing.T) {
	f := newWatchdogFixture(t)
	close(f.d.migrationCh)
	now := time.Unix(1000, 0)
	usePowerLoginClock(t, &now)
	key := powerLoginKeyOf(storedSource(t, f))
	f.d.powerLogins.observe(key, 0, f.vm1, &source.LoginError{Err: context.DeadlineExceeded})

	cmd := f.pollWorkerCommand(t)
	require.Equal(t, api.WORKERCOMMAND_IMPORT_DISKS, cmd.Command)
	f.allowed(t, f.entry(t, f.vm2).SecretToken, cmd.ExecutionID)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_FINAL_IMPORT, migration.IMPORTSTAGE_FINAL, true)
	require.Equal(t, api.WORKERCOMMAND_FINALIZE_IMPORT, f.pollWorkerCommand(t).Command)
	require.Zero(t, f.sourceConnects)
}

func TestFinalPowerCheckShutdownAndDeadline(t *testing.T) {
	t.Run("read deadline", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := newWatchdogFixture(t)
			t.Cleanup(func() { require.NoError(t, f.d.db.Close()) })
			close(f.d.migrationCh)
			f.pendingFinal(t, true)
			h := hangingLogin(t, false)
			start := time.Now()
			f.d.source = workerUpdateSources{SourceService: f.d.source, check: func(ctx context.Context) error {
				deadline, ok := ctx.Deadline()
				require.True(t, ok)
				require.Equal(t, 90*time.Second, deadline.Sub(start))
				return nil
			}}

			code, _ := f.postCommand(t, f.vm2)
			require.Equal(t, http.StatusInternalServerError, code)
			require.Equal(t, 90*time.Second, time.Since(start))
			require.ErrorIs(t, h.waitLogin(t).Err(), context.DeadlineExceeded)
			require.True(t, f.entry(t, f.vm2).FinalPowerCheckPending)
			f.checkDispatches(t, f.vm2, 0, false)
			require.Zero(t, f.d.owners.Len())
		})
	})

	t.Run("shutdown", func(t *testing.T) {
		f := newWatchdogFixture(t)
		close(f.d.migrationCh)
		f.pendingFinal(t, true)
		h := hangingLogin(t, false)
		done, _ := f.postCommandAsync(t, f.vm2, h)
		login := h.waitLogin(t)
		f.d.ShutdownCancel()
		require.Equal(t, http.StatusInternalServerError, result(t, done).code)
		require.ErrorIs(t, login.Err(), context.Canceled)
		require.True(t, f.entry(t, f.vm2).FinalPowerCheckPending)
		f.checkDispatches(t, f.vm2, 0, false)
		require.Zero(t, f.d.owners.Len())

		ctx, cancel := f.d.finalPowerCheckContext(t.Context())
		defer cancel()
		require.ErrorIs(t, ctx.Err(), context.Canceled)
	})

	t.Run("publication deadline without shutdown context", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := newWatchdogFixture(t)
			t.Cleanup(func() { require.NoError(t, f.d.db.Close()) })
			close(f.d.migrationCh)
			f.d.ShutdownCtx = nil
			f.pendingFinal(t, true)
			token := f.entry(t, f.vm2).SecretToken
			parent, cancel := context.WithTimeout(migration.WithWorkerAttempt(t.Context(), token), time.Second)
			defer cancel()

			f.d.instance = workerUpdateInstances{InstanceService: f.d.instance, check: func(ctx context.Context) error {
				attempt, ok := migration.WorkerAttemptOf(ctx)
				require.True(t, ok)
				require.Equal(t, token, attempt)
				deadline, ok := ctx.Deadline()
				require.True(t, ok)
				require.Equal(t, 2*time.Minute, time.Until(deadline))
				return nil
			}}

			// Let the outer deadline pass just before Complete.
			queue := f.d.queue
			f.d.queue = fenceQueue{queue, func() { time.Sleep(2*time.Minute + time.Second) }}
			rec := httptest.NewRecorder()
			require.NoError(t, workerCommandPost(f.d, newWorkerCommandRequest(parent, f.vm2)).Render(rec))
			f.d.queue = queue
			require.Equal(t, http.StatusInternalServerError, rec.Code)
			require.Contains(t, rec.Body.String(), context.DeadlineExceeded.Error())
			require.True(t, f.entry(t, f.vm2).FinalPowerCheckPending)
			f.checkDispatches(t, f.vm2, 0, false)
			require.Zero(t, f.d.owners.Len())
		})
	})
}

func newCutover(t *testing.T, stage migration.ImportStage) *watchdogFixture {
	t.Helper()
	f := newWatchdogFixture(t)
	close(f.d.migrationCh)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_IDLE, stage, true)
	f.hostRead(t, f.vm2, 0)
	return f
}

func failedCutover(t *testing.T) *watchdogFixture {
	t.Helper()
	f := newCutover(t, migration.IMPORTSTAGE_FINAL)
	f.sourceErr = errors.New("offline")
	code, cmd := f.postCommand(t, f.vm2)
	require.Equal(t, http.StatusInternalServerError, code)
	require.Empty(t, cmd.ExecutionID)
	q := f.entry(t, f.vm2)
	require.Equal(t, api.MIGRATIONSTATUS_FINAL_IMPORT, q.MigrationStatus)
	require.True(t, q.FinalPowerCheckPending)
	require.Equal(t, migration.PowerCheckWaitMessage, q.MigrationStatusMessage)
	require.True(t, q.Placement.Running)
	require.Zero(t, f.d.owners.Len())
	f.sourceErr = nil
	return f
}

func TestFinalPowerTransitions(t *testing.T) {
	for _, stage := range []migration.ImportStage{migration.IMPORTSTAGE_FINAL, migration.IMPORTSTAGE_BACKGROUND} {
		t.Run(string(stage), func(t *testing.T) {
			f := newCutover(t, stage)
			require.Equal(t, api.WORKERCOMMAND_FINALIZE_IMPORT, f.pollWorkerCommand(t).Command)
			q := f.entry(t, f.vm2)
			require.False(t, q.Placement.Running)
			require.False(t, q.FinalPowerCheckPending)
			require.Equal(t, 1, f.sourceConnects)
			require.Equal(t, 1, f.sourceDisconnects)
		})
	}

	for _, reopen := range []bool{false, true} {
		t.Run(fmt.Sprintf("retry/reopen=%t", reopen), func(t *testing.T) {
			f := failedCutover(t)
			if reopen {
				f.reopenFailureDB(t)
			}

			require.True(t, f.entry(t, f.vm2).FinalPowerCheckPending)
			f.sourceOn = true
			first := f.pollWorkerCommand(t)
			require.False(t, f.entry(t, f.vm2).FinalPowerCheckPending)
			f.sourceOn = false
			require.NotEqual(t, first.ExecutionID, f.pollWorkerCommand(t).ExecutionID)
			require.True(t, f.entry(t, f.vm2).Placement.Running)
			require.Equal(t, 2, f.sourceConnects)
			require.Equal(t, 1, f.sourceDisconnects)
		})
	}

	t.Run("equal override", func(t *testing.T) {
		f := failedCutover(t)
		require.NoError(t, f.d.instance.UpdateOverride(t.Context(), f.vm2, api.InstanceOverride{StartedAfterMigration: true}))
		require.False(t, f.entry(t, f.vm2).FinalPowerCheckPending)
		require.Equal(t, string(api.MIGRATIONSTATUS_FINAL_IMPORT), f.entry(t, f.vm2).MigrationStatusMessage)
		f.pollWorkerCommand(t)
		require.Equal(t, 1, f.sourceConnects)
	})

	t.Run("override at dispatch", func(t *testing.T) {
		f := failedCutover(t)
		d, id, ctx := f.d, f.vm2, t.Context()
		// Store the override without resolving the pending check through UpdateOverride.
		inst, err := d.instance.GetByUUID(ctx, id)
		require.NoError(t, err)
		inst.Overrides.StoppedAfterMigration = true
		require.NoError(t, d.instance.Update(ctx, inst, true))
		require.True(t, f.entry(t, id).FinalPowerCheckPending)

		require.Equal(t, api.WORKERCOMMAND_FINALIZE_IMPORT, f.pollWorkerCommand(t).Command)
		q := f.entry(t, id)
		require.False(t, q.FinalPowerCheckPending)
		require.False(t, q.Placement.Running)
		require.Equal(t, string(api.MIGRATIONSTATUS_FINAL_IMPORT), q.MigrationStatusMessage)
		require.Equal(t, 1, f.sourceConnects)
	})

	t.Run("host wait and override at admission", func(t *testing.T) {
		f := newCutover(t, migration.IMPORTSTAGE_FINAL)
		f.hostRead(t, f.vm2, time.Hour)
		code, cmd := f.postCommand(t, f.vm2)
		require.Equal(t, http.StatusOK, code)
		require.Equal(t, api.WORKERCOMMAND_IDLE, cmd.Command)
		require.Empty(t, cmd.ExecutionID)
		require.False(t, f.entry(t, f.vm2).FinalPowerCheckPending)
		f.hostRead(t, f.vm2, 0)
		require.NoError(t, f.d.instance.UpdateOverride(t.Context(), f.vm2, api.InstanceOverride{StoppedAfterMigration: true}))
		_, err := f.d.db.DB.ExecContext(t.Context(), "CREATE TEMP TRIGGER no_pending BEFORE UPDATE ON queue WHEN NEW.final_power_check_pending BEGIN SELECT RAISE(ABORT, 'override'); END")
		require.NoError(t, err)
		require.Equal(t, api.WORKERCOMMAND_FINALIZE_IMPORT, f.pollWorkerCommand(t).Command)
		require.False(t, f.entry(t, f.vm2).Placement.Running)
		require.Zero(t, f.sourceConnects)
	})
}

// postFinalReport posts a worker report for vm2. The caller can bound the request with whileLoginHangs.
func (f *watchdogFixture) postFinalReport(ctx context.Context, token uuid.UUID, report api.WorkerResponse) (int, error) {
	body, err := json.Marshal(report)
	if err != nil {
		return 0, err
	}

	ctx = migration.WithWorkerAttempt(ctx, token)
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/:update", bytes.NewReader(body))
	req.SetPathValue("uuid", f.vm2.String())
	w := httptest.NewRecorder()
	err = workerUpdatePost(f.d, req).Render(w)
	return w.Code, err
}

func TestFinalSuccessDuringPowerCheck(t *testing.T) {
	f := newCutover(t, migration.IMPORTSTAGE_FINAL)
	token := f.entry(t, f.vm2).SecretToken
	h := hangingLogin(t, false)
	done, _ := f.postCommandAsync(t, f.vm2, h)
	h.waitLogin(t)

	var code int
	whileLoginHangs(t, h, func(ctx context.Context) error {
		var err error
		code, err = f.postFinalReport(ctx, token, api.WorkerResponse{Status: api.WORKERRESPONSE_SUCCESS})
		return err
	})

	require.Equal(t, http.StatusBadRequest, code)
	require.True(t, f.entry(t, f.vm2).FinalPowerCheckPending)
	require.Empty(t, done)
	h.release()
	r := result(t, done)
	require.Equal(t, http.StatusOK, r.code)
	var resp struct {
		Metadata api.WorkerCommand `json:"metadata"`
	}

	require.NoError(t, json.Unmarshal([]byte(r.body), &resp))
	require.Equal(t, api.WORKERCOMMAND_FINALIZE_IMPORT, resp.Metadata.Command)
	require.NotEmpty(t, resp.Metadata.ExecutionID)
	require.False(t, f.entry(t, f.vm2).FinalPowerCheckPending)
}

func TestFinalSuccessAfterFailedPowerCheck(t *testing.T) {
	for _, reopen := range []bool{false, true} {
		t.Run(fmt.Sprintf("reopen=%t", reopen), func(t *testing.T) {
			f := failedCutover(t)
			if reopen {
				f.reopenFailureDB(t)
			}

			before := f.entry(t, f.vm2)
			require.True(t, before.FinalPowerCheckPending)
			contact := f.silent(t, f.vm2, time.Minute, false)
			report := api.WorkerResponse{Status: api.WORKERRESPONSE_SUCCESS}
			code, err := f.postFinalReport(t.Context(), before.SecretToken, report)
			require.NoError(t, err)
			require.Equal(t, http.StatusBadRequest, code)
			require.Equal(t, before, f.entry(t, f.vm2))
			require.Equal(t, contact, f.d.queueHandler.LastWorkerUpdate(f.vm2))
			if !reopen {
				return
			}

			report.Command = api.WORKERCOMMAND_FINALIZE_IMPORT
			report.ExecutionID = uuid.NewString()
			code, err = f.postFinalReport(t.Context(), before.SecretToken, report)
			require.NoError(t, err)
			require.Equal(t, http.StatusBadRequest, code)
			require.Equal(t, before, f.entry(t, f.vm2))
			require.Equal(t, contact, f.d.queueHandler.LastWorkerUpdate(f.vm2))

			// The refused success must leave the daemon free to adopt another execution.
			report.Status = api.WORKERRESPONSE_HEARTBEAT
			report.ExecutionID = uuid.NewString()
			code, err = f.postFinalReport(t.Context(), before.SecretToken, report)
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, code)
		})
	}
}

func TestCancelAfterRefusedFinalSuccess(t *testing.T) {
	f := failedCutover(t)
	f.sourceOn = false
	q := f.entry(t, f.vm2)
	require.True(t, q.Placement.Running)
	code, err := f.postFinalReport(t.Context(), q.SecretToken, api.WorkerResponse{Status: api.WORKERRESPONSE_SUCCESS})
	require.NoError(t, err)
	require.Equal(t, http.StatusBadRequest, code)

	require.Equal(t, http.StatusOK, f.cancelMember(t, "0"))
	require.Zero(t, f.powerOns)
	q = f.entry(t, f.vm2)
	require.Equal(t, api.MIGRATIONSTATUS_CANCELED, q.MigrationStatus)
	require.Zero(t, q.Obligations&migration.RestoreOwed)
}

func TestPreparedFinalSuccess(t *testing.T) {
	for _, reopen := range []bool{false, true} {
		t.Run(fmt.Sprintf("reopen=%t", reopen), func(t *testing.T) {
			f := newCutover(t, migration.IMPORTSTAGE_FINAL)
			code, cmd := f.postCommand(t, f.vm2)
			require.Equal(t, http.StatusOK, code)
			require.Equal(t, api.WORKERCOMMAND_FINALIZE_IMPORT, cmd.Command)
			require.NotEmpty(t, cmd.ExecutionID)
			if reopen {
				f.reopenFailureDB(t)
			}

			q := f.entry(t, f.vm2)
			require.False(t, q.MigrationWindowName.Valid)
			require.False(t, q.FinalPowerCheckPending)
			contact := f.silent(t, f.vm2, time.Minute, false)
			report := api.WorkerResponse{Status: api.WORKERRESPONSE_SUCCESS, Command: cmd.Command, ExecutionID: cmd.ExecutionID}
			code, err := f.postFinalReport(t.Context(), q.SecretToken, report)
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, code)
			q = f.entry(t, f.vm2)
			require.Equal(t, api.MIGRATIONSTATUS_IDLE, q.MigrationStatus)
			require.Equal(t, migration.IMPORTSTAGE_COMPLETE, q.ImportStage)
			require.False(t, q.FinalPowerCheckPending)
			require.True(t, f.d.queueHandler.LastWorkerUpdate(f.vm2).After(contact))
		})
	}
}

func TestUnpreparedExitMatrix(t *testing.T) {
	for _, exit := range []string{"cancel", "reset", "deadline", "refused", "watchdog", "failed"} {
		t.Run(exit, func(t *testing.T) {
			f := failedCutover(t)
			id, ctx := f.vm2, t.Context()
			switch exit {
			case "cancel":
				require.Equal(t, http.StatusOK, f.cancelMember(t, "0"))
				q := f.entry(t, id)
				require.Equal(t, api.MIGRATIONSTATUS_CANCELED, q.MigrationStatus)
				require.Empty(t, q.MigrationStatusMessage)
				require.False(t, q.FinalPowerCheckPending)
				require.Zero(t, q.Obligations)
			case "deadline", "refused":
				f.expiredFinalImport(t, true)
				if exit == "refused" {
					f.vm.owner = uuid.NewString()
				}

				require.NoError(t, f.d.finalizeCompleteInstances(ctx))
				q := f.entry(t, id)
				require.False(t, q.FinalPowerCheckPending)
				require.True(t, q.FinalRestoreSuppressed)
				if exit == "deadline" {
					require.Equal(t, api.MIGRATIONSTATUS_IDLE, q.MigrationStatus)
					_, err := f.d.db.DB.ExecContext(ctx, "DELETE FROM migration_windows WHERE name = 'night'")
					require.NoError(t, err)
					f.hostRead(t, id, time.Hour)
					code, cmd := f.postCommand(t, id)
					require.Equal(t, http.StatusOK, code)
					require.Equal(t, api.WORKERCOMMAND_IDLE, cmd.Command)
					require.True(t, f.entry(t, id).FinalRestoreSuppressed)
					f.hostRead(t, id, 0)
					require.Equal(t, api.WORKERCOMMAND_FINALIZE_IMPORT, f.pollWorkerCommand(t).Command)
					require.False(t, f.entry(t, id).FinalRestoreSuppressed)
					require.Equal(t, 2, f.sourceConnects)
					require.Zero(t, f.powerOns)
					return
				}

				require.Equal(t, api.MIGRATIONSTATUS_ERROR, q.MigrationStatus)
			case "watchdog":
				f.silent(t, id, 6*time.Minute, true)
				f.pass(t)
				require.Equal(t, 1, restarts(f))
				require.True(t, f.entry(t, id).FinalPowerCheckPending)
				f.vm.execErr = errors.New("agent gone")
				f.vm.stopLeavesRunning = true
				f.silent(t, id, 16*time.Minute, true)
				f.pass(t)
				q := f.entry(t, id)
				require.True(t, q.WorkerRecoveryClaimed())
				require.True(t, q.FinalPowerCheckPending)
				f.vm.stopLeavesRunning = false
				f.pass(t)
				q = f.entry(t, id)
				require.Equal(t, api.MIGRATIONSTATUS_ERROR, q.MigrationStatus)
				require.False(t, q.WorkerRecoverySince.Valid)
				require.False(t, q.FinalPowerCheckPending)
				require.True(t, q.FinalRestoreSuppressed)
				// The stop owes no source restore: an unprepared cutover never powered the source off.
				require.NotContains(t, q.MigrationStatusMessage, "source VM")
			case "failed":
				f.reopenFailureDB(t)
				token := f.entry(t, id).SecretToken
				require.Equal(t, http.StatusOK, f.postFailure(t, token, "run", api.WORKERCOMMAND_FINALIZE_IMPORT))
				f.reopenFailureDB(t)
				q := f.entry(t, id)
				require.Equal(t, api.MIGRATIONSTATUS_ERROR, q.MigrationStatus)
				require.True(t, q.FinalRestoreSuppressed)
				require.False(t, q.FinalPowerCheckPending)
				require.Zero(t, q.Obligations)
				fallthrough
			case "reset":
				require.Equal(t, http.StatusOK, f.resetBatch(t, "1"))
				require.Equal(t, api.BATCHSTATUS_DEFINED, currentBatch(t, f.d).Status)
			}

			require.Equal(t, 1, f.sourceConnects)
			require.Zero(t, f.powerOns)
		})
	}
}

func TestS5FinalPrepConflicts(t *testing.T) {
	f := newCutover(t, migration.IMPORTSTAGE_FINAL)
	d, id := f.d, f.vm2
	admin, base := startTestDaemon(t, d, nil, []APIEndpoint{workerCommandCmd})
	tr, ok := admin.Transport.(*http.Transport)
	require.True(t, ok)
	tr = tr.Clone()
	tr.TLSClientConfig.Certificates = nil
	defer tr.CloseIdleConnections()
	client := &http.Client{Transport: tr, Timeout: 2 * finalCheckWait}
	url := base + "/internal/worker/" + id.String() + "/:command?secret=" + f.entry(t, id).SecretToken.String()
	h := hangingLogin(t, false)
	defer h.release()
	done := make(chan commandResult, 1)
	go func() {
		resp, err := client.Post(url, "application/json", nil)
		if err != nil {
			done <- commandResult{err: err}
			return
		}

		done <- commandResult{code: resp.StatusCode, err: resp.Body.Close()}
	}()

	h.waitLogin(t)
	// The HTTP admin writers still take the global write lock. Exercise their service calls directly.
	whileLoginHangs(t, h, func(ctx context.Context) error {
		q, err := d.queue.GetByInstanceUUID(ctx, id)
		if err != nil {
			return err
		}

		if !q.FinalPowerCheckPending || q.MigrationStatus != api.MIGRATIONSTATUS_FINAL_IMPORT {
			return errors.New("power check started before admission")
		}

		c, err := d.queue.BeginCancellation(ctx, id, migration.OwnerCancel)
		if c != nil {
			c.Release()
		}

		if !errors.Is(err, migration.ErrEntryBusy) {
			return fmt.Errorf("cancel got %v", err)
		}

		err = d.instance.UpdateOverride(ctx, id, api.InstanceOverride{StartedAfterMigration: true})
		if !errors.Is(err, migration.ErrEntryBusy) {
			return fmt.Errorf("override got %v", err)
		}

		reset, err := d.resets.Begin(ctx, "b1", true)
		if reset != nil {
			reset.Release()
		}

		if !errors.Is(err, migration.ErrEntryBusy) {
			return fmt.Errorf("forced reset got %v", err)
		}

		return nil
	})

	require.False(t, currentBatch(t, d).ResetSince.Valid)
	h.release()
	require.Equal(t, http.StatusOK, result(t, done).code)
	require.False(t, f.entry(t, id).Placement.Running)
	require.Zero(t, d.owners.Len())
}
