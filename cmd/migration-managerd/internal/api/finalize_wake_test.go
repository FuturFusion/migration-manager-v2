package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/shared/api"
)

func TestPostImportWakeLoop(t *testing.T) {
	ticks := make(chan time.Time)
	var afters atomic.Int32
	after := func(time.Duration) <-chan time.Time {
		afters.Add(1)
		return ticks
	}

	calls := make(chan map[uuid.UUID]bool)
	release := make(chan struct{})
	run := func(_ context.Context, only map[uuid.UUID]bool) error {
		calls <- only
		<-release
		return nil
	}

	next := func() map[uuid.UUID]bool {
		t.Helper()
		select {
		case only := <-calls:
			return only
		case <-time.After(5 * time.Second):
			t.Fatal("No finalizer run")
			return nil
		}
	}

	wake := &finalizeWake{pending: map[uuid.UUID]bool{}, ch: make(chan struct{}, 1)}
	notify := func(ids ...uuid.UUID) {
		t.Helper()
		sent := make(chan struct{})
		go func() {
			for _, id := range ids {
				wake.notify(id)
			}

			close(sent)
		}()

		select {
		case <-sent:
		case <-time.After(5 * time.Second):
			t.Fatal("A wake blocked")
		}
	}

	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan struct{})
	go func() {
		runPostImportTask(ctx, time.Hour, after, wake, run)
		close(stopped)
	}()

	a, b, c := uuid.New(), uuid.New(), uuid.New()

	// The first run covers all entries; wakes during it coalesce and none is lost.
	require.Nil(t, next())
	notify(a, b, a)
	release <- struct{}{}
	require.Equal(t, map[uuid.UUID]bool{a: true, b: true}, next())
	release <- struct{}{}

	// A later wake runs only its entry and does not restart the wait for the full run.
	notify(c)
	require.Equal(t, map[uuid.UUID]bool{c: true}, next())
	release <- struct{}{}
	require.EqualValues(t, 1, afters.Load())

	// Without a wake only the tick starts a run, and it covers all entries.
	select {
	case only := <-calls:
		t.Fatalf("Unexpected run for %v", only)
	case <-time.After(100 * time.Millisecond):
	}

	ticks <- time.Now()
	require.Nil(t, next())
	release <- struct{}{}

	cancel()
	<-stopped
	require.EqualValues(t, 2, afters.Load())
}

func TestFinalizeWakeChecksOnlyNotifiedEntries(t *testing.T) {
	f := newWatchdogFixture(t)
	f.setEntry(t, f.vm1, api.MIGRATIONSTATUS_WORKER_DONE, migration.IMPORTSTAGE_COMPLETE, true)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_WORKER_DONE, migration.IMPORTSTAGE_COMPLETE, true)

	// The final checks read the checked VMs from their source; the read ends the run.
	errStop := errors.New("stop after the final read")
	var checked [][]string
	source.NewVMSource = func(api.Source) (source.Source, error) {
		return &source.SourceMock{
			TimeoutFunc:    func() time.Duration { return time.Second },
			ConnectFunc:    func(ctx context.Context) error { return nil },
			DisconnectFunc: func(ctx context.Context) error { return nil },
			GetAllVMsFunc: func(ctx context.Context, ids ...string) (migration.Instances, migration.Networks, migration.Warnings, error) {
				checked = append(checked, slices.Sorted(slices.Values(ids)))
				return nil, nil, nil, errStop
			},
		}, nil
	}

	// The wake run checks only the notified entry, and its span names it.
	var logs bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
	err := f.d.finalizeInstances(t.Context(), map[uuid.UUID]bool{f.vm1: true})
	slog.SetDefault(old)
	require.ErrorIs(t, err, errStop)
	require.Equal(t, [][]string{{"VirtualMachine:vm-1"}}, checked)
	require.Equal(t, []string{f.vm1.String() + ":start", f.vm1.String() + ":end:error"}, finalChecks(t, logs.String()))

	checked = nil
	require.ErrorIs(t, f.d.finalizeCompleteInstances(t.Context()), errStop)
	require.Equal(t, [][]string{{"VirtualMachine:vm-1", "VirtualMachine:vm-2"}}, checked)
}

// A failed check of a stopped or failed batch does not hold the running batches: the running batches have their own
// pass, which runs first. The stopped and the failed batches share the second pass.
func TestFinalizeChecksStoppedAndFailedBatchesApart(t *testing.T) {
	tests := []struct {
		name  string
		b1    api.BatchStatusType
		b2    api.BatchStatusType
		reads [][]string
	}{
		{name: "running and failed", b1: api.BATCHSTATUS_RUNNING, b2: api.BATCHSTATUS_ERROR, reads: [][]string{{"VirtualMachine:vm-1", "VirtualMachine:vm-2"}, {"VirtualMachine:vm-3"}}},
		{name: "stopped and failed", b1: api.BATCHSTATUS_STOPPED, b2: api.BATCHSTATUS_ERROR, reads: [][]string{{"VirtualMachine:vm-1", "VirtualMachine:vm-2", "VirtualMachine:vm-3"}}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newWatchdogFixture(t)
			for _, id := range []uuid.UUID{f.vm1, f.vm2, f.vm3} {
				f.setEntry(t, id, api.MIGRATIONSTATUS_WORKER_DONE, migration.IMPORTSTAGE_COMPLETE, true)
			}

			for name, status := range map[string]api.BatchStatusType{"b1": tc.b1, "b2": tc.b2} {
				_, err := f.d.batch.UpdateStatusByName(t.Context(), name, status, string(status))
				require.NoError(t, err)
			}

			// Every source read fails with its own error, as for a source that is down.
			var checked [][]string
			var failures []error
			source.NewVMSource = func(api.Source) (source.Source, error) {
				return &source.SourceMock{
					TimeoutFunc:    func() time.Duration { return time.Second },
					ConnectFunc:    func(ctx context.Context) error { return nil },
					DisconnectFunc: func(ctx context.Context) error { return nil },
					GetAllVMsFunc: func(ctx context.Context, ids ...string) (migration.Instances, migration.Networks, migration.Warnings, error) {
						read := slices.Sorted(slices.Values(ids))
						checked = append(checked, read)
						failure := errors.New("source is down: " + strings.Join(read, ", "))
						failures = append(failures, failure)

						return nil, nil, nil, failure
					},
				}, nil
			}

			err := f.d.finalizeCompleteInstances(t.Context())
			require.Equal(t, tc.reads, checked)
			for _, failure := range failures {
				require.ErrorIs(t, err, failure)
			}
		})
	}
}

// A stopped or failed batch still configures and starts the target of an entry after its conversion, and the batch then
// finishes.
func TestFinalizeCompleteInstancesOfABatchThatDoesNotRun(t *testing.T) {
	for _, status := range []api.BatchStatusType{api.BATCHSTATUS_STOPPED, api.BATCHSTATUS_ERROR} {
		for _, wake := range []bool{false, true} {
			t.Run(string(status)+" wake="+strconv.FormatBool(wake), func(t *testing.T) {
				f := newPostMigrationFixture(t, true, 1)
				d, id := f.d, f.inst.UUID
				w, err := d.window.Create(t.Context(), migration.Window{Name: "night", Batch: f.q.BatchName})
				require.NoError(t, err)
				_, err = d.queue.UpdateStatusByUUID(t.Context(), id, api.MIGRATIONSTATUS_WORKER_DONE, "", migration.IMPORTSTAGE_COMPLETE, &w.Name)
				require.NoError(t, err)
				_, err = d.batch.UpdateStatusByName(t.Context(), f.q.BatchName, status, string(status))
				require.NoError(t, err)
				f.set = func() error { return nil }

				var only map[uuid.UUID]bool
				if wake {
					only = map[uuid.UUID]bool{id: true}
				}

				require.NoError(t, d.finalizeInstances(t.Context(), only))
				got, err := d.queue.GetByInstanceUUID(t.Context(), id)
				require.NoError(t, err)
				require.Equal(t, api.MIGRATIONSTATUS_FINISHED, got.MigrationStatus)
				require.Equal(t, "inspect set", strings.Join(f.calls, " "))

				batch, err := d.batch.GetByName(t.Context(), f.q.BatchName)
				require.NoError(t, err)
				require.Equal(t, api.BATCHSTATUS_FINISHED, batch.Status)
			})
		}
	}
}

// A stopped batch whose instances are all queued runs again for its held entries, which stay as they are.
func TestStoppedBatchRunsAgain(t *testing.T) {
	f := newSourceHostFixture(t, api.EXTERNALCONNECTIVITYSTATUS_OK)
	ctx := t.Context()
	before, err := f.d.queue.GetAllByBatch(ctx, "b1")
	require.NoError(t, err)
	require.Len(t, before, 2)

	_, err = f.d.batch.StopBatchByName(ctx, "b1")
	require.NoError(t, err)
	_, err = f.d.batch.StartBatchByName(ctx, "b1", f.d.window, f.d.network, f.d.queue)
	require.NoError(t, err)

	batch, err := f.d.batch.GetByName(ctx, "b1")
	require.NoError(t, err)
	require.Equal(t, api.BATCHSTATUS_RUNNING, batch.Status)

	after, err := f.d.queue.GetAllByBatch(ctx, "b1")
	require.NoError(t, err)
	require.Equal(t, before, after)
}

// A source that runs again after the final import stays on, whatever the batch status: the entry stops in ERROR, with
// no power-off and no completion of the old copy (#17).
func TestFinalizeKeepsARestartedSourceOfAHeldBatchOn(t *testing.T) {
	for _, status := range []api.BatchStatusType{api.BATCHSTATUS_RUNNING, api.BATCHSTATUS_STOPPED, api.BATCHSTATUS_ERROR} {
		t.Run(string(status), func(t *testing.T) {
			f := newWatchdogFixture(t)
			f.setEntry(t, f.vm1, api.MIGRATIONSTATUS_WORKER_DONE, migration.IMPORTSTAGE_COMPLETE, true)
			_, err := f.d.batch.UpdateStatusByName(t.Context(), "b1", status, string(status))
			require.NoError(t, err)

			// The source returns the stored VM, which runs again.
			state, err := f.d.queueHandler.GetMigrationState(t.Context(), status, api.MIGRATIONSTATUS_WORKER_DONE)
			require.NoError(t, err)
			vm := state["b1"].Instances[f.vm1]
			vm.Properties.Running = true
			// A PowerOffVM call would panic: whatever the batch status, the source stays on (#17).
			source.NewVMSource = func(api.Source) (source.Source, error) {
				return &source.SourceMock{
					TimeoutFunc:    func() time.Duration { return time.Second },
					ConnectFunc:    func(ctx context.Context) error { return nil },
					DisconnectFunc: func(ctx context.Context) error { return nil },
					GetAllVMsFunc: func(ctx context.Context, ids ...string) (migration.Instances, migration.Networks, migration.Warnings, error) {
						return migration.Instances{vm}, nil, nil, nil
					},
				}, nil
			}

			require.NoError(t, f.d.finalizeCompleteInstances(t.Context()))
			entry, err := f.d.queue.GetByInstanceUUID(t.Context(), f.vm1)
			require.NoError(t, err)
			require.Equal(t, api.MIGRATIONSTATUS_ERROR, entry.MigrationStatus)
			require.Equal(t, "The source VM is running again after the final copy. Its later writes are not in the copy. The source VM was left running. Check the target state, then cancel and retry.", entry.MigrationStatusMessage)
		})
	}
}

func TestWorkerUpdateWakesTheFinalizer(t *testing.T) {
	tests := []struct {
		name    string
		status  api.MigrationStatusType
		stage   migration.ImportStage
		command api.WorkerCommandType
		resp    api.WorkerResponseType
		wake    bool
		id      string
	}{
		{name: "post-import success", status: api.MIGRATIONSTATUS_POST_IMPORT, stage: migration.IMPORTSTAGE_COMPLETE, command: api.WORKERCOMMAND_POST_IMPORT, resp: api.WORKERRESPONSE_SUCCESS, wake: true},
		{name: "post-import running", status: api.MIGRATIONSTATUS_POST_IMPORT, stage: migration.IMPORTSTAGE_COMPLETE, command: api.WORKERCOMMAND_POST_IMPORT, resp: api.WORKERRESPONSE_RUNNING, id: "exec-1"},
		{name: "final import success", status: api.MIGRATIONSTATUS_FINAL_IMPORT, stage: migration.IMPORTSTAGE_FINAL, command: api.WORKERCOMMAND_FINALIZE_IMPORT, resp: api.WORKERRESPONSE_SUCCESS},
		{name: "running after worker done", status: api.MIGRATIONSTATUS_WORKER_DONE, stage: migration.IMPORTSTAGE_COMPLETE, command: api.WORKERCOMMAND_UNKNOWN, resp: api.WORKERRESPONSE_RUNNING},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newSourceHostFixture(t, api.EXTERNALCONNECTIVITYSTATUS_OK)
			q := f.entry(t, f.vm2)
			q.MigrationStatus = tc.status
			q.ImportStage = tc.stage
			require.NoError(t, f.d.queue.Update(t.Context(), q))

			close(f.d.migrationCh)
			body, err := json.Marshal(api.WorkerResponse{Command: tc.command, Status: tc.resp, ExecutionID: tc.id})
			require.NoError(t, err)
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/internal/worker/"+f.vm2.String()+"/:update", bytes.NewReader(body))
			req.SetPathValue("uuid", f.vm2.String())
			rec := httptest.NewRecorder()
			require.NoError(t, workerUpdatePost(f.d, req).Render(rec))
			require.Equal(t, http.StatusOK, rec.Code)

			want := map[uuid.UUID]bool{}
			if tc.wake {
				want[f.vm2] = true
			}

			wake := f.d.wakeState()
			require.Len(t, wake.ch, len(want))
			require.Equal(t, want, wake.take())
		})
	}
}

func TestFinalizeReadsStoppedAndFailedBatches(t *testing.T) {
	tests := []struct {
		status api.BatchStatusType
		read   bool
	}{
		{status: api.BATCHSTATUS_RUNNING, read: true},
		{status: api.BATCHSTATUS_STOPPED, read: true},
		{status: api.BATCHSTATUS_ERROR, read: true},
		{status: api.BATCHSTATUS_DEFINED},
		{status: api.BATCHSTATUS_FINISHED},
	}

	for _, tc := range tests {
		t.Run(string(tc.status), func(t *testing.T) {
			f := newWatchdogFixture(t)
			f.setEntry(t, f.vm1, api.MIGRATIONSTATUS_WORKER_DONE, migration.IMPORTSTAGE_COMPLETE, true)
			f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_WORKER_DONE, migration.IMPORTSTAGE_COMPLETE, true)
			_, err := f.d.batch.UpdateStatusByName(t.Context(), "b1", tc.status, string(tc.status))
			require.NoError(t, err)

			// The final checks read the VMs of the selected entries; the read ends the run.
			errStop := errors.New("stop after the final read")
			var checked [][]string
			source.NewVMSource = func(api.Source) (source.Source, error) {
				return &source.SourceMock{
					TimeoutFunc:    func() time.Duration { return time.Second },
					ConnectFunc:    func(ctx context.Context) error { return nil },
					DisconnectFunc: func(ctx context.Context) error { return nil },
					GetAllVMsFunc: func(ctx context.Context, ids ...string) (migration.Instances, migration.Networks, migration.Warnings, error) {
						checked = append(checked, slices.Sorted(slices.Values(ids)))
						return nil, nil, nil, errStop
					},
				}, nil
			}

			// A stopped or failed batch still finishes its entries past the source shutdown; no other batch has such entries.
			err = f.d.finalizeInstances(t.Context(), nil)
			if !tc.read {
				require.NoError(t, err)
				require.Empty(t, checked)
				return
			}

			require.ErrorIs(t, err, errStop)
			require.Equal(t, [][]string{{"VirtualMachine:vm-1", "VirtualMachine:vm-2"}}, checked)

			// A wake run reads only the notified entry, whatever the status of its batch.
			checked = nil
			require.ErrorIs(t, f.d.finalizeInstances(t.Context(), map[uuid.UUID]bool{f.vm2: true}), errStop)
			require.Equal(t, [][]string{{"VirtualMachine:vm-2"}}, checked)
		})
	}
}

// The final checks stop every entry whose fresh source state runs, whatever the batch status, and leave a source that
// stays off to the other checks (#17).
func TestFinalChecksWithRestartedSource(t *testing.T) {
	tests := []struct {
		name          string
		status        api.BatchStatusType
		secondRunning bool
	}{
		{name: "stopped", status: api.BATCHSTATUS_STOPPED},
		{name: "failed", status: api.BATCHSTATUS_ERROR},
		{name: "both sources restarted", status: api.BATCHSTATUS_STOPPED, secondRunning: true},
		{name: "running", status: api.BATCHSTATUS_RUNNING},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			f := newWatchdogFixture(t)
			f.setEntry(t, f.vm1, api.MIGRATIONSTATUS_WORKER_DONE, migration.IMPORTSTAGE_COMPLETE, true)
			f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_WORKER_DONE, migration.IMPORTSTAGE_COMPLETE, true)
			_, err := f.d.batch.UpdateStatusByName(ctx, "b1", tc.status, string(tc.status))
			require.NoError(t, err)

			state, err := f.d.queueHandler.GetMigrationState(ctx, tc.status, api.MIGRATIONSTATUS_WORKER_DONE)
			require.NoError(t, err)

			// Both VMs were off at the last inventory check.
			instances := state["b1"].Instances
			for _, id := range []uuid.UUID{f.vm1, f.vm2} {
				require.Contains(t, instances, id)
				vm := instances[id]
				vm.Properties.Running = false
				instances[id] = vm
			}

			first, second := instances[f.vm1], instances[f.vm2]
			first.Properties.Running = true
			second.Properties.Running = tc.secondRunning

			original := source.NewVMSource
			t.Cleanup(func() { source.NewVMSource = original })

			// A PowerOffVM call would panic: whatever the batch status, a restarted source stays on (#17).
			source.NewVMSource = func(api.Source) (source.Source, error) {
				return &source.SourceMock{
					TimeoutFunc:    func() time.Duration { return time.Second },
					ConnectFunc:    func(context.Context) error { return nil },
					DisconnectFunc: func(context.Context) error { return nil },
					GetAllVMsFunc: func(context.Context, ...string) (migration.Instances, migration.Networks, migration.Warnings, error) {
						return migration.Instances{first, second}, nil, nil, nil
					},
				}, nil
			}

			require.NoError(t, f.d.finalSourceAndTargetChecks(ctx, state))

			failed, err := f.d.queueHandler.GetMigrationState(ctx, tc.status, api.MIGRATIONSTATUS_ERROR)
			require.NoError(t, err)
			require.Equal(t, api.MIGRATIONSTATUS_ERROR, failed["b1"].QueueEntries[f.vm1].MigrationStatus)

			q, err := f.d.queue.GetByInstanceUUID(ctx, f.vm2)
			require.NoError(t, err)

			// A source that stays off is not stopped by this check; the later checks of the fixture decide its outcome.
			if tc.secondRunning {
				require.Equal(t, api.MIGRATIONSTATUS_ERROR, q.MigrationStatus)
			} else {
				require.NotEqual(t, api.MIGRATIONSTATUS_ERROR, q.MigrationStatus)
			}
		})
	}
}

// finalChecks returns the final_checks events of the log as migration_id:phase or migration_id:phase:outcome.
func finalChecks(t *testing.T, log string) []string {
	t.Helper()

	var events []string
	for _, line := range strings.Split(log, "\n") {
		var event struct {
			Msg         string `json:"msg"`
			Stage       string `json:"stage"`
			Phase       string `json:"phase"`
			Outcome     string `json:"outcome"`
			MigrationID string `json:"migration_id"`
		}

		if line == "" {
			continue
		}

		require.NoError(t, json.Unmarshal([]byte(line), &event))
		if event.Msg == "migration_stage" && event.Stage == "final_checks" {
			events = append(events, strings.TrimSuffix(event.MigrationID+":"+event.Phase+":"+event.Outcome, ":"))
		}
	}

	return events
}
