package api

import (
	"context"
	"database/sql"
	"errors"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// expiredIdleComplete moves vm2 to a finished final copy (IDLE/COMPLETE) in the migration window "night", which ended.
func (f *watchdogFixture) expiredIdleComplete(t *testing.T, running bool) {
	t.Helper()
	f.expiredFinalImport(t, running)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_COMPLETE, running)
}

// requireRewound checks that the deadline reset set vm2 back to IDLE/FINAL with no window.
func (f *watchdogFixture) requireRewound(t *testing.T) *migration.QueueEntry {
	t.Helper()
	q := f.entry(t, f.vm2)
	require.Equal(t, api.MIGRATIONSTATUS_IDLE, q.MigrationStatus)
	require.Equal(t, migration.IMPORTSTAGE_FINAL, q.ImportStage)
	require.False(t, q.MigrationWindowName.Valid)
	require.Equal(t, "Migration window ended, waiting for next migration window", q.MigrationStatusMessage)
	return q
}

// requireUntouched checks that vm2 is still a finished final copy in the window "night".
func (f *watchdogFixture) requireUntouched(t *testing.T) {
	t.Helper()
	q := f.entry(t, f.vm2)
	require.Equal(t, api.MIGRATIONSTATUS_IDLE, q.MigrationStatus)
	require.Equal(t, migration.IMPORTSTAGE_COMPLETE, q.ImportStage)
	require.Equal(t, sql.NullString{String: "night", Valid: true}, q.MigrationWindowName)
}

// A finished final copy whose window ended is rewound to IDLE/FINAL: the source VM starts again only when the migration
// powered it off, and the target and the idle worker are not touched.
func Test18IdleCompleteRewind(t *testing.T) {
	cases := []struct {
		name       string
		running    bool
		suppressed bool
		passes     int
		changed    int64
		host       string
		diverted   bool
		powerOns   int
	}{
		{name: "running source", running: true, passes: 1, changed: 17, host: "host-10", diverted: true, powerOns: 1},
		{name: "source off", running: false, passes: 3, changed: 913, host: "host-20"},
		{name: "restore suppressed", running: true, suppressed: true, passes: 2, changed: 5, host: "host-30", diverted: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newWatchdogFixture(t)
			d, ctx := f.d, t.Context()
			f.expiredIdleComplete(t, tc.running)
			q := f.entry(t, f.vm2)
			q.BackgroundPasses = tc.passes
			q.LastPassChangedBytes = sql.NullInt64{Int64: tc.changed, Valid: true}
			q.ChargedHost = tc.host
			q.ChargedSessions = tc.passes
			q.FinalGuardDiverted = tc.diverted
			q.FinalRestoreSuppressed = tc.suppressed
			require.NoError(t, d.queue.Update(ctx, q))
			before := storedEntry(t, f, f.vm2)

			require.NoError(t, d.finalizeCompleteInstances(ctx))
			got := f.requireRewound(t)

			// Only the phase, the message and the window change.
			want := before
			want.MigrationStatus = api.MIGRATIONSTATUS_IDLE
			want.ImportStage = migration.IMPORTSTAGE_FINAL
			want.MigrationStatusMessage = got.MigrationStatusMessage
			want.MigrationWindowName = sql.NullString{}
			require.Equal(t, want, *got)
			require.Equal(t, tc.powerOns, f.powerOns)
			require.Equal(t, tc.powerOns, f.sourceConnects)
			require.Zero(t, f.targetConnects)
			require.Empty(t, f.vm.execs)
			require.Zero(t, d.owners.Len())

			// A second pass changes nothing.
			require.NoError(t, d.finalizeCompleteInstances(ctx))
			require.Equal(t, got, f.entry(t, f.vm2))
			require.Equal(t, tc.powerOns, f.powerOns)
			require.Empty(t, f.vm.execs)
		})
	}
}

// Only a finished final copy whose own window ended is rewound, and only by a periodic pass.
func Test18IdleCompleteSelection(t *testing.T) {
	t.Run("live window", func(t *testing.T) {
		f := newWatchdogFixture(t)
		f.expiredIdleComplete(t, true)
		now := time.Now().UTC()

		// Another window of the batch ended: only the entry's own window decides.
		_, err := f.d.window.Create(t.Context(), migration.Window{Name: "old", Batch: "b1", Start: now.Add(time.Hour), End: now.Add(2 * time.Hour)})
		require.NoError(t, err)
		exec466(t, f.d, "UPDATE migration_windows SET start=?, end=? WHERE name='old'", now.Add(-3*time.Hour), now.Add(-2*time.Hour))
		exec466(t, f.d, "UPDATE migration_windows SET start=?, end=? WHERE name='night'", now.Add(-time.Hour), now.Add(time.Hour))
		require.NoError(t, f.d.finalizeCompleteInstances(t.Context()))
		f.requireUntouched(t)
		require.Zero(t, f.powerOns)
		require.Zero(t, f.sourceConnects)
	})

	t.Run("idle final", func(t *testing.T) {
		f := newWatchdogFixture(t)
		f.expiredFinalImport(t, true)
		f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_FINAL, true)
		require.NoError(t, f.d.finalizeCompleteInstances(t.Context()))
		q := f.entry(t, f.vm2)
		require.Equal(t, migration.IMPORTSTAGE_FINAL, q.ImportStage)
		require.Equal(t, sql.NullString{String: "night", Valid: true}, q.MigrationWindowName)
		require.Zero(t, f.powerOns)
		require.Empty(t, f.vm.execs)
	})

	t.Run("recovery claim", func(t *testing.T) {
		f := newWatchdogFixture(t)
		f.expiredIdleComplete(t, true)
		q := f.entry(t, f.vm2)
		q.WorkerRecoverySince = sql.NullTime{Time: time.Now().UTC(), Valid: true}
		require.NoError(t, f.d.queue.Update(t.Context(), q))
		require.NoError(t, f.d.finalizeCompleteInstances(t.Context()))
		f.requireUntouched(t)
		require.Zero(t, f.powerOns)
	})

	t.Run("wake run", func(t *testing.T) {
		f := newWatchdogFixture(t)
		f.expiredIdleComplete(t, true)
		require.NoError(t, f.d.finalizeInstances(t.Context(), map[uuid.UUID]bool{f.vm2: true}))
		f.requireUntouched(t)
		require.Zero(t, f.powerOns)
	})

	for _, status := range []api.BatchStatusType{api.BATCHSTATUS_RUNNING, api.BATCHSTATUS_STOPPED} {
		t.Run(string(status), func(t *testing.T) {
			f := newWatchdogFixture(t)
			f.expiredIdleComplete(t, true)
			_, err := f.d.batch.UpdateStatusByName(t.Context(), "b1", status, "")
			require.NoError(t, err)
			require.NoError(t, f.d.finalizeCompleteInstances(t.Context()))
			f.requireRewound(t)
			require.Equal(t, 1, f.powerOns)
		})
	}
}

// A refused source login holds a finished final copy, also one that needs no source restart (#466).
func Test18IdleLoginHold(t *testing.T) {
	for _, mode := range []string{"pending", "stored"} {
		for _, running := range []bool{true, false} {
			name := mode + "/running"
			if !running {
				name = mode + "/off"
			}

			t.Run(name, func(t *testing.T) {
				f := newWatchdogFixture(t)
				f.expiredIdleComplete(t, running)
				refuse466(t, f.d, mode)
				logs := captureLog(t)
				for range 2 {
					require.NoError(t, f.d.finalizeCompleteInstances(t.Context()))
					f.requireUntouched(t)
					require.Zero(t, f.sourceConnects)
					require.Zero(t, f.targetConnects)
					require.Zero(t, f.powerOns)
				}

				// The selection skips the entry: no reset starts and defers.
				require.NotContains(t, logs.String(), "migration-window reset")
			})
		}
	}

	// The rewind of an entry that needs no source restart checks the login again in its own transaction.
	t.Run("stale snapshot", func(t *testing.T) {
		f := newWatchdogFixture(t)
		d, ctx := f.d, t.Context()
		f.expiredIdleComplete(t, false)
		state, err := d.queueHandler.GetFinalizationState(ctx, api.BATCHSTATUS_RUNNING, true)
		require.NoError(t, err)
		require.Contains(t, state["b1"].QueueEntries, f.vm2)

		// The snapshot keeps the source name and type, so the check reaches the comparison with the stored source.
		snapshot := state["b1"]
		src := snapshot.Sources[f.vm2]
		require.True(t, validLoginSnapshot(snapshot.Instances[f.vm2].Source, src))
		src.Properties = []byte(`{"endpoint":"stale"}`)
		snapshot.Sources[f.vm2] = src
		owner, err := d.owners.TryAcquire(f.vm2, migration.OwnerFinalize)
		require.NoError(t, err)
		defer d.owners.Release(owner)
		logs := captureLog(t)
		err = d.resetQueueEntry(ctx, f.vm2, snapshot, owner)
		require.ErrorIs(t, err, errResetLoginDeferred)
		require.Contains(t, logs.String(), loginStale+" The migration window ended. The migration-window reset is pending.")
		f.requireUntouched(t)
		require.Zero(t, f.sourceConnects)
		require.Zero(t, f.targetConnects)
	})
}

// A failure of the final checks does not stop the deadline resets of the entries that the checks do not read. The
// expired WORKER_DONE entry stays behind the checks.
func Test18ChecksFailIndependentResets(t *testing.T) {
	entries := []struct {
		name   string
		status api.MigrationStatusType
		stage  migration.ImportStage
		execs  int
	}{
		{name: "idle complete", status: api.MIGRATIONSTATUS_IDLE, stage: migration.IMPORTSTAGE_COMPLETE},
		{name: "final import", status: api.MIGRATIONSTATUS_FINAL_IMPORT, stage: migration.IMPORTSTAGE_FINAL, execs: 2},
	}

	for _, entry := range entries {
		for _, failure := range []string{"fetch", "connect"} {
			t.Run(entry.name+"/"+failure, func(t *testing.T) {
				f := newWatchdogFixture(t)
				d, ctx := f.d, t.Context()
				f.expiredFinalImport(t, true)
				q1 := f.entry(t, f.vm1)
				q1.MigrationStatus = api.MIGRATIONSTATUS_WORKER_DONE
				q1.ImportStage = migration.IMPORTSTAGE_COMPLETE
				q1.MigrationWindowName = sql.NullString{String: "night", Valid: true}
				require.NoError(t, d.queue.Update(ctx, q1))
				f.setEntry(t, f.vm2, entry.status, entry.stage, true)

				checkErr := errors.New("source " + failure + " failed")
				var connects int
				var powered []uuid.UUID
				source.NewVMSource = func(api.Source) (source.Source, error) {
					return &source.SourceMock{
						TimeoutFunc: func() time.Duration { return time.Second },
						ConnectFunc: func(context.Context) error {
							connects++
							if failure == "connect" && connects == 1 {
								return checkErr
							}

							return nil
						},
						DisconnectFunc: func(context.Context) error { return nil },
						GetAllVMsFunc: func(context.Context, ...string) (migration.Instances, migration.Networks, migration.Warnings, error) {
							return nil, nil, nil, checkErr
						},
						PowerOnVMFunc: func(_ context.Context, id uuid.UUID) error {
							powered = append(powered, id)
							return nil
						},
					}, nil
				}

				err := d.finalizeCompleteInstances(ctx)
				require.ErrorIs(t, err, checkErr)
				require.ErrorContains(t, err, "Failed to perform final source and target checks: "+checkErr.Error())
				f.requireRewound(t)
				require.Equal(t, []uuid.UUID{f.vm2}, powered)
				require.Len(t, f.vm.execs, entry.execs)
				q := f.entry(t, f.vm1)
				require.Equal(t, api.MIGRATIONSTATUS_WORKER_DONE, q.MigrationStatus)
				require.Equal(t, sql.NullString{String: "night", Valid: true}, q.MigrationWindowName)
				require.Zero(t, f.vm.starts)
				require.Zero(t, d.owners.Len())
			})
		}
	}

	// One pass with all three kinds of expired entries: the finished copy and the final import are both reset, the
	// WORKER_DONE entry is not.
	for _, failure := range []string{"fetch", "connect"} {
		t.Run("combined/"+failure, func(t *testing.T) {
			f := newWatchdogFixture(t)
			d, ctx := f.d, t.Context()
			f.expiredIdleComplete(t, true)
			q1 := f.entry(t, f.vm1)
			q1.MigrationStatus = api.MIGRATIONSTATUS_WORKER_DONE
			q1.ImportStage = migration.IMPORTSTAGE_COMPLETE
			q1.MigrationWindowName = sql.NullString{String: "night", Valid: true}
			require.NoError(t, d.queue.Update(ctx, q1))

			// vm3 moves into the batch first: the window name resolves in the batch of the stored row.
			q3 := f.entry(t, f.vm3)
			q3.BatchName = "b1"
			require.NoError(t, d.queue.Update(ctx, q3))
			q3 = f.entry(t, f.vm3)
			q3.MigrationWindowName = sql.NullString{String: "night", Valid: true}
			require.NoError(t, d.queue.Update(ctx, q3))
			f.setEntry(t, f.vm3, api.MIGRATIONSTATUS_FINAL_IMPORT, migration.IMPORTSTAGE_FINAL, true)
			require.Equal(t, sql.NullString{String: "night", Valid: true}, f.entry(t, f.vm3).MigrationWindowName)

			checkErr := errors.New("source " + failure + " failed")
			var mu sync.Mutex
			var connects int
			var powered []uuid.UUID
			source.NewVMSource = func(api.Source) (source.Source, error) {
				return &source.SourceMock{
					TimeoutFunc: func() time.Duration { return time.Second },
					ConnectFunc: func(context.Context) error {
						mu.Lock()
						defer mu.Unlock()
						connects++
						if failure == "connect" && connects == 1 {
							return checkErr
						}

						return nil
					},
					DisconnectFunc: func(context.Context) error { return nil },
					GetAllVMsFunc: func(context.Context, ...string) (migration.Instances, migration.Networks, migration.Warnings, error) {
						return nil, nil, nil, checkErr
					},
					PowerOnVMFunc: func(_ context.Context, id uuid.UUID) error {
						mu.Lock()
						defer mu.Unlock()
						powered = append(powered, id)
						return nil
					},
				}, nil
			}

			err := d.finalizeCompleteInstances(ctx)
			require.ErrorIs(t, err, checkErr)
			f.requireRewound(t)
			q3 = f.entry(t, f.vm3)
			require.Equal(t, api.MIGRATIONSTATUS_IDLE, q3.MigrationStatus)
			require.Equal(t, migration.IMPORTSTAGE_FINAL, q3.ImportStage)
			require.False(t, q3.MigrationWindowName.Valid)
			require.ElementsMatch(t, []uuid.UUID{f.vm2, f.vm3}, powered)
			require.Len(t, f.vm.execs, 2)
			require.True(t, stopCommand(f.vm.execs[0]))
			q := f.entry(t, f.vm1)
			require.Equal(t, api.MIGRATIONSTATUS_WORKER_DONE, q.MigrationStatus)
			require.Equal(t, sql.NullString{String: "night", Valid: true}, q.MigrationWindowName)
			require.Zero(t, f.vm.starts)
			require.Zero(t, d.owners.Len())
		})
	}

	// A reset that fails does not replace the error of the checks, and does not stop the other resets.
	t.Run("reset error and post-import cleanup", func(t *testing.T) {
		f := newWatchdogFixture(t)
		d, ctx := f.d, t.Context()
		f.expiredIdleComplete(t, true)
		q1 := f.entry(t, f.vm1)
		q1.MigrationStatus = api.MIGRATIONSTATUS_WORKER_DONE
		q1.ImportStage = migration.IMPORTSTAGE_COMPLETE
		require.NoError(t, d.queue.Update(ctx, q1))

		// vm3 converts in the second batch, whose window also ended.
		_, err := d.batch.UpdateStatusByName(ctx, "b2", api.BATCHSTATUS_RUNNING, "")
		require.NoError(t, err)
		now := time.Now().UTC()
		_, err = d.window.Create(ctx, migration.Window{Name: "night2", Batch: "b2", Start: now.Add(time.Hour), End: now.Add(2 * time.Hour)})
		require.NoError(t, err)
		exec466(t, d, "UPDATE migration_windows SET start=?, end=? WHERE name='night2'", now.Add(-3*time.Hour), now.Add(-2*time.Hour))
		q3 := f.entry(t, f.vm3)
		q3.MigrationWindowName = sql.NullString{String: "night2", Valid: true}
		require.NoError(t, d.queue.Update(ctx, q3))
		f.setEntry(t, f.vm3, api.MIGRATIONSTATUS_POST_IMPORT, migration.IMPORTSTAGE_COMPLETE, false)

		checkErr := errors.New("inventory failed")
		resetErr := errors.New("power-on failed")
		source.NewVMSource = func(api.Source) (source.Source, error) {
			return &source.SourceMock{
				TimeoutFunc:    func() time.Duration { return time.Second },
				ConnectFunc:    func(context.Context) error { return nil },
				DisconnectFunc: func(context.Context) error { return nil },
				GetAllVMsFunc: func(context.Context, ...string) (migration.Instances, migration.Networks, migration.Warnings, error) {
					return nil, nil, nil, checkErr
				},
				PowerOnVMFunc: func(context.Context, uuid.UUID) error { return resetErr },
			}, nil
		}

		var cleanups int
		f.pause = func(step string) {
			if step == "cleanup" {
				cleanups++
			}
		}

		logs := captureLog(t)
		err = d.finalizeCompleteInstances(ctx)
		require.ErrorIs(t, err, checkErr)
		require.NotErrorIs(t, err, resetErr)
		require.Equal(t, 1, cleanups)
		require.Contains(t, logs.String(), "Failed to reset expired entries after final checks failed")
		f.requireUntouched(t)
		q3 = f.entry(t, f.vm3)
		require.Equal(t, api.MIGRATIONSTATUS_WAITING, q3.MigrationStatus)
		require.Equal(t, migration.IMPORTSTAGE_BACKGROUND, q3.ImportStage)
		require.False(t, q3.MigrationWindowName.Valid)
		require.Equal(t, api.MIGRATIONSTATUS_WORKER_DONE, f.entry(t, f.vm1).MigrationStatus)
		require.Zero(t, d.owners.Len())
	})
}

// With no migration windows the finalizer and the poll behave as before for a finished final copy.
func Test18WindowlessUnchanged(t *testing.T) {
	t.Run("failed checks", func(t *testing.T) {
		f := newWatchdogFixture(t)
		d, ctx := f.d, t.Context()
		f.setEntry(t, f.vm1, api.MIGRATIONSTATUS_WORKER_DONE, migration.IMPORTSTAGE_COMPLETE, true)
		f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_COMPLETE, true)
		checkErr := errors.New("inventory failed")
		var powerOns int
		source.NewVMSource = func(api.Source) (source.Source, error) {
			return &source.SourceMock{
				TimeoutFunc:    func() time.Duration { return time.Second },
				ConnectFunc:    func(context.Context) error { return nil },
				DisconnectFunc: func(context.Context) error { return nil },
				GetAllVMsFunc: func(context.Context, ...string) (migration.Instances, migration.Networks, migration.Warnings, error) {
					return nil, nil, nil, checkErr
				},
				PowerOnVMFunc: func(context.Context, uuid.UUID) error {
					powerOns++
					return nil
				},
			}, nil
		}

		before := f.entry(t, f.vm2)
		err := d.finalizeCompleteInstances(ctx)
		require.ErrorIs(t, err, checkErr)
		require.ErrorContains(t, err, "Failed to perform final source and target checks: inventory failed")
		require.Equal(t, before, f.entry(t, f.vm2))
		require.Equal(t, api.MIGRATIONSTATUS_WORKER_DONE, f.entry(t, f.vm1).MigrationStatus)
		require.Zero(t, powerOns)
		require.Zero(t, f.targetConnects)
		require.Zero(t, d.owners.Len())
	})

	t.Run("finalization state", func(t *testing.T) {
		f := newWatchdogFixture(t)
		d, ctx := f.d, t.Context()
		f.setEntry(t, f.vm1, api.MIGRATIONSTATUS_WORKER_DONE, migration.IMPORTSTAGE_COMPLETE, true)
		f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_COMPLETE, true)
		q3 := f.entry(t, f.vm3)
		q3.BatchName = "b1"
		q3.MigrationStatus = api.MIGRATIONSTATUS_FINAL_IMPORT
		q3.ImportStage = migration.IMPORTSTAGE_FINAL
		require.NoError(t, d.queue.Update(ctx, q3))
		want, err := d.queueHandler.GetMigrationState(ctx, api.BATCHSTATUS_RUNNING, api.MIGRATIONSTATUS_WORKER_DONE, api.MIGRATIONSTATUS_FINAL_IMPORT, api.MIGRATIONSTATUS_POST_IMPORT)
		require.NoError(t, err)
		require.Len(t, want["b1"].QueueEntries, 2)
		got, err := d.queueHandler.GetFinalizationState(ctx, api.BATCHSTATUS_RUNNING, true)
		require.NoError(t, err)
		require.Equal(t, want, got)
		require.NotContains(t, got["b1"].QueueEntries, f.vm2)
	})

	t.Run("poll", func(t *testing.T) {
		f := newCutover(t, migration.IMPORTSTAGE_FINAL)
		d, id, ctx := f.d, f.vm2, t.Context()
		cmd := f.pollWorkerCommand(t)
		require.Equal(t, api.WORKERCOMMAND_FINALIZE_IMPORT, cmd.Command)
		_, err := d.queue.ProcessWorkerUpdate(ctx, id, api.WorkerResponse{Command: cmd.Command, ExecutionID: cmd.ExecutionID, Status: api.WORKERRESPONSE_SUCCESS})
		require.NoError(t, err)
		require.Equal(t, migration.IMPORTSTAGE_COMPLETE, f.entry(t, id).ImportStage)
		require.NoError(t, d.finalizeCompleteInstances(ctx))
		require.Equal(t, migration.IMPORTSTAGE_COMPLETE, f.entry(t, id).ImportStage)
		code, post := f.postCommand(t, id)
		require.Equal(t, http.StatusOK, code)
		require.Equal(t, api.WORKERCOMMAND_POST_IMPORT, post.Command)
		require.False(t, f.entry(t, id).MigrationWindowName.Valid)
	})
}

// finishedInNight runs a real final copy of vm2 in the window "night", ends "night" when ended is true, and lets the
// window "morning" begin.
func (f *watchdogFixture) finishedInNight(t *testing.T, ended bool) {
	t.Helper()
	d, id, ctx := f.d, f.vm2, t.Context()
	f.expiredFinalImport(t, true)
	now := time.Now().UTC()
	exec466(t, d, "UPDATE migration_windows SET start=?, end=? WHERE name='night'", now.Add(-time.Hour), now.Add(time.Hour))
	cmd := f.pollWorkerCommand(t)
	_, err := d.queue.ProcessWorkerUpdate(ctx, id, api.WorkerResponse{Command: cmd.Command, ExecutionID: cmd.ExecutionID, Status: api.WORKERRESPONSE_SUCCESS})
	require.NoError(t, err)
	f.requireUntouched(t)

	_, err = d.window.Create(ctx, migration.Window{Name: "morning", Batch: "b1", Start: now.Add(time.Hour), End: now.Add(3 * time.Hour)})
	require.NoError(t, err)
	exec466(t, d, "UPDATE migration_windows SET start=? WHERE name='morning'", now.Add(-time.Minute))
	if ended {
		exec466(t, d, "UPDATE migration_windows SET end=? WHERE name='night'", now.Add(-time.Minute))
	}
}

// A finished final copy whose own window ended is not converted in another window that has begun: it waits for its
// deadline reset, and then starts a new final copy.
func Test18ExpiredAssignmentPoll(t *testing.T) {
	t.Run("ended", func(t *testing.T) {
		f := newCutover(t, migration.IMPORTSTAGE_FINAL)
		d, id, ctx := f.d, f.vm2, t.Context()
		f.finishedInNight(t, true)
		code, cmd := f.postCommand(t, id)
		require.Equal(t, http.StatusOK, code)
		require.Equal(t, api.WORKERCOMMAND_IDLE, cmd.Command)
		require.Empty(t, cmd.ExecutionID)
		f.requireUntouched(t)
		require.Equal(t, hw, f.entry(t, id).MigrationStatusMessage)

		require.NoError(t, d.finalizeCompleteInstances(ctx))
		f.requireRewound(t)
		code, cmd = f.postCommand(t, id)
		require.Equal(t, http.StatusOK, code)
		require.Equal(t, api.WORKERCOMMAND_FINALIZE_IMPORT, cmd.Command)
		require.Equal(t, sql.NullString{String: "morning", Valid: true}, f.entry(t, id).MigrationWindowName)
	})

	t.Run("live", func(t *testing.T) {
		f := newCutover(t, migration.IMPORTSTAGE_FINAL)
		f.finishedInNight(t, false)
		code, cmd := f.postCommand(t, f.vm2)
		require.Equal(t, http.StatusOK, code)
		require.Equal(t, api.WORKERCOMMAND_POST_IMPORT, cmd.Command)
		require.Equal(t, sql.NullString{String: "night", Valid: true}, f.entry(t, f.vm2).MigrationWindowName)
	})

	// The guard holds only a finished final copy: an entry that waits for its final copy with an ended assignment (for
	// example after a diverted final import) starts it in the window that has begun.
	t.Run("final stage", func(t *testing.T) {
		f := newCutover(t, migration.IMPORTSTAGE_FINAL)
		d, ctx := f.d, t.Context()
		f.expiredFinalImport(t, true)
		now := time.Now().UTC()
		_, err := d.window.Create(ctx, migration.Window{Name: "morning", Batch: "b1", Start: now.Add(time.Hour), End: now.Add(3 * time.Hour)})
		require.NoError(t, err)
		exec466(t, d, "UPDATE migration_windows SET start=? WHERE name='morning'", now.Add(-time.Minute))
		f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_FINAL, true)
		require.Equal(t, sql.NullString{String: "night", Valid: true}, f.entry(t, f.vm2).MigrationWindowName)
		code, cmd := f.postCommand(t, f.vm2)
		require.Equal(t, http.StatusOK, code)
		require.Equal(t, api.WORKERCOMMAND_FINALIZE_IMPORT, cmd.Command)
		require.Equal(t, sql.NullString{String: "morning", Valid: true}, f.entry(t, f.vm2).MigrationWindowName)
	})

	// An assignment that the batch does not hold does not hold the entry: the poll selects a window as before.
	t.Run("missing", func(t *testing.T) {
		f := newCutover(t, migration.IMPORTSTAGE_FINAL)
		d, ctx := f.d, t.Context()
		f.finishedInNight(t, true)
		now := time.Now().UTC()
		_, err := d.window.Create(ctx, migration.Window{Name: "elsewhere", Batch: "b2", Start: now.Add(time.Hour), End: now.Add(2 * time.Hour)})
		require.NoError(t, err)
		exec466(t, d, `UPDATE queue SET migration_window_id = (SELECT id FROM migration_windows WHERE name = 'elsewhere')
			WHERE migration_window_id = (SELECT id FROM migration_windows WHERE name = 'night')`)
		require.Equal(t, sql.NullString{String: "elsewhere", Valid: true}, f.entry(t, f.vm2).MigrationWindowName)
		code, cmd := f.postCommand(t, f.vm2)
		require.Equal(t, http.StatusOK, code)
		require.Equal(t, api.WORKERCOMMAND_POST_IMPORT, cmd.Command)
		require.Equal(t, sql.NullString{String: "morning", Valid: true}, f.entry(t, f.vm2).MigrationWindowName)
	})
}

// A rewind write that fails after the source restart leaves the finished copy in its ended window: the poll still holds
// it, and the next pass repeats the reset.
func Test18RewindWriteFailure(t *testing.T) {
	f := newCutover(t, migration.IMPORTSTAGE_FINAL)
	d, id, ctx := f.d, f.vm2, t.Context()
	f.finishedInNight(t, true)
	exec466(t, d, `CREATE TRIGGER block18 BEFORE UPDATE ON queue
		WHEN NEW.import_stage <> OLD.import_stage
		BEGIN SELECT RAISE(ABORT, 'blocked rewind'); END`)
	require.NoError(t, d.finalizeCompleteInstances(ctx))
	f.requireUntouched(t)
	require.Equal(t, 1, f.powerOns)
	require.Zero(t, d.owners.Len())

	code, cmd := f.postCommand(t, id)
	require.Equal(t, http.StatusOK, code)
	require.Equal(t, api.WORKERCOMMAND_IDLE, cmd.Command)
	f.requireUntouched(t)

	exec466(t, d, "DROP TRIGGER block18")
	require.NoError(t, d.finalizeCompleteInstances(ctx))
	f.requireRewound(t)
	require.Equal(t, 2, f.powerOns)
	code, cmd = f.postCommand(t, id)
	require.Equal(t, http.StatusOK, code)
	require.Equal(t, api.WORKERCOMMAND_FINALIZE_IMPORT, cmd.Command)
}

// The finalization state adds a finished final copy only when its own assigned window ended.
func Test18FinalizationState(t *testing.T) {
	cases := []struct {
		name    string
		window  string
		stage   migration.ImportStage
		claimed bool
		reset   bool
		want    bool
	}{
		{name: "own window ended", window: "night", stage: migration.IMPORTSTAGE_COMPLETE, want: true},
		{name: "own window live", window: "day", stage: migration.IMPORTSTAGE_COMPLETE},
		{name: "no window", stage: migration.IMPORTSTAGE_COMPLETE},
		{name: "idle final", window: "night", stage: migration.IMPORTSTAGE_FINAL},
		{name: "claimed", window: "night", stage: migration.IMPORTSTAGE_COMPLETE, claimed: true},
		{name: "batch reset", window: "night", stage: migration.IMPORTSTAGE_COMPLETE, reset: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newWatchdogFixture(t)
			d, ctx := f.d, t.Context()
			f.expiredIdleComplete(t, true)
			now := time.Now().UTC()
			_, err := d.window.Create(ctx, migration.Window{Name: "day", Batch: "b1", Start: now.Add(time.Hour), End: now.Add(2 * time.Hour)})
			require.NoError(t, err)
			q := f.entry(t, f.vm2)
			q.MigrationWindowName = sql.NullString{String: tc.window, Valid: tc.window != ""}
			q.ImportStage = tc.stage
			if tc.claimed {
				q.WorkerRecoverySince = sql.NullTime{Time: now, Valid: true}
			}

			require.NoError(t, d.queue.Update(ctx, q))
			if tc.reset {
				exec466(t, d, "UPDATE batches SET reset_since=? WHERE name='b1'", now)
			}

			state, err := d.queueHandler.GetFinalizationState(ctx, api.BATCHSTATUS_RUNNING, true)
			require.NoError(t, err)
			_, found := state["b1"].QueueEntries[f.vm2]
			require.Equal(t, tc.want, found)
			if tc.want {
				require.Contains(t, state["b1"].Instances, f.vm2)
				require.Contains(t, state["b1"].Sources, f.vm2)
				require.Contains(t, state["b1"].Targets, f.vm2)
			}

			state, err = d.queueHandler.GetFinalizationState(ctx, api.BATCHSTATUS_RUNNING, false)
			require.NoError(t, err)
			require.NotContains(t, state["b1"].QueueEntries, f.vm2)

			// The other callers of the handler never get the finished copy.
			ordinary, err := d.queueHandler.GetMigrationState(ctx, api.BATCHSTATUS_RUNNING, api.MIGRATIONSTATUS_WAITING)
			require.NoError(t, err)
			require.NotContains(t, ordinary["b1"].QueueEntries, f.vm2)
		})
	}
}
