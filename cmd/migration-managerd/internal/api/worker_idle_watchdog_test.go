package api

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	incusAPI "github.com/lxc/incus/v7/shared/api"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/queue"
	"github.com/FuturFusion/migration-manager/internal/target"
	"github.com/FuturFusion/migration-manager/shared/api"
)

const silence15m = "No contact from the migration worker for 15m0s. Check worker startup and network connectivity."

// Kills skipping an IDLE stage or giving it the legacy limits.
func TestIdleWorkerLimits(t *testing.T) {
	for _, stage := range []migration.ImportStage{migration.IMPORTSTAGE_BACKGROUND, migration.IMPORTSTAGE_FINAL, migration.IMPORTSTAGE_COMPLETE} {
		t.Run(string(stage), func(t *testing.T) {
			f := newWatchdogFixture(t)
			id := f.vm2
			f.setEntry(t, id, api.MIGRATIONSTATUS_IDLE, stage, false)
			start := f.silent(t, id, 0, false)
			now := start
			useClock(t, &now)
			f.pass(t)
			now = start.Add(5*time.Minute - time.Nanosecond)
			f.pass(t)
			require.Zero(t, f.targetConnects)
			now = start.Add(5 * time.Minute)
			f.pass(t)
			require.Equal(t, 1, restarts(f))
			require.Equal(t, "Restarted the migration worker: no contact from its worker for 5m0s", f.entry(t, id).MigrationStatusMessage)
			now = start.Add(15*time.Minute - time.Nanosecond)
			f.pass(t)
			require.Len(t, f.vm.execs, 1)
			require.Equal(t, api.MIGRATIONSTATUS_IDLE, f.entry(t, id).MigrationStatus)
			now = start.Add(15 * time.Minute)
			f.pass(t)
			require.Len(t, f.vm.execs, 2)
			require.True(t, stopCommand(f.vm.execs[1]))
			require.Equal(t, api.MIGRATIONSTATUS_ERROR, f.entry(t, id).MigrationStatus)
			require.Equal(t, start, f.d.queueHandler.LastWorkerUpdate(id))
			require.False(t, f.d.queueHandler.HeartbeatSeen(id))
			require.Zero(t, f.d.owners.Len())
		})
	}
}

func createIdleWorker(t *testing.T, d *Daemon, ids ...uuid.UUID) {
	t.Helper()
	ctx := t.Context()
	state, err := d.queueHandler.GetMigrationState(ctx, api.BATCHSTATUS_RUNNING, api.MIGRATIONSTATUS_WAITING)
	require.NoError(t, err)
	owners, err := d.admitCreations(ctx, state)
	require.NoError(t, err)
	defer func() {
		for _, owner := range owners {
			d.owners.Release(owner)
		}
	}()

	require.Len(t, owners, len(ids))
	for _, id := range ids {
		require.Contains(t, owners, id)
		bootAdmittedWorker(t, d, state["b1"], id)
	}
}

func bootAdmittedWorker(t *testing.T, d *Daemon, s queue.MigrationState, id uuid.UUID) {
	t.Helper()
	ctx := t.Context()
	it, err := target.NewTarget(s.Targets[id].ToAPI())
	require.NoError(t, err)
	mock, ok := it.(*target.TargetMock)
	require.True(t, ok)
	mock.CreateVMDefinitionFunc = func(inst migration.Instance, _ migration.Networks, _ migration.QueueEntry, _, _ string, _ api.MigrationNetworkPlacement) (incusAPI.InstancesPost, error) {
		var def incusAPI.InstancesPost
		def.Name = inst.GetName()
		return def, nil
	}

	mock.CreateNewVMFunc = func(context.Context, migration.Instance, incusAPI.InstancesPost, api.Placement, string) (func(context.Context) error, func(target.Target), error) {
		return func(context.Context) error { return nil }, func(target.Target) {}, nil
	}

	mock.SetupVMFunc = func(context.Context, migration.Instance, incusAPI.InstancesPost, api.Placement) error {
		return nil
	}

	mock.CheckIncusAgentFunc = func(context.Context, string) error {
		require.ErrorIs(t, d.owners.Busy(id), migration.ErrEntryBusy)
		return nil
	}

	factory := target.NewTarget
	defer func() { target.NewTarget = factory }()
	target.NewTarget = func(api.Target) (target.Target, error) { return mock, nil }
	require.NoError(t, d.createTargetVM(ctx, s.Batch, s.Instances[id], s.Targets[id], s.Sources[id], s.QueueEntries[id], nil, s.Windows, false, "worker"))
	require.Len(t, mock.CheckIncusAgentCalls(), 1)
}

// Kills releasing the host at claim time or holding it after a confirmed stop.
func TestIdleWorkerReleasesHostForecast(t *testing.T) {
	const wait = `Waiting to create the migration worker: ESXi host "host-1" of source "src" has no free NFC sessions (host_session_limit 1, worker_lookahead 0)`
	for _, mode := range []string{"confirmed", "retry"} {
		t.Run(mode, func(t *testing.T) {
			f := newAdmissionFixture(t, `, "worker_lookahead": 0`)
			d, ctx := f.d, t.Context()
			f.source(t, "src", `{"endpoint":"bar","username":"u","password":"p","host_session_limit":1}`)
			f.batch(t, "b1", time.Time{})
			a := f.vm(t, "vm-a", "src", "b1", true)
			b := f.vm(t, "vm-b", "src", "b1", true)
			q := f.entry(t, a)
			q.Placement.Running = true
			require.NoError(t, d.queue.Update(ctx, q))
			w := &watchdogFixture{sourceHostFixture: &sourceHostFixture{d: d, vm2: a}}
			w.mockWorkers(t)
			owner, err := q.OwnerID()
			require.NoError(t, err)
			w.vm.owner = owner
			refresh := func() {
				require.NoError(t, d.queue.UpdateSourceHosts(ctx, map[uuid.UUID]string{a: "host-1", b: "host-1"}, time.Now().UTC()))
			}

			waiting := func() {
				refresh()
				state, err := f.admit(t)
				require.NoError(t, err)
				require.Empty(t, state["b1"].Instances)
				f.requireStatus(t, api.MIGRATIONSTATUS_IDLE, a)
				f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, b)
				require.Equal(t, wait, f.entry(t, b).MigrationStatusMessage)
				require.Zero(t, d.owners.Len())
			}

			refresh()
			createIdleWorker(t, d, a)
			require.Zero(t, d.target.GetCachedCreations("tgt"))
			require.True(t, f.entry(t, a).Placement.Running)
			require.Equal(t, migration.IMPORTSTAGE_BACKGROUND, f.entry(t, a).ImportStage)
			start := d.queueHandler.LastWorkerUpdate(a)
			require.NotZero(t, start)
			now := start
			useClock(t, &now)
			waiting()
			now = start.Add(5 * time.Minute)
			require.NoError(t, d.checkSilentWorkers(ctx))
			require.Equal(t, 1, restarts(w))
			waiting()
			now = start.Add(15*time.Minute - time.Second)
			require.NoError(t, d.checkSilentWorkers(ctx))
			require.Len(t, w.vm.execs, 1)
			waiting()
			now = start.Add(15 * time.Minute)
			if mode == "retry" {
				w.vm.execErr = errors.New("unreachable")
				w.vm.stopLeavesRunning = true
				require.NoError(t, d.checkSilentWorkers(ctx))
				require.True(t, f.entry(t, a).WorkerRecoveryClaimed())
				require.Equal(t, 1, w.vm.stops)
				require.Equal(t, migration.IMPORTSTAGE_BACKGROUND, f.entry(t, a).ImportStage)
				waiting()
				w.vm.execErr = nil
			}

			require.NoError(t, d.checkSilentWorkers(ctx))
			q = f.entry(t, a)
			require.Equal(t, api.MIGRATIONSTATUS_ERROR, q.MigrationStatus)
			require.Equal(t, silence15m+" Stopped the migration worker", q.MigrationStatusMessage)
			require.True(t, stopCommand(w.vm.execs[len(w.vm.execs)-1]))
			require.False(t, q.WorkerRecoverySince.Valid)
			require.Zero(t, w.sourceConnects)
			require.Equal(t, start, d.queueHandler.LastWorkerUpdate(a))
			require.False(t, d.queueHandler.HeartbeatSeen(a))
			refresh()
			state, err := f.admit(t)
			require.NoError(t, err)
			require.Contains(t, state["b1"].Instances, b)
			f.requireStatus(t, api.MIGRATIONSTATUS_CREATING, b)
			require.Zero(t, d.owners.Len())
		})
	}
}

// Kills using the old contact or trusting an equal visit after a failed final admission.
func TestIdleFinalDeadlineRewind(t *testing.T) {
	for _, mode := range []string{"old contact", "same visit"} {
		t.Run(mode, func(t *testing.T) {
			f := newCutover(t, migration.IMPORTSTAGE_FINAL)
			d, id := f.d, f.vm2
			contact := f.silent(t, id, 20*time.Minute, false)
			now := contact
			useClock(t, &now)
			before := migration.VisitOf(*f.entry(t, id))
			if mode == "same visit" {
				f.pass(t)
				require.Contains(t, d.watchdogState().final, id)
				f.sourceErr = errors.New("offline")
				code, _ := f.postCommand(t, id)
				require.Equal(t, http.StatusInternalServerError, code)
				contact = d.queueHandler.LastWorkerUpdate(id)
				require.True(t, contact.After(now))
				require.True(t, f.entry(t, id).FinalPowerCheckPending)
				require.Equal(t, api.MIGRATIONSTATUS_FINAL_IMPORT, f.entry(t, id).MigrationStatus)
				f.checkDispatches(t, id, 0, false)
				f.sourceErr = nil
			}

			f.expiredFinalImport(t, mode == "same visit")
			now = contact.Add(20 * time.Minute)
			require.NoError(t, d.finalizeCompleteInstances(t.Context()))
			require.Len(t, f.vm.execs, 2)
			require.True(t, stopCommand(f.vm.execs[0]))
			require.Equal(t, []string{"systemctl", "restart", "migration-manager-worker.service"}, f.vm.execs[1])
			require.Equal(t, before, migration.VisitOf(*f.entry(t, id)))
			require.False(t, d.queueHandler.HeartbeatSeen(id))
			f.pass(t)
			require.Len(t, f.vm.execs, 2)
			require.Equal(t, now, d.watchdogState().final[id].since)
			now = now.Add(5 * time.Minute)
			f.pass(t)
			require.Equal(t, 1, restarts(f))
			now = now.Add(10 * time.Minute)
			f.pass(t)
			require.Len(t, f.vm.execs, 4)
			require.True(t, stopCommand(f.vm.execs[3]))
			require.Equal(t, api.MIGRATIONSTATUS_ERROR, f.entry(t, id).MigrationStatus)
			require.Equal(t, silence15m+" Stopped the migration worker", f.entry(t, id).MigrationStatusMessage)
			require.Equal(t, contact, d.queueHandler.LastWorkerUpdate(id))
			require.Zero(t, d.owners.Len())
		})
	}
}

// Kills inheriting a restart or observation across attempts and retaining departed visits.
func TestIdleFinalObservation(t *testing.T) {
	f := newWatchdogFixture(t)
	d, id, ctx := f.d, f.vm2, t.Context()
	f.setEntry(t, id, api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_FINAL, false)
	f.silent(t, id, time.Hour, false)
	now := time.Now().UTC()
	useClock(t, &now)
	w := d.watchdogState()
	w.recordRestart(id, now.Add(-time.Minute))
	release := f.acquire(t, migration.OwnerFinalize, id)
	f.pass(t)
	require.Empty(t, w.final)
	release()
	f.pass(t)
	require.Equal(t, now, w.final[id].since)
	now = now.Add(5 * time.Minute)
	f.pass(t)
	require.Equal(t, 1, restarts(f))

	q := f.entry(t, id)
	q.SecretToken = uuid.New()
	require.NoError(t, d.queue.Update(ctx, q))

	// One minute later no decision is due: only the immediate detection of the new visit can replace the observation.
	now = now.Add(time.Minute)
	f.pass(t)
	require.Equal(t, migration.VisitOf(*q), w.final[id].visit)
	require.Equal(t, now, w.final[id].since)
	require.NoError(t, d.queue.DeleteAllByBatch(ctx, "b1"))
	oldID := q.ID
	q.ID = 0
	created, err := d.queue.CreateEntry(ctx, *q)
	require.NoError(t, err)
	require.NotEqual(t, oldID, created.ID)
	now = now.Add(time.Minute)
	f.pass(t)
	require.Equal(t, migration.VisitOf(created), w.final[id].visit)
	require.Equal(t, now, w.final[id].since)
	require.Equal(t, 1, f.targetConnects)

	release = f.acquire(t, migration.OwnerFinalize, id)
	f.setEntry(t, id, api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_BACKGROUND, false)
	f.pass(t)
	require.Empty(t, w.final)
	release()
	f.setEntry(t, id, api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_FINAL, false)
	f.pass(t)
	require.Contains(t, w.final, id)
	q = f.entry(t, id)
	q.WorkerRecoverySince = sql.NullTime{Valid: true, Time: now}
	require.NoError(t, d.queue.Update(ctx, q))
	release = f.acquire(t, migration.OwnerCancel, id)
	f.pass(t)
	require.Empty(t, w.final)
	release()
	q.WorkerRecoverySince = sql.NullTime{}
	require.NoError(t, d.queue.Update(ctx, q))
	f.pass(t)
	require.Contains(t, w.final, id)
	require.NoError(t, d.queue.DeleteAllByBatch(ctx, "b1"))
	f.pass(t)
	require.Empty(t, w.final)
	require.Zero(t, d.owners.Len())
}

// Kills sweeping a newer observation made after the queue read.
func TestIdleFinalConcurrentSweep(t *testing.T) {
	f := newWatchdogFixture(t)
	d, id := f.d, f.vm2
	now := time.Now().UTC()
	useClock(t, &now)
	f.setEntry(t, id, api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_FINAL, false)
	f.pass(t)
	w := d.watchdogState()
	old := w.final[id]
	require.NotNil(t, old.watch)
	f.setEntry(t, id, api.MIGRATIONSTATUS_WAITING, migration.IMPORTSTAGE_BACKGROUND, false)
	f.setEntry(t, f.vm1, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, false)
	f.silent(t, f.vm1, 16*time.Minute, true)
	f.vm.onStop = func() {
		f.setEntry(t, id, api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_FINAL, false)
		d.checkWorkerSilence(t.Context(), *f.entry(t, id))
	}

	f.pass(t)
	require.NotNil(t, w.final[id].watch)
	require.Equal(t, old.since, w.final[id].since)
	require.NotSame(t, old.watch, w.final[id].watch)
	require.Zero(t, d.owners.Len())
}

// Kills validating continuity on every poll interval or keeping a revoked execution.
func TestIdleFinalContinuityWhenDue(t *testing.T) {
	f := newWatchdogFixture(t)
	id := f.vm2
	f.setEntry(t, id, api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_FINAL, false)
	start := f.silent(t, id, 0, false)
	now := start
	useClock(t, &now)
	f.pass(t)
	w := f.d.watchdogState()
	f.d.queue.RevokeWorkerExecution(id)
	now = start.Add(4 * time.Minute)
	f.pass(t)
	require.Equal(t, start, w.final[id].since)
	now = start.Add(5 * time.Minute)
	f.pass(t)
	require.Zero(t, f.targetConnects)
	require.Equal(t, now, w.final[id].since)
	now = now.Add(5 * time.Minute)
	f.pass(t)
	require.Equal(t, 1, restarts(f))
	require.Zero(t, f.d.owners.Len())
}

// Kills timing FINAL only from entry and ignoring accepted IDLE polls.
func TestIdlePollRenewsSilence(t *testing.T) {
	f := newWatchdogFixture(t)
	d, id := f.d, f.vm2
	_, err := d.batch.UpdateStatusByName(t.Context(), "b1", api.BATCHSTATUS_STOPPED, "")
	require.NoError(t, err)
	f.setEntry(t, id, api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_FINAL, false)
	now := f.silent(t, id, 20*time.Minute, false)
	useClock(t, &now)
	f.pass(t)
	now = now.Add(5 * time.Minute)
	f.pass(t)
	require.Equal(t, 1, restarts(f))
	cmd, err := issueTestCommand(t.Context(), d.queue, id)
	require.NoError(t, err)
	require.Equal(t, api.WORKERCOMMAND_IDLE, cmd.Command)
	poll := d.queueHandler.LastWorkerUpdate(id)
	require.True(t, poll.After(now))
	require.False(t, d.queueHandler.HeartbeatSeen(id))
	now = poll.Add(5*time.Minute - time.Second)
	f.pass(t)
	require.Len(t, f.vm.execs, 1)
	now = poll.Add(5 * time.Minute)
	f.pass(t)
	require.Equal(t, 2, restarts(f))
	require.Zero(t, d.owners.Len())
}

// Kills carrying a silent unclaimed worker's old deadline across daemon startup.
func TestIdleDaemonRestart(t *testing.T) {
	f := newWatchdogFixture(t)
	id := f.vm2
	f.setEntry(t, id, api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_FINAL, false)
	now := f.silent(t, id, time.Hour, false)
	useClock(t, &now)
	f.pass(t)
	f.reopenFailureDB(t)
	require.NoError(t, f.d.syncActiveBatches(t.Context()))
	renewed := f.d.queueHandler.LastWorkerUpdate(id)
	require.True(t, renewed.After(now))
	now = renewed
	f.pass(t)
	require.Zero(t, f.targetConnects)
	now = now.Add(5 * time.Minute)
	f.d.checkWorkerSilence(t.Context(), *f.entry(t, id))
	require.Equal(t, 1, restarts(f))
	require.Zero(t, f.d.owners.Len())
}

// Kills restoring before cutover or dropping a prepared restore on resume.
func TestIdleWatchdogRestorePolicy(t *testing.T) {
	for _, phase := range []struct {
		status    api.MigrationStatusType
		stage     migration.ImportStage
		committed bool
	}{
		{api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_BACKGROUND, false},
		{api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_FINAL, false},
		{api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_COMPLETE, true},
		{api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, false},
		{api.MIGRATIONSTATUS_FINAL_IMPORT, migration.IMPORTSTAGE_FINAL, true},
		{api.MIGRATIONSTATUS_POST_IMPORT, migration.IMPORTSTAGE_COMPLETE, true},
	} {
		states := []string{"running", "off"}
		if phase.committed {
			states = append(states, "suppressed")
		}

		if phase.status == api.MIGRATIONSTATUS_FINAL_IMPORT {
			states = append(states, "pending")
		}

		for _, power := range states {
			for _, path := range []string{"direct", "resume"} {
				name := string(phase.status) + "/" + string(phase.stage) + "/" + power + "/" + path
				t.Run(name, func(t *testing.T) {
					f := newWatchdogFixture(t)
					id := f.vm2
					f.setEntry(t, id, phase.status, phase.stage, power != "off")
					now := f.silent(t, id, 0, phase.status != api.MIGRATIONSTATUS_IDLE)
					useClock(t, &now)
					q := f.entry(t, id)
					q.FinalPowerCheckPending = power == "pending"
					q.FinalRestoreSuppressed = power == "suppressed"
					if path == "resume" {
						q.WorkerRecoverySince = sql.NullTime{Valid: true, Time: now}
						q.MigrationStatusMessage = silence15m + " Stopping the migration worker"
					}

					require.NoError(t, f.d.queue.Update(t.Context(), q))
					if path == "direct" {
						f.pass(t)
						now = now.Add(15 * time.Minute)
					}

					f.pass(t)
					q = f.entry(t, id)
					require.Equal(t, api.MIGRATIONSTATUS_ERROR, q.MigrationStatus)
					require.False(t, q.FinalPowerCheckPending)
					if power == "pending" {
						require.True(t, q.FinalRestoreSuppressed)
					}

					restore := phase.committed && power == "running"
					require.Equal(t, restore, q.WorkerRecoverySince.Valid)
					message := silence15m + " Stopped the migration worker"
					calls := 0
					if restore {
						message += "; powering on the source VM"
						calls = 1
					}

					require.Equal(t, message, q.MigrationStatusMessage)
					require.Equal(t, calls, f.sourceConnects)
					require.Equal(t, calls, f.powerOns)
					require.Zero(t, f.d.owners.Len())
				})
			}
		}
	}
}

// Kills losing, repeating or recomputing the cause on a retry, restart or restore.
func TestIdleSilenceClaimRetryAndRestore(t *testing.T) {
	for _, mode := range []string{"stop", "failed restart"} {
		t.Run(mode, func(t *testing.T) {
			f := newWatchdogFixture(t)
			id := f.vm2
			f.setEntry(t, id, api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_COMPLETE, true)
			start := f.silent(t, id, time.Hour, false)
			now := start.Add(15 * time.Minute)
			useClock(t, &now)
			cause := silence15m
			if mode == "failed restart" {
				now = start.Add(5 * time.Minute)
				cause = `No contact from the migration worker for 5m0s. The restart failed with "exec failed". Check worker startup and network connectivity.`
			}

			f.vm.execErr = errors.New("exec failed")
			f.vm.stopLeavesRunning = true
			f.vm.onStop = func() {
				q := f.entry(t, id)
				require.True(t, q.WorkerRecoveryClaimed())
				require.Equal(t, cause+" Stopping the migration worker", q.MigrationStatusMessage)
			}

			f.pass(t)
			f.vm.onStop = nil
			require.Equal(t, 1, f.vm.stops)
			require.Equal(t, mode == "failed restart", restartCommand(f.vm.execs[0]))
			claim := f.entry(t, id).WorkerRecoverySince
			require.True(t, claim.Valid)
			for i := range 2 {
				q := f.entry(t, id)
				require.Equal(t, claim, q.WorkerRecoverySince)
				require.True(t, strings.HasPrefix(q.MigrationStatusMessage, cause+" The stop of the migration worker is not confirmed, retrying: "))
				require.Equal(t, 1, strings.Count(q.MigrationStatusMessage, cause))
				require.Zero(t, f.sourceConnects)
				require.Equal(t, 1+i, f.vm.stops)

				// Each retry stops again, and its diagnostic replaces the one before it behind the same cause.
				previous := f.vm.execErr.Error()
				f.vm.execErr = fmt.Errorf("stop attempt %d failed", i+2)
				now = now.Add(time.Minute)
				f.pass(t)
				message := f.entry(t, id).MigrationStatusMessage
				require.Contains(t, message, fmt.Sprintf("stop attempt %d failed", i+2))
				require.NotContains(t, strings.TrimPrefix(message, cause), previous)
				require.Equal(t, 1, strings.Count(message, "retrying"))
			}

			require.Equal(t, 3, f.vm.stops)

			f.reopenFailureDB(t)
			require.NoError(t, f.d.syncActiveBatches(t.Context()))
			require.Zero(t, f.d.queueHandler.LastWorkerUpdate(id))
			f.vm.execErr = nil
			f.sourceErr = errors.New("offline")
			f.pass(t)
			q := f.entry(t, id)
			require.Equal(t, api.MIGRATIONSTATUS_ERROR, q.MigrationStatus)
			require.Equal(t, claim, q.WorkerRecoverySince)
			require.Equal(t, cause+" Stopped the migration worker; powering on the source VM", q.MigrationStatusMessage)
			require.Equal(t, 1, f.sourceConnects)
			f.sourceErr = nil
			f.pass(t)
			require.Equal(t, 1, f.powerOns)
			f.pass(t)
			now = now.Add(sourceRestoreSettle)
			f.pass(t)
			q = f.entry(t, id)
			require.False(t, q.WorkerRecoverySince.Valid)
			require.Equal(t, cause+" Stopped the migration worker; the source VM is powered on again", q.MigrationStatusMessage)
			require.Zero(t, f.d.owners.Len())
		})
	}
}

// Kills taking the cause from a stale caller or retaining it after the marker clears.
func TestSilenceClaimCurrentRow(t *testing.T) {
	f := newWatchdogFixture(t)
	d, ctx := f.d, t.Context()
	q := f.entry(t, f.vm2)
	q.WorkerRecoverySince = sql.NullTime{Valid: true, Time: watchdogNow()}
	q.MigrationStatusMessage = silence15m + " Stopping the migration worker"
	require.NoError(t, d.queue.Update(ctx, q))
	q = f.entry(t, f.vm2)
	q.MigrationStatusMessage = finalDispatchClaim
	require.NoError(t, d.saveRecovery(ctx, q, api.MIGRATIONSTATUS_ERROR, sql.NullTime{}, "Stopped the migration worker"))
	require.Equal(t, silence15m+" Stopped the migration worker", q.MigrationStatusMessage)
	require.NoError(t, d.saveRecovery(ctx, q, api.MIGRATIONSTATUS_ERROR, sql.NullTime{}, "Later update"))
	require.Equal(t, "Later update", f.entry(t, f.vm2).MigrationStatusMessage)
	require.Zero(t, d.owners.Len())
}

// Kills accepting malformed causes or splitting the error at punctuation.
func TestSilenceClaimRecognition(t *testing.T) {
	const legacy = "Stopping the migration worker: no contact from its worker for "
	const start = "No contact from the migration worker for "
	const advice = ". Check worker startup and network connectivity."
	const quoted = start + `5m0s. The restart failed with "one\n\"two\". Check worker startup and network connectivity.; end"` + advice
	for _, tc := range []struct {
		message string
		want    string
	}{
		{silence15m + " Stopping the migration worker", silence15m},
		{silence15m + " Stopped the migration worker", silence15m},
		{legacy + "15m0s", silence15m},
		{quoted + " The stop failed", quoted},
		{legacy + "5m0s; the restart failed: one\n\"two\". Check worker startup and network connectivity.; end", quoted},
		{legacy + "900s", ""},
		{legacy + "5m0s; other", ""},
		{legacy + "0s", ""},
		{start + "-1s" + advice, ""},
		{start + "1.5s" + advice, ""},
		{start + "500ms" + advice, ""},
		{start + "60s" + advice, ""},
		{start + "1s. The restart failed with bad" + advice, ""},
		{start + `1s. The restart failed with "\x61"` + advice, ""},
		{start + "1s. Check worker startup.", ""},
		{silence15m + "extra", ""},
		{"The stop of the migration worker is not confirmed, retrying: timeout", ""},
		{"Stopping the migration worker: still in contact, no progress for 30m0s in copy", ""},
		{finalDispatchClaim, ""},
	} {
		got, ok := silenceClaim(tc.message)
		require.Equal(t, tc.want != "", ok, tc.message)
		require.Equal(t, tc.want, got, tc.message)
	}
}

// Kills waiting for an owner or ignoring a poll during inspection or a failed restart.
func TestIdleWatchdogRevalidation(t *testing.T) {
	for _, step := range []string{"restart", "stop", "failed restart", "execution"} {
		t.Run(step, func(t *testing.T) {
			f := newWatchdogFixture(t)
			other := s5Unrelated(t, f)
			d, id, ctx := f.d, f.vm2, t.Context()
			f.setEntry(t, id, api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_FINAL, false)
			contact := f.silent(t, id, time.Hour, false)
			now := contact.Add(20 * time.Minute)
			useClock(t, &now)
			f.pass(t)
			observed := *f.entry(t, id)
			age := 5 * time.Minute
			if step == "stop" {
				age = 15 * time.Minute
			}

			now = now.Add(age)
			release := f.acquire(t, migration.OwnerFinalize, id)
			f.pass(t)
			require.Zero(t, f.targetConnects)
			release()
			g := newS5Gate()
			f.pause = g.at("inspect")
			if step == "failed restart" {
				f.vm.execErr = errors.New("exec failed")
				f.pause = g.at("disconnect")
			}

			finish := g.run(t, func() error { return d.handleSilentWorker(ctx, observed, contact) })
			g.wait(t)
			requireS5Unlocked(t)
			requireDatabaseAnswers(t, d)
			other.probe(t)
			require.ErrorIs(t, d.owners.Busy(id), migration.ErrEntryBusy)
			if step == "execution" {
				d.queue.RevokeWorkerExecution(id)
			} else {
				cmd, err := issueTestCommand(ctx, d.queue, id)
				require.NoError(t, err)
				require.Equal(t, api.WORKERCOMMAND_IDLE, cmd.Command)
				require.True(t, d.queueHandler.LastWorkerUpdate(id).After(contact))
			}

			finish()
			q := f.entry(t, id)
			require.Equal(t, api.MIGRATIONSTATUS_IDLE, q.MigrationStatus)
			require.False(t, q.WorkerRecoverySince.Valid)
			attempts := 0
			if step == "failed restart" {
				attempts = 1
			}

			require.Len(t, f.vm.execs, attempts)
			require.Equal(t, attempts, restarts(f))
			require.Zero(t, d.owners.Len())
		})
	}
}
