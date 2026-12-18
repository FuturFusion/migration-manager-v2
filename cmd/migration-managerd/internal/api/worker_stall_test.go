package api

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// stallClock is a watchdog clock that the test moves.
type stallClock struct {
	now time.Time
}

func newStallClock(t *testing.T) *stallClock {
	t.Helper()

	c := &stallClock{now: time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)}
	useClock(t, &c.now)
	return c
}

// heartbeat makes the worker of id send a heartbeat of execution exec with the progress (stage, seq) at the current
// time of the clock: it is contact, and it records the progress.
func (f *watchdogFixture) heartbeat(t *testing.T, c *stallClock, id uuid.UUID, exec string, stage string, seq uint64) {
	t.Helper()

	command := api.WORKERCOMMAND_IMPORT_DISKS
	q := f.entry(t, id)
	switch q.MigrationStatus {
	case api.MIGRATIONSTATUS_FINAL_IMPORT:
		command = api.WORKERCOMMAND_FINALIZE_IMPORT
	case api.MIGRATIONSTATUS_POST_IMPORT:
		command = api.WORKERCOMMAND_POST_IMPORT
	}

	resp := api.WorkerResponse{Command: command, Status: api.WORKERRESPONSE_HEARTBEAT, ExecutionID: exec, Progress: &api.WorkerProgress{Version: api.WorkerProgressVersion, Stage: stage, Sequence: &seq}}
	_, err := f.d.queue.ProcessWorkerUpdate(t.Context(), id, resp)
	require.NoError(t, err)
	f.d.queueHandler.RecordWorkerHeartbeat(id)
	require.NoError(t, f.d.queueHandler.InitWorkerCache(map[uuid.UUID]time.Time{id: c.now}))
}

// dispatch returns a new execution of the active command of id.
func (f *watchdogFixture) dispatch(t *testing.T, id uuid.UUID) string {
	t.Helper()

	cmd, err := issueTestCommand(t.Context(), f.d.queue, id)
	require.NoError(t, err)
	require.NotEmpty(t, cmd.ExecutionID)
	return cmd.ExecutionID
}

// stallAt sends heartbeats with an unchanged progress up to after minutes, and runs one watchdog pass.
func (f *watchdogFixture) stallAt(t *testing.T, c *stallClock, id uuid.UUID, exec string, stage string, seq uint64, after time.Duration) {
	t.Helper()

	start := c.now
	for c.now.Sub(start) < after {
		c.now = c.now.Add(min(5*time.Minute, after-c.now.Sub(start)))
		f.heartbeat(t, c, id, exec, stage, seq)
		f.pass(t)
	}
}

func restarts(f *watchdogFixture) int {
	n := 0
	for _, cmd := range f.vm.execs {
		if restartCommand(cmd) {
			n++
		}
	}

	return n
}

func TestWorkerStallLimits(t *testing.T) {
	tests := []struct {
		stage string
		limit time.Duration
	}{
		{stage: api.WorkerStageCopy, limit: 30 * time.Minute},
		{stage: api.WorkerStagePrepare, limit: 60 * time.Minute},
		{stage: api.WorkerStageVCenterTask, limit: 240 * time.Minute},
		{stage: api.WorkerStagePreview, limit: 240 * time.Minute},
	}

	for _, tc := range tests {
		t.Run(tc.stage, func(t *testing.T) {
			f := newWatchdogFixture(t)
			c := newStallClock(t)
			f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, false)
			exec := f.dispatch(t, f.vm2)
			f.heartbeat(t, c, f.vm2, exec, tc.stage, 7)

			// A worker in contact with unchanged progress is left alone up to the limit of its stage.
			f.stallAt(t, c, f.vm2, exec, tc.stage, 7, tc.limit-time.Second)
			require.Equal(t, 0, restarts(f))

			f.stallAt(t, c, f.vm2, exec, tc.stage, 7, time.Second)
			require.Equal(t, 1, restarts(f))
			q := f.entry(t, f.vm2)
			require.Equal(t, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, q.MigrationStatus)
			require.Equal(t, "Restarted the migration worker: still in contact, no progress for "+tc.limit.String()+" in "+tc.stage, q.MigrationStatusMessage)

			// The restart revokes the execution: its progress no longer counts.
			_, ok := f.d.queue.(workerProgressRegistry).WorkerProgress(f.vm2)
			require.False(t, ok)
		})
	}
}

func TestWorkerStallProgressResetsTheClock(t *testing.T) {
	f := newWatchdogFixture(t)
	c := newStallClock(t)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, false)
	exec := f.dispatch(t, f.vm2)
	f.heartbeat(t, c, f.vm2, exec, api.WorkerStageCopy, 1)

	// Progress every 25 minutes: a slow copy, never a stall.
	for seq := uint64(2); seq < 6; seq++ {
		f.stallAt(t, c, f.vm2, exec, api.WorkerStageCopy, seq-1, 25*time.Minute)
		f.heartbeat(t, c, f.vm2, exec, api.WorkerStageCopy, seq)
		f.pass(t)
	}

	// A stage change is progress too: a long snapshot removal returns to a fresh copy clock.
	f.heartbeat(t, c, f.vm2, exec, api.WorkerStageVCenterTask, 6)
	f.stallAt(t, c, f.vm2, exec, api.WorkerStageVCenterTask, 6, 200*time.Minute)
	f.heartbeat(t, c, f.vm2, exec, api.WorkerStageCopy, 7)
	f.stallAt(t, c, f.vm2, exec, api.WorkerStageCopy, 7, 29*time.Minute)
	require.Equal(t, 0, restarts(f))
	require.Empty(t, f.vm.execs)
}

func TestWorkerStallNeedsAConfirmingHeartbeat(t *testing.T) {
	f := newWatchdogFixture(t)
	c := newStallClock(t)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, false)
	exec := f.dispatch(t, f.vm2)
	f.heartbeat(t, c, f.vm2, exec, api.WorkerStageCopy, 1)
	f.stallAt(t, c, f.vm2, exec, api.WorkerStageCopy, 1, 29*time.Minute)

	// Contact, but no heartbeat that confirms the unchanged progress after the limit: no stall yet.
	c.now = c.now.Add(2 * time.Minute)
	require.NoError(t, f.d.queueHandler.InitWorkerCache(map[uuid.UUID]time.Time{f.vm2: c.now}))
	f.pass(t)
	require.Equal(t, 0, restarts(f))

	f.heartbeat(t, c, f.vm2, exec, api.WorkerStageCopy, 1)
	f.pass(t)
	require.Equal(t, 1, restarts(f))
}

func TestWorkerStallRestartCaps(t *testing.T) {
	tests := []struct {
		status   api.MigrationStatusType
		stage    migration.ImportStage
		progress string
		limit    time.Duration
		caps     int
	}{
		{status: api.MIGRATIONSTATUS_BACKGROUND_IMPORT, stage: migration.IMPORTSTAGE_BACKGROUND, progress: api.WorkerStageCopy, limit: 30 * time.Minute, caps: 3},
		{status: api.MIGRATIONSTATUS_FINAL_IMPORT, stage: migration.IMPORTSTAGE_FINAL, progress: api.WorkerStageCopy, limit: 30 * time.Minute, caps: 1},
		{status: api.MIGRATIONSTATUS_POST_IMPORT, stage: migration.IMPORTSTAGE_COMPLETE, progress: api.WorkerStageConvert, limit: 240 * time.Minute, caps: 0},
	}

	for _, tc := range tests {
		t.Run(string(tc.status), func(t *testing.T) {
			f := newWatchdogFixture(t)
			c := newStallClock(t)
			f.setEntry(t, f.vm2, tc.status, tc.stage, true)

			// Each stall restarts the worker up to the cap of the phase; real progress in between does not give a
			// restart back.
			for i := range tc.caps {
				exec := f.dispatch(t, f.vm2)
				f.heartbeat(t, c, f.vm2, exec, tc.progress, 1)
				f.heartbeat(t, c, f.vm2, exec, tc.progress, 500)
				f.stallAt(t, c, f.vm2, exec, tc.progress, 500, tc.limit)
				require.Equal(t, i+1, restarts(f))
				require.Equal(t, tc.status, f.entry(t, f.vm2).MigrationStatus)
			}

			// The next stall in the same visit stops the worker; the source ran, so it is powered on again.
			exec := f.dispatch(t, f.vm2)
			f.heartbeat(t, c, f.vm2, exec, tc.progress, 1)
			f.stallAt(t, c, f.vm2, exec, tc.progress, 1, tc.limit)
			require.Equal(t, tc.caps, restarts(f))
			require.True(t, slices.ContainsFunc(f.vm.execs, stopCommand))

			q := f.entry(t, f.vm2)
			require.Equal(t, api.MIGRATIONSTATUS_ERROR, q.MigrationStatus)
			wantRestore := tc.status != api.MIGRATIONSTATUS_BACKGROUND_IMPORT
			require.Equal(t, wantRestore, q.WorkerRecoverySince.Valid)
			if wantRestore {
				require.Equal(t, "Stopped the migration worker; powering on the source VM", q.MigrationStatusMessage)
			} else {
				require.Equal(t, "Stopped the migration worker", q.MigrationStatusMessage)
			}
		})
	}
}

func TestWorkerStallOlderWorkerAndSilence(t *testing.T) {
	f := newWatchdogFixture(t)
	c := newStallClock(t)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, false)
	exec := f.dispatch(t, f.vm2)

	// A worker that sends heartbeats without progress has no stall rule.
	for range 60 {
		c.now = c.now.Add(5 * time.Minute)
		_, err := f.d.queue.ProcessWorkerUpdate(t.Context(), f.vm2, api.WorkerResponse{Command: api.WORKERCOMMAND_IMPORT_DISKS, Status: api.WORKERRESPONSE_HEARTBEAT, ExecutionID: exec})
		require.NoError(t, err)
		require.NoError(t, f.d.queueHandler.InitWorkerCache(map[uuid.UUID]time.Time{f.vm2: c.now}))
		f.pass(t)
	}

	require.Empty(t, f.vm.execs)

	// A silent worker belongs to the silence rule, with its own reason.
	f.heartbeat(t, c, f.vm2, exec, api.WorkerStageCopy, 1)
	c.now = c.now.Add(6 * time.Minute)
	f.pass(t)
	require.Equal(t, 1, restarts(f))
	require.Contains(t, f.entry(t, f.vm2).MigrationStatusMessage, "no contact from its worker for")
}

func TestWorkerStallRecheckCancels(t *testing.T) {
	f := newWatchdogFixture(t)
	c := newStallClock(t)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, false)
	exec := f.dispatch(t, f.vm2)
	f.heartbeat(t, c, f.vm2, exec, api.WorkerStageCopy, 1)
	c.now = c.now.Add(31 * time.Minute)
	f.heartbeat(t, c, f.vm2, exec, api.WorkerStageCopy, 1)

	observed, ok := f.d.queue.(workerProgressRegistry).WorkerProgress(f.vm2)
	require.True(t, ok)

	// Progress after the scan cancels the recovery under the lock.
	f.heartbeat(t, c, f.vm2, exec, api.WorkerStageCopy, 2)
	require.NoError(t, f.d.handleStalledWorker(t.Context(), *f.entry(t, f.vm2), observed))
	require.Empty(t, f.vm.execs)

	// The unchanged observation acts.
	current, ok := f.d.queue.(workerProgressRegistry).WorkerProgress(f.vm2)
	require.True(t, ok)
	c.now = c.now.Add(31 * time.Minute)
	f.heartbeat(t, c, f.vm2, exec, api.WorkerStageCopy, 2)
	require.NoError(t, f.d.handleStalledWorker(t.Context(), *f.entry(t, f.vm2), current))
	require.Equal(t, 1, restarts(f))
}

func TestWorkerStallThresholds(t *testing.T) {
	for _, tc := range []struct {
		stage   string
		warn    time.Duration
		recover time.Duration
	}{
		{api.WorkerStagePrepare, 30 * time.Minute, time.Hour},
		{api.WorkerStageVCenterTask, time.Hour, 4 * time.Hour},
		{api.WorkerStageCopy, 15 * time.Minute, 30 * time.Minute},
		{api.WorkerStagePreview, time.Hour, 4 * time.Hour},
		{api.WorkerStageConvert, time.Hour, 4 * time.Hour},
		{api.WorkerStageSync, 15 * time.Minute, time.Hour},
	} {
		t.Run(tc.stage, func(t *testing.T) {
			f := newWatchdogFixture(t)
			c := newStallClock(t)
			conversion := tc.stage == api.WorkerStageConvert || tc.stage == api.WorkerStageSync
			if conversion {
				f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_POST_IMPORT, migration.IMPORTSTAGE_COMPLETE, true)
			} else {
				f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, false)
			}

			registry, ok := f.d.queue.(workerProgressRegistry)
			require.True(t, ok)
			exec := f.dispatch(t, f.vm2)
			f.heartbeat(t, c, f.vm2, exec, tc.stage, 9)
			f.stallAt(t, c, f.vm2, exec, tc.stage, 9, tc.warn-time.Second)
			before, ok := registry.WorkerProgress(f.vm2)
			require.True(t, ok)
			require.False(t, before.Warned)

			f.stallAt(t, c, f.vm2, exec, tc.stage, 9, time.Second)
			after, ok := registry.WorkerProgress(f.vm2)
			require.True(t, ok)
			require.True(t, after.Warned)
			require.False(t, registry.WarnWorkerStall(f.vm2, after))
			f.stallAt(t, c, f.vm2, exec, tc.stage, 9, tc.recover-tc.warn-time.Second)
			require.Empty(t, f.vm.execs)
			f.stallAt(t, c, f.vm2, exec, tc.stage, 9, time.Second)
			if conversion {
				require.True(t, slices.ContainsFunc(f.vm.execs, stopCommand))
				require.Zero(t, restarts(f))
			} else {
				require.Equal(t, 1, restarts(f))
			}
		})
	}
}

func TestWorkerStallPrecleanAndReplay(t *testing.T) {
	f := newWatchdogFixture(t)
	c := newStallClock(t)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, false)
	exec := f.dispatch(t, f.vm2)
	f.heartbeat(t, c, f.vm2, exec, api.WorkerStagePrepare, 0)
	f.heartbeat(t, c, f.vm2, exec, api.WorkerStageVCenterTask, 1)
	f.stallAt(t, c, f.vm2, exec, api.WorkerStageVCenterTask, 1, 200*time.Minute)
	f.heartbeat(t, c, f.vm2, exec, api.WorkerStagePrepare, 2)
	f.stallAt(t, c, f.vm2, exec, api.WorkerStagePrepare, 2, 59*time.Minute)

	// Active replay can outlast both retry budgets and a full copy allowance.
	for seq := uint64(3); seq <= 6; seq++ {
		f.heartbeat(t, c, f.vm2, exec, api.WorkerStageCopy, seq)
		f.stallAt(t, c, f.vm2, exec, api.WorkerStageCopy, seq, 12*time.Minute)
	}

	f.stallAt(t, c, f.vm2, exec, api.WorkerStageCopy, 6, 18*time.Minute-time.Second)
	require.Empty(t, f.vm.execs)
	f.stallAt(t, c, f.vm2, exec, api.WorkerStageCopy, 6, time.Second)
	require.Equal(t, 1, restarts(f))
}

func TestWorkerStallFreshDispatchStartsAVisit(t *testing.T) {
	ctx := t.Context()
	f := newAdmissionFixture(t, "")
	f.source(t, "src", `{"endpoint":"bar","username":"u","password":"p","host_session_limit":4}`)
	f.batch(t, "batch", time.Time{})
	id := f.vm(t, "vm", "src", "batch", true)
	_, err := f.admit(t)
	require.NoError(t, err)

	svc := f.d.queue
	registry, ok := svc.(workerProgressRegistry)
	require.True(t, ok)

	// fresh moves the entry back to IDLE and dispatches its next background pass.
	fresh := func() {
		t.Helper()
		_, err := svc.UpdateStatusByUUID(ctx, id, api.MIGRATIONSTATUS_IDLE, "ready", migration.IMPORTSTAGE_BACKGROUND, nil)
		require.NoError(t, err)
		require.NoError(t, svc.UpdateSourceHosts(ctx, map[uuid.UUID]string{id: "host"}, time.Now().UTC()))
		cmd, err := issueTestCommand(ctx, svc, id)
		require.NoError(t, err)
		require.Equal(t, api.WORKERCOMMAND_IMPORT_DISKS, cmd.Command)
	}

	fresh()
	visit := migration.VisitOf(*f.entry(t, id))
	registry.ConsumeStallRestart(id, visit)

	// A re-send keeps the visit and its stall restarts.
	cmd, err := issueTestCommand(ctx, svc, id)
	require.NoError(t, err)
	require.Equal(t, api.WORKERCOMMAND_IMPORT_DISKS, cmd.Command)
	require.Equal(t, 1, registry.StallRestarts(id, visit))

	// The next pass comes back through a fresh dispatch: a new visit, also with the same tuple.
	fresh()
	require.Equal(t, visit, migration.VisitOf(*f.entry(t, id)))
	require.Equal(t, 0, registry.StallRestarts(id, visit))
}

func TestWorkerStallConversionAfterDaemonRestart(t *testing.T) {
	f := newWatchdogFixture(t)
	c := newStallClock(t)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_POST_IMPORT, migration.IMPORTSTAGE_COMPLETE, true)

	// No dispatch since the daemon start: the heartbeat of a running conversion is contact, but it cannot establish the
	// execution of the conversion, so the stall rule never arms for it; the silence rule still covers it.
	for range 60 {
		c.now = c.now.Add(5 * time.Minute)
		f.heartbeat(t, c, f.vm2, "running-conversion", api.WorkerStageConvert, 3)
		_, ok := f.d.queue.(workerProgressRegistry).WorkerProgress(f.vm2)
		require.False(t, ok)
		f.pass(t)
	}

	require.Empty(t, f.vm.execs)
	require.Equal(t, api.MIGRATIONSTATUS_POST_IMPORT, f.entry(t, f.vm2).MigrationStatus)
}

func TestWorkerStallSilenceRestartIsNoStallRestart(t *testing.T) {
	f := newWatchdogFixture(t)
	c := newStallClock(t)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_FINAL_IMPORT, migration.IMPORTSTAGE_FINAL, true)
	registry, ok := f.d.queue.(workerProgressRegistry)
	require.True(t, ok)
	exec := f.dispatch(t, f.vm2)
	f.heartbeat(t, c, f.vm2, exec, api.WorkerStageCopy, 1)

	// A silence restart uses the #163 bookkeeping only: the one stall restart of the final import stays available.
	c.now = c.now.Add(6 * time.Minute)
	f.pass(t)
	require.Equal(t, 1, restarts(f))
	visit := migration.VisitOf(*f.entry(t, f.vm2))
	require.Zero(t, registry.StallRestarts(f.vm2, visit))

	exec = f.dispatch(t, f.vm2)
	f.heartbeat(t, c, f.vm2, exec, api.WorkerStageCopy, 1)
	f.stallAt(t, c, f.vm2, exec, api.WorkerStageCopy, 1, 30*time.Minute)
	require.Equal(t, 2, restarts(f))
	require.Equal(t, 1, registry.StallRestarts(f.vm2, visit))
	require.Equal(t, api.MIGRATIONSTATUS_FINAL_IMPORT, f.entry(t, f.vm2).MigrationStatus)
}

func TestWorkerStallSilenceWinsWhenBothAreDue(t *testing.T) {
	f := newWatchdogFixture(t)
	c := newStallClock(t)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, false)
	registry, ok := f.d.queue.(workerProgressRegistry)
	require.True(t, ok)
	exec := f.dispatch(t, f.vm2)
	f.heartbeat(t, c, f.vm2, exec, api.WorkerStageCopy, 1)

	// A stall is confirmed at 31 minutes, but no pass runs; then the worker is silent for 6 minutes as well.
	c.now = c.now.Add(31 * time.Minute)
	f.heartbeat(t, c, f.vm2, exec, api.WorkerStageCopy, 1)
	c.now = c.now.Add(6 * time.Minute)
	f.pass(t)
	require.Equal(t, 1, restarts(f))
	require.Contains(t, f.entry(t, f.vm2).MigrationStatusMessage, "no contact from its worker for")
	require.Zero(t, registry.StallRestarts(f.vm2, migration.VisitOf(*f.entry(t, f.vm2))))
}

func TestWorkerStallFailedRestartAndClaimKeepTheAllowance(t *testing.T) {
	f := newWatchdogFixture(t)
	c := newStallClock(t)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_FINAL_IMPORT, migration.IMPORTSTAGE_FINAL, true)
	registry, ok := f.d.queue.(workerProgressRegistry)
	require.True(t, ok)
	exec := f.dispatch(t, f.vm2)
	f.heartbeat(t, c, f.vm2, exec, api.WorkerStageCopy, 1)
	f.stallAt(t, c, f.vm2, exec, api.WorkerStageCopy, 1, 29*time.Minute)

	// The restart fails, and the claim write after it fails too: the attempt still counts.
	f.vm.execErr = errors.New("exec failed")
	c.now = c.now.Add(time.Minute)
	f.heartbeat(t, c, f.vm2, exec, api.WorkerStageCopy, 1)
	_, err := f.d.db.DB.ExecContext(t.Context(), `CREATE TRIGGER no_claim BEFORE UPDATE ON queue BEGIN SELECT RAISE(ABORT, 'injected failure'); END`)
	require.NoError(t, err)
	f.pass(t)
	_, err = f.d.db.DB.ExecContext(t.Context(), "DROP TRIGGER no_claim")
	require.NoError(t, err)

	require.Equal(t, 1, restarts(f))
	q := f.entry(t, f.vm2)
	require.False(t, q.WorkerRecoverySince.Valid)
	require.Equal(t, 1, registry.StallRestarts(f.vm2, migration.VisitOf(*q)))
}
