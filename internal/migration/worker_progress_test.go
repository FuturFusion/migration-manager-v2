package migration

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/shared/api"
)

func workerProgressOf(stage string, seq uint64) *api.WorkerProgress {
	return &api.WorkerProgress{Version: api.WorkerProgressVersion, Stage: stage, Sequence: &seq}
}

func TestWorkerProgressObservation(t *testing.T) {
	e := newWorkerExecutions()
	id := uuid.New()
	visit := WorkerVisit{EntryID: 1, MigrationStatus: api.MIGRATIONSTATUS_BACKGROUND_IMPORT, ImportStage: IMPORTSTAGE_BACKGROUND}
	t0 := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	at := func(minutes int) time.Time { return t0.Add(time.Duration(minutes) * time.Minute) }
	command := api.WORKERCOMMAND_IMPORT_DISKS

	// No execution: nothing is recorded.
	e.observe(id, "e1", command, visit, workerProgressOf(api.WorkerStageCopy, 1), at(0))
	_, ok := e.observation(id)
	require.False(t, ok)

	exec := e.issue(id)

	// The first heartbeat is the baseline, also with sequence 0.
	e.observe(id, exec, command, visit, workerProgressOf(api.WorkerStagePrepare, 0), at(0))
	got, ok := e.observation(id)
	require.True(t, ok)
	require.Equal(t, WorkerProgressObservation{ExecutionID: exec, Visit: visit, Stage: api.WorkerStagePrepare, Generation: 1, LastProgress: at(0), LastSample: at(0)}, got)

	// The same progress only confirms; a higher sequence is progress and can change the stage.
	e.observe(id, exec, command, visit, workerProgressOf(api.WorkerStagePrepare, 0), at(5))
	got, _ = e.observation(id)
	require.Equal(t, at(0), got.LastProgress)
	require.Equal(t, at(5), got.LastSample)

	e.observe(id, exec, command, visit, workerProgressOf(api.WorkerStageCopy, 3), at(7))
	got, _ = e.observation(id)
	require.Equal(t, WorkerProgressObservation{ExecutionID: exec, Visit: visit, Stage: api.WorkerStageCopy, Sequence: 3, Generation: 1, LastProgress: at(7), LastSample: at(7)}, got)

	// A lower sequence, or another stage with the same sequence, changes nothing.
	e.observe(id, exec, command, visit, workerProgressOf(api.WorkerStageCopy, 2), at(8))
	e.observe(id, exec, command, visit, workerProgressOf(api.WorkerStagePreview, 3), at(9))
	got, _ = e.observation(id)
	require.Equal(t, at(7), got.LastSample)
	require.Equal(t, api.WorkerStageCopy, got.Stage)

	// A heartbeat of an older execution is ignored; it never replaces the current observation.
	e.observe(id, "stale", command, visit, workerProgressOf(api.WorkerStageCopy, 99), at(10))
	got, _ = e.observation(id)
	require.Equal(t, uint64(3), got.Sequence)

	// Another visit starts a new baseline.
	other := visit
	other.MigrationStatus = api.MIGRATIONSTATUS_FINAL_IMPORT
	e.observe(id, exec, api.WORKERCOMMAND_FINALIZE_IMPORT, other, workerProgressOf(api.WorkerStageCopy, 3), at(11))
	got, _ = e.observation(id)
	require.Equal(t, other, got.Visit)
	require.Equal(t, at(11), got.LastProgress)
}

func TestWorkerProgressDisarms(t *testing.T) {
	seq := uint64(4)
	tests := []struct {
		name     string
		command  api.WorkerCommandType
		progress *api.WorkerProgress
	}{
		{name: "an older worker sends no progress", command: api.WORKERCOMMAND_IMPORT_DISKS},
		{name: "another version", command: api.WORKERCOMMAND_IMPORT_DISKS, progress: &api.WorkerProgress{Version: 2, Stage: api.WorkerStageCopy, Sequence: &seq}},
		{name: "no sequence", command: api.WORKERCOMMAND_IMPORT_DISKS, progress: &api.WorkerProgress{Version: api.WorkerProgressVersion, Stage: api.WorkerStageCopy}},
		{name: "an unknown stage", command: api.WORKERCOMMAND_IMPORT_DISKS, progress: workerProgressOf("dance", 4)},
		{name: "a conversion stage in an import", command: api.WORKERCOMMAND_FINALIZE_IMPORT, progress: workerProgressOf(api.WorkerStageConvert, 4)},
		{name: "a copy stage in a conversion", command: api.WORKERCOMMAND_POST_IMPORT, progress: workerProgressOf(api.WorkerStageCopy, 4)},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := newWorkerExecutions()
			id := uuid.New()
			exec := e.issue(id)
			valid := api.WorkerStageCopy
			if tc.command == api.WORKERCOMMAND_POST_IMPORT {
				valid = api.WorkerStageConvert
			}

			// Valid progress before: the invalid heartbeat removes it.
			e.observe(id, exec, tc.command, WorkerVisit{}, workerProgressOf(valid, 1), time.Now())
			_, ok := e.observation(id)
			require.True(t, ok)

			e.observe(id, exec, tc.command, WorkerVisit{}, tc.progress, time.Now())
			_, ok = e.observation(id)
			require.False(t, ok)
		})
	}
}

func TestWorkerProgressEndsWithTheExecution(t *testing.T) {
	e := newWorkerExecutions()
	id := uuid.New()
	visit := WorkerVisit{EntryID: 1}
	record := func() {
		exec := e.issue(id)
		e.observe(id, exec, api.WORKERCOMMAND_IMPORT_DISKS, visit, workerProgressOf(api.WorkerStageCopy, 1), time.Now())
		_, ok := e.observation(id)
		require.True(t, ok)
	}

	// A new dispatch, a revoke and an adoption after a daemon restart each start without an observation.
	record()
	e.issue(id)
	_, ok := e.observation(id)
	require.False(t, ok)

	record()
	e.revoke(id)
	_, ok = e.observation(id)
	require.False(t, ok)

	other := uuid.New()
	e.adopt(other, "adopted")
	e.observe(other, "adopted", api.WORKERCOMMAND_IMPORT_DISKS, visit, workerProgressOf(api.WorkerStageCopy, 1), time.Now())
	_, ok = e.observation(other)
	require.True(t, ok)
}

func TestWorkerVisitStallRestarts(t *testing.T) {
	e := newWorkerExecutions()
	id := uuid.New()
	visit := WorkerVisit{EntryID: 1, MigrationStatus: api.MIGRATIONSTATUS_FINAL_IMPORT, ImportStage: IMPORTSTAGE_FINAL}

	require.Equal(t, 0, e.stallRestarts(id, visit))
	e.consumeStallRestart(id, visit)
	e.consumeStallRestart(id, visit)
	require.Equal(t, 2, e.stallRestarts(id, visit))

	// A re-send or a revoke keeps the visit; another visit has its own count.
	e.issue(id)
	e.revoke(id)
	require.Equal(t, 2, e.stallRestarts(id, visit))

	other := visit
	other.MigrationStatus = api.MIGRATIONSTATUS_POST_IMPORT
	require.Equal(t, 0, e.stallRestarts(id, other))
	e.consumeStallRestart(id, other)
	require.Equal(t, 1, e.stallRestarts(id, other))
	require.Equal(t, 0, e.stallRestarts(id, visit))

	// A fresh dispatch starts a new visit, also when the phase is the same.
	e.startVisit(id)
	require.Equal(t, 0, e.stallRestarts(id, other))
}

func TestWorkerProgressConfirmationNeverMovesBack(t *testing.T) {
	e := newWorkerExecutions()
	id := uuid.New()
	exec := e.issue(id)
	visit := WorkerVisit{EntryID: 1}
	t0 := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	e.observe(id, exec, api.WORKERCOMMAND_IMPORT_DISKS, visit, workerProgressOf(api.WorkerStageCopy, 6), t0)
	e.observe(id, exec, api.WORKERCOMMAND_IMPORT_DISKS, visit, workerProgressOf(api.WorkerStageCopy, 6), t0.Add(29*time.Minute))

	// An older confirmation of the same progress keeps the later one.
	e.observe(id, exec, api.WORKERCOMMAND_IMPORT_DISKS, visit, workerProgressOf(api.WorkerStageCopy, 6), t0.Add(20*time.Minute))
	got, ok := e.observation(id)
	require.True(t, ok)
	require.Equal(t, t0, got.LastProgress)
	require.Equal(t, t0.Add(29*time.Minute), got.LastSample)
}
