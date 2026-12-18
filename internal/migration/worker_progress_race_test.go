package migration

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/shared/api"
)

func TestProgressConfirmationAndInvalidation(t *testing.T) {
	e := newWorkerExecutions()
	id := uuid.New()
	exec := e.issue(id)
	visit := WorkerVisit{EntryID: 1, MigrationStatus: api.MIGRATIONSTATUS_BACKGROUND_IMPORT, ImportStage: IMPORTSTAGE_BACKGROUND}
	now := time.Now()
	report := func(p *api.WorkerProgress) {
		e.observe(id, exec, api.WORKERCOMMAND_IMPORT_DISKS, visit, p, now)
	}

	progress := workerProgressOf(api.WorkerStageCopy, 5)
	report(progress)
	first, ok := e.observation(id)
	require.True(t, ok)

	var winners atomic.Int32
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			report(progress)
			if e.warn(id, first) {
				winners.Add(1)
			}

			e.consumeStallRestart(id, visit)
		})
	}

	wg.Wait()
	require.Equal(t, int32(1), winners.Load())
	require.Equal(t, 8, e.stallRestarts(id, visit))

	report(nil)
	report(progress)
	second, ok := e.observation(id)
	require.True(t, ok)
	require.False(t, first.SameEpisode(second))
	require.False(t, e.warn(id, first))
	require.True(t, e.warn(id, second))

	report(workerProgressOf(api.WorkerStageCopy, 6))
	third, ok := e.observation(id)
	require.True(t, ok)
	require.False(t, third.Warned)
	require.True(t, e.warn(id, third))
	require.Equal(t, 8, e.stallRestarts(id, visit))
}

func TestDispatchFencesOlderProgress(t *testing.T) {
	e := newWorkerExecutions()
	id := uuid.New()
	visit := WorkerVisit{EntryID: 1, MigrationStatus: api.MIGRATIONSTATUS_BACKGROUND_IMPORT, ImportStage: IMPORTSTAGE_BACKGROUND}
	command := api.WORKERCOMMAND_IMPORT_DISKS
	now := time.Now()
	old := e.issue(id)
	e.observe(id, old, command, visit, workerProgressOf(api.WorkerStageCopy, 90), now)
	e.consumeStallRestart(id, visit)
	later := now.Add(time.Hour)
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		<-start
		e.observe(id, old, command, visit, workerProgressOf(api.WorkerStageCopy, 91), later)
	})

	close(start)
	next := e.issue(id)
	e.observe(id, next, command, visit, workerProgressOf(api.WorkerStageCopy, 7), later)
	wg.Wait()
	e.observe(id, old, command, visit, nil, later)
	current, ok := e.observation(id)
	require.True(t, ok)
	require.Equal(t, next, current.ExecutionID)
	require.Equal(t, uint64(7), current.Sequence)
	require.Equal(t, later, current.LastProgress)
	require.Equal(t, 1, e.stallRestarts(id, visit))
	e.revoke(id)
	e.observe(id, next, command, visit, workerProgressOf(api.WorkerStageCopy, 8), later)
	_, ok = e.observation(id)
	require.False(t, ok)
	require.Equal(t, 1, e.stallRestarts(id, visit))
}
