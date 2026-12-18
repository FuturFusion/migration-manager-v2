package api

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// Kills a daemon that keeps a confirmed stall after progress-free contact.
func TestDeliveryContactDisarmsConfirmedStall(t *testing.T) {
	f := newWatchdogFixture(t)
	c := newStallClock(t)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_POST_IMPORT, migration.IMPORTSTAGE_COMPLETE, true)
	exec := f.dispatch(t, f.vm2)
	f.heartbeat(t, c, f.vm2, exec, api.WorkerStageSync, 1)
	c.now = c.now.Add(time.Hour)
	f.heartbeat(t, c, f.vm2, exec, api.WorkerStageSync, 1)

	q := f.entry(t, f.vm2)
	observed, limit, ok := f.d.stallCandidate(*q)
	require.True(t, ok)
	require.True(t, stalled(observed, limit))

	c.now = c.now.Add(10 * time.Second)
	_, err := f.d.queue.ProcessWorkerUpdate(t.Context(), f.vm2, api.WorkerResponse{
		Command:     api.WORKERCOMMAND_POST_IMPORT,
		ExecutionID: exec,
		Status:      api.WORKERRESPONSE_HEARTBEAT,
	})
	require.NoError(t, err)
	require.NoError(t, f.d.queueHandler.InitWorkerCache(map[uuid.UUID]time.Time{f.vm2: c.now}))
	registry, ok := f.d.queue.(workerProgressRegistry)
	require.True(t, ok)
	_, ok = registry.WorkerProgress(f.vm2)
	require.False(t, ok)

	// Check both a decision already in flight and a fresh pass.
	require.NoError(t, f.d.handleStalledWorker(t.Context(), *q, observed))
	f.pass(t)
	require.Empty(t, f.vm.execs)
	q = f.entry(t, f.vm2)
	require.Equal(t, api.MIGRATIONSTATUS_POST_IMPORT, q.MigrationStatus)
	require.False(t, q.WorkerRecoverySince.Valid)
}
