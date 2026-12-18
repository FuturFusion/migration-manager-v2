package api

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// settleEntry is a canceled entry that owes the restore of a source VM that is on.
func settleEntry(t *testing.T, f *watchdogFixture) migration.QueueEntry {
	t.Helper()

	f.sourceOn = true
	q := *f.entry(t, f.vm2)
	q.MigrationStatus = api.MIGRATIONSTATUS_CANCELED
	q.Obligations = migration.RestoreOwed

	return q
}

// The first-ON time of a restore keeps the monotonic reading of the production clock (#451).
func TestRestoreSettleKeepsMonotonicReading(t *testing.T) {
	f := newWatchdogFixture(t)
	q := settleEntry(t, f)
	state, err := f.d.observeRestore(t.Context(), q, workerStageTimeout)
	require.NoError(t, err)
	require.Equal(t, restoreSettling, state)

	w := f.d.watchdogState()
	w.mu.Lock()
	defer w.mu.Unlock()

	require.Len(t, w.sourceOnSince, 1)
	for _, first := range w.sourceOnSince {
		// Round(0) strips only the monotonic reading.
		require.NotEqual(t, first.Round(0), first)
	}
}

// A jump of the watchdog wall clock does not end the settle; only the restore clock does (#451).
func TestRestoreSettleIgnoresWallClockJump(t *testing.T) {
	f := newWatchdogFixture(t)
	now := time.Now().UTC()
	useClock(t, &now)
	elapsed := now
	restoreNow = func() time.Time { return elapsed }
	q := settleEntry(t, f)
	observe := func(want restoreState) {
		t.Helper()

		state, err := f.d.observeRestore(t.Context(), q, workerStageTimeout)
		require.NoError(t, err)
		require.Equal(t, want, state)
	}

	observe(restoreSettling)
	now = now.Add(time.Hour)
	elapsed = elapsed.Add(time.Second)
	observe(restoreSettling)
	elapsed = elapsed.Add(sourceRestoreSettle - time.Second - time.Nanosecond)
	observe(restoreSettling)
	elapsed = elapsed.Add(time.Nanosecond)
	observe(restoreComplete)
}
