package migration_test

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// resyncConfig returns a batch config with the given interval and the default final limit (10 minutes).
func resyncConfig(interval time.Duration) api.BatchConfig {
	return api.BatchConfig{
		BackgroundSyncInterval:   api.AsDuration(interval),
		FinalBackgroundSyncLimit: api.AsDuration(10 * time.Minute),
		PrecutoverTopup:          api.PRECUTOVERTOPUP_OFF,
	}
}

func completeBackgroundCopy(t *testing.T, svc migration.QueueService, entry migration.QueueEntry, duration time.Duration) migration.QueueEntry {
	t.Helper()

	ctx := t.Context()
	op, err := svc.BeginWorkerPoll(ctx, entry.InstanceUUID)
	require.NoError(t, err)
	defer op.Abort()

	cmd := op.Command()
	require.Equal(t, api.WORKERCOMMAND_IMPORT_DISKS, cmd.Command)
	require.NotEmpty(t, cmd.ExecutionID)
	require.NoError(t, op.Complete(ctx))

	time.Sleep(duration)
	done, err := svc.ProcessWorkerUpdate(ctx, entry.InstanceUUID, api.WorkerResponse{
		Command:     cmd.Command,
		ExecutionID: cmd.ExecutionID,
		Status:      api.WORKERRESPONSE_SUCCESS,
	})
	require.NoError(t, err)
	require.Equal(t, api.MIGRATIONSTATUS_IDLE, done.MigrationStatus)
	require.Equal(t, migration.IMPORTSTAGE_FINAL, done.ImportStage)
	require.Equal(t, entry.BackgroundPasses+1, done.BackgroundPasses)
	require.Equal(t, time.Now().UTC(), done.LastBackgroundSync)
	return done
}

func requireResyncIdle(t *testing.T, svc migration.QueueService, done migration.QueueEntry) {
	t.Helper()

	ctx, id := t.Context(), done.InstanceUUID
	// A stale host would also give IDLE, even for a due copy.
	err := svc.UpdateSourceHosts(ctx, map[uuid.UUID]string{id: done.SourceHost}, time.Now().UTC())
	require.NoError(t, err)

	cmd, message := rankedPoll(t, svc, id)
	require.Equal(t, api.WORKERCOMMAND_IDLE, cmd, "after %s", time.Since(done.LastBackgroundSync))
	require.Equal(t, done.MigrationStatusMessage, message)

	stored, err := svc.GetByInstanceUUID(ctx, id)
	require.NoError(t, err)
	require.Equal(t, done.LastBackgroundSync, stored.LastBackgroundSync)
	require.Equal(t, done.BackgroundPasses, stored.BackgroundPasses)
}

func TestBeginWorkerPoll_ResyncAfterSuccess(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		now := time.Now().UTC()
		fx := forecastSnapshot()
		fx.configs["b1"] = resyncConfig(time.Hour)
		fx.windows = migration.Windows{forecastSlot("w", now.Add(61*time.Minute), 0)}
		e := warmEntry(now)
		e.LastBackgroundSync = now.Add(-time.Hour)
		entry, _ := fx.vm("src", 1, true, e)
		svc, ok := fx.service(t).(migration.QueueService)
		require.True(t, ok)

		done := completeBackgroundCopy(t, svc, entry, 2*time.Minute)

		// The window is now 59 minutes away. The old rule immediately started another copy.
		requireResyncIdle(t, svc, done)
		time.Sleep(time.Minute)
		requireResyncIdle(t, svc, done)
	})
}

func TestBeginWorkerPoll_ResyncLab527(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		now := time.Now().UTC()
		fx := forecastSnapshot()
		fx.configs["b1"] = resyncConfig(24 * time.Hour)
		fx.windows = migration.Windows{forecastSlot("w", now.Add(85*time.Minute), 0)}
		entry, _ := fx.vm("src", 1, true, migration.QueueEntry{
			MigrationStatus:  api.MIGRATIONSTATUS_IDLE,
			SourceHost:       "h",
			SourceHostReadAt: now,
		})
		svc, ok := fx.service(t).(migration.QueueService)
		require.True(t, ok)

		done := completeBackgroundCopy(t, svc, entry, 0)
		requireResyncIdle(t, svc, done)

		// Poll through minute 75 (the cutoff) and one minute beyond it.
		for range 76 {
			time.Sleep(time.Minute)
			requireResyncIdle(t, svc, done)
		}
	})
}

func TestBeginWorkerPoll_ResyncBoundaries(t *testing.T) {
	const limit = 10 * time.Minute

	for _, tc := range []struct {
		name     string
		interval time.Duration
		elapsed  time.Duration
		ahead    time.Duration
		want     api.WorkerCommandType
	}{
		{"before interval", time.Hour, time.Hour - time.Nanosecond, 2 * time.Hour, api.WORKERCOMMAND_IDLE},
		{"at interval", time.Hour, time.Hour, 2 * time.Hour, api.WORKERCOMMAND_IMPORT_DISKS},
		{"inside cutoff", time.Hour, 2 * time.Hour, limit - time.Nanosecond, api.WORKERCOMMAND_IDLE},
		{"at cutoff", time.Hour, 2 * time.Hour, limit, api.WORKERCOMMAND_IMPORT_DISKS},
		{"equal interval and limit", limit, limit, limit, api.WORKERCOMMAND_IMPORT_DISKS},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				now := time.Now().UTC()
				fx := forecastSnapshot()
				fx.configs["b1"] = resyncConfig(tc.interval)
				fx.windows = migration.Windows{forecastSlot("w", now.Add(tc.ahead), 0)}
				e := warmEntry(now)
				e.LastBackgroundSync = now.Add(-tc.elapsed)
				fx.vm("src", 1, true, e)
				fx.poll(t, false, tc.want)
			})
		})
	}
}

func TestBeginWorkerPoll_LargeWindowsNoWindowAfterSuccess(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Two disks at four sessions each fill the shared host with one copy.
		const source = `{"disk_library": "openvddk", "host_session_limit": 8, "nfc_sessions": 4}`
		config := resyncConfig(10 * time.Minute)
		cursors := &guardCursors{generation: "g1"}
		fx := &forecastFixture{
			sources: map[string]string{"src": source},
			targets: map[string]string{"tgt": `{}`},
			configs: map[string]api.BatchConfig{"b1": config, "b2": config},
			cursors: cursors,
		}

		e := migration.QueueEntry{
			BatchName:        "b1",
			MigrationStatus:  api.MIGRATIONSTATUS_IDLE,
			SourceHost:       "host-a",
			SourceHostReadAt: time.Now().UTC(),
			DiskLibrary:      api.DISKLIBRARY_OPENVDDK,
		}

		first := rankedVM(fx, 2, 2<<40, e)
		e.BatchName = "b2"
		second := rankedVM(fx, 2, 2<<40, e)
		svc, ok := fx.service(t).(migration.QueueService)
		require.True(t, ok)

		completeBackgroundCopy(t, svc, first, 0)
		completeBackgroundCopy(t, svc, second, 0)
		cursors.complete = map[string]string{"disk0": restoreChangeID, "disk1": restoreChangeID}

		time.Sleep(10 * time.Minute)
		hosts := map[uuid.UUID]string{first.InstanceUUID: e.SourceHost, second.InstanceUUID: e.SourceHost}
		require.NoError(t, svc.UpdateSourceHosts(t.Context(), hosts, time.Now().UTC()))

		cmd, _ := rankedPoll(t, svc, first.InstanceUUID)
		require.Equal(t, api.WORKERCOMMAND_FINALIZE_IMPORT, cmd)
		cmd, message := rankedPoll(t, svc, second.InstanceUUID)
		require.Equal(t, api.WORKERCOMMAND_IDLE, cmd)
		require.Contains(t, message, "host_session_limit")
	})
}
