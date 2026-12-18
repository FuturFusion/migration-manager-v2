package sqlite_test

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	dbschema "github.com/FuturFusion/migration-manager/internal/db"
	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/migration/repo/sqlite"
	"github.com/FuturFusion/migration-manager/internal/migration/repo/sqlite/entities"
	"github.com/FuturFusion/migration-manager/internal/transaction"
	"github.com/FuturFusion/migration-manager/shared/api"
)

type queueWindowFixture struct {
	db        *sql.DB
	queue     migration.QueueRepo
	cursors   migration.CursorRepo
	instances migration.InstanceRepo
	batches   migration.BatchRepo
	windows   migration.WindowRepo
}

func newQueueWindowFixture(t *testing.T) *queueWindowFixture {
	t.Helper()
	ctx := t.Context()
	node, _, err := dbschema.OpenDatabase(t.TempDir(), true)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, node.Close()) })

	tx := transaction.Enable(node.DB)
	entities.PreparedStmts, err = entities.PrepareStmts(tx, false)
	require.NoError(t, err)

	f := &queueWindowFixture{
		db:        node.DB,
		queue:     sqlite.NewQueue(tx),
		cursors:   sqlite.NewQueueCursors(tx),
		instances: sqlite.NewInstance(tx),
		batches:   sqlite.NewBatch(tx),
		windows:   sqlite.NewMigrationWindow(tx),
	}

	_, err = sqlite.NewSource(tx).Create(ctx, testSource)
	require.NoError(t, err)

	for _, instance := range []migration.Instance{instanceA, instanceB} {
		_, err = f.instances.Create(ctx, instance)
		require.NoError(t, err)
	}

	for _, name := range []string{"a", "b"} {
		_, err = f.batches.Create(ctx, migration.Batch{Name: name, Status: api.BATCHSTATUS_RUNNING, IncludeExpression: "true"})
		require.NoError(t, err)
	}

	return f
}

func (f *queueWindowFixture) addWindows(t *testing.T, batch string, names ...string) map[string]int64 {
	t.Helper()
	ids := make(map[string]int64, len(names))
	for i, name := range names {
		id, err := f.windows.Create(t.Context(), migration.Window{
			Name:  name,
			Batch: batch,
			Start: time.Unix(int64(i+1), 0).UTC(),
		})
		require.NoError(t, err)
		ids[name] = id
	}

	return ids
}

func queueWindowEntry(id uuid.UUID, batch, name string) migration.QueueEntry {
	entry := qA
	entry.InstanceUUID = id
	entry.BatchName = batch
	entry.SecretToken = uuid.New()
	entry.DiskLibrary = api.DISKLIBRARY_VMWARE
	entry.MigrationWindowName = sql.NullString{String: name, Valid: name != ""}
	return entry
}

func (f *queueWindowFixture) create(t *testing.T, entry migration.QueueEntry) migration.QueueEntry {
	t.Helper()
	id, err := f.queue.Create(t.Context(), entry)
	require.NoError(t, err)
	require.Positive(t, id)
	entry.ID = id
	return entry
}

func (f *queueWindowFixture) check(t *testing.T, want migration.QueueEntry, wantWindowID int64) {
	t.Helper()
	ctx := t.Context()
	got, err := f.queue.GetByInstanceUUID(ctx, want.InstanceUUID)
	require.NoError(t, err)
	require.Equal(t, want, *got)

	var batchID int64
	var windowID, windowBatchID sql.NullInt64
	err = f.db.QueryRowContext(ctx, `SELECT q.batch_id, q.migration_window_id, w.batch_id
FROM queue AS q LEFT JOIN migration_windows AS w ON w.id = q.migration_window_id
WHERE q.id = ?`, want.ID).Scan(&batchID, &windowID, &windowBatchID)
	require.NoError(t, err)
	if !want.MigrationWindowName.Valid {
		require.False(t, windowID.Valid)
		return
	}

	require.Equal(t, sql.NullInt64{Int64: wantWindowID, Valid: true}, windowID)
	require.Equal(t, sql.NullInt64{Int64: batchID, Valid: true}, windowBatchID)
}

func TestQueueWindowByBatch(t *testing.T) {
	for _, order := range [][2]string{{"a", "b"}, {"b", "a"}} {
		t.Run(order[0]+" first", func(t *testing.T) {
			f := newQueueWindowFixture(t)
			ids := map[string]map[string]int64{}
			for _, batch := range order {
				ids[batch] = f.addWindows(t, batch, "early", "late")
			}

			a := f.create(t, queueWindowEntry(instanceAUUID, "a", "early"))
			second := queueWindowEntry(instanceBUUID, "b", "early")
			second.ID = a.ID
			b := f.create(t, second)
			check := func() {
				t.Helper()
				f.check(t, a, ids[a.BatchName][a.MigrationWindowName.String])
				f.check(t, b, ids[b.BatchName][b.MigrationWindowName.String])
			}

			check()
			exercise := func(entry *migration.QueueEntry, suppliedID int64, destination string) {
				t.Helper()
				update := func() {
					t.Helper()
					input := *entry
					input.ID = suppliedID
					require.NoError(t, f.queue.Update(t.Context(), input))
					check()
				}

				entry.MigrationWindowName = sql.NullString{}
				update()
				entry.MigrationWindowName = sql.NullString{String: "early", Valid: true}
				update()
				entry.MigrationWindowName.String = "late"
				update()
				entry.BackgroundPasses++
				update()
				entry.BatchName = destination
				update()
			}

			exercise(&a, 0, "b")
			exercise(&b, 0, "a")
			exercise(&a, b.ID, "a")
			exercise(&b, a.ID, "b")
		})
	}
}

func TestQueueWindowInstanceUpdate(t *testing.T) {
	f := newQueueWindowFixture(t)
	f.addWindows(t, "a", "shared")
	ids := f.addWindows(t, "b", "shared")
	entry := queueWindowEntry(instanceBUUID, "b", "shared")
	entry.FinalPowerCheckPending = true
	entry = f.create(t, entry)
	f.check(t, entry, ids["shared"])

	entry.Placement.Running = true
	entry.FinalPowerCheckPending = false
	require.NoError(t, f.instances.UpdateQueueEntry(t.Context(), entry))
	f.check(t, entry, ids["shared"])
}

func TestQueueWindowForeignOnly(t *testing.T) {
	f := newQueueWindowFixture(t)
	f.addWindows(t, "a", "foreign")
	ids := f.addWindows(t, "b", "local")
	entry := f.create(t, queueWindowEntry(instanceBUUID, "b", "foreign"))
	entry.MigrationWindowName = sql.NullString{}
	f.check(t, entry, 0)

	entry.MigrationWindowName = sql.NullString{String: "local", Valid: true}
	require.NoError(t, f.queue.Update(t.Context(), entry))
	f.check(t, entry, ids["local"])

	entry.MigrationWindowName.String = "foreign"
	require.NoError(t, f.queue.Update(t.Context(), entry))
	entry.MigrationWindowName = sql.NullString{}
	f.check(t, entry, 0)
}

func TestQueueWindowNullWrites(t *testing.T) {
	ctx := t.Context()
	f := newQueueWindowFixture(t)
	_, err := f.db.ExecContext(ctx, `
CREATE TEMP TABLE queue_writes (inserts INTEGER, updates INTEGER);
INSERT INTO queue_writes VALUES (0, 0);
CREATE TEMP TRIGGER count_queue_insert AFTER INSERT ON main.queue
BEGIN
    UPDATE queue_writes SET inserts = inserts + 1;
END;
CREATE TEMP TRIGGER count_queue_update AFTER UPDATE ON main.queue
BEGIN
    UPDATE queue_writes SET updates = updates + 1;
END;`)
	require.NoError(t, err)

	entry := queueWindowEntry(instanceAUUID, "a", "")
	entry.SourceHost = "host-1"
	entry.SourceHostReadAt = time.Unix(100, 0).UTC()
	entry.BackgroundPasses = 2
	entry.LastPassChangedBytes = sql.NullInt64{Int64: 2147483648, Valid: true}
	entry.HeartbeatCapable = true
	entry = f.create(t, entry)
	check := func(inserts, updates int) {
		t.Helper()
		var gotInserts, gotUpdates int
		err := f.db.QueryRowContext(ctx, "SELECT inserts, updates FROM queue_writes").Scan(&gotInserts, &gotUpdates)
		require.NoError(t, err)
		require.Equal(t, inserts, gotInserts)
		require.Equal(t, updates, gotUpdates)
		f.check(t, entry, 0)

		cursor, err := f.cursors.Get(ctx, entry.ID)
		require.NoError(t, err)
		require.Equal(t, migration.QueueCursor{}, cursor)
	}

	check(1, 0)
	entry.MigrationStatus = api.MIGRATIONSTATUS_BACKGROUND_IMPORT
	entry.ChargedHost = entry.SourceHost
	entry.ChargedSessions = 2
	require.NoError(t, f.queue.Update(ctx, entry))
	check(1, 1)

	entry.Placement.Running = true
	require.NoError(t, f.instances.UpdateQueueEntry(ctx, entry))
	check(1, 2)

	ids := f.addWindows(t, "a", "shared")
	for _, update := range []func(context.Context, migration.QueueEntry) error{f.queue.Update, f.instances.UpdateQueueEntry} {
		entry.MigrationWindowName = sql.NullString{String: "shared", Valid: true}
		require.NoError(t, f.queue.Update(ctx, entry))
		f.check(t, entry, ids["shared"])

		_, err = f.db.ExecContext(ctx, "UPDATE queue_writes SET inserts = 0, updates = 0")
		require.NoError(t, err)
		entry.MigrationWindowName.Valid = false
		require.NoError(t, update(ctx, entry))
		entry.MigrationWindowName = sql.NullString{}
		check(0, 1)
	}
}

func TestQueueWindowRepair(t *testing.T) {
	ctx := t.Context()
	f := newQueueWindowFixture(t)
	a := f.addWindows(t, "a", "shared")
	b := f.addWindows(t, "b", "shared")
	entry := f.create(t, queueWindowEntry(instanceBUUID, "b", ""))
	_, err := f.db.ExecContext(ctx, "UPDATE queue SET migration_window_id = ? WHERE id = ?", a["shared"], entry.ID)
	require.NoError(t, err)

	got, err := f.queue.GetByInstanceUUID(ctx, entry.InstanceUUID)
	require.NoError(t, err)
	require.Equal(t, sql.NullString{String: "shared", Valid: true}, got.MigrationWindowName)
	got.SourceHost = "host-2"
	got.SourceHostReadAt = time.Unix(200, 0).UTC()
	require.NoError(t, f.queue.Update(ctx, *got))
	f.check(t, *got, b["shared"])
}

func TestQueueWindowDeleteIsolation(t *testing.T) {
	for _, remove := range []string{"window", "batch"} {
		t.Run(remove, func(t *testing.T) {
			ctx := t.Context()
			f := newQueueWindowFixture(t)
			var enabled int
			err := f.db.QueryRowContext(ctx, "PRAGMA foreign_keys").Scan(&enabled)
			require.NoError(t, err)
			require.Equal(t, 1, enabled)

			a := f.addWindows(t, "a", "shared")
			b := f.addWindows(t, "b", "shared")
			entry := f.create(t, queueWindowEntry(instanceBUUID, "b", "shared"))
			f.check(t, entry, b["shared"])

			if remove == "window" {
				require.NoError(t, f.windows.DeleteByNameAndBatch(ctx, "shared", "a"))
			} else {
				require.NoError(t, f.batches.DeleteByName(ctx, "a"))
				_, err = f.batches.GetByName(ctx, "a")
				require.ErrorIs(t, err, migration.ErrNotFound)
			}

			var count int
			err = f.db.QueryRowContext(ctx, "SELECT count(*) FROM migration_windows WHERE id = ?", a["shared"]).Scan(&count)
			require.NoError(t, err)
			require.Zero(t, count)
			f.check(t, entry, b["shared"])
		})
	}
}

func TestQueueWindowRollback(t *testing.T) {
	for _, tc := range []struct {
		name  string
		raise string
		want  string
	}{
		{"abort", "RAISE(ABORT, 'injected assignment failure')", "injected assignment failure"},
		{"ignore", "RAISE(IGNORE)", "updated 0 queue rows instead of 1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			f := newQueueWindowFixture(t)
			a := f.addWindows(t, "a", "shared")
			f.addWindows(t, "b", "shared")
			before := f.create(t, queueWindowEntry(instanceAUUID, "a", "shared"))
			f.check(t, before, a["shared"])

			_, err := f.db.ExecContext(ctx, `
CREATE TEMP TABLE original_queue AS SELECT * FROM queue;
CREATE TEMP TRIGGER reject_assignment BEFORE UPDATE OF migration_window_id ON main.queue
WHEN OLD.migration_window_id IS NULL AND NEW.migration_window_id IS NOT NULL
BEGIN
    SELECT `+tc.raise+`;
END;`)
			require.NoError(t, err)

			check := func(err error) {
				t.Helper()
				require.ErrorContains(t, err, tc.want)
				require.NotErrorIs(t, err, sql.ErrNoRows)
				f.check(t, before, a["shared"])

				var changed, sentinels int
				err = f.db.QueryRowContext(ctx, `SELECT
    (SELECT count(*) FROM (SELECT * FROM queue EXCEPT SELECT * FROM original_queue)),
    (SELECT count(*) FROM batches WHERE name = 'sentinel')`).Scan(&changed, &sentinels)
				require.NoError(t, err)
				require.Zero(t, changed)
				require.Zero(t, sentinels)
			}

			run := func(write func(context.Context) error) {
				t.Helper()
				check(write(ctx))
				err := transaction.Do(ctx, func(ctx context.Context) error {
					_, err := f.batches.Create(ctx, migration.Batch{Name: "sentinel"})
					if err != nil {
						return err
					}

					return write(ctx)
				})
				check(err)
			}

			var ids []int64
			run(func(ctx context.Context) error {
				id, err := f.queue.Create(ctx, queueWindowEntry(instanceBUUID, "b", "shared"))
				ids = append(ids, id)
				return err
			})
			require.Equal(t, []int64{-1, -1}, ids)

			after := before
			after.BatchName = "b"
			after.MigrationStatus = api.MIGRATIONSTATUS_FINAL_IMPORT
			after.MigrationStatusMessage = "dispatch"
			after.ChargedHost = "host-2"
			after.ChargedSessions = 2
			after.FinalPowerCheckPending = true
			after.Placement.Running = true
			run(func(ctx context.Context) error {
				return f.queue.Update(ctx, after)
			})
			run(func(ctx context.Context) error {
				return f.instances.UpdateQueueEntry(ctx, after)
			})
		})
	}
}
