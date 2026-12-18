package sqlite_test

import (
	"context"
	"database/sql"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	dbschema "github.com/FuturFusion/migration-manager/internal/db"
	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/migration/repo/sqlite"
	"github.com/FuturFusion/migration-manager/internal/migration/repo/sqlite/entities"
	"github.com/FuturFusion/migration-manager/internal/transaction"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// A worker already copying at schema version 29 has no known heartbeat capability (#470).
func TestQueueHeartbeatCapableUpgrade(t *testing.T) {
	ctx := t.Context()
	node, _, err := dbschema.OpenDatabase(t.TempDir(), false)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, node.Close()) })

	s := dbschema.Schema()
	s.Fresh("")
	s.Hook(func(ctx context.Context, version int, tx *sql.Tx) error {
		if version != 29 {
			return nil
		}

		_, err := tx.ExecContext(ctx, `
INSERT INTO sources (id, name, source_type, properties) VALUES (1, 'src', ?, ?);
INSERT INTO instances (id, uuid, last_update_from_source, source_id, overrides, properties)
    VALUES (1, ?, CURRENT_TIMESTAMP, 1, '{}', '{}');
INSERT INTO batches (id, name, status, status_message, include_expression, constraints, start_date, defaults, config)
    VALUES (1, 'batch', ?, '', 'true', '[]', CURRENT_TIMESTAMP, '{}', '{}');
INSERT INTO queue (id, instance_id, batch_id, migration_status, migration_status_message, import_stage,
                   secret_token, last_worker_status, placement, last_background_sync)
    VALUES (1, 1, 1, ?, '', 'background', ?, 0, '{}', CURRENT_TIMESTAMP);
`, api.SOURCETYPE_VMWARE, []byte("{}"), uuid.New(), api.BATCHSTATUS_RUNNING, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, uuid.New())
		return err
	})
	_, _, err = s.Ensure(node.DB)
	require.NoError(t, err)

	var capable bool
	err = node.DB.QueryRowContext(ctx, "SELECT heartbeat_capable FROM queue WHERE id = 1").Scan(&capable)
	require.NoError(t, err)
	require.False(t, capable)

	var identity string
	err = node.DB.QueryRowContext(ctx, "SELECT update_id FROM mmv2_schema_history WHERE version = 30").Scan(&identity)
	require.NoError(t, err)
	require.Equal(t, "mmv2:queue-heartbeat-capable", identity)
	_, _, err = dbschema.Schema().Ensure(node.DB)
	require.NoError(t, err)
}

func TestQueueCursorUpgrade(t *testing.T) {
	ctx := t.Context()
	node, _, err := dbschema.OpenDatabase(t.TempDir(), false)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, node.Close()) })

	id := uuid.New()
	s := dbschema.Schema()
	s.Fresh("")
	s.Hook(func(ctx context.Context, version int, tx *sql.Tx) error {
		if version != 24 {
			return nil
		}

		_, err := tx.ExecContext(ctx, `
INSERT INTO sources (id, name, source_type, properties) VALUES (1, 'src', ?, ?);
INSERT INTO instances (id, uuid, last_update_from_source, source_id, overrides, properties)
    VALUES (1, ?, CURRENT_TIMESTAMP, 1, '{}', '{}');
INSERT INTO batches (id, name, status, status_message, include_expression, constraints, start_date, defaults, config)
    VALUES (1, 'batch', ?, '', 'true', '[]', CURRENT_TIMESTAMP, '{}', '{}');
INSERT INTO queue (id, instance_id, batch_id, migration_status, migration_status_message, import_stage,
                   secret_token, last_worker_status, placement, last_background_sync)
    VALUES (1, 1, 1, ?, '', 'background', ?, 0, '{}', CURRENT_TIMESTAMP);
`, api.SOURCETYPE_VMWARE, []byte("{}"), id, api.BATCHSTATUS_RUNNING, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, uuid.New())
		return err
	})
	_, _, err = s.Ensure(node.DB)
	require.NoError(t, err)
	dump, err := s.Dump(node.DB)
	require.NoError(t, err)
	require.Equal(t, dbschema.FreshSchema(), "\n"+dump)

	check := func(seq, deliveries int) {
		t.Helper()
		var generation string
		var gotSeq, gotDeliveries, preview int
		err := node.DB.QueryRowContext(ctx, "SELECT cursor_generation, cursor_seq, cursor_deliveries, cursor_preview FROM queue WHERE id = 1").
			Scan(&generation, &gotSeq, &gotDeliveries, &preview)
		require.NoError(t, err)
		require.Empty(t, generation)
		require.Zero(t, preview)
		require.Equal(t, seq, gotSeq)
		require.Equal(t, deliveries, gotDeliveries)
	}

	check(0, 0)
	tx := transaction.Enable(node.DB)
	entities.PreparedStmts, err = entities.PrepareStmts(tx, false)
	require.NoError(t, err)
	instances := migration.NewInstanceService(sqlite.NewInstance(tx))
	batches := migration.NewBatchService(sqlite.NewBatch(tx), instances)
	sources := migration.NewSourceService(sqlite.NewSource(tx))
	svc := migration.NewQueueService(sqlite.NewQueue(tx), sqlite.NewQueueCursors(tx), batches, instances, sources, nil, nil)
	_, err = node.DB.ExecContext(ctx, "UPDATE queue SET cursor_preview = 1 WHERE id = 1")
	require.NoError(t, err)
	poll, err := svc.BeginWorkerPoll(ctx, id)
	require.NoError(t, err)
	defer poll.Abort()
	cmd := poll.Command()
	require.NoError(t, poll.Complete(ctx))
	require.Equal(t, api.WORKERCOMMAND_IMPORT_DISKS, cmd.Command)
	require.Nil(t, cmd.Cursor)
	_, err = svc.ProcessWorkerUpdate(ctx, id, api.WorkerResponse{
		Command: cmd.Command, ExecutionID: cmd.ExecutionID, Status: api.WORKERRESPONSE_CURSOR,
		Cursor: &api.CursorReport{Operation: api.CursorPreviewBegin, Seq: 1},
	})
	require.ErrorIs(t, err, migration.ErrOperationNotPermitted)
	check(1, 2)
	poll, err = svc.BeginWorkerPoll(ctx, id)
	require.NoError(t, err)
	defer poll.Abort()
	require.NoError(t, poll.Complete(ctx))
	check(2, 3)

	cursors := sqlite.NewQueueCursors(tx)
	cursor, err := cursors.Get(ctx, 1)
	require.NoError(t, err)
	require.False(t, cursor.ParkSeq.Valid)
	require.ErrorIs(t, cursors.SetPark(ctx, 1, 1), sql.ErrNoRows)
	require.NoError(t, cursors.SetPark(ctx, 1, 2))
	require.ErrorIs(t, cursors.SetPark(ctx, 1, 2), sql.ErrNoRows)
	require.ErrorIs(t, cursors.ClearPark(ctx, 1, 1), sql.ErrNoRows)
	entry, err := svc.GetByInstanceUUID(ctx, id)
	require.NoError(t, err)
	require.NoError(t, svc.Update(ctx, entry))
	cursor, err = cursors.Get(ctx, 1)
	require.NoError(t, err)
	require.True(t, cursor.Parked())
	require.NoError(t, cursors.ClearPark(ctx, 1, 2))
	require.ErrorIs(t, cursors.ClearPark(ctx, 1, 2), sql.ErrNoRows)
	require.NoError(t, cursors.SetPark(ctx, 1, 2))
	require.NoError(t, cursors.Invalidate(ctx, 1, "next"))
	cursor, err = cursors.Get(ctx, 1)
	require.NoError(t, err)
	require.False(t, cursor.ParkSeq.Valid)
	require.NoError(t, cursors.SetPark(ctx, 1, 3))
	require.NoError(t, cursors.RecordDelivery(ctx, 1, false, false))
	cursor, err = cursors.Get(ctx, 1)
	require.NoError(t, err)
	require.False(t, cursor.ParkSeq.Valid)
}
