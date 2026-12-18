package sqlite

import (
	"context"
	"database/sql"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/migration/repo"
	"github.com/FuturFusion/migration-manager/internal/transaction"
)

type queueCursors struct {
	db repo.DBTX
}

var _ migration.CursorRepo = &queueCursors{}

func NewQueueCursors(db repo.DBTX) *queueCursors {
	return &queueCursors{db: db}
}

func (c queueCursors) Get(ctx context.Context, queueID int64) (migration.QueueCursor, error) {
	tx := transaction.GetDBTX(ctx, c.db)
	var cursor migration.QueueCursor
	err := tx.QueryRowContext(ctx, `SELECT cursor_seq, cursor_generation, cursor_deliveries, cursor_preview, cursor_park_seq
FROM queue WHERE id = ?`, queueID).Scan(&cursor.Seq, &cursor.Generation, &cursor.Deliveries, &cursor.Preview, &cursor.ParkSeq)
	return cursor, err
}

func (c queueCursors) SetPark(ctx context.Context, queueID int64, seq int64) error {
	tx := transaction.GetDBTX(ctx, c.db)
	return updateCursorQueue(ctx, tx, `UPDATE queue SET cursor_park_seq = ?
WHERE id = ? AND cursor_seq = ? AND cursor_park_seq IS NULL`, seq, queueID, seq)
}

func (c queueCursors) ClearPark(ctx context.Context, queueID int64, seq int64) error {
	tx := transaction.GetDBTX(ctx, c.db)
	return updateCursorQueue(ctx, tx, `UPDATE queue SET cursor_park_seq = NULL
WHERE id = ? AND cursor_seq = ? AND cursor_park_seq = ?`, queueID, seq, seq)
}

// A copy already running at upgrade has zero recorded deliveries.
func (c queueCursors) RecordDelivery(ctx context.Context, queueID int64, resend, invalidated bool) error {
	// A preview invalidation in this transaction already advanced the sequence.
	tx := transaction.GetDBTX(ctx, c.db)
	return updateCursorQueue(ctx, tx, `
UPDATE queue SET cursor_seq = cursor_seq + CASE WHEN ? THEN 0 ELSE 1 END,
    cursor_park_seq = NULL,
    cursor_deliveries = CASE WHEN ? THEN max(2, cursor_deliveries + 1) ELSE 1 END
WHERE id = ?`, invalidated, resend, queueID)
}

func (c queueCursors) Deliveries(ctx context.Context, queueID int64) (int64, error) {
	tx := transaction.GetDBTX(ctx, c.db)
	var count int64
	err := tx.QueryRowContext(ctx, "SELECT cursor_deliveries FROM queue WHERE id = ?", queueID).Scan(&count)
	return count, err
}

// Only creation replaces the generation. Every invalidation fences earlier deliveries.
func (c queueCursors) Invalidate(ctx context.Context, queueID int64, newGeneration string) error {
	return transaction.ForceTx(ctx, transaction.GetDBTX(ctx, c.db), func(ctx context.Context, tx transaction.TX) error {
		err := updateCursorQueue(ctx, tx, `
UPDATE queue SET cursor_seq = cursor_seq + 1, cursor_preview = 0,
    cursor_park_seq = NULL,
    cursor_generation = coalesce(nullif(?, ''), cursor_generation)
WHERE id = ?`, newGeneration, queueID)
		if err != nil {
			return err
		}

		_, err = tx.ExecContext(ctx, "DELETE FROM queue_cursors WHERE queue_id = ?", queueID)
		return err
	})
}

func (c queueCursors) SetPreview(ctx context.Context, queueID int64, open bool) error {
	tx := transaction.GetDBTX(ctx, c.db)
	return updateCursorQueue(ctx, tx, "UPDATE queue SET cursor_preview = ? WHERE id = ?", open, queueID)
}

func (c queueCursors) Complete(ctx context.Context, queueID int64, generation string) (map[string]string, error) {
	tx := transaction.GetDBTX(ctx, c.db)
	rows, err := tx.QueryContext(ctx, `SELECT source_disk, change_id FROM queue_cursors
WHERE queue_id = ? AND generation = ? AND version = 1 AND state = 'COMPLETE'`, queueID, generation)
	if err != nil {
		return nil, err
	}

	defer func() { _ = rows.Close() }()
	disks := map[string]string{}
	for rows.Next() {
		var name, changeID string
		err := rows.Scan(&name, &changeID)
		if err != nil {
			return nil, err
		}

		disks[name] = changeID
	}

	return disks, rows.Err()
}

// Skip even the insert attempt when the worker retries a report whose acknowledgement was lost.
func (c queueCursors) Publish(ctx context.Context, disk migration.DiskCursor) error {
	tx := transaction.GetDBTX(ctx, c.db)
	_, err := tx.ExecContext(ctx, `
INSERT INTO queue_cursors (queue_id, source_disk, state, change_id, generation, publish_seq, version, revision)
SELECT ?1, ?2, ?3, ?4, ?5, ?6, 1, 1
WHERE NOT EXISTS (
    SELECT 1 FROM queue_cursors WHERE queue_id = ?1 AND source_disk = ?2 AND state = ?3
        AND change_id = ?4 AND generation = ?5 AND publish_seq = ?6 AND version = 1 AND high_water IS NULL
)
ON CONFLICT(queue_id, source_disk) DO UPDATE SET
    state = excluded.state, change_id = excluded.change_id, generation = excluded.generation,
    publish_seq = excluded.publish_seq, version = excluded.version, revision = queue_cursors.revision + 1,
    high_water = NULL`, disk.QueueID, disk.SourceDisk, disk.State, disk.ChangeID, disk.Generation, disk.PublishSeq)
	return err
}

func updateCursorQueue(ctx context.Context, tx repo.DBTX, query string, args ...any) error {
	result, err := tx.ExecContext(ctx, query, args...)
	if err != nil {
		return err
	}

	n, err := result.RowsAffected()
	if err != nil {
		return err
	}

	if n != 1 {
		return sql.ErrNoRows
	}

	return nil
}
