package sqlite

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/google/uuid"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/migration/repo"
	"github.com/FuturFusion/migration-manager/internal/migration/repo/sqlite/entities"
	"github.com/FuturFusion/migration-manager/internal/transaction"
	"github.com/FuturFusion/migration-manager/shared/api"
)

type queue struct {
	db repo.DBTX
}

var _ migration.QueueRepo = &queue{}

func NewQueue(db repo.DBTX) *queue {
	return &queue{
		db: db,
	}
}

func (q queue) Create(ctx context.Context, queue migration.QueueEntry) (int64, error) {
	if !queue.MigrationWindowName.Valid {
		return entities.CreateQueueEntry(ctx, transaction.GetDBTX(ctx, q.db), queue)
	}

	var id int64
	err := transaction.ForceTx(ctx, transaction.GetDBTX(ctx, q.db), func(ctx context.Context, tx transaction.TX) error {
		var err error
		id, err = writeQueueEntry(ctx, tx, queue, true)
		return err
	})
	if err != nil {
		return -1, err
	}

	return id, nil
}

func (q queue) GetAll(ctx context.Context) (migration.QueueEntries, error) {
	return entities.GetQueueEntries(ctx, transaction.GetDBTX(ctx, q.db))
}

func (q queue) GetAllByState(ctx context.Context, status ...api.MigrationStatusType) (migration.QueueEntries, error) {
	filters := make([]entities.QueueEntryFilter, 0, len(status))
	for _, s := range status {
		filters = append(filters, entities.QueueEntryFilter{MigrationStatus: &s})
	}

	return entities.GetQueueEntries(ctx, transaction.GetDBTX(ctx, q.db), filters...)
}

func (q queue) GetAllByBatch(ctx context.Context, batch string) (migration.QueueEntries, error) {
	return entities.GetQueueEntries(ctx, transaction.GetDBTX(ctx, q.db), entities.QueueEntryFilter{BatchName: &batch})
}

func (q queue) GetAllByBatchAndState(ctx context.Context, batch string, statuses ...api.MigrationStatusType) (migration.QueueEntries, error) {
	filters := make([]entities.QueueEntryFilter, 0, len(statuses))
	for _, s := range statuses {
		filters = append(filters, entities.QueueEntryFilter{BatchName: &batch, MigrationStatus: &s})
	}

	return entities.GetQueueEntries(ctx, transaction.GetDBTX(ctx, q.db), filters...)
}

func (q queue) GetAllNeedingImport(ctx context.Context, batch string, importStage migration.ImportStage) (migration.QueueEntries, error) {
	return entities.GetQueueEntries(ctx, transaction.GetDBTX(ctx, q.db), entities.QueueEntryFilter{ImportStage: &importStage})
}

func (q queue) GetByInstanceUUID(ctx context.Context, id uuid.UUID) (*migration.QueueEntry, error) {
	return entities.GetQueueEntry(ctx, transaction.GetDBTX(ctx, q.db), id)
}

func (q queue) Update(ctx context.Context, entry migration.QueueEntry) error {
	return transaction.ForceTx(ctx, transaction.GetDBTX(ctx, q.db), func(ctx context.Context, tx transaction.TX) error {
		_, err := writeQueueEntry(ctx, tx, entry, false)
		return err
	})
}

func writeQueueEntry(ctx context.Context, tx transaction.TX, entry migration.QueueEntry, create bool) (int64, error) {
	// The generated lookup cannot distinguish windows with the same name in different batches.
	window := entry.MigrationWindowName
	if window.Valid {
		entry.MigrationWindowName = sql.NullString{}
	}

	var id int64
	var err error
	if create {
		id, err = entities.CreateQueueEntry(ctx, tx, entry)
	} else {
		err = entities.UpdateQueueEntry(ctx, tx, entry.InstanceUUID, entry)
	}

	if err != nil {
		return -1, err
	}

	if !window.Valid {
		return id, nil
	}

	// Resolve the name against the batch just written, including when an update moves the entry.
	const assign = `
UPDATE queue
SET migration_window_id = (
    SELECT migration_windows.id
    FROM migration_windows
    WHERE migration_windows.name = ?
      AND migration_windows.batch_id = queue.batch_id
)
`
	var result sql.Result
	if create {
		result, err = tx.ExecContext(ctx, assign+"WHERE id = ?", window.String, id)
	} else {
		result, err = tx.ExecContext(ctx, assign+`WHERE instance_id = (
    SELECT instances.id FROM instances WHERE instances.uuid = ?
)`, window.String, entry.InstanceUUID)
	}

	if err != nil {
		return -1, fmt.Errorf("Failed to assign migration window %q to instance %q: %w", window.String, entry.InstanceUUID, err)
	}

	n, err := result.RowsAffected()
	if err != nil {
		return -1, fmt.Errorf("Failed to fetch affected rows for migration window assignment: %w", err)
	}

	if n != 1 {
		return -1, fmt.Errorf("Migration window assignment updated %d queue rows instead of 1", n)
	}

	return id, nil
}

func (q queue) MarkHeartbeatCapable(ctx context.Context, queueID int64) error {
	tx := transaction.GetDBTX(ctx, q.db)
	return updateCursorQueue(ctx, tx, "UPDATE queue SET heartbeat_capable = 1 WHERE id = ?", queueID)
}

func (q queue) DeleteByUUID(ctx context.Context, id uuid.UUID) error {
	return entities.DeleteQueueEntry(ctx, transaction.GetDBTX(ctx, q.db), id)
}

func (q queue) DeleteAllByBatch(ctx context.Context, batch string) error {
	return entities.DeleteQueueEntries(ctx, transaction.GetDBTX(ctx, q.db), batch)
}
