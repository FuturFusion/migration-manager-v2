package queue

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"time"

	"github.com/google/uuid"

	"github.com/FuturFusion/migration-manager/internal/logger"
	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/transaction"
	"github.com/FuturFusion/migration-manager/internal/util"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// Handler handles interaction between services for the queue.
type Handler struct {
	batchLock util.IDLock[string]

	batch    migration.BatchService
	instance migration.InstanceService
	network  migration.NetworkService
	source   migration.SourceService
	target   migration.TargetService
	queue    migration.QueueService
	window   migration.WindowService

	workerUpdateCache *util.Cache[uuid.UUID, time.Time]

	// heartbeatSeen caches accepted heartbeats and cursor reports for this daemon. The queue entry keeps the
	// same evidence for the lifetime of the worker VM (#470).
	heartbeatSeen *util.Cache[uuid.UUID, bool]
}

// NewMigrationHandler creates a new handler for queued migrations.
func NewMigrationHandler(b migration.BatchService, i migration.InstanceService, n migration.NetworkService, s migration.SourceService, t migration.TargetService, q migration.QueueService, w migration.WindowService) *Handler {
	return &Handler{
		batchLock:         util.NewIDLock[string](),
		workerUpdateCache: util.NewCache[uuid.UUID, time.Time](),
		heartbeatSeen:     util.NewCache[uuid.UUID, bool](),

		batch:    b,
		instance: i,
		network:  n,
		source:   s,
		target:   t,
		queue:    q,
		window:   w,
	}
}

// MigrationState is a cache of all migration data for a batch, queued by instance.
type MigrationState struct {
	Batch migration.Batch

	Windows map[string]migration.Window

	Targets      map[uuid.UUID]migration.Target
	QueueEntries map[uuid.UUID]migration.QueueEntry
	Instances    map[uuid.UUID]migration.Instance
	Sources      map[uuid.UUID]migration.Source
}

type BatchMigrationState map[string]MigrationState

func (b BatchMigrationState) Queue() map[uuid.UUID]migration.QueueEntry {
	entries := map[uuid.UUID]migration.QueueEntry{}
	for _, s := range b {
		maps.Copy(entries, s.QueueEntries)
	}

	return entries
}

func (s *Handler) InitWorkerCache(initial map[uuid.UUID]time.Time) error {
	return s.workerUpdateCache.Replace(initial)
}

// RecordWorkerUpdate caches the last worker update that the corresponding instance has received.
func (s *Handler) RecordWorkerUpdate(instanceUUID uuid.UUID) {
	s.workerUpdateCache.Write(instanceUUID, time.Now().UTC(), nil)
}

func (s *Handler) LastWorkerUpdate(instanceUUID uuid.UUID) time.Time {
	lastUpdate, _ := s.workerUpdateCache.Read(instanceUUID)
	return lastUpdate
}

// RecordWorkerHeartbeat records contact and heartbeat capability after a heartbeat or cursor report commits.
func (s *Handler) RecordWorkerHeartbeat(instanceUUID uuid.UUID) {
	s.RecordWorkerUpdate(instanceUUID)
	s.heartbeatSeen.Write(instanceUUID, true, nil)
}

// HeartbeatSeen reports whether this daemon has cached a heartbeat or cursor report for the worker.
func (s *Handler) HeartbeatSeen(instanceUUID uuid.UUID) bool {
	seen, _ := s.heartbeatSeen.Read(instanceUUID)
	return seen
}

// RemoveFromCache removes the given instanceUUID from the worker cache.
func (s *Handler) RemoveFromCache(instanceUUID uuid.UUID) {
	s.workerUpdateCache.Delete(instanceUUID)
	s.heartbeatSeen.Delete(instanceUUID)
}

// GetMigrationState fetches all migration state information corresponding to the given batch status and migration status.
func (s *Handler) GetMigrationState(ctx context.Context, batchStatus api.BatchStatusType, migrationStatuses ...api.MigrationStatusType) (BatchMigrationState, error) {
	return s.migrationState(ctx, batchStatus, false, migrationStatuses...)
}

// GetFinalizationState fetches the migration state of the finalizer: the entries in WORKER_DONE, FINAL_IMPORT and
// POST_IMPORT. With expiredIdle it also returns each IDLE entry whose final copy completed and whose assigned migration
// window ended, so that the window deadline resets it (#18). Only a batch with an ended window reads its IDLE entries,
// and a failed read of them is logged and adds none.
func (s *Handler) GetFinalizationState(ctx context.Context, batchStatus api.BatchStatusType, expiredIdle bool) (BatchMigrationState, error) {
	return s.migrationState(ctx, batchStatus, expiredIdle, api.MIGRATIONSTATUS_WORKER_DONE, api.MIGRATIONSTATUS_FINAL_IMPORT, api.MIGRATIONSTATUS_POST_IMPORT)
}

// expiredIdleEntries returns the IDLE entries of the batches whose final copy completed and whose assigned window ended,
// with their instances. The caller holds a transaction.
func (s *Handler) expiredIdleEntries(ctx context.Context, batches migration.Batches, windowsByBatch map[string]map[string]migration.Window) (migration.QueueEntries, migration.Instances) {
	entries := make(migration.QueueEntries, 0, len(batches))
	for _, b := range batches {
		ended := false
		for _, w := range windowsByBatch[b.Name] {
			if w.Ended() {
				ended = true
				break
			}
		}

		if b.ResetSince.Valid || !ended {
			continue
		}

		idle, err := s.queue.GetAllByBatchAndState(ctx, b.Name, api.MIGRATIONSTATUS_IDLE)
		if err != nil {
			slog.Warn("Failed to read idle entries for migration window resets", slog.String("batch", b.Name), logger.Err(err))
			continue
		}

		for _, q := range idle {
			name := q.GetWindowName()
			if q.ImportStage != migration.IMPORTSTAGE_COMPLETE || q.WorkerRecoveryClaimed() || name == nil {
				continue
			}

			w, ok := windowsByBatch[b.Name][*name]
			if ok && w.Ended() {
				entries = append(entries, q)
			}
		}
	}

	if len(entries) == 0 {
		return nil, nil
	}

	instances, err := s.instance.GetAllQueued(ctx, entries)
	if err != nil {
		slog.Warn("Failed to read instances for migration window resets", logger.Err(err))
		return nil, nil
	}

	return entries, instances
}

func (s *Handler) migrationState(ctx context.Context, batchStatus api.BatchStatusType, expiredIdle bool, migrationStatuses ...api.MigrationStatusType) (BatchMigrationState, error) {
	migrationState := BatchMigrationState{}

	var entries migration.QueueEntries
	var batches migration.Batches
	var targets migration.Targets
	var sources migration.Sources
	var instances migration.Instances
	windowsByBatch := map[string]map[string]migration.Window{}
	err := transaction.Do(ctx, func(ctx context.Context) error {
		var err error
		entries, err = s.queue.GetAllByState(ctx, migrationStatuses...)
		if err != nil {
			return err
		}

		batches, err = s.batch.GetAllByState(ctx, batchStatus)
		if err != nil {
			return err
		}

		for _, b := range batches {
			if b.ResetSince.Valid {
				continue
			}

			if windowsByBatch[b.Name] == nil {
				windowsByBatch[b.Name] = map[string]migration.Window{}
			}

			windows, err := s.window.GetAllByBatch(ctx, b.Name)
			if err != nil {
				return err
			}

			for _, w := range windows {
				windowsByBatch[b.Name][w.Name] = w
			}
		}

		targets, err = s.target.GetAll(ctx)
		if err != nil {
			return err
		}

		sources, err = s.source.GetAll(ctx)
		if err != nil {
			return err
		}

		instances, err = s.instance.GetAllQueued(ctx, entries)
		if err != nil {
			return err
		}

		if expiredIdle {
			idle, idleInstances := s.expiredIdleEntries(ctx, batches, windowsByBatch)
			entries = append(entries, idle...)
			instances = append(instances, idleInstances...)
		}

		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("Failed to fetch records for migration state: %w", err)
	}

	queueMap := map[string]map[uuid.UUID]migration.QueueEntry{}
	for _, entry := range entries {
		if queueMap[entry.BatchName] == nil {
			queueMap[entry.BatchName] = map[uuid.UUID]migration.QueueEntry{}
		}

		queueMap[entry.BatchName][entry.InstanceUUID] = entry
	}

	batchMap := map[string]migration.Batch{}
	for _, b := range batches {
		_, ok := queueMap[b.Name]
		if ok && !b.ResetSince.Valid {
			batchMap[b.Name] = b
		}
	}

	srcMap := make(map[string]migration.Source, len(sources))
	for _, s := range sources {
		srcMap[s.Name] = s
	}

	tgtMap := make(map[string]migration.Target, len(targets))
	for _, t := range targets {
		tgtMap[t.Name] = t
	}

	for _, b := range batchMap {
		state := MigrationState{
			Batch:        b,
			Windows:      windowsByBatch[b.Name],
			QueueEntries: queueMap[b.Name],
			Instances:    map[uuid.UUID]migration.Instance{},
			Sources:      map[uuid.UUID]migration.Source{},
			Targets:      map[uuid.UUID]migration.Target{},
		}

		for _, inst := range instances {
			q, ok := state.QueueEntries[inst.UUID]
			if ok {
				state.Instances[inst.UUID] = inst
				state.Sources[inst.UUID] = srcMap[inst.Source]

				tgt, ok := tgtMap[q.Placement.TargetName]
				if ok {
					state.Targets[inst.UUID] = tgt
				}
			}
		}

		migrationState[b.Name] = state
	}

	return migrationState, nil
}
