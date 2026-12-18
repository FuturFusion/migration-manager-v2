package api

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"

	"github.com/FuturFusion/migration-manager/internal/logger"
	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// The stall rule of the worker watchdog (#266): a worker that is in contact but reports no progress for the limit of
// its current stage is restarted or stopped like a silent worker. The progress comes with the heartbeats of a worker
// that knows the WorkerProgress contract; an older worker has no stall rule. Detection counts from the last progress
// that the migration manager observed: a bounded retry replay of a copy is progress and delays it.

// stallLimit is the time without progress after which the watchdog warns, and after which it recovers the worker.
type stallLimit struct {
	warn    time.Duration
	recover time.Duration
}

// workerStallLimits are the limits of each stage. They are conservative until the lab measures the longest healthy
// gap of each stage; a stage that is not in the table has no stall rule.
var workerStallLimits = map[string]stallLimit{
	api.WorkerStagePrepare:     {warn: 30 * time.Minute, recover: 60 * time.Minute},
	api.WorkerStageVCenterTask: {warn: 60 * time.Minute, recover: 240 * time.Minute},
	api.WorkerStageCopy:        {warn: 15 * time.Minute, recover: 30 * time.Minute},
	api.WorkerStagePreview:     {warn: 60 * time.Minute, recover: 240 * time.Minute},
	api.WorkerStageConvert:     {warn: 60 * time.Minute, recover: 240 * time.Minute},
	api.WorkerStageSync:        {warn: 15 * time.Minute, recover: 60 * time.Minute},
}

// stallRestartCaps is the number of stall restarts in one visit of each phase. A further stall stops the worker: a
// final import has its source off, so its second stall ends the outage; a conversion is never repeated.
var stallRestartCaps = map[api.MigrationStatusType]int{
	api.MIGRATIONSTATUS_BACKGROUND_IMPORT: 3,
	api.MIGRATIONSTATUS_FINAL_IMPORT:      1,
	api.MIGRATIONSTATUS_POST_IMPORT:       0,
}

// workerProgressRegistry is the progress registry of the queue service.
type workerProgressRegistry interface {
	WorkerProgress(id uuid.UUID) (migration.WorkerProgressObservation, bool)
	WarnWorkerStall(id uuid.UUID, observed migration.WorkerProgressObservation) bool
	StallRestarts(id uuid.UUID, visit migration.WorkerVisit) int
	ConsumeStallRestart(id uuid.UUID, visit migration.WorkerVisit)
}

// workerDispatchRegistry is independent of heartbeat and progress support.
type workerDispatchRegistry interface {
	DispatchesExhausted(id uuid.UUID, visit migration.WorkerVisit) (int, bool)
}

// stallCandidate returns the progress observation of the worker of q when the stall rule applies to it: an active
// command, a worker that was in contact recently, and progress of the current execution and visit with a known stage.
func (d *Daemon) stallCandidate(q migration.QueueEntry) (migration.WorkerProgressObservation, stallLimit, bool) {
	_, watched := stallRestartCaps[q.MigrationStatus]
	registry, ok := d.queue.(workerProgressRegistry)
	if !watched || !ok {
		return migration.WorkerProgressObservation{}, stallLimit{}, false
	}

	// A worker that is not in contact belongs to the silence rule.
	contact := d.queueHandler.LastWorkerUpdate(q.InstanceUUID)
	if contact.IsZero() || watchdogNow().Sub(contact) >= workerRestartSilence {
		return migration.WorkerProgressObservation{}, stallLimit{}, false
	}

	observation, ok := registry.WorkerProgress(q.InstanceUUID)
	if !ok || observation.Visit != migration.VisitOf(q) {
		return migration.WorkerProgressObservation{}, stallLimit{}, false
	}

	limit, ok := workerStallLimits[observation.Stage]
	return observation, limit, ok
}

// stalled reports whether observation is a stall: no progress for the recovery limit, confirmed by a heartbeat at or
// after the limit.
func stalled(observation migration.WorkerProgressObservation, limit stallLimit) bool {
	return watchdogNow().Sub(observation.LastProgress) >= limit.recover && observation.LastSample.Sub(observation.LastProgress) >= limit.recover
}

// checkWorkerStall warns about a worker that is in contact but makes no progress, and recovers it at the limit of its
// stage.
func (d *Daemon) checkWorkerStall(ctx context.Context, q migration.QueueEntry) {
	observation, limit, ok := d.stallCandidate(q)
	if !ok {
		return
	}

	gap := watchdogNow().Sub(observation.LastProgress)
	registry, ok := d.queue.(workerProgressRegistry)
	if ok && gap >= limit.warn && registry.WarnWorkerStall(q.InstanceUUID, observation) {
		slog.Warn("A migration worker is in contact but makes no progress", slog.String("instance", q.InstanceUUID.String()), slog.String("stage", observation.Stage), slog.Duration("gap", gap), slog.Duration("limit", limit.recover))
	}

	if !stalled(observation, limit) {
		return
	}

	err := d.handleStalledWorker(ctx, q, observation)
	if err == nil {
		err = d.restoreIfPending(ctx, q.InstanceUUID)
	}

	if err != nil {
		slog.Error("Failed to recover a stalled migration worker", slog.String("instance", q.InstanceUUID.String()), logger.Err(err))
	}
}

// handleStalledWorker rechecks exhaustion first. Progress cancels only the stall decision.
// A replacement execution must establish its own stall.
func (d *Daemon) handleStalledWorker(ctx context.Context, observed migration.QueueEntry, observation migration.WorkerProgressObservation) error {
	return d.handleWorkerRecovery(ctx, observed, func(q migration.QueueEntry) workerDecision {
		id := q.InstanceUUID
		current, limit, ok := d.stallCandidate(q)
		if !ok || !current.SameEpisode(observation) || !stalled(current, limit) {
			return workerDecision{}
		}

		registry, ok := d.queue.(workerProgressRegistry)
		if !ok {
			return workerDecision{}
		}

		visit := migration.VisitOf(q)
		return workerDecision{
			reason:  fmt.Sprintf("still in contact, no progress for %s in %s", watchdogNow().Sub(current.LastProgress).Round(time.Second), current.Stage),
			restart: registry.StallRestarts(id, visit) < stallRestartCaps[q.MigrationStatus],
			charge:  func() { registry.ConsumeStallRestart(id, visit) },
		}
	})
}
