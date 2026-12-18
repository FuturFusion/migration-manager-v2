package api

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	incusAPI "github.com/lxc/incus/v7/shared/api"

	"github.com/FuturFusion/migration-manager/internal/logger"
	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/internal/target"
	"github.com/FuturFusion/migration-manager/internal/transaction"
	"github.com/FuturFusion/migration-manager/internal/util"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// The worker watchdog finds workers that stopped contacting the migration manager. Contact is any accepted poll or
// update; an active command sends a heartbeat. After workerRestartSilence the watchdog restarts the worker (stage 1);
// after workerRecoverySilence, or when the restart fails, it stops the worker and ends the migration in ERROR (stage 2).
// The post-import step is never repeated, so a silent post-import worker goes to stage 2 at its limit.
var (
	workerWatchdogInterval = 10 * time.Second

	workerRestartSilence      = 5 * time.Minute
	workerRecoverySilence     = 15 * time.Minute
	postImportRecoverySilence = 15 * time.Minute

	// An active command gets the long limits until this worker VM has sent an accepted heartbeat or cursor report.
	// The queue entry preserves that evidence across daemon restarts (#470).
	legacyRestartSilence  = 60 * time.Minute
	legacyRecoverySilence = 120 * time.Minute

	// workerStageTimeout bounds one attempt against the target (a restart, a service stop, a forced stop) or the source.
	workerStageTimeout = 30 * time.Second

	// sourceRestoreSettle is how long the source VM must be seen powered on before a restore counts as done: a guest
	// shutdown that the stopped worker started can still turn the VM off within this time.
	sourceRestoreSettle = 10 * time.Minute

	// watchdogNow is the clock of the worker watchdog; tests replace it.
	watchdogNow = func() time.Time { return time.Now().UTC() }

	// restoreNow is the clock of the restore settle. It keeps the monotonic reading, so a jump of the host clock
	// cannot shorten the settle; the first-ON time lives only in memory (#451). Tests replace it.
	restoreNow = time.Now
)

// WorkerWatchdogTask is the periodic task of the worker watchdog.
const WorkerWatchdogTask Task = "worker-watchdog"

// An unclaimed restore belongs to the bit-4 episode, independent of the owner.
type restoreKey struct {
	instance uuid.UUID
	queueID  int64
	token    uuid.UUID
	claim    sql.NullTime
}

func restoreFor(q migration.QueueEntry) restoreKey {
	var claim sql.NullTime
	if q.WorkerRecoverySince.Valid {
		claim = sql.NullTime{Time: q.WorkerRecoverySince.Time.UTC(), Valid: true}
	}

	return restoreKey{q.InstanceUUID, q.ID, q.SecretToken, claim}
}

type retryKey struct {
	attempt restoreKey
	duty    int
}

// A deadline rewind can return to the same FINAL visit without contact.
type finalObservation struct {
	visit migration.WorkerVisit
	since time.Time
	watch *migration.Watchdog
}

// workerWatchdog is the in-memory state of the worker watchdog.
type workerWatchdog struct {
	mu sync.Mutex

	// restarts holds the time of the last stage-1 restart of each worker. It never counts as contact.
	restarts map[uuid.UUID]time.Time
	final    map[uuid.UUID]finalObservation

	// sourceOnSince holds the first ON observation of a pending source restore.
	sourceOnSince map[restoreKey]time.Time
	retryAfter    map[retryKey]time.Time
}

func idleFinal(q migration.QueueEntry) bool {
	return q.MigrationStatus == api.MIGRATIONSTATUS_IDLE && q.ImportStage == migration.IMPORTSTAGE_FINAL && !q.WorkerRecoverySince.Valid
}

func (w *workerWatchdog) finalFor(q migration.QueueEntry) finalObservation {
	if !idleFinal(q) {
		return finalObservation{}
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	return w.final[q.InstanceUUID]
}

func (w *workerWatchdog) replaceFinal(id uuid.UUID, old, next finalObservation) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.final[id] == old {
		w.final[id] = next
	}
}

func (w *workerWatchdog) restartedAfter(id uuid.UUID, contact time.Time) bool {
	w.mu.Lock()
	defer w.mu.Unlock()

	return w.restarts[id].After(contact)
}

func (w *workerWatchdog) recordRestart(id uuid.UUID, at time.Time) {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.restarts[id] = at
}

func (w *workerWatchdog) sourceOn(key restoreKey, now time.Time) time.Time {
	w.mu.Lock()
	defer w.mu.Unlock()

	first, ok := w.sourceOnSince[key]
	if !ok {
		w.sourceOnSince[key] = now
		return now
	}

	return first
}

func (w *workerWatchdog) sourceOff(key restoreKey) {
	w.mu.Lock()
	defer w.mu.Unlock()

	delete(w.sourceOnSince, key)
}

func (w *workerWatchdog) due(q migration.QueueEntry) int {
	w.mu.Lock()
	defer w.mu.Unlock()

	work := q.Obligations & (migration.CleanupOwed | migration.RestoreOwed)
	now := watchdogNow()
	for _, bit := range []int{migration.CleanupOwed, migration.RestoreOwed} {
		if now.Before(w.retryAfter[retryKey{restoreFor(q), bit}]) {
			work &^= bit
		}
	}

	return work
}

// Explicit requests can retry immediately. Only failed duties delay the next automatic attempt.
func (w *workerWatchdog) recordResult(key restoreKey, duties int, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	for _, bit := range []int{migration.CleanupOwed, migration.RestoreOwed} {
		if duties&bit == 0 {
			continue
		}

		k := retryKey{key, bit}
		if err == nil {
			delete(w.retryAfter, k)
		} else {
			w.retryAfter[k] = watchdogNow().Add(5 * time.Minute)
		}
	}
}

// watchdogState returns the state of the worker watchdog of the daemon.
func (d *Daemon) watchdogState() *workerWatchdog {
	d.workerWatchdogOnce.Do(func() {
		d.workerWatchdog = &workerWatchdog{
			restarts:      make(map[uuid.UUID]time.Time),
			final:         make(map[uuid.UUID]finalObservation),
			sourceOnSince: make(map[restoreKey]time.Time),
			retryAfter:    make(map[retryKey]time.Time),
		}
	})

	return d.workerWatchdog
}

// Every idle worker polls, including while it waits for a window.
func watchedPhase(q migration.QueueEntry) bool {
	switch q.MigrationStatus {
	case api.MIGRATIONSTATUS_IDLE, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, api.MIGRATIONSTATUS_FINAL_IMPORT, api.MIGRATIONSTATUS_POST_IMPORT:
		return true
	default:
		return false
	}
}

// workerLimits returns the silence after which the worker of the entry is restarted and stopped.
func (d *Daemon) workerLimits(q migration.QueueEntry) (time.Duration, time.Duration) {
	restartAfter, recoverAfter := workerRestartSilence, workerRecoverySilence
	if q.MigrationStatus == api.MIGRATIONSTATUS_POST_IMPORT {
		recoverAfter = postImportRecoverySilence
	}

	// Every idle worker polls. For an active command, the cache also covers a queue read before the first report.
	if q.MigrationStatus != api.MIGRATIONSTATUS_IDLE && !q.HeartbeatCapable && !d.queueHandler.HeartbeatSeen(q.InstanceUUID) {
		restartAfter, recoverAfter = legacyRestartSilence, legacyRecoverySilence
	}

	return restartAfter, recoverAfter
}

// checkSilentWorkers runs one pass of the worker watchdog. A failed step of one entry is logged and does not stop the
// pass.
func (d *Daemon) checkSilentWorkers(ctx context.Context) error {
	// Sweep only observations that predate the queue read. A concurrent cancel can start a new one.
	w := d.watchdogState()
	w.mu.Lock()
	stale := maps.Clone(w.sourceOnSince)
	staleFinal := maps.Clone(w.final)
	w.mu.Unlock()

	var entries migration.QueueEntries
	err := transaction.Do(ctx, func(ctx context.Context) error {
		var err error
		entries, err = d.queue.GetAllByState(ctx, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, api.MIGRATIONSTATUS_FINAL_IMPORT, api.MIGRATIONSTATUS_POST_IMPORT, api.MIGRATIONSTATUS_IDLE, api.MIGRATIONSTATUS_ERROR, api.MIGRATIONSTATUS_CANCELED)
		return err
	})
	if err != nil {
		return fmt.Errorf("Failed to read the queue for the worker watchdog: %w", err)
	}

	for _, q := range entries {
		if idleFinal(q) && staleFinal[q.InstanceUUID].visit == migration.VisitOf(q) {
			delete(staleFinal, q.InstanceUUID)
		}

		if q.SourceRestorePending() || q.Obligations&migration.RestoreOwed != 0 {
			delete(stale, restoreFor(q))
		}

		switch {
		case q.SourceRestorePending():
			err = d.restoreSource(ctx, q)
			if err != nil {
				slog.Error("Failed to restore the source VM after a stopped worker", slog.String("instance", q.InstanceUUID.String()), logger.Err(err))
			}

		case q.WorkerRecoveryClaimed():
			// A claimed recovery resumes at once, also after a daemon restart.
			err = d.resumeClaimedWorker(ctx, q)
			if err == nil {
				err = d.restoreIfPending(ctx, q.InstanceUUID)
			}

			if err != nil {
				slog.Error("Failed to stop a migration worker", slog.String("instance", q.InstanceUUID.String()), logger.Err(err))
			}

		case d.exhaustedImport(q) > 0:
			err = d.handleExhaustedWorker(ctx, q)
			if err == nil {
				err = d.restoreIfPending(ctx, q.InstanceUUID)
			}

			if err != nil {
				slog.Error("Failed to recover a migration worker after repeated dispatches", slog.String("instance", q.InstanceUUID.String()), logger.Err(err))
			}

		case watchedPhase(q):
			d.checkWorkerSilence(ctx, q)
		}
	}

	// Keep slow cleanup behind every worker check in this pass.
	now := watchdogNow()
	w.mu.Lock()
	for id, old := range staleFinal {
		if w.final[id] == old {
			delete(w.final, id)
		}
	}

	for key, first := range stale {
		if w.sourceOnSince[key].Equal(first) {
			delete(w.sourceOnSince, key)
		}
	}

	for key, after := range w.retryAfter {
		if !now.Before(after) {
			delete(w.retryAfter, key)
		}
	}

	w.mu.Unlock()

	for _, q := range entries {
		switch {
		case q.ErrorRestoreOwed():
			d.reconcileErrorRestore(ctx, q)
		case q.MigrationStatus == api.MIGRATIONSTATUS_CANCELED && q.Obligations != 0:
			d.reconcileCanceled(ctx, q)
		}
	}

	return d.resets.Reconcile(ctx, func(batch *migration.Batch) {
		d.sendBatchReset(ctx, nil, batch)
	})
}

func (d *Daemon) reconcileCanceled(ctx context.Context, observed migration.QueueEntry) {
	w := d.watchdogState()
	work := w.due(observed)
	if work == 0 {
		return
	}

	op, cancel := context.WithTimeout(ctx, workerRecoveryLookupTimeout)
	c, err := d.queue.BeginCancellation(op, observed.InstanceUUID, migration.OwnerReconcile)
	cancel()
	if errors.Is(err, migration.ErrEntryBusy) || errors.Is(err, migration.ErrOperationNotPermitted) || errors.Is(err, migration.ErrNotFound) {
		return
	}

	if err != nil {
		w.recordResult(restoreFor(observed), work, err)
	} else {
		defer c.Release()
		q := c.Entry()
		if q.ID != observed.ID || q.SecretToken != observed.SecretToken {
			return
		}

		err = d.finishCancellation(ctx, c, w.due(q), workerStageTimeout)
	}

	if err != nil {
		slog.Error("Failed to reconcile cancellation", slog.String("instance", observed.InstanceUUID.String()), logger.Err(err))
	}
}

// reconcileErrorRestore retries the source restore that a failed migration owes (#236). An owned entry is left to
// its owner.
func (d *Daemon) reconcileErrorRestore(ctx context.Context, observed migration.QueueEntry) {
	w := d.watchdogState()
	if w.due(observed)&migration.RestoreOwed == 0 {
		return
	}

	owners, err := d.queue.AcquireEntries(ctx, migration.OwnerRecovery, observed.InstanceUUID)
	if err != nil {
		if !errors.Is(err, migration.ErrEntryBusy) {
			slog.Error("Failed to own the source restore of a failed migration", slog.String("instance", observed.InstanceUUID.String()), logger.Err(err))
		}

		return
	}

	defer d.queue.ReleaseEntries(owners)

	err = d.restoreErrorSource(ctx, owners[0], &observed, workerStageTimeout)
	if err != nil {
		slog.Error("Failed to restore the source VM after a failed migration", slog.String("instance", observed.InstanceUUID.String()), logger.Err(err))
	}
}

// restoreErrorSource performs one bounded restore observation for the ERROR entry that owner holds, and clears its
// duty when the restore is complete. An entry with no duty is done: another path finished it (#236). A periodic pass
// gives the entry that it read: it acts only on that attempt, after the backoff of a failed observation.
func (d *Daemon) restoreErrorSource(ctx context.Context, owner *migration.Owner, observed *migration.QueueEntry, budget time.Duration) error {
	lookup, cancel := context.WithTimeout(ctx, workerRecoveryLookupTimeout)
	q, err := d.queue.GetByInstanceUUID(lookup, owner.ID)
	cancel()
	if err != nil {
		return err
	}

	if !q.ErrorRestoreOwed() {
		return nil
	}

	w := d.watchdogState()
	key := restoreFor(*q)
	if observed != nil && (q.ID != observed.ID || q.SecretToken != observed.SecretToken || w.due(*q)&migration.RestoreOwed == 0) {
		return nil
	}

	state, err := d.observeRestore(ctx, *q, budget)
	if state == restoreComplete {
		write, stop := context.WithTimeout(ctx, workerRecoveryLookupTimeout)
		err = d.queue.CompleteErrorRestore(write, owner, *q)
		stop()
		if err == nil {
			w.sourceOff(key)
			slog.Info("Completed the source restore after a failed migration", slog.String("instance", q.InstanceUUID.String()))
		}
	}

	// Only a failed observation delays the next automatic one.
	w.recordResult(key, migration.RestoreOwed, err)
	return err
}

// Start the interval only if the queue still publishes this unowned entry.
func (d *Daemon) observeWorker(ctx context.Context, q migration.QueueEntry, old finalObservation) error {
	watch := d.queue.Watchdog(q)
	return watch.Read(ctx, func(current migration.QueueEntry) {
		if !watchedPhase(current) || current.WorkerRecoverySince.Valid {
			return
		}

		id := current.InstanceUUID
		if d.queueHandler.LastWorkerUpdate(id).IsZero() {
			d.queueHandler.RecordWorkerUpdate(id)
		}

		if idleFinal(current) {
			next := finalObservation{visit: migration.VisitOf(current), since: watchdogNow(), watch: watch}
			d.watchdogState().replaceFinal(id, old, next)
		}
	})
}

// checkWorkerSilence starts stage 1 or stage 2 for a worker that is silent for too long. A worker that is not silent
// can still be stalled (#266).
func (d *Daemon) checkWorkerSilence(ctx context.Context, q migration.QueueEntry) {
	id := q.InstanceUUID
	if idleFinal(q) {
		parked, err := d.queue.Parking().Parked(ctx, q)
		if err != nil {
			slog.Error("Failed to check whether the migration worker is parked", slog.String("instance", id.String()), logger.Err(err))
			return
		}

		if parked {
			return
		}
	}

	contact := d.queueHandler.LastWorkerUpdate(id)
	final := d.watchdogState().finalFor(q)
	if contact.IsZero() || (idleFinal(q) && final.visit != migration.VisitOf(q)) {
		err := d.observeWorker(ctx, q, final)
		if err != nil {
			slog.Error("Failed to initialize worker contact", slog.String("instance", id.String()), logger.Err(err))
		}

		return
	}

	if d.silenceDecision(q, contact, final).reason == "" {
		d.checkWorkerStall(ctx, q)
		return
	}

	err := d.handleSilentWorker(ctx, q, contact)
	if err == nil {
		err = d.restoreIfPending(ctx, id)
	}

	if err != nil {
		slog.Error("Failed to recover a silent migration worker", slog.String("instance", id.String()), logger.Err(err))
	}
}

// errWorkerVMStopped means that the worker VM is stopped and does not boot only the worker: stage 1 does not start it.
var errWorkerVMStopped = errors.New("The worker VM is stopped and its boot configuration is not the worker one")

// errWorkerVMMissing means that the worker VM does not exist.
var errWorkerVMMissing = errors.New("The worker VM does not exist")

// errRecoveryEntryChanged means that the queue entry changed while the watchdog worked on it.
var errRecoveryEntryChanged = errors.New("The queue entry changed during the worker recovery")

// sameRecoveryEntry reports whether current is still the entry and the recovery state that the watchdog worked on.
func sameRecoveryEntry(current migration.QueueEntry, q migration.QueueEntry) bool {
	return current.ID == q.ID && current.SecretToken == q.SecretToken && current.MigrationStatus == q.MigrationStatus &&
		current.ImportStage == q.ImportStage && current.WorkerRecoverySince.Valid == q.WorkerRecoverySince.Valid &&
		current.WorkerRecoverySince.Time.Equal(q.WorkerRecoverySince.Time)
}

// dispatchClaimFormat is the claim of a visit that asked for more import commands than its limit (#361).
const dispatchClaimFormat = "Stopping the migration worker after %d command dispatches in this phase without a committed completion report."

// dispatchClaim returns the #361 claim at the start of message. The stored claim keeps the cause through the stop and
// the source restore, also after a daemon restart, which loses the dispatch counts.
func dispatchClaim(message string) (string, bool) {
	var count int
	_, err := fmt.Sscanf(message, dispatchClaimFormat, &count)
	if err != nil || count <= 0 {
		return "", false
	}

	claim := fmt.Sprintf(dispatchClaimFormat, count)
	return claim, strings.HasPrefix(message, claim)
}

const (
	silenceStart        = "No contact from the migration worker for "
	legacySilenceStart  = "Stopping the migration worker: no contact from its worker for "
	restartFailureStart = " The restart failed with "
)

func silencePrefix(silence time.Duration, failure error) string {
	text := silenceStart + silence.String() + "."
	if failure != nil {
		text += restartFailureStart + strconv.Quote(failure.Error()) + "."
	}

	return text + " Check worker startup and network connectivity."
}

// Only carry forward a cause that the watchdog could have written.
func silenceClaim(message string) (string, bool) {
	rest, legacy := strings.CutPrefix(message, legacySilenceStart)
	separator := "; the restart failed: "
	if !legacy {
		var ok bool
		rest, ok = strings.CutPrefix(message, silenceStart)
		if !ok {
			return "", false
		}

		separator = "."
	}

	value, tail, found := strings.Cut(rest, separator)
	silence, err := time.ParseDuration(value)
	if err != nil || silence <= 0 || silence%time.Second != 0 || silence.String() != value {
		return "", false
	}

	var failure error
	if legacy {
		// The old writer put the entire unquoted error last.
		if found {
			failure = errors.New(tail)
		}

		return silencePrefix(silence, failure), true
	}

	detail, failed := strings.CutPrefix(tail, restartFailureStart)
	if failed {
		var reason string
		_, err := fmt.Sscanf(detail, "%q", &reason)
		if err != nil {
			return "", false
		}

		failure = errors.New(reason)
	}

	prefix := silencePrefix(silence, failure)
	if message != prefix && !strings.HasPrefix(message, prefix+" ") {
		return "", false
	}

	return prefix, true
}

// saveRecovery writes the status, the recovery marker and the message of q to the current row of the entry, only when
// the entry is unchanged: the other columns keep their current values (for example a newer source host).
func (d *Daemon) saveRecovery(ctx context.Context, q *migration.QueueEntry, status api.MigrationStatusType, marker sql.NullTime, message string) error {
	var saved *migration.QueueEntry
	err := transaction.Do(ctx, func(ctx context.Context) error {
		current, err := d.queue.GetByInstanceUUID(ctx, q.InstanceUUID)
		if err != nil {
			return err
		}

		if !sameRecoveryEntry(*current, *q) {
			return errRecoveryEntryChanged
		}

		// Replace the previous action, keeping the cause of this claim.
		text := message
		if current.WorkerRecoverySince.Valid {
			claim, ok := dispatchClaim(current.MigrationStatusMessage)
			if !ok {
				claim, ok = silenceClaim(current.MigrationStatusMessage)
			}

			if ok {
				text = claim + " " + message
			}
		}

		current.MigrationStatus = status
		current.NormalizeFinalPower()
		current.WorkerRecoverySince = marker
		current.MigrationStatusMessage = text
		err = d.queue.Update(ctx, current)
		if err != nil {
			return err
		}

		saved = current
		return nil
	})
	if err != nil {
		return err
	}

	*q = *saved
	return nil
}

// ownedWorker returns the worker VM of the entry, nil when it does not exist. It refuses a VM that another queue entry
// owns.
func ownedWorker(it target.Target, name string, q migration.QueueEntry, operation string) (*incusAPI.Instance, error) {
	owner, err := target.OwnerOf(q)
	if err != nil {
		return nil, err
	}

	vm, _, err := it.GetInstance(name)
	if incusAPI.StatusErrorCheck(err, http.StatusNotFound) {
		return nil, nil
	} else if err != nil {
		return nil, err
	}

	_, err = owner.CheckVM(vm.Config, operation, name, q.Placement.TargetProject, q.Placement.TargetName)
	if err != nil {
		return nil, err
	}

	return vm, nil
}

// workerVM connects to the target of the entry and returns the target, the worker VM (nil when it does not exist) and
// its name. It refuses a VM that another queue entry owns. The caller disconnects the returned target.
func (d *Daemon) workerVM(ctx context.Context, q migration.QueueEntry, operation string) (target.Target, *incusAPI.Instance, string, error) {
	var inst *migration.Instance
	var tgt *migration.Target
	err := transaction.Do(ctx, func(ctx context.Context) error {
		var err error
		inst, err = d.instance.GetByUUID(ctx, q.InstanceUUID)
		if err != nil {
			return err
		}

		tgt, err = d.target.GetByName(ctx, q.Placement.TargetName)
		return err
	})
	if err != nil {
		return nil, nil, "", err
	}

	it, err := target.NewTarget(tgt.ToAPI())
	if err != nil {
		return nil, nil, "", err
	}

	err = it.Connect(ctx)
	if err != nil {
		return nil, nil, "", err
	}

	name := inst.GetName()
	err = it.SetProject(q.Placement.TargetProject)
	if err != nil {
		disconnectTarget(ctx, it)
		return nil, nil, "", err
	}

	vm, err := ownedWorker(it, name, q, operation)
	if err != nil {
		disconnectTarget(ctx, it)
		return nil, nil, "", err
	}

	return it, vm, name, nil
}

// disconnectTarget closes a target connection, also when ctx has ended.
func disconnectTarget(ctx context.Context, it target.Target) {
	logoutCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()

	_ = it.Disconnect(logoutCtx)
}

// exhaustedImport returns the committed count only for a marked, active import.
func (d *Daemon) exhaustedImport(q migration.QueueEntry) int {
	if q.MigrationStatus != api.MIGRATIONSTATUS_BACKGROUND_IMPORT && q.MigrationStatus != api.MIGRATIONSTATUS_FINAL_IMPORT {
		return 0
	}

	registry, ok := d.queue.(workerDispatchRegistry)
	if !ok {
		return 0
	}

	count, exhausted := registry.DispatchesExhausted(q.InstanceUUID, migration.VisitOf(q))
	if !exhausted {
		return 0
	}

	return count
}

func (d *Daemon) handleExhaustedWorker(ctx context.Context, observed migration.QueueEntry) error {
	return d.handleWorkerRecovery(ctx, observed, nil)
}

type workerDecision struct {
	reason  string
	silence time.Duration
	restart bool
	charge  func()
}

func (d *Daemon) silenceDecision(q migration.QueueEntry, contact time.Time, final finalObservation) workerDecision {
	if final.since.After(contact) {
		contact = final.since
	}

	restartAfter, recoverAfter := d.workerLimits(q)
	silence := watchdogNow().Sub(contact)
	restart := silence < recoverAfter
	if restart && (silence < restartAfter || q.MigrationStatus == api.MIGRATIONSTATUS_POST_IMPORT || d.watchdogState().restartedAfter(q.InstanceUUID, contact)) {
		return workerDecision{}
	}

	silence = silence.Round(time.Second)
	return workerDecision{reason: fmt.Sprintf("no contact from its worker for %s", silence), silence: silence, restart: restart}
}

func (d *Daemon) handleSilentWorker(ctx context.Context, observed migration.QueueEntry, contact time.Time) error {
	final := d.watchdogState().finalFor(observed)
	return d.handleWorkerRecovery(ctx, observed, func(q migration.QueueEntry) workerDecision {
		id := q.InstanceUUID
		if !d.queueHandler.LastWorkerUpdate(id).Equal(contact) {
			return workerDecision{}
		}

		return d.silenceDecision(q, contact, final)
	})
}

// Construct the operation before fencing. Boot verification can read the worker image.
func (d *Daemon) restartOperation(op context.Context, it target.Target, vm *incusAPI.Instance, name string) (func() error, error) {
	switch {
	case vm == nil:
		return nil, errWorkerVMMissing
	case vm.StatusCode == incusAPI.Stopped:
		if d.workerBoot(vm) {
			return func() error { return it.StartVM(op, name) }, nil
		}

		return nil, errWorkerVMStopped

	case vm.StatusCode == incusAPI.Running:
		return func() error {
			return it.ExecChecked(op, name, []string{"sh", "-c", "systemctl reset-failed migration-manager-worker.service; systemctl restart migration-manager-worker.service"})
		}, nil
	default:
		return nil, fmt.Errorf("Cannot restart the worker in a VM that is %s", vm.Status)
	}
}

// Evaluate the same cause at reservation, immediately before a restart and
// before transferring to a claim. A marked visit always takes precedence.
func (d *Daemon) handleWorkerRecovery(ctx context.Context, observed migration.QueueEntry, otherwise func(migration.QueueEntry) workerDecision) error {
	final := d.watchdogState().finalFor(observed)
	var plan workerDecision
	due := func(q migration.QueueEntry) bool {
		if !watchedPhase(q) {
			return false
		}

		count := d.exhaustedImport(q)
		switch {
		case count > 0:
			plan = workerDecision{reason: fmt.Sprintf(dispatchClaimFormat, count)}
		case otherwise != nil:
			plan = otherwise(q)
		default:
			return false
		}

		return plan.reason != ""
	}

	w := d.queue.Watchdog(observed)
	if idleFinal(observed) {
		if final.visit != migration.VisitOf(observed) {
			return d.observeWorker(ctx, observed, final)
		}

		if !due(observed) {
			return nil
		}

		// Read updates its receiver. Keep the stored snapshot immutable.
		// Reserve also checks for changes after this read.
		check := *final.watch
		published := false
		err := check.Read(ctx, func(migration.QueueEntry) { published = true })
		if !published {
			return errors.Join(err, d.observeWorker(ctx, observed, final))
		}
	}

	reserved, err := w.Reserve(ctx, due)
	if err != nil || !reserved {
		return err
	}

	defer w.Release()
	id := observed.InstanceUUID
	slog.Info("Starting migration worker recovery", slog.String("instance", id.String()), slog.String("reason", plan.reason), slog.Bool("restart", plan.restart))

	op, cancel := context.WithTimeout(ctx, workerStageTimeout)
	defer cancel()

	it, vm, name, err := d.workerVM(op, observed, "recover the migration worker in")
	if err != nil {
		var diagnostic error
		readErr := w.Read(ctx, func(q migration.QueueEntry) {
			if due(q) {
				diagnostic = d.saveRecovery(ctx, &q, q.MigrationStatus, q.WorkerRecoverySince, fmt.Sprintf("The recovery of the migration worker is not confirmed, retrying: %v", err))
			}
		})
		return errors.Join(err, readErr, diagnostic)
	}

	var failure error
	var attempt func() error
	if plan.restart {
		attempt, failure = d.restartOperation(op, it, vm, name)
	}

	if attempt != nil {
		fenced, err := w.Fence(op, func(q migration.QueueEntry) bool {
			return due(q) && plan.restart
		}, func() {
			if plan.charge != nil {
				plan.charge()
			}
		})
		if err != nil {
			disconnectTarget(op, it)
			return err
		}

		if fenced {
			failure = attempt()
		} else {
			attempt = nil
		}
	}

	disconnectTarget(op, it)
	cancel()
	if attempt != nil && failure == nil {
		// Contact during the restart cannot save the old execution.
		w.Restarted(func() {
			d.watchdogState().recordRestart(id, watchdogNow())
			if final.watch != nil {
				// Restarted revoked the execution. Keep the original deadline.
				next := final
				next.watch = d.queue.Watchdog(observed)
				d.watchdogState().replaceFinal(id, final, next)
			}

			err = d.saveRecovery(ctx, &observed, observed.MigrationStatus, observed.WorkerRecoverySince, "Restarted the migration worker: "+plan.reason)
		})
		if err != nil {
			slog.Warn("Failed to record the restart of a migration worker", slog.String("instance", id.String()), logger.Err(err))
		}

		slog.Warn("Restarted a migration worker", slog.String("instance", id.String()), slog.String("reason", plan.reason))
		return nil
	}

	claimed, err := w.Claim(ctx, func(tx context.Context, q *migration.QueueEntry) error {
		if !due(*q) || (failure == nil && plan.restart) {
			return nil
		}

		claim := plan.reason
		_, exhausted := dispatchClaim(claim)
		if plan.silence > 0 {
			claim = silencePrefix(plan.silence, failure) + " Stopping the migration worker"
		} else if !exhausted {
			claim = "Stopping the migration worker: " + claim
			if failure != nil {
				claim += fmt.Sprintf("; the restart failed: %v", failure)
			}
		}

		return d.saveRecovery(tx, q, q.MigrationStatus, sql.NullTime{Time: watchdogNow(), Valid: true}, claim)
	})
	if err != nil || claimed == nil {
		return err
	}

	return d.finishClaimedWorker(ctx, claimed)
}

// A resumed stop has only the durable claim as exclusion.
func (d *Daemon) resumeClaimedWorker(ctx context.Context, observed migration.QueueEntry) error {
	var claimed *migration.QueueEntry
	err := d.queue.Watchdog(observed).Read(ctx, func(q migration.QueueEntry) {
		if q.WorkerRecoveryClaimed() && watchedPhase(q) {
			claimed = &q
		}
	})
	if err != nil || claimed == nil {
		return err
	}

	return d.finishClaimedWorker(ctx, claimed)
}

// An unconfirmed stop keeps the claim, phase and host charge for the next pass.
func (d *Daemon) finishClaimedWorker(ctx context.Context, q *migration.QueueEntry) error {
	err := d.stopWorkerVM(ctx, *q)
	if err != nil {
		err = fmt.Errorf("The stop of the migration worker is not confirmed, retrying: %w", err)
		return errors.Join(err, d.saveRecovery(ctx, q, q.MigrationStatus, q.WorkerRecoverySince, err.Error()))
	}

	// The worker is stopped: none of its responses counts any more.
	d.queue.RevokeWorkerExecution(q.InstanceUUID)

	marker := sql.NullTime{}
	message := "Stopped the migration worker"
	if q.ShouldRestoreSource() && q.IsCommitted() {
		marker = q.WorkerRecoverySince
		message += "; powering on the source VM"
	}

	err = d.saveRecovery(ctx, q, api.MIGRATIONSTATUS_ERROR, marker, message)
	if err != nil {
		return err
	}

	slog.Warn("Stopped a migration worker", slog.String("instance", q.InstanceUUID.String()), slog.Bool("source_restore", marker.Valid))
	return nil
}

// stopWorkerVM stops the worker and returns nil only when the stop is confirmed: no worker VM, a stopped VM, a stopped
// worker service, or a VM that a forced stop stopped. The service stop and the forced stop each have their own bound.
func (d *Daemon) stopWorkerVM(ctx context.Context, q migration.QueueEntry) error {
	op, cancel := context.WithTimeout(ctx, workerStageTimeout)
	defer cancel()

	it, vm, name, err := d.workerVM(op, q, "stop the migration worker in")
	if err != nil {
		return err
	}

	defer disconnectTarget(op, it)

	if vm == nil || vm.StatusCode == incusAPI.Stopped {
		return nil
	}

	err = it.ExecChecked(op, name, []string{"systemctl", "stop", "migration-manager-worker.service"})
	if err == nil {
		return nil
	}

	slog.Warn("Failed to stop the migration worker service, stopping its VM", slog.String("instance", name), logger.Err(err))
	forceErr := d.forceStopWorkerVM(ctx, q)
	if forceErr == nil {
		return nil
	}

	return errors.Join(err, forceErr)
}

// forceStopWorkerVM stops the worker VM with a fresh connection and bound, after it checks the owner of the VM again.
func (d *Daemon) forceStopWorkerVM(ctx context.Context, q migration.QueueEntry) error {
	op, cancel := context.WithTimeout(ctx, workerStageTimeout)
	defer cancel()

	it, vm, name, err := d.workerVM(op, q, "stop the migration worker in")
	if err != nil {
		return err
	}

	defer disconnectTarget(op, it)

	if vm == nil || vm.StatusCode == incusAPI.Stopped {
		return nil
	}

	stopErr := it.StopVM(op, name, true)
	current, err := ownedWorker(it, name, q, "stop the migration worker in")
	if err != nil {
		return errors.Join(stopErr, err)
	}

	if current == nil || current.StatusCode == incusAPI.Stopped {
		return nil
	}

	return errors.Join(stopErr, fmt.Errorf("The worker VM is %s after the stop", current.Status))
}

// workerBoot reports whether a stopped VM boots only the migration worker, as SetupVM defines it: the worker volume as
// the only boot device, read-only, on the pool of the root disk, migration.stateful=false, no stateful state and no
// raw QEMU options. Profile devices count, through the expanded devices.
func (d *Daemon) workerBoot(vm *incusAPI.Instance) bool {
	key := util.WorkerDevice(vm.Architecture)
	dev := vm.ExpandedDevices[key]
	if vm.Stateful || vm.Config["migration.stateful"] != "false" || vm.ExpandedConfig["raw.qemu"] != "" ||
		vm.Devices[key] == nil || dev["type"] != "disk" || dev["readonly"] != "true" || dev["io.bus"] != "virtio-blk" ||
		dev["boot.priority"] != "10" || dev["pool"] == "" || dev["pool"] != vm.Devices["root"]["pool"] {
		return false
	}

	for name, device := range vm.ExpandedDevices {
		if name != key && device["boot.priority"] != "" {
			return false
		}
	}

	// A legacy worker volume has the name of the device.
	if dev["source"] == key {
		return true
	}

	digest, err := workerDigest(d.os, vm.Architecture)
	return err == nil && dev["source"] == util.WorkerVolume(vm.Architecture, digest)
}

// restoreIfPending runs a restore step at once for an entry that a stop just ended with a pending source restore.
func (d *Daemon) restoreIfPending(ctx context.Context, id uuid.UUID) error {
	q, err := d.queue.GetByInstanceUUID(ctx, id)
	if err != nil {
		return err
	}

	if q.SourceRestorePending() {
		return d.restoreSource(ctx, *q)
	}

	return nil
}

type restoreState uint8

const (
	restoreFailed restoreState = iota
	restoreSettling
	restoreComplete
)

// stageContext bounds one step against a source or a target by its own timeout, and by budget when budget is shorter.
func stageContext(ctx context.Context, timeout time.Duration, budget time.Duration) (context.Context, context.CancelFunc) {
	if budget > 0 && budget < timeout {
		timeout = budget
	}

	return context.WithTimeout(ctx, timeout)
}

// observeRestore performs one bounded observation. The owner commits completion after disconnect.
func (d *Daemon) observeRestore(ctx context.Context, q migration.QueueEntry, budget time.Duration) (restoreState, error) {
	canceled := q.MigrationStatus == api.MIGRATIONSTATUS_CANCELED && !q.WorkerRecoverySince.Valid && q.Obligations&migration.RestoreOwed != 0
	if !canceled && !q.ErrorRestoreOwed() && !q.SourceRestorePending() {
		return restoreFailed, migration.ErrOperationNotPermitted
	}

	// A cutover that never powered the source off owes no restore (#61).
	if q.FinalPowerCheckPending || q.FinalRestoreSuppressed {
		return restoreComplete, nil
	}

	key := restoreFor(q)
	w := d.watchdogState()
	state := restoreSettling
	err := d.withRecoverySource(ctx, q.InstanceUUID, budget, func(ctx context.Context, s source.Source) error {
		running, err := s.IsRunning(ctx, q.InstanceUUID)
		if err != nil {
			err = fmt.Errorf("Failed to read source power state: %w", err)
		} else if !running {
			w.sourceOff(key)
			err = s.PowerOnVM(ctx, q.InstanceUUID)
			if err != nil {
				err = fmt.Errorf("Failed to power on source VM: %w", err)
			}
		}

		if err != nil {
			if canceled && source.IsVMwareNotFoundErr(err) {
				w.sourceOff(key)
				state = restoreComplete
				return nil
			}

			return err
		}

		if running {
			now := restoreNow()
			if now.Sub(w.sourceOn(key, now)) >= sourceRestoreSettle {
				state = restoreComplete
			}
		}

		return nil
	})
	if err != nil {
		return restoreFailed, err
	}

	return state, nil
}

func (d *Daemon) restoreSource(ctx context.Context, q migration.QueueEntry) error {
	state, err := d.observeRestore(ctx, q, workerStageTimeout)
	if state != restoreComplete {
		return err
	}

	key := restoreFor(q)
	write, cancel := context.WithTimeout(ctx, workerRecoveryLookupTimeout)
	defer cancel()
	message := "Stopped the migration worker; the source VM is powered on again"
	if q.FinalRestoreSuppressed {
		message = "Stopped the migration worker; the migration did not power off the source VM"
	}

	err = d.saveRecovery(write, &q, api.MIGRATIONSTATUS_ERROR, sql.NullTime{}, message)
	if err != nil {
		return err
	}

	d.watchdogState().sourceOff(key)
	slog.Info("Restored the source VM after a stopped migration worker", slog.String("instance", q.InstanceUUID.String()))
	return nil
}
