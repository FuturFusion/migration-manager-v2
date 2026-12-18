package migration

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"os"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	incusAPI "github.com/lxc/incus/v7/shared/api"

	"github.com/FuturFusion/migration-manager/internal/migratekit/vmware"
	"github.com/FuturFusion/migration-manager/internal/transaction"
	"github.com/FuturFusion/migration-manager/internal/util"
	"github.com/FuturFusion/migration-manager/shared/api"
)

type queueService struct {
	repo    QueueRepo
	cursors CursorRepo

	batch    BatchService
	instance InstanceService
	source   SourceService
	target   TargetService
	window   WindowService

	workerLock *sync.Mutex

	// executions holds the current execution identifier of each active worker command.
	executions *workerExecutions

	// owners records the operations that own an instance and its queue entry.
	owners *EntryOwners

	// workerClock is the clock of the worker watchdog; the progress of a heartbeat is recorded with its time (#266).
	workerClock func() time.Time

	// contact returns the recorder of worker contact. Nil, or a nil result, records nothing.
	contact func() WorkerContact

	// waiters is the waiter table of the planner (#248): the dispatch waiters and the creation holds. ranked is the
	// escape setting of the ranked dispatch. The copies of the service share both, and use them only under workerLock.
	// A nil table or setting means no ranked dispatch: a copy is checked against the hard limits only.
	waiters *WaiterTable
	ranked  *rankedDispatch

	loginRefused func(Source) bool

	// windowMatch decides in getNextWindow whether an instance matches the include expression of a batch constraint.
	// The creation forecast sets a matcher that keeps the results of one pass (#273); nil uses Instance.MatchesCriteria.
	windowMatch func(Instance, string) (bool, error)
}

// rankedDispatch is the escape setting of the ranked dispatch and the creation holds (settings.disable_ranked_dispatch),
// and the generation of its last change. It is read and changed only under the worker lock.
type rankedDispatch struct {
	disabled   bool
	generation int64
}

// WorkerContact records the contact of migration workers. The queue service calls it under s.workerLock.
type WorkerContact interface {
	RecordWorkerUpdate(id uuid.UUID)
	RecordWorkerHeartbeat(id uuid.UUID)
}

var _ QueueService = &queueService{}

// QueueServiceOption configures a queue service.
type QueueServiceOption func(s *queueService)

// WithQueueEntryOwners makes the queue service use the shared owner registry.
func WithQueueEntryOwners(owners *EntryOwners) QueueServiceOption {
	return func(s *queueService) {
		s.owners = owners
		if owners != nil {
			s.workerLock = &owners.workerLock
		}
	}
}

// WithWorkerContact makes the queue service publish worker contact to the recorder that contact returns. The function
// is called at each publication, so the recorder can be created after the queue service.
func WithWorkerContact(contact func() WorkerContact) QueueServiceOption {
	return func(s *queueService) {
		s.contact = contact
	}
}

// WithWorkerLoginRefused supplies the daemon's stored and pending VMware login decision.
func WithWorkerLoginRefused(refused func(Source) bool) QueueServiceOption {
	return func(s *queueService) {
		s.loginRefused = refused
	}
}

func (s queueService) workerLoginRefused(src Source) bool {
	if src.SourceType != api.SOURCETYPE_VMWARE {
		return false
	}

	if s.loginRefused != nil {
		return s.loginRefused(src)
	}

	return src.GetExternalConnectivityStatus() == api.EXTERNALCONNECTIVITYSTATUS_AUTH_ERROR
}

// WithWorkerClock makes the queue service record the progress of a heartbeat with the clock of the worker watchdog.
func WithWorkerClock(now func() time.Time) QueueServiceOption {
	return func(s *queueService) {
		s.workerClock = now
	}
}

func NewQueueService(repo QueueRepo, cursors CursorRepo, batch BatchService, instance InstanceService, source SourceService, target TargetService, window WindowService, opts ...QueueServiceOption) queueService {
	queueSvc := queueService{
		repo:       repo,
		cursors:    cursors,
		batch:      batch,
		instance:   instance,
		source:     source,
		target:     target,
		window:     window,
		workerLock: &sync.Mutex{},
		executions: newWorkerExecutions(),
		waiters:    NewWaiterTable(),
		ranked:     &rankedDispatch{},
	}

	for _, opt := range opts {
		opt(&queueSvc)
	}

	return queueSvc
}

// ReserveInstance gives an administrative action on the source VM of an instance that is not queued the instance until
// ReleaseInstance: a batch start cannot queue it and a delete cannot remove it meanwhile. It refuses a queued instance
// and an instance that another operation owns (ErrEntryBusy). Call it outside any transaction: it takes the worker lock
// before the database.
func (s queueService) ReserveInstance(ctx context.Context, id uuid.UUID, kind OwnerKind) (*Owner, error) {
	// Lock order is the worker lock, then the database: a caller that holds a transaction could wait for the lock
	// while a lock holder waits for the one database connection.
	if transaction.InTransaction(ctx) {
		return nil, fmt.Errorf("Cannot reserve instance %q inside an open transaction", id)
	}

	s.workerLock.Lock()
	defer s.workerLock.Unlock()

	var owner *Owner
	err := transaction.Do(ctx, func(ctx context.Context) error {
		_, err := s.repo.GetByInstanceUUID(ctx, id)
		if err == nil {
			return fmt.Errorf("Cannot perform action on migrating instance %q", id)
		}

		if !errors.Is(err, ErrNotFound) {
			return err
		}

		// Reserve only an instance that exists: a delete that committed first leaves no owner behind.
		_, err = s.instance.GetByUUID(ctx, id)
		if err != nil {
			return err
		}

		// The owner is in place before the transaction ends, so a batch start that runs after it sees the owner.
		owner, err = s.owners.TryAcquire(id, kind)
		return err
	})
	if err != nil {
		s.owners.releaseLocked(owner)
		return nil, err
	}

	return owner, nil
}

// ReleaseInstance ends a reservation of ReserveInstance.
func (s queueService) ReleaseInstance(owner *Owner) {
	s.owners.Release(owner)
}

// AcquireEntries gives the queue entries of ids to one operation of the given kind, all of them or none: an entry
// that another operation owns gives ErrEntryBusy. Call it outside any transaction, and release the owners with
// ReleaseEntries on every return.
func (s queueService) AcquireEntries(ctx context.Context, kind OwnerKind, ids ...uuid.UUID) ([]*Owner, error) {
	// Lock order is the worker lock, then the database.
	if transaction.InTransaction(ctx) {
		return nil, fmt.Errorf("Cannot acquire queue entries inside an open transaction")
	}

	// Under the worker lock, which a worker command and a worker update hold for their whole transaction: neither of
	// them sees half of the acquisition.
	s.workerLock.Lock()
	defer s.workerLock.Unlock()

	return s.owners.TryAcquireAll(ids, kind)
}

// ReleaseEntries ends the ownership of owners from AcquireEntries.
func (s queueService) ReleaseEntries(owners []*Owner) {
	s.owners.ReleaseAll(owners)
}

// EntryBusy returns an error that wraps ErrEntryBusy when an operation owns the entry of the instance. It looks under
// the worker lock: call it outside any transaction.
func (s queueService) EntryBusy(id uuid.UUID) error {
	s.workerLock.Lock()
	defer s.workerLock.Unlock()

	return s.owners.Busy(id)
}

// recordContact publishes worker contact. The caller holds s.workerLock, after a successful commit.
func (s queueService) recordContact(id uuid.UUID, heartbeat bool) {
	if s.contact == nil {
		return
	}

	contact := s.contact()
	if contact == nil {
		return
	}

	if heartbeat {
		contact.RecordWorkerHeartbeat(id)
		return
	}

	contact.RecordWorkerUpdate(id)
}

func (s queueService) CreateEntry(ctx context.Context, queue QueueEntry) (QueueEntry, error) {
	var created QueueEntry
	err := transaction.Do(ctx, func(ctx context.Context) error {
		var err error
		created, err = s.createEntry(ctx, queue)
		return err
	})
	if err != nil {
		return QueueEntry{}, err
	}

	return created, nil
}

func (s queueService) createEntry(ctx context.Context, queue QueueEntry) (QueueEntry, error) {
	// The disk library is fixed when the entry is created and used for all of its passes.
	instance, err := s.instance.GetByUUID(ctx, queue.InstanceUUID)
	if err != nil {
		return QueueEntry{}, fmt.Errorf("Failed to get instance %q: %w", queue.InstanceUUID, err)
	}

	// An administrative action on the source VM must end before the instance can be queued. The check runs in the
	// same transaction as the insert, after its first read, so the one database connection orders it with ReserveInstance.
	err = s.owners.Busy(queue.InstanceUUID)
	if err != nil {
		return QueueEntry{}, fmt.Errorf("Cannot queue instance %q: %w", instance.Properties.Location, err)
	}

	err = checkBatchReset(ctx, s.batch, queue.BatchName)
	if err != nil {
		return QueueEntry{}, err
	}

	source, err := s.source.GetByName(ctx, instance.Source)
	if err != nil {
		return QueueEntry{}, fmt.Errorf("Failed to get source %q: %w", instance.Source, err)
	}

	props, err := source.GetVMwareProperties()
	if err != nil {
		return QueueEntry{}, fmt.Errorf("Failed to get source %q properties: %w", source.Name, err)
	}

	err = props.DiskLibrary.Validate()
	if err != nil {
		return QueueEntry{}, NewValidationErrf("Invalid queue entry, %v", err)
	}

	queue.DiskLibrary = props.DiskLibrary

	err = queue.Validate()
	if err != nil {
		return QueueEntry{}, err
	}

	queue.ID, err = s.repo.Create(ctx, queue)
	if err != nil {
		return QueueEntry{}, err
	}

	return queue, nil
}

func (s queueService) GetAll(ctx context.Context) (QueueEntries, error) {
	return s.repo.GetAll(ctx)
}

func (s queueService) GetAllByState(ctx context.Context, status ...api.MigrationStatusType) (QueueEntries, error) {
	return s.repo.GetAllByState(ctx, status...)
}

func (s queueService) GetAllByBatch(ctx context.Context, batch string) (QueueEntries, error) {
	return s.repo.GetAllByBatch(ctx, batch)
}

func (s queueService) GetAllByBatchAndState(ctx context.Context, batch string, statuses ...api.MigrationStatusType) (QueueEntries, error) {
	return s.repo.GetAllByBatchAndState(ctx, batch, statuses...)
}

func (s queueService) GetAllNeedingImport(ctx context.Context, batch string, importStage ImportStage) (QueueEntries, error) {
	return s.repo.GetAllNeedingImport(ctx, batch, importStage)
}

func (s queueService) GetByInstanceUUID(ctx context.Context, id uuid.UUID) (*QueueEntry, error) {
	return s.repo.GetByInstanceUUID(ctx, id)
}

func (s queueService) UpdateStatusByUUID(ctx context.Context, id uuid.UUID, status api.MigrationStatusType, statusMessage string, importStage ImportStage, windowID *string) (*QueueEntry, error) {
	return s.updateStatus(ctx, id, status, statusMessage, importStage, windowID, nil)
}

// updateStatus updates the status of a queue entry. With a host charge, it stores the charge of the dispatched disk
// copy in the same write, and the mark of a dispatched guard diversion.
func (s queueService) updateStatus(ctx context.Context, id uuid.UUID, status api.MigrationStatusType, statusMessage string, importStage ImportStage, windowID *string, admission *workerAdmission) (*QueueEntry, error) {
	err := status.Validate()
	if err != nil {
		return nil, NewValidationErrf("Invalid migration status: %v", err)
	}

	// FIXME: ensure only valid transitions according to the state machine are possible
	var q *QueueEntry
	err = transaction.Do(ctx, func(ctx context.Context) error {
		var err error
		q, err = s.repo.GetByInstanceUUID(ctx, id)
		if err != nil {
			return fmt.Errorf("Failed to get instance '%s': %w", id, err)
		}

		// The worker watchdog owns the entry until the worker stop and any source restore are done.
		if q.WorkerRecoverySince.Valid {
			return fmt.Errorf("Instance %q: the recovery of its worker is not finished: %w", id, ErrOperationNotPermitted)
		}

		// The restore that a failed migration owes stays with its ERROR, also against a window rewind (#236).
		if q.ErrorRestoreOwed() && status != api.MIGRATIONSTATUS_ERROR {
			return fmt.Errorf("Instance %q: %s: %w", id, SourceRecoveryPending, ErrOperationNotPermitted)
		}

		if q.MigrationStatus == api.MIGRATIONSTATUS_WAITING && status == api.MIGRATIONSTATUS_CREATING {
			q.CursorGeneration = uuid.NewString()
			q.HeartbeatCapable = false
			err = s.cursors.Invalidate(ctx, q.ID, q.CursorGeneration)
			if err != nil {
				return err
			}
		}

		// A newly created target starts at IDLE/BACKGROUND. An entry already there
		// keeps its progress through a wait (#21).
		if status == api.MIGRATIONSTATUS_IDLE && importStage == IMPORTSTAGE_BACKGROUND &&
			(q.MigrationStatus != api.MIGRATIONSTATUS_IDLE || q.ImportStage != IMPORTSTAGE_BACKGROUND) {
			q.BackgroundPasses = 0
			q.LastPassChangedBytes = sql.NullInt64{}
			q.FinalGuardDiverted = false
		}

		// A conversion starts from the result of its final copy: no earlier RUNNING can authorize it.
		if status == api.MIGRATIONSTATUS_POST_IMPORT && q.MigrationStatus != api.MIGRATIONSTATUS_POST_IMPORT {
			q.LastWorkerStatus = api.WORKERRESPONSE_SUCCESS
		}

		q.MigrationStatus = status
		q.MigrationStatusMessage = statusMessage
		q.ImportStage = importStage
		q.NormalizeFinalPower()

		if windowID == nil {
			q.MigrationWindowName = sql.NullString{}
		} else {
			q.MigrationWindowName = sql.NullString{Valid: true, String: *windowID}
		}

		if admission != nil && admission.charge != nil {
			q.ChargedHost = admission.charge.host
			q.ChargedSessions = admission.charge.sessions
			q.FinalGuardDiverted = q.FinalGuardDiverted || admission.diverted
			if status == api.MIGRATIONSTATUS_FINAL_IMPORT {
				q.FinalPowerCheckPending = admission.pending
				q.FinalRestoreSuppressed = false
			}
		}

		return s.repo.Update(ctx, *q)
	})
	if err != nil {
		return nil, err
	}

	return q, nil
}

// UpdateSourceHosts stores the ESXi host of the source VM of each given queue entry, as read from the source at readAt.
// Entries that no longer exist are skipped.
func (s queueService) UpdateSourceHosts(ctx context.Context, hosts map[uuid.UUID]string, readAt time.Time) error {
	return transaction.Do(ctx, func(ctx context.Context) error {
		for id, host := range hosts {
			q, err := s.repo.GetByInstanceUUID(ctx, id)
			if errors.Is(err, ErrNotFound) {
				continue
			}

			if err != nil {
				return fmt.Errorf("Failed to get queue entry %q: %w", id, err)
			}

			q.SourceHost = host
			q.SourceHostReadAt = readAt

			err = s.repo.Update(ctx, *q)
			if err != nil {
				return fmt.Errorf("Failed to update the source host of queue entry %q: %w", id, err)
			}
		}

		return nil
	})
}

func (s queueService) UpdatePlacementByUUID(ctx context.Context, id uuid.UUID, placement api.Placement) (*QueueEntry, error) {
	var q *QueueEntry
	err := transaction.Do(ctx, func(ctx context.Context) error {
		var err error
		q, err = s.repo.GetByInstanceUUID(ctx, id)
		if err != nil {
			return fmt.Errorf("Failed to get instance '%s': %w", id, err)
		}

		// The worker watchdog owns the entry until the worker stop and any source restore are done.
		if q.WorkerRecoverySince.Valid {
			return fmt.Errorf("Instance %q: the recovery of its worker is not finished: %w", id, ErrOperationNotPermitted)
		}

		q.Placement = placement

		err = q.Validate()
		if err != nil {
			return err
		}

		return s.repo.Update(ctx, *q)
	})
	if err != nil {
		return nil, err
	}

	return q, nil
}

func (s queueService) Update(ctx context.Context, entry *QueueEntry) error {
	return s.repo.Update(ctx, *entry)
}

func (s queueService) DeleteByUUID(ctx context.Context, id uuid.UUID) error {
	return transaction.Do(ctx, func(ctx context.Context) error {
		entry, err := s.repo.GetByInstanceUUID(ctx, id)
		if err != nil {
			return fmt.Errorf("Failed to get queue entry %q: %w", id.String(), err)
		}

		// Not while an operation owns the entry, for example a cancel that cleans up its target. This retryable refusal
		// comes first: the owner's operation can end the refusals below.
		err = s.owners.Busy(id)
		if err != nil {
			return fmt.Errorf("Cannot delete queue entry %q: %w", id, err)
		}

		err = entry.CheckMutation(ctx, s.batch)
		if err != nil {
			return err
		}

		if entry.IsMigrating() {
			return fmt.Errorf("Cannot delete queue entry %q: Currently in a migration phase: %w", id, ErrOperationNotPermitted)
		}

		if entry.WorkerRecoverySince.Valid {
			return fmt.Errorf("Cannot delete queue entry %q: the recovery of its worker is not finished: %w", id, ErrOperationNotPermitted)
		}

		return s.repo.DeleteByUUID(ctx, id)
	})
}

func (s queueService) DeleteAllByBatch(ctx context.Context, batch string) error {
	return transaction.Do(ctx, func(ctx context.Context) error {
		return s.repo.DeleteAllByBatch(ctx, batch)
	})
}

// GetNextWindow returns the next valid migration window for the instance in the batch.
// - If the instance does not match any constraint, the earliest valid migration window is used.
// - The earliest migration window valid for the the first matching constraint will be used otherwise.
// - Returns a 404 if no migration window can be found, but the instance matched a constraint.
// - Returns a 404 if a compiled constraint fails at run time for the requester or a counted peer.
// - When constraints permit a new selection, returns an empty window if none are configured, or a 404 if all configured windows are full.
func (s queueService) GetNextWindow(ctx context.Context, q QueueEntry) (*Window, error) {
	window, _, err := s.getNextWindow(ctx, q)
	return window, err
}

// GetNextWindowConfigured is GetNextWindow, and it also reports whether the batch of the entry has configured windows,
// also with a 404.
func (s queueService) GetNextWindowConfigured(ctx context.Context, q QueueEntry) (*Window, bool, error) {
	return s.getNextWindow(ctx, q)
}

// getNextWindow also reports whether the batch has configured windows, even on a 404.
func (s queueService) getNextWindow(ctx context.Context, q QueueEntry) (*Window, bool, error) {
	var entries QueueEntries
	var instances Instances
	var batchWindows Windows
	var windows Windows
	var configured bool
	var batch *Batch
	err := transaction.Do(ctx, func(ctx context.Context) error {
		var err error
		entries, err = s.GetAllByBatchAndState(ctx, q.BatchName, api.MIGRATIONSTATUS_IDLE, api.MIGRATIONSTATUS_FINAL_IMPORT, api.MIGRATIONSTATUS_POST_IMPORT, api.MIGRATIONSTATUS_WORKER_DONE)
		if err != nil {
			return fmt.Errorf("Failed to get idle queue entries for batch %q: %w", q.BatchName, err)
		}

		batchWindows, err = s.window.GetAllByBatch(ctx, q.BatchName)
		if err != nil {
			return fmt.Errorf("Failed to get migration windows for batch %q: %w", q.BatchName, err)
		}

		configured = len(batchWindows) > 0

		instances, err = s.instance.GetAllQueued(ctx, entries)
		if err != nil {
			return fmt.Errorf("Failed to get idle instances for batch %q: %w", q.BatchName, err)
		}

		batch, err = s.batch.GetByName(ctx, q.BatchName)
		if err != nil {
			return fmt.Errorf("Failed to get batch %q: %w", q.BatchName, err)
		}

		// Filter out windows that are at capacity.
		windowsInUse, err := s.countWindowsInUse(ctx, q.BatchName)
		if err != nil {
			return err
		}

		windows = Windows{}
		for _, w := range batchWindows {
			if w.Config.Capacity == 0 || windowsInUse[w.Name] < w.Config.Capacity || (q.GetWindowName() != nil && w.Name == *q.GetWindowName()) {
				windows = append(windows, w)
			}
		}

		return nil
	})
	if err != nil {
		return nil, configured, err
	}

	// If a window is already assigned, and hasn't ended, then re-use it.
	if q.GetWindowName() != nil {
		for _, w := range windows {
			if w.Name == *q.GetWindowName() && !w.Ended() {
				return &w, configured, nil
			}
		}
	}

	// Use the most recently added constraint that matches this queue entry's instance.
	var constraint *api.BatchConstraint
	constraints := batch.Constraints
	slices.Reverse(constraints)
	for _, inst := range instances {
		if inst.UUID != q.InstanceUUID {
			continue
		}

		for _, c := range constraints {
			match, err := s.matchConstraint(inst, c.IncludeExpression)
			if err != nil {
				return nil, configured, constraintWindowError(err, c.Name, q.BatchName, inst.UUID)
			}

			if match {
				constraint = &c
				break
			}
		}

		break
	}

	// If there are no constraints on the batch, or if the instance matches none of them, just return the earliest migration window.
	if constraint == nil {
		if configured && len(windows) == 0 {
			return nil, configured, incusAPI.StatusErrorf(http.StatusNotFound, "No available migration windows")
		}

		window, err := windows.GetEarliest(0)
		return window, configured, err
	}

	// A full or locked window still counts for its owners.
	liveNames := make(map[string]bool, len(batchWindows))
	for _, w := range batchWindows {
		if w.Name != "" && !w.Ended() {
			liveNames[w.Name] = true
		}
	}

	skipIdle := make(map[uuid.UUID]bool, len(entries))
	for _, e := range entries {
		if e.MigrationStatus == api.MIGRATIONSTATUS_IDLE {
			name := e.GetWindowName()
			skipIdle[e.InstanceUUID] = name == nil || !liveNames[*name]
		}
	}

	// The requester matched above and can also appear as a stored forecast peer.
	numMatches := 1
	for _, inst := range instances {
		if inst.UUID == q.InstanceUUID || skipIdle[inst.UUID] {
			continue
		}

		match, err := s.matchConstraint(inst, constraint.IncludeExpression)
		if err != nil {
			return nil, configured, constraintWindowError(err, constraint.Name, q.BatchName, inst.UUID)
		}

		if match {
			numMatches++
		}
	}

	if constraint.MaxConcurrentInstances == 0 || numMatches <= constraint.MaxConcurrentInstances {
		// If there is no minimum migration time, we just use the earliest valid migration window.
		minBootTime := time.Duration(0)
		if constraint.MinInstanceBootTime != (api.Duration{}) {
			minBootTime = constraint.MinInstanceBootTime.Duration
		}

		if configured && len(windows) == 0 {
			return nil, configured, incusAPI.StatusErrorf(http.StatusNotFound, "No available migration windows")
		}

		window, err := windows.GetEarliest(minBootTime)
		return window, configured, err
	}

	// Return a 404 if this instance matched a constraint, but no valid migration window could be found.
	return nil, configured, incusAPI.StatusErrorf(http.StatusNotFound, "Not assigning migration window for instance %q, maximum limit %d reached", q.InstanceUUID, constraint.MaxConcurrentInstances)
}

type constraintEvaluationError struct {
	incusAPI.StatusError
}

func (e constraintEvaluationError) Unwrap() []error {
	return []error{e.StatusError, ErrConstraintEvaluation}
}

// Keep the expression and instance data out of window errors and stored wait messages.
func constraintWindowError(err error, constraint, batch string, id uuid.UUID) error {
	if !errors.Is(err, ErrIncludeExpressionEvaluation) {
		return err
	}

	format := "constraint %q of batch %q failed at run time for instance %q"
	evaluation, ok := errors.AsType[includeExpressionEvaluationError](err)
	if ok && evaluation.nonBoolean {
		format = "constraint %q of batch %q returned a non-boolean result for instance %q"
	}

	return constraintEvaluationError{incusAPI.StatusErrorf(http.StatusNotFound, format, constraint, batch, id)}
}

// matchConstraint reports whether the instance matches the include expression of a batch constraint.
func (s queueService) matchConstraint(inst Instance, expression string) (bool, error) {
	if s.windowMatch != nil {
		return s.windowMatch(inst, expression)
	}

	return inst.MatchesCriteria(expression, false)
}

// windowUseCounter is a queue repository that already holds, per batch, the number of entries assigned to each window.
// The creation forecast gives one to the window resolver, so that a lookup does not scan the whole queue again inside
// the creation transaction.
type windowUseCounter interface {
	windowsInUse(batch string) map[string]int
}

// countWindowsInUse returns the number of entries of the batch that are assigned to each window. The result is only
// read.
func (s queueService) countWindowsInUse(ctx context.Context, batch string) (map[string]int, error) {
	counter, ok := s.repo.(windowUseCounter)
	if ok {
		return counter.windowsInUse(batch), nil
	}

	allEntries, err := s.GetAll(ctx)
	if err != nil {
		return nil, fmt.Errorf("Failed to get all queue entries: %w", err)
	}

	windowsInUse := map[string]int{}
	for _, e := range allEntries {
		window := e.GetWindowName()
		if e.BatchName == batch && window != nil {
			windowsInUse[*window] += 1
		}
	}

	return windowsInUse, nil
}

// sourceChangeHint ends a wait message whose remedy is a change of the source.
const sourceChangeHint = "The source can be changed only when none of its instances is in a batch that is Running, Stopped or in Error."

// hostCharge is the ESXi host and the NFC sessions that a dispatched disk copy holds.
type hostCharge struct {
	host     string
	sessions int
}

// HostDecisionKind is the kind of the host decision of a disk copy.
type HostDecisionKind string

const (
	// HostDecisionFits means that the copy can start now.
	HostDecisionFits HostDecisionKind = "fits"

	// HostDecisionInvalidPolicy means that the disk policy of the source is not valid for the queued library: the copy never
	// starts until the source is changed.
	HostDecisionInvalidPolicy HostDecisionKind = "invalid policy"

	// HostDecisionOversized means that the copy exceeds a host limit on its own: it never starts until a limit is changed.
	HostDecisionOversized HostDecisionKind = "oversized"

	// HostDecisionUnknownHost means that the ESXi host of the VM is not known or was read too long ago.
	HostDecisionUnknownHost HostDecisionKind = "unknown host"

	// HostDecisionBusy means that the copies that run take the free capacity of a bucket.
	HostDecisionBusy HostDecisionKind = "busy"

	// HostDecisionReserved means that the copy fits the free capacity, but a better-ranked copy that waits keeps it.
	HostDecisionReserved HostDecisionKind = "reserved"

	// HostDecisionNoCopy means that the dispatch would give the worker no disk copy now: its window has not begun, its
	// copies are done, its batch resets or does not run, or another operation owns the entry.
	HostDecisionNoCopy HostDecisionKind = "no copy"

	// HostDecisionStale leaves the waiter of a later visit or delivery alone.
	HostDecisionStale HostDecisionKind = "stale"
)

// HostDecision is the admission decision of the next disk copy of a queue entry. Bucket, Need and Free name the
// refusing bucket (memory in KiB); for an oversized copy Free is the whole limit, which the copy exceeds even on an idle
// host. Head and Reason name the copy in front of a reserved one.
type HostDecision struct {
	Kind HostDecisionKind

	// Command is the disk command of the copy that was decided (IMPORT_DISKS or FINALIZE_IMPORT), empty for no copy.
	Command api.WorkerCommandType

	Bucket  Bucket
	Need    int
	Free    int
	Head    uuid.UUID
	Reason  RankReason
	Message string
}

// copyDecision is the decision of the dispatch for a disk copy: the charge to store when it starts, and else the
// decision with its wait message and the waiter to publish after the commit (only for temporary contention with the
// ranked dispatch on). candidate is the waiter of the copy, whatever the decision.
type copyDecision struct {
	HostDecision
	charge    hostCharge
	fit       *copyProfileFit
	waiter    *Waiter
	candidate Waiter
}

// runningLoad is what the copies that run hold for one disk copy candidate: the import places of its source, target
// and batch, and the NFC sessions and memory on its ESXi host (copies with no known host count on every host).
type runningLoad struct {
	sourceImports int
	targetImports int
	batchImports  int
	hostSessions  int
	hostMemory    int64
}

// runningUsage scans the running copies once: an entry in BACKGROUND_IMPORT or FINAL_IMPORT holds the charge that was
// stored when its copy was dispatched. The batch sync_limit only throttles the live background sync, not the final
// cutover import. Hosts are counted per source: the same host ID on another source is another host. The entry of the
// candidate itself does not count. The instances are read only when withInstances is set (a source limit or a host cap).
func (s queueService) runningUsage(ctx context.Context, entry QueueEntry, instance Instance, host string, props api.VMwareProperties, withInstances bool) (runningLoad, error) {
	var load runningLoad
	entries, err := s.repo.GetAllByState(ctx, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, api.MIGRATIONSTATUS_FINAL_IMPORT)
	if err != nil {
		return runningLoad{}, fmt.Errorf("Failed to get running imports: %w", err)
	}

	if len(entries) == 0 {
		return load, nil
	}

	instancesByUUID := map[uuid.UUID]Instance{}
	if withInstances {
		instances, err := s.instance.GetAllQueued(ctx, entries)
		if err != nil {
			return runningLoad{}, fmt.Errorf("Failed to get the instances of running imports: %w", err)
		}

		for _, inst := range instances {
			instancesByUUID[inst.UUID] = inst
		}
	}

	for _, e := range entries {
		if e.InstanceUUID == entry.InstanceUUID {
			continue
		}

		if e.Placement.TargetName == entry.Placement.TargetName {
			load.targetImports++
		}

		if e.MigrationStatus == api.MIGRATIONSTATUS_BACKGROUND_IMPORT && e.BatchName == entry.BatchName {
			load.batchImports++
		}

		inst, ok := instancesByUUID[e.InstanceUUID]
		if !ok || inst.Source != instance.Source {
			continue
		}

		load.sourceImports++
		runningHost, sessions := runningHostCharge(e, inst)
		if runningHost == "" || runningHost == host {
			load.hostSessions += sessions
			load.hostMemory += runningHostMemory(e, inst, sessions, props)
		}
	}

	return load, nil
}

// copyLimits are the hard limits of a disk copy candidate besides its host caps: the import limits of its source and
// target, and the background limit of its batch (0 = no limit).
type copyLimits struct {
	sourceImports int
	targetImports int
	batchImports  int
}

// decideCopy applies the admission of a disk copy of the instance that the given command starts: an invalid disk
// policy, an oversized copy and an unknown or stale ESXi host never start and are not waiters; then the hard limits of
// every bucket; then, with the ranked dispatch on, the head rule of the waiter table, which keeps free capacity for a
// better-ranked copy that waits. The caller holds the worker lock. decideCopy reads the running copies and changes
// nothing.
func (s queueService) decideCopy(ctx context.Context, entry QueueEntry, instance Instance, props api.VMwareProperties, limits copyLimits, command api.WorkerCommandType, window Window, now time.Time) (copyDecision, error) {
	// The pass uses the disk library of its queue entry. A disk policy that is not valid for that library fails in the
	// worker, and for a final import only after the source VM is powered off: such a pass does not start, with or
	// without a host limit.
	profile, err := SelectVMCopyProfile(props, entry.DiskLibrary, instance)
	if err != nil {
		return copyDecision{HostDecision: HostDecision{Kind: HostDecisionInvalidPolicy, Command: command, Message: fmt.Sprintf("Waiting for source %q. The disk policy for queued library %q is invalid because %v. "+sourceChangeHint, instance.Source, entry.DiskLibrary, err)}}, nil
	}

	sessionsPerDisk := profile.Policy.SessionsPerDisk()
	cost := CopyCostOf(instance, profile, entry.DiskLibrary)
	charge := hostCharge{host: entry.SourceHost, sessions: cost.Sessions}
	hostLimited := props.HostAdmissionLimited()
	limit, limited := props.GetHostSessionLimit()
	budget, budgeted := props.GetHostNFCMemoryLimitBytes()

	// A pass that exceeds a limit on its own waits even when the host is otherwise idle.
	if limited && charge.sessions > limit {
		remedy := "Raise"
		if sessionsPerDisk > 1 {
			remedy = "Lower nfc_sessions if the limit allows at least one session per parallel disk, or raise"
		}

		return copyDecision{HostDecision: HostDecision{Kind: HostDecisionOversized, Command: command, Bucket: HostSessionsBucket(instance.Source, charge.host), Need: charge.sessions, Free: limit, Message: fmt.Sprintf("Waiting for source %q. The disk copy needs %d NFC sessions (parallel disks: %d, sessions per disk: %d, library %q), exceeding host_session_limit %d. %s host_session_limit only after measuring that the ESXi host can serve %d sessions with this buffer profile. "+sourceChangeHint, instance.Source, charge.sessions, hostParallelDisks(instance), sessionsPerDisk, entry.DiskLibrary, limit, remedy, charge.sessions)}}, nil
	}

	if budgeted && cost.MemoryBytes > budget {
		remedy := "Lower the NFC buffers"
		if entry.DiskLibrary == api.DISKLIBRARY_OPENVDDK && sessionsPerDisk > 1 {
			remedy = "Lower nfc_sessions or the NFC buffers"
		}

		return copyDecision{HostDecision: HostDecision{Kind: HostDecisionOversized, Command: command, Bucket: HostMemoryBucket(instance.Source, charge.host), Need: MemoryKiB(cost.MemoryBytes), Free: FreeMemoryKiB(budget, 0), Message: fmt.Sprintf("Waiting for source %q. The disk copy needs %d KiB of NFC memory (parallel disks: %d, sessions per disk: %d, query sessions per disk: %d, %d KiB per NFC session, library %q), exceeding host_nfc_memory_limit_mib %d. %s, or raise host_nfc_memory_limit_mib only after confirming the NFC memory of the ESXi host. "+sourceChangeHint, instance.Source, cost.MemoryBytes>>10, hostParallelDisks(instance), sessionsPerDisk, api.QuerySessionsPerDisk(entry.DiskLibrary), profile.Policy.SessionMemoryBytes()>>10, entry.DiskLibrary, budget>>20, remedy)}}, nil
	}

	// Without a recent host the charge has no place to count.
	if hostLimited && (entry.SourceHost == "" || now.Sub(entry.SourceHostReadAt) > SourceHostMaxAge) {
		return copyDecision{HostDecision: HostDecision{Kind: HostDecisionUnknownHost, Command: command, Message: "Waiting for the ESXi host of the VM to be read from the source"}}, nil
	}

	need := HostNeed(props, instance.Source, charge.host, cost)
	free := map[Bucket]int{}
	if limits.sourceImports > 0 || limits.targetImports > 0 || limits.batchImports > 0 || hostLimited {
		load, err := s.runningUsage(ctx, entry, instance, charge.host, props, limits.sourceImports > 0 || hostLimited)
		if err != nil {
			return copyDecision{}, err
		}

		if limits.sourceImports > 0 {
			need[SourceImportBucket(instance.Source)] = 1
			free[SourceImportBucket(instance.Source)] = limits.sourceImports - load.sourceImports
		}

		if limits.targetImports > 0 {
			need[TargetImportBucket(entry.Placement.TargetName)] = 1
			free[TargetImportBucket(entry.Placement.TargetName)] = limits.targetImports - load.targetImports
		}

		if limits.batchImports > 0 && command == api.WORKERCOMMAND_IMPORT_DISKS {
			need[BatchBackgroundBucket(entry.BatchName)] = 1
			free[BatchBackgroundBucket(entry.BatchName)] = limits.batchImports - load.batchImports
		}

		if limited {
			free[HostSessionsBucket(instance.Source, charge.host)] = limit - load.hostSessions
		}

		if budgeted {
			free[HostMemoryBucket(instance.Source, charge.host)] = FreeMemoryKiB(budget, load.hostMemory)
		}
	}

	candidate := Waiter{Entry: entry.InstanceUUID, Rank: NewRankKey(RankClassOf(command, entry), entry, instance, window), Need: need, SeenAt: now}
	if hostLimited {
		candidate.HostValidUntil = entry.SourceHostReadAt.Add(SourceHostMaxAge)
	}

	table, ranked := s.rankedTable()
	admission := table.Admit(candidate, free, now)
	if admission.Admitted {
		return copyDecision{HostDecision: HostDecision{Kind: HostDecisionFits, Command: command}, charge: charge, fit: profile.fit, candidate: candidate}, nil
	}

	decision := copyDecision{HostDecision: HostDecision{Kind: HostDecisionBusy, Command: command, Bucket: admission.Bucket, Need: admission.Need, Free: admission.Free, Head: admission.Head, Reason: admission.Reason}, candidate: candidate}
	if ranked {
		decision.waiter = &candidate
	}

	if admission.Head != uuid.Nil {
		decision.Kind = HostDecisionReserved
		front := admission.Head.String()
		head, err := s.instance.GetByUUID(ctx, admission.Head)
		if err != nil && !errors.Is(err, ErrNotFound) {
			return copyDecision{}, fmt.Errorf("Failed to get instance %q: %w", admission.Head, err)
		}

		if err == nil && head.GetName() != "" {
			front = head.GetName()
		}

		decision.Message = fmt.Sprintf("Waiting for %s: reserved for VM %q, which goes first (%s)", bucketText(admission.Bucket), front, admission.Reason)
		return decision, nil
	}

	switch admission.Bucket.Kind {
	case BucketHostSessions:
		decision.Message = fmt.Sprintf("Waiting for other disk copies on ESXi host %q to finish (host_session_limit %d)", charge.host, limit)
	case BucketHostMemory:
		decision.Message = fmt.Sprintf("Waiting for other disk copies on ESXi host %q to finish (host_nfc_memory_limit_mib %d)", charge.host, budget>>20)
	default:
		decision.Message = string(api.MIGRATIONSTATUS_WAITING_IMPORT)
	}

	return decision, nil
}

// bucketText names a bucket in a wait message.
func bucketText(bucket Bucket) string {
	switch bucket.Kind {
	case BucketSourceImports:
		return fmt.Sprintf("an import place of source %q", bucket.Scope)
	case BucketTargetImports:
		return fmt.Sprintf("an import place of target %q", bucket.Scope)
	case BucketBatchBackground:
		return fmt.Sprintf("a background import place of batch %q", bucket.Scope)
	case BucketHostSessions:
		return fmt.Sprintf("the NFC sessions of ESXi host %q", bucket.Host)
	case BucketHostMemory:
		return fmt.Sprintf("the NFC memory of ESXi host %q", bucket.Host)
	}

	return string(bucket.Kind)
}

// rankedTable returns the waiter table of the ranked dispatch and true, or an empty table and false when the ranked
// dispatch is off: then only the hard limits apply. The caller holds the worker lock.
func (s queueService) rankedTable() (*WaiterTable, bool) {
	if s.waiters == nil || s.ranked == nil || s.ranked.disabled {
		return NewWaiterTable(), false
	}

	return s.waiters, true
}

// SetRankedDispatch turns the ranked dispatch and the creation holds on or off (settings.disable_ranked_dispatch). A
// change clears the waiter table and starts a new generation, so that a creation pass that began before it publishes
// nothing.
func (s queueService) SetRankedDispatch(enabled bool) {
	s.workerLock.Lock()
	defer s.workerLock.Unlock()

	if s.ranked == nil || s.ranked.disabled != enabled {
		return
	}

	s.ranked.disabled = !enabled
	s.ranked.generation++
	if s.waiters != nil {
		s.waiters.Clear()
	}
}

// CreationHoldSnapshot is what the creation pass reads before its transaction: whether the ranked dispatch is on, its
// generation, and a copy of the creation holds that live now. HeadNeeds holds, for each bucket that a hold needs, the
// need of the best-ranked fresh waiter or hold in that bucket (WaiterTable.HeadNeed): the capacity that the dispatch
// keeps from the repeated passes there (#248). HeadEntries holds the entry of that waiter or hold.
type CreationHoldSnapshot struct {
	Enabled     bool
	Generation  int64
	Holds       []Waiter
	HeadNeeds   map[Bucket]int
	HeadEntries map[Bucket]uuid.UUID
}

// CreationHoldSnapshot returns the snapshot of the creation holds. The creation pass calls it before its transaction,
// never inside it.
func (s queueService) CreationHoldSnapshot() CreationHoldSnapshot {
	s.workerLock.Lock()
	defer s.workerLock.Unlock()

	table, ranked := s.rankedTable()
	snapshot := CreationHoldSnapshot{Enabled: ranked}
	if s.ranked != nil {
		snapshot.Generation = s.ranked.generation
	}

	if ranked {
		snapshot.Holds = table.CreationHolds()
		now := time.Now().UTC()
		for _, hold := range snapshot.Holds {
			for bucket := range hold.Need {
				if snapshot.HeadNeeds == nil {
					snapshot.HeadNeeds = map[Bucket]int{}
					snapshot.HeadEntries = map[Bucket]uuid.UUID{}
				}

				snapshot.HeadEntries[bucket], snapshot.HeadNeeds[bucket] = table.HeadNeed(bucket, now)
			}
		}
	}

	return snapshot
}

// FinishCreationPass publishes the creation holds of one creation pass after its transaction committed, also for a pass
// with no holds. A pass of an older generation, or with the ranked dispatch off, publishes nothing.
func (s queueService) FinishCreationPass(generation int64, holds []Waiter) {
	s.workerLock.Lock()
	defer s.workerLock.Unlock()

	table, ranked := s.rankedTable()
	if !ranked || s.ranked.generation != generation {
		return
	}

	table.FinishCreationPass(holds)
}

// PreviewHostAdmission returns the admission decision of the next disk copy of the queue entry, by the rule of the
// dispatch: its disk policy, the import limits of its source, target and batch, its host caps, its ESXi host and, with the
// ranked dispatch on, the waiters. The next copy is a background copy for a VM in its background stage that supports
// background import, else the copy that the dispatch gives at the window (idleFinalCommand: a bounded top-up or the final
// import once the window has begun); it does not depend on the worker, its contact or its VM. For a parked entry it differs
// from the poll on purpose: the poll gives IDLE while the park marker holds, the preview predicts the copy of the woken
// worker (#169). It reads in its own transaction and
// changes no waiter, no charge and no entry.
func (s queueService) PreviewHostAdmission(ctx context.Context, id uuid.UUID) (HostDecision, error) {
	if transaction.InTransaction(ctx) {
		return HostDecision{}, errors.New("Cannot preview a host admission inside a transaction")
	}

	s.workerLock.Lock()
	defer s.workerLock.Unlock()

	decision, err := s.previewCopy(ctx, id, "", WorkerVisit{}, 0)
	if err != nil {
		return HostDecision{}, err
	}

	return decision.HostDecision, nil
}

// KeepWaiter keeps the place of a queue entry whose worker does not poll (#169: a parked or starting worker): it takes
// the decision of PreviewHostAdmission and then, with the ranked dispatch on, sets the waiter of the entry (the same
// needs and rank as the dispatch) when its copy fits now or waits for contention, and removes it for every other
// decision. The waiter expires as a dispatch waiter does, WaiterMaxAge after the last call. It writes no charge and no
// entry. A stale renewal changes no waiter.
func (s queueService) KeepWaiter(ctx context.Context, id uuid.UUID, visit WorkerVisit, seq int64) (HostDecision, error) {
	if transaction.InTransaction(ctx) {
		return HostDecision{}, errors.New("Cannot keep a waiter inside a transaction")
	}

	s.workerLock.Lock()
	defer s.workerLock.Unlock()

	decision, err := s.previewCopy(ctx, id, OwnerPark, visit, seq)
	if err != nil {
		return HostDecision{}, err
	}

	table, ranked := s.rankedTable()
	switch {
	case !ranked || decision.Kind == HostDecisionStale:
	case decision.Kind == HostDecisionFits || decision.Kind == HostDecisionBusy || decision.Kind == HostDecisionReserved:
		table.Upsert(decision.candidate)
	default:
		table.Remove(id)
	}

	return decision.HostDecision, nil
}

// previewCopy decides the next disk copy of the queue entry in its own transaction. The caller holds the worker lock.
func (s queueService) previewCopy(ctx context.Context, id uuid.UUID, ignore OwnerKind, visit WorkerVisit, seq int64) (copyDecision, error) {
	var decision copyDecision
	err := transaction.Do(ctx, func(ctx context.Context) error {
		entry, err := s.GetByInstanceUUID(ctx, id)
		if ignore == OwnerPark && errors.Is(err, ErrNotFound) {
			decision.Kind = HostDecisionStale
			return nil
		}

		if err != nil {
			return fmt.Errorf("Failed to get queue entry for instance %q: %w", id, err)
		}

		if ignore == OwnerPark {
			if VisitOf(*entry) != visit || visit.MigrationStatus != api.MIGRATIONSTATUS_IDLE || visit.ImportStage != IMPORTSTAGE_FINAL {
				decision.Kind = HostDecisionStale
				return nil
			}

			cursor, err := s.cursors.Get(ctx, entry.ID)
			if err != nil {
				return err
			}

			if cursor.Seq != seq {
				decision.Kind = HostDecisionStale
				return nil
			}
		}

		instance, err := s.instance.GetByUUID(ctx, id)
		if err != nil {
			return fmt.Errorf("Failed to get instance %q: %w", id, err)
		}

		batch, err := s.batch.GetByName(ctx, entry.BatchName)
		if err != nil {
			return fmt.Errorf("Failed to get queue entry batch %q: %w", entry.BatchName, err)
		}

		// As in the dispatch: a batch that resets or does not run, and an entry that another operation owns, get no copy.
		if batch.ResetSince.Valid || s.owners.BusyExcept(id, ignore) != nil || batch.Status != api.BATCHSTATUS_RUNNING {
			decision = copyDecision{HostDecision: HostDecision{Kind: HostDecisionNoCopy}}
			return nil
		}

		source, err := s.source.GetByName(ctx, instance.Source)
		if err != nil {
			return fmt.Errorf("Failed to get source %q: %w", instance.Source, err)
		}

		// As in the dispatch: the worker of a refused source gets no command, so it gets no copy (#466).
		if s.workerLoginRefused(*source) {
			decision = copyDecision{HostDecision: HostDecision{Kind: HostDecisionNoCopy}}
			return nil
		}

		var props api.VMwareProperties
		err = json.Unmarshal(source.Properties, &props)
		if err != nil {
			return fmt.Errorf("Failed to get source %q properties: %w", instance.Source, err)
		}

		target, err := s.target.GetByName(ctx, entry.Placement.TargetName)
		if err != nil {
			return fmt.Errorf("Failed to get target %q: %w", entry.Placement.TargetName, err)
		}

		var targetProps api.IncusProperties
		err = json.Unmarshal(target.Properties, &targetProps)
		if err != nil {
			return fmt.Errorf("Failed to get target %q properties: %w", target.Name, err)
		}

		instance.Properties.Apply(instance.Overrides.InstancePropertiesConfigurable)

		var command api.WorkerCommandType
		switch {
		case entry.ImportStage == IMPORTSTAGE_BACKGROUND && instance.Properties.SupportsBackgroundImport():
			command = api.WORKERCOMMAND_IMPORT_DISKS
		case entry.ImportStage == IMPORTSTAGE_BACKGROUND || entry.ImportStage == IMPORTSTAGE_FINAL:
			// As in the poll, a VM without background import waits for its window like a worker after its first copy.
			command = s.idleFinalCommand(ctx, *entry, *instance, batch.Config)
		}

		if command != api.WORKERCOMMAND_IMPORT_DISKS && command != api.WORKERCOMMAND_FINALIZE_IMPORT {
			decision = copyDecision{HostDecision: HostDecision{Kind: HostDecisionNoCopy}}
			return nil
		}

		var window Window
		if command == api.WORKERCOMMAND_FINALIZE_IMPORT {
			next, _, err := s.getNextWindow(ctx, *entry)
			if err != nil && !incusAPI.StatusErrorCheck(err, http.StatusNotFound) {
				return err
			}

			if err == nil && next != nil {
				window = *next
			}
		}

		limits := copyLimits{sourceImports: props.ImportLimit, targetImports: targetProps.ImportLimit, batchImports: batch.Defaults.SyncLimit}
		decision, err = s.decideCopy(ctx, *entry, *instance, props, limits, command, window, time.Now().UTC())
		return err
	})
	if err != nil {
		return copyDecision{}, err
	}

	return decision, nil
}

// admitHostSessions checks a new disk copy of the instance against the host caps of its source (the NFC sessions and
// the NFC memory of its ESXi host) and, with the ranked dispatch on, the waiters of those buckets. It returns the charge
// to store for the new copy, or a wait message if the copy can not start now. It changes nothing. The caller holds the
// worker lock.
func (s queueService) admitHostSessions(ctx context.Context, entry QueueEntry, instance Instance, props api.VMwareProperties) (hostCharge, string, error) {
	command := api.WORKERCOMMAND_IMPORT_DISKS
	if entry.ImportStage == IMPORTSTAGE_FINAL {
		command = api.WORKERCOMMAND_FINALIZE_IMPORT
	}

	decision, err := s.decideCopy(ctx, entry, instance, props, copyLimits{}, command, Window{}, time.Now().UTC())
	if err != nil {
		return hostCharge{}, "", err
	}

	if decision.Kind != HostDecisionFits {
		return hostCharge{}, decision.Message, nil
	}

	return decision.charge, "", nil
}

// commandSource returns the source of a worker command with the disk policy of the copy of the instance (the profile of
// SelectVMCopyProfile for the queued library) written explicitly into its properties: transports and every NFC setting.
// A worker of this daemon version keeps the source of its first command and resolves explicit values, so it reads with
// exactly the policy that the daemon charges, whatever library defaults its binary has. A worker started before the
// daemon was upgraded keeps its older source: upgrade the daemon between batches (docs/mmv2/PLANNER.md). Every other
// property keeps its stored bytes. On an error the stored source is returned unchanged with the error.
func commandSource(source Source, instance Instance, library api.DiskLibrary) (Source, error) {
	if source.SourceType != api.SOURCETYPE_VMWARE {
		return source, nil
	}

	var props api.VMwareProperties
	err := json.Unmarshal(source.Properties, &props)
	if err != nil {
		return source, err
	}

	profile, err := SelectVMCopyProfile(props, library, instance)
	if err != nil {
		return source, err
	}

	// The stored form of a policy has no omitempty tags and the JSON names of the source properties, so it writes every
	// setting, also an explicit 0.
	patch, err := json.Marshal(storedDiskPolicy(profile.Policy))
	if err != nil {
		return source, err
	}

	fields := map[string]json.RawMessage{}
	err = json.Unmarshal(source.Properties, &fields)
	if err != nil {
		return source, err
	}

	err = json.Unmarshal(patch, &fields)
	if err != nil {
		return source, err
	}

	// The object is written by hand: json.Marshal of the map would compact the other values and HTML-escape the strings
	// in them, credentials included. Every other property keeps its stored bytes.
	var buf bytes.Buffer
	buf.WriteByte('{')
	for i, key := range slices.Sorted(maps.Keys(fields)) {
		name, err := json.Marshal(key)
		if err != nil {
			return source, err
		}

		if i > 0 {
			buf.WriteByte(',')
		}

		buf.Write(name)
		buf.WriteByte(':')
		buf.Write(fields[key])
	}

	buf.WriteByte('}')
	source.Properties = buf.Bytes()
	return source, nil
}

// runningHostMemory prices the stored session count with the source buffers and the queued library's query sessions.
// The source cannot change while a batch runs. A session reduction is priced exactly. A copy with reduced buffers
// is over-priced, which leaves less room for other copies on the host and is the safe direction.
func runningHostMemory(entry QueueEntry, instance Instance, sessions int, props api.VMwareProperties) int64 {
	buffers := api.VMwareDiskPolicy{NFCBufferSizeIn64KB: props.NFCBufferSizeIn64KB, NFCBufferCount: props.NFCBufferCount}
	return buffers.CopyMemoryBytes(entry.DiskLibrary, hostParallelDisks(instance), sessions)
}

// runningHostCharge returns the ESXi host on which a running disk copy counts, and its NFC sessions. An empty host
// means that the copy counts on every host of its source.
func runningHostCharge(entry QueueEntry, instance Instance) (string, int) {
	if entry.ChargedHost != "" {
		return entry.ChargedHost, entry.ChargedSessions
	}

	// A copy that was dispatched without a host charge counts on its last known host, or on every host of its source
	// while that host is unknown. Only a copy without a stored session count needs its cost estimated: it is from
	// before the host limit, when every disk reader held one NFC session, so the disk policy of today is not used for
	// it.
	sessions := entry.ChargedSessions
	if sessions == 0 {
		sessions = hostSessionCost(instance, legacySessionsPerDisk)
	}

	return entry.SourceHost, sessions
}

func activeWorkerCommand(status api.MigrationStatusType) api.WorkerCommandType {
	switch status {
	case api.MIGRATIONSTATUS_BACKGROUND_IMPORT:
		return api.WORKERCOMMAND_IMPORT_DISKS
	case api.MIGRATIONSTATUS_FINAL_IMPORT:
		return api.WORKERCOMMAND_FINALIZE_IMPORT
	case api.MIGRATIONSTATUS_POST_IMPORT:
		return api.WORKERCOMMAND_POST_IMPORT
	default:
		return api.WORKERCOMMAND_UNKNOWN
	}
}

// topupOutcome returns an empty string while another bounded pass is allowed.
func (q QueueEntry) topupOutcome(config api.BatchConfig) string {
	maxPasses := config.PrecutoverTopupMaxPasses
	if maxPasses == 0 {
		maxPasses = 2
	}

	threshold := config.PrecutoverTopupConvergedBytes
	if threshold == 0 {
		threshold = 2 << 30
	}

	// A reissued initial copy can report a small delta. Only extra passes can establish convergence.
	if q.BackgroundPasses >= 2 && q.LastPassChangedBytes.Valid && q.LastPassChangedBytes.Int64 < threshold {
		return "converged"
	}

	if q.BackgroundPasses-1 < maxPasses {
		return ""
	}

	if !q.LastPassChangedBytes.Valid {
		return "convergence unknown"
	}

	return "convergence not confirmed"
}

func (s queueService) dispatchCursor(ctx context.Context, queueID int64, cmd *WorkerCommand, resend, invalidated bool) error {
	switch cmd.Command {
	case api.WORKERCOMMAND_IMPORT_DISKS, api.WORKERCOMMAND_FINALIZE_IMPORT:
		err := s.cursors.RecordDelivery(ctx, queueID, resend, invalidated)
		if err != nil {
			return err
		}

	case api.WORKERCOMMAND_POST_IMPORT:
		if !resend && !invalidated {
			err := s.cursors.Invalidate(ctx, queueID, "")
			if err != nil {
				return err
			}
		}
	default:
		return nil
	}

	cursor, err := s.cursors.Get(ctx, queueID)
	if err != nil || cursor.Generation == "" {
		return err
	}

	cmd.Cursor = &api.Cursor{
		Seq:        cursor.Seq,
		Generation: cursor.Generation,
		Deliveries: cursor.Deliveries,
		Disks:      map[string]api.CursorDisk{},
	}

	if cmd.Command == api.WORKERCOMMAND_POST_IMPORT {
		return nil
	}

	disks, err := s.validCursors(ctx, queueID, cursor.Generation)
	if err != nil {
		return err
	}

	for disk, changeID := range disks {
		cmd.Cursor.Disks[disk] = api.CursorDisk{State: api.CursorComplete, ChangeID: changeID}
	}

	return nil
}

// validCursors returns the COMPLETE cursors of the generation whose change ID parses.
func (s queueService) validCursors(ctx context.Context, queueID int64, generation string) (map[string]string, error) {
	disks, err := s.cursors.Complete(ctx, queueID, generation)
	if err != nil {
		return nil, err
	}

	valid := make(map[string]string, len(disks))
	for disk, changeID := range disks {
		_, err := vmware.ParseChangeID(changeID)
		if err == nil {
			valid[disk] = changeID
		}
	}

	return valid, nil
}

// missingFinalCursor returns the first migrated disk of the instance without a valid COMPLETE cursor of the generation.
func (s queueService) missingFinalCursor(ctx context.Context, queueID int64, generation string, instance Instance) (string, error) {
	valid, err := s.validCursors(ctx, queueID, generation)
	if err != nil {
		return "", err
	}

	for i, disk := range instance.Properties.Disks {
		if disk.Name == "" || (i > 0 && !disk.Supported) {
			continue
		}

		_, ok := valid[disk.Name]
		if !ok {
			return disk.Name, nil
		}
	}

	return "", nil
}

// finalizeGuarded reports whether a final import of the entry must not copy a disk in full; it reads only the pass count and the batch override.
func finalizeGuarded(entry QueueEntry, batch Batch) bool {
	return entry.BackgroundPasses >= 1 && !batch.Config.AllowFullCopyAtFinalize
}

// finalGuardStop is the ERROR message of a protected final import that the guard stopped before the source VM was powered off.
func finalGuardStop(disk string, diverted bool) string {
	reason := "background copying is not possible for it"
	if diverted {
		reason = "the guard already ran one background pass for it"
	}

	return fmt.Sprintf("Final import stopped before a full copy of disk %q: it has no valid change-tracking cursor and %s. The source VM keeps running. Check change tracking (CBT) on the source VM, then cancel and retry the migration, or allow a full copy at finalize in the batch configuration, which can keep the source VM off for hours.", disk, reason)
}

// batchWaitMessage is the message of an idle entry whose batch does not run.
const batchWaitMessage = "Waiting for the batch to run"

const (
	loginHoldBefore = "VMware source refused the login. Worker commands are on hold. If the password was restored in vCenter, re-save the source unchanged. Otherwise update the source credentials and save. Both actions are allowed while batches run."
	loginHoldDuring = "VMware source refused the login. Worker commands are on hold. The source VM may be off. Re-save the restored credentials or update the source credentials and save now. Cancel the migration to request source recovery. Recovery may require working credentials."
	loginHoldAfter  = "VMware source refused the login. Post-import is on hold. The source VM may be off and this entry will not reset when its migration window ends. Keep the source VM off to preserve the completed copy. Save working source credentials now to continue in an eligible window, or cancel to request source recovery."
	postImportWait  = "Waiting for an eligible migration window to begin post-import. The source VM may be off. Cancel to request source recovery."
)

func loginHoldMessage(q QueueEntry) string {
	switch {
	case q.MigrationStatus == api.MIGRATIONSTATUS_IDLE && q.ImportStage == IMPORTSTAGE_COMPLETE:
		return loginHoldAfter
	case q.MigrationStatus == api.MIGRATIONSTATUS_POST_IMPORT || (q.MigrationStatus == api.MIGRATIONSTATUS_FINAL_IMPORT && !q.FinalPowerCheckPending):
		return loginHoldDuring
	default:
		return loginHoldBefore
	}
}

// loginRefusedPrefix starts the block reason of an entry whose source refused the login (the daemon's
// blockedReasonLogin).
const loginRefusedPrefix = "VMware source refused the login:"

// VerificationWaitMessage marks a pending background import verification despite a restriction override (#417).
// It also replaces a login refusal that no longer applies (#466). Cancellation clears it.
const VerificationWaitMessage = "Waiting for the background import verification of the VM disks"

// PowerCheckWaitMessage explains why a final import still waits for the power state of the source VM (#551).
const PowerCheckWaitMessage = "The migration manager cannot read the power state of the source VM. The final import will start when the power state can be read."

func isLoginHold(message string) bool {
	return message == loginHoldBefore || message == loginHoldDuring || message == loginHoldAfter
}

// isWorkerLoginText reports whether message is a fixed text of a worker that did not log in or whose login the source
// refused (#466).
func isWorkerLoginText(message string) bool {
	text := strings.TrimSuffix(message, api.WorkerLoginSourceOffText)
	return text == api.WorkerLoginRefusedText || text == api.WorkerLoginHeldText || text == api.WorkerLoginChangedText ||
		text == api.WorkerLoginDeniedText
}

// setStatusMessage stores a new status message of the entry, and changes nothing else.
func (s queueService) setStatusMessage(ctx context.Context, q *QueueEntry, message string) error {
	if q.MigrationStatusMessage == message {
		return nil
	}

	q.MigrationStatusMessage = message
	err := s.repo.Update(ctx, *q)
	if err != nil {
		return fmt.Errorf("Failed updating queue entry %q message: %w", q.InstanceUUID.String(), err)
	}

	return nil
}

type workerAttemptKey struct{}

// WithWorkerAttempt binds a request authenticated by a worker token to that attempt.
func WithWorkerAttempt(ctx context.Context, token uuid.UUID) context.Context {
	return context.WithValue(ctx, workerAttemptKey{}, token)
}

// WorkerAttemptOf returns the attempt token of a request that a worker token authenticated.
func WorkerAttemptOf(ctx context.Context) (uuid.UUID, bool) {
	token, ok := ctx.Value(workerAttemptKey{}).(uuid.UUID)
	return token, ok
}

func checkWorkerAttempt(ctx context.Context, q *QueueEntry) error {
	token, ok := ctx.Value(workerAttemptKey{}).(uuid.UUID)
	if ok && token != q.SecretToken {
		return incusAPI.StatusErrorf(http.StatusUnauthorized, "Worker attempt has changed")
	}

	return nil
}

// BeginWorkerPoll reserves active commands before commit and issues their execution only after it.
func (s queueService) BeginWorkerPoll(ctx context.Context, id uuid.UUID) (WorkerPoll, error) {
	if transaction.InTransaction(ctx) {
		return nil, errors.New("Cannot begin a worker poll inside a transaction")
	}

	s.workerLock.Lock()
	defer s.workerLock.Unlock()

	// A waiter that did not poll again for WaiterMaxAge reserves nothing.
	if s.waiters != nil {
		s.waiters.Expire(time.Now().UTC())
	}

	var workerCommand WorkerCommand
	var admission workerAdmission
	var excess error
	p := &workerPoll{s: s, id: id}

	err := transaction.Do(ctx, func(ctx context.Context) error {
		queueEntry, err := s.GetByInstanceUUID(ctx, id)
		if err != nil {
			return fmt.Errorf("Failed to get queue entry for instance %q: %w", id, err)
		}

		err = checkWorkerAttempt(ctx, queueEntry)
		if err != nil {
			return err
		}

		p.visit = VisitOf(*queueEntry)
		if queueEntry.WorkerRecoverySince.Valid {
			return fmt.Errorf("Instance %q: the recovery of its worker is in progress: %w", id, ErrOperationNotPermitted)
		}

		instance, err := s.instance.GetByUUID(ctx, id)
		if err != nil {
			return fmt.Errorf("Failed to get instance %q: %w", id, err)
		}

		command := api.WORKERCOMMAND_IDLE
		if queueEntry.MigrationStatus != api.MIGRATIONSTATUS_IDLE {
			// A conversion is sent again only while none of its RUNNING was accepted: the worker converts only after that.
			command = activeWorkerCommand(queueEntry.MigrationStatus)
			resend := command == api.WORKERCOMMAND_IMPORT_DISKS || command == api.WORKERCOMMAND_FINALIZE_IMPORT ||
				(command == api.WORKERCOMMAND_POST_IMPORT && queueEntry.LastWorkerStatus != api.WORKERRESPONSE_RUNNING)
			if !resend {
				// The worker of a failed entry polls until an operator cancels or retries it (#526).
				if queueEntry.MigrationStatus == api.MIGRATIONSTATUS_ERROR {
					return ErrWorkerEntryFailed
				}

				return fmt.Errorf("Instance '%s' isn't idle: %s (%s): %w", instance.Properties.Location, queueEntry.MigrationStatus, queueEntry.MigrationStatusMessage, ErrOperationNotPermitted)
			}
		}

		// An interrupted preview fences the previous delivery even if this poll returns IDLE.
		cursor, err := s.cursors.Get(ctx, queueEntry.ID)
		if err != nil {
			return err
		}

		if cursor.Preview {
			err = s.cursors.Invalidate(ctx, queueEntry.ID, "")
			if err != nil {
				return err
			}
		}

		// Fetch the source for the instance.
		source, err := s.source.GetByName(ctx, instance.Source)
		if err != nil {
			return fmt.Errorf("Failed to get source %q: %w", instance.Source, err)
		}

		instance.Properties.Apply(instance.Overrides.InstancePropertiesConfigurable)

		// The worker reads with the disk policy that the daemon charges for this VM, written explicitly into the source
		// of the command (#248). A policy that does not resolve leaves the stored source: no disk copy is sent with it.
		cmdSource, sourceErr := commandSource(*source, *instance, queueEntry.DiskLibrary)
		p.source = *source

		// The logins of a VMware command are bound to the stored source it was built from (#466).
		admission.binding = nil
		if source.SourceType == api.SOURCETYPE_VMWARE {
			bound := *source
			bound.Properties = slices.Clone(source.Properties)
			admission.binding = &LoginBinding{Source: bound}
		}

		distro, distroVersion := instance.GetDistribution(true)
		workerCommand = WorkerCommand{
			Command:       command,
			Location:      instance.Properties.Location,
			SourceType:    source.SourceType,
			Source:        cmdSource,
			Architecture:  instance.GetArchitecture(),
			OSType:        instance.GetOSType(true),
			Distro:        distro,
			DistroVersion: distroVersion,
			DiskLibrary:   queueEntry.DiskLibrary,
		}

		batch, err := s.batch.GetByName(ctx, queueEntry.BatchName)
		if err != nil {
			return fmt.Errorf("Failed to get queue entry batch %q: %w", queueEntry.BatchName, err)
		}

		workerCommand.IncusAgent = api.ResolveIncusAgentConfig(batch.Config.IncusAgent, instance.Overrides.IncusAgent)
		if workerCommand.IncusAgent == nil {
			workerCommand.IncusAgent = api.DefaultIncusAgentConfig()
		}

		// An entry that another operation owns, for example a cancel, gets IDLE: no dispatch, no execution, no cursor
		// delivery and no status or charge write until the owner releases it.
		owner := s.owners.current(id)
		if batch.ResetSince.Valid || owner != nil || cursor.Parked() {
			admission.keepWaiter = !batch.ResetSince.Valid && batch.Status == api.BATCHSTATUS_RUNNING &&
				(owner == nil || owner.Kind == OwnerPark)
			workerCommand.Command = api.WORKERCOMMAND_IDLE
			return nil
		}

		if s.workerLoginRefused(*source) {
			workerCommand = WorkerCommand{Command: api.WORKERCOMMAND_IDLE}
			p.observed, _ = s.executions.observation(id)
			return s.setStatusMessage(ctx, queueEntry, loginHoldMessage(*queueEntry))
		}

		resuming := isLoginHold(queueEntry.MigrationStatusMessage)
		if resuming {
			message := string(queueEntry.MigrationStatus)
			if command == api.WORKERCOMMAND_IDLE {
				message = "Waiting for migration window"
				if queueEntry.ImportStage == IMPORTSTAGE_COMPLETE {
					message = postImportWait
				}
			}

			err = s.setStatusMessage(ctx, queueEntry, message)
			if err != nil {
				return err
			}
		}

		// The first poll after a start by the parking replaces the wake text; a copy that starts writes its own (#169).
		if queueEntry.MigrationStatusMessage == ParkWakeMessage {
			err = s.setStatusMessage(ctx, queueEntry, "Waiting for migration window")
			if err != nil {
				return err
			}
		}

		dispatch := func(resend bool) error {
			if workerCommand.Command == api.WORKERCOMMAND_IDLE {
				return nil
			}

			// A disk copy reads with the policy in its command, so it needs the explicit policy of the VM.
			copyCommand := workerCommand.Command == api.WORKERCOMMAND_IMPORT_DISKS || workerCommand.Command == api.WORKERCOMMAND_FINALIZE_IMPORT
			if copyCommand && sourceErr != nil {
				return fmt.Errorf("Instance %q: the disk policy of source %q for queued library %q is invalid because %v: %w", id, instance.Source, queueEntry.DiskLibrary, sourceErr, ErrOperationNotPermitted)
			}

			kind := OwnerDispatch
			if workerCommand.Command == api.WORKERCOMMAND_FINALIZE_IMPORT {
				kind = OwnerFinalPrep
				p.overrides = instance.Overrides
				p.sourceID = instance.Properties.SourceSpecificID
				p.pending = queueEntry.FinalPowerCheckPending
				if p.pending && hasPowerOverride(p.overrides) {
					queueEntry.ClearPowerCheckWait()
					queueEntry.FinalPowerCheckPending = false
					queueEntry.Placement.Running = p.overrides.StartedAfterMigration
					err := s.repo.Update(ctx, *queueEntry)
					if err != nil {
						return err
					}

					p.pending = false
				}
			}

			p.visit = VisitOf(*queueEntry)
			var err error
			p.owner, err = s.owners.TryAcquire(id, kind)
			if err != nil {
				return err
			}

			return s.dispatchCursor(ctx, queueEntry.ID, &workerCommand, resend, cursor.Preview)
		}

		// Reuse the existing admission and window even if the first delivery was lost; a re-send is never diverted.
		if command != api.WORKERCOMMAND_IDLE {
			if command == api.WORKERCOMMAND_IMPORT_DISKS || command == api.WORKERCOMMAND_FINALIZE_IMPORT {
				admission.visit = VisitOf(*queueEntry)
				count, refused := s.executions.refuseDispatch(id, admission.visit)
				if refused {
					name := "IMPORT_DISKS"
					if command == api.WORKERCOMMAND_FINALIZE_IMPORT {
						name = "FINALIZE_IMPORT"
					}

					excess = fmt.Errorf("Instance %q: refusing another %s command after %d dispatches in this phase: %w", id, name, count, ErrOperationNotPermitted)
					if resuming {
						// Commit the replacement message even when this poll exhausts the visit.
						return nil
					}

					return excess
				}
			}

			workerCommand.ForbidFullCopy = command == api.WORKERCOMMAND_FINALIZE_IMPORT && finalizeGuarded(*queueEntry, *batch)
			workerCommand.PostImportResend = command == api.WORKERCOMMAND_POST_IMPORT
			return dispatch(true)
		}

		// A batch that does not run starts no disk pass and no final import, which powers the source off. The conversion
		// after a finished final import still runs: its source is already off.
		if batch.Status != api.BATCHSTATUS_RUNNING && queueEntry.ImportStage != IMPORTSTAGE_COMPLETE {
			return s.setStatusMessage(ctx, queueEntry, batchWaitMessage)
		}

		// A batch that runs again replaces the wait message before any branch can return without a write.
		if queueEntry.MigrationStatusMessage == batchWaitMessage {
			err = s.setStatusMessage(ctx, queueEntry, "Waiting for migration window")
			if err != nil {
				return err
			}
		}

		var sourceProperties api.VMwareProperties
		err = json.Unmarshal(source.Properties, &sourceProperties)
		if err != nil {
			return fmt.Errorf("Failed to get source %q properties: %w", instance.Source, err)
		}

		target, err := s.target.GetByName(ctx, queueEntry.Placement.TargetName)
		if err != nil {
			return fmt.Errorf("Failed to get target %q: %w", queueEntry.Placement.TargetName, err)
		}

		var targetProperties api.IncusProperties
		err = json.Unmarshal(target.Properties, &targetProperties)
		if err != nil {
			return fmt.Errorf("Failed to get target %q properties: %w", target.Name, err)
		}

		newStatusMessage := queueEntry.MigrationStatusMessage
		newStatus := queueEntry.MigrationStatus
		newImportStage := queueEntry.ImportStage

		windowName := queueEntry.GetWindowName()

		// The command is decided first, as if every place were free. The import limits, the host caps and the planner
		// order then apply to a disk copy in one place, below (#248). The post-import step copies no disk, so none of them
		// holds it.
		var rankWindow Window
		shouldBackgroundSync := queueEntry.ImportStage == IMPORTSTAGE_BACKGROUND && instance.Properties.SupportsBackgroundImport()
		if shouldBackgroundSync {
			// If we can do a background disk sync, kick it off.
			workerCommand.Command = api.WORKERCOMMAND_IMPORT_DISKS

			newStatus = api.MIGRATIONSTATUS_BACKGROUND_IMPORT
			newStatusMessage = string(api.MIGRATIONSTATUS_BACKGROUND_IMPORT)
		} else {
			// A finished final copy whose assigned window ended waits for its deadline reset, also when another window has
			// begun: after a source restart the copy is stale, and no later window may convert it (#18).
			if queueEntry.MigrationStatus == api.MIGRATIONSTATUS_IDLE && queueEntry.ImportStage == IMPORTSTAGE_COMPLETE && windowName != nil {
				assigned, err := s.window.GetByNameAndBatch(ctx, *windowName, queueEntry.BatchName)
				if err != nil && !errors.Is(err, ErrNotFound) {
					return err
				}

				if err == nil && assigned.Ended() {
					return s.setStatusMessage(ctx, queueEntry, postImportWait)
				}
			}

			window, configured, err := s.getNextWindow(ctx, *queueEntry)
			if err != nil && !incusAPI.StatusErrorCheck(err, http.StatusNotFound) {
				return err
			}

			var begun bool
			log := slog.With(slog.String("location", instance.Properties.Location), slog.String("batch", queueEntry.BatchName))
			if err != nil {
				log.Warn("No matching migration window found, skipping final import for now", slog.Any("error", err))
			} else {
				begun = window.Begun()
				log.Info("Selected migration window", slog.String("start", window.Start.String()), slog.String("end", window.End.String()), slog.Bool("begun", begun))
			}

			bounded := !configured && batch.Config.PrecutoverTopup == api.PRECUTOVERTOPUP_BOUNDED && queueEntry.ImportStage == IMPORTSTAGE_FINAL &&
				instance.Properties.SupportsBackgroundImport() && queueEntry.BackgroundPasses >= 1
			if bounded {
				admission.outcome = queueEntry.topupOutcome(batch.Config)
				if !begun && admission.outcome != "" {
					// Constraint blocked. The same stop rule also limits interval resyncs.
					return nil
				}
			}

			if begun && bounded && admission.outcome == "" {
				workerCommand.Command = api.WORKERCOMMAND_IMPORT_DISKS
				newStatus = api.MIGRATIONSTATUS_BACKGROUND_IMPORT
				newStatusMessage = string(api.MIGRATIONSTATUS_BACKGROUND_IMPORT)
				newImportStage = IMPORTSTAGE_BACKGROUND
			} else if begun {
				rankWindow = *window
				if window.Name != "" {
					// Assign the migration window to the queue entry.
					windowName = &window.Name
				}

				// If a migration window has not been defined, or it has and we have passed the start time, begin the final migration.
				if queueEntry.ImportStage != IMPORTSTAGE_COMPLETE {
					guarded := finalizeGuarded(*queueEntry, *batch)
					var missing string
					if guarded && cursor.Generation != "" {
						missing, err = s.missingFinalCursor(ctx, queueEntry.ID, cursor.Generation, *instance)
						if err != nil {
							return err
						}
					}

					switch {
					case missing == "":
						workerCommand.Command = api.WORKERCOMMAND_FINALIZE_IMPORT
						newStatus = api.MIGRATIONSTATUS_FINAL_IMPORT
						newStatusMessage = string(api.MIGRATIONSTATUS_FINAL_IMPORT)
					case !queueEntry.FinalGuardDiverted && instance.Properties.SupportsBackgroundImport():
						// A disk without a valid cursor is copied in the background first, once per migration attempt.
						windowName = queueEntry.GetWindowName()
						workerCommand.Command = api.WORKERCOMMAND_IMPORT_DISKS
						newStatus = api.MIGRATIONSTATUS_BACKGROUND_IMPORT
						newStatusMessage = fmt.Sprintf("Final import deferred: disk %q has no valid change-tracking cursor; copying it in the background first (1/1)", missing)
						newImportStage = IMPORTSTAGE_BACKGROUND
						admission.diverted = true

					default:
						windowName = queueEntry.GetWindowName()
						newStatus = api.MIGRATIONSTATUS_ERROR
						newStatusMessage = finalGuardStop(missing, queueEntry.FinalGuardDiverted)
					}
				} else {
					workerCommand.Command = api.WORKERCOMMAND_POST_IMPORT
					newStatus = api.MIGRATIONSTATUS_POST_IMPORT
					newStatusMessage = string(api.MIGRATIONSTATUS_POST_IMPORT)
				}
			} else {
				if queueEntry.ImportStage == IMPORTSTAGE_COMPLETE {
					return s.setStatusMessage(ctx, queueEntry, postImportWait)
				}

				// Only perform background resync if it's supported and we haven't entered final migration anyway.
				if queueEntry.ImportStage != IMPORTSTAGE_FINAL || !instance.Properties.SupportsBackgroundImport() || queueEntry.LastBackgroundSync.IsZero() {
					if newStatusMessage == "Waiting for worker to connect" {
						_, err = s.UpdateStatusByUUID(ctx, instance.UUID, newStatus, "Waiting for migration window", newImportStage, windowName)
						if err != nil {
							return fmt.Errorf("Failed updating queue entry %q message: %w", instance.UUID.String(), err)
						}
					}

					return nil
				}

				now := time.Now().UTC()
				// A selected window can prevent a due resync, but cannot make it due early.
				resync := now.Sub(queueEntry.LastBackgroundSync) >= batch.Config.BackgroundSyncInterval.Duration &&
					(window == nil || window.Start.Sub(now) >= batch.Config.FinalBackgroundSyncLimit.Duration)

				if !resync {
					return nil
				}

				// Repeat background sync if supported and interval is reached.
				log.Info("Issuing background sync top-up")
				workerCommand.Command = api.WORKERCOMMAND_IMPORT_DISKS
				newStatus = api.MIGRATIONSTATUS_BACKGROUND_IMPORT
				newStatusMessage = string(api.MIGRATIONSTATUS_BACKGROUND_IMPORT)
				newImportStage = IMPORTSTAGE_BACKGROUND
			}
		}

		// A disk copy needs an import place of its source and target, a background place of its batch for a background
		// copy, room on its ESXi host, and, with the ranked dispatch on, no better-ranked copy that waits for the same place.
		// A copy that does not fit leaves the entry as it was, with a wait message, and becomes a waiter when the refusal is
		// temporary. The charge is stored in the same write as the new status.
		if workerCommand.Command == api.WORKERCOMMAND_IMPORT_DISKS || workerCommand.Command == api.WORKERCOMMAND_FINALIZE_IMPORT {
			limits := copyLimits{sourceImports: sourceProperties.ImportLimit, targetImports: targetProperties.ImportLimit, batchImports: batch.Defaults.SyncLimit}
			decision, err := s.decideCopy(ctx, *queueEntry, *instance, sourceProperties, limits, workerCommand.Command, rankWindow, time.Now().UTC())
			if err != nil {
				return err
			}

			admission.waiter = decision.waiter
			if decision.Kind != HostDecisionFits {
				workerCommand.Command = api.WORKERCOMMAND_IDLE
				newStatus = queueEntry.MigrationStatus
				newStatusMessage = decision.Message
				newImportStage = queueEntry.ImportStage
				windowName = queueEntry.GetWindowName()
				admission.diverted = false
			} else {
				admitted := decision.charge
				admission.charge = &admitted
				admission.fit = decision.fit
				admission.pending = newStatus == api.MIGRATIONSTATUS_FINAL_IMPORT && !hasPowerOverride(instance.Overrides)
				admission.visit = WorkerVisit{EntryID: queueEntry.ID, SecretToken: queueEntry.SecretToken, MigrationStatus: newStatus, ImportStage: newImportStage}
			}
		}

		// The status, host charge and pending check commit together.
		if newStatus != queueEntry.MigrationStatus || newStatusMessage != queueEntry.MigrationStatusMessage || newImportStage != queueEntry.ImportStage {
			queueEntry, err = s.updateStatus(ctx, instance.UUID, newStatus, newStatusMessage, newImportStage, windowName, &admission)
			if err != nil {
				return fmt.Errorf("Failed updating instance %q: %w", instance.UUID.String(), err)
			}
		}

		// A final import of a protected entry must not copy a disk in full.
		workerCommand.ForbidFullCopy = workerCommand.Command == api.WORKERCOMMAND_FINALIZE_IMPORT && finalizeGuarded(*queueEntry, *batch)
		admission.fresh = true
		return dispatch(false)
	})

	if err == nil && excess != nil {
		return nil, excess
	}

	p.command, err = s.publishWorkerCommand(id, workerCommand, admission, err)
	if err != nil {
		s.owners.releaseLocked(p.owner)
		return nil, err
	}

	return p, nil
}

// workerAdmission holds the tentative result until the command transaction commits.
type workerAdmission struct {
	visit    WorkerVisit
	fresh    bool
	outcome  string
	charge   *hostCharge
	fit      *copyProfileFit
	diverted bool
	pending  bool

	// waiter is the waiter of a disk copy that waits for temporary contention, published only after the commit.
	waiter *Waiter
	// Parking alone must not remove a waiter between refreshes. Expiry still applies.
	keepWaiter bool

	// binding is the stored VMware source of the command, kept with its execution (#466).
	binding *LoginBinding
}

// warnCopyFit reports only a new admission. A re-send uses the existing charge and starts no new pass.
func (a workerAdmission) warnCopyFit(id uuid.UUID, command api.WorkerCommandType) {
	fit := a.fit
	if !a.fresh || fit == nil || (command != api.WORKERCOMMAND_IMPORT_DISKS && command != api.WORKERCOMMAND_FINALIZE_IMPORT) {
		return
	}

	fields := []any{
		slog.String("instance", id.String()),
		slog.String("vm", fit.vm),
		slog.String("source", fit.source),
		slog.Bool("final_import", command == api.WORKERCOMMAND_FINALIZE_IMPORT),
		slog.String("library", string(fit.library)),
		slog.Int("parallel_disks", fit.parallelDisks),
		slog.String("adjustment", fit.note()),
		slog.Int64("estimated_nfc_memory_bytes_from", fit.before.MemoryBytes),
		slog.Int64("estimated_nfc_memory_bytes_to", fit.after.MemoryBytes),
		slog.Int("data_sessions_from", fit.before.Sessions),
		slog.Int("data_sessions_to", fit.after.Sessions),
	}

	if fit.sessionLimit > 0 {
		fields = append(fields, slog.Int("host_session_limit", fit.sessionLimit))
	}

	if fit.memoryLimit > 0 {
		fields = append(fields, slog.Int64("host_nfc_memory_limit_mib", fit.memoryLimit>>20))
	}

	slog.Warn("Admitted disk copy with reduced NFC settings (the stored source settings are unchanged)", fields...)
}

// publishWorkerCommand runs under s.workerLock with the result of transaction.Do, including any commit error.
func (s queueService) publishWorkerCommand(id uuid.UUID, workerCommand WorkerCommand, admission workerAdmission, err error) (WorkerCommand, error) {
	if err != nil {
		return WorkerCommand{}, err
	}

	// The waiter of the entry follows the committed outcome of this poll: a copy that waits for temporary contention
	// keeps (or refreshes) its waiter. Parking leaves it alone. Other outcomes remove it.
	table, ranked := s.rankedTable()
	if ranked && admission.waiter != nil {
		table.Upsert(*admission.waiter)
	} else if !admission.keepWaiter && s.waiters != nil {
		s.waiters.Remove(id)
	}

	// Every dispatch of an active command, a re-send included, is a new execution. It is published after the commit,
	// under s.workerLock, which ProcessWorkerUpdate also holds: no update of the previous execution counts after it.
	if workerCommand.Command != api.WORKERCOMMAND_IDLE && workerCommand.Command != api.WORKERCOMMAND_UNKNOWN {
		// A fresh dispatch starts a new phase visit; a re-send keeps the visit and its stall restarts.
		if admission.fresh {
			s.executions.startVisit(id)
		}

		var binding *LoginBinding
		if admission.binding != nil {
			binding = &LoginBinding{Command: workerCommand.Command, Source: admission.binding.Source}
		}

		workerCommand.ExecutionID = s.executions.issueBound(id, binding)
		if workerCommand.Command == api.WORKERCOMMAND_IMPORT_DISKS || workerCommand.Command == api.WORKERCOMMAND_FINALIZE_IMPORT {
			s.executions.chargeDispatch(id, admission.visit, workerCommand.ExecutionID)
		}
	}

	admission.warnCopyFit(id, workerCommand.Command)
	if admission.outcome != "" && workerCommand.Command == api.WORKERCOMMAND_FINALIZE_IMPORT {
		slog.Info("Pre-cutover top-up", slog.String("instance", id.String()), slog.String("outcome", admission.outcome))
	}

	return workerCommand, nil
}

type workerPoll struct {
	s         queueService
	id        uuid.UUID
	visit     WorkerVisit
	command   WorkerCommand
	owner     *Owner
	overrides api.InstanceOverride
	sourceID  string

	// source is the stored source that the command was built from. The source of the command carries the disk policy of
	// the copy in its properties (#248), so a change of the stored source is checked against this one.
	source Source

	observed WorkerProgressObservation

	// The worker lock protects the remaining fields.
	power     *bool
	pending   bool
	closed    bool
	contacted bool
}

func (p *workerPoll) Command() WorkerCommand {
	cmd := p.command
	cmd.Source.Properties = slices.Clone(cmd.Source.Properties)
	return cmd
}

func (p *workerPoll) PowerCheckPending() bool {
	p.s.workerLock.Lock()
	defer p.s.workerLock.Unlock()
	return p.pending
}

func (p *workerPoll) MergePower(ctx context.Context, running bool) error {
	return p.section(ctx, &running)
}

func (p *workerPoll) Complete(ctx context.Context) error {
	return p.section(ctx, nil)
}

var errPollChanged = fmt.Errorf("The queue entry changed during worker command preparation: %w", ErrOperationNotPermitted)

// PowerCheckFailed records contact only if the pending final import still belongs to this poll (#469).
func (p *workerPoll) PowerCheckFailed(ctx context.Context) error {
	if transaction.InTransaction(ctx) {
		return errors.New("Cannot check a worker poll inside a transaction")
	}

	s := p.s
	s.workerLock.Lock()
	defer s.workerLock.Unlock()

	if p.closed || !p.pending || p.power != nil || p.contacted {
		return errPollChanged
	}

	err := transaction.Do(ctx, func(ctx context.Context) error {
		q, err := p.revalidate(ctx)
		if err != nil {
			return err
		}

		return s.setStatusMessage(ctx, q, PowerCheckWaitMessage)
	})
	if err != nil {
		return err
	}

	p.contacted = true
	s.recordContact(p.id, false)
	return nil
}

// section revalidates the poll for the observation merge and again for publication.
func (p *workerPoll) section(ctx context.Context, running *bool) error {
	if transaction.InTransaction(ctx) {
		return errors.New("Cannot prepare a worker command inside a transaction")
	}

	s := p.s
	s.workerLock.Lock()
	defer s.workerLock.Unlock()

	if p.closed || (running != nil) != p.pending {
		return errPollChanged
	}

	err := transaction.Do(ctx, func(ctx context.Context) error {
		q, err := p.revalidate(ctx)
		if err != nil || running != nil {
			return err
		}

		if p.power != nil {
			q.Placement.Running = *p.power
			q.FinalPowerCheckPending = false
			q.ClearPowerCheckWait()
			return s.repo.Update(ctx, *q)
		}

		return nil
	})
	if err != nil {
		return err
	}

	if running != nil {
		p.power = running
		p.pending = false
		return nil
	}

	p.closed = true
	if p.observed.ExecutionID != "" {
		s.executions.disarm(p.id, p.observed)
	}

	if !p.command.PostImportResend {
		s.recordContact(p.id, false)
	}

	s.owners.finishLocked(p.owner)
	return nil
}

// revalidate reads the current entry inside the transaction while the caller holds the worker lock.
func (p *workerPoll) revalidate(ctx context.Context) (*QueueEntry, error) {
	s := p.s
	q, err := s.repo.GetByInstanceUUID(ctx, p.id)
	if errors.Is(err, ErrNotFound) {
		return nil, errPollChanged
	}

	if err != nil {
		return nil, err
	}

	err = checkWorkerAttempt(ctx, q)
	if err != nil {
		return nil, err
	}

	if q.InstanceUUID != p.id || q.ID != p.visit.EntryID || q.SecretToken != p.visit.SecretToken {
		return nil, errPollChanged
	}

	// IDLE can belong to another operation's phase. It has no execution or owner of its own.
	if p.command.Command == api.WORKERCOMMAND_IDLE {
		return q, nil
	}

	if !s.owners.Holds(p.owner) {
		return nil, ErrEntryBusy
	}

	if VisitOf(*q) != p.visit || q.WorkerRecoverySince.Valid || !s.executions.known(p.id, p.command.ExecutionID) ||
		q.FinalPowerCheckPending != (p.pending || p.power != nil) {
		return nil, errPollChanged
	}

	if activeWorkerCommand(q.MigrationStatus) != p.command.Command {
		return nil, errPollChanged
	}

	err = p.checkSource(ctx)
	if err != nil {
		return nil, err
	}

	return q, nil
}

func (p *workerPoll) checkSource(ctx context.Context) error {
	inst, err := p.s.instance.GetByUUID(ctx, p.id)
	if err != nil {
		return err
	}

	if inst.UUID != p.id || inst.Source != p.command.Source.Name || inst.SourceType != p.command.SourceType {
		return errPollChanged
	}

	src, err := p.s.source.GetByName(ctx, inst.Source)
	if err != nil {
		return err
	}

	if p.s.workerLoginRefused(*src) || src.ID != p.source.ID || !reflect.DeepEqual(src.ToAPI(), p.source.ToAPI()) {
		return errPollChanged
	}

	if !p.pending && p.power == nil {
		return nil
	}

	if inst.Properties.SourceSpecificID != p.sourceID || inst.Properties.Location != p.command.Location ||
		!inst.Overrides.LastUpdate.Equal(p.overrides.LastUpdate) {
		return errPollChanged
	}

	overrides := inst.Overrides
	overrides.LastUpdate = p.overrides.LastUpdate
	if !reflect.DeepEqual(overrides, p.overrides) {
		return errPollChanged
	}

	return nil
}

func (p *workerPoll) Abort() {
	s := p.s
	s.workerLock.Lock()
	defer s.workerLock.Unlock()

	if p.closed {
		return
	}

	p.closed = true
	s.executions.refundDispatch(p.id, p.command.ExecutionID)
	s.owners.finishLocked(p.owner)
}

func (s queueService) processCursor(ctx context.Context, entry *QueueEntry, report *api.CursorReport) error {
	cursor, err := s.cursors.Get(ctx, entry.ID)
	if err != nil {
		return err
	}

	if report == nil || report.Generation == "" || report.Generation != cursor.Generation || report.Seq != cursor.Seq {
		return fmt.Errorf("Missing or stale cursor report for instance %q: %w", entry.InstanceUUID, ErrOperationNotPermitted)
	}

	switch report.Operation {
	case api.CursorPreviewBegin, api.CursorPreviewEnd:
		open := report.Operation == api.CursorPreviewBegin
		if open == cursor.Preview {
			return nil
		}

		return s.cursors.SetPreview(ctx, entry.ID, open)
	case api.CursorPublish:
	default:
		return fmt.Errorf("Unknown cursor operation %q: %w", report.Operation, ErrOperationNotPermitted)
	}

	state := CursorInvalid
	if report.ChangeID != "" {
		_, err := vmware.ParseChangeID(report.ChangeID)
		if err != nil {
			return fmt.Errorf("Invalid change ID for disk %q: %w", report.SourceDisk, ErrOperationNotPermitted)
		}

		state = CursorComplete
	}

	instance, err := s.instance.GetByUUID(ctx, entry.InstanceUUID)
	if err != nil {
		return err
	}

	for i, disk := range instance.Properties.Disks {
		if disk.Name == "" || disk.Name != report.SourceDisk || (i > 0 && !disk.Supported) {
			continue
		}

		return s.cursors.Publish(ctx, DiskCursor{
			QueueID:    entry.ID,
			SourceDisk: disk.Name,
			State:      state,
			ChangeID:   report.ChangeID,
			Generation: cursor.Generation,
			PublishSeq: cursor.Seq,
		})
	}

	return fmt.Errorf("Disk %q is not migrated: %w", report.SourceDisk, ErrOperationNotPermitted)
}

func (s queueService) ProcessWorkerUpdate(ctx context.Context, id uuid.UUID, workerResp api.WorkerResponse) (QueueEntry, error) {
	// The owner and the contact are published after the commit: an enclosing transaction could still roll back.
	if transaction.InTransaction(ctx) {
		return QueueEntry{}, errors.New("Worker updates require their own transaction")
	}

	var logPath string
	defer func() {
		if logPath != "" {
			err := os.WriteFile(logPath, workerResp.Metadata, 0o644)
			if err != nil {
				slog.Error("Failed to write worker log", slog.Any("error", err))
			}
		}
	}()

	// Unlock before the deferred metadata write.
	s.workerLock.Lock()
	defer s.workerLock.Unlock()

	entry, err := s.processWorkerUpdate(ctx, id, workerResp, &logPath)
	if errors.Is(err, errDuplicateFailure) {
		// The repeat gets the answer of the accepted report and changes nothing, not even the contact.
		return entry, nil
	}

	if err != nil {
		logPath = ""
		return QueueEntry{}, err
	}

	// The report is contact only after its commit, in the same section: a rollback publishes nothing.
	heartbeat := workerResp.Status == api.WORKERRESPONSE_CURSOR || workerResp.Status == api.WORKERRESPONSE_HEARTBEAT
	s.recordContact(id, heartbeat)
	return entry, nil
}

// WorkerLoginState is what the migration manager knows about a login request of the worker of one queue entry (#466).
type WorkerLoginState struct {
	// Token is the current attempt token of the queue entry.
	Token uuid.UUID

	// Source is the current stored source of the instance; nil when it no longer exists.
	Source *Source

	// Current is true when an authorization request belongs to the active command of the entry.
	Current bool

	// Binding is the stored source that the command was built from; nil when the migration manager does not know it
	// (an execution adopted after a daemon restart).
	Binding *LoginBinding
}

// CheckWorkerLogin reads, under the worker lock and in one transaction, what a login request of the worker of id needs,
// and calls decide with it inside that section. Only a request that a worker token authenticated for the current
// attempt gets a state. It records no contact (#466).
func (s queueService) CheckWorkerLogin(ctx context.Context, id uuid.UUID, req api.WorkerLoginRequest, decide func(WorkerLoginState) error) error {
	if transaction.InTransaction(ctx) {
		return errors.New("Cannot check a worker login inside a transaction")
	}

	token, ok := WorkerAttemptOf(ctx)
	if !ok || token == uuid.Nil {
		return incusAPI.StatusErrorf(http.StatusUnauthorized, "Worker token required")
	}

	s.workerLock.Lock()
	defer s.workerLock.Unlock()

	return transaction.Do(ctx, func(ctx context.Context) error {
		entry, err := s.repo.GetByInstanceUUID(ctx, id)
		if err != nil && !errors.Is(err, ErrNotFound) {
			return fmt.Errorf("Failed to get queue entry for instance %q: %w", id, err)
		}

		if err != nil || entry.InstanceUUID != id || token != entry.SecretToken {
			if req.Action == api.WorkerLoginRefused {
				// The report stays stale. Never call decide for a different attempt.
				return nil
			}

			return incusAPI.StatusErrorf(http.StatusUnauthorized, "Worker attempt has changed")
		}

		instance, err := s.instance.GetByUUID(ctx, id)
		if errors.Is(err, ErrNotFound) {
			return decide(WorkerLoginState{Token: token})
		}

		if err != nil {
			return fmt.Errorf("Failed to get instance %q: %w", id, err)
		}

		state := WorkerLoginState{Token: token}
		src, err := s.source.GetByName(ctx, instance.Source)
		if err != nil && !errors.Is(err, ErrNotFound) {
			return fmt.Errorf("Failed to get source %q: %w", instance.Source, err)
		}

		if err == nil && instance.UUID == id && instance.SourceType == api.SOURCETYPE_VMWARE && src.Name == instance.Source {
			state.Source = src
		}

		if req.Action == api.WorkerLoginAuthorize {
			state.Current, state.Binding = s.loginExecution(*entry, req)
		}

		return decide(state)
	})
}

// loginExecution reports whether an authorization request belongs to the active command of entry, and returns the
// binding of its execution. The caller holds s.workerLock.
func (s queueService) loginExecution(entry QueueEntry, req api.WorkerLoginRequest) (bool, *LoginBinding) {
	if !entry.IsMigrating() || entry.WorkerRecoverySince.Valid {
		return false, nil
	}

	owner := s.owners.current(entry.InstanceUUID)
	if owner != nil && owner.stopping {
		return false, nil
	}

	command := activeWorkerCommand(entry.MigrationStatus)
	if command == api.WORKERCOMMAND_UNKNOWN || req.Command != command || req.ExecutionID == "" {
		return false, nil
	}

	execution := s.executions.snapshot(entry.InstanceUUID)
	switch {
	case execution.revoked:
		return false, nil
	case execution.id == "":
		// After a daemon restart the execution is not known: only the stored source decides.
		return true, nil
	case execution.id != req.ExecutionID:
		return false, nil
	case execution.binding != nil && execution.binding.Command != command:
		return false, nil
	}

	return true, execution.binding
}

// markHeartbeatCapable records the first evidence for this worker VM in the report transaction (#470).
func (s queueService) markHeartbeatCapable(ctx context.Context, entry *QueueEntry) error {
	if entry.HeartbeatCapable {
		return nil
	}

	err := s.repo.MarkHeartbeatCapable(ctx, entry.ID)
	if err != nil {
		return err
	}

	entry.HeartbeatCapable = true
	return nil
}

// processWorkerUpdate applies a worker report. The caller holds s.workerLock.
func (s queueService) processWorkerUpdate(ctx context.Context, id uuid.UUID, workerResp api.WorkerResponse, logPath *string) (QueueEntry, error) {
	var entry *QueueEntry
	var adopt bool
	var owner *Owner
	var recoverSource bool

	err := transaction.Do(ctx, func(ctx context.Context) error {
		// Get the instance.
		var err error
		entry, err = s.repo.GetByInstanceUUID(ctx, id)
		if err != nil {
			return fmt.Errorf("Failed to get instance '%s': %w", id, err)
		}

		err = checkWorkerAttempt(ctx, entry)
		if err != nil {
			return err
		}

		if duplicateFailure(*entry, workerResp) {
			return errDuplicateFailure
		}

		owner = s.owners.current(id)
		terminal := workerResp.Status == api.WORKERRESPONSE_SUCCESS || workerResp.Status == api.WORKERRESPONSE_FAILED
		if terminal && owner != nil && owner.stopping {
			return fmt.Errorf("Worker stop in progress: %w", ErrEntryBusy)
		}

		// Don't update instances that aren't in the migration queue.
		if !entry.IsMigrating() {
			if workerResp.Status == api.WORKERRESPONSE_CURSOR {
				return fmt.Errorf("Instance %q has no active disk command: %w", id, ErrOperationNotPermitted)
			}

			return fmt.Errorf("Instance %q isn't in the migration queue: %w", entry.InstanceUUID, ErrNotFound)
		}

		// A worker whose recovery is claimed is being stopped: nothing it sends counts.
		if entry.WorkerRecoverySince.Valid {
			return fmt.Errorf("Instance %q: the recovery of its worker is in progress: %w", id, ErrOperationNotPermitted)
		}

		// The identifier is only checked here; it is adopted after the update committed.
		err = s.executions.accept(id, workerResp.ExecutionID)
		if err != nil {
			return err
		}

		switch workerResp.Status {
		case api.WORKERRESPONSE_RUNNING, api.WORKERRESPONSE_SUCCESS, api.WORKERRESPONSE_FAILED, api.WORKERRESPONSE_HEARTBEAT, api.WORKERRESPONSE_CURSOR:
		default:
			return fmt.Errorf("Unknown worker response status %d for instance %q: %w", workerResp.Status, id, ErrOperationNotPermitted)
		}

		// Older workers omit the command. Terminal updates still need an active phase.
		command := activeWorkerCommand(entry.MigrationStatus)

		// A heartbeat never establishes the execution of a conversion: only its accepted RUNNING does.
		adopt = workerResp.Status != api.WORKERRESPONSE_HEARTBEAT || command != api.WORKERCOMMAND_POST_IMPORT
		if workerResp.Command != api.WORKERCOMMAND_UNKNOWN && workerResp.Command != command {
			return fmt.Errorf("Worker command %d does not match migration status %q: %w", workerResp.Command, entry.MigrationStatus, ErrOperationNotPermitted)
		}

		if terminal && command == api.WORKERCOMMAND_UNKNOWN {
			return fmt.Errorf("Instance %q has no active worker command: %w", id, ErrOperationNotPermitted)
		}

		// A worker that sends an identifier also sends its command.
		if workerResp.ExecutionID != "" && (command == api.WORKERCOMMAND_UNKNOWN || workerResp.Command != command) {
			return fmt.Errorf("Instance %q has no active worker command %d: %w", id, workerResp.Command, ErrOperationNotPermitted)
		}

		if workerResp.Status == api.WORKERRESPONSE_CURSOR {
			if workerResp.ExecutionID == "" || (command != api.WORKERCOMMAND_IMPORT_DISKS && command != api.WORKERCOMMAND_FINALIZE_IMPORT) {
				return fmt.Errorf("Instance %q has no matching active disk execution: %w", id, ErrOperationNotPermitted)
			}

			err = s.processCursor(ctx, entry, workerResp.Cursor)
			if err != nil {
				return err
			}

			return s.markHeartbeatCapable(ctx, entry)
		}

		// A heartbeat needs the active command and an identifier. It leaves the worker status unchanged.
		if workerResp.Status == api.WORKERRESPONSE_HEARTBEAT {
			if command == api.WORKERCOMMAND_UNKNOWN || workerResp.Command != command || workerResp.ExecutionID == "" {
				return fmt.Errorf("Instance %q has no matching active worker command for a heartbeat: %w", id, ErrOperationNotPermitted)
			}

			return s.markHeartbeatCapable(ctx, entry)
		}

		// Process the response.
		switch workerResp.Status {
		case api.WORKERRESPONSE_RUNNING:
			if command == api.WORKERCOMMAND_POST_IMPORT {
				if workerResp.Command != command || workerResp.ExecutionID == "" {
					return fmt.Errorf("Instance %q requires an identified post-import command: %w", id, ErrOperationNotPermitted)
				}

				// The first accepted RUNNING authorizes the conversion; after it only its own execution counts.
				if entry.LastWorkerStatus == api.WORKERRESPONSE_RUNNING && !s.executions.known(id, workerResp.ExecutionID) {
					return fmt.Errorf("Instance %q already authorized post-import conversion: %w", id, ErrOperationNotPermitted)
				}
			}

			entry.MigrationStatusMessage = workerResp.StatusMessage

		case api.WORKERRESPONSE_SUCCESS:
			switch entry.MigrationStatus {
			case api.MIGRATIONSTATUS_BACKGROUND_IMPORT:
				deliveries, err := s.cursors.Deliveries(ctx, entry.ID)
				if err != nil {
					return err
				}

				entry.ImportStage = IMPORTSTAGE_FINAL
				entry.MigrationStatus = api.MIGRATIONSTATUS_IDLE
				entry.MigrationStatusMessage = "Waiting for migration window"
				entry.LastBackgroundSync = time.Now().UTC()
				entry.BackgroundPasses++
				entry.LastPassChangedBytes = sql.NullInt64{}
				changed := workerResp.ChangedBytes
				if deliveries <= 1 && changed != nil && *changed >= 0 {
					entry.LastPassChangedBytes = sql.NullInt64{Int64: *changed, Valid: true}
				}

			case api.MIGRATIONSTATUS_FINAL_IMPORT:
				// A late success report must not bypass the source power check of this final import (#459).
				if entry.FinalPowerCheckPending {
					return fmt.Errorf("Instance %q: the success report of the final import is refused because the power check of the source VM is not complete: %w", id, ErrOperationNotPermitted)
				}

				entry.ImportStage = IMPORTSTAGE_COMPLETE
				entry.MigrationStatus = api.MIGRATIONSTATUS_IDLE
				entry.MigrationStatusMessage = "Waiting for worker to begin post-import tasks"

			case api.MIGRATIONSTATUS_POST_IMPORT:
				entry.MigrationStatus = api.MIGRATIONSTATUS_WORKER_DONE
				entry.MigrationStatusMessage = "Starting target instance"
			}

		case api.WORKERRESPONSE_FAILED:
			if entry.MigrationStatus != api.MIGRATIONSTATUS_ERROR && workerResp.Metadata != nil {
				instance, err := s.instance.GetByUUID(ctx, id)
				if err != nil {
					return fmt.Errorf("Failed to get instance %q: %w", id, err)
				}

				*logPath = util.CachePath(fmt.Sprintf("worker_%s_%s_%s", instance.Source, instance.GetName(), time.Now().Format(time.RFC3339)))
			}

			// The duty is decided before the write: the write clears the evidence. It is stored with ERROR, so it
			// survives a failed restore, a release and a daemon restart (#236).
			recoverSource = entry.ShouldRestoreSource()
			if recoverSource {
				entry.Obligations |= RestoreOwed
			}

			entry.FailedExecutionID = workerResp.ExecutionID
			entry.FailedCommand = workerResp.Command
			entry.MigrationStatus = api.MIGRATIONSTATUS_ERROR
			entry.MigrationStatusMessage = workerResp.StatusMessage
		}

		// Update instance in the database.
		uuid := entry.InstanceUUID
		entry.LastWorkerStatus = workerResp.Status
		entry.NormalizeFinalPower()
		err = s.Update(ctx, entry)
		if err != nil {
			return fmt.Errorf("Failed updating instance '%s': %w", uuid, err)
		}

		return nil
	})
	if errors.Is(err, errDuplicateFailure) {
		return *entry, err
	}

	if err != nil {
		return QueueEntry{}, err
	}

	// The transaction committed. Release cannot pass this section, and no acquisition either: the handler gets the
	// restore under its own owner, an owner of the entry runs it before its release.
	if recoverSource {
		if owner == nil {
			entry.Recovery, err = s.owners.TryAcquire(id, OwnerRecovery)
			if err != nil {
				// The duty is stored: the watchdog restores the source.
				slog.Warn("Failed to own the source restore after a failed migration", slog.String("instance", id.String()), slog.Any("error", err))
			}
		} else {
			owner.recoveryOwed = true
		}
	}

	// After a daemon start, the first accepted identifier becomes the current one.
	if adopt {
		s.executions.adopt(id, workerResp.ExecutionID)
	}

	// The progress of a heartbeat is recorded under the same lock as its acceptance, with the time of the acceptance, so
	// the observations of one execution keep the commit order (#266).
	if workerResp.Status == api.WORKERRESPONSE_HEARTBEAT {
		now := time.Now().UTC()
		if s.workerClock != nil {
			now = s.workerClock()
		}

		s.executions.observe(id, workerResp.ExecutionID, workerResp.Command, VisitOf(*entry), workerResp.Progress, now)
	}

	return *entry, nil
}

// errDuplicateFailure marks a repeat of the accepted FAILED report of the attempt.
var errDuplicateFailure = errors.New("Duplicate worker failure report")

// duplicateFailure recognizes the accepted failure of this attempt even after a corrective return (#21).
// A watchdog claim or a report without an identity excludes a repeat.
func duplicateFailure(q QueueEntry, r api.WorkerResponse) bool {
	if r.Status != api.WORKERRESPONSE_FAILED || r.ExecutionID == "" ||
		r.Command == api.WORKERCOMMAND_UNKNOWN || q.WorkerRecoverySince.Valid {
		return false
	}

	return r.ExecutionID == q.FailedExecutionID && r.Command == q.FailedCommand
}

// CompleteErrorRestore clears the duty after owner saw the source VM restored (#236).
// A guarded final import missing a cursor can return for one background pass (#21).
func (s queueService) CompleteErrorRestore(ctx context.Context, owner *Owner, observed QueueEntry) error {
	if transaction.InTransaction(ctx) {
		return fmt.Errorf("Cannot complete the source restore of instance %q inside an open transaction", observed.InstanceUUID)
	}

	s.workerLock.Lock()
	defer s.workerLock.Unlock()

	if owner == nil || owner.ID != observed.InstanceUUID || !s.owners.Holds(owner) {
		return fmt.Errorf("Instance %q: the source restore lost its owner: %w", observed.InstanceUUID, ErrEntryBusy)
	}

	var queuedDisk string
	err := transaction.Do(ctx, func(ctx context.Context) error {
		q, err := s.repo.GetByInstanceUUID(ctx, observed.InstanceUUID)
		if err != nil {
			return err
		}

		if q.ID != observed.ID || q.SecretToken != observed.SecretToken || !q.ErrorRestoreOwed() ||
			q.FailedExecutionID != observed.FailedExecutionID ||
			q.FailedCommand != observed.FailedCommand {
			return fmt.Errorf("Queue entry %q changed during its source restore: %w", observed.InstanceUUID, ErrOperationNotPermitted)
		}

		missing, err := s.restoreReturn(ctx, owner, observed, *q)
		if err != nil {
			return err
		}

		q.Obligations &^= RestoreOwed
		if missing != "" {
			q.MigrationStatus = api.MIGRATIONSTATUS_IDLE
			q.ImportStage = IMPORTSTAGE_BACKGROUND
			q.FinalGuardDiverted = true
			q.MigrationStatusMessage = fmt.Sprintf("Final import deferred. Disk %q has no valid change-tracking cursor. The source VM was observed running. One corrective background pass is queued (1/1).", missing)
		}

		err = s.repo.Update(ctx, *q)
		if err != nil {
			return err
		}

		queuedDisk = missing
		return nil
	})
	if err != nil {
		return err
	}

	if queuedDisk != "" {
		s.recordContact(observed.InstanceUUID, false)
		slog.Info("Queued one corrective background pass after source restore",
			slog.String("instance", observed.InstanceUUID.String()),
			slog.String("disk", queuedDisk))
	}

	return nil
}

// restoreReturn identifies the first disk that needs a corrective background pass.
func (s queueService) restoreReturn(ctx context.Context, owner *Owner, observed, q QueueEntry) (string, error) {
	if owner.Kind != OwnerRecovery || q.FailedCommand != api.WORKERCOMMAND_FINALIZE_IMPORT || q.FailedExecutionID == "" {
		return "", nil
	}

	if q.Obligations != RestoreOwed || q.FinalGuardDiverted {
		return "", nil
	}

	if observed.FinalPowerCheckPending || observed.FinalRestoreSuppressed ||
		q.FinalPowerCheckPending || q.FinalRestoreSuppressed {
		return "", nil
	}

	batch, err := s.batch.GetByName(ctx, q.BatchName)
	if err != nil {
		return "", fmt.Errorf("Failed to get queue entry batch %q: %w", q.BatchName, err)
	}

	if batch.Status != api.BATCHSTATUS_RUNNING || batch.ResetSince.Valid || !finalizeGuarded(q, *batch) {
		return "", nil
	}

	instance, err := s.instance.GetByUUID(ctx, q.InstanceUUID)
	if err != nil {
		return "", fmt.Errorf("Failed to get instance %q: %w", q.InstanceUUID, err)
	}

	instance.Properties.Apply(instance.Overrides.InstancePropertiesConfigurable)
	if !instance.Properties.SupportsBackgroundImport() {
		return "", nil
	}

	cursor, err := s.cursors.Get(ctx, q.ID)
	if err != nil {
		return "", err
	}

	if cursor.Generation == "" || cursor.Preview {
		return "", nil
	}

	return s.missingFinalCursor(ctx, q.ID, cursor.Generation, *instance)
}

// Cancellation holds an attempt from admission through the last remote disconnect.
// Only the caller that acquired it advances the snapshot.
type Cancellation struct {
	s             queueService
	owner         *Owner
	entry         QueueEntry
	reset         bool
	requireWorker bool
}

func (s queueService) BeginCancellation(ctx context.Context, id uuid.UUID, kind OwnerKind) (*Cancellation, error) {
	if transaction.InTransaction(ctx) || (kind != OwnerCancel && kind != OwnerReconcile) {
		return nil, fmt.Errorf("Invalid cancellation request")
	}

	s.workerLock.Lock()
	defer s.workerLock.Unlock()

	c := &Cancellation{s: s}
	err := transaction.Do(ctx, func(ctx context.Context) error {
		q, err := s.repo.GetByInstanceUUID(ctx, id)
		if err != nil {
			return err
		}

		c.owner, err = s.owners.TryAcquire(id, kind)
		if err != nil {
			return err
		}

		if q.WorkerRecoverySince.Valid {
			return fmt.Errorf("Queue entry %q: the recovery of its worker is in progress: %w", id, ErrOperationNotPermitted)
		}

		b, err := s.batch.GetByName(ctx, q.BatchName)
		if err != nil {
			return err
		}

		c.reset = b.ResetSince.Valid
		if kind == OwnerCancel {
			err = b.resetError()
			if err != nil {
				return err
			}

			if q.MigrationStatus == api.MIGRATIONSTATUS_FINISHED {
				return fmt.Errorf("Queue entry %q is already finished", id)
			}
		} else if q.MigrationStatus != api.MIGRATIONSTATUS_CANCELED || q.Obligations == 0 {
			return ErrOperationNotPermitted
		}

		c.entry = *q
		return nil
	})
	if err != nil {
		s.owners.releaseLocked(c.owner)
		return nil, err
	}

	return c, nil
}

// ReplayVolumes is also true for the reconciler of a marked batch.
func (c *Cancellation) ReplayVolumes() bool { return c.reset }

func (c *Cancellation) Entry() QueueEntry { return c.entry }

func (c *Cancellation) Release() { c.s.owners.Release(c.owner) }

var errReassessCancel = errors.New("Worker phase changed during cancellation")

// section reloads the attempt and publishes the result only after commit.
// A progress report may change the message while the stop is in flight.
func (c *Cancellation) section(ctx context.Context, change func(context.Context, *QueueEntry) error, publish func()) error {
	s, o := c.s, c.owner
	s.workerLock.Lock()
	defer s.workerLock.Unlock()

	var next QueueEntry
	err := transaction.Do(ctx, func(ctx context.Context) error {
		q, err := s.repo.GetByInstanceUUID(ctx, o.ID)
		if err != nil {
			return err
		}

		if !s.owners.Holds(o) || q.ID != c.entry.ID || q.SecretToken != c.entry.SecretToken || q.WorkerRecoverySince.Valid {
			return fmt.Errorf("Cancellation lost the attempt: %w", ErrOperationNotPermitted)
		}

		next = *q
		if q.MigrationStatus != c.entry.MigrationStatus || q.ImportStage != c.entry.ImportStage {
			if !o.stopping && (o.Kind == OwnerCancel || o.Kind == OwnerReset) && c.entry.MigrationStatus != api.MIGRATIONSTATUS_CANCELED && q.MigrationStatus != api.MIGRATIONSTATUS_FINISHED {
				return errReassessCancel
			}

			return ErrOperationNotPermitted
		}

		return change(ctx, &next)
	})
	if err == nil {
		c.entry = next
		if publish != nil {
			publish()
		}
	} else if errors.Is(err, errReassessCancel) {
		c.entry = next
	}

	return err
}

// Commit calls stop only for a copy. The callback must call fence immediately
// before ExecChecked. Recheck even a failed inspection if a report won the race.
func (c *Cancellation) Commit(ctx context.Context, cleanup bool, stop func(context.Context, QueueEntry, func() error) error) error {
	if c.owner.Kind != OwnerCancel && (c.owner.Kind != OwnerReset || c.entry.ResetDone()) {
		return ErrOperationNotPermitted
	}

	fence := func() error {
		return c.section(ctx, func(context.Context, *QueueEntry) error { return nil }, func() { c.owner.stopping = true })
	}

	for {
		var stopErr error
		switch c.entry.MigrationStatus {
		case api.MIGRATIONSTATUS_BACKGROUND_IMPORT, api.MIGRATIONSTATUS_FINAL_IMPORT:
			if stop == nil {
				return fmt.Errorf("Worker stop required: %w", ErrOperationNotPermitted)
			}

			stopErr = stop(ctx, c.entry, fence)
			if errors.Is(stopErr, errReassessCancel) {
				continue
			}
		}

		err := c.section(ctx, func(ctx context.Context, q *QueueEntry) error {
			if stopErr != nil {
				return fmt.Errorf("Failed to stop the migration worker, the queue entry was not canceled: %w", stopErr)
			}

			if cleanup {
				q.oweCleanup(c.requireWorker)
			}

			// A canceled entry keeps no login or wait advice (#466, #551).
			if isLoginHold(q.MigrationStatusMessage) || q.MigrationStatusMessage == postImportWait || q.MigrationStatusMessage == VerificationWaitMessage ||
				q.MigrationStatusMessage == PowerCheckWaitMessage ||
				strings.HasPrefix(q.MigrationStatusMessage, loginRefusedPrefix) || isWorkerLoginText(q.MigrationStatusMessage) {
				q.MigrationStatusMessage = ""
			}

			if q.MigrationStatus != api.MIGRATIONSTATUS_CANCELED {
				if c.owner.recoveryOwed || (q.ShouldRestoreSource() && (c.reset || q.IsCommitted())) {
					q.Obligations |= RestoreOwed
				}

				q.MigrationStatus = api.MIGRATIONSTATUS_CANCELED
				q.ImportStage = IMPORTSTAGE_BACKGROUND
				q.MigrationWindowName = sql.NullString{}
				q.NormalizeFinalPower()
				err := c.s.cursors.Invalidate(ctx, q.ID, "")
				if err != nil {
					return err
				}
			}

			return c.s.repo.Update(ctx, *q)
		}, func() {
			c.s.executions.revoke(c.owner.ID)
			c.owner.stopping = false
			c.owner.recoveryOwed = false
		})
		if !errors.Is(err, errReassessCancel) {
			return err
		}
	}
}

// Complete records one remote outcome before another remote action may start.
func (c *Cancellation) Complete(ctx context.Context, bits int, message string) error {
	return c.section(ctx, func(ctx context.Context, q *QueueEntry) error {
		if q.MigrationStatus != api.MIGRATIONSTATUS_CANCELED {
			return ErrOperationNotPermitted
		}

		q.Obligations &^= bits
		if message != "" {
			q.MigrationStatusMessage = message
		}

		return c.s.repo.Update(ctx, *q)
	}, nil)
}

// CancelByUUID is the database-only operation for entries requiring no stop.
func (s queueService) CancelByUUID(ctx context.Context, id uuid.UUID) (*QueueEntry, bool, error) {
	c, err := s.BeginCancellation(ctx, id, OwnerCancel)
	if err != nil {
		return nil, false, err
	}

	defer c.Release()
	committed := c.entry.IsCommitted()
	err = c.Commit(ctx, false, nil)
	if err != nil {
		return nil, false, err
	}

	return &c.entry, committed, nil
}

// WorkerParking keeps cursor writes and worker contact ordered with polls and recovery.
type WorkerParking struct {
	s queueService
}

func (s queueService) Parking() *WorkerParking {
	return &WorkerParking{s: s}
}

// Parked uses the caller's transaction, including inside Watchdog.section.
func (p *WorkerParking) Parked(ctx context.Context, q QueueEntry) (bool, error) {
	cursor, err := p.s.cursors.Get(ctx, q.ID)
	return cursor.Parked(), err
}

type ParkFacts struct {
	Entry     QueueEntry
	Cursor    QueueCursor
	Source    string
	StartDate time.Time
	Running   bool
	Window    bool
	Complete  bool
}

func (f ParkFacts) Eligible() bool {
	q := f.Entry
	return q.MigrationStatus == api.MIGRATIONSTATUS_IDLE && q.ImportStage == IMPORTSTAGE_FINAL &&
		!q.WorkerRecoverySince.Valid && q.Obligations == 0 && q.BackgroundPasses > 0 && !q.FinalGuardDiverted &&
		f.Running && !f.Window && !q.MigrationWindowName.Valid && !f.Cursor.ParkSeq.Valid &&
		!f.Cursor.Preview && f.Cursor.Generation != "" && f.Complete
}

func (d HostDecision) ParkRefusal() bool {
	return d.Command == api.WORKERCOMMAND_FINALIZE_IMPORT &&
		(d.Kind == HostDecisionBusy || d.Kind == HostDecisionReserved) &&
		(d.Bucket.Kind == BucketHostSessions || d.Bucket.Kind == BucketHostMemory)
}

// Read takes one snapshot. A preview alone does not check the disks of a final import.
func (p *WorkerParking) Read(ctx context.Context, id uuid.UUID) (ParkFacts, error) {
	var f ParkFacts
	err := transaction.Do(ctx, func(ctx context.Context) error {
		q, err := p.s.GetByInstanceUUID(ctx, id)
		if err != nil {
			return err
		}

		f.Entry = *q
		f.Cursor, err = p.s.cursors.Get(ctx, q.ID)
		if err != nil {
			return err
		}

		batch, err := p.s.batch.GetByName(ctx, q.BatchName)
		if err != nil {
			return err
		}

		f.StartDate = batch.StartDate
		f.Running = batch.Status == api.BATCHSTATUS_RUNNING && !batch.ResetSince.Valid
		windows, err := p.s.window.GetAllByBatch(ctx, q.BatchName)
		if err != nil {
			return err
		}

		f.Window = len(windows) > 0
		inst, err := p.s.instance.GetByUUID(ctx, id)
		if err != nil {
			return err
		}

		f.Source = inst.Source
		if f.Cursor.Parked() || f.Cursor.Generation == "" || f.Cursor.Preview {
			return nil
		}

		inst.Properties.Apply(inst.Overrides.InstancePropertiesConfigurable)
		missing, err := p.s.missingFinalCursor(ctx, q.ID, f.Cursor.Generation, *inst)
		f.Complete = missing == ""
		return err
	})

	return f, err
}

// change never holds a transaction across a target operation. Publish runs after commit, still under the poll lock.
func (p *WorkerParking) change(ctx context.Context, owner *Owner, old ParkFacts, write func(context.Context, *ParkFacts) error, publish func()) error {
	if transaction.InTransaction(ctx) {
		return errors.New("Worker parking requires its own transaction")
	}

	s := p.s
	s.workerLock.Lock()
	defer s.workerLock.Unlock()

	err := transaction.Do(ctx, func(ctx context.Context) error {
		if !s.owners.Holds(owner) || owner.Kind != OwnerPark || owner.ID != old.Entry.InstanceUUID {
			return ErrEntryBusy
		}

		f, err := p.Read(ctx, owner.ID)
		if err != nil {
			return err
		}

		q := f.Entry
		if VisitOf(q) != VisitOf(old.Entry) || q.MigrationStatus != api.MIGRATIONSTATUS_IDLE ||
			q.ImportStage != IMPORTSTAGE_FINAL || q.WorkerRecoverySince.Valid || q.Obligations != 0 ||
			q.BatchName != old.Entry.BatchName || q.Placement.TargetName != old.Entry.Placement.TargetName ||
			q.Placement.TargetProject != old.Entry.Placement.TargetProject {
			return ErrOperationNotPermitted
		}

		cursor := f.Cursor
		if cursor.Seq != old.Cursor.Seq || cursor.Generation != old.Cursor.Generation || cursor.ParkSeq != old.Cursor.ParkSeq {
			return ErrOperationNotPermitted
		}

		return write(ctx, &f)
	})
	if err == nil && publish != nil {
		publish()
	}

	return err
}

// SetPark rechecks the final and its refusing bucket in the transaction that fences dispatch.
// still, when set, is checked under the poll lock in the same transaction, right before the marker is written.
func (p *WorkerParking) SetPark(ctx context.Context, owner *Owner, old ParkFacts, bucket Bucket, still func() bool) error {
	return p.change(ctx, owner, old, func(ctx context.Context, f *ParkFacts) error {
		if !f.Eligible() || !f.StartDate.Equal(old.StartDate) {
			return ErrOperationNotPermitted
		}

		q := &f.Entry
		decision, err := p.s.previewCopy(ctx, q.InstanceUUID, OwnerPark, VisitOf(*q), f.Cursor.Seq)
		if err != nil {
			return err
		}

		// The streak is checked after the refusal, right before the marker write.
		if !decision.ParkRefusal() || decision.Bucket != bucket || (still != nil && !still()) {
			return ErrOperationNotPermitted
		}

		err = p.s.cursors.SetPark(ctx, q.ID, f.Cursor.Seq)
		if err != nil {
			return err
		}

		return p.s.setStatusMessage(ctx, q, "The migration manager is waiting for the migration worker to stop.")
	}, nil)
}

func (p *WorkerParking) Message(ctx context.Context, owner *Owner, old ParkFacts, message string) error {
	return p.change(ctx, owner, old, func(ctx context.Context, f *ParkFacts) error {
		if !old.Cursor.Parked() {
			return ErrOperationNotPermitted
		}

		return p.s.setStatusMessage(ctx, &f.Entry, message)
	}, nil)
}

// WakeDecision reads the facts of a parked entry and decides its next copy in one transaction, under the poll lock,
// and keeps or removes its waiter as KeepWaiter does. A changed entry gets HostDecisionStale.
func (p *WorkerParking) WakeDecision(ctx context.Context, owner *Owner, old ParkFacts) (ParkFacts, HostDecision, error) {
	if transaction.InTransaction(ctx) {
		return ParkFacts{}, HostDecision{}, errors.New("Worker parking requires its own transaction")
	}

	s := p.s
	s.workerLock.Lock()
	defer s.workerLock.Unlock()

	if !s.owners.Holds(owner) || owner.Kind != OwnerPark || owner.ID != old.Entry.InstanceUUID {
		return ParkFacts{}, HostDecision{}, ErrEntryBusy
	}

	var f ParkFacts
	var decision copyDecision
	err := transaction.Do(ctx, func(ctx context.Context) error {
		var err error
		f, err = p.Read(ctx, owner.ID)
		if err != nil {
			return err
		}

		decision, err = s.previewCopy(ctx, owner.ID, OwnerPark, VisitOf(old.Entry), old.Cursor.Seq)
		return err
	})
	if err != nil {
		return ParkFacts{}, HostDecision{}, err
	}

	table, ranked := s.rankedTable()
	switch {
	case !ranked || decision.Kind == HostDecisionStale:
	case decision.Kind == HostDecisionFits || decision.Kind == HostDecisionBusy || decision.Kind == HostDecisionReserved:
		table.Upsert(decision.candidate)
	default:
		table.Remove(owner.ID)
	}

	return f, decision.HostDecision, nil
}

// ParkWakeMessage is the status message of a worker that the parking started again, until its first poll (#169).
const ParkWakeMessage = "The migration worker has started. The migration manager is waiting for it to connect."

// ClearPark completes a verified start. The caller publishes the initial contact before releasing the owner.
func (p *WorkerParking) ClearPark(ctx context.Context, owner *Owner, old ParkFacts, publish func()) error {
	return p.change(ctx, owner, old, func(ctx context.Context, f *ParkFacts) error {
		err := p.s.cursors.ClearPark(ctx, f.Entry.ID, old.Cursor.Seq)
		if err != nil {
			return err
		}

		return p.s.setStatusMessage(ctx, &f.Entry, ParkWakeMessage)
	}, publish)
}

// Watchdog follows one observation through inspection. Only the caller that
// reserved the entry can fence a restart or transfer it to a durable claim.
type Watchdog struct {
	s         queueService
	entry     QueueEntry
	execution workerExecution
	owner     *Owner
}

func (e *workerExecutions) snapshot(id uuid.UUID) workerExecution {
	e.mu.Lock()
	defer e.mu.Unlock()

	return e.current[id]
}

func (s queueService) Watchdog(observed QueueEntry) *Watchdog {
	return &Watchdog{s: s, entry: observed, execution: s.executions.snapshot(observed.InstanceUUID)}
}

// A false result leaves the decision to a later scan. Nothing in either
// callback may do remote work or take the service lock again.
func (w *Watchdog) section(ctx context.Context, check func(context.Context, *QueueEntry) (bool, error), publish func()) (bool, error) {
	if transaction.InTransaction(ctx) {
		return false, errors.New("Worker recovery requires its own transaction")
	}

	s, old := w.s, w.entry
	s.workerLock.Lock()
	defer s.workerLock.Unlock()

	id := old.InstanceUUID
	before := w.owner
	var next *QueueEntry
	err := transaction.Do(ctx, func(ctx context.Context) error {
		q, err := s.repo.GetByInstanceUUID(ctx, id)
		if err != nil {
			return err
		}

		if s.owners != nil && s.owners.current(id) != before {
			return nil
		}

		if q.InstanceUUID != id || VisitOf(*q) != VisitOf(old) || q.BatchName != old.BatchName ||
			q.WorkerRecoverySince.Valid != old.WorkerRecoverySince.Valid || !q.WorkerRecoverySince.Time.Equal(old.WorkerRecoverySince.Time) ||
			q.Placement.TargetName != old.Placement.TargetName || q.Placement.TargetProject != old.Placement.TargetProject {
			return nil
		}

		b, err := s.batch.GetByName(ctx, q.BatchName)
		if err != nil || b.ResetSince.Valid {
			return err
		}

		// Exhaustion belongs to the visit, even if its worker made contact.
		_, exhausted := s.DispatchesExhausted(id, VisitOf(*q))
		if !q.WorkerRecoveryClaimed() && !exhausted && s.executions.snapshot(id) != w.execution {
			return nil
		}

		if !q.WorkerRecoverySince.Valid {
			parked, err := s.Parking().Parked(ctx, *q)
			if err != nil || parked {
				return err
			}
		}

		ok, err := check(ctx, q)
		if ok {
			next = q
		}

		return err
	})
	if err != nil || next == nil {
		if before == nil {
			s.owners.releaseLocked(w.owner)
			w.owner = nil
		}

		return false, err
	}

	w.entry = *next
	if publish != nil {
		publish()
	}

	return true, nil
}

// Read publishes a revalidated observation under the service lock, without
// acquiring an additional owner.
func (w *Watchdog) Read(ctx context.Context, publish func(QueueEntry)) error {
	_, err := w.section(ctx, func(context.Context, *QueueEntry) (bool, error) {
		return true, nil
	}, func() { publish(w.entry) })
	return err
}

func (w *Watchdog) Reserve(ctx context.Context, due func(QueueEntry) bool) (bool, error) {
	return w.section(ctx, func(ctx context.Context, q *QueueEntry) (bool, error) {
		if w.owner != nil || q.WorkerRecoverySince.Valid || !due(*q) {
			return false, nil
		}

		var err error
		w.owner, err = w.s.owners.TryAcquire(q.InstanceUUID, OwnerWatchdog)
		return err == nil, err
	}, nil)
}

func (w *Watchdog) Fence(ctx context.Context, due func(QueueEntry) bool, attempted func()) (bool, error) {
	return w.section(ctx, func(ctx context.Context, q *QueueEntry) (bool, error) {
		return w.owner != nil && due(*q), nil
	}, func() {
		w.owner.stopping = true
		attempted()
	})
}

// Claim drops the temporary owner only after the claim transaction commits.
func (w *Watchdog) Claim(ctx context.Context, save func(context.Context, *QueueEntry) error) (*QueueEntry, error) {
	claimed, err := w.section(ctx, func(ctx context.Context, q *QueueEntry) (bool, error) {
		if w.owner == nil {
			return false, nil
		}

		err := save(ctx, q)
		return q.WorkerRecoveryClaimed(), err
	}, w.releaseLocked)
	if err != nil || !claimed {
		return nil, err
	}

	return &w.entry, nil
}

// Restarted must finish even after the request deadline. The caller holds
// the fence through disconnect. A late report cannot undo the restart.
func (w *Watchdog) Restarted(record func()) {
	w.s.workerLock.Lock()
	defer w.s.workerLock.Unlock()

	w.s.executions.revoke(w.entry.InstanceUUID)
	record()
	w.releaseLocked()
}

func (w *Watchdog) releaseLocked() {
	w.s.owners.finishLocked(w.owner)
	w.owner = nil
}

func (w *Watchdog) Release() {
	if w.owner != nil {
		w.s.owners.Release(w.owner)
		w.owner = nil
	}
}

// RevokeWorkerExecution makes every execution of the active command of the instance invalid until the next dispatch.
// The worker watchdog calls it when it restarts or stops a worker.
func (s queueService) RevokeWorkerExecution(id uuid.UUID) {
	// Under the worker lock: a dispatch or an update that holds it sees the revoke whole.
	s.workerLock.Lock()
	defer s.workerLock.Unlock()

	s.executions.revoke(id)
}

// DispatchesExhausted returns the committed count and whether a further import request was refused in visit.
func (s queueService) DispatchesExhausted(id uuid.UUID, visit WorkerVisit) (int, bool) {
	return s.executions.dispatchesExhausted(id, visit)
}

// WorkerProgress returns the progress observation of the current execution of the worker of id.
func (s queueService) WorkerProgress(id uuid.UUID) (WorkerProgressObservation, bool) {
	return s.executions.observation(id)
}

// WarnWorkerStall reserves the warning only if this episode is still current.
func (s queueService) WarnWorkerStall(id uuid.UUID, observed WorkerProgressObservation) bool {
	return s.executions.warn(id, observed)
}

// StallRestarts returns the stall restarts of the worker of id in visit.
func (s queueService) StallRestarts(id uuid.UUID, visit WorkerVisit) int {
	return s.executions.stallRestarts(id, visit)
}

// ConsumeStallRestart counts one stall restart of the worker of id in visit.
func (s queueService) ConsumeStallRestart(id uuid.UUID, visit WorkerVisit) {
	s.executions.consumeStallRestart(id, visit)
}

// placementInputs are the values that a placement scriptlet reads for one queue entry.
type placementInputs struct {
	batch    *Batch
	windows  Windows
	instance *Instance
	networks Networks
}

// readPlacementInputs reads the inputs of the placement of a cancelled queue entry.
func (s queueService) readPlacementInputs(ctx context.Context, q *QueueEntry, networkSvc NetworkService) (placementInputs, error) {
	if q.MigrationStatus != api.MIGRATIONSTATUS_CANCELED {
		return placementInputs{}, fmt.Errorf("Queue entry %q has not been cancelled and cleaned up", q.InstanceUUID)
	}

	batch, err := s.batch.GetByName(ctx, q.BatchName)
	if err != nil {
		return placementInputs{}, err
	}

	windows, err := s.window.GetAllByBatch(ctx, q.BatchName)
	if err != nil {
		return placementInputs{}, err
	}

	inst, err := s.instance.GetByUUID(ctx, q.InstanceUUID)
	if err != nil {
		return placementInputs{}, err
	}

	networks, err := networkSvc.GetAllBySource(ctx, inst.Source)
	if err != nil {
		return placementInputs{}, err
	}

	return placementInputs{batch: batch, windows: windows, instance: inst, networks: FilterUsedNetworks(networks, Instances{*inst})}, nil
}

// RetryPlan is the placement of a cancelled queue entry that PrepareRetry computed, with the inputs that it read.
type RetryPlan struct {
	id        uuid.UUID
	entry     QueueEntry
	inputs    placementInputs
	placement api.Placement
}

// PrepareRetry reads a cancelled queue entry and runs its placement scriptlet, with no lock and with no transaction
// around the scriptlet. Call it outside any transaction, before the worker lock; ApplyRetry then writes the result.
func (s queueService) PrepareRetry(ctx context.Context, id uuid.UUID, networkSvc NetworkService) (*RetryPlan, error) {
	if transaction.InTransaction(ctx) {
		return nil, fmt.Errorf("Cannot prepare the retry of instance %q inside an open transaction", id)
	}

	var inputs placementInputs
	var entry QueueEntry
	err := transaction.Do(ctx, func(ctx context.Context) error {
		q, err := s.repo.GetByInstanceUUID(ctx, id)
		if err != nil {
			return err
		}

		err = s.owners.Busy(id)
		if err != nil {
			return err
		}

		err = q.CheckMutation(ctx, s.batch)
		if err != nil {
			return err
		}

		entry = *q
		inputs, err = s.readPlacementInputs(ctx, q, networkSvc)
		return err
	})
	if err != nil {
		return nil, err
	}

	placement, err := s.batch.DeterminePlacement(ctx, *inputs.instance, inputs.networks, *inputs.batch, inputs.windows)
	if err != nil {
		return nil, err
	}

	return &RetryPlan{id: id, entry: entry, inputs: inputs, placement: *placement}, nil
}

// ApplyRetry queues the cancelled entry of a RetryPlan again. It reads the entry and the placement inputs again and
// refuses when they changed after PrepareRetry read them.
func (s queueService) ApplyRetry(ctx context.Context, plan *RetryPlan, networkSvc NetworkService) (*QueueEntry, error) {
	s.workerLock.Lock()
	defer s.workerLock.Unlock()

	changed := fmt.Errorf("Queue entry %q or its placement inputs changed, try again: %w", plan.id, ErrOperationNotPermitted)
	var q *QueueEntry
	err := transaction.Do(ctx, func(ctx context.Context) error {
		var err error
		q, err = s.repo.GetByInstanceUUID(ctx, plan.id)
		if errors.Is(err, ErrNotFound) {
			return changed
		}

		if err != nil {
			return err
		}

		err = s.owners.Busy(plan.id)
		if err != nil {
			return err
		}

		err = q.CheckMutation(ctx, s.batch)
		if err != nil {
			return err
		}

		before := plan.entry
		before.SourceHost, before.SourceHostReadAt = q.SourceHost, q.SourceHostReadAt
		if !reflect.DeepEqual(*q, before) {
			return changed
		}

		// The placement is valid only for the inputs that the scriptlet read.
		current, err := s.readPlacementInputs(ctx, q, networkSvc)
		if errors.Is(err, ErrNotFound) {
			return changed
		}

		if err != nil {
			return err
		}

		if !reflect.DeepEqual(current, plan.inputs) {
			return changed
		}

		// A retry in a batch that ended runs the batch again (#367). A stopped or failed batch still waits for its start.
		reopen := current.batch.Status == api.BATCHSTATUS_FINISHED
		if reopen {
			err = current.windows.HasValidWindow()
			if err != nil {
				return fmt.Errorf("Cannot reopen batch %q with invalid migration windows: %v: %w", current.batch.Name, err, ErrOperationNotPermitted)
			}
		}

		status := api.MIGRATIONSTATUS_WAITING
		message := "Performing initial migration checks"
		err = current.instance.DisabledReason(current.batch.Config.RestrictionOverrides)
		if err != nil {
			status = api.MIGRATIONSTATUS_BLOCKED
			message = err.Error()
		}

		q.SecretToken, err = uuid.NewRandom()
		if err != nil {
			return err
		}

		q.MigrationStatus = status
		q.MigrationStatusMessage = message
		q.ImportStage = IMPORTSTAGE_BACKGROUND
		q.MigrationWindowName = sql.NullString{}
		q.BackgroundPasses = 0
		q.LastPassChangedBytes = sql.NullInt64{}
		q.FinalGuardDiverted = false
		q.FinalPowerCheckPending = false
		q.FinalRestoreSuppressed = false
		q.FailedExecutionID = ""
		q.FailedCommand = api.WORKERCOMMAND_UNKNOWN
		q.HeartbeatCapable = false
		q.Placement = plan.placement

		err = s.cursors.Invalidate(ctx, q.ID, "")
		if err != nil {
			return err
		}

		err = s.Update(ctx, q)
		if err != nil {
			return err
		}

		if !reopen {
			return nil
		}

		_, err = s.batch.UpdateStatusByName(ctx, current.batch.Name, api.BATCHSTATUS_RUNNING, string(api.BATCHSTATUS_RUNNING))
		if err != nil {
			return fmt.Errorf("Failed to reopen batch %q: %w", current.batch.Name, err)
		}

		return nil
	})
	if err != nil {
		return nil, err
	}

	return q, nil
}

// RetryByUUID queues a cancelled entry again: PrepareRetry, then ApplyRetry. Call it outside any transaction.
func (s queueService) RetryByUUID(ctx context.Context, id uuid.UUID, networkSvc NetworkService) (*QueueEntry, error) {
	plan, err := s.PrepareRetry(ctx, id, networkSvc)
	if err != nil {
		return nil, err
	}

	return s.ApplyRetry(ctx, plan, networkSvc)
}
