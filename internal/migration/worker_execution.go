package migration

import (
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/FuturFusion/migration-manager/shared/api"
)

// WorkerExecutionIDMaxBytes is the length of a canonical UUID.
const WorkerExecutionIDMaxBytes = 36

// ValidateWorkerExecutionID accepts opaque identifiers and omission by older workers.
func ValidateWorkerExecutionID(id string) error {
	if len(id) > WorkerExecutionIDMaxBytes {
		return NewValidationErrf("Worker execution ID exceeds %d bytes", WorkerExecutionIDMaxBytes)
	}

	return nil
}

// workerExecutions keeps, in memory, the current execution identifier of the active command of each queue entry. A
// worker sends the identifier back with every response, so that a response of an older execution of the same command
// (a stale process after a #22 command re-send or a worker restart) is refused.
type workerExecutions struct {
	mu      sync.Mutex
	current map[uuid.UUID]workerExecution

	// Even identical samples at the same clock reading can belong to different baselines.
	nextGeneration uint64

	// progress holds the progress that the heartbeats of the current execution reported (#266).
	progress map[uuid.UUID]WorkerProgressObservation

	// visits holds the record of the current phase visit of each queue entry. A fresh dispatch starts a new visit;
	// a re-send or a restart of the worker keeps it.
	visits map[uuid.UUID]workerVisitRecord
}

// WorkerVisit identifies a visit of a queue entry to a migration phase.
type WorkerVisit struct {
	EntryID         int64
	SecretToken     uuid.UUID
	MigrationStatus api.MigrationStatusType
	ImportStage     ImportStage
}

// VisitOf returns the visit of the current phase of q.
func VisitOf(q QueueEntry) WorkerVisit {
	return WorkerVisit{EntryID: q.ID, SecretToken: q.SecretToken, MigrationStatus: q.MigrationStatus, ImportStage: q.ImportStage}
}

// WorkerProgressObservation is the progress of the current execution of a worker command, as its heartbeats report
// it. The times are the times of the migration manager.
type WorkerProgressObservation struct {
	ExecutionID string
	Visit       WorkerVisit
	Stage       string
	Sequence    uint64
	Generation  uint64
	Warned      bool

	// LastProgress is the time of the first heartbeat of the execution or of its last sequence increase.
	LastProgress time.Time

	// LastSample is the time of the last heartbeat that reported this sequence.
	LastSample time.Time
}

// workerVisitRecord keeps the independent restart and dispatch counts of one visit.
type workerVisitRecord struct {
	visit         WorkerVisit
	stallRestarts int
	dispatches    int
	charged       string // Execution ID of the last counted import, cleared on refund.
	exhausted     bool
}

// importDispatchCaps includes the first dispatch. Only a further eligible poll triggers recovery.
var importDispatchCaps = map[api.MigrationStatusType]int{
	api.MIGRATIONSTATUS_FINAL_IMPORT:      3,
	api.MIGRATIONSTATUS_BACKGROUND_IMPORT: 6,
}

// workerStages are the progress stages of each worker command; another stage is not compatible with the command.
var workerStages = map[api.WorkerCommandType][]string{
	api.WORKERCOMMAND_IMPORT_DISKS:    {api.WorkerStagePrepare, api.WorkerStageVCenterTask, api.WorkerStageCopy, api.WorkerStagePreview},
	api.WORKERCOMMAND_FINALIZE_IMPORT: {api.WorkerStagePrepare, api.WorkerStageVCenterTask, api.WorkerStageCopy, api.WorkerStagePreview},
	api.WORKERCOMMAND_POST_IMPORT:     {api.WorkerStageConvert, api.WorkerStageSync},
}

// workerExecution is the identifier state of one queue entry.
type workerExecution struct {
	// id is the current identifier; empty when none is known, for example after a daemon restart.
	id string

	// revoked means that no execution is valid until the next dispatch: the worker watchdog restarted or stopped the
	// worker.
	revoked bool

	// binding is the stored source that a VMware command was built from (#466); nil for another command and for an
	// execution that was adopted after a daemon restart.
	binding *LoginBinding
}

// LoginBinding is the stored VMware source that a worker command was built from, kept with its execution in memory
// (#466). It is never changed after the execution is issued.
type LoginBinding struct {
	Command api.WorkerCommandType
	Source  Source
}

func newWorkerExecutions() *workerExecutions {
	return &workerExecutions{current: map[uuid.UUID]workerExecution{}, progress: map[uuid.UUID]WorkerProgressObservation{}, visits: map[uuid.UUID]workerVisitRecord{}}
}

// issue returns a new identifier for an execution of the active command of instanceUUID; every older one is invalid.
func (e *workerExecutions) issue(instanceUUID uuid.UUID) string {
	return e.issueBound(instanceUUID, nil)
}

// issueBound is issue for a command built from the stored source of binding.
func (e *workerExecutions) issueBound(instanceUUID uuid.UUID, binding *LoginBinding) string {
	e.mu.Lock()
	defer e.mu.Unlock()

	id := uuid.NewString()
	e.current[instanceUUID] = workerExecution{id: id, binding: binding}
	delete(e.progress, instanceUUID)

	return id
}

// startVisit starts a new phase visit of instanceUUID: a fresh dispatch, not a re-send.
func (e *workerExecutions) startVisit(instanceUUID uuid.UUID) {
	e.mu.Lock()
	defer e.mu.Unlock()

	delete(e.visits, instanceUUID)
}

// accept checks the execution identifier of a worker response. A revoked state refuses every response. An unknown
// state (after a daemon restart) accepts any identifier; the caller adopts it after the update committed. A response
// without an identifier comes from an older worker and is accepted unless the state is revoked.
func (e *workerExecutions) accept(instanceUUID uuid.UUID, id string) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	state := e.current[instanceUUID]
	switch {
	case state.revoked:
		return fmt.Errorf("The worker of instance %q was restarted or stopped; this execution is no longer valid: %w", instanceUUID, ErrOperationNotPermitted)

	case id == "":
		return nil

	case state.id == "":
		return nil

	case state.id != id:
		return fmt.Errorf("The response of instance %q belongs to an older execution of its command: %w", instanceUUID, ErrOperationNotPermitted)
	}

	return nil
}

// known reports whether id is the current, unrevoked identifier of instanceUUID.
func (e *workerExecutions) known(instanceUUID uuid.UUID, id string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()

	state := e.current[instanceUUID]
	return !state.revoked && state.id != "" && state.id == id
}

// adopt makes id the current identifier of instanceUUID when none is known (after a daemon restart).
func (e *workerExecutions) adopt(instanceUUID uuid.UUID, id string) {
	if id == "" {
		return
	}

	e.mu.Lock()
	defer e.mu.Unlock()

	state := e.current[instanceUUID]
	if !state.revoked && state.id == "" {
		e.current[instanceUUID] = workerExecution{id: id}
		delete(e.progress, instanceUUID)
	}
}

// revoke makes every execution of instanceUUID invalid until the next dispatch.
func (e *workerExecutions) revoke(instanceUUID uuid.UUID) {
	e.mu.Lock()
	defer e.mu.Unlock()

	e.current[instanceUUID] = workerExecution{revoked: true}
	delete(e.progress, instanceUUID)
}

// observe records the progress of a heartbeat of execution id at now. It ignores the heartbeat of an execution that is
// not the current one, so a late publication of an older execution never replaces the observation of the current one.
// Progress that is missing, of another version, incomplete or of a stage that the command does not have disarms the
// stall rule until the next valid heartbeat starts a new baseline.
func (e *workerExecutions) observe(instanceUUID uuid.UUID, id string, command api.WorkerCommandType, visit WorkerVisit, progress *api.WorkerProgress, now time.Time) {
	e.mu.Lock()
	defer e.mu.Unlock()

	state := e.current[instanceUUID]
	if state.revoked || state.id == "" || state.id != id {
		return
	}

	if progress == nil || progress.Version != api.WorkerProgressVersion || progress.Sequence == nil || !slices.Contains(workerStages[command], progress.Stage) {
		delete(e.progress, instanceUUID)
		return
	}

	seq := *progress.Sequence
	last, ok := e.progress[instanceUUID]
	switch {
	case !ok || last.ExecutionID != id || last.Visit != visit:
		e.nextGeneration++
		e.progress[instanceUUID] = WorkerProgressObservation{ExecutionID: id, Visit: visit, Stage: progress.Stage, Sequence: seq, Generation: e.nextGeneration, LastProgress: now, LastSample: now}

	case seq > last.Sequence:
		last.Warned = false
		last.Stage, last.Sequence, last.LastProgress, last.LastSample = progress.Stage, seq, now, now
		e.progress[instanceUUID] = last

	case seq == last.Sequence && progress.Stage == last.Stage:
		// A late publication of an older heartbeat never moves the confirmation forward.
		if now.After(last.LastSample) {
			last.LastSample = now
			e.progress[instanceUUID] = last
		}
	}
}

// observation returns the progress observation of the current execution of instanceUUID.
func (e *workerExecutions) observation(instanceUUID uuid.UUID) (WorkerProgressObservation, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()

	state := e.current[instanceUUID]
	last, ok := e.progress[instanceUUID]
	if !ok || state.revoked || state.id != last.ExecutionID {
		return WorkerProgressObservation{}, false
	}

	return last, true
}

// disarm removes only the sample seen by the held poll, preserving later confirmations.
func (e *workerExecutions) disarm(id uuid.UUID, observed WorkerProgressObservation) {
	e.mu.Lock()
	defer e.mu.Unlock()

	state := e.current[id]
	current, ok := e.progress[id]
	if ok && !state.revoked && state.id == observed.ExecutionID && current.SameEpisode(observed) && current.LastSample.Equal(observed.LastSample) {
		delete(e.progress, id)
	}
}

// SameEpisode permits later confirmation of the same observation.
func (o WorkerProgressObservation) SameEpisode(other WorkerProgressObservation) bool {
	return o.Generation == other.Generation && o.Visit == other.Visit && o.ExecutionID == other.ExecutionID &&
		o.Stage == other.Stage && o.Sequence == other.Sequence && o.LastProgress.Equal(other.LastProgress)
}

func (e *workerExecutions) warn(id uuid.UUID, observed WorkerProgressObservation) bool {
	e.mu.Lock()
	defer e.mu.Unlock()

	current, ok := e.progress[id]
	if !ok || current.Warned || !current.SameEpisode(observed) {
		return false
	}

	current.Warned = true
	e.progress[id] = current
	return true
}

// chargeDispatch counts a committed import command. The queue service serializes the allowance check,
// transaction and publication with its worker lock.
func (e *workerExecutions) chargeDispatch(id uuid.UUID, visit WorkerVisit, execution string) {
	e.mu.Lock()
	defer e.mu.Unlock()

	record := e.visits[id]
	if record.visit != visit {
		record = workerVisitRecord{visit: visit}
	}

	record.dispatches++
	record.charged = execution
	e.visits[id] = record
}

// refundDispatch undoes the charge once, leaving the execution current until the next issuance.
func (e *workerExecutions) refundDispatch(id uuid.UUID, execution string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()

	state := e.current[id]
	if execution == "" || state.revoked || state.id != execution {
		return false
	}

	record, ok := e.visits[id]
	if !ok || record.charged != execution || record.exhausted || record.dispatches <= 0 {
		return false
	}

	record.dispatches--
	record.charged = ""
	e.visits[id] = record

	return true
}

// refuseDispatch marks the first excess request even though its queue transaction rolls back.
// Raising a limit cannot withdraw a recovery that the watchdog may already be handling.
func (e *workerExecutions) refuseDispatch(id uuid.UUID, visit WorkerVisit) (int, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()

	record, ok := e.visits[id]
	if !ok || record.visit != visit {
		return 0, false
	}

	if record.exhausted {
		return record.dispatches, true
	}

	limit, ok := importDispatchCaps[visit.MigrationStatus]
	if !ok || limit <= 0 || record.dispatches < limit {
		return record.dispatches, false
	}

	record.exhausted = true
	e.visits[id] = record
	return record.dispatches, true
}

func (e *workerExecutions) dispatchesExhausted(id uuid.UUID, visit WorkerVisit) (int, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()

	record, ok := e.visits[id]
	if !ok || record.visit != visit {
		return 0, false
	}

	return record.dispatches, record.exhausted
}

// stallRestarts returns the stall restarts of the visit of instanceUUID.
func (e *workerExecutions) stallRestarts(instanceUUID uuid.UUID, visit WorkerVisit) int {
	e.mu.Lock()
	defer e.mu.Unlock()

	record := e.visits[instanceUUID]
	if record.visit != visit {
		return 0
	}

	return record.stallRestarts
}

// consumeStallRestart counts one stall restart of the visit of instanceUUID.
func (e *workerExecutions) consumeStallRestart(instanceUUID uuid.UUID, visit WorkerVisit) {
	e.mu.Lock()
	defer e.mu.Unlock()

	record := e.visits[instanceUUID]
	if record.visit != visit {
		record = workerVisitRecord{visit: visit}
	}

	record.stallRestarts++
	e.visits[instanceUUID] = record
}
