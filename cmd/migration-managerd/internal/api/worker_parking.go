package api

import (
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	incusAPI "github.com/lxc/incus/v7/shared/api"

	"github.com/FuturFusion/migration-manager/internal/logger"
	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/target"
	"github.com/FuturFusion/migration-manager/internal/transaction"
	"github.com/FuturFusion/migration-manager/internal/util"
	"github.com/FuturFusion/migration-manager/shared/api"
)

const (
	WorkerParkingTask Task = "worker-parking"

	parkAfter   = 10 * time.Minute
	parkQuiet   = 5 * time.Minute
	parkHandoff = 2 * time.Minute
)

type parkKey struct {
	id    uuid.UUID
	visit migration.WorkerVisit
	seq   int64
}

func keyForPark(f migration.ParkFacts) parkKey {
	return parkKey{f.Entry.InstanceUUID, migration.VisitOf(f.Entry), f.Cursor.Seq}
}

type refusal struct {
	bucket migration.Bucket
	batch  time.Time
	since  time.Time
	last   time.Time
}

func (r refusal) observe(now time.Time, batch time.Time, decision migration.HostDecision) refusal {
	if !decision.ParkRefusal() {
		return refusal{}
	}

	if r.bucket != decision.Bucket || !r.batch.Equal(batch) || now.Before(r.last) || now.Sub(r.last) >= migration.WaiterMaxAge {
		r = refusal{bucket: decision.Bucket, batch: batch, since: now}
	}

	r.last = now
	return r
}

type parkJob struct {
	key parkKey
	// A zero streak means inspect a durable intent, never submit another stop.
	streak refusal
	wake   bool
}

type parkState struct {
	submitted time.Time
	stopped   bool
	suspended bool

	// contact is the worker contact when the stop was confirmed: a newer contact asks for an inspection. noted is
	// the last status message that was written; a different wait message asks for a turn, also after a failed write.
	contact time.Time
	noted   string

	// failures counts the starts of ours after which the VM was seen stopped again; retryAfter holds the next one
	// back, so that another worker of the same host gets its turn.
	failures   int
	retryAfter time.Time

	// Only this process can attribute a Running observation to its own start.
	starting time.Time
	host     migration.Bucket
	seed     time.Time
}

// renew reports whether the parked entry keeps its waiter: not while suspended, and not during the backoff after a
// failed start, so that another worker of the host gets the capacity.
func (s parkState) renew(now time.Time) bool {
	return !s.suspended && !now.Before(s.retryAfter) && (s.stopped || now.Sub(s.submitted) < parkHandoff)
}

const parkBatchStopped = "The migration worker is stopped until the batch runs again."

// parkWaitMessage is the status message of a confirmed parked worker.
func parkWaitMessage(f migration.ParkFacts) string {
	if !f.Running {
		return parkBatchStopped
	}

	return fmt.Sprintf("The migration worker is stopped while it waits for capacity on ESXi host %q. It will start again when capacity is available.", f.Entry.SourceHost)
}

type workerParking struct {
	d    *Daemon
	born time.Time
	jobs chan []parkJob

	mu      sync.Mutex
	active  parkKey
	refused map[parkKey]refusal
	states  map[parkKey]parkState
}

func newWorkerParking(d *Daemon) *workerParking {
	return &workerParking{
		d:       d,
		born:    watchdogNow(),
		jobs:    make(chan []parkJob, 1),
		refused: make(map[parkKey]refusal),
		states:  make(map[parkKey]parkState),
	}
}

func (p *workerParking) state(key parkKey) (parkState, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()

	s, ok := p.states[key]
	if !ok {
		s.submitted = p.born
	}

	return s, p.active == key
}

func (p *workerParking) save(key parkKey, s parkState) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.states[key] = s
}

func (p *workerParking) handoff(key parkKey, s parkState) bool {
	return !s.seed.IsZero() && watchdogNow().Sub(s.seed) < parkHandoff &&
		!p.d.queueHandler.LastWorkerUpdate(key.id).After(s.seed)
}

func (p *workerParking) hostBusy(host migration.Bucket) bool {
	p.mu.Lock()
	defer p.mu.Unlock()

	for key, s := range p.states {
		if s.host == host && (watchdogNow().Sub(s.starting) < parkHandoff || p.handoff(key, s)) {
			return true
		}
	}

	return false
}

// refresh owns the refusal clocks. Only the runner talks to the target. A slow turn can have at most one
// further scan waiting behind it, replaced by the most recent successful scan.
func (p *workerParking) refresh(ctx context.Context) error {
	p.mu.Lock()
	stale := maps.Clone(p.states)
	p.mu.Unlock()

	var entries migration.QueueEntries
	err := transaction.Do(ctx, func(ctx context.Context) error {
		var err error
		entries, err = p.d.queue.GetAllByState(ctx, api.MIGRATIONSTATUS_IDLE)
		return err
	})
	next := make(map[parkKey]refusal)
	if err != nil {
		p.mu.Lock()
		p.refused = next
		p.mu.Unlock()
		return err
	}

	var jobs []parkJob
	for _, q := range entries {
		if !idleFinal(q) {
			continue
		}

		f, err := p.d.queue.Parking().Read(ctx, q.InstanceUUID)
		if err != nil {
			slog.Error("Failed to read the migration worker state", slog.String("instance", q.InstanceUUID.String()), logger.Err(err))
			for key := range stale {
				if key.id == q.InstanceUUID {
					delete(stale, key)
				}
			}

			continue
		}

		if migration.VisitOf(f.Entry) != migration.VisitOf(q) {
			continue
		}

		key := keyForPark(f)
		s, active := p.state(key)
		parked := f.Cursor.Parked()
		if parked || active || p.handoff(key, s) {
			delete(stale, key)
			wake := f.Running
			if !parked || s.renew(watchdogNow()) {
				decision, err := p.d.queue.KeepWaiter(ctx, key.id, key.visit, key.seq)
				if err != nil {
					wake = false
					p.dropStreak(key)
					slog.Error("Failed to refresh the migration worker's place in the queue", slog.String("instance", key.id.String()), logger.Err(err))
				} else if decision.Kind == migration.HostDecisionStale {
					continue
				} else {
					wake = wakeWorker(f, decision)
					// The stop job in progress keeps its streak only while the host still refuses the final import.
					if !parked && active {
						// Observed from the live streak and published at once, so that the runner sees an ended streak before it
						// sets the marker, and a streak that the runner ended does not come back.
						fresh := p.fresh(key.id)
						p.mu.Lock()
						r := p.refused[key].observe(watchdogNow(), f.StartDate, decision)
						if !fresh {
							r = refusal{}
						}

						if r.since.IsZero() {
							delete(p.refused, key)
						} else {
							next[key] = r
							p.refused[key] = r
						}

						p.mu.Unlock()
					}
				}
			}

			if parked && !active {
				host := migration.HostSessionsBucket(f.Source, f.Entry.SourceHost)
				job := parkJob{key: key, wake: wake && !p.hostBusy(host)}
				if p.turnDue(key, s, f, job.wake) {
					jobs = append(jobs, job)
				}
			}

			continue
		}

		if !f.Eligible() || !p.fresh(key.id) || p.d.owners.Busy(key.id) != nil {
			continue
		}

		decision, err := p.d.queue.PreviewHostAdmission(ctx, key.id)
		if err != nil {
			p.dropStreak(key)
			slog.Error("Failed to check host capacity for the migration worker", slog.String("instance", key.id.String()), logger.Err(err))
			continue
		}

		// Observed from the live streak and published at once, so that a queued stop sees an ended streak before it
		// runs, and a streak that the runner ended does not come back from an older snapshot.
		p.mu.Lock()
		r := p.refused[key].observe(watchdogNow(), f.StartDate, decision)
		if r.since.IsZero() {
			delete(p.refused, key)
		} else {
			p.refused[key] = r
		}

		p.mu.Unlock()
		if !r.since.IsZero() {
			next[key] = r
			if r.last.Sub(r.since) >= parkAfter {
				jobs = append(jobs, parkJob{key: key, streak: r})
			}
		}
	}

	// The streaks were published during the scan; only those of entries that this scan did not see again go. A
	// streak that the runner removed meanwhile stays removed.
	p.mu.Lock()
	for key := range p.refused {
		_, ok := next[key]
		if !ok {
			delete(p.refused, key)
		}
	}

	for key, old := range stale {
		if p.states[key] == old && key != p.active {
			delete(p.states, key)
		}
	}

	p.mu.Unlock()

	select {
	case <-p.jobs:
	default:
	}

	p.jobs <- jobs
	return nil
}

// turnDue reports whether a parked worker needs a target operation: a confirmed parked worker is not read through the
// target every pass, only for a wake, a newer contact or a changed batch state.
func (p *workerParking) turnDue(key parkKey, s parkState, f migration.ParkFacts, wake bool) bool {
	now := watchdogNow()
	switch {
	case !s.stopped || s.suspended || !s.starting.IsZero():
		return true
	case wake && now.Sub(s.submitted) >= parkQuiet && !now.Before(s.retryAfter):
		return true
	case p.d.queueHandler.LastWorkerUpdate(key.id).After(s.contact):
		return true
	default:
		return parkWaitMessage(f) != s.noted
	}
}

// dropStreak ends the refusal streak of an entry at once: a decision that could not be made is no refusal.
func (p *workerParking) dropStreak(key parkKey) {
	p.mu.Lock()
	defer p.mu.Unlock()

	delete(p.refused, key)
}

func (p *workerParking) fresh(id uuid.UUID) bool {
	contact := p.d.queueHandler.LastWorkerUpdate(id)
	return !contact.IsZero() && watchdogNow().Sub(contact) < time.Minute
}

func (p *workerParking) run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case jobs := <-p.jobs:
			for _, job := range jobs {
				if ctx.Err() != nil {
					return
				}

				err := p.execute(ctx, job)
				if err != nil {
					slog.Error("Failed to reconcile the migration worker", slog.String("instance", job.key.id.String()), logger.Err(err))
				}
			}
		}
	}
}

func (p *workerParking) execute(ctx context.Context, job parkJob) error {
	key := job.key
	stop := !job.streak.since.IsZero()
	p.mu.Lock()
	r := p.refused[key]
	if stop && (r.since != job.streak.since || r.bucket != job.streak.bucket || !r.batch.Equal(job.streak.batch) ||
		watchdogNow().Sub(r.last) >= migration.WaiterMaxAge) {
		p.mu.Unlock()
		return nil
	}

	p.active = key
	p.mu.Unlock()
	defer func() {
		p.mu.Lock()
		p.active = parkKey{}
		delete(p.refused, key)
		p.mu.Unlock()
	}()

	d := p.d
	owners, err := d.queue.AcquireEntries(ctx, migration.OwnerPark, key.id)
	if err != nil {
		return err
	}

	defer d.queue.ReleaseEntries(owners)
	owner := owners[0]
	parking := d.queue.Parking()
	f, err := parking.Read(ctx, key.id)
	if err != nil || keyForPark(f) != key || f.Cursor.Parked() == stop || f.Entry.WorkerRecoverySince.Valid || f.Entry.Obligations != 0 {
		return err
	}

	if stop && (!f.Eligible() || !p.fresh(key.id) || !f.StartDate.Equal(r.batch)) {
		return nil
	}

	s, _ := p.state(key)
	op, cancel := context.WithTimeout(ctx, workerStageTimeout)
	defer cancel()

	const action = "manage the migration worker in"
	it, vm, name, err := d.workerVM(op, f.Entry, action)
	if it != nil {
		defer disconnectTarget(op, it)
	}

	problem := d.parkProblem(vm, f.Cursor.Generation, err)
	if stop {
		if problem != "" {
			return errors.New(problem)
		}

		if op.Err() != nil || vm.StatusCode != incusAPI.Running || !p.fresh(key.id) {
			return nil
		}

		// A refresh that saw no refusal ended the streak. The check runs again under the poll lock, in the transaction
		// that sets the marker.
		still := func() bool {
			p.mu.Lock()
			defer p.mu.Unlock()

			latest := p.refused[key]
			return latest.since.Equal(r.since) && latest.bucket == r.bucket && latest.batch.Equal(r.batch) && watchdogNow().Sub(latest.last) < migration.WaiterMaxAge
		}

		if !still() {
			return nil
		}

		err = parking.SetPark(ctx, owner, f, r.bucket, still)
		if err != nil {
			return err
		}

		f.Cursor.ParkSeq = sql.NullInt64{Int64: key.seq, Valid: true}
		w := d.watchdogState()
		w.replaceFinal(key.id, w.finalFor(f.Entry), finalObservation{})
		s = parkState{submitted: watchdogNow()}
		p.save(key, s)
		stopErr := it.StopVM(op, name, true)
		vm, err = ownedWorker(it, name, f.Entry, action)
		problem = d.parkProblem(vm, f.Cursor.Generation, err)
		if stopErr != nil {
			slog.Warn("The migration worker stop returned an error", slog.String("instance", key.id.String()), logger.Err(stopErr))
		}
	}

	note := func(message string, suspend bool) error {
		s.suspended = suspend
		p.save(key, s)
		err := parking.Message(ctx, owner, f, message)
		if err == nil {
			s.noted = message
			p.save(key, s)
		}

		return err
	}

	if problem != "" {
		return note(problem, true)
	}

	// A crash on either side of StopVM or after StartVM loses the direction of the operation. Never
	// replay a stop or infer a successful start from Running alone. Cancellation remains available.
	if vm.StatusCode != incusAPI.Stopped && vm.StatusCode != incusAPI.Running && !s.starting.IsZero() {
		return note("The migration manager is waiting for the worker VM to start.", true)
	}

	// An intermediate status after a confirmed stop (for example Frozen) keeps the evidence; a later turn looks again.
	if vm.StatusCode != incusAPI.Stopped && vm.StatusCode != incusAPI.Running && s.starting.IsZero() && s.stopped {
		return note(fmt.Sprintf("The worker VM is %s. The migration manager will check it again.", vm.Status), true)
	}

	// A worker that runs after a confirmed stop was started by someone else: after the quiet period no stop of ours
	// can still come, so it ends the park below; before it, the next turn looks again.
	running := vm.StatusCode == incusAPI.Running && s.starting.IsZero() && s.stopped
	if running && watchdogNow().Sub(s.submitted) < parkQuiet {
		return nil
	}

	if vm.StatusCode != incusAPI.Stopped && s.starting.IsZero() && !running {
		s.stopped = false
		return note("The migration manager cannot confirm that the migration worker stopped. It will check again. Cancel and retry the migration if this persists.", false)
	}

	if vm.StatusCode == incusAPI.Stopped {
		if watchdogNow().Sub(s.starting) < parkHandoff {
			return note("The migration manager is waiting for the worker VM to start.", true)
		}

		if !s.starting.IsZero() {
			s.failures++
			s.retryAfter = watchdogNow().Add(min(parkHandoff<<min(s.failures, 4), 30*time.Minute))
			s.host = migration.Bucket{}
		}

		s.stopped = true
		s.starting = time.Time{}
		s.suspended = false
		s.contact = d.queueHandler.LastWorkerUpdate(key.id)
		p.save(key, s)
		wait := func(f migration.ParkFacts) error {
			return note(parkWaitMessage(f), false)
		}

		if !f.Running {
			return wait(f)
		}

		if !job.wake || watchdogNow().Sub(s.submitted) < parkQuiet || watchdogNow().Before(s.retryAfter) {
			return wait(f)
		}

		// The batch, the ESXi host and the admission come from one transaction.
		current, decision, err := parking.WakeDecision(ctx, owner, f)
		if err != nil || decision.Kind == migration.HostDecisionStale || keyForPark(current) != key || !current.Cursor.Parked() ||
			current.Entry.WorkerRecoverySince.Valid || current.Entry.Obligations != 0 {
			return err
		}

		if !current.Running {
			return wait(current)
		}

		host := migration.HostSessionsBucket(current.Source, current.Entry.SourceHost)
		if op.Err() != nil || !wakeWorker(current, decision) || p.hostBusy(host) {
			return wait(current)
		}

		s.host = host
		s.starting = watchdogNow()
		p.save(key, s)
		startErr := it.StartVM(op, name)
		vm, err = ownedWorker(it, name, f.Entry, action)
		problem = d.parkProblem(vm, f.Cursor.Generation, err)
		if problem != "" {
			return note(problem, true)
		}

		if vm.StatusCode != incusAPI.Running {
			err = note("The migration manager cannot confirm that the migration worker started. It will check again.", true)
			return errors.Join(startErr, err)
		}
	}

	// A manual start after a confirmed stop also holds its host until the first contact.
	if s.host == (migration.Bucket{}) {
		s.host = migration.HostSessionsBucket(f.Source, f.Entry.SourceHost)
	}

	return parking.ClearPark(ctx, owner, f, func() {
		d.queueHandler.RecordWorkerUpdate(key.id)
		p.save(key, parkState{host: s.host, seed: d.queueHandler.LastWorkerUpdate(key.id)})
	})
}

func wakeWorker(f migration.ParkFacts, decision migration.HostDecision) bool {
	if !f.Running || decision.Kind == migration.HostDecisionStale {
		return false
	}

	return f.Window || f.Entry.MigrationWindowName.Valid || decision.Command != api.WORKERCOMMAND_FINALIZE_IMPORT ||
		(decision.Kind != migration.HostDecisionBusy && decision.Kind != migration.HostDecisionReserved)
}

func (d *Daemon) parkProblem(vm *incusAPI.Instance, generation string, err error) string {
	switch {
	case errors.Is(err, target.ErrOwnershipRefused):
		return fmt.Sprintf("The migration manager could not verify ownership of the worker VM. %v.", err)
	case err != nil:
		return "The migration manager cannot inspect the worker VM. It will check again."
	case vm == nil:
		return "The migration manager cannot find the worker VM on the target. It will check again."
	case generation == "" || vm.Config["user.migration.generation"] != generation:
		return "The worker VM does not belong to the current migration attempt. Check its generation on the target."
	case d.workerBoot(vm):
		return ""
	}

	arch := vm.Architecture
	volume := vm.ExpandedDevices[util.WorkerDevice(arch)]["source"]
	suffix, ok := strings.CutPrefix(volume, "migration-worker-"+arch+"-")
	if ok && len(suffix) == 32 {
		_, parseErr := hex.DecodeString(suffix)
		digest, digestErr := workerDigest(d.os, arch)
		if parseErr == nil && digestErr == nil && volume != util.WorkerVolume(arch, digest) {
			return "The worker VM uses a different migration worker image. Cancel and retry the migration."
		}
	}

	return "The migration worker cannot be started safely because its boot configuration could not be verified."
}
