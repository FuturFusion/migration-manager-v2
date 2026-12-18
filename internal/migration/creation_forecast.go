package migration

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	incusAPI "github.com/lxc/incus/v7/shared/api"

	"github.com/FuturFusion/migration-manager/internal/transaction"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// FinalOnlyCreateLead is how long before the start of its migration window the worker of a VM without background
// import is created. It covers one creation pass (about 50 s for 3 parallel creations) and the boot of the worker up
// to its first poll (about 30 s), with a wide margin.
const FinalOnlyCreateLead = 30 * time.Minute

// creationWaitPrefix starts every message of a WAITING entry whose worker is not created yet.
const creationWaitPrefix = "Waiting to create the migration worker: "

// CreationWaitMessage returns the message of a WAITING entry whose worker is not created for the given reason.
func CreationWaitMessage(reason string) string {
	return creationWaitPrefix + reason
}

// IsCreationWaitMessage reports whether the message came from CreationWaitMessage.
func IsCreationWaitMessage(message string) bool {
	return strings.HasPrefix(message, creationWaitPrefix)
}

// TargetPropertyErrorMessage describes a decode failure without quoting values from the stored properties: only a JSON
// type mismatch names its property; every other failure, a number out of range included, gets a generic text.
func TargetPropertyErrorMessage(err error) string {
	var mismatch *json.UnmarshalTypeError
	if !errors.As(err, &mismatch) || mismatch.Field == "" {
		return "invalid JSON or property value"
	}

	switch mismatch.Value {
	case "array", "bool", "number", "object", "string":
		return mismatch.Error()
	}

	return "invalid JSON or property value"
}

// FarFromWindow reports whether the window has not begun at now and starts later than FinalOnlyCreateLead after now.
func FarFromWindow(window Window, now time.Time) bool {
	return !window.Start.IsZero() && window.Start.After(now.Add(FinalOnlyCreateLead))
}

// forecastHost is one ESXi host of a source. A prospective charge with no recent host has an empty host and counts on
// no host.
type forecastHost struct {
	source string
	host   string
}

// forecastCharge is what the worker of one queue entry holds, or will hold, in each dimension of the forecast.
type forecastCharge struct {
	source string
	target string
	batch  string

	// command is the disk command that the worker is predicted to get: IMPORT_DISKS (a background copy, which counts
	// on the batch sync_limit) or FINALIZE_IMPORT (a final import, which does not).
	command api.WorkerCommandType

	host       forecastHost
	hostCost   int
	hostMemory int64
}

// CreationForecast is an advisory count of the import places that are taken or promised: the copies that run, the
// workers that wait for their first import admission, the workers after their first copy that the dispatch is
// predicted to give a disk copy now, and the workers that the current creation pass adds. It decides only whether a
// new worker is created. The worker command dispatch stays the only admission of a disk copy.
type CreationForecast struct {
	// asOf is the one time at which the forecast judges whether an ESXi host read is still recent.
	asOf time.Time

	instances map[uuid.UUID]Instance
	windows   forecastWindows

	sources    map[string]api.VMwareProperties
	targets    map[string]api.IncusProperties
	syncLimits map[string]int

	// unreadableTargets holds the targets whose stored properties do not decode (#493).
	unreadableTargets map[string]bool

	sourceCopies map[string]int
	targetCopies map[string]int
	batchCopies  map[string]int
	hostSessions map[forecastHost]int

	// floatingSessions holds, per source, the sessions of running copies with no host at all. They count on every host
	// of their source.
	floatingSessions map[string]int

	// maxHostCost is the largest session cost of one queued VM per source with a valid disk policy, also with a stale
	// host or a cost above the limit: the unit of worker_lookahead in the host session dimension.
	maxHostCost map[string]int

	// hostMemory, floatingMemory and maxHostMemory are the same counts in the host memory dimension, in bytes.
	hostMemory     map[forecastHost]int64
	floatingMemory map[string]int64
	maxHostMemory  map[string]int64

	// repeats counts only the predicted disk copies of idle workers that already copied once.
	repeats   map[forecastHost]CopyCost
	noRefresh map[forecastHost]bool

	// copying holds the instances whose disk copy runs (#248).
	copying map[uuid.UUID]bool

	// runningSessions and runningMemory are the host usage of the copies that run, without the floating copies: the
	// dispatch decides a repeated pass from them (#248).
	runningSessions map[forecastHost]int
	runningMemory   map[forecastHost]int64
}

// NewCreationForecast builds the forecast from the stored queue state. It is called inside the transaction that admits
// the creations of one pass.
func (s queueService) NewCreationForecast(ctx context.Context) (*CreationForecast, error) {
	f := &CreationForecast{
		asOf:             time.Now().UTC(),
		sources:          map[string]api.VMwareProperties{},
		targets:          map[string]api.IncusProperties{},
		syncLimits:       map[string]int{},
		sourceCopies:     map[string]int{},
		targetCopies:     map[string]int{},
		batchCopies:      map[string]int{},
		hostSessions:     map[forecastHost]int{},
		floatingSessions: map[string]int{},
		maxHostCost:      map[string]int{},
		hostMemory:       map[forecastHost]int64{},
		floatingMemory:   map[string]int64{},
		maxHostMemory:    map[string]int64{},
		repeats:          map[forecastHost]CopyCost{},
		noRefresh:        map[forecastHost]bool{},
		copying:          map[uuid.UUID]bool{},
	}

	f.unreadableTargets = map[string]bool{}

	// The sources whose login is refused: their workers wait for no copy (#466).
	refused := map[string]bool{}
	err := transaction.Do(ctx, func(ctx context.Context) error {
		sources, err := s.source.GetAll(ctx, api.SOURCETYPE_VMWARE)
		if err != nil {
			return fmt.Errorf("Failed to get the sources: %w", err)
		}

		for _, source := range sources {
			var props api.VMwareProperties
			err = json.Unmarshal(source.Properties, &props)
			if err != nil {
				return fmt.Errorf("Failed to get source %q properties: %w", source.Name, err)
			}

			f.sources[source.Name] = props
			refused[source.Name] = s.workerLoginRefused(source)
		}

		targets, err := s.target.GetAll(ctx)
		if err != nil {
			return fmt.Errorf("Failed to get the targets: %w", err)
		}

		for _, target := range targets {
			// A target whose stored properties do not decode holds only its own creations: the admission gives its
			// candidates a wait with the reason, and its workers hold no place below (#493).
			var props api.IncusProperties
			err = json.Unmarshal(target.Properties, &props)
			if err != nil {
				slog.Warn("Skipping a target whose properties cannot be read", slog.String("target", target.Name), slog.String("error", TargetPropertyErrorMessage(err)))
				f.unreadableTargets[target.Name] = true
				continue
			}

			f.targets[target.Name] = props
		}

		batches, err := s.batch.GetAll(ctx)
		if err != nil {
			return fmt.Errorf("Failed to get the batches: %w", err)
		}

		f.windows = forecastWindows{service: s, byName: make(map[string]*forecastWindowInputs, len(batches)), matches: map[forecastMatch]forecastMatchResult{}}
		for _, batch := range batches {
			f.syncLimits[batch.Name] = batch.Defaults.SyncLimit
			f.windows.byName[batch.Name] = &forecastWindowInputs{
				batch:     batch,
				inUse:     map[string]int{},
				entries:   make(QueueEntries, 1),
				instances: make(Instances, 1),
				projected: map[int64]Window{},
			}
		}

		entries, err := s.repo.GetAllByState(ctx, api.MIGRATIONSTATUS_BLOCKED, api.MIGRATIONSTATUS_WAITING, api.MIGRATIONSTATUS_CREATING, api.MIGRATIONSTATUS_IDLE, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, api.MIGRATIONSTATUS_FINAL_IMPORT)
		if err != nil {
			return fmt.Errorf("Failed to get the queue entries for the creation forecast: %w", err)
		}

		if len(entries) == 0 {
			return nil
		}

		instances, err := s.instance.GetAllQueued(ctx, entries)
		if err != nil {
			return fmt.Errorf("Failed to get the instances for the creation forecast: %w", err)
		}

		f.instances = make(map[uuid.UUID]Instance, len(instances))
		for _, inst := range instances {
			f.instances[inst.UUID] = inst
		}

		// The copies that run count first, so that a worker after its first copy is judged against all of them whatever
		// the order of the entries.
		for _, e := range entries {
			if e.MigrationStatus == api.MIGRATIONSTATUS_BACKGROUND_IMPORT || e.MigrationStatus == api.MIGRATIONSTATUS_FINAL_IMPORT {
				inst, ok := f.instances[e.InstanceUUID]
				f.addRunning(e, inst, ok)
				f.copying[e.InstanceUUID] = true
			}
		}

		f.runningSessions = maps.Clone(f.hostSessions)
		f.runningMemory = maps.Clone(f.hostMemory)

		// Earlier queue IDs take window and constraint places first. Defer their disk charges so that
		// every warm worker sees the same running copies.
		slices.SortFunc(entries, func(a, b QueueEntry) int { return cmp.Compare(a.ID, b.ID) })
		var pending []forecastCharge
		for _, e := range entries {
			inst, ok := f.instances[e.InstanceUUID]
			if !ok {
				continue
			}

			charge, err := f.price(e, inst)
			if err == nil {
				f.maxHostCost[inst.Source] = max(f.maxHostCost[inst.Source], charge.hostCost)
				f.maxHostMemory[inst.Source] = max(f.maxHostMemory[inst.Source], charge.hostMemory)
			}

			b := f.windows.byName[e.BatchName]
			if b == nil || b.batch.ResetSince.Valid {
				continue
			}

			// The worker of a source that refused the login gets no command from the poll, also no conversion (#466): it is
			// not projected. A window that it still holds counts for its constraint through the loaded IDLE peers (#515).
			if refused[inst.Source] {
				continue
			}

			// An idle worker cannot get a new command if its poll cannot read the target properties (#493).
			if f.unreadableTargets[e.Placement.TargetName] {
				continue
			}

			// Conversion can proceed after a batch stops and needs no disk admission.
			if e.ImportStage == IMPORTSTAGE_COMPLETE {
				if e.MigrationStatus == api.MIGRATIONSTATUS_IDLE {
					window, _ := f.windows.warmWindow(ctx, e, inst)
					if window != nil {
						b.project(e, inst, *window, api.MIGRATIONSTATUS_POST_IMPORT)
					}
				}

				continue
			}

			if err != nil || !f.canHold(charge) || b.batch.Status != api.BATCHSTATUS_RUNNING {
				continue
			}

			var window *Window
			switch {
			case e.MigrationStatus == api.MIGRATIONSTATUS_CREATING || (e.MigrationStatus == api.MIGRATIONSTATUS_IDLE && e.ImportStage == IMPORTSTAGE_BACKGROUND):
				charge.command = firstCommand(inst)
				if charge.command == api.WORKERCOMMAND_FINALIZE_IMPORT {
					var hold bool
					window, hold = f.windows.firstFinalDue(ctx, e, inst, f.asOf)
					if !hold {
						continue
					}
				}

			case e.MigrationStatus == api.MIGRATIONSTATUS_IDLE && e.ImportStage == IMPORTSTAGE_FINAL:
				if !f.fitsRunning(charge) {
					continue
				}

				var configured bool
				window, configured = f.windows.warmWindow(ctx, e, inst)
				if window == nil {
					continue
				}

				charge.command = topupOrFinal(e, inst, b.batch.Config, configured)
				if charge.command == api.WORKERCOMMAND_FINALIZE_IMPORT {
					charge.command, err = s.forecastGuardedFinal(ctx, e, inst, b.batch)
					if err != nil {
						slog.Warn("Failed to check final import cursors", slog.Int64("entry", e.ID), slog.Any("error", err))
						continue
					}
				}

				if charge.command == api.WORKERCOMMAND_IDLE || (charge.command == api.WORKERCOMMAND_IMPORT_DISKS &&
					exceedsForecast(f.batchCopies[charge.batch], 1, f.syncLimits[charge.batch], 0, 1)) {
					continue
				}

			default:
				continue
			}

			// A worker under a recovery claim gets no command until its recovery ends: it keeps its disk promise, but
			// takes no window or constraint place.
			if window != nil && charge.command == api.WORKERCOMMAND_FINALIZE_IMPORT && !e.WorkerRecoverySince.Valid {
				b.project(e, inst, *window, api.MIGRATIONSTATUS_FINAL_IMPORT)
			}

			if e.MigrationStatus == api.MIGRATIONSTATUS_IDLE && charge.host.host != "" && RankClassOf(charge.command, e) == RankRepeatedPass {
				usage := f.repeats[charge.host]
				usage.Sessions += charge.hostCost
				usage.MemoryBytes += charge.hostMemory
				f.repeats[charge.host] = usage
			}

			pending = append(pending, charge)
		}

		for _, charge := range pending {
			f.add(charge)
		}

		return nil
	})
	if err != nil {
		return nil, err
	}

	return f, nil
}

// ApplyCreationHolds discounts predicted repeats once, after all checks against running copies.
// The snapshot has at most one need per bucket. Later reservations count in full.
//
// Once per held source/host bucket, the predicted repeats of idle workers count only up to the capacity that the running
// copies, the floating copies included, and the need of the head leave: the dispatch keeps the need of the best-ranked
// waiter or hold of the bucket from the repeated passes (WaiterTable.Admit, snapshot.HeadNeeds). The excess cannot
// start alongside the current running copies and head. Sessions and memory apart; every other charge, and the reservations of this
// pass, count in full.
func (f *CreationForecast) ApplyCreationHolds(snapshot CreationHoldSnapshot) {
	if !snapshot.Enabled || f.repeats == nil {
		return
	}

	for _, hold := range snapshot.Holds {
		// A VM that started its copy after the snapshot no longer has a hold: its poll removed it, and its copy counts as
		// running.
		if f.copying[hold.Entry] {
			continue
		}

		for bucket, need := range hold.Need {
			host := forecastHost{source: bucket.Scope, host: bucket.Host}
			usage := f.repeats[host]
			if need <= 0 {
				continue
			}

			// An idle host can still be full in the forecast because another
			// promise and a partial repeat consume the available capacity.
			// Let the existing hold age if creation still cannot use it.
			if f.runningSessions[host] == 0 && f.floatingSessions[host.source] == 0 &&
				f.runningMemory[host] == 0 && f.floatingMemory[host.source] == 0 &&
				f.hostSessions[host] > usage.Sessions {
				f.noRefresh[host] = true
			}

			// A head that started its copy after the snapshot no longer reserves, and the next head is not known: this pass
			// discounts nothing in the bucket. The next snapshot is current again.
			if f.copying[snapshot.HeadEntries[bucket]] {
				continue
			}

			head, found := snapshot.HeadNeeds[bucket]
			if !found {
				head = need
			}

			props := f.sources[host.source]
			switch bucket.Kind {
			case BucketHostSessions:
				limit, limited := props.GetHostSessionLimit()
				if limited {
					running := f.runningSessions[host] + f.floatingSessions[host.source]
					f.hostSessions[host] -= blockedRepeats(running, usage.Sessions, limit, head)
				}

			case BucketHostMemory:
				budget, budgeted := props.GetHostNFCMemoryLimitBytes()
				if budgeted {
					running := f.runningMemory[host] + f.floatingMemory[host.source]
					f.hostMemory[host] -= blockedRepeats(running, usage.MemoryBytes, budget, int64(head)*1024)
				}
			}
		}
	}

	f.repeats = nil
}

// blockedRepeats returns the part of the predicted repeats on a host that exceeds the room at the snapshot: the repeated
// passes can take only the capacity that the running copies and the need of the head leave.
func blockedRepeats[T int | int64](running, repeats, limit, head T) T {
	room := max(0, limit-running-head)
	return max(0, repeats-room)
}

// price returns what a disk copy of the entry holds, without its command, or the error of a disk policy that is not
// valid for the queued library of the entry (also on a source without a host limit). The host is set only when it was
// read within SourceHostMaxAge of the forecast time, as for the dispatch of a disk copy.
func (f *CreationForecast) price(entry QueueEntry, instance Instance) (forecastCharge, error) {
	profile, err := SelectVMCopyProfile(f.sources[instance.Source], entry.DiskLibrary, instance)
	if err != nil {
		return forecastCharge{}, err
	}

	cost := CopyCostOf(instance, profile, entry.DiskLibrary)
	charge := forecastCharge{
		source:     instance.Source,
		target:     entry.Placement.TargetName,
		batch:      entry.BatchName,
		hostCost:   max(1, cost.Sessions),
		hostMemory: max(1, cost.MemoryBytes),
	}

	if entry.SourceHost != "" && f.asOf.Sub(entry.SourceHostReadAt) <= SourceHostMaxAge {
		charge.host = forecastHost{source: instance.Source, host: entry.SourceHost}
	}

	return charge, nil
}

// canHold excludes promises that cannot start even on an otherwise empty host.
func (f *CreationForecast) canHold(charge forecastCharge) bool {
	props := f.sources[charge.source]
	limit, limited := props.GetHostSessionLimit()
	budget, budgeted := props.GetHostNFCMemoryLimitBytes()
	return (!props.HostAdmissionLimited() || charge.host.host != "") &&
		(!limited || charge.hostCost <= limit) && (!budgeted || charge.hostMemory <= budget)
}

// fitsRunning reports whether a worker after its first copy has a free source, target and host place among the copies
// that run, with no lookahead, before its window is resolved. Only a background copy also needs a free batch place.
func (f *CreationForecast) fitsRunning(charge forecastCharge) bool {
	props := f.sources[charge.source]
	if exceedsForecast(f.sourceCopies[charge.source], 1, props.ImportLimit, 0, 1) ||
		exceedsForecast(f.targetCopies[charge.target], 1, f.targets[charge.target].ImportLimit, 0, 1) {
		return false
	}

	limit, limited := props.GetHostSessionLimit()
	used := f.hostSessions[charge.host] + f.floatingSessions[charge.source]
	if limited && exceedsForecast(used, charge.hostCost, limit, 0, 1) {
		return false
	}

	budget, budgeted := props.GetHostNFCMemoryLimitBytes()
	usedMemory := f.hostMemory[charge.host] + f.floatingMemory[charge.source]
	return !budgeted || !exceedsForecast(usedMemory, charge.hostMemory, budget, 0, 1)
}

// firstCommand returns the command of the first disk copy of a VM: a background copy when the VM supports background
// import, else its final import.
func firstCommand(instance Instance) api.WorkerCommandType {
	if instance.Properties.SupportsBackgroundImport() {
		return api.WORKERCOMMAND_IMPORT_DISKS
	}

	return api.WORKERCOMMAND_FINALIZE_IMPORT
}

// warmResolveBudget bounds the constraint evaluations for warm finals and conversions in one transaction.
const warmResolveBudget = 2048

// forecastWindows shares resolver inputs and read errors across one serial creation pass.
type forecastWindows struct {
	service queueService
	byName  map[string]*forecastWindowInputs
	loaded  bool
	loadErr error
	spent   int

	// matches keeps whether an instance of this forecast matches a constraint expression: getNextWindow evaluates the
	// same instances for every resolution of a batch, and each evaluation compiles the expression.
	matches map[forecastMatch]forecastMatchResult
}

// forecastMatch is an instance and a constraint expression.
type forecastMatch struct {
	instance   uuid.UUID
	expression string
}

// forecastMatchResult is the result of Instance.MatchesCriteria.
type forecastMatchResult struct {
	match bool
	err   error
}

// match is the constraint matcher of the forecast's resolutions. The instances of one forecast are the snapshot of
// its transaction and do not change, so each instance and expression is evaluated once; an error stays an error.
func (w *forecastWindows) match(inst Instance, expression string) (bool, error) {
	key := forecastMatch{instance: inst.UUID, expression: expression}
	result, ok := w.matches[key]
	if !ok {
		result.match, result.err = inst.MatchesCriteria(expression, false)
		w.matches[key] = result
	}

	return result.match, result.err
}

// Slot zero in both slices is the current lookup. The remaining rows are constraint peers.
type forecastWindowInputs struct {
	batch     Batch
	windows   Windows
	inUse     map[string]int
	entries   QueueEntries
	idleIndex map[uuid.UUID]int
	instances Instances
	projected map[int64]Window
	ready     bool
	lookupErr error
}

// load counts all assignments and leaves window expiry to getNextWindow.
func (w *forecastWindows) load(ctx context.Context) error {
	if w.loaded {
		return w.loadErr
	}

	w.loaded = true
	entries, err := w.service.repo.GetAll(ctx)
	if err != nil {
		w.loadErr = fmt.Errorf("Failed to get all queue entries: %w", err)
		return w.loadErr
	}

	for _, e := range entries {
		b := w.byName[e.BatchName]
		if b == nil {
			continue
		}

		name := e.GetWindowName()
		if name != nil {
			b.inUse[*name]++
		}

		if len(b.batch.Constraints) > 0 {
			switch e.MigrationStatus {
			case api.MIGRATIONSTATUS_IDLE:
				if name == nil || *name == "" {
					continue
				}

				if b.idleIndex == nil {
					b.idleIndex = make(map[uuid.UUID]int)
				}

				b.idleIndex[e.InstanceUUID] = len(b.entries)
				b.entries = append(b.entries, e)
			case api.MIGRATIONSTATUS_FINAL_IMPORT, api.MIGRATIONSTATUS_POST_IMPORT, api.MIGRATIONSTATUS_WORKER_DONE:
				b.entries = append(b.entries, e)
			}
		}
	}

	return nil
}

// prepare reads the windows and persisted peer instances once, using the caller's transaction.
func (w *forecastWindows) prepare(ctx context.Context, name string) (*forecastWindowInputs, error) {
	b := w.byName[name]
	if b == nil {
		return nil, fmt.Errorf("Failed to find batch %q in the creation forecast", name)
	}

	err := w.load(ctx)
	if err != nil {
		return nil, err
	}

	if !b.ready {
		b.ready = true
		b.windows, b.lookupErr = w.service.window.GetAllByBatch(ctx, name)
		if b.lookupErr == nil && len(b.entries) > 1 {
			// Only entries use idleIndex. The instances can arrive in a different order.
			var peers Instances
			peers, b.lookupErr = w.service.instance.GetAllQueued(ctx, b.entries[1:])
			b.instances = append(b.instances, peers...)
		}
	}

	return b, b.lookupErr
}

func (w *forecastWindows) resolve(ctx context.Context, entry QueueEntry, inst Instance) (*Window, bool, error) {
	b, err := w.prepare(ctx, entry.BatchName)
	if err != nil {
		return nil, false, err
	}

	window, ok := b.projected[entry.ID]
	if ok {
		return &window, len(b.windows) > 0, nil
	}

	// Dispatch sees the requesting worker as idle even when creation is still pending.
	entry.MigrationStatus = api.MIGRATIONSTATUS_IDLE
	b.entries[0], b.instances[0] = entry, inst
	view := w.service
	view.repo = forecastWindowQueue{QueueRepo: view.repo, inputs: b}
	view.instance = forecastWindowInstances{InstanceService: view.instance, inputs: b}
	view.batch = forecastWindowBatch{BatchService: view.batch, batch: b.batch}
	view.window = forecastWindowList{WindowService: view.window, windows: b.windows}
	view.windowMatch = w.match
	return view.getNextWindow(ctx, entry)
}

// project keeps the identity of each peer so that overlapping expressions can count it independently.
func (b *forecastWindowInputs) project(entry QueueEntry, inst Instance, window Window, status api.MigrationStatusType) {
	_, ok := b.projected[entry.ID]
	if ok {
		return
	}

	b.projected[entry.ID] = window
	stored := entry.GetWindowName()
	if window.Name != "" && (stored == nil || *stored != window.Name) {
		b.inUse[window.Name]++
	}

	if len(b.batch.Constraints) > 0 {
		i := b.idleIndex[entry.InstanceUUID]
		if i > 0 {
			b.entries[i].MigrationStatus = status
			return
		}

		entry.MigrationStatus = status
		b.entries = append(b.entries, entry)
		b.instances = append(b.instances, inst)
	}
}

type forecastWindowQueue struct {
	QueueRepo
	inputs *forecastWindowInputs
}

func (r forecastWindowQueue) GetAllByBatchAndState(context.Context, string, ...api.MigrationStatusType) (QueueEntries, error) {
	return r.inputs.entries, nil
}

func (r forecastWindowQueue) windowsInUse(string) map[string]int {
	return r.inputs.inUse
}

type forecastWindowInstances struct {
	InstanceService
	inputs *forecastWindowInputs
}

func (s forecastWindowInstances) GetAllQueued(context.Context, QueueEntries) (Instances, error) {
	return s.inputs.instances, nil
}

type forecastWindowBatch struct {
	BatchService
	batch Batch
}

func (s forecastWindowBatch) GetByName(_ context.Context, _ string) (*Batch, error) {
	batch := s.batch
	// getNextWindow reverses the constraints in place.
	batch.Constraints = slices.Clone(batch.Constraints)
	return &batch, nil
}

type forecastWindowList struct {
	WindowService
	windows Windows
}

func (s forecastWindowList) GetAllByBatch(_ context.Context, _ string) (Windows, error) {
	return s.windows, nil
}

// firstFinalDue keeps only the disk promise when an unexpected error prevents window selection.
func (w *forecastWindows) firstFinalDue(ctx context.Context, entry QueueEntry, inst Instance, now time.Time) (*Window, bool) {
	window, _, err := w.resolve(ctx, entry, inst)
	if incusAPI.StatusErrorCheck(err, http.StatusNotFound) {
		return nil, false
	}

	if err != nil {
		slog.Warn("Failed to get the migration window of a worker that waits for its first import", slog.String("instance", entry.InstanceUUID.String()), slog.Any("error", err))
		return nil, true
	}

	if FarFromWindow(*window, now) {
		return nil, false
	}

	return window, true
}

// warmWindow pays for constraint selection and the match count, including the current worker.
// The peer population grows as earlier workers take places.
func (w *forecastWindows) warmWindow(ctx context.Context, entry QueueEntry, inst Instance) (*Window, bool) {
	if entry.WorkerRecoverySince.Valid {
		return nil, false
	}

	b := w.byName[entry.BatchName]
	if len(b.batch.Constraints) > 0 && w.load(ctx) == nil {
		cost := len(b.batch.Constraints) + len(b.entries)
		if cost > warmResolveBudget-w.spent {
			return nil, false
		}

		_, err := w.prepare(ctx, entry.BatchName)
		if err == nil {
			w.spent += cost
		}
	}

	window, configured, err := w.resolve(ctx, entry, inst)
	if err != nil {
		if !incusAPI.StatusErrorCheck(err, http.StatusNotFound) {
			slog.Warn("Failed to get the migration window of a warm worker", slog.String("instance", entry.InstanceUUID.String()), slog.Any("error", err))
		}

		return nil, false
	}

	if !window.Begun() {
		return nil, false
	}

	return window, configured
}

// idleFinalCommand predicts the disk command that a worker after its first copy (IDLE/FINAL) gets from the dispatch: a
// bounded top-up (IMPORT_DISKS) or its final import (FINALIZE_IMPORT) once its window has begun, else IDLE. It
// composes the conditions of BeginWorkerPoll until both share one predicate (#273, after #144 PR5);
// TestCreationForecast_Dispatch keeps the two in step. Interval resyncs before the window are not predicted yet.
// This method resolves the window from the stored queue state. The creation forecast uses warmWindow.
func (s queueService) idleFinalCommand(ctx context.Context, entry QueueEntry, instance Instance, config api.BatchConfig) api.WorkerCommandType {
	window, configured, err := s.getNextWindow(ctx, entry)
	if err != nil {
		if !incusAPI.StatusErrorCheck(err, http.StatusNotFound) {
			slog.Warn("Failed to get the migration window of a warm worker", slog.String("instance", entry.InstanceUUID.String()), slog.Any("error", err))
		}

		return api.WORKERCOMMAND_IDLE
	}

	if !window.Begun() {
		return api.WORKERCOMMAND_IDLE
	}

	return topupOrFinal(entry, instance, config, configured)
}

// topupOrFinal predicts the bounded top-up or final import once the window has begun.
func topupOrFinal(entry QueueEntry, instance Instance, config api.BatchConfig, configured bool) api.WorkerCommandType {
	bounded := !configured && config.PrecutoverTopup == api.PRECUTOVERTOPUP_BOUNDED &&
		instance.Properties.SupportsBackgroundImport() && entry.BackgroundPasses >= 1
	if bounded && entry.topupOutcome(config) == "" {
		return api.WORKERCOMMAND_IMPORT_DISKS
	}

	return api.WORKERCOMMAND_FINALIZE_IMPORT
}

// previewCursors models the invalidation at the next poll without changing the stored generation or disks.
type previewCursors struct {
	CursorRepo
}

func (previewCursors) Complete(context.Context, int64, string) (map[string]string, error) {
	return nil, nil
}

// forecastGuardedFinal predicts a diversion or refusal without consuming the worker's allowance.
func (s queueService) forecastGuardedFinal(ctx context.Context, entry QueueEntry, inst Instance, batch Batch) (api.WorkerCommandType, error) {
	if !finalizeGuarded(entry, batch) {
		return api.WORKERCOMMAND_FINALIZE_IMPORT, nil
	}

	cursor, err := s.cursors.Get(ctx, entry.ID)
	if err != nil {
		return api.WORKERCOMMAND_IDLE, err
	}

	if cursor.Generation == "" {
		return api.WORKERCOMMAND_FINALIZE_IMPORT, nil
	}

	guard := s
	if cursor.Preview {
		guard.cursors = previewCursors{s.cursors}
	}

	missing, err := guard.missingFinalCursor(ctx, entry.ID, cursor.Generation, inst)
	if err != nil {
		return api.WORKERCOMMAND_IDLE, err
	}

	if missing == "" {
		return api.WORKERCOMMAND_FINALIZE_IMPORT, nil
	}

	if !entry.FinalGuardDiverted && inst.Properties.SupportsBackgroundImport() {
		return api.WORKERCOMMAND_IMPORT_DISKS, nil
	}

	return api.WORKERCOMMAND_IDLE, nil
}

// add counts a worker that waits for a disk copy.
func (f *CreationForecast) add(charge forecastCharge) {
	f.sourceCopies[charge.source]++
	f.targetCopies[charge.target]++
	if charge.command == api.WORKERCOMMAND_IMPORT_DISKS {
		f.batchCopies[charge.batch]++
	}

	if charge.host.host != "" {
		f.hostSessions[charge.host] += charge.hostCost
		f.hostMemory[charge.host] += charge.hostMemory
	}
}

// addRunning counts a running copy as the dispatch counts it.
func (f *CreationForecast) addRunning(entry QueueEntry, instance Instance, haveInstance bool) {
	f.targetCopies[entry.Placement.TargetName]++
	if entry.MigrationStatus == api.MIGRATIONSTATUS_BACKGROUND_IMPORT {
		f.batchCopies[entry.BatchName]++
	}

	// The source and the host of a copy are known only from its instance.
	if !haveInstance {
		return
	}

	f.sourceCopies[instance.Source]++

	host, sessions := runningHostCharge(entry, instance)
	memory := runningHostMemory(entry, instance, sessions, f.sources[instance.Source])
	if host == "" {
		f.floatingSessions[instance.Source] += sessions
		f.floatingMemory[instance.Source] += memory
		return
	}

	f.hostSessions[forecastHost{source: instance.Source, host: host}] += sessions
	f.hostMemory[forecastHost{source: instance.Source, host: host}] += memory
}

// CreationWindowDecision describes the selection at one point in this pass.
type CreationWindowDecision struct {
	Window     *Window
	Configured bool
	Near       bool
	Wait       string

	peers int
}

// Rank uses the first disk command and the window already selected for creation.
func (d CreationWindowDecision) Rank(entry QueueEntry, instance Instance) RankKey {
	var window Window
	if d.Window != nil {
		window = *d.Window
	}

	return NewRankKey(RankClassOf(firstCommand(instance), entry), entry, instance, window)
}

// CandidateInstance returns the instance read with the queue in this transaction.
func (f *CreationForecast) CandidateInstance(entry QueueEntry) (Instance, error) {
	inst, ok := f.instances[entry.InstanceUUID]
	if !ok {
		return Instance{}, fmt.Errorf("Failed to find instance %q for queue entry %d in the creation forecast", entry.InstanceUUID, entry.ID)
	}

	return inst, nil
}

// CandidateWindow resolves a first final import without taking a place.
func (f *CreationForecast) CandidateWindow(ctx context.Context, entry QueueEntry) (CreationWindowDecision, error) {
	inst, err := f.CandidateInstance(entry)
	if err != nil {
		return CreationWindowDecision{}, err
	}

	window, configured, err := f.windows.resolve(ctx, entry, inst)
	d := CreationWindowDecision{Window: window, Configured: configured}
	if err != nil {
		if !incusAPI.StatusErrorCheck(err, http.StatusNotFound) {
			return d, err
		}

		if errors.Is(err, ErrConstraintEvaluation) {
			d.Wait = CreationWaitMessage(err.Error())
		} else if configured {
			d.Wait = CreationWaitMessage("no migration window is available")
		} else {
			d.Wait = CreationWaitMessage("a batch constraint has reached its maximum number of concurrent instances")
		}

		return d, nil
	}

	d.peers = len(f.windows.byName[entry.BatchName].entries) - 1
	if FarFromWindow(*window, f.asOf) {
		d.Wait = CreationWaitMessage(fmt.Sprintf("the migration window starts at %s", window.Start.UTC().Format(time.RFC3339)))
	} else {
		d.Near = window.Start.After(f.asOf)
	}

	return d, nil
}

// WindowChanged reports whether new occupancy can affect a successful selection.
// Dispatch reuses a live assignment even when the window or constraint is full.
func (f *CreationForecast) WindowChanged(entry QueueEntry, previous CreationWindowDecision) bool {
	window := previous.Window
	if window == nil {
		return false
	}

	stored := entry.GetWindowName()
	if stored != nil && *stored == window.Name && !window.Ended() {
		return false
	}

	b := f.windows.byName[entry.BatchName]
	return (window.Name != "" && window.Config.Capacity > 0 && b.inUse[window.Name] >= window.Config.Capacity) ||
		(len(b.batch.Constraints) > 0 && previous.peers != len(b.entries)-1)
}

// ReserveWindow projects a final import only after the creation has acquired its owner.
func (f *CreationForecast) ReserveWindow(entry QueueEntry, decision CreationWindowDecision) {
	if decision.Window == nil || decision.Wait != "" || entry.ImportStage == IMPORTSTAGE_COMPLETE {
		return
	}

	b := f.windows.byName[entry.BatchName]
	inst, ok := f.instances[entry.InstanceUUID]
	if b != nil && ok {
		b.project(entry, inst, *decision.Window, api.MIGRATIONSTATUS_FINAL_IMPORT)
	}
}

// Limited reports whether an import limit or host budget applies to this worker.
func (f *CreationForecast) Limited(entry QueueEntry, instance Instance) bool {
	if f.sources[instance.Source].HostAdmissionLimited() || f.sources[instance.Source].ImportLimit > 0 || f.targets[entry.Placement.TargetName].ImportLimit > 0 {
		return true
	}

	return f.syncLimits[entry.BatchName] > 0 && instance.Properties.SupportsBackgroundImport()
}

// exceedsForecast reports whether used plus cost exceeds the limit plus lookahead spare units of size unit. It compares
// the spare units that are needed, so a large lookahead cannot overflow. T is int for counts and sessions, int64 for
// bytes of NFC memory.
func exceedsForecast[T int | int64](used, cost, limit T, lookahead int, unit T) bool {
	if limit <= 0 || used <= limit-cost {
		return false
	}

	return (used-(limit-cost)-1)/unit >= T(lookahead)
}

// Admit returns an empty string when a new worker of the entry fits in every dimension that applies to it: the copies
// that run, the workers that wait for a disk copy and the new worker stay within the limit plus the worker_lookahead
// of the target. Otherwise it returns the wait message of the first reason, in the order: a disk policy that is not
// valid for the queued library, source, target, batch, a copy larger than the host limit, an ESXi host that is not
// read recently, host. A worker after its last copy copies no disk and always fits.
func (f *CreationForecast) Admit(entry QueueEntry, instance Instance) string {
	return f.AdmitDetail(entry, instance).Wait
}

// CreationAdmission includes the host needs only when temporary host contention is the sole forecast refusal.
type CreationAdmission struct {
	Wait     string
	HostNeed map[Bucket]int
}

// AdmitDetail checks the same limits as Admit without reserving a place.
func (f *CreationForecast) AdmitDetail(entry QueueEntry, instance Instance) CreationAdmission {
	if entry.ImportStage == IMPORTSTAGE_COMPLETE {
		return CreationAdmission{}
	}

	charge, err := f.price(entry, instance)
	if err != nil {
		return CreationAdmission{Wait: CreationWaitMessage(fmt.Sprintf("the disk policy of source %q for queued library %q is invalid because %v. "+sourceChangeHint, instance.Source, entry.DiskLibrary, err))}
	}

	lookahead := f.targets[charge.target].WorkerLookahead

	limit := f.sources[charge.source].ImportLimit
	if exceedsForecast(f.sourceCopies[charge.source], 1, limit, lookahead, 1) {
		return CreationAdmission{Wait: CreationWaitMessage(fmt.Sprintf("source %q has no free import place (import_limit %d, worker_lookahead %d)", charge.source, limit, lookahead))}
	}

	limit = f.targets[charge.target].ImportLimit
	if exceedsForecast(f.targetCopies[charge.target], 1, limit, lookahead, 1) {
		return CreationAdmission{Wait: CreationWaitMessage(fmt.Sprintf("target %q has no free import place (import_limit %d, worker_lookahead %d)", charge.target, limit, lookahead))}
	}

	limit = f.syncLimits[charge.batch]
	if firstCommand(instance) == api.WORKERCOMMAND_IMPORT_DISKS && exceedsForecast(f.batchCopies[charge.batch], 1, limit, lookahead, 1) {
		return CreationAdmission{Wait: CreationWaitMessage(fmt.Sprintf("batch %q has no free background import place (sync_limit %d, worker_lookahead %d)", charge.batch, limit, lookahead))}
	}

	props := f.sources[charge.source]
	if !props.HostAdmissionLimited() {
		return CreationAdmission{}
	}

	limit, limited := props.GetHostSessionLimit()
	budget, budgeted := props.GetHostNFCMemoryLimitBytes()

	// A copy that exceeds a limit on its own never starts, so its worker is not created, whatever the lookahead.
	if limited && charge.hostCost > limit {
		return CreationAdmission{Wait: CreationWaitMessage(fmt.Sprintf("the disk copy needs %d NFC sessions, exceeding host_session_limit %d of source %q", charge.hostCost, limit, charge.source))}
	}

	if budgeted && charge.hostMemory > budget {
		return CreationAdmission{Wait: CreationWaitMessage(fmt.Sprintf("the disk copy needs %d KiB of NFC memory, exceeding host_nfc_memory_limit_mib %d of source %q", charge.hostMemory>>10, budget>>20, charge.source))}
	}

	if charge.host.host == "" {
		return CreationAdmission{Wait: CreationWaitMessage("the ESXi host of the VM has not been read recently from the source")}
	}

	// In each dimension, the lookahead is that many copies of the largest queued VM of the source.
	busy := func(message string) CreationAdmission {
		if f.noRefresh[charge.host] {
			return CreationAdmission{Wait: CreationWaitMessage(message)}
		}

		cost := CopyCost{Sessions: charge.hostCost, MemoryBytes: charge.hostMemory}
		return CreationAdmission{Wait: CreationWaitMessage(message), HostNeed: HostNeed(props, charge.source, charge.host.host, cost)}
	}

	used := f.hostSessions[charge.host] + f.floatingSessions[charge.source]
	if limited && exceedsForecast(used, charge.hostCost, limit, lookahead, max(f.maxHostCost[charge.source], charge.hostCost)) {
		return busy(fmt.Sprintf("ESXi host %q of source %q has no free NFC sessions (host_session_limit %d, worker_lookahead %d)", charge.host.host, charge.source, limit, lookahead))
	}

	usedMemory := f.hostMemory[charge.host] + f.floatingMemory[charge.source]
	if budgeted && exceedsForecast(usedMemory, charge.hostMemory, budget, lookahead, max(f.maxHostMemory[charge.source], charge.hostMemory)) {
		return busy(fmt.Sprintf("ESXi host %q of source %q has no free NFC memory (host_nfc_memory_limit_mib %d, worker_lookahead %d)", charge.host.host, charge.source, budget>>20, lookahead))
	}

	return CreationAdmission{}
}

// Reserve counts the new worker and returns the command whose disk places it reserved.
func (f *CreationForecast) Reserve(entry QueueEntry, instance Instance) api.WorkerCommandType {
	if entry.ImportStage == IMPORTSTAGE_COMPLETE {
		return api.WORKERCOMMAND_IDLE
	}

	charge, err := f.price(entry, instance)
	if err != nil || !f.canHold(charge) {
		return api.WORKERCOMMAND_IDLE
	}

	charge.command = firstCommand(instance)
	f.add(charge)
	return charge.command
}
