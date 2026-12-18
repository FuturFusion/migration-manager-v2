package api

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	incusAPI "github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/revert"
	incusTLS "github.com/lxc/incus/v7/shared/tls"

	"github.com/FuturFusion/migration-manager/internal/logger"
	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/queue"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/internal/stagelog"
	"github.com/FuturFusion/migration-manager/internal/target"
	"github.com/FuturFusion/migration-manager/internal/transaction"
	"github.com/FuturFusion/migration-manager/internal/util"
	"github.com/FuturFusion/migration-manager/shared/api"
	"github.com/FuturFusion/migration-manager/shared/api/event"
)

type Task string

const (
	SyncTask         Task = "sync"
	ImportTask       Task = "import"
	PostImportTask   Task = "post-import"
	ACMEUpdateTask   Task = "acme-update"
	CacheCleanupTask Task = "cache-cleanup"
	SourceHostTask   Task = "source-hosts"
)

// Message prefixes for blocks that aren't a migration.DisabledReason, which the stats API groups on.
const (
	blockedReasonArtifact   = "Artifact error"
	blockedReasonFilesystem = "Filesystem error"
	blockedReasonPlacement  = "Cannot place instance"
	blockedReasonPrivilege  = "Missing vCenter privilege"
	blockedReasonLogin      = "VMware source refused the login"
	blockedReasonUnknown    = "Unknown"
)

func (d *Daemon) runPeriodicTask(ctx context.Context, task Task, f func(context.Context) error, interval time.Duration) {
	go func() {
		for {
			if ctx.Err() != nil {
				return
			}

			// Don't run the sync task if it's disabled.
			if task != SyncTask || !d.config.Settings.DisableAutoSync {
				slog.Debug("Running periodic task", slog.Any("task", task))
				err := f(ctx)
				if err != nil {
					slog.Error("Failed to run periodic task", slog.String("task", string(task)), logger.Err(err))
				}
			}

			// Override the default duration for sync tasks.
			if task == SyncTask {
				interval = d.config.Settings.SyncInterval.Duration
			}

			now := time.Now().UTC()
			ctx, cancel := context.WithTimeout(ctx, interval)
			defer cancel()

			if task != SyncTask {
				<-ctx.Done()
				cancel()
				continue
			}

			// If this is a sync task, check every 1s in case the interval changed and restart the parent loop if the new interval has already passed.
			var done bool
			for !done {
				select {
				case <-ctx.Done():
					done = true
				default:
					if time.Now().UTC().After(now.Add(d.config.Settings.SyncInterval.Duration)) {
						done = true
						continue
					}

					time.Sleep(1 * time.Second)
				}
			}

			cancel()
		}
	}()
}

// reassessBlockedInstances unblocks or blocks the queued entries of running batches. It reads in a short transaction,
// verifies the background import support of each source with no transaction, and applies the results in a new
// transaction that reads the entries again. Call it outside any transaction: the source calls must not hold the only
// database connection.
func (d *Daemon) reassessBlockedInstances(ctx context.Context, refused *[]loginKey) (queue.BatchMigrationState, error) {
	if transaction.InTransaction(ctx) {
		return nil, fmt.Errorf("Blocked queue entries must be reassessed outside a transaction")
	}

	var state queue.BatchMigrationState
	err := transaction.Do(ctx, func(ctx context.Context) error {
		var err error
		state, err = d.queueHandler.GetMigrationState(ctx, api.BATCHSTATUS_RUNNING, api.MIGRATIONSTATUS_BLOCKED, api.MIGRATIONSTATUS_WAITING)
		if err != nil {
			return err
		}

		// An entry that another operation owns is not reassessed in this pass. The lookups do not wait: this transaction
		// holds the database.
		free := map[uuid.UUID]bool{}
		for id := range state.Queue() {
			if d.owners.Busy(id) == nil {
				free[id] = true
			}
		}

		keepEntries(state, free)
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("Failed to fetch blocked and waiting migration state: %w", err)
	}

	entries := state.Queue()
	if len(entries) == 0 {
		return nil, nil
	}

	slog.Info("Assessing queued instances for target import")

	instancesBySource := map[string]migration.Instances{}
	sourceByName := map[string]migration.Source{}
	for _, q := range entries {
		inst := state[q.BatchName].Instances[q.InstanceUUID]
		instancesBySource[inst.Source] = append(instancesBySource[inst.Source], inst)
		src, ok := state[q.BatchName].Sources[q.InstanceUUID]
		if ok {
			sourceByName[inst.Source] = src
		}
	}

	// Verify the background import support of each source with no transaction. A source that fails keeps its entries
	// as they are, for a later pass; the other sources go on.
	verifiedBySource := map[string]migration.Instances{}
	failedSources := map[string]bool{}
	for srcName, instances := range instancesBySource {
		src, ok := sourceByName[srcName]
		if !ok || src.Name != srcName {
			failedSources[srcName] = true
			continue
		}

		verifyImport := slices.ContainsFunc(instances, func(i migration.Instance) bool { return i.NeedsBackgroundImportVerification() })
		if !verifyImport || d.loginRefused(src) {
			continue
		}

		is, err := source.NewVMSource(src.ToAPI())
		if err != nil {
			slog.Error("Failed to parse the source for background import verification", slog.String("source", srcName), slog.Any("error", err))
			failedSources[srcName] = true
			continue
		}

		// Recheck the stored source after constructing the client.
		if !d.allowLogin(ctx, src) {
			continue
		}

		slog.Info("Verifying background import support", slog.String("source", srcName))
		timeoutCtx, cancel := context.WithTimeout(ctx, is.Timeout())

		err = is.Connect(timeoutCtx)
		if err != nil {
			cancel()
			// A refused login is recorded once, and stored after the reassessment; the entries of the source go through
			// the apply phase, which shows the refusal (#270).
			if source.LoginRefused(err) {
				key, fresh := d.publishLoginRefusal(src)
				if fresh {
					*refused = append(*refused, key)
				}

				continue
			}

			slog.Error("Failed to connect to the source for background import verification", slog.String("source", srcName), slog.Any("error", err))
			failedSources[srcName] = true
			continue
		}

		verifiedVMs, err := is.VerifyBackgroundImport(timeoutCtx, instances)
		cancel()
		disconnectSource(ctx, is, "a background import verification")
		if err != nil {
			slog.Error("Failed to verify VM background import support", slog.String("source", srcName), slog.Any("error", err))
			failedSources[srcName] = true
			continue
		}

		verifiedBySource[srcName] = verifiedVMs
	}

	// Apply the results in one transaction that reads the entries, instances and batches again.
	initial := state
	ready := map[uuid.UUID]bool{}
	err = transaction.Do(ctx, func(ctx context.Context) error {
		state, err = d.queueHandler.GetMigrationState(ctx, api.BATCHSTATUS_RUNNING, api.MIGRATIONSTATUS_BLOCKED, api.MIGRATIONSTATUS_WAITING)
		if err != nil {
			return fmt.Errorf("Failed to fetch blocked and waiting migration state: %w", err)
		}

		valid := map[uuid.UUID]bool{}
		for id, q := range entries {
			before := initial[q.BatchName]
			if d.owners.Busy(id) == nil && !failedSources[before.Instances[id].Source] && sameMigrationInputs(before, state[q.BatchName], q) {
				valid[id] = true
			}
		}

		keepEntries(state, valid)
		for srcName, verifiedVMs := range verifiedBySource {
			for _, inst := range verifiedVMs {
				q := entries[inst.UUID]
				current, ok := state[q.BatchName].Instances[inst.UUID]
				if !ok || current.Source != srcName {
					continue
				}

				disks := make([]string, 0, len(inst.Properties.Disks))
				for _, d := range inst.Properties.Disks {
					disks = append(disks, d.Name)
				}

				updated, err := d.instance.SetBackgroundImportVerified(ctx, inst.UUID, inst.Properties.BackgroundImport, disks)
				if err != nil {
					return fmt.Errorf("Failed to update instance %q background import support: %w", inst.Properties.Location, err)
				}

				state[q.BatchName].Instances[inst.UUID] = *updated
			}
		}

		artifacts, err := d.artifact.GetAll(ctx)
		if err != nil {
			return fmt.Errorf("Failed to fetch artifact records: %w", err)
		}

		for _, q := range state.Queue() {
			inst := state[q.BatchName].Instances[q.InstanceUUID]
			src, srcOK := state[q.BatchName].Sources[q.InstanceUUID]
			denial := d.privilegeDenial(q, inst, src, srcOK)

			var local string
			err := d.artifact.HasRequiredArtifactsForInstance(artifacts, inst, q.DiskLibrary)
			if err != nil {
				slog.Error("Blocking queue entries due to artifact error", slog.Any("error", err))
				local = fmt.Sprintf("%s: %v", blockedReasonArtifact, err.Error())
			} else {
				_, err = d.os.WorkerImageExists(inst.GetArchitecture())
				if err != nil {
					slog.Error("Blocking queue entries due to filesystem error", slog.Any("error", err))
					local = fmt.Sprintf("%s: %v", blockedReasonFilesystem, err.Error())
				}
			}

			reason := combineBlockReasons(denial, local)

			if srcOK && d.loginRefused(src) && !strings.HasPrefix(reason, blockedReasonLogin+":") {
				reason = combineBlockReasons(blockedLoginRefused, reason)
			}

			// Block all entries if we failed to validate the filesystem.
			if reason != "" {
				if q.MigrationStatus != api.MIGRATIONSTATUS_BLOCKED || q.MigrationStatusMessage != reason {
					slog.Warn("Instance has been blocked from migration", slog.String("location", inst.Properties.Location), slog.String("reason", reason))
					_, err := d.queue.UpdateStatusByUUID(ctx, q.InstanceUUID, api.MIGRATIONSTATUS_BLOCKED, reason, q.ImportStage, q.GetWindowName())
					if err != nil {
						return fmt.Errorf("Failed to unblock queue entry %q: %w", q.InstanceUUID, err)
					}
				}

				continue
			}

			// Otherwise check why the VM is blocked, and unblock it if needed.
			err = inst.DisabledReason(state[q.BatchName].Batch.Config.RestrictionOverrides)
			if err != nil {
				slog.Warn("Instance is blocked from migration", slog.String("location", inst.Properties.Location), slog.String("reason", err.Error()))
				if q.MigrationStatus != api.MIGRATIONSTATUS_BLOCKED || err.Error() != q.MigrationStatusMessage {
					_, err = d.queue.UpdateStatusByUUID(ctx, inst.UUID, api.MIGRATIONSTATUS_BLOCKED, err.Error(), q.ImportStage, q.GetWindowName())
					if err != nil {
						return fmt.Errorf("Failed to update queue entry block message for %q: %w", inst.Properties.Location, err)
					}
				}

				continue
			}

			// An incomplete verification waits even when restrictions are overridden, and the entry shows that wait (#417).
			// It replaces any earlier status, a login refusal that no longer applies included (#466).
			if inst.NeedsBackgroundImportVerification() {
				if q.MigrationStatus != api.MIGRATIONSTATUS_BLOCKED || q.MigrationStatusMessage != migration.VerificationWaitMessage {
					_, err = d.queue.UpdateStatusByUUID(ctx, inst.UUID, api.MIGRATIONSTATUS_BLOCKED, migration.VerificationWaitMessage, q.ImportStage, q.GetWindowName())
					if err != nil {
						return fmt.Errorf("Failed to update queue entry block message for %q: %w", inst.Properties.Location, err)
					}
				}

				continue
			}

			// If we passed every check, and the old status was Blocked, then unblock the queue entry.
			if q.MigrationStatus == api.MIGRATIONSTATUS_BLOCKED {
				slog.Warn("Instance is unblocked", slog.String("location", inst.Properties.Location))
				updated, err := d.queue.UpdateStatusByUUID(ctx, inst.UUID, api.MIGRATIONSTATUS_WAITING, "Instance has been unblocked", q.ImportStage, q.GetWindowName())
				if err != nil {
					return fmt.Errorf("Failed to unblock queue entry for %q: %w", inst.Properties.Location, err)
				}

				state[q.BatchName].QueueEntries[inst.UUID] = *updated
			}

			ready[inst.UUID] = true
		}

		return nil
	})
	if err != nil {
		return nil, err
	}

	keepEntries(state, ready)
	return state, nil
}

// Source host samples are independent of the inputs to the migration checks.
func sameQueueAttempt(old, current migration.QueueEntry) bool {
	old.SourceHost, old.SourceHostReadAt = current.SourceHost, current.SourceHostReadAt
	return reflect.DeepEqual(old, current)
}

func sameMigrationInputs(old, current queue.MigrationState, q migration.QueueEntry) bool {
	id := q.InstanceUUID
	now, ok := current.QueueEntries[id]
	return ok && sameQueueAttempt(q, now) && reflect.DeepEqual(old.Batch, current.Batch) &&
		reflect.DeepEqual(old.Windows, current.Windows) && reflect.DeepEqual(old.Instances[id], current.Instances[id]) &&
		reflect.DeepEqual(old.Sources[id], current.Sources[id]) && reflect.DeepEqual(old.Targets[id], current.Targets[id])
}

// workerImageError is a failure of the local worker image, not of a target: it concerns every entry of the batch.
type workerImageError struct {
	err error
}

func (e workerImageError) Error() string {
	return e.err.Error()
}

func (e workerImageError) Unwrap() error {
	return e.err
}

// keepEntries removes from state every queue entry that keep does not hold, and every batch that is left with none.
func keepEntries(state map[string]queue.MigrationState, keep map[uuid.UUID]bool) {
	for batchName, s := range state {
		for instUUID := range s.QueueEntries {
			if keep[instUUID] {
				continue
			}

			delete(s.QueueEntries, instUUID)
			delete(s.Instances, instUUID)
			delete(s.Sources, instUUID)
			delete(s.Targets, instUUID)
		}

		if len(s.QueueEntries) == 0 {
			delete(state, batchName)
		}
	}
}

// fetchTargetDetails connects to a target with its connection timeout, reads its details and disconnects. Call it with
// no transaction: it calls the target.
func fetchTargetDetails(ctx context.Context, t migration.Target) (*target.IncusDetails, error) {
	it, err := target.NewTarget(t.ToAPI())
	if err != nil {
		return nil, err
	}

	slog.Info("Fetching target details for placement determination", slog.String("target", it.GetName()))
	ctx, cancel := context.WithTimeout(ctx, it.Timeout())
	defer cancel()

	err = it.Connect(ctx)
	if err != nil {
		return nil, err
	}

	defer func() { _ = it.Disconnect(ctx) }()

	return it.GetDetails(ctx)
}

// workerLock synchronizes worker tasks with other API actions.
// Worker tasks should grab the read lock since they can be concurrent with each other,
// but user API actions should grab the write lock, making them exclusive with the full set of periodic tasks.
var workerLock sync.RWMutex

const (
	strandedRecoveredMessage = "Target instance creation was interrupted by a restart of the daemon; creating it again"
	strandedRefusedPrefix    = "Recovery of an interrupted target creation refused: "
	strandedRetryPrefix      = "Recovery of an interrupted target creation failed, retrying: "
)

// reconcileStrandedCreations runs under workerLock before admitting any new creations.
func (d *Daemon) reconcileStrandedCreations(ctx context.Context, cleanupInstances bool) error {
	d.strandedCreationsMu.Lock()
	defer d.strandedCreationsMu.Unlock()

	if len(d.strandedCreations) == 0 {
		return nil
	}

	ids := slices.SortedFunc(maps.Keys(d.strandedCreations), func(a, b uuid.UUID) int {
		return strings.Compare(a.String(), b.String())
	})
	for _, id := range ids {
		// A cancel can own an interrupted creation after releasing the global writer.
		if d.owners.Busy(id) != nil {
			continue
		}

		var q *migration.QueueEntry
		var inst *migration.Instance
		var tgt *migration.Target
		var owner target.Owner
		var ownerErr error
		err := transaction.Do(ctx, func(ctx context.Context) error {
			var err error
			q, err = d.queue.GetByInstanceUUID(ctx, id)
			if errors.Is(err, migration.ErrNotFound) {
				q = nil
				return nil
			}

			if err != nil {
				return err
			}

			b, err := d.batch.GetByName(ctx, q.BatchName)
			if err != nil {
				return err
			}

			if b.ResetSince.Valid {
				q = nil
				return nil
			}

			if q.MigrationStatus != api.MIGRATIONSTATUS_CREATING || !cleanupInstances {
				return nil
			}

			owner, ownerErr = target.OwnerOf(*q)
			if ownerErr != nil {
				return nil
			}

			inst, err = d.instance.GetByUUID(ctx, id)
			if err != nil {
				return err
			}

			tgt, err = d.target.GetByName(ctx, q.Placement.TargetName)
			return err
		})
		if err != nil {
			return fmt.Errorf("Failed to read interrupted creation %q: %w", id, err)
		}

		if q == nil || q.MigrationStatus != api.MIGRATIONSTATUS_CREATING {
			delete(d.strandedCreations, id)
			continue
		}

		if cleanupInstances && ownerErr == nil {
			err = cleanupStrandedCreation(ctx, *tgt, *inst, q.Placement, owner)
		}

		status := api.MIGRATIONSTATUS_ERROR
		stage := q.ImportStage
		var message string
		switch {
		case !cleanupInstances:
			stage = migration.IMPORTSTAGE_BACKGROUND
			message = strandedRefusedPrefix + "target cleanup disabled in testing mode"
		case ownerErr != nil:
			message = strandedRefusedPrefix + ownerErr.Error()
		case target.CleanupOutcome(err) == target.CleanupUncertain:
			message = strandedRefusedPrefix + err.Error()
		case err != nil:
			// A VolumeCleanupError is retried even when it wraps a refusal: the next pass finds no VM, and
			// CleanupAbsentVMVolumes sweeps the volumes that are still owned.
			status = api.MIGRATIONSTATUS_CREATING
			message = strandedRetryPrefix + err.Error()
			if message == q.MigrationStatusMessage {
				continue
			}

		default:
			status = api.MIGRATIONSTATUS_WAITING
			stage = migration.IMPORTSTAGE_BACKGROUND
			message = strandedRecoveredMessage
		}

		_, err = d.queue.UpdateStatusByUUID(ctx, id, status, message, stage, q.GetWindowName())
		if err != nil {
			slog.Error("Failed to record interrupted creation recovery", slog.String("instance_uuid", id.String()), slog.Any("status", status), logger.Err(err))
			continue
		}

		if status != api.MIGRATIONSTATUS_CREATING {
			delete(d.strandedCreations, id)
		}
	}

	return nil
}

func cleanupStrandedCreation(ctx context.Context, tgt migration.Target, inst migration.Instance, placement api.Placement, owner target.Owner) error {
	it, err := target.NewTarget(tgt.ToAPI())
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(ctx, it.Timeout())
	defer cancel()

	err = it.Connect(ctx)
	if err != nil {
		return err
	}

	defer disconnectTarget(ctx, it)

	err = it.SetProject(placement.TargetProject)
	if err != nil {
		return err
	}

	name := inst.GetName()
	vm, _, err := it.GetInstance(name)
	if err != nil && !incusAPI.StatusErrorCheck(err, http.StatusNotFound) {
		return err
	}

	var location string
	if err == nil {
		location = vm.Location
		err = it.CleanupVM(ctx, name, owner, false)
	} else {
		err = target.CleanupAbsentVMVolumes(ctx, it, owner)
	}

	if err != nil {
		return err
	}

	// SetupVM can leave extra volumes that were never attached to the VM.
	return it.CleanupCreationVolumes(ctx, inst, placement, owner, location)
}

// beginImports creates the target VMs for started batches.
// It fetches all RUNNING batches with WAITING or BLOCKED instances, and moves the instances to CREATING state.
// Errors encountered in one batch do not affect the processing of other batches.
//   - cleanupInstances determines whether to delete failed target VMs on errors.
//     If true, errors will not result in the instance state being set to ERROR, to enable retrying this task.
//     If any errors occur after the VM has started, the VM will no longer be cleaned up, and its state will be set to ERROR, preventing retries.
func (d *Daemon) beginImports(ctx context.Context, cleanupInstances bool) error {
	workerLock.RLock()
	defer workerLock.RUnlock()

	// Every pass ages the creation holds (#248), also a pass with nothing to create and a pass that fails, so that a hold
	// that no pass refreshes ends. Only an admission that committed publishes holds, and it ages them itself.
	published := false
	defer func() {
		if !published {
			d.queue.FinishCreationPass(d.queue.CreationHoldSnapshot().Generation, nil)
		}
	}()

	log := slog.With(slog.String("method", "beginImports"))
	err := d.reconcileStrandedCreations(ctx, cleanupInstances)
	if err != nil {
		return err
	}

	var migrationState map[string]queue.MigrationState
	var allNetworks migration.Networks
	err = d.checkSourcePrivileges(ctx)
	if err != nil {
		return fmt.Errorf("Failed to check vCenter privileges: %w", err)
	}

	// Only the entries that passed this reassessment may proceed.
	var refused []loginKey
	assessed, err := d.reassessBlockedInstances(ctx, &refused)

	// Store the refusals outside the reassessment's transactions, also when it failed (#270).
	for _, key := range refused {
		d.storeRefusal(ctx, key, "verification")
	}

	if err != nil {
		return fmt.Errorf("Failed to reassess blocked queue entries: %w", err)
	}

	// Read the state, the networks and the targets in a short transaction.
	var allTargets migration.Targets
	err = transaction.Do(ctx, func(ctx context.Context) error {
		migrationState, err = d.queueHandler.GetMigrationState(ctx, api.BATCHSTATUS_RUNNING, api.MIGRATIONSTATUS_WAITING)
		if err != nil {
			return fmt.Errorf("Failed to compile migration state for batch processing: %w", err)
		}

		d.dropUncheckedEntries(migrationState)

		keep := map[uuid.UUID]bool{}
		for name, state := range assessed {
			for id, q := range state.QueueEntries {
				// An entry that another operation owns is not prepared in this pass: no worker volume and no batch
				// status write for it (#144). The lookup does not wait: this transaction holds the database.
				if sameMigrationInputs(state, migrationState[name], q) && d.owners.Busy(id) == nil {
					keep[id] = true
				}
			}
		}

		keepEntries(migrationState, keep)

		if len(migrationState) == 0 {
			return nil
		}

		// Get all networks so we can determine the target network if not overridden via scriptlet.
		allNetworks, err = d.network.GetAll(ctx)
		if err != nil {
			return fmt.Errorf("Failed to get all networks: %w", err)
		}

		allTargets, err = d.target.GetAll(ctx)
		if err != nil {
			return fmt.Errorf("Failed to get all targets: %w", err)
		}

		return nil
	})
	if err != nil {
		return err
	}

	if len(migrationState) == 0 {
		return nil
	}

	slog.Info("Beginning import checks", slog.Int("batches", len(migrationState)))

	// The entries as this pass read them: the apply transaction writes only entries that did not change meanwhile.
	readEntries := map[uuid.UUID]migration.QueueEntry{}
	for _, state := range migrationState {
		for instUUID, q := range state.QueueEntries {
			readEntries[instUUID] = q
		}
	}

	// Run the placement scriptlets with no transaction. An error, ErrPlacementLimit included, is the placement error of
	// its entry only.
	placementLock := sync.Mutex{}
	placementErrs := map[uuid.UUID]error{}
	err = util.RunConcurrentMap(migrationState, func(batchName string, state queue.MigrationState) error {
		if !state.Batch.Config.RerunScriptlets {
			return nil
		}

		windows := make(migration.Windows, 0, len(state.Windows))
		for _, w := range state.Windows {
			windows = append(windows, w)
		}

		return util.RunConcurrentMap(state.Instances, func(instUUID uuid.UUID, instance migration.Instance) error {
			usedNetworks := migration.FilterUsedNetworks(allNetworks, migration.Instances{instance})
			placement, err := d.batch.DeterminePlacement(ctx, instance, usedNetworks, state.Batch, windows)

			placementLock.Lock()
			defer placementLock.Unlock()
			if err != nil {
				placementErrs[instUUID] = err
				return nil
			}

			// Update the migration state with the queue entry's new placement.
			entry := state.QueueEntries[instUUID]
			entry.Placement = *placement
			validateErr := entry.Validate()
			if validateErr != nil {
				placementErrs[instUUID] = validateErr
				return nil
			}

			state.QueueEntries[instUUID] = entry
			return nil
		})
	})
	if err != nil {
		return err
	}

	// Fetch the details of the targets that the placements use, with no transaction. A target that fails is the
	// placement error of its own entries only.
	usedTargets := map[string]bool{}
	for _, state := range migrationState {
		for instUUID, q := range state.QueueEntries {
			if placementErrs[instUUID] == nil {
				usedTargets[q.Placement.TargetName] = true
			}
		}
	}

	targetInfo := map[string]*target.IncusDetails{}
	targetErrs := map[string]error{}
	resolved := map[string]migration.Target{}
	for _, t := range allTargets {
		resolved[t.Name] = t
		if !usedTargets[t.Name] {
			continue
		}

		info, err := fetchTargetDetails(ctx, t)
		if err != nil {
			slog.Error("Failed to fetch target details for placement determination", slog.String("target", t.Name), logger.Err(err))
			targetErrs[t.Name] = err
			continue
		}

		targetInfo[t.Name] = info
	}

	err = util.RunConcurrentMap(migrationState, func(batchName string, state queue.MigrationState) error {
		return util.RunConcurrentMap(state.Instances, func(instUUID uuid.UUID, instance migration.Instance) error {
			placementLock.Lock()
			entry := state.QueueEntries[instUUID]
			failed := placementErrs[instUUID] != nil
			placementLock.Unlock()
			if failed {
				return nil
			}

			targetErr := targetErrs[entry.Placement.TargetName]
			if targetErr != nil {
				placementLock.Lock()
				placementErrs[instUUID] = fmt.Errorf("Target %q is not reachable: %w", entry.Placement.TargetName, targetErr)
				placementLock.Unlock()
				return nil
			}

			// Verify that the target placement actually exists and the instance can be placed there.
			err := target.CanPlaceInstance(ctx, targetInfo[entry.Placement.TargetName], entry, instance.ToAPI(), state.Batch.ToAPI(nil))
			if err != nil {
				placementLock.Lock()
				placementErrs[instUUID] = err
				placementLock.Unlock()
			}

			return nil
		})
	})
	if err != nil {
		return err
	}

	// Apply in one transaction that reads every entry again: an entry that changed during the remote steps keeps its
	// change and is examined again by a later pass.
	checked := map[uuid.UUID]bool{}
	err = transaction.Do(ctx, func(ctx context.Context) error {
		// The checks read the instance, its batch, the windows and the networks: a change of any of them meanwhile makes
		// their result stale.
		inputs, err := d.queueHandler.GetMigrationState(ctx, api.BATCHSTATUS_RUNNING, api.MIGRATIONSTATUS_WAITING)
		if err != nil {
			return fmt.Errorf("Failed to compile migration state for batch processing: %w", err)
		}

		networks, err := d.network.GetAll(ctx)
		if err != nil {
			return fmt.Errorf("Failed to get all networks: %w", err)
		}

		targets, err := d.target.GetAll(ctx)
		if err != nil {
			return err
		}

		currentTargets := map[string]migration.Target{}
		for _, t := range targets {
			currentTargets[t.Name] = t
		}

		for batchName, state := range migrationState {
			now := inputs[batchName]
			for instUUID, q := range state.QueueEntries {
				inst := state.Instances[instUUID]
				name := q.Placement.TargetName
				if !sameMigrationInputs(state, now, readEntries[instUUID]) ||
					!reflect.DeepEqual(resolved[name], currentTargets[name]) ||
					!reflect.DeepEqual(migration.FilterUsedNetworks(networks, migration.Instances{inst}), migration.FilterUsedNetworks(allNetworks, migration.Instances{inst})) {
					continue
				}

				current := now.QueueEntries[instUUID]

				// Block any queue entries that we failed to determine placement for. These will be picked up again and retried later.
				placementErr, failed := placementErrs[instUUID]
				if failed {
					blockedMsg := fmt.Sprintf("%s: %v", blockedReasonPlacement, placementErr.Error())
					_, err := d.queue.UpdateStatusByUUID(ctx, q.InstanceUUID, api.MIGRATIONSTATUS_BLOCKED, blockedMsg, current.ImportStage, current.GetWindowName())
					if err != nil {
						return fmt.Errorf("Failed to unblock queue entry %q: %w", q.InstanceUUID, err)
					}

					continue
				}

				// Update the db record for any changed placements.
				if state.Batch.Config.RerunScriptlets {
					_, err := d.queue.UpdatePlacementByUUID(ctx, instUUID, q.Placement)
					if err != nil {
						return fmt.Errorf("Failed to update queue %q placement record: %w", instUUID, err)
					}
				}

				checked[instUUID] = true
			}
		}

		// Read the state again: it holds the written placements, and it leaves out the entries that changed meanwhile or
		// were blocked above.
		migrationState, err = d.queueHandler.GetMigrationState(ctx, api.BATCHSTATUS_RUNNING, api.MIGRATIONSTATUS_WAITING)
		if err != nil {
			return fmt.Errorf("Failed to compile migration state for batch processing: %w", err)
		}

		d.dropUncheckedEntries(migrationState)
		return nil
	})
	if err != nil {
		return err
	}

	// Keep only the entries that this pass checked: an entry that appeared or changed meanwhile waits for a later pass.
	keepEntries(migrationState, checked)

	batchErrs := map[string]error{}
	volumeErrs := map[uuid.UUID]error{}
	var volLock sync.Mutex
	workers := newWorkerVolumes(func(arch string) ([sha256.Size]byte, error) { return workerDigest(d.os, arch) })
	err = util.RunConcurrentMap(migrationState, func(batchName string, state queue.MigrationState) error {
		// Each batch must see the outcome of its own check for this worker image.
		type location struct{ target, project, pool, volume string }
		visited := map[location]bool{}
		failBatch := func(cause error) error {
			volLock.Lock()
			batchErrs[batchName] = cause
			volLock.Unlock()
			return nil
		}

		// The targets of this batch whose worker volume could not be prepared in this pass.
		failedTargets := map[string]error{}
		for instUUID, q := range state.QueueEntries {
			// Resolve the worker volume before the visited-location shortcut, so that every admitted architecture has one.
			worker, err := workers.resolve(state.Instances[instUUID].GetArchitecture())
			if err != nil {
				return failBatch(err)
			}

			if failedTargets[q.Placement.TargetName] != nil {
				continue
			}

			for _, pool := range q.Placement.StoragePools {
				key := location{q.Placement.TargetName, q.Placement.TargetProject, pool, worker.volume}
				if !visited[key] {
					err := d.ensureISOImagesExistInStoragePool(ctx, state.Instances[instUUID], state.Targets[instUUID], state.Batch, pool, q.Placement.TargetProject, worker)
					if err != nil {
						// A failure of the local worker image concerns the whole batch.
						var imageErr workerImageError
						if errors.As(err, &imageErr) {
							return failBatch(err)
						}

						failedTargets[q.Placement.TargetName] = fmt.Errorf("Target %q, project %q, pool %q: %w", q.Placement.TargetName, q.Placement.TargetProject, pool, err)
						break
					}

					visited[key] = true
				}
			}
		}

		if len(failedTargets) == 0 {
			return nil
		}

		volLock.Lock()
		for id, q := range state.QueueEntries {
			targetErr := failedTargets[q.Placement.TargetName]
			if targetErr != nil {
				volumeErrs[id] = targetErr
			}
		}

		volLock.Unlock()
		return nil
	})
	if err != nil {
		return err
	}

	// Recheck after the uploads, including entries whose target failed.
	prepared := map[uuid.UUID]bool{}
	err = transaction.Do(ctx, func(ctx context.Context) error {
		inputs, err := d.queueHandler.GetMigrationState(ctx, api.BATCHSTATUS_RUNNING, api.MIGRATIONSTATUS_WAITING)
		if err != nil {
			return err
		}

		networks, err := d.network.GetAll(ctx)
		if err != nil {
			return err
		}

		for name, state := range migrationState {
			now := inputs[name]
			state.Batch.StatusMessage = now.Batch.StatusMessage
			valid := map[uuid.UUID]bool{}
			failed := map[string]error{}
			for id, q := range state.QueueEntries {
				inst := migration.Instances{state.Instances[id]}
				if !sameMigrationInputs(state, now, q) ||
					!reflect.DeepEqual(migration.FilterUsedNetworks(networks, inst), migration.FilterUsedNetworks(allNetworks, inst)) {
					continue
				}

				valid[id] = true
				volumeErr := volumeErrs[id]
				if volumeErr != nil {
					failed[q.Placement.TargetName] = volumeErr
				}
			}

			cause := batchErrs[name]
			if cause != nil && len(valid) != len(state.QueueEntries) {
				cause = nil
				clear(valid)
			}

			// The current pass may contain just the failed part of a mixed batch.
			if len(failed) > 0 {
				entries, err := d.queue.GetAllByBatch(ctx, name)
				if err != nil {
					return err
				}

				for _, q := range entries {
					cause = failed[q.Placement.TargetName]
					if cause == nil {
						break
					}
				}
			}

			if cause != nil {
				log.Error("Failed to validate batch", slog.String("batch", name), logger.Err(cause))
				_, err = d.batch.UpdateStatusByName(ctx, name, api.BATCHSTATUS_ERROR, cause.Error())
				if err != nil {
					return err
				}

				continue
			}

			if now.Batch.StatusMessage == "Uploading worker volume" {
				_, err = d.batch.UpdateStatusByName(ctx, name, api.BATCHSTATUS_RUNNING, string(api.BATCHSTATUS_RUNNING))
				if err != nil {
					return err
				}
			}

			for id := range valid {
				current := now.QueueEntries[id]
				volumeErr := volumeErrs[id]
				if volumeErr == nil {
					prepared[id] = true
					continue
				}

				msg := fmt.Sprintf("%s: %v", blockedReasonPlacement, volumeErr)
				_, err = d.queue.UpdateStatusByUUID(ctx, id, api.MIGRATIONSTATUS_BLOCKED, msg, current.ImportStage, current.GetWindowName())
				if err != nil {
					return err
				}
			}
		}

		return nil
	})
	if err != nil {
		return err
	}

	keepEntries(migrationState, prepared)

	// Admit the creations of this pass. The batches stay RUNNING: `finalizeCompleteInstances` will pick them up, but
	// won't find any instances in them until their associated VMs are created.
	creators, err := d.admitCreations(ctx, migrationState)
	published = err == nil
	if err != nil {
		return fmt.Errorf("Process Queued Batches worker failed: %w", err)
	}

	// Each creation releases its owner when it ends, its failure cleanup included; this releases any other one.
	defer func() {
		for _, owner := range creators {
			d.owners.Release(owner)
		}
	}()

	// Create target VMs for all the instances in the remaining batches.
	err = util.RunConcurrentMap(migrationState, func(batchName string, state queue.MigrationState) error {
		instanceList := make(migration.Instances, 0, len(state.Instances))
		for _, inst := range state.Instances {
			instanceList = append(instanceList, inst)
		}

		instanceNetworks := migration.FilterUsedNetworks(allNetworks, instanceList)
		return util.RunConcurrentMap(state.Instances, func(instUUID uuid.UUID, inst migration.Instance) error {
			// The preparation resolved the worker volume of every admitted architecture.
			worker, err := workers.resolve(inst.GetArchitecture())
			if err != nil {
				return err
			}

			defer d.owners.Release(creators[instUUID])
			return d.createTargetVM(ctx, state.Batch, inst, state.Targets[inst.UUID], state.Sources[instUUID], state.QueueEntries[instUUID], instanceNetworks, state.Windows, cleanupInstances, worker.volume)
		})
	})
	if err != nil {
		return fmt.Errorf("Failed to initialize migration workers: %w", err)
	}

	return nil
}

// The groups of the creation order of one pass.
const (
	creationImmediate = iota
	creationNearWindow
	creationFailed
)

// creationCandidate is a WAITING entry of a running batch that one pass examines for the creation of its worker.
type creationCandidate struct {
	entry      migration.QueueEntry
	inst       migration.Instance
	targetName string
	properties api.IncusProperties

	// limited is set when the creation forecast applies to the entry.
	limited bool

	group    int
	failedAt time.Time
}

// recordCreationFailure stores the time of a failed creation attempt of the instance. The record orders retries and
// prevents them from setting or refreshing creation holds, and is lost at a restart of the daemon.
func (d *Daemon) recordCreationFailure(id uuid.UUID) {
	d.creationFailuresMu.Lock()
	defer d.creationFailuresMu.Unlock()

	if d.creationFailures == nil {
		d.creationFailures = map[uuid.UUID]time.Time{}
	}

	d.creationFailures[id] = time.Now().UTC()
}

// clearCreationFailure forgets the failed creation attempts of the instance.
func (d *Daemon) clearCreationFailure(id uuid.UUID) {
	d.creationFailuresMu.Lock()
	defer d.creationFailuresMu.Unlock()

	delete(d.creationFailures, id)
}

// creationFailure returns the time of the last failed creation attempt of the instance, if any.
func (d *Daemon) creationFailure(id uuid.UUID) (time.Time, bool) {
	d.creationFailuresMu.Lock()
	defer d.creationFailuresMu.Unlock()

	failedAt, ok := d.creationFailures[id]
	return failedAt, ok
}

// setCreationWait stores why the worker of a WAITING entry is not created now. It writes only a changed message.
func (d *Daemon) setCreationWait(ctx context.Context, q migration.QueueEntry, message string) error {
	if q.MigrationStatusMessage == message {
		return nil
	}

	_, err := d.queue.UpdateStatusByUUID(ctx, q.InstanceUUID, api.MIGRATIONSTATUS_WAITING, message, q.ImportStage, q.GetWindowName())
	if err != nil {
		return fmt.Errorf("Failed to update the wait message of queue entry %q: %w", q.InstanceUUID, err)
	}

	return nil
}

// admitCreations moves the WAITING entries whose worker is created in this pass to CREATING, and removes every other
// entry from the migration state. It checks the migration window where applicable, the creation forecast, storage,
// memory and finally the creation slot. A refusal leaves later candidates eligible.
// The order of one pass across all batches is as follows.
//  1. entries that either need no window check for creation or have a selected window that has begun, and have no
//     failed creation attempt
//  2. entries within migration.FinalOnlyCreateLead and without a failed attempt
//  3. entries with a failed creation attempt, the oldest failure first
//
// Break ties by copy rank when enabled, then by queue ID.
//
// A failed admission gives back the creation slots that it took.
func (d *Daemon) admitCreations(ctx context.Context, migrationState map[string]queue.MigrationState) (map[uuid.UUID]*migration.Owner, error) {
	if transaction.InTransaction(ctx) {
		return nil, errors.New("Cannot admit creations inside a transaction")
	}

	log := slog.With(slog.String("method", "beginImports"))

	// The free space of the target pools and the memory of the targets are read before the transaction, at the same
	// time: no remote call runs inside one (#406, #420, #228).
	requested := storageRequests(migrationState)
	memoryTargets := memoryRequests(migrationState)
	var spaces []migration.PoolSpace
	var exempt map[string]bool
	var before []migration.StorageEntry
	var memory memoryRead
	var storageErr, memoryErr error
	var reads sync.WaitGroup
	reads.Add(2)
	go func() {
		defer reads.Done()
		spaces, exempt, before, storageErr = d.readStorage(ctx, migrationState, requested)
	}()

	go func() {
		defer reads.Done()
		memory, memoryErr = d.readMemory(ctx, memoryTargets)
	}()

	reads.Wait()
	err := errors.Join(storageErr, memoryErr)
	if err != nil {
		return nil, err
	}

	// Creation slots that the admission takes, so that a failed admission gives them back.
	var recordedCreations []string
	admitted := map[uuid.UUID]migration.QueueEntry{}

	// The create owner of each admitted entry. The caller releases them when the creations end.
	creators := map[uuid.UUID]*migration.Owner{}

	// Polls take the worker lock before the database. Take the snapshot and publish outside the transaction.
	snapshot := d.queue.CreationHoldSnapshot()
	type hostKey struct{ source, host string }
	holds := map[hostKey]migration.Waiter{}
	err = transaction.Do(ctx, func(ctx context.Context) error {
		// The forecast is advisory: it reads the queue state inside this transaction, and the worker command dispatch
		// stays the only admission of a disk copy.
		forecast, err := d.queue.NewCreationForecast(ctx)
		if err != nil {
			return fmt.Errorf("Failed to build the creation forecast: %w", err)
		}

		forecast.ApplyCreationHolds(snapshot)

		var held []migration.StorageEntry
		if len(requested) > 0 {
			held, err = d.storageEntries(ctx, requested)
			if err != nil {
				return err
			}
		}

		storage := migration.NewStorageGate(spaces, exempt, before, held)

		// The memory of the targets (#228): the entries are read again in this transaction, as for the storage gate.
		var memoryNow map[string][]migration.MemoryEntry
		if len(memoryTargets) > 0 {
			memoryNow, err = d.memoryEntries(ctx, memoryTargets)
			if err != nil {
				return err
			}
		}

		budgets := memoryBudgets(memoryTargets, memory, memoryNow)

		// A target that changed since the preparation is examined again in the next pass: its settings and its reads
		// belong to the old version (#228).
		currentTargets, err := d.target.GetAll(ctx)
		if err != nil {
			return fmt.Errorf("Failed to get the targets for creation admission: %w", err)
		}

		targetsByName := make(map[string]migration.Target, len(currentTargets))
		for _, tgt := range currentTargets {
			targetsByName[tgt.Name] = tgt
		}

		// The entries are read again in this transaction: the preparation can take minutes, and the ESXi host of a VM can
		// be read in that time. An entry that left WAITING, or that a new entry of the same instance replaced, gets no
		// worker in this pass: the target and the batch of the preparation belong to the entry that was prepared.
		waiting, err := d.queue.GetAllByState(ctx, api.MIGRATIONSTATUS_WAITING)
		if err != nil {
			return fmt.Errorf("Failed to get the waiting queue entries: %w", err)
		}

		current := make(map[uuid.UUID]migration.QueueEntry, len(waiting))
		for _, q := range waiting {
			current[q.InstanceUUID] = q
		}

		type candidate struct {
			creationCandidate
			decision migration.CreationWindowDecision
			current  migration.Instance
			rank     migration.RankKey
			canHold  bool
		}

		// A refusal is final for this pass because later reservations only take more places.
		resolve := func(c *candidate) error {
			decision, err := forecast.CandidateWindow(ctx, c.entry)
			if err != nil {
				return fmt.Errorf("Failed to get the migration window of %q: %w", c.current.Properties.Location, err)
			}

			c.decision = decision
			if decision.Wait != "" {
				return d.setCreationWait(ctx, c.entry, decision.Wait)
			}

			if c.group != creationFailed {
				c.group = creationImmediate
				if decision.Near {
					c.group = creationNearWindow
				}
			}

			c.rank = decision.Rank(c.entry, c.current)
			return nil
		}

		remaining := map[string]int{}
		var candidates []candidate
		for _, state := range migrationState {
			b, err := d.batch.GetByName(ctx, state.Batch.Name)
			if err != nil {
				return err
			}

			if b.ResetSince.Valid {
				continue
			}

			// The eligibility of the entries was decided with the batch that the preparation read, its restriction
			// overrides above all. A batch PUT does not take the worker lock, so a batch that changed since then gives
			// its entries no worker in this pass; the next pass decides again with the current batch (#414). This pass
			// writes the status message of the batch itself.
			prepared := state.Batch
			prepared.StatusMessage = b.StatusMessage
			if !reflect.DeepEqual(prepared, *b) {
				continue
			}

			for _, inst := range state.Instances {
				entry, ok := current[inst.UUID]
				if !ok || !sameQueueAttempt(state.QueueEntries[inst.UUID], entry) {
					continue
				}

				// An entry that another operation owns waits for a later pass. The lookup does not wait.
				if d.owners.Busy(inst.UUID) != nil {
					continue
				}

				// Resolve the current source before considering even a window or forecast limit. A removed instance or
				// source waits for the next pass.
				currentInstance, err := d.instance.GetByUUID(ctx, inst.UUID)
				if errors.Is(err, migration.ErrNotFound) {
					continue
				}

				if err != nil {
					return err
				}

				src, err := d.source.GetByName(ctx, currentInstance.Source)
				if errors.Is(err, migration.ErrNotFound) {
					continue
				}

				if err != nil {
					return err
				}

				if d.loginRefused(*src) {
					_, err = d.queue.UpdateStatusByUUID(ctx, inst.UUID, api.MIGRATIONSTATUS_BLOCKED, blockedLoginRefused, entry.ImportStage, entry.GetWindowName())
					if err != nil {
						return err
					}

					continue
				}

				preparedTarget := state.Targets[inst.UUID]
				currentTarget, ok := targetsByName[preparedTarget.Name]
				if !ok || currentTarget.ID != preparedTarget.ID || !reflect.DeepEqual(currentTarget.ToAPI(), preparedTarget.ToAPI()) {
					// The next pass prepares and reads the changed target again.
					continue
				}

				forecastInstance, err := forecast.CandidateInstance(entry)
				if err != nil {
					log.Warn("Skipping creation with an incomplete forecast snapshot", slog.Int64("entry", entry.ID), slog.String("instance", entry.InstanceUUID.String()), slog.Any("error", err))
					continue
				}

				c := candidate{
					creationCandidate: creationCandidate{entry: entry, inst: inst, targetName: preparedTarget.Name, group: creationImmediate},
					current:           forecastInstance,
				}

				// A target whose stored properties do not decode holds only this candidate, with the reason (#493).
				err = json.Unmarshal(preparedTarget.Properties, &c.properties)
				if err != nil {
					reason := fmt.Sprintf("the properties of target %q cannot be read: %s", preparedTarget.Name, migration.TargetPropertyErrorMessage(err))
					err = d.setCreationWait(ctx, entry, migration.CreationWaitMessage(reason))
					if err != nil {
						return err
					}

					continue
				}

				c.limited = forecast.Limited(entry, c.current)
				if c.limited && !c.current.Properties.SupportsBackgroundImport() {
					err = resolve(&c)
					if err != nil {
						return err
					}

					if c.decision.Wait != "" {
						continue
					}

					remaining[entry.BatchName]++
				} else {
					c.rank = c.decision.Rank(entry, c.current)
				}

				failedAt, failed := d.creationFailure(inst.UUID)
				if failed {
					c.group = creationFailed
					c.failedAt = failedAt
				}

				c.canHold = snapshot.Enabled && b.Status == api.BATCHSTATUS_RUNNING && !entry.WorkerRecoverySince.Valid &&
					c.group == creationImmediate && c.rank.Class == migration.RankFirstCopy
				candidates = append(candidates, c)
			}
		}

		compare := func(a, b candidate) int {
			order := cmp.Compare(a.group, b.group)
			if order == 0 {
				order = a.failedAt.Compare(b.failedAt)
			}

			if order == 0 && snapshot.Enabled {
				if a.rank.Before(b.rank) {
					return -1
				}

				if b.rank.Before(a.rank) {
					return 1
				}
			}

			if order == 0 {
				order = cmp.Compare(a.entry.ID, b.entry.ID)
			}

			return order
		}

		slices.SortFunc(candidates, compare)
		for len(candidates) > 0 {
			c := candidates[0]
			candidates = candidates[1:]

			// Only a gated candidate has a selection. Refresh it at the head and reinsert it
			// if an alternative window changes its position in the creation order.
			if c.decision.Window != nil {
				if forecast.WindowChanged(c.entry, c.decision) {
					previous := c
					err = resolve(&c)
					if err != nil {
						return err
					}

					if c.decision.Wait == "" && compare(previous, c) != 0 {
						i, _ := slices.BinarySearchFunc(candidates, c, compare)
						candidates = slices.Insert(candidates, i, c)
						continue
					}
				}

				remaining[c.entry.BatchName]--
				if c.decision.Wait != "" {
					continue
				}
			}

			result := forecast.AdmitDetail(c.entry, c.current)
			probe := result.Wait != ""
			host := hostKey{c.current.Source, c.entry.SourceHost}
			if probe {
				err = d.setCreationWait(ctx, c.entry, result.Wait)
				if err != nil {
					return err
				}

				// Only the first eligible copy on this host can hold it. Keep its forecast message.
				_, found := holds[host]
				if !c.canHold || found || len(result.HostNeed) == 0 {
					continue
				}
			}

			// A VM is created only when its disks fit in their pools (#420). The check comes before the creation slot, so a
			// VM that does not fit shows its storage reason also while every slot is taken.
			need := migration.StorageNeed(c.entry, c.inst)
			storageWait := storage.Admit(c.targetName, need)
			if storageWait != "" {
				if probe {
					continue
				}

				err = d.setCreationWait(ctx, c.entry, migration.CreationWaitMessage(storageWait))
				if err != nil {
					return err
				}

				continue
			}

			// A VM is created only when the memory of its worker, or of its guest when the guest will start, fits on every
			// member of its target (#228). Only capacity_check=off and an implementation without a capacity reader
			// are exempt. Failed reads hold creations on their target.
			budget := budgets[c.targetName]
			var memoryNeed int64
			if budget != nil {
				// An override can change the current need, but the prepared instance still determines the worker we create.
				currentInstance, err := d.instance.GetByUUID(ctx, c.inst.UUID)
				if err != nil {
					return fmt.Errorf("Failed to get the memory of creation candidate %q: %w", c.inst.UUID, err)
				}

				memoryNeed = migration.MemoryNeed(c.entry, *currentInstance, c.inst)
				memoryWait := budget.Admit(time.Now(), "", memoryNeed)
				if memoryWait != "" {
					if probe {
						continue
					}

					err = d.setCreationWait(ctx, c.entry, migration.CreationWaitMessage(memoryWait+memoryEscape))
					if err != nil {
						return err
					}

					continue
				}
			}

			if c.properties.CreateLimit > 0 && d.target.GetCachedCreations(c.targetName) >= c.properties.CreateLimit {
				if probe {
					continue
				}

				log.Warn("Create limit reached for target, waiting for existing instances to finish creating", slog.String("target", c.targetName))

				// A full create_limit replaces a previous creation wait that no longer applies.
				if migration.IsCreationWaitMessage(c.entry.MigrationStatusMessage) {
					err = d.setCreationWait(ctx, c.entry, migration.CreationWaitMessage(fmt.Sprintf("target %q has no free creation slot (create_limit %d)", c.targetName, c.properties.CreateLimit)))
					if err != nil {
						return err
					}
				}

				continue
			}

			if probe {
				if d.owners.Busy(c.inst.UUID) == nil {
					holds[host] = migration.Waiter{Entry: c.inst.UUID, Rank: c.rank, Need: result.HostNeed}
				}

				continue
			}

			// The creation owns the entry from WAITING to the end of its creation and its failure cleanup.
			owner, busy := d.owners.TryAcquire(c.inst.UUID, migration.OwnerCreate)
			if busy != nil {
				continue
			}

			creators[c.inst.UUID] = owner
			d.target.RecordCreation(c.targetName)
			recordedCreations = append(recordedCreations, c.targetName)
			if forecast.Reserve(c.entry, c.current) == api.WORKERCOMMAND_FINALIZE_IMPORT {
				// An unlimited worker can take a place needed by a later limited worker.
				// Its own creation stays admitted even if no window is available.
				if !c.limited && remaining[c.entry.BatchName] > 0 {
					c.decision, err = forecast.CandidateWindow(ctx, c.entry)
					if err != nil {
						log.Warn("Failed to project the migration window of an unlimited worker", slog.Int64("entry", c.entry.ID), slog.Any("error", err))
					}
				}

				if c.decision.Window != nil && c.decision.Wait == "" {
					forecast.ReserveWindow(c.entry, c.decision)
				}
			}

			storage.Reserve(c.targetName, need)
			if budget != nil {
				budget.Reserve("", memoryNeed)
			}

			var created *migration.QueueEntry
			created, err = d.queue.UpdateStatusByUUID(ctx, c.inst.UUID, api.MIGRATIONSTATUS_CREATING, "Creating target instance definition", c.entry.ImportStage, c.entry.GetWindowName())
			if err != nil {
				return fmt.Errorf("Failed to unblock queue entry for %q: %w", c.inst.Properties.Location, err)
			}

			// The creation gets the entry as written, not the copy that was read before the preparation.
			admitted[c.inst.UUID] = *created
		}

		return nil
	})
	if err != nil {
		for _, name := range recordedCreations {
			d.target.RemoveCreation(name)
		}

		// A rolled back admission owns nothing.
		for _, owner := range creators {
			d.owners.Release(owner)
		}

		return nil, err
	}

	d.queue.FinishCreationPass(snapshot.Generation, slices.Collect(maps.Values(holds)))

	// Prune any deferred instances from the migration state.
	for batchName, state := range migrationState {
		beginningTargets := map[uuid.UUID]migration.Target{}
		beginningInstances := map[uuid.UUID]migration.Instance{}
		beginningSources := map[uuid.UUID]migration.Source{}
		beginningQueueEntries := map[uuid.UUID]migration.QueueEntry{}
		for id, inst := range state.Instances {
			entry, ok := admitted[id]
			if !ok {
				continue
			}

			beginningInstances[id] = inst
			beginningSources[id] = state.Sources[id]
			beginningTargets[id] = state.Targets[id]
			beginningQueueEntries[id] = entry
		}

		state.QueueEntries = beginningQueueEntries
		state.Sources = beginningSources
		state.Instances = beginningInstances
		state.Targets = beginningTargets
		migrationState[batchName] = state
	}

	return creators, nil
}

// storageReadTimeout bounds the pool read of one target in an admission pass (#420).
const storageReadTimeout = 30 * time.Second

// readPoolSpaces reads the free space of pools of a target. Tests replace it.
var readPoolSpaces = readTargetPoolSpaces

// errNoPoolReader means that a target cannot read the free space of its pools (a test mock): it gets no storage check.
var errNoPoolReader = errors.New("The target cannot read the free space of its storage pools")

// readTargetPoolSpaces reads the free space of the pools of target t. It returns errNoPoolReader for a target that
// cannot read pool space; every other failure is a result per pool that holds its creations.
func readTargetPoolSpaces(ctx context.Context, t migration.Target, pools []string) ([]migration.PoolSpace, error) {
	failed := func(err error) []migration.PoolSpace {
		status := migration.CapacityUnavailable
		if incusAPI.StatusErrorCheck(err, http.StatusForbidden) {
			status = migration.CapacityDenied
		}

		spaces := make([]migration.PoolSpace, 0, len(pools))
		for _, pool := range pools {
			spaces = append(spaces, migration.PoolSpace{Target: t.Name, Pool: pool, Status: status, Err: err})
		}

		return spaces
	}

	it, err := target.NewTarget(t.ToAPI())
	if err != nil {
		return failed(err), nil
	}

	reader, ok := it.(target.PoolCapacityReader)
	if !ok {
		return nil, errNoPoolReader
	}

	ctx, cancel := context.WithTimeout(ctx, storageReadTimeout)
	defer cancel()

	err = it.Connect(ctx)
	if err != nil {
		return failed(err), nil
	}

	defer disconnectTarget(ctx, it)

	return reader.ReadPoolCapacity(ctx, pools), nil
}

// storageRequests returns, per target, the pools that the candidates of migrationState need (#420).
func storageRequests(migrationState map[string]queue.MigrationState) map[string][]string {
	pools := map[string][]string{}
	for _, state := range migrationState {
		for id, inst := range state.Instances {
			name := state.Targets[id].Name
			for pool := range migration.StorageNeed(state.QueueEntries[id], inst) {
				if !slices.Contains(pools[name], pool) {
					pools[name] = append(pools[name], pool)
				}
			}
		}
	}

	return pools
}

// storageEntries returns the queue entries that can hold space in a requested pool, with their need per pool (#420).
// Every status that may hold space counts, also an unknown one; entries of other targets or pools are not read further.
func (d *Daemon) storageEntries(ctx context.Context, requested map[string][]string) ([]migration.StorageEntry, error) {
	entries, err := d.queue.GetAll(ctx)
	if err != nil {
		return nil, fmt.Errorf("Failed to get the queue entries that use storage: %w", err)
	}

	batches, err := d.batch.GetAll(ctx)
	if err != nil {
		return nil, fmt.Errorf("Failed to get batches for storage admission: %w", err)
	}

	resetting := map[string]bool{}
	for _, b := range batches {
		if b.ResetSince.Valid {
			resetting[b.Name] = true
		}
	}

	var result []migration.StorageEntry
	for _, q := range entries {
		if !migration.StorageMayHold(q.MigrationStatus) {
			continue
		}

		pools := requested[q.Placement.TargetName]
		relevant := false
		for _, pool := range q.Placement.StoragePools {
			if slices.Contains(pools, pool) {
				relevant = true
				break
			}
		}

		if !relevant {
			continue
		}

		// A reset blocks new work, but a create, copy or post-import step may still be writing (#449).
		if resetting[q.BatchName] && (q.MigrationStatus == api.MIGRATIONSTATUS_IDLE || q.MigrationStatus == api.MIGRATIONSTATUS_WAITING_IMPORT) {
			continue
		}

		inst, err := d.instance.GetByUUID(ctx, q.InstanceUUID)
		if err != nil {
			return nil, fmt.Errorf("Failed to get the instance of queue entry %q: %w", q.InstanceUUID, err)
		}

		result = append(result, migration.StorageEntry{ID: q.ID, Target: q.Placement.TargetName, Status: q.MigrationStatus, Need: migration.StorageNeed(q, *inst)})
	}

	return result, nil
}

// readStorage reads, before the admission transaction, the entries that hold space and then the free space of the
// requested pools (#420). A pool whose read fails holds only its own creations; a read that hangs until the deadline also
// holds the later pools of its target for that pass. A target that cannot read pool space is exempt.
func (d *Daemon) readStorage(ctx context.Context, migrationState map[string]queue.MigrationState, requested map[string][]string) ([]migration.PoolSpace, map[string]bool, []migration.StorageEntry, error) {
	if len(requested) == 0 {
		return nil, nil, nil, nil
	}

	var before []migration.StorageEntry
	err := transaction.Do(ctx, func(ctx context.Context) error {
		var err error
		before, err = d.storageEntries(ctx, requested)
		return err
	})
	if err != nil {
		return nil, nil, nil, err
	}

	targets := map[string]migration.Target{}
	for _, state := range migrationState {
		for _, t := range state.Targets {
			targets[t.Name] = t
		}
	}

	// The targets are read at the same time, so a target that hangs delays the admission by at most one deadline.
	names := slices.Sorted(maps.Keys(requested))
	reads := make([][]migration.PoolSpace, len(names))
	readErrs := make([]error, len(names))
	var wg sync.WaitGroup
	for i, name := range names {
		wg.Add(1)
		go func() {
			defer wg.Done()
			reads[i], readErrs[i] = readPoolSpaces(ctx, targets[name], requested[name])
		}()
	}

	wg.Wait()

	var spaces []migration.PoolSpace
	exempt := map[string]bool{}
	for i, name := range names {
		read := reads[i]
		if errors.Is(readErrs[i], errNoPoolReader) {
			exempt[name] = true
			continue
		}

		for _, s := range read {
			if s.Status != migration.CapacityRead {
				slog.Warn("Failed to read the free space of a storage pool", slog.String("target", name), slog.String("pool", s.Pool), slog.String("status", string(s.Status)), logger.Err(s.Err))
			}
		}

		spaces = append(spaces, read...)
	}

	return spaces, exempt, before, nil
}

// memoryEscape ends every memory wait: it names the setting that creates without the memory check (#228).
const memoryEscape = " (set the target property capacity_check=off to disable this memory check)"

// readTargetCapacity reads the memory of a target. Tests replace it.
var readTargetCapacity = readTargetMemory

// errNoCapacityReader means that a target cannot read its memory (a test mock): it gets no memory check.
var errNoCapacityReader = errors.New("The target cannot read its memory capacity")

// readTargetMemory reads the members and the instances of target t, within the deadline of the storage read. It returns
// errNoCapacityReader for a target that cannot read its memory; every other failure is a result that holds its
// creations.
func readTargetMemory(ctx context.Context, t migration.Target) (target.TargetCapacity, error) {
	failed := func(err error) target.TargetCapacity {
		status := migration.CapacityUnavailable
		if incusAPI.StatusErrorCheck(err, http.StatusForbidden) {
			status = migration.CapacityDenied
		}

		return target.TargetCapacity{Snapshot: migration.TargetCapacitySnapshot{Target: t.Name, Status: status}, Err: err}
	}

	it, err := target.NewTarget(t.ToAPI())
	if err != nil {
		return failed(err), nil
	}

	reader, ok := it.(target.CapacityReader)
	if !ok {
		return target.TargetCapacity{}, errNoCapacityReader
	}

	ctx, cancel := context.WithTimeout(ctx, storageReadTimeout)
	defer cancel()

	err = it.Connect(ctx)
	if err != nil {
		return failed(err), nil
	}

	defer disconnectTarget(ctx, it)

	read := reader.ReadCapacity(ctx)

	// A read that ends after its deadline is not complete, also before the context reports it.
	if read.Snapshot.Status == migration.CapacityRead {
		err = ctx.Err()
		if err != nil {
			return failed(err), nil
		}

		deadline, ok := ctx.Deadline()
		if ok && !time.Now().Before(deadline) {
			return failed(context.DeadlineExceeded), nil
		}
	}

	return read, nil
}

// memoryRequests returns the targets of the candidates of migrationState whose memory is checked: every target except
// one with capacity_check=off (#228).
func memoryRequests(migrationState map[string]queue.MigrationState) map[string]migration.Target {
	targets := map[string]migration.Target{}
	for _, state := range migrationState {
		for id := range state.Instances {
			t := state.Targets[id]
			var properties api.IncusProperties
			err := json.Unmarshal(t.Properties, &properties)
			if err == nil && properties.CapacityCheck == migration.CapacityCheckOff {
				continue
			}

			targets[t.Name] = t
		}
	}

	return targets
}

// memoryEntries returns, per target of targets, the queue entries that can still need memory on top of what their
// instances are allowed to use (#228).
func (d *Daemon) memoryEntries(ctx context.Context, targets map[string]migration.Target) (map[string][]migration.MemoryEntry, error) {
	entries, err := d.queue.GetAll(ctx)
	if err != nil {
		return nil, fmt.Errorf("Failed to get the queue entries that use memory: %w", err)
	}

	result := map[string][]migration.MemoryEntry{}
	for _, q := range entries {
		_, ok := targets[q.Placement.TargetName]
		if !ok || !migration.MemoryMayHold(q) {
			continue
		}

		inst, err := d.instance.GetByUUID(ctx, q.InstanceUUID)
		if err != nil {
			return nil, fmt.Errorf("Failed to get the instance of queue entry %q: %w", q.InstanceUUID, err)
		}

		result[q.Placement.TargetName] = append(result[q.Placement.TargetName], migration.NewMemoryEntry(q, *inst))
	}

	return result, nil
}

// committedMemory is the memory of one target, derived from its read before the admission transaction (#228): the
// snapshot with the committed memory of each member and the owners of its instances. A failed read or derivation
// leaves a snapshot that is not read, with its error.
type committedMemory struct {
	snapshot migration.TargetCapacitySnapshot
	index    migration.MemoryIndex
	err      error
}

// prepareMemory derives the committed memory of a target from its read. It runs outside the admission transaction,
// because the inventory of a target can be large.
func prepareMemory(c target.TargetCapacity) committedMemory {
	if c.Snapshot.Status != migration.CapacityRead {
		return committedMemory{snapshot: c.Snapshot, err: c.Err}
	}

	inventory := make([]migration.MemoryInstance, 0, len(c.Instances))
	for _, instance := range c.Instances {
		inventory = append(inventory, instance.MemoryInstance())
	}

	skipped := make([]string, 0, len(c.SkippedMembers))
	for _, member := range c.SkippedMembers {
		skipped = append(skipped, member.Name)
	}

	committed, index, err := migration.CommittedCapacity(c.Snapshot, skipped, inventory)
	if err != nil {
		snapshot := c.Snapshot
		snapshot.Status = migration.CapacityUnavailable
		snapshot.Members = nil
		return committedMemory{snapshot: snapshot, err: err}
	}

	return committedMemory{snapshot: committed, index: index}
}

// memoryRead is the memory read of one admission pass: the committed memory of the targets, the targets that cannot
// read their memory, and the entries read before the reads.
type memoryRead struct {
	capacities map[string]committedMemory
	exempt     map[string]bool
	before     map[string][]migration.MemoryEntry
}

// readMemory reads, before the admission transaction, the entries that can need memory and then the memory of the
// targets, all targets at the same time (#228). A target whose read fails holds only its own creations.
func (d *Daemon) readMemory(ctx context.Context, targets map[string]migration.Target) (memoryRead, error) {
	read := memoryRead{capacities: map[string]committedMemory{}, exempt: map[string]bool{}}
	if len(targets) == 0 {
		return read, nil
	}

	err := transaction.Do(ctx, func(ctx context.Context) error {
		var err error
		read.before, err = d.memoryEntries(ctx, targets)
		return err
	})
	if err != nil {
		return memoryRead{}, err
	}

	names := slices.Sorted(maps.Keys(targets))
	capacities := make([]target.TargetCapacity, len(names))
	committed := make([]committedMemory, len(names))
	readErrs := make([]error, len(names))
	var wg sync.WaitGroup
	for i, name := range names {
		wg.Add(1)
		go func() {
			defer wg.Done()
			capacities[i], readErrs[i] = readTargetCapacity(ctx, targets[name])
			if readErrs[i] == nil {
				committed[i] = prepareMemory(capacities[i])
			}
		}()
	}

	wg.Wait()

	for i, name := range names {
		if errors.Is(readErrs[i], errNoCapacityReader) {
			read.exempt[name] = true
			continue
		}

		c := capacities[i]
		if c.Snapshot.Status != migration.CapacityRead {
			slog.Warn("Failed to read the memory of a target", slog.String("target", name), slog.String("status", string(c.Snapshot.Status)), logger.Err(c.Err))
		}

		for _, member := range c.SkippedMembers {
			slog.Info("The memory check skips a cluster member", slog.String("target", name), slog.String("member", member.Name), slog.String("status", member.Status), slog.String("scheduler", member.Scheduler))
		}

		if c.Snapshot.Status == migration.CapacityRead && committed[i].err != nil {
			slog.Warn("Failed to derive the committed memory of a target", slog.String("target", name), logger.Err(committed[i].err))
		}

		read.capacities[name] = committed[i]
	}

	return read, nil
}

// memoryBudgets returns the memory budget of each checked target of one admission pass (#228): per member the total
// memory minus the host reserve, minus the larger one of the used and the committed memory, minus what the entries still
// need on top of their instances. A target that cannot read its memory has no budget; a target whose read failed has a
// budget that holds every creation with the reason.
func memoryBudgets(targets map[string]migration.Target, read memoryRead, now map[string][]migration.MemoryEntry) map[string]*migration.TargetBudget {
	budgets := map[string]*migration.TargetBudget{}
	for name, t := range targets {
		if read.exempt[name] {
			continue
		}

		// An unreadable property set enforces with the automatic reserve.
		var properties api.IncusProperties
		err := json.Unmarshal(t.Properties, &properties)
		if err != nil {
			properties = api.IncusProperties{}
		}

		c, ok := read.capacities[name]
		snapshot := c.snapshot
		snapshot.Target = name
		snapshot.Check = properties.CapacityCheck
		snapshot.HostReserveBytes = properties.HostMemoryReserve
		snapshot.Generation = 1
		if !ok {
			snapshot.Status = migration.CapacityUnavailable
		}

		if snapshot.Status != migration.CapacityRead {
			snapshot.Members = nil
			budgets[name] = migration.NewTargetBudget(snapshot, nil)
			continue
		}

		// The commitments were derived before the transaction (prepareMemory): only the entries are joined here.
		budgets[name] = migration.NewTargetBudget(snapshot, migration.PendingCapacity(c.index, read.before[name], now[name]))
	}

	return budgets
}

// ensureISOImagesExistInStoragePool ensures the necessary image files exist on the daemon to be imported to the storage volume.
// The worker volume is the one that this import pass resolved for the architecture of the instance.
func (d *Daemon) ensureISOImagesExistInStoragePool(ctx context.Context, instance migration.Instance, tgt migration.Target, batch migration.Batch, pool string, project string, worker workerIdentity) error {
	log := slog.With(
		slog.String("method", "ensureISOImagesExistInStoragePool"),
		slog.String("storage_pool", pool),
		slog.String("target", tgt.Name),
		slog.String("project", project))
	reverter := revert.New()
	defer reverter.Fail()

	// Key the batch by its constituent parts, as batches with different IDs may share the same target, pool, and project.
	batchKey := tgt.Name + "_" + pool + "_" + project
	d.batchLock.Lock(batchKey)
	reverter.Add(func() { d.batchLock.Unlock(batchKey) })

	it, err := target.NewTarget(tgt.ToAPI())
	if err != nil {
		return err
	}

	// The local worker image loads under its own context, not under the timeout of the target: a slow target must not
	// turn into a failure of the local image, which concerns the whole batch. That context ends with this call, so the
	// private folder of the image is removed after the upload, as before.
	imageCtx, imageCancel := context.WithCancel(ctx)
	defer imageCancel()

	ctx, cancel := context.WithTimeout(ctx, it.Timeout())
	defer cancel()

	err = it.Connect(ctx)
	if err != nil {
		return err
	}

	defer disconnectTarget(ctx, it)

	err = it.SetProject(project)
	if err != nil {
		return err
	}

	// On a local pool of a cluster every member needs the volume: a volume on some members only is imported again.
	workerVolumeExists, err := it.WorkerVolumeComplete(ctx, pool, worker.volume)
	if err != nil {
		return err
	}

	arch := instance.GetArchitecture()

	// If we need to download missing files, or upload them to the target, set a status message.
	if !workerVolumeExists {
		_, err := d.batch.UpdateStatusByName(ctx, batch.Name, batch.Status, "Uploading worker volume")
		if err != nil {
			return fmt.Errorf("Failed to update batch %q status message: %w", batch.Name, err)
		}

		log.Info("Worker volume is missing in the storage pool or on a cluster member, importing...")
		workerPath, digest, err := d.os.LoadWorkerImage(imageCtx, arch)
		if err != nil {
			return workerImageError{err: err}
		}

		// Never import other bytes under the resolved name.
		if digest != worker.digest {
			return workerImageError{err: errors.New("The worker image changed while it was prepared")}
		}

		err = it.CreateStoragePoolVolumeFromBackup(ctx, pool, workerPath, arch, worker.volume)
		if err != nil {
			return err
		}

		_, err = d.batch.UpdateStatusByName(ctx, batch.Name, batch.Status, string(api.BATCHSTATUS_RUNNING))
		if err != nil {
			return fmt.Errorf("Failed to update batch %q status message: %w", batch.Name, err)
		}
	}

	d.batchLock.Unlock(batchKey)
	reverter.Success()

	return nil
}

// vmCreateLock is a lock to allow serialized creation of VMs, to get around Incus placement issues. This set of locks is keyed by target name.
var vmCreateLock util.IDLock[string] = util.NewIDLock[string]()

// Concurrently create target VMs for each instance record.
// Any instance that fails the migration has its state set to ERROR.
// - cleanupInstances determines whether a target VM should be deleted if it encounters an error.
func (d *Daemon) createTargetVM(ctx context.Context, b migration.Batch, inst migration.Instance, t migration.Target, s migration.Source, q migration.QueueEntry, networks migration.Networks, windows map[string]migration.Window, cleanupInstances bool, workerVolume string) (_err error) {
	log := slog.With(
		slog.String("method", "createTargetVM"),
		slog.String("instance", inst.Properties.Location),
		slog.String("source", s.Name),
		slog.String("target", t.Name),
		slog.String("batch", b.Name),
	)

	// The creation slot is released once, by the first of the early release and the reverter.
	releaseCreation := sync.OnceFunc(func() { d.target.RemoveCreation(t.Name) })

	reverter := revert.New()
	defer reverter.Fail()
	reverter.Add(func() {
		releaseCreation()

		// A later pass examines the entries with a failed creation attempt after all other entries.
		d.recordCreationFailure(inst.UUID)
		log := log.With(slog.String("revert", "set instance failed"))
		errString := "Instance creation attempt failed"
		if _err != nil {
			errString = _err.Error()
		}

		// If cleanupInstances is true, then we can try to create the VMs again so don't set the instance state to errored.
		if cleanupInstances {
			log.Error("Failed attempt to create target instance. Trying again soon")
			// Set the state to WAITING so it will be picked up again by beginImports.
			_, err := d.queue.UpdateStatusByUUID(ctx, inst.UUID, api.MIGRATIONSTATUS_WAITING, errString, migration.IMPORTSTAGE_BACKGROUND, q.GetWindowName())
			if err != nil {
				log.Error("Failed to update instance status", slog.Any("status", api.MIGRATIONSTATUS_WAITING), logger.Err(err))
			}

			return
		}

		// Try to set the instance state to ERRORED if it failed.
		_, err := d.queue.UpdateStatusByUUID(ctx, inst.UUID, api.MIGRATIONSTATUS_ERROR, errString, migration.IMPORTSTAGE_BACKGROUND, q.GetWindowName())
		if err != nil {
			log.Error("Failed to update instance status", slog.Any("status", api.MIGRATIONSTATUS_ERROR), logger.Err(err))
		}
	})

	it, err := target.NewTarget(t.ToAPI())
	if err != nil {
		return fmt.Errorf("Failed to construct target %q: %w", t.Name, err)
	}

	timeoutCtx, cancel := context.WithTimeout(ctx, it.Timeout())
	defer cancel()

	// Connect to the target.
	err = it.Connect(timeoutCtx)
	if err != nil {
		return fmt.Errorf("Failed to connect to target %q: %w", it.GetName(), err)
	}

	defer disconnectTarget(ctx, it)

	// Set the project.
	err = it.SetProject(q.Placement.TargetProject)
	if err != nil {
		return fmt.Errorf("Failed to set project %q for target %q: %w", q.Placement.TargetProject, it.GetName(), err)
	}

	cert, err := d.ServerCert().PublicKeyX509()
	if err != nil {
		return fmt.Errorf("Failed to parse server certificate: %w", err)
	}

	// Optionally clean up the VMs if we fail to create them.
	usedNetworks := migration.FilterUsedNetworks(networks, migration.Instances{inst})
	var migrationNetwork api.MigrationNetworkPlacement
	for _, n := range b.Defaults.MigrationNetwork {
		if n.Target == q.Placement.TargetName && n.TargetProject == q.Placement.TargetProject {
			migrationNetwork = n
			break
		}
	}

	instanceDef, err := it.CreateVMDefinition(inst, usedNetworks, q, incusTLS.CertFingerprint(cert), d.getWorkerEndpoint(), migrationNetwork)
	if err != nil {
		return fmt.Errorf("Failed to create instance definition: %w", err)
	}

	// A failed setup can leave volumes that the next attempt needs to create with the same names.
	// Only remove this entry's volumes after confirming that the VM is absent.
	if cleanupInstances {
		owner, err := target.OwnerOf(q)
		if err != nil {
			return err
		}

		_, _, err = it.GetInstance(instanceDef.Name)
		if incusAPI.StatusErrorCheck(err, http.StatusNotFound) {
			err = target.CleanupAbsentVMVolumes(timeoutCtx, it, owner)
			if errors.Is(err, target.ErrInspectionIncomplete) {
				log.Warn("Could not complete the search for leftover migration volumes. Continuing with target instance creation.",
					slog.String("name", instanceDef.Name), slog.String("project", q.Placement.TargetProject), logger.Err(err))
			} else if err != nil {
				return fmt.Errorf("Failed to delete the volumes left by an earlier attempt of instance %q on target %q: %w", instanceDef.Name, it.GetName(), err)
			}
		} else if err != nil {
			return fmt.Errorf("Failed to check for instance %q on target %q: %w", instanceDef.Name, it.GetName(), err)
		}
	}

	// Add a lock for this particular target, so each instance create operation on it is processed serially.
	vmCreateLock.Lock(t.Name)
	op, cleanup, err := it.CreateNewVM(timeoutCtx, inst, instanceDef, q.Placement, workerVolume)
	vmCreateLock.Unlock(t.Name)
	if err != nil {
		return fmt.Errorf("Failed to create new instance %q on migration target %q: %w", instanceDef.Name, it.GetName(), err)
	}

	if cleanupInstances {
		reverter.Add(func() {
			slog.Error("Cleaning up new instance after failure", slog.String("revert", "instance cleanup"), slog.Any("error", err))

			// Instantiate a new client.
			it, err := target.NewTarget(t.ToAPI())
			if err != nil {
				slog.Error("Failed to construct target", slog.String("name", t.Name), slog.Any("error", err))
				return
			}

			timeoutCtx, cancel := context.WithTimeout(ctx, it.Timeout())
			defer cancel()

			// Connect to the target.
			err = it.Connect(timeoutCtx)
			if err != nil {
				slog.Error("Failed to connect to target", slog.String("name", it.GetName()), slog.Any("error", err))
				return
			}

			defer disconnectTarget(ctx, it)

			// Set the project.
			err = it.SetProject(q.Placement.TargetProject)
			if err != nil {
				slog.Error("Failed to set project", slog.String("project", q.Placement.TargetProject), slog.String("name", it.GetName()), slog.Any("error", err))
				return
			}

			cleanup(it)
		})
	}

	err = op(timeoutCtx)
	if err != nil {
		return fmt.Errorf("Failed to wait for create operation for instance %q on migration target %q: %w", instanceDef.Name, it.GetName(), err)
	}

	err = it.SetupVM(timeoutCtx, inst, instanceDef, q.Placement)
	if err != nil {
		return fmt.Errorf("Failed to setup instance %q on migration target %q: %w", instanceDef.Name, it.GetName(), err)
	}

	var window migration.Window
	if q.GetWindowName() != nil {
		window = windows[*q.GetWindowName()]
	} else {
		w, err := d.queue.GetNextWindow(ctx, q)
		if err != nil && !incusAPI.StatusErrorCheck(err, http.StatusNotFound) {
			return err
		}

		if w != nil {
			window = *w
		}
	}

	d.logHandler.SendLifecycle(ctx, event.NewMigrationEvent(event.MigrationCreated, inst.ToAPI(), q.ToAPI(inst.GetName(), d.queueHandler.LastWorkerUpdate(inst.UUID), window)))

	// Unblock the concurrency limits for the target so that the Incus agent doesn't block other creations.
	releaseCreation()

	err = it.CheckIncusAgent(timeoutCtx, instanceDef.Name)
	if err != nil {
		return err
	}

	// A new worker VM: forget the contact and the heartbeat mark of an earlier worker, and expect contact soon.
	d.queueHandler.RemoveFromCache(inst.UUID)
	d.queueHandler.RecordWorkerUpdate(inst.UUID)

	// Set the instance state to IDLE before triggering the worker.
	_, err = d.queue.UpdateStatusByUUID(ctx, inst.UUID, api.MIGRATIONSTATUS_IDLE, "Waiting for worker to connect", migration.IMPORTSTAGE_BACKGROUND, q.GetWindowName())
	if err != nil {
		return fmt.Errorf("Failed to update instance status to %q: %w", api.MIGRATIONSTATUS_IDLE, err)
	}

	d.clearCreationFailure(inst.UUID)
	reverter.Success()

	return nil
}

// errDeadlineChanged means that the entry, its owner or its window changed during a deadline reset: the reset stops
// before its next action, and a later pass decides again.
var errDeadlineChanged = errors.New("The deadline reset is stale")

var errResetLoginDeferred = errors.New("Deadline reset waiting for source login")

// sameDeadlineEntry reports whether q is still the entry that a deadline reset decided about.
func sameDeadlineEntry(q migration.QueueEntry, expected migration.QueueEntry) bool {
	return sameRecoveryEntry(q, expected) && !q.WorkerRecoverySince.Valid &&
		q.FinalPowerCheckPending == expected.FinalPowerCheckPending && q.FinalRestoreSuppressed == expected.FinalRestoreSuppressed &&
		q.BatchName == expected.BatchName && q.MigrationWindowName == expected.MigrationWindowName &&
		reflect.DeepEqual(q.Placement, expected.Placement)
}

// deadlineResetReason is the status message of an entry that a migration window deadline set to an earlier step.
const deadlineResetReason = "Migration window ended, waiting for next migration window"

// isIdleComplete reports a finished final copy that waits for its post-import step.
func isIdleComplete(q migration.QueueEntry) bool {
	return q.MigrationStatus == api.MIGRATIONSTATUS_IDLE && q.ImportStage == migration.IMPORTSTAGE_COMPLETE
}

// resetQueueEntry starts up the source VM, and sets the queue entry to an earlier step, in the event of a migration window deadline.
// - If the deadline was reached during final import, then it is reset to IDLE and the worker is restarted.
// - If the deadline was reached after a finished final import (IDLE/COMPLETE), then it is reset to IDLE/FINAL with no target step (#18).
// - If the deadline was reached during post-import, then the target VM is deleted and the queue entry is reset to WAITING for a new instance creation.
//
// owner is the finalize owner of the entry. Until its first action that changes the outside world, the reset checks
// again before each consequential action (the source power-on, the worker stop, the target cleanup, the status write)
// that it still holds the entry, that the entry is the one it decided about, and that the window still ended: a worker
// report can change an owned entry, and a window can be extended. After that action it checks only the owner, the
// attempt, a batch reset, a recovery claim and a committed worker failure (#236), and the restart follows the stored
// rewind with no further check.
func (d *Daemon) resetQueueEntry(ctx context.Context, instUUID uuid.UUID, state queue.MigrationState, owner *migration.Owner) error {
	log := slog.With(
		slog.String("method", "resetQueueEntry"),
		slog.String("target", state.Targets[instUUID].Name),
		slog.String("batch", state.Batch.Name),
		slog.String("instance", state.Instances[instUUID].Properties.Location),
		slog.String("source", state.Instances[instUUID].Source),
	)

	expected := state.QueueEntries[instUUID]
	idleComplete := isIdleComplete(expected)
	restore := expected.ShouldRestoreSource()

	// The first action that changes the outside world makes the reset final: a started source VM (the copy misses its
	// writes from then on), a stopped worker or a removed target VM. From then on the reset goes on to its end whatever
	// the worker reports or the window becomes; it stops only for a lost owner, another attempt, a recovery claim or a
	// committed worker failure. The restart after the rewind always follows a worker stop.
	var final bool
	commit := func() { final = true }

	// The original window decides, also after the rewind clears its name.
	window := expected.GetWindowName()
	check := func(ctx context.Context) error {
		q, err := d.queue.GetByInstanceUUID(ctx, instUUID)
		if err != nil {
			return err
		}

		if !d.owners.Holds(owner) || owner.ID != instUUID || owner.Kind != migration.OwnerFinalize ||
			q.ID != expected.ID || q.SecretToken != expected.SecretToken || q.WorkerRecoverySince.Valid {
			return errDeadlineChanged
		}

		b, err := d.batch.GetByName(ctx, q.BatchName)
		if err != nil {
			return err
		}

		if b.ResetSince.Valid || q.MigrationStatus == api.MIGRATIONSTATUS_ERROR {
			return errDeadlineChanged
		}

		if final {
			return nil
		}

		if window == nil || !sameDeadlineEntry(*q, expected) {
			return errDeadlineChanged
		}

		w, err := d.window.GetByNameAndBatch(ctx, *window, q.BatchName)
		if err != nil {
			return err
		}

		if !w.Ended() {
			return errDeadlineChanged
		}

		return nil
	}

	validate := func() error { return transaction.Do(ctx, check) }
	err := validate()
	if err != nil {
		return err
	}

	// First power on the source VM if it was initially running.
	if restore {
		const pending = " The migration window ended. The source VM restart and migration-window reset are pending. The manager checks again automatically."
		deferReset := func(reason string) error {
			switch reason {
			case blockedLoginRefused:
				log.Warn(blockedLoginRefused + pending)
			case loginReadFailed:
				log.Warn(loginReadFailed + pending)
			default:
				log.Warn(loginStale + pending)
			}

			return errResetLoginDeferred
		}

		src := state.Sources[instUUID]
		if !validLoginSnapshot(state.Instances[instUUID].Source, src) {
			return deferReset(loginStale)
		}

		is, err := source.NewVMSource(src.ToAPI())
		if err != nil {
			return fmt.Errorf("Failed to configure %q source-specific configuration for restarting source VM on source %q: %w", src.SourceType, src.Name, err)
		}

		loginCtx, cancelLogin := context.WithTimeout(ctx, is.Timeout())
		hold, err := d.lockFinalLogin(loginCtx, src)
		if err != nil {
			cancelLogin()
			return fmt.Errorf("Failed to connect to %q source to restart VM on source %q for next migration window: %w", src.SourceType, src.Name, err)
		}

		if hold != "" {
			cancelLogin()
			return deferReset(hold)
		}

		err = is.Connect(loginCtx)
		if err != nil {
			cancelLogin()
			if d.failedFinalLogin(ctx, src, "deadline-reset", err) {
				return deferReset(blockedLoginRefused)
			}

			return fmt.Errorf("Failed to connect to %q source to restart VM on source %q for next migration window: %w", src.SourceType, src.Name, err)
		}

		d.privileges.finalLogins.Unlock(src.Name)
		defer cancelLogin()
		defer disconnectSource(ctx, is, "a source VM restart for the next migration window")

		err = validate()
		if err != nil {
			return err
		}

		powerCtx, cancelPower := context.WithTimeout(ctx, is.Timeout())
		err = is.PowerOnVM(powerCtx, instUUID)
		cancelPower()
		if err != nil {
			return fmt.Errorf("Failed to restart VM on source %q for next migration window: %w", src.Name, err)
		}

		commit()
	}

	// A finished final copy is rewound with no target step: its worker is idle and polls (#18).
	if idleComplete {
		return transaction.Do(ctx, func(ctx context.Context) error {
			err := check(ctx)
			if err != nil {
				return err
			}

			// The refused-login hold of a finished final copy also covers an entry that needs no source restart (#466).
			// After a source restart the rewind goes on: the source may already write.
			if !restore {
				src := state.Sources[instUUID]
				hold := loginStale
				if validLoginSnapshot(state.Instances[instUUID].Source, src) {
					hold = d.loginHold(ctx, src)
				}

				if hold != "" {
					const pending = " The migration window ended. The migration-window reset is pending. The manager checks again automatically."
					switch hold {
					case blockedLoginRefused:
						log.Warn(blockedLoginRefused + pending)
					case loginReadFailed:
						log.Warn(loginReadFailed + pending)
					default:
						log.Warn(loginStale + pending)
					}

					return errResetLoginDeferred
				}
			}

			_, err = d.queue.UpdateStatusByUUID(ctx, instUUID, api.MIGRATIONSTATUS_IDLE, deadlineResetReason, migration.IMPORTSTAGE_FINAL, nil)
			if err != nil {
				return fmt.Errorf("Failed to reset queue entry %q status: %w", instUUID, err)
			}

			return nil
		})
	}

	it, err := target.NewTarget(state.Targets[instUUID].ToAPI())
	if err != nil {
		return fmt.Errorf("Failed to set up %q target-specific configuration: %w", state.Targets[instUUID].TargetType, err)
	}

	timeoutCtx, cancel := context.WithTimeout(ctx, it.Timeout())
	defer cancel()

	err = it.Connect(timeoutCtx)
	if err != nil {
		return fmt.Errorf("Failed to connect to target %q: %w", it.GetName(), err)
	}

	defer disconnectTarget(ctx, it)

	err = it.SetProject(state.QueueEntries[instUUID].Placement.TargetProject)
	if err != nil {
		return fmt.Errorf("Failed to set target %q project %q: %w", it.GetName(), state.QueueEntries[instUUID].Placement.TargetProject, err)
	}

	return resetDeadlineTarget(timeoutCtx, it, state.Instances[instUUID], expected, log, validate, commit, func(status api.MigrationStatusType, reason string, stage migration.ImportStage, name *string) error {
		// The check and the write share one transaction.
		var updated *migration.QueueEntry
		err := transaction.Do(ctx, func(ctx context.Context) error {
			err := check(ctx)
			if err != nil {
				return err
			}

			updated, err = d.queue.UpdateStatusByUUID(ctx, instUUID, status, reason, stage, name)
			return err
		})
		if err == nil {
			// The restart checks against the rewound entry.
			expected = *updated
		}

		return err
	})
}

// resetDeadlineTarget resets the target side of a deadline reset. validate runs immediately before the worker stop and
// the target cleanup; an error stops the reset before that action. committed runs after an action that changed the
// target, and for an absent target VM: a stopped worker, a removed or a missing target VM.
func resetDeadlineTarget(ctx context.Context, it target.Target, inst migration.Instance, q migration.QueueEntry, log *slog.Logger, validate func() error, committed func(), update func(api.MigrationStatusType, string, migration.ImportStage, *string) error) (_err error) {
	owner, err := target.OwnerOf(q)
	if err != nil {
		return err
	}

	defer func() {
		// A VolumeCleanupError is retried even when it wraps a refusal: the next pass finds no VM, and
		// CleanupAbsentVMVolumes sweeps the volumes that are still owned.
		if target.CleanupOutcome(_err) == target.CleanupUncertain {
			err := update(api.MIGRATIONSTATUS_ERROR, "Deadline reset refused. Target ownership mismatch.", q.ImportStage, q.GetWindowName())
			if err != nil {
				_err = errors.Join(_err, fmt.Errorf("Failed to mark deadline reset refused for %q: %w", q.InstanceUUID, err))
			}
		}
	}()

	check := func(operation string) error {
		vm, _, err := it.GetInstance(inst.GetName())
		if err != nil {
			return err
		}

		_, err = owner.CheckVM(vm.Config, operation, inst.GetName(), q.Placement.TargetProject, q.Placement.TargetName)
		return err
	}

	worker := func(action string) error {
		err := check(action + " migration worker on")
		if err != nil {
			return err
		}

		// The stop is checked again. The restart follows the stored rewind with no further check: a failed database read
		// must not leave the stopped worker without its restart.
		if action == "stop" {
			err = validate()
			if err != nil {
				return err
			}
		}

		err = it.ExecChecked(ctx, inst.GetName(), []string{"systemctl", action, "migration-manager-worker.service"})

		var statusErr target.CommandStatusError
		if action == "stop" && errors.As(err, &statusErr) {
			// Resetting to IDLE prevents the old worker from reporting final-import completion.
			log.Warn("Continuing deadline reset without confirmation that the migration worker stopped", slog.Any("error", err))
			committed()
			return nil
		}

		if err == nil && action == "stop" {
			committed()
		}

		return err
	}

	// If the VM failed in post-import steps, then it needs to be fully cleaned up.
	resetState := api.MIGRATIONSTATUS_IDLE
	resetImportStage := migration.IMPORTSTAGE_FINAL
	if q.MigrationStatus != api.MIGRATIONSTATUS_FINAL_IMPORT {
		resetState = api.MIGRATIONSTATUS_WAITING
		resetImportStage = migration.IMPORTSTAGE_BACKGROUND
		log.Warn("Cleaning up target instance due to migration window deadline")
		err = check("clean up")
		if incusAPI.StatusErrorCheck(err, http.StatusNotFound) {
			// An absent target VM makes the reset final as well: the entry cannot go on without it, and the rewind is its
			// only repair.
			committed()
			err = validate()
			if err == nil {
				err = target.CleanupAbsentVMVolumes(ctx, it, owner)
			}

			// SetupVM can leave volumes that were never attached to the VM. A reconstructed volume name that another
			// owner holds stops the reset, as in the stranded creation recovery: a new creation would fail on it.
			if err == nil {
				err = it.CleanupCreationVolumes(ctx, inst, q.Placement, owner, "")
			}
		} else if err == nil {
			err = validate()
			if err == nil {
				err = it.CleanupVM(ctx, inst.GetName(), owner, false)
				if err == nil {
					committed()
				}
			}
		}

		if err != nil {
			return fmt.Errorf("Failed to clean up instance %q due to migration window deadline: %w", inst.Properties.Location, err)
		}
	} else {
		// Stop the migration worker so it doesn't interfere with our state cleanup.
		err = worker("stop")
		if err != nil {
			return fmt.Errorf("Failed to stop migration worker for instance %q: %w", inst.Properties.Location, err)
		}
	}

	// Set the migration state to an earlier step.
	err = update(resetState, deadlineResetReason, resetImportStage, nil)
	if err != nil {
		return fmt.Errorf("Failed to reset queue entry %q status: %w", q.InstanceUUID, err)
	}

	// Restart the migration worker if the instance is still running.
	if q.MigrationStatus == api.MIGRATIONSTATUS_FINAL_IMPORT {
		log.Warn("Restarting migration worker due to migration window deadline")
		err := worker("restart")
		if err != nil {
			return fmt.Errorf("Failed to restart migration worker on restarting instance %q: %w", inst.Properties.Location, err)
		}
	}

	return nil
}

// finalizeWake holds the instances whose worker finished, so the finalizer handles them before its next tick.
type finalizeWake struct {
	mu      sync.Mutex
	pending map[uuid.UUID]bool
	ch      chan struct{}
}

// wakeState returns the finalizer wake of the daemon.
func (d *Daemon) wakeState() *finalizeWake {
	d.finalizeWakeOnce.Do(func() {
		d.finalizeWake = &finalizeWake{pending: map[uuid.UUID]bool{}, ch: make(chan struct{}, 1)}
	})

	return d.finalizeWake
}

// notify records the instance and signals the finalizer without blocking; signals coalesce.
func (w *finalizeWake) notify(id uuid.UUID) {
	w.mu.Lock()
	w.pending[id] = true
	w.mu.Unlock()

	select {
	case w.ch <- struct{}{}:
	default:
	}
}

// take returns the recorded instances and clears them.
func (w *finalizeWake) take() map[uuid.UUID]bool {
	w.mu.Lock()
	defer w.mu.Unlock()

	ids := w.pending
	w.pending = map[uuid.UUID]bool{}
	return ids
}

// runPostImportTask runs all entries at each interval and the notified entries at each wake; a wake keeps the interval.
func runPostImportTask(ctx context.Context, interval time.Duration, after func(time.Duration) <-chan time.Time, wake *finalizeWake, run func(context.Context, map[uuid.UUID]bool) error) {
	logged := func(only map[uuid.UUID]bool) {
		slog.Debug("Running periodic task", slog.Any("task", PostImportTask))
		err := run(ctx, only)
		if err != nil {
			slog.Error("Failed to run periodic task", slog.String("task", string(PostImportTask)), logger.Err(err))
		}
	}

	for ctx.Err() == nil {
		logged(nil)
		tick := after(interval)
		waiting := true
		for waiting {
			select {
			case <-ctx.Done():
				return
			case <-tick:
				waiting = false
			case <-wake.ch:
				ids := wake.take()
				if len(ids) > 0 {
					logged(ids)
				}
			}
		}
	}
}

// keepNotified returns the entries of m whose instance is in only.
func keepNotified[V any](m map[uuid.UUID]V, only map[uuid.UUID]bool) map[uuid.UUID]V {
	kept := make(map[uuid.UUID]V, len(only))
	for id, v := range m {
		if only[id] {
			kept[id] = v
		}
	}

	return kept
}

// keepInstances returns the state with only the given instances; a batch without one is dropped.
func keepInstances(state queue.BatchMigrationState, only map[uuid.UUID]bool) queue.BatchMigrationState {
	kept := queue.BatchMigrationState{}
	for name, s := range state {
		s.QueueEntries = keepNotified(s.QueueEntries, only)
		if len(s.QueueEntries) == 0 {
			continue
		}

		s.Instances = keepNotified(s.Instances, only)
		s.Sources = keepNotified(s.Sources, only)
		s.Targets = keepNotified(s.Targets, only)
		kept[name] = s
	}

	return kept
}

// finalizeCompleteInstances fetches all instances in RUNNING batches whose status is WORKER DONE, and for each batch, runs configureMigratedInstances.
func (d *Daemon) finalizeCompleteInstances(ctx context.Context) error {
	return d.finalizeInstances(ctx, nil)
}

// finalizeInstances runs the final steps for the entries in only, or for every entry when only is nil.
func (d *Daemon) finalizeInstances(ctx context.Context, only map[uuid.UUID]bool) error {
	workerLock.RLock()
	defer workerLock.RUnlock()

	// A stopped or failed batch still finishes the entries past the source shutdown, and resets them at the end of
	// their window: its sources must not stay off. Its own pass runs after the one of the running batches, so that a
	// failed check of such a batch (for example of a source that is down) does not hold a running batch.
	running := d.finalizeBatches(ctx, only, api.BATCHSTATUS_RUNNING)
	held := d.finalizeBatches(ctx, only, api.BATCHSTATUS_STOPPED, api.BATCHSTATUS_ERROR)

	// A periodic pass also closes the running batches whose entries all ended, whatever the passes above returned: the
	// last entry of a batch can end outside them, for example in ERROR or CANCELED (#367).
	var closed error
	if only == nil {
		closed = d.closeEndedBatches(ctx)
	}

	return errors.Join(running, held, closed)
}

// finalizeBatches runs the final steps for the entries of the batches with the given statuses. The caller holds
// workerLock.
func (d *Daemon) finalizeBatches(ctx context.Context, only map[uuid.UUID]bool, batchStatuses ...api.BatchStatusType) (_err error) {
	log := slog.With(slog.String("method", "finalizeCompleteInstances"))
	var migrationState queue.BatchMigrationState

	queueEntriesToReset := map[uuid.UUID]bool{}
	windowsByQueueUUID := map[uuid.UUID]migration.Window{}

	// The finalizer owns each entry that it configures or resets, from the final checks to the end of the work on that
	// entry. This releases the owners of the entries that the pass leaves for later.
	finalizers := map[uuid.UUID]*migration.Owner{}
	defer func() {
		for _, owner := range finalizers {
			d.owners.Release(owner)
		}
	}()

	err := transaction.Do(ctx, func(ctx context.Context) error {
		migrationState = queue.BatchMigrationState{}
		for _, batchStatus := range batchStatuses {
			// A periodic pass also reads the finished final copies whose window ended (#18); a wake run does not.
			state, err := d.queueHandler.GetFinalizationState(ctx, batchStatus, only == nil)
			if err != nil {
				return fmt.Errorf("Failed to compile migration state for final import steps: %w", err)
			}

			maps.Copy(migrationState, state)
		}

		// A wake run handles only the notified entries.
		if only != nil {
			migrationState = keepInstances(migrationState, only)
		}

		for _, s := range migrationState {
			for _, q := range s.QueueEntries {
				// The worker watchdog owns an entry whose worker stop is not confirmed yet.
				if q.WorkerRecoveryClaimed() {
					continue
				}

				windowName := q.GetWindowName()
				if windowName == nil {
					continue
				}

				// A finished final copy whose source refused the login keeps its window and its copy (#466).
				if isIdleComplete(q) && d.loginRefused(s.Sources[q.InstanceUUID]) {
					continue
				}

				windowsByQueueUUID[q.InstanceUUID] = s.Windows[*windowName]
				if windowsByQueueUUID[q.InstanceUUID].Ended() {
					queueEntriesToReset[q.InstanceUUID] = true
				}
			}
		}

		// An entry that this pass configures or resets is owned by it; one that another operation owns waits for a later
		// pass. The lookups do not wait: this transaction holds the database.
		keep := map[uuid.UUID]bool{}
		for id, q := range migrationState.Queue() {
			// A finished final copy is in the pass only for its deadline reset.
			if q.MigrationStatus == api.MIGRATIONSTATUS_IDLE && !queueEntriesToReset[id] {
				continue
			}

			if q.MigrationStatus != api.MIGRATIONSTATUS_WORKER_DONE && !queueEntriesToReset[id] {
				keep[id] = true
				continue
			}

			owner, busy := d.owners.TryAcquire(id, migration.OwnerFinalize)
			if busy != nil {
				delete(queueEntriesToReset, id)
				continue
			}

			finalizers[id] = owner
			keep[id] = true
		}

		migrationState = keepInstances(migrationState, keep)
		return nil
	})
	if err != nil {
		return err
	}

	if len(migrationState) == 0 {
		return nil
	}

	// Each finished instance gets the duration and the outcome of the grouped checks.
	var checks []*stagelog.Span
	for id, q := range migrationState.Queue() {
		if q.MigrationStatus == api.MIGRATIONSTATUS_WORKER_DONE {
			checks = append(checks, stagelog.Begin(stagelog.With(ctx, slog.String("migration_id", id.String())), stagelog.FinalChecks))
		}
	}

	err = d.finalSourceAndTargetChecks(ctx, migrationState, slices.Collect(maps.Keys(queueEntriesToReset))...)
	for _, span := range checks {
		span.End(err)
	}

	// A failure of the checks stops the configuration and the resets of WORKER_DONE entries. The deadline resets of
	// the entries that the checks do not read still run (#18).
	work := migrationState
	var checkErr error
	if err != nil {
		checkErr = fmt.Errorf("Failed to perform final source and target checks: %w", err)
		unchecked := map[uuid.UUID]bool{}
		for id, q := range migrationState.Queue() {
			if !queueEntriesToReset[id] {
				continue
			}

			if q.MigrationStatus == api.MIGRATIONSTATUS_FINAL_IMPORT || q.MigrationStatus == api.MIGRATIONSTATUS_POST_IMPORT || isIdleComplete(q) {
				unchecked[id] = true
			}
		}

		if len(unchecked) == 0 {
			return checkErr
		}

		work = keepInstances(migrationState, unchecked)
	}

	finishedInstances := []uuid.UUID{}
	var resultLock sync.Mutex
	err = util.RunConcurrentMap(work, func(batchName string, state queue.MigrationState) error {
		return util.RunConcurrentMap(state.Instances, func(instUUID uuid.UUID, instance migration.Instance) error {
			// The work on this entry ends with this function: its worker polls are answered again at once.
			defer d.owners.Release(finalizers[instUUID])

			// An entry that the final checks set to ERROR or CONFLICT keeps that outcome: the reset would start a source VM
			// that the checks left off or running on purpose.
			status := state.QueueEntries[instUUID].MigrationStatus
			if queueEntriesToReset[instUUID] && status != api.MIGRATIONSTATUS_ERROR && status != api.MIGRATIONSTATUS_CONFLICT {
				err := d.resetQueueEntry(ctx, instUUID, state, finalizers[instUUID])
				if errors.Is(err, errResetLoginDeferred) {
					return nil
				}

				if errors.Is(err, errDeadlineChanged) {
					// A later pass decides again about the changed entry. The log keeps an error that came with it, for
					// example a refused target ownership.
					log.Warn("Deadline reset stopped, the entry or its window changed", slog.String("instance", instUUID.String()), slog.Any("error", err))
					return nil
				}

				return err
			}

			// Skip queue entries that are still performing sync.
			if state.QueueEntries[instUUID].MigrationStatus != api.MIGRATIONSTATUS_WORKER_DONE {
				return nil
			}

			window := windowsByQueueUUID[instUUID]
			err := d.configureMigratedInstances(ctx, state.QueueEntries[instUUID], window, instance, state.Sources[instUUID], state.Targets[instUUID], state.Batch)
			if err != nil {
				return err
			}

			resultLock.Lock()
			finishedInstances = append(finishedInstances, instUUID)
			resultLock.Unlock()
			return nil
		})
	})
	if checkErr != nil {
		if err != nil {
			log.Error("Failed to reset expired entries after final checks failed", slog.Any("error", err))
		}

		return checkErr
	}

	if err != nil {
		log.Error("Failed to configure migrated instances for all batches", slog.Any("error", err))
	}

	// Remove complete records from the queue cache.
	for _, instanceUUID := range finishedInstances {
		d.queueHandler.RemoveFromCache(instanceUUID)
	}

	// Set fully completed batches to FINISHED state.
	return transaction.Do(ctx, func(ctx context.Context) error {
		for batch := range migrationState {
			entries, err := d.queue.GetAllByBatch(ctx, batch)
			if err != nil {
				return err
			}

			finished := true
			for _, entry := range entries {
				if entry.MigrationStatus != api.MIGRATIONSTATUS_FINISHED {
					finished = false
					break
				}
			}

			if finished {
				_, err := d.batch.UpdateStatusByName(ctx, batch, api.BATCHSTATUS_FINISHED, string(api.BATCHSTATUS_FINISHED))
				if err != nil {
					return fmt.Errorf("Failed to set batch status to %q: %w", api.BATCHSTATUS_FINISHED, err)
				}
			}
		}

		return nil
	})
}

// closeEndedBatches sets each RUNNING batch whose entries all ended to FINISHED (#367): FINISHED, ERROR and CANCELED
// entries with no cleanup or restore left and no owner. The message counts the entries that did not migrate. A batch
// under reset, or with an entry that can still change, stays RUNNING, and one failed batch does not stop the others.
// The caller holds workerLock for reading.
func (d *Daemon) closeEndedBatches(ctx context.Context) error {
	var names []string
	err := transaction.Do(ctx, func(ctx context.Context) error {
		var err error
		names, err = d.batch.GetAllNamesByState(ctx, api.BATCHSTATUS_RUNNING)
		return err
	})
	if err != nil {
		return fmt.Errorf("Failed to get running batches: %w", err)
	}

	var errs []error
	for _, name := range names {
		err := transaction.Do(ctx, func(ctx context.Context) error {
			batch, err := d.batch.GetByName(ctx, name)
			if err != nil {
				return err
			}

			if batch.Status != api.BATCHSTATUS_RUNNING || batch.ResetSince.Valid {
				return nil
			}

			entries, err := d.queue.GetAllByBatch(ctx, name)
			if err != nil {
				return err
			}

			if len(entries) == 0 {
				return nil
			}

			var migrated, failed, canceled int
			for _, entry := range entries {
				if entry.Obligations != 0 || entry.WorkerRecoverySince.Valid || d.owners.Busy(entry.InstanceUUID) != nil {
					return nil
				}

				switch entry.MigrationStatus {
				case api.MIGRATIONSTATUS_FINISHED:
					migrated++
				case api.MIGRATIONSTATUS_ERROR:
					failed++
				case api.MIGRATIONSTATUS_CANCELED:
					canceled++
				default:
					return nil
				}
			}

			message := string(api.BATCHSTATUS_FINISHED)
			if failed != 0 || canceled != 0 {
				message = fmt.Sprintf("Finished: %d of %d migrated, %d failed, %d canceled", migrated, len(entries), failed, canceled)
			}

			_, err = d.batch.UpdateStatusByName(ctx, name, api.BATCHSTATUS_FINISHED, message)
			return err
		})
		if err != nil {
			errs = append(errs, fmt.Errorf("Failed to close batch %q: %w", name, err))
		}
	}

	return errors.Join(errs...)
}

// finalSourceAndTargetChecks performs one final source sync for each instance in the migration state.
// If the instance has changed, the instance record will be updated, new networks will be recorded, and several checks will be performed:
// - Ensure the instance UUID, name, and disks did not change, otherwise place the queue entry into an ERROR state.
// - Ensure the instance can still be placed on the associated target, otherwise place the queue entry into a recoverable CONFLICT state.
//
// An entry whose source VM the final fetch does not verify waits in WORKER_DONE with a visible message: its source VM
// may run again, so its target VM is neither configured nor started (#172). resets are the entries that the caller
// resets at the end of their migration window instead of configuring them: such an entry stays for that reset.
func (d *Daemon) finalSourceAndTargetChecks(ctx context.Context, migrationState queue.BatchMigrationState, resets ...uuid.UUID) error {
	log := slog.With(slog.String("method", "finalSourceAndTargetChecks"))
	existingNetworks := migration.Networks{}
	err := transaction.Do(ctx, func(ctx context.Context) error {
		var err error
		existingNetworks, err = d.network.GetAll(ctx)
		if err != nil {
			return err
		}

		return nil
	})
	if err != nil {
		return err
	}

	instancesByUUID := map[uuid.UUID]migration.Instance{}
	instanceSourceIDs := map[string][]string{}
	sourcesByName := map[string]migration.Source{}
	holds := map[string]string{}
	batchesByInstance := map[uuid.UUID]string{}

	// The requested entries by source and source ID. Source IDs are not unique across instance records, so a returned VM
	// verifies only the one entry that it identifies (#172).
	candidates := map[string]map[string][]uuid.UUID{}
	for batchName, s := range migrationState {
		for _, inst := range s.Instances {
			if s.QueueEntries[inst.UUID].MigrationStatus != api.MIGRATIONSTATUS_WORKER_DONE {
				continue
			}

			batchesByInstance[inst.UUID] = batchName
			instancesByUUID[inst.UUID] = inst
			src := s.Sources[inst.UUID]
			if !validLoginSnapshot(inst.Source, src) {
				holds[inst.Source] = finalCheckStaleMessage
			}

			sourcesByName[inst.Source] = src
			if instanceSourceIDs[inst.Source] == nil {
				instanceSourceIDs[inst.Source] = []string{}
			}

			instanceSourceIDs[inst.Source] = append(instanceSourceIDs[inst.Source], inst.Properties.SourceSpecificID)
			if inst.Source != "" && inst.Properties.SourceSpecificID != "" {
				if candidates[inst.Source] == nil {
					candidates[inst.Source] = map[string][]uuid.UUID{}
				}

				candidates[inst.Source][inst.Properties.SourceSpecificID] = append(candidates[inst.Source][inst.Properties.SourceSpecificID], inst.UUID)
			}
		}
	}

	// Key networks by their source and source ID because imported networks won't have a UUID yet.
	networksBySourceAndID := map[string]map[string]migration.Network{}
	for _, n := range existingNetworks {
		if networksBySourceAndID[n.Source] == nil {
			networksBySourceAndID[n.Source] = map[string]migration.Network{}
		}

		networksBySourceAndID[n.Source][n.SourceSpecificID] = n
	}

	// Get new source information.
	srcInsts := migration.Instances{}
	srcNetworks := migration.Networks{}
	var connected []source.Source
	defer func() {
		for _, s := range connected {
			disconnectSource(ctx, s, "the final source checks")
		}
	}()

	for _, srcName := range slices.Sorted(maps.Keys(instanceSourceIDs)) {
		if holds[srcName] != "" {
			continue
		}

		src := sourcesByName[srcName]
		s, err := source.NewVMSource(src.ToAPI())
		if err != nil {
			return err
		}

		sourceCtx, cancel := context.WithTimeout(ctx, s.Timeout())
		hold, err := d.lockFinalLogin(sourceCtx, src)
		if err != nil {
			cancel()
			return err
		}

		if hold != "" {
			cancel()
			switch hold {
			case blockedLoginRefused:
				holds[srcName] = finalCheckRefusedMessage
			case loginReadFailed:
				log.Warn(loginReadFailed, slog.String("source", srcName))
				holds[srcName] = finalCheckReadFailedMessage
			default:
				holds[srcName] = finalCheckStaleMessage
			}

			continue
		}

		err = s.Connect(sourceCtx)
		if err != nil {
			cancel()
			if d.failedFinalLogin(ctx, src, "final-checks", err) {
				holds[srcName] = finalCheckRefusedMessage
				continue
			}

			return err
		}

		d.privileges.finalLogins.Unlock(srcName)
		connected = append(connected, s)
		insts, networks, warnings, err := s.GetAllVMs(sourceCtx, instanceSourceIDs[srcName]...)
		cancel()
		logFinalWarnings(log, srcName, warnings)
		if err != nil {
			return err
		}

		srcInsts = append(srcInsts, insts...)
		srcNetworks = append(srcNetworks, migration.FilterUsedNetworks(networks, srcInsts)...)
	}

	// Each discovered network that has no stored record gets one provisional UUID for the whole pass, also when its
	// source has no stored networks yet: the placement checks and the records created below use the same identity
	// (#416).
	provisional := map[string]map[string]uuid.UUID{}
	newNetworks := migration.Networks{}
	for i, n := range srcNetworks {
		_, stored := networksBySourceAndID[n.Source][n.SourceSpecificID]
		if stored {
			continue
		}

		id, ok := provisional[n.Source][n.SourceSpecificID]
		if !ok {
			id, err = uuid.NewRandom()
			if err != nil {
				return err
			}

			if provisional[n.Source] == nil {
				provisional[n.Source] = map[string]uuid.UUID{}
			}

			provisional[n.Source][n.SourceSpecificID] = id
			n.UUID = id
			newNetworks = append(newNetworks, n)
		}

		srcNetworks[i].UUID = id
	}

	allNetworks := slices.Concat(existingNetworks, newNetworks)

	// conflictState is the outcome of the checks of one entry. properties is nil when the stored instance record stays as
	// it is. restart asks for a start of the renamed source VM once the ERROR is stored; restartPrefix is the start of
	// its final message.
	type conflictState struct {
		status        api.MigrationStatusType
		message       string
		properties    *api.InstanceProperties
		placement     *api.Placement
		restart       bool
		restartPrefix string
	}

	// How often the fetch returned each source VM: a VM returned more than once verifies no entry (#172).
	returned := map[string]map[string]int{}
	for _, srcInst := range srcInsts {
		if returned[srcInst.Source] == nil {
			returned[srcInst.Source] = map[string]int{}
		}

		returned[srcInst.Source][srcInst.Properties.SourceSpecificID]++
	}

	// The entries that a returned source VM verified: every other requested entry waits (#172).
	checked := map[uuid.UUID]bool{}
	targetDetails := map[string]*target.IncusDetails{}
	targetErrs := map[string]error{}
	// The entries whose target is not reachable in this pass: they stay as they are and are checked again later.
	skipped := map[uuid.UUID]bool{}
	updatedInstances := map[uuid.UUID]conflictState{}
	for _, srcInst := range srcInsts {
		if holds[srcInst.Source] != "" {
			continue
		}

		log := log.With(slog.String("location", srcInst.Properties.Location), slog.String("uuid", srcInst.UUID.String()), slog.String("source", srcInst.Source), slog.String("id", srcInst.Properties.SourceSpecificID))
		key := srcInst.Properties.SourceSpecificID
		oldUUID, ok := finalCheckCandidate(candidates[srcInst.Source][key], srcInst.UUID, returned[srcInst.Source][key])
		if !ok {
			if key != "" && len(candidates[srcInst.Source][key]) == 0 {
				log.Error("Found instance not matching any queue entry")
			}

			continue
		}

		state := migrationState[batchesByInstance[oldUUID]]
		oldInst := state.Instances[oldUUID]

		// Only consider instances that have finished migrating.
		if state.QueueEntries[oldUUID].MigrationStatus != api.MIGRATIONSTATUS_WORKER_DONE {
			continue
		}

		// This entry has a verified source record: every outcome below decides about it (#172).
		checked[oldUUID] = true
		log.Info("Performing final source and target checks")

		// ApplyUpdates won't change the UUID, so check it explicitly and first: the stored record stays, and no power
		// state of the other VM decides anything.
		if oldInst.UUID != srcInst.UUID {
			log.Error("Instance identifying information changed, canceling migration")
			updatedInstances[oldInst.UUID] = conflictState{
				status:  api.MIGRATIONSTATUS_ERROR,
				message: fmt.Sprintf("Instance source UUID has changed (expected %q, found %q). The migrated VM's power state is unknown. Check both VMs before starting either.", oldInst.UUID, srcInst.UUID),
			}

			continue
		}

		// A source VM that runs again after the final copy makes the copy stale: it is left running and the migration
		// stops, whatever the batch status (#17).
		if srcInst.Properties.Running {
			log.Error("Source instance runs again after the final copy, stopping the migration")
			updatedInstances[oldInst.UUID] = conflictState{
				status:  api.MIGRATIONSTATUS_ERROR,
				message: "The source VM is running again after the final copy. Its later writes are not in the copy. The source VM was left running. Check the target state, then cancel and retry.",
			}

			continue
		}

		// updated decides only whether the instance record is stored again: every entry gets the checks below.
		updatedInst, updated := oldInst.ApplyUpdates(srcInst)

		// A changed disk list decides before a changed name: such a source VM is never started again automatically.
		if !slices.Equal(oldInst.Properties.Disks, updatedInst.Properties.Disks) {
			b1, _ := json.Marshal(oldInst.Properties.Disks)
			b2, _ := json.Marshal(updatedInst.Properties.Disks)
			log.Error("Instance identifying information changed, canceling migration", slog.String("old", string(b1)), slog.String("new", string(b2)))
			updatedInstances[oldInst.UUID] = conflictState{
				status:     api.MIGRATIONSTATUS_ERROR,
				message:    fmt.Sprintf("Instance source disks have changed (old: %s) (new: %s). The source VM was left off because its disk list changed after the copy. Start it in vCenter when it is safe, then cancel and retry.", string(b1), string(b2)),
				properties: &updatedInst.Properties,
			}

			continue
		}

		if oldInst.GetName() != updatedInst.GetName() {
			log.Error("Instance identifying information changed, canceling migration")
			prefix := fmt.Sprintf("Instance source name has changed (expected %q, found %q).", oldInst.GetName(), updatedInst.GetName())
			conflict := conflictState{
				status:     api.MIGRATIONSTATUS_ERROR,
				message:    prefix + " " + sourceLeftOffMessage,
				properties: &updatedInst.Properties,
			}

			// The power state at the start of the migration decides: the refreshed source VM is off by now.
			if state.QueueEntries[oldInst.UUID].ShouldRestoreSource() {
				conflict.message = prefix + " " + sourceRestartPendingMessage
				conflict.restart = true
				conflict.restartPrefix = prefix
			}

			updatedInstances[oldInst.UUID] = conflict
			continue
		}

		var properties *api.InstanceProperties
		if updated {
			properties = &updatedInst.Properties
		}

		windows := migration.Windows{}
		for _, w := range state.Windows {
			windows = append(windows, w)
		}

		oldPlacement := state.QueueEntries[updatedInst.UUID].Placement
		usedNetworks := migration.FilterUsedNetworks(allNetworks, migration.Instances{updatedInst})
		log.Info("Recomputing placement", slog.Bool("use_scriptlet", state.Batch.Config.PlacementScriptlet != ""))
		newPlacement, err := d.batch.DeterminePlacement(ctx, updatedInst, usedNetworks, state.Batch, windows)
		if err != nil {
			// The copy is complete: a placement that can not be computed again keeps the stored one, and the target check
			// below decides. A CONFLICT here would leave the source VM off (#265).
			log.Warn("Instance placement determination failed, keeping the stored placement", slog.Any("error", err))
			newPlacement = &oldPlacement
		}

		replacePlacement, destinationChanged := finalPlacementUpdate(oldPlacement, *newPlacement)
		if destinationChanged {
			// The copy is complete on the stored destination: the whole stored placement stays, and the target check below
			// decides (#265).
			log.Warn("Instance placement determination changed after the final copy, keeping the original placement",
				slog.String("old_target", oldPlacement.TargetName), slog.String("new_target", newPlacement.TargetName),
				slog.String("old_project", oldPlacement.TargetProject), slog.String("new_project", newPlacement.TargetProject),
				slog.Any("old_storage_pools", oldPlacement.StoragePools), slog.Any("new_storage_pools", newPlacement.StoragePools),
				slog.Any("old_networks", oldPlacement.Networks), slog.Any("new_networks", newPlacement.Networks))
		} else if replacePlacement != nil {
			log.Info("Placement contains new networks")
		}

		targetName := state.Targets[oldInst.UUID].Name
		details, ok := targetDetails[targetName]
		if !ok {
			// A target that is not reachable concerns its own entries only: they wait for a later pass.
			targetErr := targetErrs[targetName]
			if targetErr == nil {
				details, targetErr = fetchTargetDetails(ctx, state.Targets[oldInst.UUID])
			}

			if targetErr != nil {
				log.Warn("Target is not reachable; the instance is checked again in a later pass", slog.String("target", targetName), slog.Any("error", targetErr))
				targetErrs[targetName] = targetErr
				skipped[oldInst.UUID] = true
				continue
			}

			targetDetails[targetName] = details
		}

		q := state.QueueEntries[oldInst.UUID]
		if replacePlacement != nil {
			q.Placement = *replacePlacement
		}

		err = target.CanPlaceInstance(ctx, details, q, updatedInst.ToAPI(), state.Batch.ToAPI(windows))
		if err != nil {
			log.Warn("Instance cannot be placed", slog.Bool("blocking", !state.Batch.Defaults.ForceConflictResolution), slog.Any("error", err))
			if state.Batch.Defaults.ForceConflictResolution {
				log.Info("Using previous instance configuration to force conflict resolution")
				continue
			}

			updatedInstances[oldInst.UUID] = conflictState{
				status:     api.MIGRATIONSTATUS_CONFLICT,
				message:    fmt.Sprintf("Instance can no longer be placed on the target: %v. %s", err, finalConflictRemedy),
				properties: properties,
				placement:  replacePlacement,
			}

			continue
		}

		// If we got this far, just store what changed, with no conflict or error.
		if properties != nil || replacePlacement != nil {
			updatedInstances[oldInst.UUID] = conflictState{properties: properties, placement: replacePlacement}
		}
	}

	// An entry without a verified source record waits in WORKER_DONE with a visible message; an entry that the caller
	// resets stays for that reset, which never configures it. A verified entry that showed the waiting message gets the
	// pending message back. A message that can not be stored changes no decision (#172).
	resetting := map[uuid.UUID]bool{}
	for _, id := range resets {
		resetting[id] = true
	}

	for _, id := range slices.SortedFunc(maps.Keys(instancesByUUID), func(a uuid.UUID, b uuid.UUID) int { return slices.Compare(a[:], b[:]) }) {
		inst := instancesByUUID[id]
		batchName := batchesByInstance[id]
		state := migrationState[batchName]
		q := state.QueueEntries[id]
		if !checked[id] && !resetting[id] {
			skipped[id] = true
		}

		message := holds[inst.Source]
		if checked[id] {
			switch q.MigrationStatusMessage {
			case finalCheckHoldMessage, finalCheckRefusedMessage, finalCheckStaleMessage, finalCheckReadFailedMessage:
				message = finalCheckRecoveredMessage
			default:
				continue
			}
		} else if message == "" {
			reason := "not returned"
			switch {
			case inst.Properties.SourceSpecificID == "":
				reason = "empty source ID"
			case returned[inst.Source][inst.Properties.SourceSpecificID] > 0:
				reason = "no single match"
			}

			log.Warn("The final source check did not verify the source VM, the entry waits", slog.String("uuid", id.String()), slog.String("source", inst.Source), slog.String("id", inst.Properties.SourceSpecificID), slog.String("reason", reason))
			message = finalCheckHoldMessage
		}

		if q.MigrationStatusMessage == message {
			continue
		}

		stored, err := d.setFinalCheckMessage(ctx, q, message)
		if err != nil {
			log.Warn("Could not store the message of the final source check", slog.String("uuid", id.String()), slog.Any("error", err))
			continue
		}

		if stored != nil {
			state.QueueEntries[id] = *stored
			migrationState[batchName] = state
		}
	}

	// An entry that waits for a later pass updates nothing now.
	for id := range skipped {
		delete(updatedInstances, id)
	}

	// Each entry is stored in its own transaction, in a stable order: a failed write concerns its own entry only, and
	// networks, records and queue entries are published only after their commit (#416). An entry whose outcome is not
	// stored as decided is not configured in this pass.
	var restart []uuid.UUID
	for _, id := range slices.SortedFunc(maps.Keys(updatedInstances), func(a uuid.UUID, b uuid.UUID) int { return slices.Compare(a[:], b[:]) }) {
		data := updatedInstances[id]
		batchName := batchesByInstance[id]
		state := migrationState[batchName]
		q := state.QueueEntries[id]
		log := log.With(slog.String("uuid", id.String()))

		// The candidate record has its own NICs, with the UUIDs of the stored or the provisional networks.
		var inst migration.Instance
		if data.properties != nil {
			inst = instancesByUUID[id]
			inst.Properties = *data.properties
			inst.Properties.NICs = slices.Clone(inst.Properties.NICs)
			for i, nic := range inst.Properties.NICs {
				if nic.UUID != uuid.Nil {
					continue
				}

				network, ok := networksBySourceAndID[inst.Source][nic.SourceSpecificID]
				if ok {
					inst.Properties.NICs[i].UUID = network.UUID
					continue
				}

				provisionalID, ok := provisional[inst.Source][nic.SourceSpecificID]
				if ok {
					inst.Properties.NICs[i].UUID = provisionalID
				}
			}

			// A record that the instance validation refuses is an outcome of this entry: its decided status stays, and
			// a success becomes a CONFLICT with the reason. Only the status is stored.
			err := inst.Validate()
			if err != nil {
				log.Warn("The final checks could not store the instance record", slog.Any("error", err))
				skipped[id] = true
				status, message := data.status, data.message
				if message == "" {
					status = api.MIGRATIONSTATUS_CONFLICT
					message = fmt.Sprintf(finalRecordRefusedMessage, err)
				}

				var stored *migration.QueueEntry
				err = transaction.Do(ctx, func(ctx context.Context) error {
					current, err := d.queue.GetByInstanceUUID(ctx, id)
					if err != nil {
						return err
					}

					// The fallback writes only over the entry that this pass checked.
					if current.MigrationStatus != api.MIGRATIONSTATUS_WORKER_DONE || current.BatchName != q.BatchName || current.SecretToken != q.SecretToken || current.ImportStage != q.ImportStage {
						return fmt.Errorf("The queue entry changed during the final checks: %w", migration.ErrOperationNotPermitted)
					}

					stored, err = d.queue.UpdateStatusByUUID(ctx, id, status, message, current.ImportStage, current.GetWindowName())
					return err
				})
				if err != nil {
					log.Error("Could not confirm that the outcome of the refused instance record was stored; the entry is withheld from this pass", slog.Any("error", err))
					continue
				}

				state.QueueEntries[id] = *stored
				migrationState[batchName] = state
				if data.restart {
					restart = append(restart, id)
				}

				continue
			}
		}

		var created migration.Networks
		var stored *migration.QueueEntry
		err := transaction.Do(ctx, func(ctx context.Context) error {
			created = nil
			stored = nil
			if data.properties != nil {
				for _, n := range migration.FilterUsedNetworks(srcNetworks, migration.Instances{inst}) {
					_, ok := networksBySourceAndID[n.Source][n.SourceSpecificID]
					if ok || slices.ContainsFunc(created, func(c migration.Network) bool {
						return c.Source == n.Source && c.SourceSpecificID == n.SourceSpecificID
					}) {
						continue
					}

					log.Info("Creating new detected network record", slog.String("network", n.Location))
					network, err := d.network.Create(ctx, n)
					if err != nil {
						return err
					}

					created = append(created, network)
				}

				log.Info("Updating instance record")
				err := d.instance.Update(ctx, &inst, true)
				if err != nil {
					return err
				}
			}

			if data.message != "" {
				log.Info("Updating queue migration status", slog.String("status", string(data.status)))
				entry, err := d.queue.UpdateStatusByUUID(ctx, id, data.status, data.message, q.ImportStage, q.GetWindowName())
				if err != nil {
					return err
				}

				stored = entry
			}

			if data.placement != nil {
				log.Info("Updating queue placement")
				entry, err := d.queue.UpdatePlacementByUUID(ctx, id, *data.placement)
				if err != nil {
					return err
				}

				stored = entry
			}

			return nil
		})
		if err != nil {
			log.Warn("Could not confirm that the final check outcome was stored; the entry is withheld from this pass", slog.Any("error", err))
			skipped[id] = true
			continue
		}

		for _, n := range created {
			if networksBySourceAndID[n.Source] == nil {
				networksBySourceAndID[n.Source] = map[string]migration.Network{}
			}

			networksBySourceAndID[n.Source][n.SourceSpecificID] = n
		}

		if data.properties != nil {
			state.Instances[id] = inst
		}

		if stored != nil {
			state.QueueEntries[id] = *stored
		}

		migrationState[batchName] = state
		if data.restart {
			restart = append(restart, id)
		}
	}

	// The stored ERROR of a renamed source VM that ran at the start of the migration asks for a start of that VM. Each
	// attempt concerns its own entry and only logs its failures.
	for _, id := range restart {
		d.restartRenamedSource(ctx, migrationState, batchesByInstance[id], instancesByUUID[id], updatedInstances[id].restartPrefix)
	}

	// Unreachable targets and changed inputs wait for a later pass.
	if len(skipped) > 0 {
		keep := map[uuid.UUID]bool{}
		for _, state := range migrationState {
			for instUUID := range state.QueueEntries {
				if !skipped[instUUID] {
					keep[instUUID] = true
				}
			}
		}

		keepEntries(migrationState, keep)
	}

	return nil
}

// finalCheckCandidate returns the one requested entry that a returned source VM verifies: the only entry of its key, or
// among several entries of the key the only one with its UUID. A VM that the fetch returned more than once verifies
// no entry (#172).
func finalCheckCandidate(entries []uuid.UUID, returnedUUID uuid.UUID, returnedCount int) (uuid.UUID, bool) {
	if returnedCount != 1 {
		return uuid.Nil, false
	}

	if len(entries) == 1 {
		return entries[0], true
	}

	var match uuid.UUID
	found := 0
	for _, id := range entries {
		if id == returnedUUID {
			match = id
			found++
		}
	}

	return match, found == 1
}

// logFinalWarnings logs the warnings of a final source fetch by type and message count, without their text. A VM that
// a warning concerns is held by its absence from the fetch, never by the warning (#172).
func logFinalWarnings(log *slog.Logger, srcName string, warnings migration.Warnings) {
	counts := map[api.WarningType]int{}
	for _, w := range warnings {
		counts[w.Type] += len(w.Messages)
	}

	for _, t := range slices.Sorted(maps.Keys(counts)) {
		log.Warn("The final source check returned warnings", slog.String("source", srcName), slog.String("type", string(t)), slog.Int("messages", counts[t]))
	}
}

// setFinalCheckMessage stores message as the status message of the WORKER_DONE entry q of the final checks, and
// nothing else: the entry must still be the one that the pass read, with the message that the pass read. It returns
// the stored entry, or nil when the entry already has the message (#172).
func (d *Daemon) setFinalCheckMessage(ctx context.Context, q migration.QueueEntry, message string) (*migration.QueueEntry, error) {
	var stored *migration.QueueEntry
	err := transaction.Do(ctx, func(ctx context.Context) error {
		stored = nil
		current, err := d.queue.GetByInstanceUUID(ctx, q.InstanceUUID)
		if err != nil {
			return err
		}

		if current.MigrationStatusMessage == message {
			return nil
		}

		if current.MigrationStatus != api.MIGRATIONSTATUS_WORKER_DONE || !sameDeadlineEntry(*current, q) || current.MigrationStatusMessage != q.MigrationStatusMessage {
			return fmt.Errorf("The queue entry changed during the final checks: %w", migration.ErrOperationNotPermitted)
		}

		current.MigrationStatusMessage = message
		err = d.queue.Update(ctx, current)
		if err != nil {
			return err
		}

		stored = current
		return nil
	})
	if err != nil {
		return nil, err
	}

	return stored, nil
}

// The status messages of a WORKER_DONE entry whose source VM the final checks could not verify, and of one whose
// source VM they verified again (#172).
const (
	finalCheckHoldMessage      = "The final source check could not verify this VM. Target cutover is on hold. The manager checks again automatically. Check the VM and source inventory access. If the VM was deleted, moved or re-registered, verify both VMs before canceling. Cancellation or a migration-window reset may restart the source VM."
	finalCheckRecoveredMessage = "Final migration checks pending."

	finalCheckLoginSuffix       = " Target cutover is on hold. The manager checks again automatically. Verify both VMs before canceling. Cancellation or a migration-window reset may restart the source VM."
	finalCheckRefusedMessage    = blockedLoginRefused + finalCheckLoginSuffix
	finalCheckStaleMessage      = loginStale + finalCheckLoginSuffix
	finalCheckReadFailedMessage = loginReadFailed + finalCheckLoginSuffix
)

// finalPlacementUpdate decides the placement of a completed copy from its stored and its newly computed placement. A
// changed destination (target, project or storage pools) keeps the whole stored placement, network mappings
// included. Changed network mappings alone replace only those, on a copy of the stored placement, so its power state
// at the start of the migration stays. The result is nil when the stored placement stays as it is.
func finalPlacementUpdate(stored api.Placement, computed api.Placement) (replace *api.Placement, destinationChanged bool) {
	if stored.TargetName != computed.TargetName || stored.TargetProject != computed.TargetProject || !maps.Equal(stored.StoragePools, computed.StoragePools) {
		return nil, true
	}

	if maps.Equal(stored.Networks, computed.Networks) {
		return nil, false
	}

	stored.Networks = computed.Networks
	return &stored, false
}

// finalConflictRemedy ends every CONFLICT of the final checks: the copy is complete and the source VM is off.
const finalConflictRemedy = "The source VM is off and stays off so that the completed copy stays current. Fix the cause and resolve to retry the final checks. When the checks pass, the migration proceeds to its final steps unless the manager had already detected that the migration window had ended. In that case, the manager tries to reset the migration for the next window and to restart the source VM if it was initially running. Or cancel to request a source restart."

// finalRecordRefusedMessage is the CONFLICT of an entry whose checks passed, but whose instance record the validation
// refuses.
const finalRecordRefusedMessage = "The final checks could not store this VM: %v. " + finalConflictRemedy

// The result sentences of the ERROR of a renamed source VM.
const (
	sourceLeftOffMessage           = "The source VM was left off because it was off when the migration started."
	sourceRestartPendingMessage    = "The source VM was off at the final check. The restart outcome is not yet confirmed. Check both VMs before starting either."
	sourceRestartedMessage         = "The source VM was started again."
	sourceRestartFailedMessage     = "Starting the source VM failed: %v; check its power state."
	sourceTargetUnconfirmedMessage = "The source VM was not started because the target state could not be confirmed."
)

// restartRenamedSource completes the stored ERROR of a renamed source VM that ran at the start of the migration: it
// starts the source VM again only when the target still runs the migration worker, then stores the outcome in the
// message. original is the instance record before the final checks, with the stored name. Failures are logged and
// concern this entry only; a failed message write does not start the source VM again.
func (d *Daemon) restartRenamedSource(ctx context.Context, migrationState queue.BatchMigrationState, batchName string, original migration.Instance, prefix string) {
	log := slog.With(slog.String("method", "restartRenamedSource"), slog.String("location", original.Properties.Location), slog.String("uuid", original.UUID.String()))
	state := migrationState[batchName]
	q := state.QueueEntries[original.UUID]
	if !q.ShouldRestoreSource() {
		return
	}

	result := sourceTargetUnconfirmedMessage
	workerState, err := inspectRenamedTarget(ctx, state.Targets[original.UUID], original, q)
	if err != nil || workerState != targetWorker {
		log.Warn("Target state not confirmed, the source VM is not started", slog.Int("state", int(workerState)), slog.Any("error", err))
	} else {
		err = recoverWorkerSource(ctx, d, original.UUID)
		if err != nil {
			log.Error("Failed to start the renamed source VM again", slog.Any("error", err))
			result = fmt.Sprintf(sourceRestartFailedMessage, err)
		} else {
			result = sourceRestartedMessage
		}
	}

	writeCtx, cancel := context.WithTimeout(ctx, workerRecoveryLookupTimeout)
	defer cancel()

	updated, err := d.queue.UpdateStatusByUUID(writeCtx, original.UUID, api.MIGRATIONSTATUS_ERROR, prefix+" "+result, q.ImportStage, q.GetWindowName())
	if err != nil {
		log.Error("Failed to store the outcome of the source VM start", slog.String("outcome", result), slog.Any("error", err))
		return
	}

	state.QueueEntries[original.UUID] = *updated
	migrationState[batchName] = state
}

// inspectRenamedTarget classifies the target VM of an entry under its stored name, within the target timeout.
func inspectRenamedTarget(ctx context.Context, t migration.Target, original migration.Instance, q migration.QueueEntry) (workerDoneState, error) {
	it, err := target.NewTarget(t.ToAPI())
	if err != nil {
		return targetUnknown, err
	}

	ctx, cancel := context.WithTimeout(ctx, it.Timeout())
	defer cancel()

	err = it.Connect(ctx)
	if err != nil {
		return targetUnknown, err
	}

	defer func() { _ = it.Disconnect(ctx) }()

	err = it.SetProject(q.Placement.TargetProject)
	if err != nil {
		return targetUnknown, err
	}

	state, err := inspectWorkerDoneTarget(it, original, q)
	return inspectionAnswer(ctx, time.Now(), state, err)
}

// inspectionAnswer keeps the answer of a target inspection only when it completed before the deadline of ctx. An answer
// that completed at or after the deadline is targetUnknown, also when the timer has not cancelled ctx yet.
func inspectionAnswer(ctx context.Context, completed time.Time, state workerDoneState, err error) (workerDoneState, error) {
	if ctx.Err() != nil {
		return targetUnknown, errors.Join(err, ctx.Err())
	}

	deadline, ok := ctx.Deadline()
	if ok && !completed.Before(deadline) {
		return targetUnknown, errors.Join(err, context.DeadlineExceeded)
	}

	return state, err
}

func shouldRetryPostMigration(err error, retries int, limit int) bool {
	return !errors.Is(err, target.ErrOwnershipRefused) && retries < limit
}

type workerDoneState int

const (
	targetUnknown workerDoneState = iota
	targetWorker
	targetFinalized
	targetUnsure
	targetRefused
)

// inspectWorkerDoneTarget classifies a single, ownership-checked snapshot of the target.
func inspectWorkerDoneTarget(it target.Target, i migration.Instance, q migration.QueueEntry) (workerDoneState, error) {
	vm, err := ownedWorker(it, i.GetName(), q, "finalize")
	if errors.Is(err, target.ErrOwnershipRefused) {
		return targetRefused, err
	}

	if err != nil {
		return targetUnknown, err
	}

	if vm == nil {
		return targetUnknown, fmt.Errorf("Target instance %q not found", i.GetName())
	}

	_, ok := vm.Devices[util.WorkerDevice(i.GetArchitecture())]
	if ok {
		return targetWorker, nil
	}

	if vm.StatusCode == incusAPI.Running || !q.Placement.Running {
		return targetFinalized, nil
	}

	return targetUnsure, nil
}

// configureMigratedInstances leaves retryable failures in WORKER_DONE for the next pass.
func (d *Daemon) configureMigratedInstances(ctx context.Context, q migration.QueueEntry, w migration.Window, i migration.Instance, s migration.Source, t migration.Target, batch migration.Batch) (_err error) {
	log := slog.With(
		slog.String("method", "configureMigratedInstances"),
		slog.String("target", t.Name),
		slog.String("batch", batch.Name),
		slog.String("instance", i.Properties.Location),
		slog.String("source", i.Source),
	)

	log.Info("Finalizing target instance")
	var it target.Target
	var state workerDoneState
	var configured bool

	reverter := revert.New()
	reverter.Add(func() {
		log := log.With(slog.String("revert", "set instance failed"))
		if _err == nil {
			return
		}

		if configured {
			state = targetFinalized
		} else if errors.Is(_err, target.ErrOwnershipRefused) {
			state = targetRefused
		}

		// The retry budget is in memory. Restarting the daemon resets it.
		ended := w.Ended()
		if !ended && (state == targetWorker || state == targetUnknown) {
			numRetries := d.instance.GetPostMigrationRetries(i.UUID)
			if shouldRetryPostMigration(_err, numRetries, batch.Config.PostMigrationRetries) {
				d.instance.RecordPostMigrationRetry(i.UUID)
				log.Error("Instance failed post-migration steps, retrying", logger.Err(_err), slog.Int("retry_count", numRetries), slog.Int("max_retries", batch.Config.PostMigrationRetries))
				return
			}
		}

		// A failed setter may already have updated or started the VM. Only a
		// fresh, owned worker can justify switching the source back on.
		if state == targetWorker && q.ShouldRestoreSource() {
			var err error
			state, err = inspectWorkerDoneTarget(it, i, q)
			if err != nil {
				_err = errors.Join(_err, err)
			}
		}

		errString := _err.Error()
		switch state {
		case targetFinalized:
			errString = "target configured; verify manually: " + errString
		case targetUnsure:
			errString = "target has no worker device and is not running; verify manually: " + errString
		}

		// Leave ordinary failures at the deadline for the window reset.
		if !ended || (state != targetWorker && state != targetUnknown) {
			_, err := d.queue.UpdateStatusByUUID(ctx, i.UUID, api.MIGRATIONSTATUS_ERROR, errString, migration.IMPORTSTAGE_BACKGROUND, q.GetWindowName())
			if err != nil {
				log.Error("Failed to update instance status", slog.Any("status", api.MIGRATIONSTATUS_ERROR), logger.Err(err))
			}
		}

		if state != targetWorker || !q.ShouldRestoreSource() {
			return
		}

		const restartFailed = " The manager did not restart the source VM after the final migration step failed. Check both VMs before starting either."
		if !validLoginSnapshot(i.Source, s) {
			log.Error(loginStale + restartFailed)
			return
		}

		is, err := source.NewVMSource(s.ToAPI())
		if err != nil {
			log.Error("Failed to establish source-specific type to restart VM after migration failure", logger.Err(err))
			return
		}

		loginCtx, cancelLogin := context.WithTimeout(ctx, is.Timeout())
		hold, err := d.lockFinalLogin(loginCtx, s)
		if err != nil {
			cancelLogin()
			log.Error("Failed to connect to source to restart VM after migration failure", logger.Err(err))
			return
		}

		if hold != "" {
			cancelLogin()
			switch hold {
			case blockedLoginRefused:
				log.Error(blockedLoginRefused + restartFailed)
			case loginReadFailed:
				log.Error(loginReadFailed + restartFailed)
			default:
				log.Error(loginStale + restartFailed)
			}

			return
		}

		err = is.Connect(loginCtx)
		if err != nil {
			cancelLogin()
			if d.failedFinalLogin(ctx, s, "post-migration-revert", err) {
				log.Error(blockedLoginRefused + restartFailed)
				return
			}

			log.Error("Failed to connect to source to restart VM after migration failure", logger.Err(err))
			return
		}

		d.privileges.finalLogins.Unlock(s.Name)
		defer cancelLogin()
		defer disconnectSource(ctx, is, "a source VM restart after a failed migration")

		powerCtx, cancelPower := context.WithTimeout(ctx, is.Timeout())
		err = is.PowerOnVM(powerCtx, i.UUID)
		cancelPower()
		if err != nil {
			log.Error("Failed to restart VM after migration failure", logger.Err(err))
			return
		}
	})

	it, err := target.NewTarget(t.ToAPI())
	if err != nil {
		defer reverter.Fail()
		return fmt.Errorf("Failed to construct target %q: %w", t.Name, err)
	}

	timeoutCtx, cancel := context.WithTimeout(ctx, it.Timeout())
	defer cancel()
	// Released after the reverter has inspected the target: deferred calls run last in, first out.
	defer disconnectTarget(ctx, it)
	defer reverter.Fail() // Inspect before canceling the target connection.

	// Connect to the target.
	err = it.Connect(timeoutCtx)
	if err != nil {
		return fmt.Errorf("Failed to connect to target %q: %w", it.GetName(), err)
	}

	// Set the project.
	err = it.SetProject(q.Placement.TargetProject)
	if err != nil {
		return fmt.Errorf("Failed to set target %q project %q: %w", it.GetName(), q.Placement.TargetProject, err)
	}

	state, err = inspectWorkerDoneTarget(it, i, q)
	if err != nil {
		return fmt.Errorf("Failed to inspect instance %q on target %q: %w", i.GetName(), it.GetName(), err)
	}

	switch state {
	case targetFinalized:
		// A previous attempt already configured the VM. Only the queue write remains.
	case targetWorker:
		err = it.SetPostMigrationVMConfig(timeoutCtx, i, q)
		if err != nil {
			return fmt.Errorf("Failed to update post-migration config for instance %q in %q: %w", i.GetName(), it.GetName(), err)
		}

		configured = true
	default:
		return fmt.Errorf("Cannot confirm finalization of instance %q on target %q", i.GetName(), it.GetName())
	}

	// Update the instance status to finished, and remove its migration window.
	_, err = d.queue.UpdateStatusByUUID(ctx, i.UUID, api.MIGRATIONSTATUS_FINISHED, string(api.MIGRATIONSTATUS_FINISHED), q.ImportStage, nil)
	if err != nil {
		return fmt.Errorf("Failed to update instance status to %q: %w", api.MIGRATIONSTATUS_FINISHED, err)
	}

	reverter.Success()

	return nil
}
