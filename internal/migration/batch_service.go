package migration

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"time"

	"github.com/google/uuid"
	incusScriptlet "github.com/lxc/incus/v7/shared/scriptlet"

	"github.com/FuturFusion/migration-manager/internal/scriptlet"
	"github.com/FuturFusion/migration-manager/internal/transaction"
	"github.com/FuturFusion/migration-manager/internal/util"
	"github.com/FuturFusion/migration-manager/shared/api"
)

type batchService struct {
	repo     BatchRepo
	queue    QueueRepo
	instance InstanceService

	// owners holds the temporary owners of instances. A nil registry holds no owners.
	owners *EntryOwners

	scriptletLoader *incusScriptlet.Loader
}

var _ BatchService = &batchService{}

// BatchServiceOption configures a batch service.
type BatchServiceOption func(s *batchService)

// WithBatchEntryOwners gives the batch service the owner registry that it shares with the queue and instance services.
func WithBatchEntryOwners(owners *EntryOwners, queue QueueRepo) BatchServiceOption {
	return func(s *batchService) {
		s.owners = owners
		s.queue = queue
	}
}

func NewBatchService(repo BatchRepo, instance InstanceService, opts ...BatchServiceOption) batchService {
	batchSvc := batchService{
		repo:     repo,
		instance: instance,

		scriptletLoader: incusScriptlet.NewLoader(),
	}

	for _, opt := range opts {
		opt(&batchSvc)
	}

	return batchSvc
}

func (s batchService) Create(ctx context.Context, batch Batch) (Batch, error) {
	err := batch.Validate()
	if err != nil {
		return Batch{}, err
	}

	err = transaction.Do(ctx, func(ctx context.Context) error {
		var err error

		batch.ID, err = s.repo.Create(ctx, batch)
		if err != nil {
			return fmt.Errorf("Failed to create batch: %w", err)
		}

		return s.UpdateInstancesAssignedToBatch(ctx, batch)
	})
	if err != nil {
		return Batch{}, err
	}

	if batch.Config.PlacementScriptlet != "" {
		err := scriptlet.BatchPlacementSet(s.scriptletLoader, batch.Config.PlacementScriptlet, batch.Name)
		if err != nil {
			return Batch{}, err
		}
	}

	return batch, nil
}

func (s batchService) GetAll(ctx context.Context) (Batches, error) {
	return s.repo.GetAll(ctx)
}

func (s batchService) GetAllByState(ctx context.Context, status api.BatchStatusType) (Batches, error) {
	return s.repo.GetAllByState(ctx, status)
}

func (s batchService) GetAllNames(ctx context.Context) ([]string, error) {
	return s.repo.GetAllNames(ctx)
}

func (s batchService) GetAllNamesByState(ctx context.Context, status api.BatchStatusType) ([]string, error) {
	return s.repo.GetAllNamesByState(ctx, status)
}

func (s batchService) GetByName(ctx context.Context, name string) (*Batch, error) {
	if name == "" {
		return nil, fmt.Errorf("Batch name cannot be empty: %w", ErrOperationNotPermitted)
	}

	return s.repo.GetByName(ctx, name)
}

// canUpdateRunningBatch returns an error if the modified batch cannot be committed because the batch is already running.
// - Placement and instance filtering cannot be modified for a running batch.
// - Constraints that match to queue entries that have already entered final import cannot be added or removed.
func (s batchService) canUpdateRunningBatch(ctx context.Context, queueSvc QueueService, newBatch Batch, oldBatch Batch) error {
	if oldBatch.Status == api.BATCHSTATUS_DEFINED {
		return nil
	}

	// Check additions first to preserve error precedence, then removals in their original order.
	var constraintsToCheck []api.BatchConstraint
	if !slices.Equal(oldBatch.Constraints, newBatch.Constraints) {
		addDifference := func(from, other []api.BatchConstraint) {
			for _, c := range from {
				if !slices.Contains(other, c) && !slices.Contains(constraintsToCheck, c) {
					constraintsToCheck = append(constraintsToCheck, c)
				}
			}
		}

		addDifference(newBatch.Constraints, oldBatch.Constraints)
		addDifference(oldBatch.Constraints, newBatch.Constraints)
	}

	queueEntries, err := queueSvc.GetAllByBatch(ctx, oldBatch.Name)
	if err != nil {
		return fmt.Errorf("Failed to get queue entries for batch %q: %w", oldBatch.Name, err)
	}

	// Keep the agent policy stable between worker validation and guest configuration.
	agentChanged := !reflect.DeepEqual(api.ResolveIncusAgentConfig(nil, oldBatch.Config.IncusAgent), api.ResolveIncusAgentConfig(nil, newBatch.Config.IncusAgent))
	if agentChanged && slices.ContainsFunc(queueEntries, func(q QueueEntry) bool { return q.IsMigrating() || q.IsCommitted() }) {
		return fmt.Errorf("Cannot modify Incus agent settings of batch %q during migration: %w", oldBatch.Name, ErrOperationNotPermitted)
	}

	if len(constraintsToCheck) > 0 {
		instances, err := s.instance.GetAllByBatch(ctx, oldBatch.Name)
		if err != nil {
			return fmt.Errorf("Failed to get instances for batch %q: %w", oldBatch.Name, err)
		}

		queueMap := make(map[uuid.UUID]QueueEntry, len(queueEntries))
		for _, q := range queueEntries {
			queueMap[q.InstanceUUID] = q
		}

		for _, c := range constraintsToCheck {
			for _, inst := range instances {
				match, err := inst.MatchesCriteria(c.IncludeExpression, false)
				if err != nil {
					return fmt.Errorf("Failed to check constraint %q against instance %q: %w", c.IncludeExpression, inst.Properties.Location, err)
				}

				if match {
					q, ok := queueMap[inst.UUID]
					if !ok {
						continue
					}

					if q.IsCommitted() {
						return fmt.Errorf("Matching constraint %q cannot be modified for committed queue entry with status %q: %w", c.IncludeExpression, q.MigrationStatus, ErrOperationNotPermitted)
					}
				}
			}
		}
	}

	if oldBatch.Name != newBatch.Name {
		return fmt.Errorf("Cannot rename running batch %q: %w", oldBatch.Name, ErrOperationNotPermitted)
	}

	if oldBatch.Defaults.Placement.StoragePool != newBatch.Defaults.Placement.StoragePool ||
		oldBatch.Defaults.Placement.Target != newBatch.Defaults.Placement.Target ||
		oldBatch.Defaults.Placement.TargetProject != newBatch.Defaults.Placement.TargetProject ||
		!slices.Equal(oldBatch.Defaults.MigrationNetwork, newBatch.Defaults.MigrationNetwork) {
		return fmt.Errorf("Cannot modify placement of running batch %q: %w", oldBatch.Name, ErrOperationNotPermitted)
	}

	// Don't allow editing the scriptlet unless we're sure no queue entry is about to use it. Conflicts will never self-resolve so allow those.
	anyWithoutPlacement := slices.ContainsFunc(queueEntries, func(q QueueEntry) bool {
		return q.StatusBeforePlacement() && q.MigrationStatus != api.MIGRATIONSTATUS_CONFLICT
	})

	if oldBatch.Config.PlacementScriptlet != newBatch.Config.PlacementScriptlet && anyWithoutPlacement {
		return fmt.Errorf("Cannot modify placement scriptlet of batch %q while queue entries have not finalized their placement: %w", oldBatch.Name, ErrOperationNotPermitted)
	}

	if oldBatch.IncludeExpression != newBatch.IncludeExpression {
		return fmt.Errorf("Cannot modify include expression of running batch %q: %w", oldBatch.Name, ErrOperationNotPermitted)
	}

	return nil
}

func (s batchService) Update(ctx context.Context, queueSvc QueueService, name string, batch *Batch) error {
	// Reset batch state in testing mode.
	if util.InTestingMode() {
		batch.Status = api.BATCHSTATUS_DEFINED
		batch.StatusMessage = string(api.BATCHSTATUS_DEFINED)
		batch.StartDate = time.Time{}
	}

	err := batch.Validate()
	if err != nil {
		return err
	}

	var updateScriptlet bool
	err = transaction.Do(ctx, func(ctx context.Context) error {
		oldBatch, err := s.repo.GetByName(ctx, name)
		if err != nil {
			return err
		}

		err = oldBatch.CheckReset(ctx, s.owners, s.queue)
		if err != nil {
			return err
		}

		if oldBatch.Status != api.BATCHSTATUS_DEFINED && !util.InTestingMode() {
			err := s.canUpdateRunningBatch(ctx, queueSvc, *batch, *oldBatch)
			if err != nil {
				return err
			}
		}

		err = s.repo.Update(ctx, name, *batch)
		if err != nil {
			return err
		}

		// Only modify instances and placement if the batch is defined.
		if oldBatch.Status == api.BATCHSTATUS_DEFINED || util.InTestingMode() {
			if oldBatch.Config.PlacementScriptlet != batch.Config.PlacementScriptlet && batch.Config.PlacementScriptlet != "" {
				updateScriptlet = true
			}

			return s.UpdateInstancesAssignedToBatch(ctx, *batch)
		}

		return nil
	})
	if err != nil {
		return err
	}

	if updateScriptlet {
		err := scriptlet.BatchPlacementSet(s.scriptletLoader, batch.Config.PlacementScriptlet, batch.Name)
		if err != nil {
			return err
		}
	}

	return nil
}

func (s batchService) UpdateStatusByName(ctx context.Context, name string, status api.BatchStatusType, statusMessage string) (*Batch, error) {
	var batch *Batch
	err := transaction.Do(ctx, func(ctx context.Context) error {
		var err error
		batch, err = s.repo.GetByName(ctx, name)
		if err != nil {
			return err
		}

		err = batch.CheckReset(ctx, s.owners, s.queue)
		if err != nil {
			return err
		}

		batch.Status = status
		batch.StatusMessage = statusMessage

		return s.repo.Update(ctx, batch.Name, *batch)
	})
	if err != nil {
		return nil, err
	}

	return batch, nil
}

func (s batchService) UpdateInstancesAssignedToBatch(ctx context.Context, batch Batch) error {
	if batch.Status != api.BATCHSTATUS_DEFINED {
		return fmt.Errorf("Cannot update batch %q: Currently in a migration phase: %w", batch.Name, ErrOperationNotPermitted)
	}

	return transaction.Do(ctx, func(ctx context.Context) error {
		instances, err := s.instance.GetAllByBatch(ctx, batch.Name)
		if err != nil {
			return fmt.Errorf("Failed to get instance for batch %q (%d): %w", batch.Name, batch.ID, err)
		}

		// Update each instance for this batch.
		assignedInstances := map[uuid.UUID]bool{}
		for _, instance := range instances {
			isMatch, err := instance.MatchesCriteria(batch.IncludeExpression, false)
			if err != nil {
				return err
			}

			if isMatch {
				assignedInstances[instance.UUID] = true
			} else {
				// Instance does not belong to this batch
				err := s.repo.UnassignBatch(ctx, batch.Name, instance.UUID)
				if err != nil {
					return fmt.Errorf("Failed to unassign instance %q from batch: %w", instance.Properties.Location, err)
				}
			}
		}

		// Get a list of all instances.
		instances, err = s.instance.GetAll(ctx)
		if err != nil {
			return fmt.Errorf("Failed to get instances for match checking with batch %q (%d): %w", batch.Name, batch.ID, err)
		}

		// Check if any unassigned instances should be assigned to this batch.
		for _, instance := range instances {
			isMatch, err := instance.MatchesCriteria(batch.IncludeExpression, false)
			if err != nil {
				return err
			}

			if isMatch && !assignedInstances[instance.UUID] {
				err := s.repo.AssignBatch(ctx, batch.Name, instance.UUID)
				if err != nil {
					return fmt.Errorf("Failed to assign instance %q to batch: %w", instance.Properties.Location, err)
				}
			}
		}

		// Reset instance state in testing mode.
		if util.InTestingMode() {
			for _, inst := range instances {
				err := s.instance.RemoveFromQueue(ctx, inst.UUID)
				if err != nil && !errors.Is(err, ErrNotFound) {
					return fmt.Errorf("Failed to remove from queue: %w", err)
				}
			}
		}

		return nil
	})
}

func (s batchService) Rename(ctx context.Context, oldName string, newName string) error {
	return s.repo.Rename(ctx, oldName, newName)
}

func (s batchService) DeleteByName(ctx context.Context, name string) error {
	if name == "" {
		return fmt.Errorf("Batch name cannot be empty: %w", ErrOperationNotPermitted)
	}

	return transaction.Do(ctx, func(ctx context.Context) error {
		oldBatch, err := s.repo.GetByName(ctx, name)
		if err != nil {
			return err
		}

		err = oldBatch.CheckReset(ctx, s.owners, s.queue)
		if err != nil {
			return err
		}

		if oldBatch.Status == api.BATCHSTATUS_RUNNING {
			return fmt.Errorf("Cannot delete batch %q: Currently in a migration phase: %w", name, ErrOperationNotPermitted)
		}

		instances, err := s.instance.GetAllByBatch(ctx, oldBatch.Name)
		if err != nil {
			return err
		}

		// Verify all instances for this batch aren't in a migration phase and remove their association with this batch.
		for _, inst := range instances {
			err = s.repo.UnassignBatch(ctx, name, inst.UUID)
			if err != nil {
				return err
			}
		}

		return s.repo.DeleteByName(ctx, name)
	})
}

// batchStartInputs are the values that a batch start reads before it runs the placement scriptlets.
type batchStartInputs struct {
	batch     *Batch
	windows   Windows
	networks  Networks
	members   map[uuid.UUID]bool
	instances map[uuid.UUID]Instance

	// unfinished is true when the batch holds an own queue entry that is not finished, failed or cancelled (#264).
	unfinished bool

	// queued holds the instances of the own queue entries of the batch, from an earlier run.
	queued map[uuid.UUID]bool
}

// readBatchStartInputs reads a batch that can start, its windows, its instances that are not queued and their networks.
func (s batchService) readBatchStartInputs(ctx context.Context, batchName string, windowSvc WindowService, networkSvc NetworkService, queueSvc QueueService) (batchStartInputs, error) {
	batch, err := s.GetByName(ctx, batchName)
	if err != nil {
		return batchStartInputs{}, err
	}

	err = batch.CheckReset(ctx, s.owners, s.queue)
	if err != nil {
		return batchStartInputs{}, err
	}

	// Ensure batch is in a state that is ready to start.
	if !batch.CanStart() {
		return batchStartInputs{}, fmt.Errorf("Cannot start batch %q in its current state '%s': %w", batch.Name, batch.Status, ErrOperationNotPermitted)
	}

	windows, err := windowSvc.GetAllByBatch(ctx, batchName)
	if err != nil {
		return batchStartInputs{}, fmt.Errorf("Failed to get migration windows for batch %q: %w", batchName, err)
	}

	err = windows.HasValidWindow()
	if err != nil {
		return batchStartInputs{}, fmt.Errorf("Cannot start batch %q with invalid migration windows: %w", batch.Name, err)
	}

	networks, err := networkSvc.GetAll(ctx)
	if err != nil {
		return batchStartInputs{}, fmt.Errorf("Failed to get networks for batch %q: %w", batch.Name, err)
	}

	queueEntries, err := queueSvc.GetAll(ctx)
	if err != nil {
		return batchStartInputs{}, fmt.Errorf("Failed to get queue entries: %w", err)
	}

	// A stopped or failed batch holds its unfinished entries, so it can run again for them alone.
	queueMap := make(map[uuid.UUID]bool, len(queueEntries))
	queued := map[uuid.UUID]bool{}
	var unfinished bool
	for _, entry := range queueEntries {
		queueMap[entry.InstanceUUID] = true
		if entry.BatchName == batch.Name {
			queued[entry.InstanceUUID] = true
		}

		if entry.BatchName == batch.Name && !slices.Contains([]api.MigrationStatusType{api.MIGRATIONSTATUS_FINISHED, api.MIGRATIONSTATUS_ERROR, api.MIGRATIONSTATUS_CANCELED}, entry.MigrationStatus) {
			unfinished = true
		}
	}

	batchInstances, err := s.instance.GetAllByBatch(ctx, batch.Name)
	if err != nil {
		return batchStartInputs{}, fmt.Errorf("Failed to get instances for batch %q: %w", batch.Name, err)
	}

	instances := map[uuid.UUID]Instance{}
	assigned := map[uuid.UUID]bool{}
	members := Instances{}
	for _, inst := range batchInstances {
		assigned[inst.UUID] = true
		if queueMap[inst.UUID] {
			slog.Warn("Instance is already queued, ignoring", slog.String("batch", batchName), slog.String("instance", inst.Properties.Location))
			continue
		}

		instances[inst.UUID] = inst
		members = append(members, inst)
	}

	if len(instances) == 0 && !unfinished {
		return batchStartInputs{}, fmt.Errorf("Cannot start batch %q with no instances", batch.Name)
	}

	return batchStartInputs{batch: batch, windows: windows, networks: FilterUsedNetworks(networks, members), members: assigned, instances: instances, unfinished: unfinished, queued: queued}, nil
}

// StartBatchByName queues the instances of a batch and sets it to running. The placement scriptlets run with no
// transaction; the write then reads the batch, its instances, windows and networks again and refuses when they changed
// meanwhile. Call it outside any transaction.
func (s batchService) StartBatchByName(ctx context.Context, batchName string, windowSvc WindowService, networkSvc NetworkService, queueSvc QueueService) (*Batch, error) {
	if batchName == "" {
		return nil, fmt.Errorf("Batch name cannot be empty: %w", ErrOperationNotPermitted)
	}

	if transaction.InTransaction(ctx) {
		return nil, fmt.Errorf("Cannot start batch %q inside an open transaction", batchName)
	}

	var inputs batchStartInputs
	err := transaction.Do(ctx, func(ctx context.Context) error {
		var err error
		inputs, err = s.readBatchStartInputs(ctx, batchName, windowSvc, networkSvc, queueSvc)
		return err
	})
	if err != nil {
		return nil, err
	}

	// Run the placement scriptlets with no transaction: a slow scriptlet must not hold the only database connection.
	placements := make(map[uuid.UUID]*api.Placement, len(inputs.instances))
	for _, inst := range inputs.instances {
		usedNetworks := FilterUsedNetworks(inputs.networks, Instances{inst})
		placement, err := s.DeterminePlacement(ctx, inst, usedNetworks, *inputs.batch, inputs.windows)
		if err != nil {
			return nil, fmt.Errorf("Failed to run scriptlet for instance %q: %w", inst.Properties.Location, err)
		}

		placements[inst.UUID] = placement
	}

	var batch *Batch
	err = transaction.Do(ctx, func(ctx context.Context) error {
		// The placements are valid only for the inputs that the scriptlets read.
		current, err := s.readBatchStartInputs(ctx, batchName, windowSvc, networkSvc, queueSvc)
		if err != nil {
			return err
		}

		if !reflect.DeepEqual(current, inputs) {
			return fmt.Errorf("Batch %q, its instances, windows or networks changed while the placement ran; try again: %w", batchName, ErrOperationNotPermitted)
		}

		batch = current.batch

		// An administrative action on the source VM must end first. The check runs after the reads of this
		// transaction, so the one database connection orders it with ReserveInstance.
		for _, inst := range current.instances {
			err = s.owners.Busy(inst.UUID)
			if err != nil {
				return fmt.Errorf("Cannot start batch %q: %w", batch.Name, err)
			}
		}

		// A batch that ran before holds queue entries, and an unfinished one can be the only reason that it starts. An
		// operation that owns one of them, for example a reset of the batch or a cancel, must end first.
		for id := range current.queued {
			err = s.owners.Busy(id)
			if err != nil {
				return fmt.Errorf("Cannot start batch %q: %w", batch.Name, err)
			}
		}

		for _, inst := range current.instances {
			secret, err := uuid.NewRandom()
			if err != nil {
				return err
			}

			status := api.MIGRATIONSTATUS_WAITING
			message := "Performing initial migration checks"
			err = inst.DisabledReason(batch.Config.RestrictionOverrides)
			if err != nil {
				status = api.MIGRATIONSTATUS_BLOCKED
				message = err.Error()
			}

			match, err := inst.MatchesCriteria(batch.IncludeExpression, false)
			if err != nil {
				return err
			}

			if !match && !batch.Defaults.ForceConflictResolution {
				status = api.MIGRATIONSTATUS_CONFLICT
				message = "Instance no longer matches batch expression"
			}

			_, err = queueSvc.CreateEntry(ctx, QueueEntry{
				InstanceUUID:           inst.UUID,
				BatchName:              batchName,
				ImportStage:            IMPORTSTAGE_BACKGROUND,
				SecretToken:            secret,
				MigrationStatus:        status,
				MigrationStatusMessage: message,
				Placement:              *placements[inst.UUID],
			})
			if err != nil {
				return err
			}
		}

		batch.StartDate = time.Now().UTC()
		batch.Status = api.BATCHSTATUS_RUNNING
		batch.StatusMessage = string(batch.Status)
		return s.repo.Update(ctx, batch.Name, *batch)
	})
	if err != nil {
		return nil, err
	}

	return batch, nil
}

func (s batchService) StopBatchByName(ctx context.Context, name string) (*Batch, error) {
	if name == "" {
		return nil, fmt.Errorf("Batch name cannot be empty: %w", ErrOperationNotPermitted)
	}

	var batch *Batch
	err := transaction.Do(ctx, func(ctx context.Context) error {
		// Get the batch to stop.
		var err error
		batch, err = s.GetByName(ctx, name)
		if err != nil {
			return err
		}

		err = batch.CheckReset(ctx, s.owners, s.queue)
		if err != nil {
			return err
		}

		if batch.Status != api.BATCHSTATUS_RUNNING {
			return fmt.Errorf("Cannot stop batch %q in its current state '%s': %w", batch.Name, batch.Status, ErrOperationNotPermitted)
		}

		// Move batch status to "stopped".
		batch.Status = api.BATCHSTATUS_STOPPED
		batch.StatusMessage = string(batch.Status)
		return s.repo.Update(ctx, batch.Name, *batch)
	})
	if err != nil {
		return nil, err
	}

	return batch, err
}

func (s batchService) DeterminePlacement(ctx context.Context, instance Instance, usedNetworks Networks, batch Batch, windows Windows) (*api.Placement, error) {
	if batch.Config.PlacementScriptlet == "" {
		return batch.GetIncusPlacement(instance, usedNetworks, api.Placement{})
	}

	apiNetworks := make([]api.Network, 0, len(usedNetworks))
	for _, n := range usedNetworks {
		apiNet, err := n.ToAPI()
		if err != nil {
			return nil, err
		}

		apiNetworks = append(apiNetworks, *apiNet)
	}

	// Keep the program paired with the batch snapshot across Set and Program.
	loader := incusScriptlet.NewLoader()
	err := scriptlet.BatchPlacementSet(loader, batch.Config.PlacementScriptlet, batch.Name)
	if err != nil {
		return nil, err
	}

	rawPlacement, err := scriptlet.BatchPlacementRun(ctx, loader, instance.ToAPI(), batch.ToAPI(windows), apiNetworks)
	if err != nil {
		return nil, err
	}

	return batch.GetIncusPlacement(instance, usedNetworks, *rawPlacement)
}

type batchReader interface {
	GetByName(context.Context, string) (*Batch, error)
}

type memberReader interface {
	GetAllByBatch(context.Context, string) (QueueEntries, error)
}

func (b Batch) resetError() error {
	if b.ResetSince.Valid {
		return fmt.Errorf("Batch %q: run the reset again: %w", b.Name, ErrOperationNotPermitted)
	}

	return nil
}

// CheckReset runs in the caller's transaction. A live member owner takes precedence.
func (b Batch) CheckReset(ctx context.Context, owners *EntryOwners, queue memberReader) error {
	if !b.ResetSince.Valid || owners == nil {
		return b.resetError()
	}

	entries, err := queue.GetAllByBatch(ctx, b.Name)
	if err != nil {
		return err
	}

	for _, q := range entries {
		err = owners.Busy(q.InstanceUUID)
		if err != nil {
			return err
		}
	}

	return b.resetError()
}

func checkBatchReset(ctx context.Context, batches batchReader, name string) error {
	if batches == nil {
		return errors.New("Cannot check the batch during reset")
	}

	b, err := batches.GetByName(ctx, name)
	if err != nil {
		return err
	}

	return b.resetError()
}

// CheckMutation follows the non-waiting owner check, before any other refusal.
func (q QueueEntry) CheckMutation(ctx context.Context, batches batchReader) error {
	err := checkBatchReset(ctx, batches, q.BatchName)
	if err != nil {
		return err
	}

	return q.CheckObligations()
}

// BatchResets uses the queue's worker lock, cursor store and execution registry.
type BatchResets struct {
	queue   queueService
	batches BatchRepo
}

func (s queueService) BatchResets(batches BatchRepo) BatchResets {
	return BatchResets{queue: s, batches: batches}
}

type BatchReset struct {
	service BatchResets
	batch   Batch
	members []*Cancellation
}

func (r *BatchReset) Members() []*Cancellation { return slices.Clone(r.members) }

func (r *BatchReset) Release() {
	for _, c := range r.members {
		c.Release()
	}
}

func (q QueueEntry) ResetDone() bool {
	return q.MigrationStatus == api.MIGRATIONSTATUS_FINISHED ||
		(q.MigrationStatus == api.MIGRATIONSTATUS_CANCELED && q.Obligations == 0)
}

func (q *QueueEntry) oweCleanup(requireWorker bool) {
	if q.Placement.TargetName != "" {
		q.Obligations |= CleanupOwed
		if requireWorker {
			q.Obligations |= RequireWorkerVolume
		}
	}
}

func (s BatchResets) entries(ctx context.Context, name string) (QueueEntries, error) {
	entries, err := s.queue.GetAllByBatch(ctx, name)
	if err != nil {
		return nil, err
	}

	slices.SortFunc(entries, func(a, b QueueEntry) int { return cmp.Compare(a.ID, b.ID) })
	return entries, nil
}

func sameReset(a, b Batch) bool {
	return a.ID == b.ID && a.ResetSince.Valid && b.ResetSince.Valid && a.ResetSince.Time.Equal(b.ResetSince.Time)
}

// Begin returns an empty reset for a defined batch. The caller holds the global writer only here.
func (s BatchResets) Begin(ctx context.Context, name string, force bool) (*BatchReset, error) {
	return s.reserve(ctx, name, force, nil)
}

// A watchdog observation can only finish the same, already settled reset.
func (s BatchResets) reserve(ctx context.Context, name string, force bool, observed *Batch) (*BatchReset, error) {
	if transaction.InTransaction(ctx) {
		return nil, errors.New("Cannot reserve a reset inside a transaction")
	}

	s.queue.workerLock.Lock()
	defer s.queue.workerLock.Unlock()

	var owners []*Owner
	var reset *BatchReset
	err := transaction.Do(ctx, func(ctx context.Context) error {
		b, err := s.batches.GetByName(ctx, name)
		if err != nil {
			return err
		}

		entries, err := s.entries(ctx, name)
		if err != nil {
			return err
		}

		if observed != nil && !sameReset(*b, *observed) {
			return nil
		}

		ids := make([]uuid.UUID, len(entries))
		for i, q := range entries {
			if observed != nil && !q.ResetDone() {
				return nil
			}

			ids[i] = q.InstanceUUID
		}

		owners, err = s.queue.owners.TryAcquireAll(ids, OwnerReset)
		if err != nil {
			return err
		}

		for _, q := range entries {
			if q.WorkerRecoverySince.Valid {
				return fmt.Errorf("The recovery of the worker of instance %q is not finished: %w", q.InstanceUUID, ErrOperationNotPermitted)
			}

			if b.Status != api.BATCHSTATUS_DEFINED && !force && q.IsCommitted() {
				return fmt.Errorf("Queue entries have already begun final import or post-migration steps: %w", ErrOperationNotPermitted)
			}
		}

		if b.Status == api.BATCHSTATUS_DEFINED {
			reset = &BatchReset{batch: *b}
			return nil
		}

		if !b.ResetSince.Valid {
			b.ResetSince = sql.NullTime{Time: time.Now().UTC(), Valid: true}
			err = s.batches.Update(ctx, name, *b)
			if err != nil {
				return err
			}

			for i := range entries {
				q := &entries[i]
				if q.MigrationStatus == api.MIGRATIONSTATUS_CANCELED && q.Placement.TargetName != "" {
					q.oweCleanup(!force)
					err = s.queue.Update(ctx, q)
					if err != nil {
						return err
					}
				}
			}
		}

		reset = &BatchReset{service: s, batch: *b, members: make([]*Cancellation, len(entries))}
		for i, q := range entries {
			c := &Cancellation{s: s.queue, owner: owners[i], entry: q, reset: true, requireWorker: !force}
			reset.members[i] = c
		}

		return nil
	})
	if err != nil || reset == nil || reset.batch.Status == api.BATCHSTATUS_DEFINED {
		for _, owner := range owners {
			s.queue.owners.releaseLocked(owner)
		}

		if err != nil {
			return nil, err
		}
	}

	return reset, nil
}

// Finish rechecks the entire attempt set before deleting even one row.
func (r *BatchReset) Finish(ctx context.Context) (*Batch, error) {
	if r.batch.Status == api.BATCHSTATUS_DEFINED {
		b := r.batch
		return &b, nil
	}

	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	s := r.service
	s.queue.workerLock.Lock()
	defer s.queue.workerLock.Unlock()

	var batch *Batch
	err := transaction.Do(ctx, func(ctx context.Context) error {
		name := r.batch.Name
		var err error
		batch, err = s.batches.GetByName(ctx, name)
		if err != nil {
			return err
		}

		entries, err := s.entries(ctx, name)
		if err != nil {
			return err
		}

		if !sameReset(*batch, r.batch) || len(entries) != len(r.members) {
			return ErrOperationNotPermitted
		}

		for i, q := range entries {
			c := r.members[i]
			if !s.queue.owners.Holds(c.owner) || c.owner.ID != q.InstanceUUID || c.entry.ID != q.ID ||
				c.entry.SecretToken != q.SecretToken || q.WorkerRecoverySince.Valid || !q.ResetDone() {
				return batch.resetError()
			}
		}

		err = s.queue.DeleteAllByBatch(ctx, name)
		if err != nil {
			return err
		}

		batch.Status = api.BATCHSTATUS_DEFINED
		batch.StatusMessage = string(batch.Status)
		batch.StartDate = time.Time{}
		batch.ResetSince = sql.NullTime{}
		return s.batches.Update(ctx, name, *batch)
	})
	if err != nil {
		return nil, err
	}

	return batch, nil
}

func (s BatchResets) Reconcile(ctx context.Context, finished func(*Batch)) error {
	batches, err := s.batches.GetAll(ctx)
	if err != nil {
		return err
	}

	var pending error
	for i := range batches {
		b := &batches[i]
		if !b.ResetSince.Valid {
			continue
		}

		r, err := s.reserve(ctx, b.Name, true, b)
		if errors.Is(err, ErrEntryBusy) || errors.Is(err, ErrNotFound) {
			continue
		}

		if r != nil {
			var batch *Batch
			batch, err = r.Finish(ctx)
			r.Release()
			if err == nil && batch != nil {
				finished(batch)
			}
		}

		if err != nil {
			pending = errors.Join(pending, fmt.Errorf("Failed to finish reset of %q: %w", b.Name, err))
		}
	}

	return pending
}
