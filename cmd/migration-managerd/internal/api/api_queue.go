package api

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sort"
	"strconv"
	"time"

	"github.com/google/uuid"
	incusAPI "github.com/lxc/incus/v7/shared/api"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/server/auth"
	"github.com/FuturFusion/migration-manager/internal/server/response"
	"github.com/FuturFusion/migration-manager/internal/target"
	"github.com/FuturFusion/migration-manager/internal/transaction"
	"github.com/FuturFusion/migration-manager/shared/api"
	"github.com/FuturFusion/migration-manager/shared/api/event"
)

var queueRootCmd = APIEndpoint{
	Path: "queue",

	Get: APIEndpointAction{Handler: queueRootGet, AccessHandler: allowPermission(auth.ObjectTypeServer, auth.EntitlementCanView)},
}

var queueCmd = APIEndpoint{
	Path: "queue/{uuid}",

	Get:    APIEndpointAction{Handler: queueGet, AccessHandler: allowPermission(auth.ObjectTypeServer, auth.EntitlementCanView)},
	Delete: APIEndpointAction{Handler: queueDelete, AccessHandler: allowPermission(auth.ObjectTypeServer, auth.EntitlementCanDelete)},
}

var queueCancelCmd = APIEndpoint{
	Path: "queue/{uuid}/:cancel",
	Post: APIEndpointAction{Handler: queueCancel, AccessHandler: allowPermission(auth.ObjectTypeServer, auth.EntitlementCanEdit)},
}

var queueRetryCmd = APIEndpoint{
	Path: "queue/{uuid}/:retry",
	Post: APIEndpointAction{Handler: queueRetry, AccessHandler: allowPermission(auth.ObjectTypeServer, auth.EntitlementCanEdit)},
}

var queueResolveCmd = APIEndpoint{
	Path: "queue/{uuid}/:resolve",
	Post: APIEndpointAction{Handler: queueResolve, AccessHandler: allowPermission(auth.ObjectTypeServer, auth.EntitlementCanEdit)},
}

// swagger:operation GET /1.0/queue queue queueRoot_get
//
//	Get the current migration queue
//
//	Returns a list of all migrations underway (URLs).
//
//	---
//	produces:
//	  - application/json
//	responses:
//	  "200":
//	    description: Migration queue instances
//	    schema:
//	      type: object
//	      description: Sync response
//	      properties:
//	        type:
//	          type: string
//	          description: Response type
//	          example: sync
//	        status:
//	          type: string
//	          description: Status description
//	          example: Success
//	        status_code:
//	          type: integer
//	          description: Status code
//	          example: 200
//	        metadata:
//	          type: array
//	          description: List of migration items in the queue
//	          items:
//	            type: string
//	          example:
//	            - /1.0/queue/foo
//	            - /1.0/queue/bar
//	  "403":
//	    $ref: "#/responses/Forbidden"
//	  "500":
//	    $ref: "#/responses/InternalServerError"

// swagger:operation GET /1.0/queue?recursion=1 queue queueRoot_get_recursion
//
//	Get the current migration queue
//
//	Returns a list of all migrations underway (structs).
//
//	---
//	produces:
//	  - application/json
//	responses:
//	  "200":
//	    description: Migration queue instances
//	    schema:
//	      type: object
//	      description: Sync response
//	      properties:
//	        type:
//	          type: string
//	          description: Response type
//	          example: sync
//	        status:
//	          type: string
//	          description: Status description
//	          example: Success
//	        status_code:
//	          type: integer
//	          description: Status code
//	          example: 200
//	        metadata:
//	          type: array
//	          description: List of sources
//	          items:
//	            $ref: "#/definitions/QueueEntry"
//	  "403":
//	    $ref: "#/responses/Forbidden"
//	  "500":
//	    $ref: "#/responses/InternalServerError"
func queueRootGet(d *Daemon, r *http.Request) response.Response {
	// Parse the recursion field.
	recursion, err := strconv.Atoi(r.FormValue("recursion"))
	if err != nil {
		recursion = 0
	}

	var result []api.QueueEntry
	var paths []string
	err = transaction.Do(r.Context(), func(ctx context.Context) error {
		queueItems, err := d.queue.GetAll(ctx)
		if err != nil {
			return err
		}

		if recursion == 1 {
			result = make([]api.QueueEntry, 0, len(queueItems))
			sources := migration.QueueViewSources(ctx, d.source)
			for _, queueItem := range queueItems {
				instance, err := d.instance.GetByUUID(ctx, queueItem.InstanceUUID)
				if err != nil {
					return err
				}

				var migrationWindow *migration.Window
				windowID := queueItem.GetWindowName()
				if windowID != nil {
					migrationWindow, err = d.window.GetByNameAndBatch(ctx, *windowID, queueItem.BatchName)
					if err != nil {
						return err
					}
				} else if queueItem.StatusBeforeMigrationWindow() {
					// If the queue entry hasn't reached the point of being assigned a migration window, assume it will use the next available window according to its batch constraints.
					migrationWindow, err = d.queue.GetNextWindow(ctx, queueItem)
					if err != nil && !incusAPI.StatusErrorCheck(err, http.StatusNotFound) {
						return err
					}
				}

				if migrationWindow == nil {
					migrationWindow = &migration.Window{}
				}

				result = append(result, queueItem.ToAPIViewWithSource(*instance, d.queueHandler.LastWorkerUpdate(queueItem.InstanceUUID), *migrationWindow, sources))
			}

			return nil
		}

		paths = make([]string, 0, len(queueItems))
		for _, queueItem := range queueItems {
			paths = append(paths, fmt.Sprintf("/%s/queue/%s", api.APIVersion, queueItem.InstanceUUID))
		}

		return nil
	})
	if err != nil {
		return response.SmartError(err)
	}

	if recursion == 1 {
		// Sort the queue list by batch, then instance name.
		sort.Slice(result, func(i, j int) bool {
			if result[i].BatchName == result[j].BatchName {
				return result[i].InstanceName < result[j].InstanceName
			}

			return result[i].BatchName < result[j].BatchName
		})

		return response.SyncResponse(true, result)
	}

	return response.SyncResponse(true, paths)
}

// swagger:operation GET /1.0/queue/{uuid} queue queue_get
//
//	Get migration entry from queue
//
//	Returns details about the specified queue entry.
//
//	---
//	produces:
//	  - application/json
//	parameters:
//	  - in: path
//	    name: uuid
//	    description: Queue entry UUID
//	    required: true
//	    type: string
//	responses:
//	  "200":
//	    description: Queue entry
//	    schema:
//	      type: object
//	      description: Sync response
//	      properties:
//	        type:
//	          type: string
//	          description: Response type
//	          example: sync
//	        status:
//	          type: string
//	          description: Status description
//	          example: Success
//	        status_code:
//	          type: integer
//	          description: Status code
//	          example: 200
//	        metadata:
//	          $ref: "#/definitions/QueueEntry"
//	  "403":
//	    $ref: "#/responses/Forbidden"
//	  "500":
//	    $ref: "#/responses/InternalServerError"
func queueGet(d *Daemon, r *http.Request) response.Response {
	UUIDString := r.PathValue("uuid")

	UUID, err := uuid.Parse(UUIDString)
	if err != nil {
		return response.BadRequest(err)
	}

	var queueItem *migration.QueueEntry
	var view api.QueueEntry
	var migrationWindow *migration.Window
	err = transaction.Do(r.Context(), func(ctx context.Context) error {
		instance, err := d.instance.GetByUUID(ctx, UUID)
		if err != nil {
			return err
		}

		queueItem, err = d.queue.GetByInstanceUUID(ctx, UUID)
		if err != nil {
			return err
		}

		windowID := queueItem.GetWindowName()
		if windowID != nil {
			migrationWindow, err = d.window.GetByNameAndBatch(ctx, *windowID, queueItem.BatchName)
			if err != nil {
				return err
			}
		} else if queueItem.StatusBeforeMigrationWindow() {
			// If the queue entry hasn't reached the point of being assigned a migration window, assume it will use the next available window according to its batch constraints.
			migrationWindow, err = d.queue.GetNextWindow(ctx, *queueItem)
			if err != nil && !incusAPI.StatusErrorCheck(err, http.StatusNotFound) {
				return err
			}
		}

		if migrationWindow == nil {
			migrationWindow = &migration.Window{}
		}

		view = queueItem.ToAPIViewWithSource(*instance, d.queueHandler.LastWorkerUpdate(queueItem.InstanceUUID), *migrationWindow, migration.QueueViewSources(ctx, d.source))
		return nil
	})
	if err != nil {
		return response.SmartError(err)
	}

	return response.SyncResponseETag(true, view, queueItem)
}

// swagger:operation DELETE /1.0/queue/{uuid} queue queue_delete
//
//	Delete the queue
//
//	Removes the queue.
//
//	---
//	produces:
//	  - application/json
//	parameters:
//	  - in: path
//	    name: uuid
//	    description: Queue entry UUID
//	    required: true
//	    type: string
//	responses:
//	  "200":
//	    $ref: "#/responses/EmptySyncResponse"
//	  "400":
//	    $ref: "#/responses/BadRequest"
//	  "403":
//	    $ref: "#/responses/Forbidden"
//	  "500":
//	    $ref: "#/responses/InternalServerError"
func queueDelete(d *Daemon, r *http.Request) response.Response {
	uuidStr := r.PathValue("uuid")
	queueUUID, err := uuid.Parse(uuidStr)
	if err != nil {
		return response.BadRequest(err)
	}

	var apiQueue api.QueueEntry
	err = transaction.Do(r.Context(), func(ctx context.Context) error {
		q, err := d.queue.GetByInstanceUUID(ctx, queueUUID)
		if err != nil {
			return err
		}

		window, err := d.queue.GetNextWindow(ctx, *q)
		if err != nil && !incusAPI.StatusErrorCheck(err, http.StatusNotFound) {
			return err
		}

		if window == nil {
			window = &migration.Window{}
		}

		instance, err := d.instance.GetByUUID(ctx, q.InstanceUUID)
		if err != nil {
			return err
		}

		apiQueue = q.ToAPIViewWithSource(*instance, d.queueHandler.LastWorkerUpdate(q.InstanceUUID), *window, migration.QueueViewSources(ctx, d.source))

		return d.queue.DeleteByUUID(ctx, queueUUID)
	})
	if err != nil {
		return response.SmartError(err)
	}

	d.logHandler.SendLifecycle(r.Context(), event.NewQueueEntryEvent(event.QueueEntryRemoved, r, apiQueue, apiQueue.InstanceUUID))

	return response.EmptySyncResponse
}

// swagger:operation POST /1.0/queue/{uuid}/:cancel queue queue_cancel
//
//	Cancels the queue entry
//
//	Cancels migration for the queue entry.
//	While settling, metadata.message is "Canceled. The source restore completes after the settle time."
//
//	---
//	produces:
//	  - application/json
//	parameters:
//	  - in: path
//	    name: uuid
//	    description: Queue entry UUID
//	    required: true
//	    type: string
//	  - in: query
//	    name: cleanup
//	    description: Whether to cleanup the target instance.
//	    type: string
//	    x-example: "1"
//	responses:
//	  "200":
//	    $ref: "#/responses/RestoreResponse"
//	  "400":
//	    $ref: "#/responses/BadRequest"
//	  "403":
//	    $ref: "#/responses/Forbidden"
//	  "500":
//	    $ref: "#/responses/InternalServerError"
//	  "503":
//	    description: Another operation owns a queue entry
func queueCancel(d *Daemon, r *http.Request) response.Response {
	uuidStr := r.PathValue("uuid")
	queueUUID, err := uuid.Parse(uuidStr)
	if err != nil {
		return response.BadRequest(err)
	}

	// FormValue reads a form body: a slow client must not hold the worker lock meanwhile.
	cleanup := r.FormValue("cleanup") == "1"

	workerLock.Lock()
	c, err := d.queue.BeginCancellation(r.Context(), queueUUID, migration.OwnerCancel)
	workerLock.Unlock()
	if err != nil {
		return response.SmartError(err)
	}

	// Finish the commit and any owed recovery even if the client disconnects.
	ctx := context.WithoutCancel(r.Context())
	inst, err := d.instance.GetByUUID(ctx, queueUUID)
	if err == nil {
		err = c.Commit(ctx, cleanup, d.stopCopyingWorker)
	}

	if err != nil {
		c.Release()
		return response.SmartError(err)
	}

	err = d.finishCancellation(ctx, c, c.Entry().Obligations, 0)
	q := c.Entry()
	view := q.ToAPIViewWithSource(*inst, d.queueHandler.LastWorkerUpdate(queueUUID), migration.Window{}, migration.QueueViewSources(ctx, d.source))
	c.Release()
	d.logHandler.SendLifecycle(ctx, event.NewQueueEntryEvent(event.QueueEntryCanceled, r, view, queueUUID))
	if err != nil {
		slog.Error("Cancellation incomplete", slog.String("instance", queueUUID.String()), slog.Any("error", err))
		return response.InternalError(errors.New(migration.PendingCancellation))
	}

	if q.Obligations == migration.RestoreOwed {
		return settlingResponse("Canceled. The source restore completes after the settle time.")
	}

	return response.EmptySyncResponse
}

func settlingResponse(message string) response.Response {
	return response.SyncResponse(true, map[string]string{"state": "settling", "message": message})
}

// The worker stops its readers and removes its VMware snapshot before exiting.
// Allow for the worker lookup and systemd's wait of up to 90 seconds (#528).
const copyingWorkerStopTimeout = 2 * time.Minute

func (d *Daemon) stopCopyingWorker(ctx context.Context, q migration.QueueEntry, fence func() error) error {
	ctx, cancel := context.WithTimeout(ctx, copyingWorkerStopTimeout)
	defer cancel()
	it, vm, name, err := d.workerVM(ctx, q, "stop migration worker on")
	if err != nil {
		return err
	}

	defer disconnectTarget(ctx, it)
	if vm == nil || vm.StatusCode == incusAPI.Stopped {
		return nil
	}

	err = fence()
	if err != nil {
		return err
	}

	return it.ExecChecked(ctx, name, []string{"systemctl", "stop", "migration-manager-worker.service"})
}

// A kept VM suppresses restore even if the separate volume replay needs a retry.
func (d *Daemon) cleanupCanceled(ctx context.Context, c *migration.Cancellation, budget time.Duration) (target.CleanupResult, error) {
	q := c.Entry()
	replay := c.ReplayVolumes()
	recordCtx := ctx
	lookupCtx, stop := context.WithTimeout(ctx, workerRecoveryLookupTimeout)
	defer stop()
	inst, err := d.instance.GetByUUID(lookupCtx, q.InstanceUUID)
	if err != nil {
		return target.CleanupRetry, err
	}

	owner, err := target.OwnerOf(q)
	if err != nil {
		return target.CleanupRetry, err
	}

	tgt, err := d.target.GetByName(lookupCtx, q.Placement.TargetName)
	if err != nil {
		return target.CleanupRetry, err
	}

	it, err := target.NewTarget(tgt.ToAPI())
	if err != nil {
		return target.CleanupRetry, err
	}

	ctx, cancel := stageContext(ctx, it.Timeout(), budget)
	defer cancel()
	err = it.Connect(ctx)
	if err != nil {
		return target.CleanupRetry, err
	}

	defer disconnectTarget(ctx, it)
	err = it.SetProject(q.Placement.TargetProject)
	if err != nil {
		return target.CleanupRetry, err
	}

	err = cleanupTargetVM(ctx, it, inst.GetName(), q.Placement, owner, q.Obligations&migration.RequireWorkerVolume != 0)
	outcome := target.CleanupOutcome(err)
	if outcome == target.CleanupRetry {
		return outcome, err
	}

	if outcome == target.CleanupUncertain {
		message := "target state uncertain: verify it"
		if q.Obligations&migration.RestoreOwed != 0 {
			message += ". This pass skipped source restore. Verify the source power state."
		}

		slog.Warn("Cancel cleanup refused: target state uncertain", slog.String("instance", inst.GetName()), slog.String("message", message))
		bits := migration.RestoreOwed
		if !replay {
			bits |= migration.CleanupOwed | migration.RequireWorkerVolume
		}

		err = d.completeCancellation(recordCtx, c, bits, message)
		if err != nil {
			return outcome, err
		}
	}

	if !replay {
		return outcome, nil
	}

	// Only reconstruct disks when the VM is gone. Always discover by owner,
	// even after a refusal or a failure on the first reconstructed disk.
	var pending error
	if outcome == target.CleanupDone {
		err = it.CleanupCreationVolumes(ctx, *inst, q.Placement, owner, "")
		if !errors.Is(err, target.ErrOwnershipRefused) {
			pending = err
		}
	}

	volumes, err := it.FindOwnedVolumes(ctx, owner)
	if err != nil {
		return outcome, errors.Join(pending, err)
	}

	for _, vol := range volumes {
		err = it.DeleteOwnedVolume(ctx, owner, vol)
		if !errors.Is(err, target.ErrOwnershipRefused) {
			pending = errors.Join(pending, err)
		}

		if ctx.Err() != nil {
			break
		}
	}

	return outcome, errors.Join(pending, ctx.Err())
}

func (d *Daemon) completeCancellation(ctx context.Context, c *migration.Cancellation, bits int, message string) error {
	write, cancel := context.WithTimeout(ctx, workerRecoveryLookupTimeout)
	defer cancel()
	err := c.Complete(write, bits, message)
	if err == nil && bits&migration.RestoreOwed != 0 {
		d.watchdogState().sourceOff(restoreFor(c.Entry()))
	}

	return err
}

// Retry together so restore can use fresh proof that the target VM is gone.
// Separate backoffs can keep the two duties on different passes indefinitely.
func (w *workerWatchdog) deferRestoreForCleanup(key restoreKey) {
	w.mu.Lock()
	defer w.mu.Unlock()

	now := watchdogNow()
	retryAt := w.retryAfter[retryKey{key, migration.CleanupOwed}]
	if !retryAt.After(now) {
		retryAt = now.Add(5 * time.Minute)
	}

	w.retryAfter[retryKey{key, migration.RestoreOwed}] = retryAt
}

// An explicit request runs every duty. Reconciliation passes only the duties due now.
func (d *Daemon) finishCancellation(ctx context.Context, c *migration.Cancellation, work int, budget time.Duration) error {
	q := c.Entry()
	key := restoreFor(q)
	w := d.watchdogState()
	var pending error
	vmGone := false
	if work&migration.CleanupOwed != 0 {
		outcome, err := d.cleanupCanceled(ctx, c, budget)
		var volumeErr *target.VolumeCleanupError
		vmGone = outcome == target.CleanupDone ||
			(outcome == target.CleanupRetry && errors.As(err, &volumeErr))

		if err == nil && outcome != target.CleanupRetry && c.Entry().Obligations&migration.CleanupOwed != 0 {
			err = d.completeCancellation(ctx, c, migration.CleanupOwed|migration.RequireWorkerVolume, "")
		}

		w.recordResult(key, migration.CleanupOwed, err)
		if outcome == target.CleanupUncertain {
			// If the suppression write failed, retry cleanup before permitting a restore.
			if c.Entry().Obligations&migration.RestoreOwed != 0 {
				w.recordResult(key, migration.RestoreOwed, err)
			}

			return err
		}

		pending = err
	}

	if work&migration.RestoreOwed != 0 {
		// Cleanup may be in backoff. Require proof from this pass.
		if c.Entry().Obligations&migration.CleanupOwed != 0 && !vmGone {
			const reason = "Source restore deferred until the target VM is confirmed absent"
			if pending == nil {
				pending = errors.New(reason)
			} else {
				slog.Warn(reason, slog.String("instance", q.InstanceUUID.String()))
			}

			w.deferRestoreForCleanup(key)
			return pending
		}

		state, err := d.observeRestore(ctx, q, budget)
		if state == restoreComplete {
			err = d.completeCancellation(ctx, c, migration.RestoreOwed, "")
		}

		w.recordResult(key, migration.RestoreOwed, err)
		pending = errors.Join(pending, err)
	}

	return pending
}

// swagger:operation POST /1.0/queue/{uuid}/:retry queue queue_retry
//
//	Retries the queue entry
//
//	Retries migration for the queue entry.
//
//	---
//	produces:
//	  - application/json
//	parameters:
//	  - in: path
//	    name: uuid
//	    description: Queue entry UUID
//	    required: true
//	    type: string
//	responses:
//	  "200":
//	    $ref: "#/responses/EmptySyncResponse"
//	  "400":
//	    $ref: "#/responses/BadRequest"
//	  "403":
//	    $ref: "#/responses/Forbidden"
//	  "500":
//	    $ref: "#/responses/InternalServerError"
func queueRetry(d *Daemon, r *http.Request) response.Response {
	uuidStr := r.PathValue("uuid")
	queueUUID, err := uuid.Parse(uuidStr)
	if err != nil {
		return response.BadRequest(err)
	}

	// The placement scriptlet runs before the worker lock and any transaction: a slow scriptlet must not stop the
	// workers or hold the only database connection.
	plan, err := d.queue.PrepareRetry(r.Context(), queueUUID, d.network)
	if err != nil {
		return response.SmartError(err)
	}

	// Exclusively grab the worker lock so migration actions don't interfere.
	workerLock.Lock()
	defer workerLock.Unlock()

	var apiQueue api.QueueEntry
	err = transaction.Do(r.Context(), func(ctx context.Context) error {
		q, err := d.queue.ApplyRetry(ctx, plan, d.network)
		if err != nil {
			return err
		}

		inst, err := d.instance.GetByUUID(ctx, queueUUID)
		if err != nil {
			return err
		}

		window, err := d.queue.GetNextWindow(ctx, *q)
		if err != nil && !incusAPI.StatusErrorCheck(err, http.StatusNotFound) {
			return err
		}

		if window == nil {
			window = &migration.Window{}
		}

		apiQueue = q.ToAPIViewWithSource(*inst, d.queueHandler.LastWorkerUpdate(q.InstanceUUID), *window, migration.QueueViewSources(ctx, d.source))

		return nil
	})
	if err != nil {
		return response.SmartError(err)
	}

	d.logHandler.SendLifecycle(r.Context(), event.NewQueueEntryEvent(event.QueueEntryRetried, r, apiQueue, apiQueue.InstanceUUID))

	return response.EmptySyncResponse
}

// swagger:operation POST /1.0/queue/{uuid}/:resolve queue queue_resolve
//
//	Mark queue entry conflicts as resolved
//
//	Mark the conflict as resolved and return the queue entry to its last migration state.
//
//	---
//	produces:
//	  - application/json
//	parameters:
//	  - in: path
//	    name: uuid
//	    description: Queue entry UUID
//	    required: true
//	    type: string
//	responses:
//	  "200":
//	    $ref: "#/responses/EmptySyncResponse"
//	  "400":
//	    $ref: "#/responses/BadRequest"
//	  "403":
//	    $ref: "#/responses/Forbidden"
//	  "500":
//	    $ref: "#/responses/InternalServerError"
func queueResolve(d *Daemon, r *http.Request) response.Response {
	// Exclusively grab the worker lock so migration actions don't interfere.
	workerLock.Lock()
	defer workerLock.Unlock()

	uuidStr := r.PathValue("uuid")
	queueUUID, err := uuid.Parse(uuidStr)
	if err != nil {
		return response.BadRequest(err)
	}

	var apiQueue api.QueueEntry
	err = transaction.Do(r.Context(), func(ctx context.Context) error {
		q, err := d.queue.GetByInstanceUUID(ctx, queueUUID)
		if err != nil {
			return err
		}

		// Not while an operation owns the entry. The lookup does not wait: this transaction holds the database.
		err = d.owners.Busy(q.InstanceUUID)
		if err != nil {
			return fmt.Errorf("Cannot resolve queue entry %q: %w", q.InstanceUUID, err)
		}

		err = q.CheckMutation(ctx, d.batch)
		if err != nil {
			return err
		}

		if q.MigrationStatus != api.MIGRATIONSTATUS_CONFLICT {
			return fmt.Errorf("Queue entry %q has no conflict", q.InstanceUUID)
		}

		q.MigrationStatusMessage = api.ConflictResolvedMessage
		if q.ImportStage == migration.IMPORTSTAGE_COMPLETE {
			q.MigrationStatus = api.MIGRATIONSTATUS_WORKER_DONE
		} else {
			q.MigrationStatus = api.MIGRATIONSTATUS_WAITING
		}

		q, err = d.queue.UpdateStatusByUUID(ctx, q.InstanceUUID, q.MigrationStatus, q.MigrationStatusMessage, q.ImportStage, q.GetWindowName())
		if err != nil {
			return err
		}

		inst, err := d.instance.GetByUUID(ctx, queueUUID)
		if err != nil {
			return err
		}

		window, err := d.queue.GetNextWindow(ctx, *q)
		if err != nil && !incusAPI.StatusErrorCheck(err, http.StatusNotFound) {
			return err
		}

		if window == nil {
			window = &migration.Window{}
		}

		apiQueue = q.ToAPIViewWithSource(*inst, d.queueHandler.LastWorkerUpdate(q.InstanceUUID), *window, migration.QueueViewSources(ctx, d.source))

		return nil
	})
	if err != nil {
		return response.SmartError(err)
	}

	d.logHandler.SendLifecycle(r.Context(), event.NewQueueEntryEvent(event.QueueEntryResolved, r, apiQueue, apiQueue.InstanceUUID))

	return response.EmptySyncResponse
}
