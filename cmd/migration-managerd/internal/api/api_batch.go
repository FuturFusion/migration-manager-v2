package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/server/auth"
	"github.com/FuturFusion/migration-manager/internal/server/response"
	"github.com/FuturFusion/migration-manager/internal/server/util"
	"github.com/FuturFusion/migration-manager/internal/target"
	"github.com/FuturFusion/migration-manager/internal/transaction"
	"github.com/FuturFusion/migration-manager/shared/api"
	"github.com/FuturFusion/migration-manager/shared/api/event"
)

var batchesCmd = APIEndpoint{
	Path: "batches",

	Get:  APIEndpointAction{Handler: batchesGet, AccessHandler: allowPermission(auth.ObjectTypeServer, auth.EntitlementCanView)},
	Post: APIEndpointAction{Handler: batchesPost, AccessHandler: allowPermission(auth.ObjectTypeServer, auth.EntitlementCanCreate)},
}

var batchCmd = APIEndpoint{
	Path: "batches/{name}",

	Delete: APIEndpointAction{Handler: batchDelete, AccessHandler: allowPermission(auth.ObjectTypeServer, auth.EntitlementCanDelete)},
	Get:    APIEndpointAction{Handler: batchGet, AccessHandler: allowPermission(auth.ObjectTypeServer, auth.EntitlementCanView)},
	Put:    APIEndpointAction{Handler: batchPut, AccessHandler: allowPermission(auth.ObjectTypeServer, auth.EntitlementCanEdit)},
}

var batchInstancesCmd = APIEndpoint{
	Path: "batches/{name}/instances",

	Get: APIEndpointAction{Handler: batchInstancesGet, AccessHandler: allowPermission(auth.ObjectTypeServer, auth.EntitlementCanView)},
}

var batchStartCmd = APIEndpoint{
	Path: "batches/{name}/:start",

	Post: APIEndpointAction{Handler: batchStartPost, AccessHandler: allowPermission(auth.ObjectTypeServer, auth.EntitlementCanCreate)},
}

var batchStopCmd = APIEndpoint{
	Path: "batches/{name}/:stop",

	Post: APIEndpointAction{Handler: batchStopPost, AccessHandler: allowPermission(auth.ObjectTypeServer, auth.EntitlementCanDelete)},
}

var batchResetCmd = APIEndpoint{
	Path: "batches/{name}/:reset",

	Post: APIEndpointAction{Handler: batchResetPost, AccessHandler: allowPermission(auth.ObjectTypeServer, auth.EntitlementCanDelete)},
}

// swagger:operation GET /1.0/batches batches batches_get
//
//	Get the batches
//
//	Returns a list of batches (URLs).
//
//	---
//	produces:
//	  - application/json
//	responses:
//	  "200":
//	    description: API batches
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
//	          description: List of batches
//	          items:
//	            type: string
//	          example:
//	            - /1.0/batches/foo
//	            - /1.0/batches/bar
//	  "403":
//	    $ref: "#/responses/Forbidden"
//	  "500":
//	    $ref: "#/responses/InternalServerError"

// swagger:operation GET /1.0/batches?recursion=1 batches batches_get_recursion
//
//	Get the batches
//
//	Returns a list of batches (structs).
//
//	---
//	produces:
//	  - application/json
//	responses:
//	  "200":
//	    description: API batches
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
//	          description: List of batches
//	          items:
//	            $ref: "#/definitions/Batch"
//	  "403":
//	    $ref: "#/responses/Forbidden"
//	  "500":
//	    $ref: "#/responses/InternalServerError"
func batchesGet(d *Daemon, r *http.Request) response.Response {
	var err error

	// Parse the recursion field.
	recursion, err := strconv.Atoi(r.FormValue("recursion"))
	if err != nil {
		recursion = 0
	}

	if recursion == 1 {
		ctx, trans := transaction.Begin(r.Context())
		defer func() {
			rollbackErr := trans.Rollback()
			if rollbackErr != nil {
				response.SmartError(fmt.Errorf("Transaction rollback failed: %v, reason: %w", rollbackErr, err))
			}
		}()

		batches, err := d.batch.GetAll(ctx)
		if err != nil {
			return response.SmartError(err)
		}

		result := make([]api.Batch, 0, len(batches))

		for _, batch := range batches {
			windows, err := d.window.GetAllByBatch(ctx, batch.Name)
			if err != nil {
				return response.SmartError(err)
			}

			result = append(result, batch.ToAPI(windows))
		}

		return response.SyncResponse(true, result)
	}

	batchNames, err := d.batch.GetAllNames(r.Context())
	if err != nil {
		return response.SmartError(err)
	}

	result := make([]string, 0, len(batchNames))
	for _, name := range batchNames {
		result = append(result, fmt.Sprintf("/%s/batches/%s", api.APIVersion, name))
	}

	return response.SyncResponse(true, result)
}

// swagger:operation POST /1.0/batches batches batches_post
//
//	Add a batch
//
//	Creates a new batch.
//
//	---
//	consumes:
//	  - application/json
//	produces:
//	  - application/json
//	parameters:
//	  - in: body
//	    name: batch
//	    description: Batch configuration
//	    required: true
//	    schema:
//	      $ref: "#/definitions/Batch"
//	responses:
//	  "200":
//	    $ref: "#/responses/EmptySyncResponse"
//	  "400":
//	    $ref: "#/responses/BadRequest"
//	  "403":
//	    $ref: "#/responses/Forbidden"
//	  "500":
//	    $ref: "#/responses/InternalServerError"
func batchesPost(d *Daemon, r *http.Request) response.Response {
	var apiBatch api.Batch

	// Decode into the new batch.
	err := json.NewDecoder(r.Body).Decode(&apiBatch)
	if err != nil {
		return response.BadRequest(err)
	}

	ctx, trans := transaction.Begin(r.Context())
	defer func() {
		rollbackErr := trans.Rollback()
		if rollbackErr != nil {
			response.SmartError(fmt.Errorf("Transaction rollback failed: %v, reason: %w", rollbackErr, err))
		}
	}()

	if apiBatch.Defaults.Placement.Target == "" {
		apiBatch.Defaults.Placement.Target = api.DefaultTarget
	}

	if apiBatch.Defaults.Placement.TargetProject == "" {
		apiBatch.Defaults.Placement.TargetProject = api.DefaultTargetProject
	}

	if apiBatch.Defaults.Placement.StoragePool == "" {
		apiBatch.Defaults.Placement.StoragePool = api.DefaultStoragePool
	}

	if apiBatch.Config.BackgroundSyncInterval == (api.Duration{}) {
		apiBatch.Config.BackgroundSyncInterval = api.AsDuration(10 * time.Minute)
	}

	if apiBatch.Config.FinalBackgroundSyncLimit == (api.Duration{}) {
		apiBatch.Config.FinalBackgroundSyncLimit = api.AsDuration(10 * time.Minute)
	}

	batch := migration.Batch{
		Name:              apiBatch.Name,
		Status:            api.BATCHSTATUS_DEFINED,
		StatusMessage:     string(api.BATCHSTATUS_DEFINED),
		IncludeExpression: apiBatch.IncludeExpression,
		Defaults:          apiBatch.Defaults,
		Constraints:       apiBatch.Constraints,
		Config:            apiBatch.Config,
	}

	_, err = d.batch.Create(ctx, batch)
	if err != nil {
		return response.SmartError(err)
	}

	windows := make(migration.Windows, len(apiBatch.MigrationWindows))
	for i, w := range apiBatch.MigrationWindows {
		windows[i] = migration.Window{
			Name:    w.Name,
			Start:   w.Start,
			End:     w.End,
			Lockout: w.Lockout,
			Batch:   apiBatch.Name,
			Config:  w.Config,
		}

		_, err = d.window.Create(ctx, windows[i])
		if err != nil {
			return response.SmartError(err)
		}
	}

	err = trans.Commit()
	if err != nil {
		return response.SmartError(fmt.Errorf("Failed commit transaction: %w", err))
	}

	d.logHandler.SendLifecycle(r.Context(), event.NewBatchEvent(event.BatchCreated, r, batch.ToAPI(windows), batch.Name))

	return response.SyncResponseLocation(true, nil, "/"+api.APIVersion+"/batches/"+batch.Name)
}

// swagger:operation DELETE /1.0/batches/{name} batches batch_delete
//
//	Delete the batch
//
//	Removes the batch.
//
//	---
//	produces:
//	  - application/json
//	parameters:
//	  - in: path
//	    name: name
//	    description: Batch name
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
func batchDelete(d *Daemon, r *http.Request) response.Response {
	name := r.PathValue("name")

	// The delete must not run between a watchdog check and its recovery claim.
	workerLock.Lock()
	defer workerLock.Unlock()

	var batch api.Batch
	err := transaction.Do(r.Context(), func(ctx context.Context) error {
		b, err := d.batch.GetByName(ctx, name)
		if err != nil {
			return err
		}

		windows, err := d.window.GetAllByBatch(ctx, name)
		if err != nil {
			return err
		}

		batch = b.ToAPI(windows)

		entries, err := d.queue.GetAllByBatch(ctx, name)
		if err != nil {
			return err
		}

		for _, q := range entries {
			// Not while an operation owns an entry, for example its cancel. This retryable refusal comes first: the
			// owner's operation can end the refusals below. The lookup does not wait: this transaction holds the database.
			err = d.owners.Busy(q.InstanceUUID)
			if err != nil {
				return fmt.Errorf("Cannot delete batch %q: %w", name, err)
			}
		}

		err = b.CheckReset(ctx, d.owners, d.queue)
		if err != nil {
			return err
		}

		for _, q := range entries {
			err := q.CheckObligations()
			if err != nil {
				return err
			}
		}

		for _, q := range entries {
			if q.WorkerRecoverySince.Valid {
				return fmt.Errorf("The recovery of the worker of instance %q is not finished: %w", q.InstanceUUID, migration.ErrOperationNotPermitted)
			}

			// The queue rows go with the batch: a worker that still copies would lose its admission, its watchdog and
			// its source restore (#235).
			if q.IsMigrating() {
				return fmt.Errorf("Cannot delete batch %q: the queue entry of instance %q is in a migration phase (%s), cancel its active entries first: %w", name, q.InstanceUUID, q.MigrationStatus, migration.ErrOperationNotPermitted)
			}
		}

		return d.batch.DeleteByName(ctx, name)
	})
	if err != nil {
		return response.SmartError(err)
	}

	d.logHandler.SendLifecycle(r.Context(), event.NewBatchEvent(event.BatchRemoved, r, batch, batch.Name))
	return response.EmptySyncResponse
}

// swagger:operation GET /1.0/batches/{name} batches batch_get
//
//	Get the batch
//
//	Gets a specific batch.
//
//	---
//	produces:
//	  - application/json
//	parameters:
//	  - in: path
//	    name: name
//	    description: Batch name
//	    required: true
//	    type: string
//	responses:
//	  "200":
//	    description: Batch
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
//	          $ref: "#/definitions/Batch"
//	  "403":
//	    $ref: "#/responses/Forbidden"
//	  "500":
//	    $ref: "#/responses/InternalServerError"
func batchGet(d *Daemon, r *http.Request) response.Response {
	var err error

	name := r.PathValue("name")

	ctx, trans := transaction.Begin(r.Context())
	defer func() {
		rollbackErr := trans.Rollback()
		if rollbackErr != nil {
			response.SmartError(fmt.Errorf("Transaction rollback failed: %v, reason: %w", rollbackErr, err))
		}
	}()

	batch, err := d.batch.GetByName(ctx, name)
	if err != nil {
		return response.SmartError(err)
	}

	windows, err := d.window.GetAllByBatch(ctx, name)
	if err != nil {
		return response.SmartError(err)
	}

	return response.SyncResponseETag(
		true,
		batch.ToAPI(windows),
		[]any{batch, windows},
	)
}

// swagger:operation PUT /1.0/batches/{name} batches batch_put
//
//	Update the batch
//
//	Updates the batch definition.
//
//	---
//	consumes:
//	  - application/json
//	produces:
//	  - application/json
//	parameters:
//	  - in: path
//	    name: name
//	    description: Batch name
//	    required: true
//	    type: string
//	  - in: body
//	    name: batch
//	    description: Batch definition
//	    required: true
//	    schema:
//	      $ref: "#/definitions/BatchPut"
//	responses:
//	  "200":
//	    $ref: "#/responses/EmptySyncResponse"
//	  "400":
//	    $ref: "#/responses/BadRequest"
//	  "403":
//	    $ref: "#/responses/Forbidden"
//	  "412":
//	    $ref: "#/responses/PreconditionFailed"
//	  "500":
//	    $ref: "#/responses/InternalServerError"
func batchPut(d *Daemon, r *http.Request) response.Response {
	name := r.PathValue("name")

	var batch api.BatchPut

	// Decode into the existing batch.
	err := json.NewDecoder(r.Body).Decode(&batch)
	if err != nil {
		return response.BadRequest(err)
	}

	ctx, trans := transaction.Begin(r.Context())
	defer func() {
		rollbackErr := trans.Rollback()
		if rollbackErr != nil {
			response.SmartError(fmt.Errorf("Transaction rollback failed: %v, reason: %w", rollbackErr, err))
		}
	}()

	// Get the existing batch.
	currentBatch, err := d.batch.GetByName(ctx, name)
	if err != nil {
		return response.SmartError(fmt.Errorf("Failed to get batch %q: %w", name, err))
	}

	err = currentBatch.CheckReset(ctx, d.owners, d.queue)
	if err != nil {
		return response.SmartError(err)
	}

	currentWindows, err := d.window.GetAllByBatch(ctx, name)
	if err != nil {
		return response.SmartError(fmt.Errorf("Failed to get migration windows for batch %q: %w", name, err))
	}

	// Validate ETag
	err = util.EtagCheck(r, []any{currentBatch, currentWindows})
	if err != nil {
		return response.PreconditionFailed(err)
	}

	newBatch := &migration.Batch{
		ID:                currentBatch.ID,
		Name:              batch.Name,
		Status:            currentBatch.Status,
		StatusMessage:     currentBatch.StatusMessage,
		IncludeExpression: batch.IncludeExpression,
		StartDate:         currentBatch.StartDate,
		Constraints:       batch.Constraints,
		Config:            batch.Config,
		Defaults:          batch.Defaults,
	}

	err = d.batch.Update(ctx, d.queue, name, newBatch)
	if err != nil {
		return response.SmartError(fmt.Errorf("Failed updating batch %q: %w", batch.Name, err))
	}

	windows := make(migration.Windows, 0, len(batch.MigrationWindows))
	for _, w := range batch.MigrationWindows {
		windows = append(windows, migration.Window{
			Name:    w.Name,
			Start:   w.Start,
			End:     w.End,
			Lockout: w.Lockout,
			Batch:   batch.Name,
			Config:  w.Config,
		})
	}

	err = d.window.ReplaceByBatch(ctx, d.queue, batch.Name, windows)
	if err != nil {
		return response.SmartError(fmt.Errorf("Failed to update migration windows for batch %q: %w", batch.Name, err))
	}

	err = trans.Commit()
	if err != nil {
		return response.SmartError(fmt.Errorf("Failed commit transaction: %w", err))
	}

	d.logHandler.SendLifecycle(r.Context(), event.NewBatchEvent(event.BatchModified, r, newBatch.ToAPI(windows), newBatch.Name))

	return response.SyncResponseLocation(true, nil, "/"+api.APIVersion+"/batches/"+batch.Name)
}

// swagger:operation GET /1.0/batches/{name}/instances batches batches_instances_get
//
//	Get instances for the batch
//
//	Returns a list of instances assigned to this batch (URLs).
//
//	---
//	produces:
//	  - application/json
//	parameters:
//	  - in: path
//	    name: name
//	    description: Batch name
//	    required: true
//	    type: string
//	responses:
//	  "200":
//	    description: API instances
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
//	          description: List of instances
//	          items:
//	            type: string
//	          example:
//	            - /1.0/instances/foo
//	            - /1.0/instances/bar
//	  "403":
//	    $ref: "#/responses/Forbidden"
//	  "500":
//	    $ref: "#/responses/InternalServerError"

// swagger:operation GET /1.0/batches/{name}/instances?recursion=1 batches batches_instances_get_recursion
//
//	Get instances for the batch
//
//	Returns a list of instances assigned to this batch (structs).
//
//	---
//	produces:
//	  - application/json
//	parameters:
//	  - in: path
//	    name: name
//	    description: Batch name
//	    required: true
//	    type: string
//	responses:
//	  "200":
//	    description: API instances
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
//	          description: List of instances
//	          items:
//	            $ref: "#/definitions/Instance"
//	  "403":
//	    $ref: "#/responses/Forbidden"
//	  "500":
//	    $ref: "#/responses/InternalServerError"
func batchInstancesGet(d *Daemon, r *http.Request) response.Response {
	name := r.PathValue("name")

	// Parse the recursion field.
	recursion, err := strconv.Atoi(r.FormValue("recursion"))
	if err != nil {
		recursion = 0
	}

	ctx, trans := transaction.Begin(r.Context())
	defer func() {
		rollbackErr := trans.Rollback()
		if rollbackErr != nil {
			response.SmartError(fmt.Errorf("Transaction rollback failed: %v, reason: %w", rollbackErr, err))
		}
	}()

	batch, err := d.batch.GetByName(ctx, name)
	if err != nil {
		return response.SmartError(err)
	}

	instances, err := d.instance.GetAllByBatch(ctx, batch.Name)
	if err != nil {
		return response.SmartError(err)
	}

	if recursion == 1 {
		result := make([]api.Instance, 0, len(instances))

		for _, instance := range instances {
			result = append(result, instance.ToAPI())
		}

		return response.SyncResponse(true, result)
	}

	result := make([]string, 0, len(instances))
	for _, instance := range instances {
		result = append(result, fmt.Sprintf("/%s/instances/%s", api.APIVersion, instance.UUID))
	}

	return response.SyncResponse(true, result)
}

// swagger:operation POST /1.0/batches/{name}/start batches batches_start_post
//
//	Start a batch
//
//	Starts a batch and begins the migration process for its instances.
//
//	---
//	produces:
//	  - application/json
//	parameters:
//	  - in: path
//	    name: name
//	    description: Batch name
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
var batchStartLock sync.Mutex

func batchStartPost(d *Daemon, r *http.Request) response.Response {
	batchStartLock.Lock()
	defer batchStartLock.Unlock()

	err := d.WaitForSchemaUpdate(r.Context())
	if err != nil {
		return response.SmartError(err)
	}

	batchName := r.PathValue("name")

	// Check the worker endpoint is valid before starting the batch.
	workerURL, err := url.ParseRequestURI(d.getWorkerEndpoint())
	if err != nil {
		return response.SmartError(fmt.Errorf("Cannot start batch, worker endpoint %q is invalid: %w", d.getWorkerEndpoint(), err))
	}

	if workerURL.Hostname() == "" || workerURL.Hostname() == "0.0.0.0" || workerURL.Hostname() == "::" {
		return response.SmartError(fmt.Errorf("Worker endpoint cannot use a wildcard address: %q", d.getWorkerEndpoint()))
	}

	// The start runs its placement scriptlets with no transaction and manages its own transactions.
	b, err := d.batch.StartBatchByName(r.Context(), batchName, d.window, d.network, d.queue)
	if err != nil {
		return response.SmartError(err)
	}

	// The batch has started: a failed read for the lifecycle event does not change that, so it is only logged.
	windows, err := d.window.GetAllByBatch(r.Context(), batchName)
	if err != nil {
		slog.Warn("Failed to read the migration windows of a started batch", slog.String("batch", batchName), slog.Any("error", err))
		windows = nil
	}

	batch := b.ToAPI(windows)

	d.logHandler.SendLifecycle(r.Context(), event.NewBatchEvent(event.BatchStarted, r, batch, batch.Name))

	return response.SyncResponse(true, nil)
}

// swagger:operation POST /1.0/batches/{name}/stop batches batches_stop_post
//
//	Stop a batch
//
//	Stops a batch and suspends the migration process for its instances.
//
//	---
//	produces:
//	  - application/json
//	parameters:
//	  - in: path
//	    name: name
//	    description: Batch name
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
func batchStopPost(d *Daemon, r *http.Request) response.Response {
	// Exclusively grab the worker lock so migration actions don't interfere.
	workerLock.Lock()
	defer workerLock.Unlock()

	name := r.PathValue("name")

	var batch api.Batch
	err := transaction.Do(r.Context(), func(ctx context.Context) error {
		b, err := d.batch.StopBatchByName(ctx, name)
		if err != nil {
			return err
		}

		windows, err := d.window.GetAllByBatch(ctx, name)
		if err != nil {
			return err
		}

		batch = b.ToAPI(windows)

		return nil
	})
	if err != nil {
		return response.SmartError(err)
	}

	d.logHandler.SendLifecycle(r.Context(), event.NewBatchEvent(event.BatchStopped, r, batch, batch.Name))

	return response.SyncResponse(true, nil)
}

func cleanupTargetVM(ctx context.Context, t target.Target, name string, placement api.Placement, owner target.Owner, requireWorkerVolume bool) error {
	err := t.CleanupVM(ctx, name, owner, requireWorkerVolume)
	if target.CleanupOutcome(err) == target.CleanupUncertain {
		slog.Warn("Cleanup refused: ownership does not match this queue entry. Verify the target manually.", slog.String("instance", name), slog.String("project", placement.TargetProject), slog.String("target", placement.TargetName))
	}

	return err
}

// swagger:operation POST /1.0/batches/{name}/:reset batches batches_reset_post
//
//	Reset a batch
//
//	Resets a batch, removes all queue entries, and cleans up incomplete target VMs and volumes.
//	While settling, metadata.message is "The reset completes when the source restores settle."
//
//	---
//	produces:
//	  - application/json
//	parameters:
//	  - in: path
//	    name: name
//	    description: Batch name
//	    required: true
//	    type: string
//	  - in: query
//	    name: force
//	    description: Reset all queue entries, even finished ones. Finished instances will not be cleaned up from the target.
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
func batchResetPost(d *Daemon, r *http.Request) response.Response {
	// Read the request before the lock: a slow request body must not hold the worker lock.
	name := r.PathValue("name")
	force := r.FormValue("force") == "1"

	workerLock.Lock()
	reset, err := d.resets.Begin(r.Context(), name, force)
	workerLock.Unlock()
	if err != nil {
		return response.SmartError(err)
	}

	ctx := context.WithoutCancel(r.Context())
	batch, settling, err := d.runReset(ctx, reset)
	if err != nil {
		return response.SmartError(err)
	}

	if settling {
		return settlingResponse("The reset completes when the source restores settle.")
	}

	d.sendBatchReset(ctx, r, batch)

	return response.EmptySyncResponse
}

func (d *Daemon) sendBatchReset(ctx context.Context, r *http.Request, batch *migration.Batch) {
	name := batch.Name
	windows, err := d.window.GetAllByBatch(ctx, name)
	if err != nil {
		slog.Warn("Failed to read migration windows after reset", slog.String("batch", name), slog.Any("error", err))
	}

	d.logHandler.SendLifecycle(ctx, event.NewBatchEvent(event.BatchReset, r, batch.ToAPI(windows), name))
}

func (d *Daemon) runReset(ctx context.Context, reset *migration.BatchReset) (*migration.Batch, bool, error) {
	defer reset.Release()

	var settling bool
	var pending error
	for _, c := range reset.Members() {
		q := c.Entry()
		if q.ResetDone() {
			continue
		}

		err := d.resetMember(ctx, c)
		if err != nil {
			pending = errors.Join(pending, fmt.Errorf("Instance %q: %w", q.InstanceUUID, err))
		} else if c.Entry().Obligations == migration.RestoreOwed {
			settling = true
		}
	}

	if pending != nil {
		return nil, false, fmt.Errorf("Batch reset incomplete, run the reset again: %v", pending)
	}

	if settling {
		return nil, true, nil
	}

	batch, err := reset.Finish(ctx)
	return batch, false, err
}

func (d *Daemon) resetMember(ctx context.Context, c *migration.Cancellation) error {
	q := c.Entry()
	if q.MigrationStatus != api.MIGRATIONSTATUS_CANCELED {
		err := c.Commit(ctx, true, d.stopCopyingWorker)
		if err != nil {
			return err
		}
	}

	return d.finishCancellation(ctx, c, c.Entry().Obligations, 0)
}
