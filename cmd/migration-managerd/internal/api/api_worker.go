package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/google/uuid"
	incusAPI "github.com/lxc/incus/v7/shared/api"

	"github.com/FuturFusion/migration-manager/internal/logger"
	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/server/auth"
	"github.com/FuturFusion/migration-manager/internal/server/response"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/internal/transaction"
	"github.com/FuturFusion/migration-manager/internal/util"
	"github.com/FuturFusion/migration-manager/shared/api"
	"github.com/FuturFusion/migration-manager/shared/api/event"
)

var workerUpdateCmd = APIEndpoint{
	Path: "worker/{uuid}/:update",

	Post: APIEndpointAction{Handler: workerUpdatePost, AccessHandler: allowPermission(auth.ObjectTypeServer, auth.EntitlementCanEdit), Authenticator: workerPathAuthenticate},
}

var workerCommandCmd = APIEndpoint{
	Path: "worker/{uuid}/:command",

	Post: APIEndpointAction{Handler: workerCommandPost, AccessHandler: allowPermission(auth.ObjectTypeServer, auth.EntitlementCanEdit), Authenticator: workerPathAuthenticate},
}

// A worker can retry a timed-out poll while its previous power check is still running.
var commandRequests sync.Map // uuid.UUID -> struct{}

const (
	finalPowerCheckTimeout = 2 * time.Minute
	finalPowerReadTimeout  = 90 * time.Second
)

// Keep the worker attempt even if the request ends during the check.
func (d *Daemon) finalPowerCheckContext(parent context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), finalPowerCheckTimeout)
	if d.ShutdownCtx == nil {
		return ctx, cancel
	}

	stop := context.AfterFunc(d.ShutdownCtx, cancel)
	if d.ShutdownCtx.Err() != nil {
		cancel()
	}

	return ctx, func() {
		stop()
		cancel()
	}
}

func workerCommandPost(d *Daemon, r *http.Request) response.Response {
	err := d.WaitForSchemaUpdate(r.Context())
	if err != nil {
		return response.SmartError(err)
	}

	uuidString := r.PathValue("uuid")

	instanceUUID, err := uuid.Parse(uuidString)
	if err != nil {
		return response.BadRequest(err)
	}

	_, loaded := commandRequests.LoadOrStore(instanceUUID, struct{}{})
	if loaded {
		return response.BadRequest(fmt.Errorf("Instance %q already has a command request in progress: %w", instanceUUID, migration.ErrOperationNotPermitted))
	}

	defer commandRequests.Delete(instanceUUID)

	poll, err := d.queue.BeginWorkerPoll(r.Context(), instanceUUID)
	if err != nil {
		// A failed rollback wraps the sentinel and must still go through SmartError.
		if err == migration.ErrWorkerEntryFailed {
			return response.SyncResponse(true, api.WorkerCommand{Command: api.WORKERCOMMAND_IDLE})
		}

		return response.SmartError(err)
	}

	defer poll.Abort()
	workerCommand := poll.Command()
	ctx := r.Context()

	// The power observation of this poll is stored at the publication; the start event shows it already (#466).
	var observed *bool
	if poll.PowerCheckPending() {
		var cancel context.CancelFunc
		ctx, cancel = d.finalPowerCheckContext(ctx)
		defer cancel()

		// Leave time for logout and publication.
		readCtx, readCancel := context.WithTimeout(ctx, finalPowerReadTimeout)
		defer readCancel()

		// The power check uses the stored source: the source of the command carries the disk policy of the copy (#248),
		// and the login check and the refusal record work on the stored configuration (#270, #466). The publication
		// checks again that the stored source is the one that the poll read.
		stored, err := d.source.GetByName(readCtx, workerCommand.Source.Name)
		if err != nil {
			return response.SmartError(err)
		}

		var refused []loginKey
		running, err := d.sourcePowerState(readCtx, *stored, instanceUUID, &refused)
		for _, key := range refused {
			d.storeRefusal(ctx, key, "power")
		}

		if err != nil {
			if r.Context().Err() == nil && !errors.Is(err, errLoginSkipped) && !source.LoginRefused(err) {
				contactErr := poll.PowerCheckFailed(r.Context())
				if contactErr != nil {
					slog.Debug("Failed to record worker contact after the final power check", slog.String("instance", instanceUUID.String()), logger.Err(contactErr))
				}
			}

			return response.SmartError(err)
		}

		err = poll.MergePower(ctx, running)
		if err != nil {
			return response.SmartError(err)
		}

		observed = &running
	}

	var apiSourceJSON json.RawMessage
	if workerCommand.Source.Name != "" {
		// Augment only the handler's copy of the source.
		err = workerCommand.Source.AddCACertificates(util.SystemCACertificates())
		if err != nil {
			return response.SmartError(err)
		}

		apiSourceJSON, err = json.Marshal(workerCommand.Source.ToAPI())
		if err != nil {
			return response.SmartError(err)
		}
	}

	getLifecycleData := func(action api.LifecycleAction) (*api.EventLifecycle, error) {
		var eventResp api.EventLifecycle
		err := transaction.Do(ctx, func(ctx context.Context) error {
			q, err := d.queue.GetByInstanceUUID(ctx, instanceUUID)
			if err != nil {
				return err
			}

			if observed != nil {
				q.Placement.Running = *observed
				q.FinalPowerCheckPending = false
				q.ClearPowerCheckWait()
			}

			inst, err := d.instance.GetByUUID(ctx, instanceUUID)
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

			eventResp = event.NewMigrationEvent(action, inst.ToAPI(), q.ToAPI(inst.GetName(), d.queueHandler.LastWorkerUpdate(inst.UUID), *window))

			return nil
		})
		if err != nil {
			return nil, err
		}

		return &eventResp, nil
	}

	var msg *api.EventLifecycle
	switch workerCommand.Command {
	case api.WORKERCOMMAND_IMPORT_DISKS:
		msg, err = getLifecycleData(event.MigrationSyncStarted)
	case api.WORKERCOMMAND_FINALIZE_IMPORT:
		msg, err = getLifecycleData(event.MigrationFinalStarted)
	}

	if err != nil {
		return response.SmartError(err)
	}

	// Rendering and delivery failures still consume an allowance.
	err = poll.Complete(ctx)
	if err != nil {
		return response.SmartError(err)
	}

	if msg != nil {
		d.logHandler.SendLifecycle(ctx, *msg)
	}

	return response.SyncResponseETag(true, api.WorkerCommand{
		IncusAgent:          workerCommand.IncusAgent,
		Command:             workerCommand.Command,
		Location:            workerCommand.Location,
		SourceType:          workerCommand.SourceType,
		Source:              apiSourceJSON,
		Distribution:        workerCommand.Distro,
		DistributionVersion: workerCommand.DistroVersion,
		OSType:              workerCommand.OSType,
		Architecture:        workerCommand.Architecture,
		DiskLibrary:         workerCommand.DiskLibrary,
		ExecutionID:         workerCommand.ExecutionID,
		Cursor:              workerCommand.Cursor,
		ForbidFullCopy:      workerCommand.ForbidFullCopy,
		LoginGate:           loginGated(workerCommand),
	}, workerCommand)
}

func decodeWorkerUpdate(body io.Reader) (api.WorkerResponse, error) {
	var resp api.WorkerResponse
	decoder := json.NewDecoder(body)
	err := decoder.Decode(&resp)
	if err == nil {
		err = decoder.Decode(new(struct{}))
		if err == io.EOF {
			return resp, nil
		}
	}

	var netErr net.Error
	if errors.Is(err, os.ErrDeadlineExceeded) || (errors.As(err, &netErr) && netErr.Timeout()) {
		return api.WorkerResponse{}, incusAPI.StatusErrorf(http.StatusServiceUnavailable, "Worker update read timed out")
	}

	return api.WorkerResponse{}, incusAPI.StatusErrorf(http.StatusBadRequest, "Invalid worker update")
}

func workerUpdatePost(d *Daemon, r *http.Request) response.Response {
	err := d.WaitForSchemaUpdate(r.Context())
	if err != nil {
		return response.SmartError(err)
	}

	uuidString := r.PathValue("uuid")

	instanceUUID, err := uuid.Parse(uuidString)
	if err != nil {
		return response.BadRequest(err)
	}

	resp, err := decodeWorkerUpdate(r.Body)
	if err != nil {
		return response.SmartError(err)
	}

	err = migration.ValidateWorkerExecutionID(resp.ExecutionID)
	if err != nil {
		return response.SmartError(incusAPI.StatusErrorf(http.StatusBadRequest, "%s", err))
	}

	// A refusal that a failure report carries holds the source before the report is processed, so before any recovery
	// logs in (#466). A failed lookup makes the worker send the report again.
	if len(resp.RefusedLoginGrants) > 0 {
		if resp.Status != api.WORKERRESPONSE_FAILED {
			return response.BadRequest(fmt.Errorf("Only FAILED can carry refused logins"))
		}

		err = validLoginGrants(resp.RefusedLoginGrants)
		if err != nil {
			return response.BadRequest(err)
		}

		err = d.reportFailedLoginGrants(r.Context(), instanceUUID, resp.RefusedLoginGrants)
		if err != nil {
			return response.SmartError(err)
		}
	}

	updatedEntry, err := d.queue.ProcessWorkerUpdate(r.Context(), instanceUUID, resp)
	if err != nil {
		return response.SmartError(err)
	}

	// The service published the contact of the report after its commit, under its lock.
	switch resp.Status {
	case api.WORKERRESPONSE_CURSOR:
		return response.SyncResponse(true, api.CursorAck(*resp.Cursor))
	case api.WORKERRESPONSE_HEARTBEAT:
		return response.SyncResponse(true, nil)
	}

	if updatedEntry.Recovery != nil {
		err := d.restoreFailedMigration(context.WithoutCancel(r.Context()), updatedEntry.Recovery)
		if err != nil {
			slog.Error("Failed to recover source VM", slog.String("uuid", uuidString), logger.Err(err))
			return response.InternalError(err)
		}
	}

	// A failure report never announces a completion. A repeat of an accepted failure returns its entry, whose current
	// status can be a later phase (#21).
	if resp.Status == api.WORKERRESPONSE_FAILED {
		return response.SyncResponse(true, nil)
	}

	sendLifecycle := func(action api.LifecycleAction) {
		var eventResp api.EventLifecycle
		err := transaction.Do(r.Context(), func(ctx context.Context) error {
			inst, err := d.instance.GetByUUID(ctx, instanceUUID)
			if err != nil {
				return err
			}

			window, err := d.queue.GetNextWindow(ctx, updatedEntry)
			if err != nil && !incusAPI.StatusErrorCheck(err, http.StatusNotFound) {
				return err
			}

			if window == nil {
				window = &migration.Window{}
			}

			eventResp = event.NewMigrationEvent(action, inst.ToAPI(), updatedEntry.ToAPI(inst.GetName(), d.queueHandler.LastWorkerUpdate(inst.UUID), *window))

			return nil
		})
		if err != nil {
			slog.Error("Failed to load worker lifecycle data", slog.String("uuid", uuidString), logger.Err(err))
			return
		}

		d.logHandler.SendLifecycle(r.Context(), eventResp)
	}

	if updatedEntry.MigrationStatus == api.MIGRATIONSTATUS_IDLE && updatedEntry.ImportStage == migration.IMPORTSTAGE_FINAL {
		sendLifecycle(event.MigrationSyncCompleted)
	} else if updatedEntry.MigrationStatus == api.MIGRATIONSTATUS_WORKER_DONE {
		if resp.Status == api.WORKERRESPONSE_SUCCESS {
			d.wakeState().notify(instanceUUID)
		}

		sendLifecycle(event.MigrationFinalCompleted)
	}

	return response.SyncResponse(true, nil)
}

// recoverOwnedSource runs the restore that a failed migration handed to owner, before owner releases the entry. A
// restore that does not complete stays stored for the watchdog (#236).
func (d *Daemon) recoverOwnedSource(owner *migration.Owner) {
	err := d.restoreErrorSource(context.Background(), owner, nil, 0)
	if err != nil {
		slog.Error("Failed to recover source VM", slog.String("uuid", owner.ID.String()), logger.Err(err))
	}
}

// restoreFailedMigration runs the first restore observation of a failed migration under owner, then releases owner.
// A settling restore is no error: the watchdog completes it (#236).
func (d *Daemon) restoreFailedMigration(ctx context.Context, owner *migration.Owner) error {
	defer d.queue.ReleaseEntries([]*migration.Owner{owner})

	return d.restoreErrorSource(ctx, owner, nil, 0)
}

// workerRecoveryLookupTimeout bounds database access during recovery.
const workerRecoveryLookupTimeout = 30 * time.Second

func recoverWorkerSource(ctx context.Context, d *Daemon, instanceUUID uuid.UUID) error {
	return d.withRecoverySource(ctx, instanceUUID, 0, func(ctx context.Context, s source.Source) error {
		err := s.PowerOnVM(ctx, instanceUUID)
		if err != nil {
			return fmt.Errorf("Failed to power on source VM: %w", err)
		}

		return nil
	})
}

func (d *Daemon) withRecoverySource(ctx context.Context, instanceUUID uuid.UUID, budget time.Duration, run func(context.Context, source.Source) error) error {
	var inst *migration.Instance
	var src *migration.Source
	lookupCtx, cancelLookup := context.WithTimeout(ctx, workerRecoveryLookupTimeout)
	err := transaction.Do(lookupCtx, func(ctx context.Context) error {
		var err error
		inst, err = d.instance.GetByUUID(ctx, instanceUUID)
		if err != nil {
			return fmt.Errorf("Failed to look up instance: %w", err)
		}

		src, err = d.source.GetByName(ctx, inst.Source)
		if err != nil {
			return fmt.Errorf("Failed to look up source: %w", err)
		}

		return nil
	})
	cancelLookup()
	if err != nil {
		return fmt.Errorf("Source recovery lookup failed: %w", err)
	}

	s, err := source.NewVMSource(src.ToAPI())
	if err != nil {
		return fmt.Errorf("Failed to construct source: %w", err)
	}

	// Use the credentials from the bounded lookup to check for a refused login.
	if d.loginRefused(*src) {
		return fmt.Errorf("Cannot recover the source VM: %w", errLoginSkipped)
	}

	recordCtx := ctx
	ctx, cancel := stageContext(ctx, s.Timeout(), budget)
	defer cancel()
	err = s.Connect(ctx)
	if err != nil {
		if source.LoginRefused(err) {
			// Bound the refusal write independently of the connection attempt.
			writeCtx, cancelWrite := context.WithTimeout(recordCtx, workerRecoveryLookupTimeout)
			d.recordLoginRefusal(writeCtx, *src, "recovery")
			cancelWrite()
		}

		return fmt.Errorf("Failed to connect to source: %w", err)
	}

	defer disconnectSource(ctx, s, "worker source recovery")
	return run(ctx, s)
}

// sourcePowerState logs in to the source of the final power check and reads the power state of the VM; it logs out
// before it returns.
func (d *Daemon) sourcePowerState(ctx context.Context, src migration.Source, instUUID uuid.UUID, refused *[]loginKey) (bool, error) {
	powerKey := powerLoginKeyOf(src)
	gen, until := d.powerLogins.admit(powerKey)
	if !until.IsZero() {
		return false, incusAPI.StatusErrorf(http.StatusServiceUnavailable, "Final power check deferred: the outcome of the last VMware login to source %q is unknown; the next login is allowed after %s", src.Name, until.UTC().Format(time.RFC3339))
	}

	s, err := source.NewVMSource(src.ToAPI())
	if err != nil {
		return false, err
	}

	ctx, cancel := context.WithTimeout(ctx, s.Timeout())
	defer cancel()
	err = d.checkLogin(ctx, src)
	if err != nil {
		return false, fmt.Errorf("Cannot check the power state of the source VM: %w", err)
	}

	err = s.Connect(ctx)
	if err != nil {
		d.powerLogins.observe(powerKey, gen, instUUID, err)
		if source.LoginRefused(err) {
			key, fresh := d.publishLoginRefusal(src)
			if fresh {
				*refused = append(*refused, key)
			}
		}

		return false, err
	}

	defer disconnectSource(ctx, s, "the final power state check")
	d.powerLogins.observe(powerKey, gen, instUUID, nil)

	return s.IsRunning(ctx, instUUID)
}
