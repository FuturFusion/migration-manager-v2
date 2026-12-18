package api

import (
	"context"
	"fmt"
	"net/http"
	"path/filepath"
	"strings"

	"github.com/google/uuid"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/server/auth"
	"github.com/FuturFusion/migration-manager/internal/server/response"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/internal/transaction"
	"github.com/FuturFusion/migration-manager/shared/api"
	"github.com/FuturFusion/migration-manager/shared/api/event"
)

var instanceResetBackgroundImportCmd = APIEndpoint{
	Path: "instances/{uuid}/:reset-background-import",

	Post: APIEndpointAction{Handler: instanceResetBackgroundImport, AccessHandler: allowPermission(auth.ObjectTypeServer, auth.EntitlementCanEdit)},
}

var instanceEnableBackgroundImportCmd = APIEndpoint{
	Path: "instances/{uuid}/:enable-background-import",

	Post: APIEndpointAction{Handler: instanceEnableBackgroundImport, AccessHandler: allowPermission(auth.ObjectTypeServer, auth.EntitlementCanEdit)},
}

var instancePowerCmd = APIEndpoint{
	Path: "instances/{uuid}/:power",

	Post: APIEndpointAction{Handler: instancePower, AccessHandler: allowPermission(auth.ObjectTypeServer, auth.EntitlementCanEdit)},
}

// swagger:operation POST /1.0/instances/{uuid}/:reset-background-import instances instance_reset_background_import
//
//	Reactivates instance background import support
//
//	Resets background import verification for an instance whose source reports background import support, but could not be verified.
//
//	---
//	produces:
//	  - application/json
//	parameters:
//	  - in: path
//	    name: uuid
//	    description: Instance UUID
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
func instanceResetBackgroundImport(d *Daemon, r *http.Request) response.Response {
	uuidString := r.PathValue("uuid")

	instanceUUID, err := uuid.Parse(uuidString)
	if err != nil {
		return response.BadRequest(err)
	}

	action, _ := strings.CutPrefix(":", filepath.Base(r.URL.Path))

	inst, src, err := instanceAndSource(r.Context(), d, instanceUUID)
	if err != nil {
		return response.SmartError(err)
	}

	if inst.SourceType != api.SOURCETYPE_VMWARE {
		return response.SmartError(fmt.Errorf("Instance %q from %q source does not support action %q", inst.UUID, inst.SourceType, action))
	}

	// The check calls the source: it runs outside any transaction.
	var supported bool
	err = withSource(r.Context(), src, "a background import check", func(ctx context.Context, is source.Source) error {
		var err error
		supported, err = is.GetBackgroundImport(ctx, inst.UUID)
		return err
	})
	if err != nil {
		return response.SmartError(err)
	}

	if !supported {
		return response.SmartError(fmt.Errorf("Instance %q (%q) on source %q does not have background import support", inst.UUID, inst.Properties.Location, src.Name))
	}

	var apiInstance api.Instance
	err = transaction.Do(r.Context(), func(ctx context.Context) error {
		// The answer is about the source that was checked.
		inst, err := reloadSourceInstance(ctx, d, inst, src)
		if err != nil {
			return err
		}

		err = d.instance.ResetBackgroundImport(ctx, inst)
		if err != nil {
			return err
		}

		apiInstance = inst.ToAPI()
		return nil
	})
	if err != nil {
		return response.SmartError(err)
	}

	d.logHandler.SendLifecycle(r.Context(), event.NewInstanceEvent(event.InstanceModified, r, apiInstance, apiInstance.UUID))

	return response.EmptySyncResponse
}

// instanceAndSource reads an instance and its source in one short transaction.
func instanceAndSource(ctx context.Context, d *Daemon, instanceUUID uuid.UUID) (*migration.Instance, *migration.Source, error) {
	var inst *migration.Instance
	var src *migration.Source
	err := transaction.Do(ctx, func(ctx context.Context) error {
		var err error
		inst, err = d.instance.GetByUUID(ctx, instanceUUID)
		if err != nil {
			return err
		}

		src, err = d.source.GetByName(ctx, inst.Source)
		return err
	})
	if err != nil {
		return nil, nil, err
	}

	return inst, src, nil
}

// reloadSourceInstance reads the instance again in the write transaction after a source call. It refuses an instance
// that moved to another source or source type, or that was deleted and imported again, during the call, and a source
// whose record or endpoint changed during the call: the answer of the call is then not about this instance.
func reloadSourceInstance(ctx context.Context, d *Daemon, seen *migration.Instance, src *migration.Source) (*migration.Instance, error) {
	inst, err := d.instance.GetByUUID(ctx, seen.UUID)
	if err != nil {
		return nil, err
	}

	if inst.Source != seen.Source || inst.SourceType != seen.SourceType {
		return nil, fmt.Errorf("Instance %q moved to source %q during the source call: %w", inst.UUID, inst.Source, migration.ErrOperationNotPermitted)
	}

	if inst.ID != seen.ID {
		return nil, fmt.Errorf("Instance %q was replaced during the source call: %w", inst.UUID, migration.ErrOperationNotPermitted)
	}

	current, err := d.source.GetByName(ctx, inst.Source)
	if err != nil {
		return nil, err
	}

	before, err := src.GetVMwareProperties()
	if err != nil {
		return nil, err
	}

	after, err := current.GetVMwareProperties()
	if err != nil {
		return nil, err
	}

	if current.ID != src.ID || after.Endpoint != before.Endpoint {
		return nil, fmt.Errorf("Source %q changed during the source call: %w", inst.Source, migration.ErrOperationNotPermitted)
	}

	return inst, nil
}

// withSource connects to the source and runs f. It holds no transaction and no lock: the caller reads before and writes
// after it. The limit is three connection timeouts of the source: one for the connection, and two for a power-off, which
// gives its shutdown wait one connection timeout and then needs a live context for its last power-state check and its
// operator text (powerOffVM in internal/source/vmware.go).
func withSource(ctx context.Context, src *migration.Source, purpose string, f func(ctx context.Context, is source.Source) error) error {
	is, err := source.NewVMSource(src.ToAPI())
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(ctx, 3*is.Timeout())
	defer cancel()

	err = is.Connect(ctx)
	if err != nil {
		return err
	}

	defer disconnectSource(ctx, is, purpose)

	return f(ctx, is)
}

// swagger:operation POST /1.0/instances/{uuid}/:enable-background-import instances instance_enable_background_import
//
//	Enables instance background import support
//
//	Enable background import verification for an instance.
//
//	---
//	produces:
//	  - application/json
//	parameters:
//	  - in: path
//	    name: uuid
//	    description: Instance UUID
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
func instanceEnableBackgroundImport(d *Daemon, r *http.Request) response.Response {
	uuidString := r.PathValue("uuid")

	instanceUUID, err := uuid.Parse(uuidString)
	if err != nil {
		return response.BadRequest(err)
	}

	action, _ := strings.CutPrefix(":", filepath.Base(r.URL.Path))

	// The reservation refuses a queued instance and keeps a batch start and a delete away until the source call ends.
	owner, err := d.queue.ReserveInstance(r.Context(), instanceUUID, migration.OwnerAdmin)
	if err != nil {
		return response.SmartError(err)
	}

	defer d.queue.ReleaseInstance(owner)

	inst, src, err := instanceAndSource(r.Context(), d, instanceUUID)
	if err != nil {
		return response.SmartError(err)
	}

	if inst.SourceType != api.SOURCETYPE_VMWARE {
		return response.SmartError(fmt.Errorf("Instance %q from %q source does not support action %q", inst.UUID, inst.SourceType, action))
	}

	err = withSource(r.Context(), src, "enabling background import", func(ctx context.Context, is source.Source) error {
		return is.EnableBackgroundImport(ctx, inst.UUID)
	})
	if err != nil {
		return response.SmartError(err)
	}

	// The source changed: store the result also when the client went away.
	var apiInstance api.Instance
	err = transaction.Do(context.WithoutCancel(r.Context()), func(ctx context.Context) error {
		inst, err := reloadSourceInstance(ctx, d, inst, src)
		if err != nil {
			return err
		}

		err = d.instance.ResetBackgroundImport(ctx, inst)
		if err != nil {
			return err
		}

		apiInstance = inst.ToAPI()
		return nil
	})
	if err != nil {
		return response.SmartError(err)
	}

	d.logHandler.SendLifecycle(r.Context(), event.NewInstanceEvent(event.InstanceModified, r, apiInstance, apiInstance.UUID))

	return response.EmptySyncResponse
}

// swagger:operation POST /1.0/instances/{uuid}/:power instances instance_power
//
//	Modify the power state of the VM
//
//	Power the VM on or off on its source.
//
//	---
//	produces:
//	  - application/json
//	parameters:
//	  - in: path
//	    name: uuid
//	    description: Instance UUID
//	    required: true
//	    type: string
//	  - in: query
//	    name: state
//	    description: The power state to put the VM in.
//	    type: string
//	    x-example: "on"
//	responses:
//	  "200":
//	    $ref: "#/responses/EmptySyncResponse"
//	  "400":
//	    $ref: "#/responses/BadRequest"
//	  "403":
//	    $ref: "#/responses/Forbidden"
//	  "500":
//	    $ref: "#/responses/InternalServerError"
func instancePower(d *Daemon, r *http.Request) response.Response {
	uuidString := r.PathValue("uuid")

	instanceUUID, err := uuid.Parse(uuidString)
	if err != nil {
		return response.BadRequest(err)
	}

	state := api.PowerState(r.FormValue("state"))
	err = api.ValidatePowerState(string(state))
	if err != nil {
		return response.BadRequest(err)
	}

	// The reservation refuses a queued instance and keeps a batch start and a delete away until the source call ends.
	owner, err := d.queue.ReserveInstance(r.Context(), instanceUUID, migration.OwnerAdmin)
	if err != nil {
		return response.SmartError(err)
	}

	defer d.queue.ReleaseInstance(owner)

	inst, src, err := instanceAndSource(r.Context(), d, instanceUUID)
	if err != nil {
		return response.SmartError(err)
	}

	err = withSource(r.Context(), src, "an instance power change", func(ctx context.Context, is source.Source) error {
		switch state {
		case api.PowerStateOff:
			return is.PowerOffVM(ctx, inst.UUID)
		case api.PowerStateOn:
			return is.PowerOnVM(ctx, inst.UUID)
		default:
			return fmt.Errorf("Action unsupported: %q", state)
		}
	})
	if err != nil {
		return response.SmartError(err)
	}

	// The source changed: store the result also when the client went away.
	var apiInstance api.Instance
	err = transaction.Do(context.WithoutCancel(r.Context()), func(ctx context.Context) error {
		inst, err := reloadSourceInstance(ctx, d, inst, src)
		if err != nil {
			return err
		}

		// Store the state that the source now has: a toggle of the reloaded row could undo a newer sync.
		inst.Properties.Running = state == api.PowerStateOn
		err = d.instance.Update(ctx, inst, false)
		if err != nil {
			return err
		}

		apiInstance = inst.ToAPI()
		return nil
	})
	if err != nil {
		return response.SmartError(err)
	}

	d.logHandler.SendLifecycle(r.Context(), event.NewInstanceEvent(event.InstanceModified, r, apiInstance, apiInstance.UUID))

	return response.EmptySyncResponse
}
