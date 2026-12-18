package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"

	incusTLS "github.com/lxc/incus/v7/shared/tls"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/server/auth"
	"github.com/FuturFusion/migration-manager/internal/server/response"
	"github.com/FuturFusion/migration-manager/internal/server/util"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/internal/transaction"
	"github.com/FuturFusion/migration-manager/shared/api"
	"github.com/FuturFusion/migration-manager/shared/api/event"
)

var sourcesCmd = APIEndpoint{
	Path: "sources",

	Get:  APIEndpointAction{Handler: sourcesGet, AccessHandler: allowPermission(auth.ObjectTypeServer, auth.EntitlementCanView)},
	Post: APIEndpointAction{Handler: sourcesPost, AccessHandler: allowPermission(auth.ObjectTypeServer, auth.EntitlementCanCreate)},
}

var sourceCmd = APIEndpoint{
	Path: "sources/{name}",

	Delete: APIEndpointAction{Handler: sourceDelete, AccessHandler: allowPermission(auth.ObjectTypeServer, auth.EntitlementCanDelete)},
	Get:    APIEndpointAction{Handler: sourceGet, AccessHandler: allowPermission(auth.ObjectTypeServer, auth.EntitlementCanView)},
	Put:    APIEndpointAction{Handler: sourcePut, AccessHandler: allowPermission(auth.ObjectTypeServer, auth.EntitlementCanEdit)},
}

var sourceSyncCmd = APIEndpoint{
	Path: "sources/{name}/:sync",

	Post: APIEndpointAction{Handler: sourceSyncPost, AccessHandler: allowPermission(auth.ObjectTypeServer, auth.EntitlementCanDelete)},
}

var sourceDumpCmd = APIEndpoint{
	Path: "sources/{name}/:dump",

	Post: APIEndpointAction{Handler: sourceDumpPost, AccessHandler: allowPermission(auth.ObjectTypeServer, auth.EntitlementCanDelete)},
}

// swagger:operation GET /1.0/sources sources sources_get
//
//	Get the sources
//
//	Returns a list of sources (URLs).
//
//	---
//	produces:
//	  - application/json
//	responses:
//	  "200":
//	    description: API sources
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
//	            type: string
//	  "403":
//	    $ref: "#/responses/Forbidden"
//	  "500":
//	    $ref: "#/responses/InternalServerError"

// swagger:operation GET /1.0/sources?recursion=1 sources sources_get_recursion
//
//	Get the sources
//
//	Returns a list of sources (structs).
//
//	---
//	produces:
//	  - application/json
//	responses:
//	  "200":
//	    description: API sources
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
//	            $ref: "#/definitions/Source"
//	  "403":
//	    $ref: "#/responses/Forbidden"
//	  "500":
//	    $ref: "#/responses/InternalServerError"
func sourcesGet(d *Daemon, r *http.Request) response.Response {
	// Parse the recursion field.
	recursion, err := strconv.Atoi(r.FormValue("recursion"))
	if err != nil {
		recursion = 0
	}

	if recursion > 0 {
		sources, err := d.source.GetAll(r.Context())
		if err != nil {
			return response.SmartError(err)
		}

		result := make([]api.Source, 0, len(sources))
		for _, src := range sources {
			if src.SourceType == api.SOURCETYPE_NSX_T && recursion > 1 {
				b, err := fetchNSXSourceProperties(r.Context(), src)
				if err != nil {
					return response.SmartError(err)
				}

				src.Properties = b
			}

			apiSrc, err := publicSource(src)
			if err != nil {
				return response.InternalError(nil)
			}

			_, apiSrc.Syncing = d.syncCache.Read(src.Name)
			result = append(result, apiSrc)
		}

		return response.SyncResponse(true, result)
	}

	sourceNames, err := d.source.GetAllNames(r.Context())
	if err != nil {
		return response.SmartError(err)
	}

	result := make([]string, 0, len(sourceNames))
	for _, name := range sourceNames {
		result = append(result, fmt.Sprintf("/%s/sources/%s", api.APIVersion, name))
	}

	return response.SyncResponse(true, result)
}

// swagger:operation POST /1.0/sources sources sources_post
//
//	Add a source
//
//	Creates a new source.
//
//	---
//	consumes:
//	  - application/json
//	produces:
//	  - application/json
//	parameters:
//	  - in: body
//	    name: source
//	    description: Source configuration
//	    required: true
//	    schema:
//	      $ref: "#/definitions/Source"
//	responses:
//	  "200":
//	    $ref: "#/responses/EmptySyncResponse"
//	  "400":
//	    $ref: "#/responses/BadRequest"
//	  "403":
//	    $ref: "#/responses/Forbidden"
//	  "500":
//	    $ref: "#/responses/InternalServerError"
func sourcesPost(d *Daemon, r *http.Request) response.Response {
	var apiSrc api.Source

	err := json.NewDecoder(r.Body).Decode(&apiSrc)
	if err != nil {
		return response.BadRequest(err)
	}

	apiSrc.Properties, err = resolveSourceProperties(apiSrc.SourceType, apiSrc.Properties, nil)
	if err != nil {
		return response.BadRequest(err)
	}

	src, err := d.source.Create(r.Context(), migration.Source{
		Name:       apiSrc.Name,
		SourceType: apiSrc.SourceType,
		Properties: apiSrc.Properties,
		EndpointFunc: func(s api.Source) (migration.SourceEndpoint, error) {
			switch s.SourceType {
			case api.SOURCETYPE_NSX_T:
				return source.NewInternalNSXSourceFrom(s)
			case api.SOURCETYPE_VROPS:
				return source.NewInternalVROpsSourceFrom(s)
			default:
				return source.NewVMSource(s)
			}
		},
	})
	if err != nil {
		return response.SmartError(fmt.Errorf("Failed creating source %q: %w", apiSrc.Name, err))
	}

	// Trigger a scan of this new source for instances.
	if src.GetExternalConnectivityStatus() == api.EXTERNALCONNECTIVITYSTATUS_OK && src.SourceType == api.SOURCETYPE_VMWARE {
		err = d.syncOneSource(r.Context(), src)
		if err != nil {
			return response.SmartError(fmt.Errorf("Failed to initiate sync from source %q: %w", src.Name, err))
		}
	}

	metadata := make(map[string]string)
	metadata["ConnectivityStatus"] = string(src.GetExternalConnectivityStatus())

	// If waiting on fingerprint confirmation, return it to the user.
	if src.GetExternalConnectivityStatus() == api.EXTERNALCONNECTIVITYSTATUS_TLS_CONFIRM_FINGERPRINT {
		metadata["certFingerprint"] = incusTLS.CertFingerprint(src.GetServerCertificate())
	}

	d.logHandler.SendLifecycle(r.Context(), event.NewSourceEvent(event.SourceCreated, r, sourceForEvent(src), src.Name))

	return response.SyncResponseLocation(true, metadata, "/"+api.APIVersion+"/sources/"+apiSrc.Name)
}

// swagger:operation DELETE /1.0/sources/{name} sources source_delete
//
//	Delete the source
//
//	Removes the source.
//
//	---
//	produces:
//	  - application/json
//	parameters:
//	  - in: path
//	    name: name
//	    description: Source name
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
func sourceDelete(d *Daemon, r *http.Request) response.Response {
	name := r.PathValue("name")

	var apiSrc api.Source
	var sourceID int64
	err := transaction.Do(r.Context(), func(ctx context.Context) error {
		src, err := d.source.GetByName(ctx, name)
		if err != nil {
			return err
		}

		sourceID = src.ID
		apiSrc = sourceForEvent(*src)

		return d.source.DeleteByName(ctx, name, d.instance)
	})
	if err != nil {
		return response.SmartError(err)
	}

	// Wait for inventory publication outside the transaction (#80, #498).
	syncLock.Lock()
	delete(d.inventoryApplied, sourceID)
	syncLock.Unlock()

	d.logHandler.SendLifecycle(r.Context(), event.NewSourceEvent(event.SourceRemoved, r, apiSrc, apiSrc.Name))

	return response.EmptySyncResponse
}

// swagger:operation GET /1.0/sources/{name} sources source_get
//
//	Get the source
//
//	Gets a specific source.
//
//	---
//	produces:
//	  - application/json
//	parameters:
//	  - in: path
//	    name: name
//	    description: Source name
//	    required: true
//	    type: string
//	responses:
//	  "200":
//	    description: Source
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
//	          $ref: "#/definitions/Source"
//	  "403":
//	    $ref: "#/responses/Forbidden"
//	  "500":
//	    $ref: "#/responses/InternalServerError"
func sourceGet(d *Daemon, r *http.Request) response.Response {
	name := r.PathValue("name")
	recursion, err := strconv.Atoi(r.FormValue("recursion"))
	if err != nil {
		recursion = 0
	}

	stored, err := d.source.GetByName(r.Context(), name)
	if err != nil {
		return response.SmartError(err)
	}

	hash, err := util.EtagHash(stored)
	if err != nil {
		return response.InternalError(nil)
	}

	seed := publicSeed("source", hash)
	src := *stored
	if src.SourceType == api.SOURCETYPE_NSX_T && recursion > 0 {
		b, err := fetchNSXSourceProperties(r.Context(), src)
		if err != nil {
			return response.SmartError(err)
		}

		src.Properties = b
	}

	apiSrc, err := publicSource(src)
	if err != nil {
		return response.InternalError(nil)
	}

	_, apiSrc.Syncing = d.syncCache.Read(src.Name)
	return response.SyncResponseETag(true, apiSrc, seed)
}

// fetchNSXSourceProperties returns fresh properties from the NSX manager.
// It releases the client's idle connections before returning to the handler.
func fetchNSXSourceProperties(ctx context.Context, src migration.Source) (json.RawMessage, error) {
	nsxSource, err := source.NewInternalNSXSourceFrom(src.ToAPI())
	if err != nil {
		return nil, err
	}

	defer nsxSource.Close()

	err = nsxSource.Connect(ctx)
	if err != nil {
		return nil, fmt.Errorf("Failed to connect to source %q: %w", src.Name, err)
	}

	err = nsxSource.FetchSourceData(ctx)
	if err != nil {
		return nil, err
	}

	return json.Marshal(nsxSource.NSXSourceProperties)
}

// swagger:operation PUT /1.0/sources/{name} sources source_put
//
//	Update the source
//
//	Updates the source definition.
//
//	---
//	consumes:
//	  - application/json
//	produces:
//	  - application/json
//	parameters:
//	  - in: path
//	    name: name
//	    description: Source name
//	    required: true
//	    type: string
//	  - in: body
//	    name: source
//	    description: Source definition
//	    required: true
//	    schema:
//	      $ref: "#/definitions/Source"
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
func sourcePut(d *Daemon, r *http.Request) response.Response {
	name := r.PathValue("name")

	var apiSrc api.SourcePut

	err := json.NewDecoder(r.Body).Decode(&apiSrc)
	if err != nil {
		return response.BadRequest(err)
	}

	currentSource, err := d.source.GetByName(r.Context(), name)
	if err != nil {
		return response.SmartError(err)
	}

	checkedHash, err := util.EtagHash(currentSource)
	if err != nil {
		return response.SmartError(err)
	}

	err = util.EtagCheck(r, publicSeed("source", checkedHash))
	if err != nil {
		return response.PreconditionFailed(nil)
	}

	apiSrc.Properties, err = resolveSourceProperties(currentSource.SourceType, apiSrc.Properties, currentSource.Properties)
	if err != nil {
		return response.BadRequest(err)
	}

	src := &migration.Source{
		ID:         currentSource.ID,
		Name:       apiSrc.Name,
		SourceType: currentSource.SourceType,
		Properties: apiSrc.Properties,
		EndpointFunc: func(s api.Source) (migration.SourceEndpoint, error) {
			switch s.SourceType {
			case api.SOURCETYPE_NSX_T:
				return source.NewInternalNSXSourceFrom(s)
			case api.SOURCETYPE_VROPS:
				return source.NewInternalVROpsSourceFrom(s)
			default:
				return source.NewVMSource(s)
			}
		},
	}

	credentialSave := false
	if src.SourceType == api.SOURCETYPE_VMWARE {
		err = d.source.CheckModifiable(r.Context(), name, d.instance)
		if errors.Is(err, migration.ErrSourceInActiveBatch) {
			candidate, ok, candidateErr := migration.CredentialCandidate(*currentSource, *src)
			if candidateErr != nil {
				return response.SmartError(fmt.Errorf("Failed updating source %q: %w", apiSrc.Name, candidateErr))
			}

			if !ok {
				return response.SmartError(fmt.Errorf("Failed updating source %q: Unable to update source %q: %w", apiSrc.Name, apiSrc.Name, err))
			}

			src = &candidate
			credentialSave = true
		} else if err != nil {
			return response.SmartError(fmt.Errorf("Failed updating source %q: Unable to update source %q: %w", apiSrc.Name, apiSrc.Name, err))
		}
	}

	// Only a refusal that waits already before the test, and that no refusal renews during it, can be stale after a
	// successful test (#386). The start of the save also makes older worker refusal reports stale once it commits
	// (#466).
	var save *sourceSave
	if src.SourceType == api.SOURCETYPE_VMWARE {
		save = d.beginSourceSave(name)
	}

	defer d.finishSourceSave(save, false, nil)

	// The connectivity check calls the source: it runs before the transaction, which holds the only database
	// connection.
	err = d.source.PrepareUpdate(r.Context(), src)
	if err != nil {
		return response.SmartError(fmt.Errorf("Failed updating source %q: %w", apiSrc.Name, err))
	}

	if credentialSave {
		status := src.GetExternalConnectivityStatus()
		if status == api.EXTERNALCONNECTIVITYSTATUS_AUTH_ERROR {
			return response.BadRequest(errors.New("VMware refused the login. The source credentials were not changed. Verify the credentials before saving again."))
		}

		if status != api.EXTERNALCONNECTIVITYSTATUS_OK {
			return response.BadRequest(fmt.Errorf("The source connectivity check failed (status %s). The source was not changed.", status))
		}

		var original, prepared api.VMwareProperties
		err = json.Unmarshal(currentSource.Properties, &original)
		if err != nil {
			return response.SmartError(err)
		}

		err = json.Unmarshal(src.Properties, &prepared)
		if err != nil {
			return response.SmartError(err)
		}

		if !bytes.Equal(original.ServerCertificate, prepared.ServerCertificate) {
			return response.BadRequest(errors.New("The source presented another certificate; the source was not changed."))
		}
	}

	ctx, trans := transaction.Begin(r.Context())
	defer func() {
		rollbackErr := trans.Rollback()
		if rollbackErr != nil {
			response.SmartError(fmt.Errorf("Transaction rollback failed: %v, reason: %w", rollbackErr, err))
		}
	}()

	// The source must be the one that the request and the check were based on.
	currentSource, err = d.source.GetByName(ctx, name)
	if errors.Is(err, migration.ErrNotFound) {
		return response.PreconditionFailed(fmt.Errorf("Source %q changed during the connectivity check; send the request again", name))
	}

	if err != nil {
		return response.SmartError(err)
	}

	currentHash, err := util.EtagHash(currentSource)
	if err != nil {
		return response.SmartError(err)
	}

	if currentSource.ID != src.ID || currentHash != checkedHash {
		return response.PreconditionFailed(fmt.Errorf("Source %q changed during the connectivity check; send the request again", name))
	}

	if credentialSave {
		err = d.source.UpdateCredentials(ctx, name, src, d.instance)
	} else {
		err = d.source.Update(ctx, name, src, d.instance)
	}

	if err != nil {
		return response.SmartError(fmt.Errorf("Failed updating source %q: %w", apiSrc.Name, err))
	}

	err = trans.Commit()
	if err != nil {
		return response.SmartError(fmt.Errorf("Failed commit transaction: %w", err))
	}

	tested := src.GetExternalConnectivityStatus() == api.EXTERNALCONNECTIVITYSTATUS_OK && src.SourceType == api.SOURCETYPE_VMWARE
	d.finishSourceSave(save, true, src)

	// Trigger a scan of this new source for instances.
	if tested {
		err = d.syncOneSource(r.Context(), *src)
		if err != nil {
			return response.SmartError(fmt.Errorf("The source was saved, but the inventory sync failed: %w", err))
		}
	}

	metadata := make(map[string]string)
	metadata["ConnectivityStatus"] = string(src.GetExternalConnectivityStatus())

	// If waiting on fingerprint confirmation, return it to the user.
	if src.GetExternalConnectivityStatus() == api.EXTERNALCONNECTIVITYSTATUS_TLS_CONFIRM_FINGERPRINT {
		metadata["certFingerprint"] = incusTLS.CertFingerprint(src.GetServerCertificate())
	}

	d.logHandler.SendLifecycle(r.Context(), event.NewSourceEvent(event.SourceModified, r, sourceForEvent(*src), src.Name))

	return response.SyncResponseLocation(true, metadata, "/"+api.APIVersion+"/sources/"+apiSrc.Name)
}

// swagger:operation POST /1.0/sources/{name}/:sync sources source_sync
//
//	Sync source data
//
//	Perform a sync to fetch new source data from a specified source.
//
//	---
//	produces:
//	  - application/json
//	parameters:
//	  - in: path
//	    name: name
//	    description: Source name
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
func sourceSyncPost(d *Daemon, r *http.Request) response.Response {
	name := r.PathValue("name")

	src, err := d.source.GetByName(r.Context(), name)
	if err != nil {
		return response.SmartError(err)
	}

	status := src.GetExternalConnectivityStatus()
	if status != api.EXTERNALCONNECTIVITYSTATUS_OK {
		return response.SmartError(fmt.Errorf("Cannot sync source %q with connectivity status %q", src.Name, status))
	}

	err = d.syncOneSource(r.Context(), *src)
	if err != nil {
		return response.SmartError(err)
	}

	d.logHandler.SendLifecycle(r.Context(), event.NewSourceEvent(event.SourceSynced, r, sourceForEvent(*src), src.Name))

	return response.EmptySyncResponse
}

// swagger:operation POST /1.0/sources/{name}/:dump sources source_dump
//
//	Dump source data
//
//	Dump raw VM properties from the source into the cache directory.
//
//	---
//	produces:
//	  - application/json
//	parameters:
//	  - in: path
//	    name: name
//	    description: Source name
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
func sourceDumpPost(d *Daemon, r *http.Request) response.Response {
	name := r.PathValue("name")

	src, err := d.source.GetByName(r.Context(), name)
	if err != nil {
		return response.SmartError(err)
	}

	status := src.GetExternalConnectivityStatus()
	if status != api.EXTERNALCONNECTIVITYSTATUS_OK {
		return response.SmartError(fmt.Errorf("Cannot dump source %q with connectivity status %q", src.Name, status))
	}

	s, err := source.NewVMSource(src.ToAPI())
	if err != nil {
		return response.SmartError(err)
	}

	ctx, cancel := context.WithTimeout(r.Context(), s.Timeout())
	defer cancel()

	err = s.Connect(ctx)
	if err != nil {
		return response.SmartError(err)
	}

	defer disconnectSource(ctx, s, "a source dump")

	err = s.Dump(ctx)
	if err != nil {
		return response.SmartError(err)
	}

	return response.EmptySyncResponse
}
