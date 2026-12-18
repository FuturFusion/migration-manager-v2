package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/google/uuid"
	incusAPI "github.com/lxc/incus/v7/shared/api"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/server/auth"
	"github.com/FuturFusion/migration-manager/internal/server/response"
	"github.com/FuturFusion/migration-manager/internal/util"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// The worker asks for a permission before each login to its VMware source, and reports a login that the source refused
// (#466).
var workerLoginCmd = APIEndpoint{
	Path: "worker/{uuid}/:login",

	Post: APIEndpointAction{Handler: workerLoginPost, AccessHandler: allowPermission(auth.ObjectTypeServer, auth.EntitlementCanEdit), Authenticator: workerPathAuthenticate},
}

// workerLoginLimit bounds the body of a worker login request.
const workerLoginLimit = 64 * 1024

// maxLoginGrants is the number of login permissions that the daemon keeps per instance; the oldest is dropped first.
const maxLoginGrants = api.WorkerLoginMaxGrants

// sourceSaves counts the saves of one source in this run of the daemon.
type sourceSaves struct {
	started   uint64
	committed uint64
	running   map[uint64]struct{}
}

// sourceSave is one save of a source, from its start to its end.
type sourceSave struct {
	name   string
	count  uint64
	before map[loginKey]uint64
	done   bool
}

// loginGrant is one login permission of a worker. It lives only in daemon memory.
type loginGrant struct {
	id       string
	token    uuid.UUID
	sourceID int64
	source   string
	identity loginIdentity
	started  uint64
	reported bool
	created  time.Time
}

// loginGrantMaxAge is the age after which the grant records of an instance with no newer grant are dropped; a refusal
// report comes within minutes of its login (#466).
const loginGrantMaxAge = 24 * time.Hour

// grantNow is the clock of the grant records (replaced in tests).
var grantNow = time.Now

// loginIdentity is what a VMware login uses from the source. It is compared in memory and never stored, sent or logged.
type loginIdentity struct {
	endpoint string
	username string
	password string
}

// loginIdentityOf returns the login identity of a VMware source.
func loginIdentityOf(src migration.Source) (loginIdentity, bool) {
	if src.SourceType != api.SOURCETYPE_VMWARE {
		return loginIdentity{}, false
	}

	var props api.VMwareProperties
	err := json.Unmarshal(src.Properties, &props)
	if err != nil {
		return loginIdentity{}, false
	}

	return loginIdentity{endpoint: props.Endpoint, username: props.Username, password: props.Password}, true
}

// sourceSaveLocks returns the locks that order a worker refusal write against the start of a save.
func (cache *privilegeCache) sourceSaveLocks() interface {
	Lock(string)
	Unlock(string)
} {
	cache.saveLocksOnce.Do(func() {
		locks := util.NewIDLock[string]()
		cache.saveLocks = &locks
	})

	return cache.saveLocks
}

// saveRunningLocked reports whether a save of the source runs. The caller holds cache.mu.
func (cache *privilegeCache) saveRunningLocked(name string) bool {
	saves := cache.saves[name]
	return saves != nil && len(saves.running) > 0
}

// refusedLocked is loginRefused for a caller that holds cache.mu.
func (cache *privilegeCache) refusedLocked(src migration.Source) bool {
	_, pending := cache.pending[cache.pendingKey(src)]
	return src.SourceType == api.SOURCETYPE_VMWARE && (src.GetExternalConnectivityStatus() == api.EXTERNALCONNECTIVITYSTATUS_AUTH_ERROR || pending)
}

// countsLocked fills the run and the save counts of the source into answer. The caller holds cache.mu.
func (cache *privilegeCache) countsLocked(name string, answer *api.WorkerLoginAnswer) {
	if cache.boot == "" {
		cache.boot = uuid.NewString()
	}

	answer.BootID = cache.boot
	saves := cache.saves[name]
	if saves != nil {
		answer.Started = saves.started
		answer.Committed = saves.committed
	}
}

// beginSourceSave starts a save of a VMware source: it takes the waiting refusals for the #386 rule and counts the
// start, in one section. A worker refusal write of the source that runs finishes first.
func (d *Daemon) beginSourceSave(name string) *sourceSave {
	cache := &d.privileges
	locks := cache.sourceSaveLocks()
	locks.Lock(name)
	defer locks.Unlock(name)

	cache.mu.Lock()
	defer cache.mu.Unlock()

	if cache.saves == nil {
		cache.saves = make(map[string]*sourceSaves)
	}

	saves := cache.saves[name]
	if saves == nil {
		saves = &sourceSaves{running: map[uint64]struct{}{}}
		cache.saves[name] = saves
	}

	saves.started++
	saves.running[saves.started] = struct{}{}
	return &sourceSave{name: name, count: saves.started, before: cache.pendingRefusalsLocked()}
}

// A commit supersedes earlier worker observations. The generation rule also needs a successful test.
func (d *Daemon) finishSourceSave(save *sourceSave, committed bool, saved *migration.Source) {
	if save == nil || save.done {
		return
	}

	save.done = true
	cache := &d.privileges
	cache.mu.Lock()
	defer cache.mu.Unlock()

	saves := cache.saves[save.name]
	delete(saves.running, save.count)
	if !committed {
		return
	}

	saves.committed = max(saves.committed, save.count)
	if saved != nil {
		if saved.GetExternalConnectivityStatus() != api.EXTERNALCONNECTIVITYSTATUS_OK {
			save.before = nil
		}

		cache.clearLoginRefusalLocked(*saved, save.before, save.count)
	}
}

// addGrantLocked keeps a login permission of an instance. The caller holds cache.mu.
func (cache *privilegeCache) addGrantLocked(instance uuid.UUID, grant *loginGrant) {
	if cache.grants == nil {
		cache.grants = make(map[uuid.UUID][]*loginGrant)
	}

	// The grants of an instance are in time order: an instance whose newest grant is old has no live one.
	now := grantNow()
	for id, grants := range cache.grants {
		if now.Sub(grants[len(grants)-1].created) > loginGrantMaxAge {
			delete(cache.grants, id)
		}
	}

	grant.created = now
	grants := append(cache.grants[instance], grant)
	if len(grants) > maxLoginGrants {
		grants = grants[len(grants)-maxLoginGrants:]
	}

	cache.grants[instance] = grants
}

// grantLocked returns a login permission of an instance, or nil. The caller holds cache.mu.
func (cache *privilegeCache) grantLocked(instance uuid.UUID, id string) *loginGrant {
	for _, grant := range cache.grants[instance] {
		if grant.id == id {
			return grant
		}
	}

	return nil
}

// authorizeWorkerLogin decides one login of the worker of instance. A permitted login of a known execution gets a grant
// that a refusal report can name.
func (d *Daemon) authorizeWorkerLogin(ctx context.Context, instance uuid.UUID, req api.WorkerLoginRequest) (api.WorkerLoginAnswer, error) {
	cache := &d.privileges
	var answer api.WorkerLoginAnswer
	err := d.queue.CheckWorkerLogin(ctx, instance, req, func(state migration.WorkerLoginState) error {
		answer = api.WorkerLoginAnswer{Result: api.WorkerLoginDenied}
		if state.Source == nil {
			return nil
		}

		cache.mu.Lock()
		defer cache.mu.Unlock()

		cache.countsLocked(state.Source.Name, &answer)
		current, ok := loginIdentityOf(*state.Source)
		if !state.Current || !ok {
			return nil
		}

		if cache.refusedLocked(*state.Source) {
			answer.Result = api.WorkerLoginHeld
			return nil
		}

		if state.Binding == nil {
			answer.Result = api.WorkerLoginAllowUnbound
			answer.GrantID = uuid.NewString()
			return nil
		}

		bound, ok := loginIdentityOf(state.Binding.Source)
		if !ok || state.Binding.Source.ID != state.Source.ID || state.Binding.Source.Name != state.Source.Name || bound != current {
			answer.Result = api.WorkerLoginChanged
			return nil
		}

		grant := &loginGrant{id: uuid.NewString(), token: state.Token, sourceID: state.Source.ID, source: state.Source.Name, identity: current, started: answer.Started}
		cache.addGrantLocked(instance, grant)
		answer.Result = api.WorkerLoginAllow
		answer.GrantID = grant.id
		return nil
	})
	if err != nil {
		return api.WorkerLoginAnswer{}, err
	}

	return answer, nil
}

// reportWorkerRefusal handles the refusal of the login of one grant. A refusal that still applies to the current
// credentials holds every automatic login of the source before this returns; its database write follows, unless a save
// of the source runs.
func (d *Daemon) reportWorkerRefusal(ctx context.Context, instance uuid.UUID, grantID string) (api.WorkerLoginAnswer, error) {
	cache := &d.privileges
	answer := api.WorkerLoginAnswer{Result: api.WorkerLoginStale}
	var write *loginKey
	var name string
	req := api.WorkerLoginRequest{Action: api.WorkerLoginRefused, GrantID: grantID}
	err := d.queue.CheckWorkerLogin(ctx, instance, req, func(state migration.WorkerLoginState) error {
		cache.mu.Lock()
		defer cache.mu.Unlock()

		answer = api.WorkerLoginAnswer{Result: api.WorkerLoginUnbound}
		grant := cache.grantLocked(instance, grantID)
		if grant == nil {
			return nil
		}

		name = grant.source
		answer.Result = api.WorkerLoginStale
		if grant.token != state.Token {
			return nil
		}

		if grant.reported {
			answer.Result = api.WorkerLoginDuplicate
			return nil
		}

		cache.countsLocked(grant.source, &answer)
		if state.Source == nil || state.Source.ID != grant.sourceID || state.Source.Name != grant.source ||
			state.Source.SourceType != api.SOURCETYPE_VMWARE || answer.Committed > grant.started {
			grant.reported = true
			return nil
		}

		current, ok := loginIdentityOf(*state.Source)
		if !ok {
			return errors.New("Unable to read VMware login identity")
		}

		grant.reported = true
		if current != grant.identity {
			return nil
		}

		key, now := cache.publishWorkerRefusalLocked(*state.Source, grant.started)
		if now {
			write = &key
		}

		answer.Result = api.WorkerLoginPublished
		return nil
	})

	if write != nil {
		writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), workerRecoveryLookupTimeout)
		d.storeRefusal(writeCtx, *write, "worker")
		cancel()
	}

	if err != nil {
		return api.WorkerLoginAnswer{}, err
	}

	if answer.Result == api.WorkerLoginPublished || answer.Result == api.WorkerLoginStale {
		slog.Warn("Worker reported a refused VMware login", slog.String("source", name), slog.String("instance", instance.String()), slog.String("result", answer.Result))
	}

	return answer, nil
}

// validLoginGrants checks the refused grants of a FAILED report before any lookup.
func validLoginGrants(grants []string) error {
	if len(grants) > api.WorkerLoginMaxGrants {
		return fmt.Errorf("A worker report names more than %d refused logins", api.WorkerLoginMaxGrants)
	}

	for i, id := range grants {
		grant, err := uuid.Parse(id)
		if err != nil || grant == uuid.Nil {
			return errors.New("A refused login of a worker report has an invalid identifier")
		}

		grants[i] = grant.String()
	}

	return nil
}

// reportFailedLoginGrants handles the refused grants that a FAILED report carries, before the report is processed, so
// that the source is held before any recovery logs in.
func (d *Daemon) reportFailedLoginGrants(ctx context.Context, instance uuid.UUID, grants []string) error {
	seen := make(map[string]bool, len(grants))
	for _, id := range grants {
		if seen[id] {
			continue
		}

		seen[id] = true
		_, err := d.reportWorkerRefusal(ctx, instance, id)
		if err != nil {
			return err
		}
	}

	return nil
}

// loginGated reports whether the worker gets a permission before each login of the command: every active command of a
// VMware source.
func loginGated(cmd migration.WorkerCommand) bool {
	if cmd.SourceType != api.SOURCETYPE_VMWARE {
		return false
	}

	switch cmd.Command {
	case api.WORKERCOMMAND_IMPORT_DISKS, api.WORKERCOMMAND_FINALIZE_IMPORT, api.WORKERCOMMAND_POST_IMPORT:
		return true
	default:
		return false
	}
}

func workerLoginPost(d *Daemon, r *http.Request) response.Response {
	err := d.WaitForSchemaUpdate(r.Context())
	if err != nil {
		return response.SmartError(err)
	}

	instance, err := uuid.Parse(r.PathValue("uuid"))
	if err != nil {
		return response.BadRequest(err)
	}

	var req api.WorkerLoginRequest
	decoder := json.NewDecoder(http.MaxBytesReader(nil, r.Body, workerLoginLimit))
	decoder.DisallowUnknownFields()
	err = decoder.Decode(&req)
	if err != nil || decoder.Decode(new(any)) != io.EOF {
		return response.BadRequest(errors.New("Invalid worker login request"))
	}

	err = migration.ValidateWorkerExecutionID(req.ExecutionID)
	if err != nil {
		return response.SmartError(incusAPI.StatusErrorf(http.StatusForbidden, "%s", err))
	}

	var answer api.WorkerLoginAnswer
	switch req.Action {
	case api.WorkerLoginAuthorize:
		if req.GrantID != "" {
			return response.BadRequest(errors.New("Unexpected grant"))
		}

		answer, err = d.authorizeWorkerLogin(r.Context(), instance, req)
	case api.WorkerLoginRefused:
		grant, parseErr := uuid.Parse(req.GrantID)
		if parseErr != nil || grant == uuid.Nil || req.Command != api.WORKERCOMMAND_UNKNOWN || req.ExecutionID != "" {
			return response.BadRequest(errors.New("Invalid login grant"))
		}

		answer, err = d.reportWorkerRefusal(r.Context(), instance, grant.String())
	default:
		return response.BadRequest(errors.New("Unknown worker login action"))
	}

	if err != nil {
		return response.SmartError(err)
	}

	return response.SyncResponse(true, answer)
}
