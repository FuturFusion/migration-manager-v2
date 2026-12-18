package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// loginPost runs the worker login handler for vm2 with the attempt token (none when token is nil) and returns the
// status code and the answer.
func (f *watchdogFixture) loginPost(t *testing.T, token *uuid.UUID, req api.WorkerLoginRequest) (int, api.WorkerLoginAnswer) {
	t.Helper()
	body, err := json.Marshal(req)
	require.NoError(t, err)
	ctx := t.Context()
	if token != nil {
		ctx = migration.WithWorkerAttempt(ctx, *token)
	}

	r := httptest.NewRequestWithContext(ctx, http.MethodPost, "/:login", bytes.NewReader(body))
	r.SetPathValue("uuid", f.vm2.String())
	w := httptest.NewRecorder()
	require.NoError(t, workerLoginPost(f.d, r).Render(w))
	var resp struct {
		Metadata api.WorkerLoginAnswer `json:"metadata"`
		Error    string                `json:"error"`
	}

	require.NoError(t, json.NewDecoder(w.Body).Decode(&resp))
	if w.Code != http.StatusOK {
		t.Logf("login request answered %d: %s", w.Code, resp.Error)
	}

	return w.Code, resp.Metadata
}

// loginEntry puts vm2 in its background import, dispatches it, and returns its token and execution.
func (f *watchdogFixture) loginEntry(t *testing.T) (uuid.UUID, string) {
	t.Helper()
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, true)
	execution := f.dispatch(t, f.vm2)
	return f.entry(t, f.vm2).SecretToken, execution
}

// storedSource returns the stored source of the fixture.
func storedSource(t *testing.T, f *watchdogFixture) migration.Source {
	t.Helper()
	return (&loginFixture{d: f.d}).stored(t)
}

func authorizeReq(execution string) api.WorkerLoginRequest {
	return api.WorkerLoginRequest{Action: api.WorkerLoginAuthorize, Command: api.WORKERCOMMAND_IMPORT_DISKS, ExecutionID: execution}
}

func refusedReq(grant string) api.WorkerLoginRequest {
	return api.WorkerLoginRequest{Action: api.WorkerLoginRefused, GrantID: grant}
}

// allowed asks for a permission that must be given with a grant, and returns the grant.
func (f *watchdogFixture) allowed(t *testing.T, token uuid.UUID, execution string) string {
	t.Helper()
	code, answer := f.loginPost(t, &token, authorizeReq(execution))
	require.Equal(t, http.StatusOK, code)
	require.Equal(t, api.WorkerLoginAllow, answer.Result)
	require.NotEmpty(t, answer.GrantID)
	require.NotEmpty(t, answer.BootID)
	return answer.GrantID
}

// The permission is bound to the current execution, command and attempt of the entry, and records no contact.
func TestWorkerLoginAuthorize(t *testing.T) {
	f := newWatchdogFixture(t)
	close(f.d.migrationCh)
	token, execution := f.loginEntry(t)
	contact := f.d.queueHandler.LastWorkerUpdate(f.vm2)

	require.Len(t, execution, 36)
	code, denied := f.loginPost(t, &token, authorizeReq(execution[:35]+"é"))
	require.Equal(t, http.StatusForbidden, code)
	require.Empty(t, denied.GrantID)

	f.allowed(t, token, execution)
	require.Equal(t, contact, f.d.queueHandler.LastWorkerUpdate(f.vm2))

	for name, req := range map[string]api.WorkerLoginRequest{
		"older execution": authorizeReq(uuid.NewString()),
		"no execution":    authorizeReq(""),
		"other command":   {Action: api.WorkerLoginAuthorize, Command: api.WORKERCOMMAND_FINALIZE_IMPORT, ExecutionID: execution},
	} {
		code, answer := f.loginPost(t, &token, req)
		require.Equal(t, http.StatusOK, code, name)
		require.Equal(t, api.WorkerLoginDenied, answer.Result, name)
		require.Empty(t, answer.GrantID, name)
	}

	// A request with no worker token or of an older attempt gets no permission.
	code, answer := f.loginPost(t, nil, authorizeReq(execution))
	require.Equal(t, http.StatusUnauthorized, code)
	require.Empty(t, answer.Result)
	other := uuid.New()
	code, _ = f.loginPost(t, &other, authorizeReq(execution))
	require.Equal(t, http.StatusUnauthorized, code)

	// A revoked execution gets no permission.
	f.d.queue.RevokeWorkerExecution(f.vm2)
	_, answer = f.loginPost(t, &token, authorizeReq(execution))
	require.Equal(t, api.WorkerLoginDenied, answer.Result)
}

// A held source and changed credentials get no permission.
func TestWorkerLoginHeldAndChanged(t *testing.T) {
	for _, mode := range []string{"pending", "stored", "changed"} {
		t.Run(mode, func(t *testing.T) {
			f := newWatchdogFixture(t)
			close(f.d.migrationCh)
			token, execution := f.loginEntry(t)
			want := api.WorkerLoginHeld
			if mode == "changed" {
				want = api.WorkerLoginChanged
				src := storedSource(t, f)
				var props api.VMwareProperties
				require.NoError(t, json.Unmarshal(src.Properties, &props))
				props.Password = "new"
				raw, err := json.Marshal(props)
				require.NoError(t, err)
				exec466(t, f.d, `UPDATE sources SET properties = ? WHERE name = 'src'`, raw)
			} else {
				refuse466(t, f.d, mode)
			}

			_, answer := f.loginPost(t, &token, authorizeReq(execution))
			require.Equal(t, want, answer.Result)
			require.Empty(t, answer.GrantID)
		})
	}
}

// After a daemon restart the execution has no binding: the login is permitted unbound, and a held source still gets no
// permission.
func TestWorkerLoginUnboundAfterRestart(t *testing.T) {
	f := newWatchdogFixture(t)
	close(f.d.migrationCh)
	token, execution := f.loginEntry(t)
	f.reopenFailureDB(t)

	_, answer := f.loginPost(t, &token, authorizeReq(execution))
	require.Equal(t, api.WorkerLoginAllowUnbound, answer.Result)
	require.NotEqual(t, uuid.Nil, uuid.MustParse(answer.GrantID))
	_, report := f.loginPost(t, &token, refusedReq(answer.GrantID))
	require.Equal(t, api.WorkerLoginUnbound, report.Result)

	refuse466(t, f.d, "pending")
	_, answer = f.loginPost(t, &token, authorizeReq(execution))
	require.Equal(t, api.WorkerLoginHeld, answer.Result)
}

// A refusal of a permitted login holds the source at once and is stored; a second report of the grant is a duplicate,
// and an unknown grant is unbound.
func TestWorkerRefusalReport(t *testing.T) {
	f := newWatchdogFixture(t)
	close(f.d.migrationCh)
	token, execution := f.loginEntry(t)
	grant := f.allowed(t, token, execution)

	_, answer := f.loginPost(t, &token, refusedReq(uuid.NewString()))
	require.Equal(t, api.WorkerLoginUnbound, answer.Result)

	_, answer = f.loginPost(t, &token, refusedReq(grant))
	require.Equal(t, api.WorkerLoginPublished, answer.Result)
	require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_AUTH_ERROR, storedSource(t, f).GetExternalConnectivityStatus())

	_, answer = f.loginPost(t, &token, refusedReq(grant))
	require.Equal(t, api.WorkerLoginDuplicate, answer.Result)

	// The held source gives no further permission.
	_, answer = f.loginPost(t, &token, authorizeReq(execution))
	require.Equal(t, api.WorkerLoginHeld, answer.Result)

	// A malformed grant is a bad request.
	code, _ := f.loginPost(t, &token, refusedReq("x"))
	require.Equal(t, http.StatusBadRequest, code)
}

// A refusal report of an earlier attempt is stale.
func TestWorkerRefusalOfAnEarlierAttempt(t *testing.T) {
	f := newWatchdogFixture(t)
	close(f.d.migrationCh)
	token, execution := f.loginEntry(t)
	grant := f.allowed(t, token, execution)

	next := uuid.New()
	exec466(t, f.d, `UPDATE queue SET secret_token = ? WHERE id = ?`, next, f.entry(t, f.vm2).ID)
	_, answer := f.loginPost(t, &token, refusedReq(grant))
	require.Equal(t, api.WorkerLoginStale, answer.Result)
	_, answer = f.loginPost(t, &next, refusedReq(grant))
	require.Equal(t, api.WorkerLoginStale, answer.Result)
	require.False(t, f.d.loginRefused(storedSource(t, f)))
}

// The saves of the source decide whether a refusal still applies (#466).
func TestWorkerRefusalAndSaves(t *testing.T) {
	t.Run("committed save after the permission", func(t *testing.T) {
		f := newWatchdogFixture(t)
		close(f.d.migrationCh)
		token, execution := f.loginEntry(t)
		grant := f.allowed(t, token, execution)
		save := f.d.beginSourceSave("src")
		f.d.finishSourceSave(save, true, nil)

		_, answer := f.loginPost(t, &token, refusedReq(grant))
		require.Equal(t, api.WorkerLoginStale, answer.Result)
		require.False(t, f.d.loginPending(storedSource(t, f)))
	})

	t.Run("running save, then committed", func(t *testing.T) {
		f := newWatchdogFixture(t)
		close(f.d.migrationCh)
		token, execution := f.loginEntry(t)
		grant := f.allowed(t, token, execution)
		save := f.d.beginSourceSave("src")

		// The refusal holds at once but is not written while the save runs, also not by a retry.
		_, answer := f.loginPost(t, &token, refusedReq(grant))
		require.Equal(t, api.WorkerLoginPublished, answer.Result)
		src := storedSource(t, f)
		require.True(t, f.d.loginPending(src))
		f.d.retryRefusals(t.Context())
		require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_OK, storedSource(t, f).GetExternalConnectivityStatus())

		// The save tested the credentials: the older refusal is dropped.
		f.d.finishSourceSave(save, true, &src)
		require.False(t, f.d.loginPending(src))
	})

	t.Run("running save, then failed", func(t *testing.T) {
		f := newWatchdogFixture(t)
		close(f.d.migrationCh)
		token, execution := f.loginEntry(t)
		grant := f.allowed(t, token, execution)
		save := f.d.beginSourceSave("src")

		_, answer := f.loginPost(t, &token, refusedReq(grant))
		require.Equal(t, api.WorkerLoginPublished, answer.Result)
		f.d.finishSourceSave(save, false, nil)
		src := storedSource(t, f)
		require.True(t, f.d.loginPending(src))

		// After the save the retry writes it.
		f.d.retryRefusals(t.Context())
		require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_AUTH_ERROR, storedSource(t, f).GetExternalConnectivityStatus())
	})

	t.Run("permission after the save start", func(t *testing.T) {
		f := newWatchdogFixture(t)
		close(f.d.migrationCh)
		token, execution := f.loginEntry(t)
		save := f.d.beginSourceSave("src")
		grant := f.allowed(t, token, execution)

		_, answer := f.loginPost(t, &token, refusedReq(grant))
		require.Equal(t, api.WorkerLoginPublished, answer.Result)
		src := storedSource(t, f)
		f.d.finishSourceSave(save, true, &src)
		require.True(t, f.d.loginPending(src))
	})

	t.Run("two grants on both sides of a save start", func(t *testing.T) {
		f := newWatchdogFixture(t)
		close(f.d.migrationCh)
		token, execution := f.loginEntry(t)
		older := f.allowed(t, token, execution)
		save := f.d.beginSourceSave("src")
		newer := f.allowed(t, token, execution)
		f.d.finishSourceSave(save, true, nil)

		_, answer := f.loginPost(t, &token, refusedReq(older))
		require.Equal(t, api.WorkerLoginStale, answer.Result)
		_, answer = f.loginPost(t, &token, refusedReq(newer))
		require.Equal(t, api.WorkerLoginPublished, answer.Result)
	})

	t.Run("queued write and a save that starts before it", func(t *testing.T) {
		f := newWatchdogFixture(t)
		close(f.d.migrationCh)
		src := storedSource(t, f)
		f.d.privileges.mu.Lock()
		key, write := f.d.privileges.publishWorkerRefusalLocked(src, 0)
		f.d.privileges.mu.Unlock()
		require.True(t, write)

		// The save starts between the publication and its write: the write waits for the end of the save.
		save := f.d.beginSourceSave("src")
		f.d.storeRefusal(t.Context(), key, "worker")
		require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_OK, storedSource(t, f).GetExternalConnectivityStatus())
		require.True(t, f.d.loginPending(src))

		f.d.finishSourceSave(save, false, nil)
		f.d.retryRefusals(t.Context())
		require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_AUTH_ERROR, storedSource(t, f).GetExternalConnectivityStatus())
	})

	t.Run("daemon refusal joins a deferred worker refusal", func(t *testing.T) {
		f := newWatchdogFixture(t)
		close(f.d.migrationCh)
		token, execution := f.loginEntry(t)
		grant := f.allowed(t, token, execution)
		save := f.d.beginSourceSave("src")
		_, answer := f.loginPost(t, &token, refusedReq(grant))
		require.Equal(t, api.WorkerLoginPublished, answer.Result)

		// A daemon login now sees the refusal too: it claims the write, which runs during the save.
		key, fresh := f.d.publishLoginRefusal(storedSource(t, f))
		require.True(t, fresh)
		f.d.storeRefusal(t.Context(), key, "")
		require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_AUTH_ERROR, storedSource(t, f).GetExternalConnectivityStatus())
		f.d.finishSourceSave(save, false, nil)
	})
}

func TestWorkerUpdateValidation(t *testing.T) {
	f := newWatchdogFixture(t)
	close(f.d.migrationCh)
	token, execution := f.loginEntry(t)
	require.Len(t, execution, 36)
	grant := f.allowed(t, token, execution)
	before := f.entry(t, f.vm2)
	contact := f.d.queueHandler.LastWorkerUpdate(f.vm2)
	post := func(body string) *httptest.ResponseRecorder {
		t.Helper()
		ctx := migration.WithWorkerAttempt(t.Context(), token)
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/:update", strings.NewReader(body))
		req.SetPathValue("uuid", f.vm2.String())
		rec := httptest.NewRecorder()
		require.NoError(t, workerUpdatePost(f.d, req).Render(rec))
		return rec
	}

	report, err := json.Marshal(api.WorkerResponse{
		Command:            api.WORKERCOMMAND_IMPORT_DISKS,
		ExecutionID:        execution,
		Status:             api.WORKERRESPONSE_FAILED,
		RefusedLoginGrants: []string{grant},
	})
	require.NoError(t, err)
	valid := string(report)
	const (
		invalid  = "Invalid worker update"
		overlong = "Worker execution ID exceeds 36 bytes"
	)

	for _, tc := range []struct {
		body string
		want string
	}{
		{"", invalid},
		{valid[:len(valid)-1], invalid},
		{valid + " {}", invalid},
		{valid + " !", invalid},
		{strings.Replace(valid, execution, execution+"x", 1), overlong},
		{strings.Replace(valid, execution, execution[:35]+`\u00e9`, 1), overlong},
		{strings.Replace(valid, execution, execution+"x", 1) + " null", invalid},
	} {
		rec := post(tc.body)
		require.Equal(t, http.StatusBadRequest, rec.Code)
		var result struct {
			Error string `json:"error"`
		}

		require.NoError(t, json.NewDecoder(rec.Body).Decode(&result))
		require.Equal(t, tc.want, result.Error)
	}

	f.checkUnreportedGrant(t, grant)
	require.Equal(t, before, f.entry(t, f.vm2))
	require.Equal(t, contact, f.d.queueHandler.LastWorkerUpdate(f.vm2))
	require.Zero(t, f.sourceConnects)
	require.Zero(t, f.d.owners.Len())

	running, err := json.Marshal(api.WorkerResponse{Command: api.WORKERCOMMAND_IMPORT_DISKS, Status: api.WORKERRESPONSE_RUNNING})
	require.NoError(t, err)
	prefix := string(running[:len(running)-1])
	require.Equal(t, http.StatusOK, post(string(running)).Code)
	require.Equal(t, http.StatusOK, post(prefix+`,"execution_id":"","future":true} `+"\n").Code)
	require.Equal(t, http.StatusOK, post(prefix+`,"execution_id":"`+execution+`"}`).Code)
	require.Equal(t, http.StatusBadRequest, post(prefix+`,"execution_id":"stale"}`).Code)
	f.d.queue.RevokeWorkerExecution(f.vm2)
	require.Equal(t, http.StatusBadRequest, post(string(running)).Code)
}

func (f *watchdogFixture) checkUnreportedGrant(t *testing.T, id string) {
	t.Helper()
	src := storedSource(t, f)
	require.False(t, f.d.loginPending(src))
	require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_OK, src.GetExternalConnectivityStatus())
	cache := &f.d.privileges
	cache.mu.Lock()
	defer cache.mu.Unlock()
	grant := cache.grantLocked(f.vm2, id)
	require.NotNil(t, grant)
	require.False(t, grant.reported)
}

// A failure report that carries a refused grant holds the source before the failure is processed: its recovery does
// not log in (#466).
func TestWorkerRefusalInTheFailureReport(t *testing.T) {
	t.Run("immediate", func(t *testing.T) { checkLoginRecovery(t, false) })
	t.Run("owner", func(t *testing.T) { checkLoginRecovery(t, true) })
}

func checkLoginRecovery(t *testing.T, owned bool) {
	t.Helper()

	f := newWatchdogFixture(t)
	close(f.d.migrationCh)
	token, execution := f.loginEntry(t)
	grant := f.allowed(t, token, execution)

	post := func(grants []string) int {
		body, err := json.Marshal(api.WorkerResponse{
			Status: api.WORKERRESPONSE_FAILED, ExecutionID: execution, Command: api.WORKERCOMMAND_IMPORT_DISKS,
			StatusMessage: api.WorkerLoginRefusedText, RefusedLoginGrants: grants,
		})
		require.NoError(t, err)
		ctx := migration.WithWorkerAttempt(t.Context(), token)
		r := httptest.NewRequestWithContext(ctx, http.MethodPost, "/:update", bytes.NewReader(body))
		r.SetPathValue("uuid", f.vm2.String())
		w := httptest.NewRecorder()
		require.NoError(t, workerUpdatePost(f.d, r).Render(w))
		return w.Code
	}

	require.Equal(t, 128, api.WorkerLoginMaxGrants)
	tooMany := make([]string, api.WorkerLoginMaxGrants+1)
	for i := range tooMany {
		tooMany[i] = uuid.NewString()
	}

	require.Equal(t, http.StatusBadRequest, post(tooMany))
	require.Equal(t, http.StatusBadRequest, post([]string{"x"}))
	require.Equal(t, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, f.entry(t, f.vm2).MigrationStatus)

	connects := f.sourceConnects
	if owned {
		exec466(t, f.d, "CREATE TRIGGER fail_write BEFORE UPDATE OF properties ON sources BEGIN SELECT RAISE(FAIL, 'failed'); END")
		release := f.acquire(t, migration.OwnerFinalize, f.vm2)
		require.Equal(t, http.StatusOK, post([]string{grant, grant}))
		release()
	} else {
		require.Equal(t, http.StatusInternalServerError, post([]string{grant, grant}))
	}

	q := f.entry(t, f.vm2)
	require.True(t, q.ErrorRestoreOwed())
	require.Equal(t, api.MIGRATIONSTATUS_ERROR, q.MigrationStatus)
	require.True(t, strings.HasPrefix(q.MigrationStatusMessage, "VMware source refused the login of the migration worker"))
	require.Equal(t, connects, f.sourceConnects)
	require.Zero(t, f.powerOns)
	if owned {
		require.True(t, f.d.loginPending(storedSource(t, f)))
	} else {
		require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_AUTH_ERROR, storedSource(t, f).GetExternalConnectivityStatus())
	}
}

func TestWorkerGrantRetry(t *testing.T) {
	f := newWatchdogFixture(t)
	close(f.d.migrationCh)
	token, execution := f.loginEntry(t)
	grant := f.allowed(t, token, execution)
	src := storedSource(t, f)
	exec466(t, f.d, "UPDATE sources SET properties=? WHERE name='src'", []byte(`{"password":42}`))
	code, _ := f.loginPost(t, &token, refusedReq(grant))
	require.Equal(t, http.StatusInternalServerError, code)
	exec466(t, f.d, "UPDATE sources SET properties=? WHERE name='src'", []byte(src.Properties))
	_, answer := f.loginPost(t, &token, refusedReq(grant))
	require.Equal(t, api.WorkerLoginPublished, answer.Result)
}

// The grant records of an instance with no grant in the last day are dropped when a new grant comes (#466).
func TestWorkerGrantRecordsExpire(t *testing.T) {
	f := newWatchdogFixture(t)
	close(f.d.migrationCh)
	token, execution := f.loginEntry(t)
	now := time.Now()
	old := grantNow
	grantNow = func() time.Time { return now }
	t.Cleanup(func() { grantNow = old })

	grant := f.allowed(t, token, execution)
	other := uuid.New()
	f.d.privileges.mu.Lock()
	f.d.privileges.addGrantLocked(other, &loginGrant{id: uuid.NewString()})
	f.d.privileges.mu.Unlock()

	now = now.Add(loginGrantMaxAge + time.Minute)
	f.d.privileges.mu.Lock()
	f.d.privileges.addGrantLocked(other, &loginGrant{id: uuid.NewString()})
	_, kept := f.d.privileges.grants[f.vm2]
	f.d.privileges.mu.Unlock()
	require.False(t, kept)

	_, answer := f.loginPost(t, &token, refusedReq(grant))
	require.Equal(t, api.WorkerLoginUnbound, answer.Result)
}

// The command of a VMware source asks the worker to gate its logins.
func TestWorkerCommandGatesTheLogins(t *testing.T) {
	for _, phase := range []string{"copy", "prepared", "resend"} {
		t.Run(phase, func(t *testing.T) {
			f := phase466(t, phase, api.DISKLIBRARY_VMWARE)
			for range 2 {
				cmd := f.pollWorkerCommand(t)
				require.True(t, cmd.LoginGate)
				token := f.entry(t, f.vm2).SecretToken
				req := api.WorkerLoginRequest{Action: api.WorkerLoginAuthorize, Command: cmd.Command, ExecutionID: cmd.ExecutionID}
				code, answer := f.loginPost(t, &token, req)
				require.Equal(t, http.StatusOK, code)
				require.Equal(t, api.WorkerLoginAllow, answer.Result)
			}
		})
	}
}
