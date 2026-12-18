package worker

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi/vim25/soap"
	"github.com/vmware/govmomi/vim25/types"

	"github.com/FuturFusion/migration-manager/internal/migratekit/logingate"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// loginDaemon answers the login requests of a worker with answer (a 500 when answer is nil, or status when it is set)
// and records them.
type loginDaemon struct {
	mu       sync.Mutex
	answer   func(api.WorkerLoginRequest) *api.WorkerLoginAnswer
	status   int
	requests []api.WorkerLoginRequest
}

func (d *loginDaemon) serve(t *testing.T) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/internal/worker/vm/:login", r.URL.Path)
		var req api.WorkerLoginRequest
		if !assert.NoError(t, json.NewDecoder(r.Body).Decode(&req)) {
			rw.WriteHeader(http.StatusBadRequest)
			return
		}

		d.mu.Lock()
		d.requests = append(d.requests, req)
		answer := d.answer(req)
		status := d.status
		d.mu.Unlock()
		if status != 0 {
			rw.WriteHeader(status)
			_, _ = rw.Write([]byte(`{"type": "error", "error": "rejected", "error_code": 401}`))
			return
		}

		if answer == nil {
			rw.WriteHeader(http.StatusInternalServerError)
			_, _ = rw.Write([]byte(`{"type": "error", "error": "down", "error_code": 500}`))
			return
		}

		metadata, err := json.Marshal(answer)
		assert.NoError(t, err)
		body, err := json.Marshal(map[string]any{"type": "sync", "status_code": 200, "metadata": json.RawMessage(metadata)})
		assert.NoError(t, err)
		_, _ = rw.Write(body)
	}))
	t.Cleanup(server.Close)
	return server
}

func (d *loginDaemon) actions() []string {
	d.mu.Lock()
	defer d.mu.Unlock()

	actions := make([]string, 0, len(d.requests))
	for _, req := range d.requests {
		actions = append(actions, req.Action+":"+req.GrantID)
	}

	return actions
}

// gatedCommand returns a gated command of a VMware source with password.
func gatedCommand(t *testing.T, command api.WorkerCommandType, password string) api.WorkerCommand {
	t.Helper()
	props, err := json.Marshal(api.VMwareProperties{Endpoint: "vc", Username: "u", Password: password})
	require.NoError(t, err)
	src, err := json.Marshal(api.Source{SourcePut: api.SourcePut{Name: "src", Properties: props}, SourceType: api.SOURCETYPE_VMWARE})
	require.NoError(t, err)
	return api.WorkerCommand{Command: command, SourceType: api.SOURCETYPE_VMWARE, Source: src, ExecutionID: "e1", LoginGate: true}
}

// Without the capability the worker has no gate.
func TestLoginGateNeedsTheCapability(t *testing.T) {
	w := testWorker(t, "http://127.0.0.1:1")
	cmd := gatedCommand(t, api.WORKERCOMMAND_IMPORT_DISKS, "p")
	cmd.LoginGate = false
	require.Nil(t, w.newLoginGate(cmd))
}

// A permission comes only from an answer of the migration manager; every denial and every failed request keeps the
// worker from logging in, with the fixed texts.
func TestLoginGateDenials(t *testing.T) {
	for _, tc := range []struct {
		result  string
		command api.WorkerCommandType
		text    string
	}{
		{api.WorkerLoginHeld, api.WORKERCOMMAND_IMPORT_DISKS, api.WorkerLoginHeldText},
		{api.WorkerLoginChanged, api.WORKERCOMMAND_IMPORT_DISKS, api.WorkerLoginChangedText},
		{api.WorkerLoginDenied, api.WORKERCOMMAND_POST_IMPORT, api.WorkerLoginDeniedText + api.WorkerLoginSourceOffText},
		{"unknown", api.WORKERCOMMAND_FINALIZE_IMPORT, api.WorkerLoginDeniedText + api.WorkerLoginSourceOffText},
	} {
		t.Run(tc.result, func(t *testing.T) {
			daemon := &loginDaemon{answer: func(api.WorkerLoginRequest) *api.WorkerLoginAnswer {
				return &api.WorkerLoginAnswer{Result: tc.result}
			}}

			w := testWorker(t, daemon.serve(t).URL)
			g := w.newLoginGate(gatedCommand(t, tc.command, "p"))
			refused, err := g.Before(t.Context())
			require.Nil(t, refused)
			require.EqualError(t, err, tc.text)
			require.ErrorAs(t, g.Err(), new(*logingate.HeldError))

			// The command asks no more.
			_, err = g.Before(t.Context())
			require.Error(t, err)
			require.Len(t, daemon.actions(), 1)
		})
	}
}

// shortGate makes the wait for an answer of the migration manager short.
func shortGate(t *testing.T, budget time.Duration) {
	t.Helper()
	oldBudget, oldWait, oldMax := loginGateBudget, loginGateWait, loginGateMaxWait
	loginGateBudget, loginGateWait, loginGateMaxWait = budget, time.Millisecond, 5*time.Millisecond
	t.Cleanup(func() { loginGateBudget, loginGateWait, loginGateMaxWait = oldBudget, oldWait, oldMax })
}

// A failed request is no decision: the worker asks again until an answer comes.
func TestLoginGateWaitsForAnAnswer(t *testing.T) {
	shortGate(t, 5*time.Second)
	var failures atomic.Int32
	daemon := &loginDaemon{answer: func(api.WorkerLoginRequest) *api.WorkerLoginAnswer {
		if failures.Add(1) <= 3 {
			return nil
		}

		return &api.WorkerLoginAnswer{Result: api.WorkerLoginAllow, GrantID: uuid.NewString(), BootID: uuid.NewString()}
	}}

	w := testWorker(t, daemon.serve(t).URL)
	g := w.newLoginGate(gatedCommand(t, api.WORKERCOMMAND_IMPORT_DISKS, "p"))
	refused, err := g.Before(t.Context())
	require.NoError(t, err)
	require.NotNil(t, refused)
	require.Len(t, daemon.actions(), 4)
	require.NoError(t, g.Err())
}

// With no answer within the budget the worker logs in once without a grant; a refusal of that login latches the
// credentials, and the next login with no answer does not happen.
func TestLoginGateWithNoAnswer(t *testing.T) {
	shortGate(t, 30*time.Millisecond)
	daemon := &loginDaemon{answer: func(api.WorkerLoginRequest) *api.WorkerLoginAnswer { return nil }}
	w := testWorker(t, daemon.serve(t).URL)

	g := w.newLoginGate(gatedCommand(t, api.WORKERCOMMAND_IMPORT_DISKS, "p"))
	refused, err := g.Before(t.Context())
	require.NoError(t, err)
	require.NotNil(t, refused)
	require.Greater(t, len(daemon.actions()), 1)

	refused()
	require.ErrorAs(t, g.Err(), new(*logingate.RefusedError))
	require.Empty(t, g.refusedGrants())

	next := w.newLoginGate(gatedCommand(t, api.WORKERCOMMAND_IMPORT_DISKS, "p"))
	refused, err = next.Before(t.Context())
	require.Nil(t, refused)
	require.EqualError(t, err, api.WorkerLoginRefusedText)

	// A cancelled command does not log in.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	other := w.newLoginGate(gatedCommand(t, api.WORKERCOMMAND_IMPORT_DISKS, "other"))
	refused, err = other.Before(ctx)
	require.Nil(t, refused)
	require.Error(t, err)
}

// A refused login stops the command, is reported with its grant before the failure report, and latches the
// credentials in the worker process until a save that completed after the refusal.
func TestLoginGateRefusalAndLatch(t *testing.T) {
	var committed atomic.Uint64
	grant, boot := uuid.NewString(), uuid.NewString()
	daemon := &loginDaemon{answer: func(req api.WorkerLoginRequest) *api.WorkerLoginAnswer {
		if req.Action == api.WorkerLoginRefused {
			return &api.WorkerLoginAnswer{Result: api.WorkerLoginPublished, BootID: "b"}
		}

		return &api.WorkerLoginAnswer{Result: api.WorkerLoginAllow, GrantID: grant, BootID: boot, Started: max(3, committed.Load()), Committed: committed.Load()}
	}}

	w := testWorker(t, daemon.serve(t).URL)
	g := w.newLoginGate(gatedCommand(t, api.WORKERCOMMAND_IMPORT_DISKS, "p"))
	refused, err := g.Before(t.Context())
	require.NoError(t, err)
	refused()
	refused()
	require.EqualError(t, g.Err(), api.WorkerLoginRefusedText)
	require.ErrorAs(t, g.Err(), new(*logingate.RefusedError))
	require.Equal(t, []string{grant}, g.refusedGrants())
	require.Equal(t, []string{"authorize:", "refused:" + grant}, daemon.actions())

	// No sibling login of the command.
	_, err = g.Before(t.Context())
	require.Error(t, err)
	require.Len(t, daemon.actions(), 2)

	// The next command with the same credentials re-reports the grant and does not log in.
	next := w.newLoginGate(gatedCommand(t, api.WORKERCOMMAND_IMPORT_DISKS, "p"))
	next.waitReports()
	require.Len(t, daemon.actions(), 3)
	_, err = next.Before(t.Context())
	require.EqualError(t, err, api.WorkerLoginRefusedText)
	require.Equal(t, []string{"authorize:", "refused:" + grant, "refused:" + grant, "authorize:"}, daemon.actions())
	require.Equal(t, []string{grant}, next.refusedGrants())

	// Other credentials are not latched.
	other := w.newLoginGate(gatedCommand(t, api.WORKERCOMMAND_IMPORT_DISKS, "other"))
	_, err = other.Before(t.Context())
	require.NoError(t, err)

	// A save that started before the refusal and completed does not end the latch; a later one does.
	committed.Store(3)
	again := w.newLoginGate(gatedCommand(t, api.WORKERCOMMAND_IMPORT_DISKS, "p"))
	_, err = again.Before(t.Context())
	again.waitReports()
	require.Error(t, err)

	committed.Store(4)
	last := w.newLoginGate(gatedCommand(t, api.WORKERCOMMAND_IMPORT_DISKS, "p"))
	_, err = last.Before(t.Context())
	last.waitReports()
	require.NoError(t, err)
	require.Nil(t, w.loginLatch(last.identity))
}

// The latch of another run of the migration manager ends with any save that completed in the new run.
func TestLoginLatchOfAnotherRun(t *testing.T) {
	latch := loginLatch{boot: "old", started: 7}
	require.False(t, latch.released(api.WorkerLoginAnswer{BootID: "new"}))
	require.True(t, latch.released(api.WorkerLoginAnswer{BootID: "new", Committed: 1}))
	require.False(t, latch.released(api.WorkerLoginAnswer{BootID: "old", Committed: 7}))
	require.True(t, latch.released(api.WorkerLoginAnswer{BootID: "old", Committed: 8}))
	require.NoError(t, logingate.Err(t.Context()))
}

func TestLoginSiblingBoundaries(t *testing.T) {
	w := &Worker{}
	var key [32]byte
	w.setLoginLatch(key, api.WorkerLoginAnswer{GrantID: "a", BootID: "old", Started: 6})
	w.setLoginLatch(key, api.WorkerLoginAnswer{GrantID: "b", BootID: "old", Started: 7})
	answer := api.WorkerLoginAnswer{Result: api.WorkerLoginAllow, BootID: "old", Started: 7, Committed: 7}
	require.False(t, w.releaseLoginLatch(key, answer))
	require.Equal(t, []loginLatch{{grant: "b", boot: "old", started: 7}}, w.loginLatch(key))
	w.setLoginLatch(key, api.WorkerLoginAnswer{})
	answer.Started, answer.Committed = 8, 8
	require.False(t, w.releaseLoginLatch(key, answer))
	require.False(t, w.releaseLoginLatch(key, answer))
	answer.Started, answer.Committed = 9, 9
	require.True(t, w.releaseLoginLatch(key, answer))
}

// A SOAP login that the source refuses ends the command with the fixed text, latches the credentials and reports the
// refusal of its grant.
func TestLoginGateSOAPRefusal(t *testing.T) {
	boot, grant := uuid.NewString(), uuid.NewString()
	daemon := &loginDaemon{answer: func(req api.WorkerLoginRequest) *api.WorkerLoginAnswer {
		if req.Action == api.WorkerLoginRefused {
			return &api.WorkerLoginAnswer{Result: api.WorkerLoginPublished, BootID: boot}
		}

		return &api.WorkerLoginAnswer{Result: api.WorkerLoginAllow, GrantID: grant, BootID: boot, Started: 1}
	}}

	w := testWorker(t, daemon.serve(t).URL)
	fault := &soap.Fault{Code: "ServerFaultCode", String: "Login failure"}
	fault.Detail.Fault = types.InvalidLogin{}
	w.newSource = func(api.Source) (source.Source, error) {
		return &source.SourceMock{ConnectFunc: func(context.Context) error {
			return &source.LoginError{Err: soap.WrapSoapFault(fault)}
		}}, nil
	}

	cmd := gatedCommand(t, api.WORKERCOMMAND_IMPORT_DISKS, "p")
	w.gate = w.newLoginGate(cmd)
	err := w.ensureSourceConnected(t.Context(), cmd)
	require.EqualError(t, err, api.WorkerLoginRefusedText)
	require.ErrorAs(t, w.gate.Err(), new(*logingate.RefusedError))
	require.Equal(t, []string{grant}, w.gate.refusedGrants())
	require.Equal(t, []string{"authorize:", "refused:" + grant}, daemon.actions())
	require.NotEmpty(t, w.loginLatch(w.gate.identity))
}

func TestLoginMalformedAllow(t *testing.T) {
	shortGate(t, 5*time.Second)
	cmd := gatedCommand(t, api.WORKERCOMMAND_POST_IMPORT, "canary")
	calls := 0
	w := progressWorker(cmd.Command, func(*http.Request) (*http.Response, error) {
		calls++
		if calls == 1 {
			return progressResponse(`{"type":"sync","status_code":200,"metadata":{"result":"allow"}}`), nil
		}

		return progressResponse(`{"type":"sync","status_code":200,"metadata":{"result":"denied"}}`), nil
	})
	w.source = nil
	w.newSource = func(api.Source) (source.Source, error) {
		return &source.SourceMock{ConnectFunc: func(context.Context) error {
			t.Fatal("Unexpected SOAP login")
			return nil
		}}, nil
	}

	w.gate = w.newLoginGate(cmd)
	err := w.ensureSourceConnected(t.Context(), cmd)
	require.EqualError(t, err, api.WorkerLoginDeniedText+api.WorkerLoginSourceOffText)
	require.Equal(t, 2, calls)
}

// A rejected request (401 or 403) is no missing answer: the worker does not log in, also not after the budget.
func TestLoginGateRejectedRequest(t *testing.T) {
	shortGate(t, 30*time.Millisecond)
	for _, status := range []int{http.StatusUnauthorized, http.StatusForbidden} {
		daemon := &loginDaemon{status: status, answer: func(api.WorkerLoginRequest) *api.WorkerLoginAnswer { return nil }}
		w := testWorker(t, daemon.serve(t).URL)
		g := w.newLoginGate(gatedCommand(t, api.WORKERCOMMAND_IMPORT_DISKS, "p"))
		refused, err := g.Before(t.Context())
		require.Nil(t, refused)
		require.EqualError(t, err, api.WorkerLoginDeniedText)
		require.Len(t, daemon.actions(), 1)
	}
}

// A hold that the migration manager answered stops a later login with no answer in the same worker process, until a
// save completes after it.
func TestLoginGateHoldOutlastsAnOutage(t *testing.T) {
	shortGate(t, 30*time.Millisecond)
	boot := uuid.NewString()
	var down atomic.Bool
	var committed atomic.Uint64
	daemon := &loginDaemon{answer: func(api.WorkerLoginRequest) *api.WorkerLoginAnswer {
		if down.Load() {
			return nil
		}

		if committed.Load() == 0 {
			return &api.WorkerLoginAnswer{Result: api.WorkerLoginHeld, BootID: boot, Started: 2}
		}

		return &api.WorkerLoginAnswer{Result: api.WorkerLoginAllow, GrantID: uuid.NewString(), BootID: boot, Started: 3, Committed: committed.Load()}
	}}

	w := testWorker(t, daemon.serve(t).URL)
	_, err := w.newLoginGate(gatedCommand(t, api.WORKERCOMMAND_IMPORT_DISKS, "p")).Before(t.Context())
	require.EqualError(t, err, api.WorkerLoginHeldText)

	down.Store(true)
	_, err = w.newLoginGate(gatedCommand(t, api.WORKERCOMMAND_IMPORT_DISKS, "p")).Before(t.Context())
	require.EqualError(t, err, api.WorkerLoginHeldText)

	// A save that started after the hold completed.
	down.Store(false)
	committed.Store(3)
	refused, err := w.newLoginGate(gatedCommand(t, api.WORKERCOMMAND_IMPORT_DISKS, "p")).Before(t.Context())
	require.NoError(t, err)
	require.NotNil(t, refused)
}

// A refused login with no answer gets its baseline from the next answer: a save that completed before does not release
// the latch, a save that starts after the baseline does.
func TestLoginGateLatchWithNoBaseline(t *testing.T) {
	shortGate(t, 30*time.Millisecond)
	boot := uuid.NewString()
	var down atomic.Bool
	var started, committed atomic.Uint64
	down.Store(true)
	started.Store(1)
	committed.Store(1)
	daemon := &loginDaemon{answer: func(api.WorkerLoginRequest) *api.WorkerLoginAnswer {
		if down.Load() {
			return nil
		}

		return &api.WorkerLoginAnswer{Result: api.WorkerLoginAllow, GrantID: uuid.NewString(), BootID: boot, Started: started.Load(), Committed: committed.Load()}
	}}

	w := testWorker(t, daemon.serve(t).URL)
	refused, err := w.newLoginGate(gatedCommand(t, api.WORKERCOMMAND_IMPORT_DISKS, "p")).Before(t.Context())
	require.NoError(t, err)
	refused()

	down.Store(false)
	for range 2 {
		_, err = w.newLoginGate(gatedCommand(t, api.WORKERCOMMAND_IMPORT_DISKS, "p")).Before(t.Context())
		require.EqualError(t, err, api.WorkerLoginRefusedText)
	}

	started.Store(2)
	committed.Store(2)
	refused, err = w.newLoginGate(gatedCommand(t, api.WORKERCOMMAND_IMPORT_DISKS, "p")).Before(t.Context())
	require.NoError(t, err)
	require.NotNil(t, refused)
}
