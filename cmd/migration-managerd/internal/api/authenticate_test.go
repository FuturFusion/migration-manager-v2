package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	incusAPI "github.com/lxc/incus/v7/shared/api"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/server/response"
	"github.com/FuturFusion/migration-manager/internal/workertoken"
	"github.com/FuturFusion/migration-manager/shared/api"
)

type workerTokenQueue struct {
	migration.QueueService
	entries map[uuid.UUID]migration.QueueEntry
}

func (q workerTokenQueue) GetByInstanceUUID(_ context.Context, id uuid.UUID) (*migration.QueueEntry, error) {
	entry, ok := q.entries[id]
	if !ok {
		return nil, migration.ErrNotFound
	}

	return &entry, nil
}

func TestWorkerTokenAuthentication(t *testing.T) {
	d := daemonSetup(t)
	close(d.migrationCh)
	instanceA := uuid.MustParse("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa")
	instanceB := uuid.MustParse("bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb")
	tokenA := uuid.New()
	tokenB := uuid.New()
	entries := map[uuid.UUID]migration.QueueEntry{
		instanceA: {InstanceUUID: instanceA, SecretToken: tokenA},
		instanceB: {InstanceUUID: instanceB, SecretToken: tokenB},
	}

	d.queue = workerTokenQueue{QueueService: d.queue, entries: entries}
	client, serverURL := startTestDaemon(t, d, []APIEndpoint{instanceCmd, instanceLogsCmd, artifactsCmd, artifactFileCmd}, []APIEndpoint{workerCommandCmd, workerUpdateCmd, workerLogsCmd})

	transport, ok := client.Transport.(*http.Transport)
	require.True(t, ok)
	workerTransport := transport.Clone()
	workerTransport.TLSClientConfig.Certificates = nil
	defer workerTransport.CloseIdleConnections()
	workerClient := &http.Client{Transport: workerTransport}

	check := func(t *testing.T, method string, path string, query string, allowed bool) {
		t.Helper()
		status, body := probeAPI(t, workerClient, method, serverURL+path+"?"+query, nil, nil)
		if allowed {
			require.NotEqual(t, http.StatusUnauthorized, status, body)
			require.NotEqual(t, http.StatusForbidden, status, body)
		} else {
			require.Equal(t, http.StatusUnauthorized, status, body)
			require.NotContains(t, body, tokenA.String())
			require.NotContains(t, body, tokenB.String())
			require.NotContains(t, body, "canary")
		}
	}

	pathRoutes := []struct {
		name   string
		method string
		path   string
	}{
		{"command", http.MethodPost, "/internal/worker/" + instanceB.String() + "/:command"},
		{"update", http.MethodPost, "/internal/worker/" + instanceB.String() + "/:update"},
		{"logs", http.MethodPost, "/internal/worker/" + instanceB.String() + "/:logs"},
		{"instance", http.MethodGet, "/1.0/instances/" + instanceB.String()},
	}

	pathCases := []struct {
		name    string
		query   string
		allowed bool
	}{
		{"own_token", "secret=" + tokenB.String(), true},
		{"matching_instance", "secret=" + tokenB.String() + "&instance=" + strings.ToUpper(instanceB.String()), true},
		{"other_token", "secret=" + tokenA.String(), false},
		{"other_token_and_instance", "secret=" + tokenA.String() + "&instance=" + instanceA.String(), false},
		{"other_instance", "secret=" + tokenB.String() + "&instance=" + instanceA.String(), false},
		{"duplicate_instance", "secret=" + tokenB.String() + "&instance=" + instanceB.String() + "&instance=" + instanceA.String(), false},
		{"duplicate_secret", "secret=" + tokenB.String() + "&secret=" + tokenB.String(), false},
		{"missing_secret", "", false},
		{"empty_secret", "secret=", false},
		{"invalid_secret", "secret=invalid-canary", false},
		{"empty_instance", "secret=" + tokenB.String() + "&instance=", false},
		{"invalid_instance", "secret=" + tokenB.String() + "&instance=invalid", false},
		{"malformed_query", "secret=" + tokenB.String() + "&ignored=%zz", false},
		{"semicolon_query", "secret=" + tokenB.String() + "&ignored=x;y", false},
	}

	for _, route := range pathRoutes {
		for _, tc := range pathCases {
			t.Run(route.name+"/"+tc.name, func(t *testing.T) {
				check(t, route.method, route.path, tc.query, tc.allowed)
			})
		}
	}

	queryRoutes := []struct {
		name string
		path string
	}{
		{"artifacts", "/1.0/artifacts"},
		{"artifact_file", "/1.0/artifacts/" + uuid.NewString() + "/files/disk.img"},
	}

	queryCases := []struct {
		name    string
		query   string
		allowed bool
	}{
		{"matching_instance", "secret=" + tokenA.String() + "&instance=" + instanceA.String(), true},
		{"uppercase_instance", "secret=" + tokenA.String() + "&instance=" + strings.ToUpper(instanceA.String()), true},
		{"other_instance", "secret=" + tokenA.String() + "&instance=" + instanceB.String(), false},
		{"missing_instance", "secret=" + tokenA.String(), false},
		{"duplicate_instance", "secret=" + tokenA.String() + "&instance=" + instanceA.String() + "&instance=" + instanceA.String(), false},
		{"duplicate_secret", "secret=" + tokenA.String() + "&secret=" + tokenA.String() + "&instance=" + instanceA.String(), false},
		{"malformed_query", "secret=" + tokenA.String() + "&instance=" + instanceA.String() + "&ignored=%zz", false},
	}

	for _, route := range queryRoutes {
		for _, tc := range queryCases {
			t.Run(route.name+"/"+tc.name, func(t *testing.T) {
				check(t, http.MethodGet, route.path, tc.query, tc.allowed)
			})
		}
	}

	for _, route := range pathRoutes {
		if route.method != http.MethodPost {
			continue
		}

		t.Run(route.name+"/form_credentials", func(t *testing.T) {
			form := url.Values{"secret": {tokenB.String()}, "instance": {instanceB.String()}}
			status, body := probeAPI(t, workerClient, route.method, serverURL+route.path, strings.NewReader(form.Encode()), map[string]string{"Content-Type": "application/x-www-form-urlencoded"})
			require.Equal(t, http.StatusUnauthorized, status, body)
			require.NotContains(t, body, tokenB.String())
		})
	}

	t.Run("logs/form_error_redacted", func(t *testing.T) {
		status, body := probeAPI(t, workerClient, http.MethodPost, serverURL+"/internal/worker/"+instanceB.String()+"/:logs?secret="+tokenB.String(), strings.NewReader("a=%zz"), map[string]string{"Content-Type": "application/x-www-form-urlencoded"})
		require.Equal(t, http.StatusUnauthorized, status, body)
		require.NotContains(t, body, "%zz")
	})

	for _, route := range pathRoutes {
		if route.method != http.MethodPost {
			continue
		}

		t.Run(route.name+"/query_wins_over_form", func(t *testing.T) {
			form := url.Values{"secret": {tokenA.String()}, "instance": {instanceA.String()}}
			status, body := probeAPI(t, workerClient, route.method, serverURL+route.path+"?secret="+tokenB.String(), strings.NewReader(form.Encode()), map[string]string{"Content-Type": "application/x-www-form-urlencoded"})
			require.NotEqual(t, http.StatusUnauthorized, status, body)
		})
	}

	// Normal authentication comes first: invalid worker credentials do not refuse an administrator.
	for _, route := range pathRoutes {
		t.Run(route.name+"/administrator", func(t *testing.T) {
			status, body := probeAPI(t, client, route.method, serverURL+route.path+"?secret="+tokenA.String()+"&instance="+instanceA.String(), nil, map[string]string{workertoken.Header: "invalid-canary"})
			require.NotEqual(t, http.StatusUnauthorized, status, body)
		})
	}

	// A route that does not accept tokens refuses a valid worker token.
	t.Run("instance_logs_list/no_token_access", func(t *testing.T) {
		check(t, http.MethodGet, "/1.0/instances/"+instanceB.String()+"/logs", "secret="+tokenB.String()+"&instance="+instanceB.String(), false)
	})

	// A rotated token replaces the old one.
	rotated := uuid.New()
	entries[instanceB] = migration.QueueEntry{InstanceUUID: instanceB, SecretToken: rotated}
	for _, route := range pathRoutes {
		t.Run(route.name+"/rotated_token", func(t *testing.T) {
			check(t, route.method, route.path, "secret="+tokenB.String(), false)
			check(t, route.method, route.path, "secret="+rotated.String(), true)
		})
	}

	entries[instanceB] = migration.QueueEntry{InstanceUUID: instanceB, SecretToken: uuid.Nil}
	for _, route := range pathRoutes {
		t.Run(route.name+"/nil_secret", func(t *testing.T) {
			check(t, route.method, route.path, "secret="+uuid.Nil.String(), false)
		})
	}
}

type workerLookupResult struct {
	status       int
	body         string
	logs         string
	lookups      []uuid.UUID
	boundOnError bool
	accessCalls  int
	handlers     []uuid.UUID
	updates      []api.WorkerResponse
}

type workerLookupFixture struct {
	migration.QueueService
	instance uuid.UUID
	token    uuid.UUID
	client   *http.Client
	base     string

	mu      sync.Mutex
	readErr error
	result  workerLookupResult
}

func (f *workerLookupFixture) GetByInstanceUUID(_ context.Context, id uuid.UUID) (*migration.QueueEntry, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.result.lookups = append(f.result.lookups, id)
	if f.readErr != nil {
		return nil, f.readErr
	}

	if id != f.instance {
		return nil, migration.ErrNotFound
	}

	return &migration.QueueEntry{InstanceUUID: id, SecretToken: f.token}, nil
}

func (f *workerLookupFixture) ProcessWorkerUpdate(_ context.Context, _ uuid.UUID, report api.WorkerResponse) (migration.QueueEntry, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.result.updates = append(f.result.updates, report)
	return migration.QueueEntry{}, nil
}

// Observe the original actions on copies of the endpoints.
func (f *workerLookupFixture) watch(action *APIEndpointAction) {
	authenticate := action.Authenticator
	if authenticate != nil {
		action.Authenticator = func(d *Daemon, w http.ResponseWriter, r *http.Request) (*authenticatorResponse, error) {
			resp, err := authenticate(d, w, r)
			if err != nil {
				_, bound := migration.WorkerAttemptOf(r.Context())
				f.mu.Lock()
				f.result.boundOnError = bound
				f.mu.Unlock()
			}

			return resp, err
		}
	}

	access := action.AccessHandler
	action.AccessHandler = func(d *Daemon, r *http.Request) response.Response {
		f.mu.Lock()
		f.result.accessCalls++
		f.mu.Unlock()
		return access(d, r)
	}

	handle := action.Handler
	action.Handler = func(d *Daemon, r *http.Request) response.Response {
		attempt, _ := migration.WorkerAttemptOf(r.Context())
		f.mu.Lock()
		f.result.handlers = append(f.result.handlers, attempt)
		f.mu.Unlock()
		return handle(d, r)
	}
}

func newWorkerLookupFixture(t *testing.T) *workerLookupFixture {
	t.Helper()

	d := daemonSetup(t)
	t.Cleanup(func() { require.NoError(t, d.db.Close()) })
	close(d.migrationCh)
	f := &workerLookupFixture{QueueService: d.queue, instance: uuid.New(), token: uuid.New()}
	d.queue = f

	public := []APIEndpoint{instanceCmd, instanceLogsCmd, artifactsCmd, artifactFileCmd}
	internal := []APIEndpoint{workerCommandCmd, workerUpdateCmd, workerLogsCmd, workerLoginCmd}
	for i := range public {
		f.watch(&public[i].Get)
	}

	for i := range internal {
		f.watch(&internal[i].Post)
	}

	client, base := startTestDaemon(t, d, public, internal)
	transport, ok := client.Transport.(*http.Transport)
	require.True(t, ok)
	transport.TLSClientConfig.Certificates = nil
	f.client = client
	f.base = base
	return f
}

func (f *workerLookupFixture) probe(t *testing.T, method string, target string, header string, payload []byte, readErr error) workerLookupResult {
	t.Helper()

	f.mu.Lock()
	f.readErr = readErr
	f.result = workerLookupResult{}
	f.mu.Unlock()

	var output diagnosticBuffer
	oldLogger := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&output, &slog.HandlerOptions{Level: slog.LevelDebug})))
	defer slog.SetDefault(oldLogger)

	headers := map[string]string{"Content-Type": "application/json"}
	if header != "" {
		headers[workertoken.Header] = header
	}

	status, body := probeAPI(t, f.client, method, f.base+target, bytes.NewReader(payload), headers)
	logs := strings.ReplaceAll(output.String(), `\u0026`, "&")
	for _, secret := range []string{f.token.String(), header} {
		if secret != "" {
			require.NotContains(t, logs, secret)
			require.NotContains(t, body, secret)
		}
	}

	if status == http.StatusServiceUnavailable || strings.Contains(target, "secret=") {
		require.NotContains(t, logs, target)
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	result := f.result
	result.status, result.body, result.logs = status, body, logs
	return result
}

func (r workerLookupResult) requireStopped(t *testing.T) {
	t.Helper()

	require.False(t, r.boundOnError)
	require.Zero(t, r.accessCalls)
	require.Empty(t, r.handlers)
	require.Empty(t, r.updates)
}

func (r workerLookupResult) requireUnavailable(t *testing.T, instance uuid.UUID, method string, route string, cause string) {
	t.Helper()

	require.Equal(t, http.StatusServiceUnavailable, r.status, r.body)
	want, err := json.Marshal(incusAPI.ResponseRaw{Type: incusAPI.ErrorResponse, Code: http.StatusServiceUnavailable, Error: "Service Unavailable"})
	require.NoError(t, err)
	require.JSONEq(t, string(want), r.body)
	require.NotContains(t, r.body, cause)
	require.Equal(t, []uuid.UUID{instance}, r.lookups)
	r.requireStopped(t)

	require.NotContains(t, r.logs, "Failed to authenticate request with token")
	require.NotContains(t, r.logs, "Rejecting request from unauthenticated client")
	warnings := 0
	for line := range strings.Lines(r.logs) {
		var record map[string]any
		require.NoError(t, json.Unmarshal([]byte(line), &record))
		require.NotEqual(t, "ERROR", record["level"])
		if record["level"] != "WARN" {
			continue
		}

		warnings++
		require.Equal(t, "Worker token queue lookup failed", record["msg"])
		require.Equal(t, instance.String(), record["instance"])
		require.Equal(t, method, record["method"])
		require.Equal(t, route, record["route"])
		require.Equal(t, cause, record["err"])
	}

	require.Equal(t, 1, warnings)
}

func TestWorkerTokenLookupUnavailable(t *testing.T) {
	f := newWorkerLookupFixture(t)
	id, token := f.instance.String(), f.token.String()
	worker := "/internal/worker/" + id
	artifact := uuid.NewString()
	authorize, err := json.Marshal(api.WorkerLoginRequest{Action: api.WorkerLoginAuthorize, Command: api.WORKERCOMMAND_POST_IMPORT, ExecutionID: uuid.NewString()})
	require.NoError(t, err)
	refused, err := json.Marshal(api.WorkerLoginRequest{Action: api.WorkerLoginRefused, GrantID: uuid.NewString()})
	require.NoError(t, err)

	routes := []struct {
		name    string
		method  string
		target  string
		pattern string
		payload []byte
	}{
		{"command", http.MethodPost, worker + "/:command", "/internal/" + workerCommandCmd.Path, nil},
		{"update", http.MethodPost, worker + "/:update", "/internal/" + workerUpdateCmd.Path, nil},
		{"logs", http.MethodPost, worker + "/:logs", "/internal/" + workerLogsCmd.Path, nil},
		{"authorize", http.MethodPost, worker + "/:login", "/internal/" + workerLoginCmd.Path, authorize},
		{"refused", http.MethodPost, worker + "/:login", "/internal/" + workerLoginCmd.Path, refused},
		{"instance", http.MethodGet, "/1.0/instances/" + id, "/1.0/" + instanceCmd.Path, nil},
		{"artifacts", http.MethodGet, "/1.0/artifacts?instance=" + id, "/1.0/" + artifactsCmd.Path, nil},
		{"file", http.MethodGet, "/1.0/artifacts/" + artifact + "/files/disk.img?instance=" + id, "/1.0/" + artifactFileCmd.Path, nil},
	}

	failures := []struct {
		name string
		err  error
	}{
		{"database", errors.New("database-canary")},
		{"canceled", fmt.Errorf("read: %w", context.Canceled)},
		{"deadline", fmt.Errorf("read: %w", context.DeadlineExceeded)},
	}

	for _, route := range routes {
		for _, failure := range failures {
			t.Run(route.name+"/"+failure.name, func(t *testing.T) {
				header := f.probe(t, route.method, route.target, token, route.payload, failure.err)
				header.requireUnavailable(t, f.instance, route.method, route.pattern, failure.err.Error())

				sep := "?"
				if strings.Contains(route.target, "?") {
					sep = "&"
				}

				query := f.probe(t, route.method, route.target+sep+"secret="+token, "", route.payload, failure.err)
				query.requireUnavailable(t, f.instance, route.method, route.pattern, failure.err.Error())
			})
		}
	}

	t.Run("sensitive_cause", func(t *testing.T) {
		target := worker + "/:update"
		pattern := "/internal/" + workerUpdateCmd.Path
		header := f.probe(t, http.MethodPost, target, token, nil, fmt.Errorf("read %s", token))
		header.requireUnavailable(t, f.instance, http.MethodPost, pattern, "[redacted]")

		raw := f.probe(t, http.MethodPost, target, token, nil, fmt.Errorf("read %s%s", f.base, target))
		raw.requireUnavailable(t, f.instance, http.MethodPost, pattern, "[redacted]")

		target += "?secret=" + token
		query := f.probe(t, http.MethodPost, target, "", nil, fmt.Errorf("read %s%s", f.base, target))
		query.requireUnavailable(t, f.instance, http.MethodPost, pattern, "[redacted]")
	})
}

func TestWorkerTokenLookupRefusals(t *testing.T) {
	f := newWorkerLookupFixture(t)
	id, token := f.instance.String(), f.token.String()
	update := "/internal/worker/" + id + "/:update"
	other := uuid.NewString()
	busy := errors.New("database-canary")
	cases := []struct {
		name    string
		method  string
		target  string
		header  string
		err     error
		lookups int
	}{
		{"missing_entry", http.MethodPost, update, token, migration.ErrNotFound, 1},
		{"wrapped_missing", http.MethodPost, update + "?secret=" + token, "", fmt.Errorf("read: %w", migration.ErrNotFound), 1},
		{"wrong_token", http.MethodPost, update, other, nil, 1},
		{"missing", http.MethodPost, update, "", busy, 0},
		{"invalid_header", http.MethodPost, update, "invalid-canary", busy, 0},
		{"combined_header", http.MethodPost, update, token + "," + token, busy, 0},
		{"invalid_query", http.MethodPost, update + "?secret=invalid-canary", "", busy, 0},
		{"malformed_query", http.MethodPost, update + "?ignored=%zz", token, busy, 0},
		{"duplicate", http.MethodPost, update + "?secret=" + token + "&secret=" + token, "", busy, 0},
		{"conflict", http.MethodPost, update + "?secret=" + token, other, busy, 0},
		{"wrong_instance", http.MethodPost, update + "?instance=" + other, token, busy, 0},
		{"default_only", http.MethodGet, "/1.0/instances/" + id + "/logs?secret=" + token, "", busy, 0},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := f.probe(t, tc.method, tc.target, tc.header, nil, tc.err)
			require.Equal(t, http.StatusUnauthorized, got.status, got.body)
			require.Len(t, got.lookups, tc.lookups)
			got.requireStopped(t)
			require.Contains(t, got.logs, "Rejecting request from unauthenticated client")
			require.NotContains(t, got.logs, "Worker token queue lookup failed")
			require.NotContains(t, got.logs, "invalid-canary")
			require.NotContains(t, got.body, "invalid-canary")
			if tc.method == http.MethodPost {
				require.Contains(t, got.logs, "Failed to authenticate request with token")
			}
		})
	}
}

func TestWorkerTokenLookupRecovery(t *testing.T) {
	f := newWorkerLookupFixture(t)
	report := api.WorkerResponse{Command: api.WORKERCOMMAND_POST_IMPORT, ExecutionID: uuid.NewString(), Status: api.WORKERRESPONSE_SUCCESS}
	payload, err := json.Marshal(report)
	require.NoError(t, err)

	target := "/internal/worker/" + f.instance.String() + "/:update"
	busy := errors.New("database-canary")
	first := f.probe(t, http.MethodPost, target, f.token.String(), payload, busy)
	first.requireUnavailable(t, f.instance, http.MethodPost, "/internal/"+workerUpdateCmd.Path, busy.Error())

	retry := f.probe(t, http.MethodPost, target, f.token.String(), payload, nil)
	require.Equal(t, http.StatusOK, retry.status, retry.body)
	require.Equal(t, []uuid.UUID{f.instance}, retry.lookups)
	require.Equal(t, 1, retry.accessCalls)
	require.Equal(t, []uuid.UUID{f.token}, retry.handlers)
	require.Equal(t, []api.WorkerResponse{report}, retry.updates)
}

func TestWorkerPathInstance(t *testing.T) {
	instance := uuid.MustParse("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa")
	other := uuid.MustParse("bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb")
	cases := []struct {
		name      string
		path      string
		query     string
		wantError bool
	}{
		{"path_only", instance.String(), "", false},
		{"matching_instance", instance.String(), "instance=" + instance.String(), false},
		{"uppercase_query", instance.String(), "instance=" + strings.ToUpper(instance.String()), false},
		{"uppercase_path", strings.ToUpper(instance.String()), "instance=" + instance.String(), false},
		{"missing_path", "", "", true},
		{"invalid_path", "invalid", "", true},
		{"empty_instance", instance.String(), "instance=", true},
		{"invalid_instance", instance.String(), "instance=invalid", true},
		{"other_instance", instance.String(), "instance=" + other.String(), true},
		{"duplicate_instance", instance.String(), "instance=" + instance.String() + "&instance=" + other.String(), true},
		{"duplicate_matching_instance", instance.String(), "instance=" + instance.String() + "&instance=" + instance.String(), true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodPost, "/internal/worker/placeholder/:command?"+tc.query, nil)
			r.SetPathValue("uuid", tc.path)
			query, err := url.ParseQuery(r.URL.RawQuery)
			require.NoError(t, err)

			got, err := workerPathInstance(r, query)
			if tc.wantError {
				require.Error(t, err)
				require.Equal(t, uuid.Nil, got)
				return
			}

			require.NoError(t, err)
			require.Equal(t, instance, got)
		})
	}
}

func TestWorkerQueryInstance(t *testing.T) {
	instance := uuid.MustParse("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa")
	cases := []struct {
		name      string
		query     string
		wantError bool
	}{
		{"instance", "instance=" + instance.String(), false},
		{"uppercase_instance", "instance=" + strings.ToUpper(instance.String()), false},
		{"missing_instance", "", true},
		{"empty_instance", "instance=", true},
		{"invalid_instance", "instance=invalid", true},
		{"duplicate_instance", "instance=" + instance.String() + "&instance=" + instance.String(), true},
		{"duplicate_invalid_instance", "instance=" + instance.String() + "&instance=invalid", true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, "/1.0/artifacts/placeholder/files/disk.img?"+tc.query, nil)
			r.SetPathValue("uuid", uuid.NewString())
			query, err := url.ParseQuery(r.URL.RawQuery)
			require.NoError(t, err)

			got, err := workerQueryInstance(r, query)
			if tc.wantError {
				require.Error(t, err)
				require.Equal(t, uuid.Nil, got)
				return
			}

			require.NoError(t, err)
			require.Equal(t, instance, got)
		})
	}
}
