package api

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/migration/endpoint/mock"
	"github.com/FuturFusion/migration-manager/internal/properties"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/internal/workertoken"
	"github.com/FuturFusion/migration-manager/shared/api"
)

func TestWorkerUpdatePost_command(t *testing.T) {
	cases := []struct {
		name    string
		command api.WorkerCommandType

		wantHTTPStatus int
		wantStatus     api.MigrationStatusType
		wantPowerOn    bool
	}{
		{
			name:           "success - failure of an older worker without a command",
			command:        api.WORKERCOMMAND_UNKNOWN,
			wantHTTPStatus: http.StatusOK,
			wantStatus:     api.MIGRATIONSTATUS_ERROR,
			wantPowerOn:    true,
		},
		{
			name:           "success - failure of the current command",
			command:        api.WORKERCOMMAND_FINALIZE_IMPORT,
			wantHTTPStatus: http.StatusOK,
			wantStatus:     api.MIGRATIONSTATUS_ERROR,
			wantPowerOn:    true,
		},
		{
			name:        "error - late failure of another command has no effect",
			command:     api.WORKERCOMMAND_IMPORT_DISKS,
			wantStatus:  api.MIGRATIONSTATUS_FINAL_IMPORT,
			wantPowerOn: false,
		},
	}

	require.NoError(t, properties.InitDefinitions())

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			queueUUID := uuid.New()
			d := daemonSetup(t)
			close(d.migrationCh)
			require.NoError(t, os.MkdirAll(d.os.CacheDir, 0o755))
			srv := httptest.NewTLSServer(restServer(d).Handler)
			t.Cleanup(srv.Close)
			token := uuid.New()

			batch := migration.Batch{
				Name:              "b1",
				Defaults:          api.BatchDefaults{Placement: api.BatchPlacement{Target: "default", TargetProject: "default", StoragePool: "default"}},
				Status:            api.BATCHSTATUS_DEFINED,
				IncludeExpression: "true",
				Config: api.BatchConfig{
					BackgroundSyncInterval:   api.AsDuration(10 * time.Minute),
					FinalBackgroundSyncLimit: api.AsDuration(10 * time.Minute),
				},
			}

			_, err := d.batch.Create(d.ShutdownCtx, batch)
			require.NoError(t, err)
			_, err = d.batch.UpdateStatusByName(d.ShutdownCtx, batch.Name, api.BATCHSTATUS_RUNNING, batch.StatusMessage)
			require.NoError(t, err)

			sourceEndpoint := func(api.Source) (migration.SourceEndpoint, error) {
				return &mock.SourceEndpointMock{
					ConnectFunc: func(ctx context.Context) error { return nil },
					DoBasicConnectivityCheckFunc: func() (api.ExternalConnectivityStatus, *x509.Certificate) {
						return api.EXTERNALCONNECTIVITYSTATUS_OK, nil
					},
				}, nil
			}

			src := migration.Source{Name: "src", SourceType: api.SOURCETYPE_VMWARE, Properties: json.RawMessage(`{"endpoint": "bar", "username":"u", "password":"p"}`), EndpointFunc: sourceEndpoint}
			_, err = d.source.Create(d.ShutdownCtx, src)
			require.NoError(t, err)

			inst := migration.Instance{
				UUID:                 queueUUID,
				Source:               src.Name,
				SourceType:           src.SourceType,
				LastUpdateFromSource: time.Now(),
				Properties:           api.InstanceProperties{InstancePropertiesConfigurable: api.InstancePropertiesConfigurable{Name: "vm"}, Location: "vm", Running: true},
			}

			_, err = d.instance.Create(t.Context(), inst)
			require.NoError(t, err)

			_, err = d.queue.CreateEntry(t.Context(), migration.QueueEntry{
				InstanceUUID:    queueUUID,
				BatchName:       "b1",
				MigrationStatus: api.MIGRATIONSTATUS_FINAL_IMPORT,
				SecretToken:     token,
				ImportStage:     migration.IMPORTSTAGE_FINAL,
				Placement:       api.Placement{TargetName: "tgt", TargetProject: "default", StoragePools: map[string]string{"root": "default"}, Networks: map[string]api.NetworkPlacement{}, Running: true},
			})
			require.NoError(t, err)

			origSource := source.NewVMSource
			defer func() { source.NewVMSource = origSource }()

			var ranPowerOn bool
			connect, disconnect := trackSourceConnections(t)
			source.NewVMSource = func(s api.Source) (source.Source, error) {
				return &source.SourceMock{
					TimeoutFunc:    func() time.Duration { return time.Second },
					GetNameFunc:    func() string { return s.Name },
					ConnectFunc:    connect,
					DisconnectFunc: disconnect,
					IsRunningFunc:  func(context.Context, uuid.UUID) (bool, error) { return false, nil },
					PowerOnVMFunc: func(ctx context.Context, instUUID uuid.UUID) error {
						assert.Equal(t, queueUUID, instUUID)
						ranPowerOn = true
						return nil
					},
				}, nil
			}

			report := api.WorkerResponse{Command: tc.command, Status: api.WORKERRESPONSE_FAILED, StatusMessage: "late failure"}
			if tc.command == api.WORKERCOMMAND_UNKNOWN {
				report.Metadata = make([]byte, 3<<20)
			}

			body, err := json.Marshal(report)
			require.NoError(t, err)

			headers := map[string]string{workertoken.Header: token.String()}
			statusCode, _ := probeAPI(t, srv.Client(), http.MethodPost, srv.URL+"/internal/worker/"+queueUUID.String()+"/:update", bytes.NewReader(body), headers)
			if tc.wantHTTPStatus != 0 {
				require.Equal(t, tc.wantHTTPStatus, statusCode)
			} else {
				require.NotEqual(t, http.StatusOK, statusCode)
			}

			q, err := d.queue.GetByInstanceUUID(t.Context(), queueUUID)
			require.NoError(t, err)
			require.Equal(t, tc.wantStatus, q.MigrationStatus)
			require.Equal(t, tc.wantPowerOn, ranPowerOn)
			if tc.wantPowerOn {
				require.True(t, q.ErrorRestoreOwed())
			}
		})
	}
}

type slowWorkerQueue struct {
	migration.QueueService
	delay time.Duration
}

func (q slowWorkerQueue) ProcessWorkerUpdate(ctx context.Context, id uuid.UUID, update api.WorkerResponse) (migration.QueueEntry, error) {
	time.Sleep(q.delay)
	return q.QueueService.ProcessWorkerUpdate(ctx, id, update)
}

type workerDeadlineWriter struct {
	http.ResponseWriter
	deadlines []time.Time
}

func (w *workerDeadlineWriter) SetReadDeadline(deadline time.Time) error {
	w.deadlines = append(w.deadlines, deadline)
	return http.NewResponseController(w.ResponseWriter).SetReadDeadline(deadline)
}

func TestWorkerBodyDeadline(t *testing.T) {
	old := workerBodyReadTimeout
	require.Equal(t, 30*time.Second, old)
	workerBodyReadTimeout = 300 * time.Millisecond
	t.Cleanup(func() { workerBodyReadTimeout = old })

	for _, proto := range []string{"HTTP/1.1", "HTTP/2.0"} {
		t.Run(proto, func(t *testing.T) {
			checkWorkerBodyDeadline(t, proto)
		})
	}
}

func checkWorkerBodyDeadline(t *testing.T, proto string) {
	t.Helper()
	f := newWatchdogFixture(t)
	d := f.d
	close(d.migrationCh)
	token, execution := f.loginEntry(t)
	grant := f.allowed(t, token, execution)
	before := f.entry(t, f.vm2)
	contact := d.queueHandler.LastWorkerUpdate(f.vm2)
	d.queue = slowWorkerQueue{d.queue, 2 * workerBodyReadTimeout}
	path := "/internal/worker/" + f.vm2.String() + "/:"
	cfg := restServer(d)
	require.Equal(t, 30*time.Second, cfg.ReadHeaderTimeout)
	require.Equal(t, 30*time.Second, cfg.IdleTimeout)
	require.Zero(t, cfg.ReadTimeout)
	require.Zero(t, cfg.WriteTimeout)

	// A recorder cannot install a read deadline.
	rec := httptest.NewRecorder()
	cfg.Handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, path+"update", strings.NewReader("{}")))
	require.Equal(t, http.StatusServiceUnavailable, rec.Code)
	require.Contains(t, rec.Body.String(), "Worker request read deadline unavailable")

	loginStarted := make(chan struct{})
	updateDone := make(chan struct{})
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, proto, r.Proto)
		// Hold the HTTP/2 login stream open across the stalled update's deadline.
		switch r.URL.RawQuery {
		case "wait-for-login":
			defer close(updateDone)
			select {
			case <-loginStarted:
			case <-r.Context().Done():
				return
			}

		case "hold-login":
			close(loginStarted)
			defer func() {
				select {
				case <-updateDone:
				case <-r.Context().Done():
				}
			}()
		}

		probe := &workerDeadlineWriter{ResponseWriter: w}
		cfg.Handler.ServeHTTP(probe, r)
		switch {
		case r.Body == http.NoBody, r.URL.Path == path+"command", strings.HasPrefix(r.URL.Path, "/1.0/artifacts/"):
			assert.Empty(t, probe.deadlines)
		case r.ContentLength < 0:
			assert.Len(t, probe.deadlines, 1)
		default:
			if assert.Len(t, probe.deadlines, 2) {
				assert.False(t, probe.deadlines[0].IsZero())
				assert.True(t, probe.deadlines[1].IsZero())
			}
		}
	}))
	srv.EnableHTTP2 = proto == "HTTP/2.0"
	srv.Config.ConnContext = cfg.ConnContext
	srv.Config.ReadHeaderTimeout = time.Second
	srv.TLS = &tls.Config{ClientAuth: cfg.TLSConfig.ClientAuth}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	client := srv.Client()
	client.Timeout = 5 * time.Second
	base := srv.URL + path
	tr, ok := client.Transport.(*http.Transport)
	require.True(t, ok)
	if !srv.EnableHTTP2 {
		headers := map[string]string{workertoken.Header: token.String()}
		code, _ := probeAPI(t, client, http.MethodPost, base+"update", nil, headers)
		require.Equal(t, http.StatusBadRequest, code)

		dial := func() *tls.Conn {
			conn, err := tls.DialWithDialer(&net.Dialer{Timeout: client.Timeout}, "tcp", srv.Listener.Addr().String(), tr.TLSClientConfig.Clone())
			require.NoError(t, err)
			t.Cleanup(func() { _ = conn.Close() })
			require.NoError(t, conn.SetDeadline(time.Now().Add(client.Timeout)))
			return conn
		}

		conn := dial()
		_, err := io.WriteString(conn, "GET / HTTP/1.1\r\nHost: localhost\r\n")
		require.NoError(t, err)
		_, err = conn.Read(make([]byte, 1))
		require.ErrorIs(t, err, io.EOF)

		// Omit the trailer terminator and verify that the connection cannot be reused.
		conn = dial()
		start := time.Now()
		_, err = io.WriteString(conn, "POST "+path+"update HTTP/1.1\r\nHost: localhost\r\n"+
			workertoken.Header+": "+token.String()+"\r\nTransfer-Encoding: chunked\r\n\r\n2\r\n{}\r\n0\r\n")
		require.NoError(t, err)
		reader := bufio.NewReader(conn)
		resp, err := http.ReadResponse(reader, &http.Request{Method: http.MethodPost})
		require.NoError(t, err)
		defer resp.Body.Close()
		require.GreaterOrEqual(t, time.Since(start), workerBodyReadTimeout)
		require.Equal(t, http.StatusBadRequest, resp.StatusCode)
		require.True(t, resp.Close)
		_, err = io.Copy(io.Discard, resp.Body)
		require.NoError(t, err)
		_, err = reader.ReadByte()
		require.ErrorIs(t, err, io.EOF)
	}

	post := func(t *testing.T, action string, body io.Reader) httptrace.GotConnInfo {
		t.Helper()
		var conn httptrace.GotConnInfo
		trace := &httptrace.ClientTrace{GotConn: func(info httptrace.GotConnInfo) { conn = info }}
		req, err := http.NewRequestWithContext(httptrace.WithClientTrace(t.Context(), trace), http.MethodPost, base+action, body)
		require.NoError(t, err)
		req.Header.Set(workertoken.Header, token.String())
		resp, err := client.Do(req)
		require.NoError(t, err)
		defer resp.Body.Close()
		_, err = io.Copy(io.Discard, resp.Body)
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, resp.StatusCode)
		return conn
	}

	failure, err := json.Marshal(api.WorkerResponse{
		Command:            api.WORKERCOMMAND_IMPORT_DISKS,
		ExecutionID:        execution,
		Status:             api.WORKERRESPONSE_FAILED,
		RefusedLoginGrants: []string{grant},
	})
	require.NoError(t, err)
	for _, tc := range []struct {
		name   string
		action string
		prefix string
		code   int
	}{
		{"partial", "update", "{", http.StatusServiceUnavailable},
		{"missing EOF", "update", string(failure), http.StatusServiceUnavailable},
		{"login", "login", "{", http.StatusBadRequest},
		{"logs", "logs", "{", http.StatusBadRequest},
		{"form", "logs", "a=b", http.StatusUnauthorized},
		{"early rejection", "update", "{", http.StatusUnauthorized},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader, writer := io.Pipe()
			ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
			defer cancel()
			stop := context.AfterFunc(ctx, func() { _ = reader.CloseWithError(ctx.Err()) })
			defer stop()
			var conn httptrace.GotConnInfo
			trace := &httptrace.ClientTrace{GotConn: func(info httptrace.GotConnInfo) { conn = info }}
			req, err := http.NewRequestWithContext(httptrace.WithClientTrace(ctx, trace), http.MethodPost, base+tc.action, reader)
			require.NoError(t, err)
			if tc.name != "early rejection" {
				req.Header.Set(workertoken.Header, token.String())
			}

			req.Header.Set("Content-Type", "application/json")
			if tc.name == "form" {
				req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			}

			concurrentLogin := srv.EnableHTTP2 && tc.name == "missing EOF"
			if concurrentLogin {
				req.URL.RawQuery = "wait-for-login"
			}

			start := time.Now()
			done := make(chan struct{})
			go func() {
				defer close(done)
				resp, err := client.Do(req)
				_ = writer.Close()
				if err != nil {
					assert.NoError(t, ctx.Err())
					assert.NotErrorIs(t, err, context.DeadlineExceeded)
					return
				}

				defer resp.Body.Close()
				assert.Equal(t, tc.code, resp.StatusCode)
				if tc.code == http.StatusServiceUnavailable {
					var result struct {
						Error string `json:"error"`
					}

					assert.NoError(t, json.NewDecoder(resp.Body).Decode(&result))
					assert.Equal(t, "Worker update read timed out", result.Error)
				}
			}()

			defer func() {
				_ = writer.Close()
				<-done
			}()

			_, err = io.WriteString(writer, tc.prefix)
			if tc.name != "early rejection" {
				require.NoError(t, err)
			}

			var other httptrace.GotConnInfo
			if concurrentLogin {
				login, err := json.Marshal(authorizeReq(execution))
				require.NoError(t, err)
				other = post(t, "login?hold-login", bytes.NewReader(login))
				require.True(t, other.Reused)
				require.False(t, other.WasIdle)
			}

			<-done
			require.NoError(t, ctx.Err())
			if tc.name != "early rejection" {
				require.GreaterOrEqual(t, time.Since(start), workerBodyReadTimeout)
			}

			if other.Conn != nil {
				require.Same(t, conn.Conn, other.Conn)
			}
		})
	}

	require.Equal(t, before, f.entry(t, f.vm2))
	require.Equal(t, contact, d.queueHandler.LastWorkerUpdate(f.vm2))
	require.Zero(t, f.sourceConnects)
	f.checkUnreportedGrant(t, grant)

	report, err := json.Marshal(api.WorkerResponse{
		Command:       api.WORKERCOMMAND_IMPORT_DISKS,
		ExecutionID:   execution,
		Status:        api.WORKERRESPONSE_RUNNING,
		StatusMessage: "copying",
	})
	require.NoError(t, err)
	update := post(t, "update", bytes.NewReader(report))
	require.Equal(t, "copying", f.entry(t, f.vm2).MigrationStatusMessage)
	poll := post(t, "command", nil)
	require.True(t, poll.Reused)
	require.Same(t, update.Conn, poll.Conn)

	checkSlowArtifactUpload(t, d, srv, tr)
}

func checkSlowArtifactUpload(t *testing.T, d *Daemon, srv *httptest.Server, tr *http.Transport) {
	t.Helper()
	art, err := d.artifact.Create(t.Context(), migration.Artifact{
		UUID:       uuid.New(),
		Type:       api.ARTIFACTTYPE_SDK,
		Properties: api.ArtifactPut{SourceType: api.SOURCETYPE_VMWARE, Description: "SDK"},
	})
	require.NoError(t, err)
	admin := tr.Clone()
	defer admin.CloseIdleConnections()
	admin.TLSClientConfig.Certificates = []tls.Certificate{d.ServerCert().KeyPair()}
	reader, writer := io.Pipe()
	delay := 2 * workerBodyReadTimeout
	go func() {
		defer func() { _ = writer.Close() }()
		_, _ = io.WriteString(writer, "one")
		time.Sleep(delay)
		_, _ = io.WriteString(writer, "two")
	}()

	code, _ := probeAPI(t, &http.Client{Transport: admin, Timeout: srv.Client().Timeout}, http.MethodPost, srv.URL+"/1.0/artifacts/"+art.UUID.String()+"/files", reader, nil)
	require.Equal(t, http.StatusOK, code)
	data, err := os.ReadFile(filepath.Join(d.artifact.FileDirectory(art.UUID), "vmware-sdk.tar.gz"))
	require.NoError(t, err)
	require.Equal(t, "onetwo", string(data))
}

type workerUpdateInstances struct {
	migration.InstanceService
	check func(context.Context) error
}

func (s workerUpdateInstances) GetByUUID(ctx context.Context, id uuid.UUID) (*migration.Instance, error) {
	err := s.check(ctx)
	if err != nil {
		return nil, err
	}

	return s.InstanceService.GetByUUID(ctx, id)
}

type workerUpdateSources struct {
	migration.SourceService
	check func(context.Context) error
}

func (s workerUpdateSources) GetByName(ctx context.Context, name string) (*migration.Source, error) {
	err := s.check(ctx)
	if err != nil {
		return nil, err
	}

	return s.SourceService.GetByName(ctx, name)
}

func postWorkerReport(t *testing.T, ctx context.Context, f *sourceHostFixture, status api.WorkerResponseType) (int, string) {
	t.Helper()

	d, id := f.d, f.vm2
	close(d.migrationCh)
	body, err := json.Marshal(api.WorkerResponse{Command: api.WORKERCOMMAND_IMPORT_DISKS, Status: status, StatusMessage: "copy"})
	require.NoError(t, err)
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/internal/worker/"+id.String()+"/:update", bytes.NewReader(body))
	req.SetPathValue("uuid", id.String())
	rec := httptest.NewRecorder()

	var logs bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	defer slog.SetDefault(old)

	require.Zero(t, d.queueHandler.LastWorkerUpdate(id))
	require.NoError(t, workerUpdatePost(d, req).Render(rec))
	require.NotZero(t, d.queueHandler.LastWorkerUpdate(id))
	return rec.Code, logs.String()
}

func TestWorkerUpdateLifecycleFailure(t *testing.T) {
	f := newSourceHostFixture(t, api.EXTERNALCONNECTIVITYSTATUS_OK)
	var events bytes.Buffer
	// SendLifecycle skips plain text and JSON handlers.
	f.d.logHandler.AddHandler(struct{ slog.Handler }{slog.NewTextHandler(&events, nil)})
	f.d.instance = workerUpdateInstances{f.d.instance, func(context.Context) error {
		require.NotZero(t, f.d.queueHandler.LastWorkerUpdate(f.vm2))
		return migration.ErrNotFound
	}}

	code, logs := postWorkerReport(t, t.Context(), f, api.WORKERRESPONSE_SUCCESS)
	require.Equal(t, http.StatusOK, code)
	q := f.entry(t, f.vm2)
	require.Equal(t, api.MIGRATIONSTATUS_IDLE, q.MigrationStatus)
	require.Equal(t, migration.IMPORTSTAGE_FINAL, q.ImportStage)
	require.Contains(t, logs, f.vm2.String())
	require.Contains(t, logs, "lifecycle")
	require.Empty(t, events.String())
}

func TestWorkerUpdateRecovery(t *testing.T) {
	tests := []struct {
		name            string
		fail            string
		stopped         bool
		wantDisconnects int
	}{
		{name: "stopped", stopped: true},
		{name: "instance", fail: "look up instance"},
		{name: "source", fail: "look up source"},
		{name: "construction", fail: "construct source"},
		{name: "connection", fail: "connect to source"},
		{name: "power state", fail: "read source power", wantDisconnects: 1},
		{name: "power", fail: "power on source VM", wantDisconnects: 1},
		{name: "request canceled", wantDisconnects: 1},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newSourceHostFixture(t, api.EXTERNALCONNECTIVITYSTATUS_OK)
			d, id := f.d, f.vm2
			q := f.entry(t, id)
			q.Placement.Running = !tc.stopped
			require.NoError(t, d.queue.Update(t.Context(), q))
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			var calls []string
			step := func(op string) error {
				calls = append(calls, op)
				if op == tc.fail {
					// SmartError would turn this into a 400.
					return migration.ErrNotFound
				}

				return nil
			}

			var lookupDeadline time.Time
			d.instance = workerUpdateInstances{d.instance, func(lookup context.Context) error {
				require.NotZero(t, d.queueHandler.LastWorkerUpdate(id))
				cancel()
				require.NoError(t, lookup.Err())
				var bounded bool
				lookupDeadline, bounded = lookup.Deadline()
				require.True(t, bounded)
				require.WithinDuration(t, time.Now().Add(workerRecoveryLookupTimeout), lookupDeadline, time.Second)
				return step("look up instance")
			}}
			d.source = workerUpdateSources{d.source, func(lookup context.Context) error {
				require.NoError(t, lookup.Err())
				deadline, bounded := lookup.Deadline()
				require.True(t, bounded)
				require.Equal(t, lookupDeadline, deadline)
				return step("look up source")
			}}

			var disconnects int
			source.NewVMSource = func(api.Source) (source.Source, error) {
				err := step("construct source")
				if err != nil {
					return nil, err
				}

				const timeout = 7 * time.Second
				var deadline time.Time
				return &source.SourceMock{
					TimeoutFunc: func() time.Duration { return timeout },
					ConnectFunc: func(recovery context.Context) error {
						require.ErrorIs(t, ctx.Err(), context.Canceled)
						require.NoError(t, recovery.Err())
						var ok bool
						deadline, ok = recovery.Deadline()
						require.True(t, ok)
						require.WithinDuration(t, time.Now().Add(timeout), deadline, time.Second)
						return step("connect to source")
					},
					DisconnectFunc: func(context.Context) error {
						disconnects++
						return nil
					},
					IsRunningFunc: func(recovery context.Context, instUUID uuid.UUID) (bool, error) {
						require.Equal(t, id, instUUID)
						end, ok := recovery.Deadline()
						require.True(t, ok)
						require.Equal(t, deadline, end)
						return false, step("read source power")
					},
					PowerOnVMFunc: func(recovery context.Context, instUUID uuid.UUID) error {
						require.Equal(t, id, instUUID)
						require.NoError(t, recovery.Err())
						end, ok := recovery.Deadline()
						require.True(t, ok)
						require.Equal(t, deadline, end)
						return step("power on source VM")
					},
				}, nil
			}

			code, logs := postWorkerReport(t, ctx, f, api.WORKERRESPONSE_FAILED)
			require.Equal(t, tc.wantDisconnects, disconnects)
			require.Equal(t, api.MIGRATIONSTATUS_ERROR, f.entry(t, id).MigrationStatus)
			require.Zero(t, d.owners.Len())
			if tc.stopped {
				require.Zero(t, f.entry(t, id).Obligations)
			} else {
				// A failed or a settling restore stays stored for the watchdog (#236).
				require.Equal(t, migration.RestoreOwed, f.entry(t, id).Obligations)
			}

			if tc.fail != "" {
				require.Equal(t, http.StatusInternalServerError, code)
				require.Contains(t, logs, id.String())
				require.Contains(t, logs, tc.fail)
				require.NotEmpty(t, calls)
				require.Equal(t, tc.fail, calls[len(calls)-1])
				return
			}

			require.Equal(t, http.StatusOK, code)
			if tc.stopped {
				require.Empty(t, calls)
				return
			}

			require.Equal(t, []string{"look up instance", "look up source", "construct source", "connect to source", "read source power", "power on source VM"}, calls)
		})
	}
}
