package worker

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	incusTLS "github.com/lxc/incus/v7/shared/tls"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migratekit/nbdkit"
	"github.com/FuturFusion/migration-manager/internal/server/response"
	"github.com/FuturFusion/migration-manager/internal/source"
	internalWorker "github.com/FuturFusion/migration-manager/internal/worker"
	"github.com/FuturFusion/migration-manager/internal/workertoken"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// shortBounds sets each request bound to d and allows several attempts per import.
func shortBounds(t *testing.T, d time.Duration) {
	t.Helper()

	request, terminal, status, stall := requestTimeout, terminalReportTimeout, statusSendTimeout, downloadStallTimeout
	delay, budget := terminalRetryDelay, importReportBudget
	terminalRetryDelay, importReportBudget = time.Millisecond, 4*d
	requestTimeout, terminalReportTimeout, statusSendTimeout, downloadStallTimeout = d, d, d, d
	t.Cleanup(func() {
		requestTimeout, terminalReportTimeout, statusSendTimeout, downloadStallTimeout = request, terminal, status, stall
		terminalRetryDelay, importReportBudget = delay, budget
	})
}

// testWorker returns a worker for the daemon at serverURL.
func testWorker(t *testing.T, serverURL string) *Worker {
	t.Helper()

	endpoint, err := url.Parse(serverURL)
	require.NoError(t, err)

	return &Worker{
		endpoint:            endpoint,
		uuid:                "vm",
		token:               "token",
		idleSleep:           time.Millisecond,
		lastArtifactUpdates: map[uuid.UUID]time.Time{},
		logFile:             filepath.Join(t.TempDir(), "worker.log"),
		vmwareSDKRoot:       filepath.Join(t.TempDir(), "vmware"),
	}
}

// silentDaemon accepts every request and never answers it; with partialBody it first sends the headers and the start
// of a body. It counts the requests and calls onRequest, when set, with the path of each of them.
func silentDaemon(t *testing.T, partialBody bool, onRequest func(path string)) (*httptest.Server, *atomic.Int32) {
	t.Helper()

	requests := &atomic.Int32{}
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		assertWorkerTokenTransport(t, r)
		requests.Add(1)
		if onRequest != nil {
			onRequest(r.URL.Path)
		}

		if partialBody {
			_, _ = rw.Write([]byte(`{"type":"sync","metadata":`))
			flusher, ok := rw.(http.Flusher)
			if ok {
				flusher.Flush()
			}
		}

		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(server.Close)
	t.Cleanup(func() { close(release) })

	return server, requests
}

// bounded fails the test when call does not return within limit.
func bounded(t *testing.T, limit time.Duration, call func()) {
	t.Helper()

	done := make(chan struct{})
	go func() {
		defer close(done)
		call()
	}()

	select {
	case <-done:
	case <-time.After(limit):
		t.Fatal("The call did not end")
	}
}

// incusClient returns a client for the Incus socket of the worker that names endpoint as the migration manager.
func incusClient(t *testing.T, endpoint string) *http.Client {
	t.Helper()

	devincus := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/1.0/config/user.migration.endpoint" {
			_, _ = rw.Write([]byte(endpoint))
		}

		if r.URL.Path == "/1.0/config/user.migration.token" {
			_, _ = rw.Write([]byte("token"))
		}
	}))
	t.Cleanup(devincus.Close)

	return &http.Client{Transport: &http.Transport{
		DialContext: func(ctx context.Context, _ string, _ string) (net.Conn, error) {
			dialer := net.Dialer{}
			return dialer.DialContext(ctx, "tcp", devincus.Listener.Addr().String())
		},
	}}
}

func TestDaemonRequestsAreBounded(t *testing.T) {
	// During shutdown the first terminal request still gets its own bound, with no retry.
	stopped, cancel := context.WithCancel(context.Background())
	cancel()

	calls := []struct {
		name  string
		path  string
		bound *time.Duration
		call  func(w *Worker) error
	}{
		{name: "start-up check", path: "/1.0", bound: &requestTimeout, call: func(w *Worker) error {
			_, err := NewWorker(context.Background(), incusClient(t, w.endpoint.String()), w.logFile)
			return err
		}},
		{name: "instance before the import", path: "/1.0/instances/vm", bound: &requestTimeout, call: func(w *Worker) error {
			w.source = &source.SourceMock{DeleteVMSnapshotFunc: func(ctx context.Context, instUUID uuid.UUID, snapshotName string) error { return nil }}
			return w.importDisksHelper(context.Background(), api.WorkerCommand{}, uuid.New(), nbdkit.DiskLibrary{})
		}},
		{name: "instance after the import", path: "/1.0/instances/vm", bound: &requestTimeout, call: func(w *Worker) error {
			w.source = &source.SourceMock{}
			return w.postImportTasks(context.Background(), api.WorkerCommand{}, internalWorker.PostImportClonesOnly)
		}},
		{name: "artifact list", path: "/1.0/artifacts", bound: &requestTimeout, call: func(w *Worker) error {
			_, _, _, err := w.fetchArtifact(context.Background(), api.ARTIFACTTYPE_SDK, api.WorkerCommand{SourceType: api.SOURCETYPE_VMWARE}, "")
			return err
		}},
		{name: "success report", path: "/internal/worker/vm/:update", bound: &terminalReportTimeout, call: func(w *Worker) error {
			return w.sendStatusResponse(stopped, api.WORKERRESPONSE_SUCCESS, "done")
		}},
		{name: "failure report", path: "/internal/worker/vm/:update", bound: &terminalReportTimeout, call: func(w *Worker) error {
			return w.sendErrorResponse(stopped, errors.New("copy failed"))
		}},
		{name: "post-import progress", path: "/internal/worker/vm/:update", bound: &statusSendTimeout, call: func(w *Worker) error {
			return w.sendStatusResponse(context.Background(), api.WORKERRESPONSE_RUNNING, "converting")
		}},
	}

	for _, partialBody := range []bool{false, true} {
		for _, tc := range calls {
			t.Run(fmt.Sprintf("%s, partial body %t", tc.name, partialBody), func(t *testing.T) {
				// Only the bound of this request is short: a wrong bound makes the call last a minute.
				shortBounds(t, time.Minute)
				*tc.bound = 100 * time.Millisecond
				var path atomic.Value
				server, requests := silentDaemon(t, partialBody, func(p string) { path.Store(p) })
				w := testWorker(t, server.URL)

				var err error
				start := time.Now()
				bounded(t, 5*time.Second, func() { err = tc.call(w) })
				if partialBody && tc.bound == &terminalReportTimeout {
					// The 200 confirms delivery. Draining the body still has a deadline.
					require.NoError(t, err)
					require.GreaterOrEqual(t, time.Since(start), 90*time.Millisecond)
				} else {
					require.ErrorIs(t, err, context.DeadlineExceeded)
				}

				require.Equal(t, int32(1), requests.Load())
				require.Equal(t, tc.path, path.Load())
			})
		}
	}
}

func TestCommandPoll(t *testing.T) {
	for _, partialBody := range []bool{false, true} {
		t.Run(fmt.Sprintf("a silent daemon does not stop the polls, partial body %t", partialBody), func(t *testing.T) {
			shortBounds(t, 100*time.Millisecond)
			server, requests := silentDaemon(t, partialBody, nil)
			w := testWorker(t, server.URL)

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan struct{})
			go func() {
				defer close(done)
				w.Run(ctx)
			}()

			// A second poll comes only after the first one ended at its bound.
			require.Eventually(t, func() bool { return requests.Load() >= 2 }, 5*time.Second, time.Millisecond)
			cancel()
			bounded(t, 5*time.Second, func() { <-done })
		})
	}

	t.Run("a shutdown during the read of a poll answer starts no command", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		command, err := json.Marshal(api.WorkerCommand{Command: api.WORKERCOMMAND_IMPORT_DISKS, DiskLibrary: api.DISKLIBRARY_VMWARE})
		require.NoError(t, err)
		answer, err := json.Marshal(map[string]any{"type": "sync", "metadata": json.RawMessage(command)})
		require.NoError(t, err)
		release := make(chan struct{})
		server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
			// The whole command arrives, then the end of the answer stalls.
			_, _ = rw.Write(answer)
			flush(rw)
			select {
			case <-r.Context().Done():
			case <-release:
			}
		}))
		t.Cleanup(server.Close)
		t.Cleanup(func() { close(release) })

		// The shutdown comes with the first read after the whole command: the decode is done, the drain waits.
		w := testWorker(t, server.URL)
		w.source = &source.SourceMock{}
		base := w.daemonClient()
		w.client = &http.Client{CheckRedirect: base.CheckRedirect, Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			resp, err := base.Transport.RoundTrip(req)
			if err == nil {
				resp.Body = &cancelAfter{ReadCloser: resp.Body, limit: len(answer), cancel: cancel}
			}

			return resp, err
		})}
		bounded(t, 5*time.Second, func() { w.Run(ctx) })
		require.False(t, w.Interrupted())
	})

	t.Run("a shutdown ends a stalled poll at once", func(t *testing.T) {
		var logs bytes.Buffer
		old := slog.Default()
		slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
		t.Cleanup(func() { slog.SetDefault(old) })

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		server, _ := silentDaemon(t, false, func(string) { cancel() })
		w := testWorker(t, server.URL)

		bounded(t, 2*time.Second, func() { w.Run(ctx) })

		// The poll that the shutdown ended is not an error of the migration manager.
		require.NotContains(t, logs.String(), "HTTP request failed")
	})

	t.Run("a shutdown ends a stalled start-up check at once", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		server, _ := silentDaemon(t, false, func(string) { cancel() })

		var err error
		bounded(t, 2*time.Second, func() {
			_, err = NewWorker(ctx, incusClient(t, server.URL), filepath.Join(t.TempDir(), "worker.log"))
		})
		require.ErrorIs(t, err, context.Canceled)
	})
}

func TestTerminalReportTimeout(t *testing.T) {
	tests := []struct {
		name            string
		cancelDuring    bool
		wantInterrupted bool
	}{
		{name: "a timeout while the worker runs is not an interruption"},
		{name: "a timeout during a shutdown is an interruption", cancelDuring: true, wantInterrupted: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			shortBounds(t, 100*time.Millisecond)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			var onRequest func(string)
			if tc.cancelDuring {
				onRequest = func(string) { cancel() }
			}

			server, requests := silentDaemon(t, false, onRequest)
			w := testWorker(t, server.URL)
			w.command = api.WORKERCOMMAND_IMPORT_DISKS
			start := time.Now()
			bounded(t, 5*time.Second, func() { w.reportSuccess(ctx, "done", nil) })
			if tc.cancelDuring {
				require.Equal(t, int32(1), requests.Load())
			} else {
				require.GreaterOrEqual(t, requests.Load(), int32(2))
			}

			require.Equal(t, tc.wantInterrupted, w.Interrupted())

			// The report does not end with the shutdown: it waits for its own bound.
			require.GreaterOrEqual(t, time.Since(start), 90*time.Millisecond)
		})
	}

	t.Run("a success report after a shutdown is sent and confirmed", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		w, reports := reportWorker(t, false, nil)
		w.reportSuccess(ctx, "done", nil)
		require.Equal(t, int32(1), reports.Load())
		require.False(t, w.Interrupted())
	})

	t.Run("an error status with an empty answer is no confirmation", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) {
			cancel()
			rw.WriteHeader(http.StatusInternalServerError)
			_, _ = rw.Write([]byte(`{}`))
		}))
		t.Cleanup(server.Close)

		w := testWorker(t, server.URL)
		w.reportSuccess(ctx, "done", nil)
		require.True(t, w.Interrupted())
	})
}

func TestTerminalHTTPStatus(t *testing.T) {
	tests := []struct {
		name     string
		status   api.WorkerResponseType
		code     int
		attempts int32
		wantErr  string
	}{
		{"retry success", api.WORKERRESPONSE_SUCCESS, http.StatusServiceUnavailable, 2, ""},
		{"retry failure", api.WORKERRESPONSE_FAILED, http.StatusInternalServerError, 2, ""},
		{"refusal", api.WORKERRESPONSE_SUCCESS, http.StatusBadRequest, 1, "refused with HTTP 400"},
		{"redirect", api.WORKERRESPONSE_SUCCESS, http.StatusFound, 1, "302"},
		{"malformed success", api.WORKERRESPONSE_SUCCESS, http.StatusOK, 1, ""},
		{"progress", api.WORKERRESPONSE_RUNNING, http.StatusServiceUnavailable, 1, "503"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			shortBounds(t, time.Second)
			var attempts atomic.Int32
			var bodies [2][]byte
			server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
				assertWorkerTokenTransport(t, r)
				n := attempts.Add(1)
				if n <= 2 {
					bodies[n-1], _ = io.ReadAll(r.Body)
				}

				if n == 1 {
					rw.WriteHeader(tc.code)
					_, _ = rw.Write([]byte("!"))
					return
				}

				rw.WriteHeader(http.StatusNoContent)
			}))

			w := testWorker(t, server.URL)
			w.command = api.WORKERCOMMAND_FINALIZE_IMPORT
			logs := []byte("copy log")
			require.NoError(t, os.WriteFile(w.logFile, logs, 0o600))
			want := api.WorkerResponse{Command: w.command, Status: tc.status, StatusMessage: "copy"}
			var err error
			switch tc.status {
			case api.WORKERRESPONSE_FAILED:
				want.Metadata = logs
				err = w.sendErrorResponse(t.Context(), errors.New(want.StatusMessage))
			case api.WORKERRESPONSE_SUCCESS:
				changed := int64(123)
				want.ChangedBytes = &changed
				err = w.sendResponse(t.Context(), want)
			default:
				err = w.sendStatusResponse(t.Context(), tc.status, want.StatusMessage)
			}

			server.Close()
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}

			require.Equal(t, tc.attempts, attempts.Load())
			var got api.WorkerResponse
			require.NoError(t, json.Unmarshal(bodies[0], &got))
			require.Equal(t, want, got)
			if tc.attempts == 2 {
				require.Equal(t, bodies[0], bodies[1])
			}
		})
	}
}

func TestBoundedWorkerReports(t *testing.T) {
	const (
		limit  = 64 << 10
		suffix = "... [truncated]"
	)

	require.Equal(t, limit, workerStatusMessageLimit)
	require.Equal(t, 1<<20, failedReportLogLimit)
	shortBounds(t, 5*time.Second)
	old := slog.Default()
	slog.SetDefault(slog.New(slog.DiscardHandler))
	t.Cleanup(func() { slog.SetDefault(old) })

	var got api.WorkerResponse
	var body, first []byte
	attempts := 0
	w := progressWorker(api.WORKERCOMMAND_IMPORT_DISKS, func(r *http.Request) (*http.Response, error) {
		defer r.Body.Close()
		got, body = readUpdate(t, r)
		attempts++
		if attempts == 1 && got.Status == api.WORKERRESPONSE_FAILED {
			first = body
			return deliveryResponse(http.StatusServiceUnavailable), nil
		}

		return progressResponse("{}"), nil
	})
	w.logFile = filepath.Join(t.TempDir(), "worker.log")
	ctx := t.Context()
	for _, size := range []int{limit - 1, limit, limit + 1} {
		message := strings.Repeat("a", size)
		w.sendRunning(ctx, message)
		require.Equal(t, api.WORKERRESPONSE_RUNNING, got.Status)
		if size > limit {
			message = message[:limit-len(suffix)] + suffix
		}

		require.Equal(t, message, got.StatusMessage)
	}

	prefix := strings.Repeat("a", limit-len(suffix)-1)
	long := prefix + "€" + strings.Repeat("z", len(suffix))
	require.NoError(t, w.authorizeConversion(ctx, long))
	require.Equal(t, prefix+suffix, got.StatusMessage)
	require.NoError(t, w.sendStatusResponse(ctx, api.WORKERRESPONSE_SUCCESS, long))
	require.Equal(t, api.WORKERRESPONSE_SUCCESS, got.Status)
	require.Equal(t, prefix+suffix, got.StatusMessage)
	require.Equal(t, "a\uFFFDb", boundedStatusMessage("a\xffb"))
	require.Equal(t, prefix+suffix, boundedStatusMessage(prefix+"\xff"+strings.Repeat("z", len(suffix)-1)))

	for _, encoded := range []string{"\u20ac", "\U0001f680"} {
		for cut := 1; cut < len(encoded); cut++ {
			head := strings.Repeat("a", limit-len(suffix)-cut)
			message := head + encoded + strings.Repeat("z", len(suffix))
			require.Equalf(t, head+suffix, boundedStatusMessage(message), "cut at byte %d of %q", cut, encoded)
		}
	}

	w.gate = &loginGate{w: w, err: errors.New(api.WorkerLoginRefusedText)}
	require.NoError(t, w.sendErrorResponse(ctx, errors.New("missing log")))
	require.Nil(t, got.Metadata)
	require.Equal(t, api.WorkerLoginRefusedText, got.StatusMessage)
	tail := bytes.Repeat([]byte{0, 0xff, 1, 2}, failedReportLogLimit/4)
	for _, data := range [][]byte{{}, {0xff, 0, 1}, tail} {
		require.NoError(t, os.WriteFile(w.logFile, data, 0o600))
		require.NoError(t, w.sendErrorResponse(ctx, errors.New("copy failed")))
		require.Equal(t, data, got.Metadata)
	}

	// Move the same binary tail to the end of a large sparse file.
	file, err := os.OpenFile(w.logFile, os.O_WRONLY|os.O_TRUNC, 0)
	require.NoError(t, err)
	_, err = file.WriteAt(tail, 64<<20)
	require.NoError(t, file.Close())
	require.NoError(t, err)
	data, err := readFailedLogTail(w.logFile)
	require.NoError(t, err)
	require.Equal(t, failedReportLogLimit, cap(data))
	require.Equal(t, tail, data)

	w.gate = &loginGate{w: w}
	w.executionID = uuid.NewString()
	grants := make([]string, api.WorkerLoginMaxGrants)
	for i := range grants {
		grants[i] = uuid.NewString()
		w.setLoginLatch(w.gate.identity, api.WorkerLoginAnswer{GrantID: grants[i]})
	}

	attempts = 0
	require.NoError(t, w.sendErrorResponse(ctx, errors.New(strings.Repeat("\x00", limit+1))))
	require.Equal(t, api.WORKERRESPONSE_FAILED, got.Status)
	require.Equal(t, strings.Repeat("\x00", limit-len(suffix))+suffix, got.StatusMessage)
	require.Equal(t, tail, got.Metadata)
	require.Equal(t, grants, got.RefusedLoginGrants)
	require.Less(t, len(body), 2<<20)
	require.Equal(t, 2, attempts)
	require.Equal(t, first, body)
}

func TestPostImportReportRetry(t *testing.T) {
	connectErr := errors.New("source unavailable")
	tests := []struct {
		name       string
		connectErr error
		failTask   bool
	}{
		{name: "success"},
		{name: "connection failure", connectErr: connectErr},
		{name: "conversion failure", failTask: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			shortBounds(t, time.Second)
			shortHeartbeat(t)
			// The first backoff alone exceeds the import budget.
			importReportBudget = time.Millisecond
			terminalRetryDelay = 10 * heartbeatInterval
			var connects, conversions, attempts, heartbeats atomic.Int32
			orig := source.NewVMSource
			t.Cleanup(func() { source.NewVMSource = orig })
			source.NewVMSource = func(api.Source) (source.Source, error) {
				return &source.SourceMock{ConnectFunc: func(context.Context) error {
					connects.Add(1)
					return tc.connectErr
				}}, nil
			}

			var bodies [2][]byte
			server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
				// Each entry into postImportTasks fetches the instance once.
				if r.URL.Path == "/1.0/instances/vm" {
					conversions.Add(1)
					_ = response.SyncResponse(true, api.Instance{}).Render(rw)
					return
				}

				body, err := io.ReadAll(r.Body)
				var report api.WorkerResponse
				if err != nil || json.Unmarshal(body, &report) != nil || r.Method != http.MethodPost || r.URL.Path != "/internal/worker/vm/:update" {
					t.Error("Invalid worker update")
					rw.WriteHeader(http.StatusBadRequest)
					return
				}

				if report.Command != api.WORKERCOMMAND_POST_IMPORT || report.ExecutionID != "exec-1" {
					t.Error("Wrong conversion identity")
				}

				if report.Status == api.WORKERRESPONSE_HEARTBEAT {
					heartbeats.Add(1)
					_, _ = rw.Write([]byte("{}"))
					return
				}

				if report.Status == api.WORKERRESPONSE_RUNNING {
					_, _ = rw.Write([]byte("{}"))
					return
				}

				n := attempts.Add(1)
				if n == 1 {
					bodies[0] = body
					panic(http.ErrAbortHandler)
				}

				if n == 2 {
					bodies[1] = body
				}

				rw.WriteHeader(http.StatusNoContent)
			}))

			w := testWorker(t, server.URL)
			w.executionID = "exec-1"
			w.syncFilesystems = func() {}
			// The test VM has no Incus guest API for the disk guard of the conversion.
			w.diskGuard = &recordingGuard{}
			logs := []byte("post-import log")
			require.NoError(t, os.WriteFile(w.logFile, logs, 0o600))
			src, err := json.Marshal(api.Source{SourceType: api.SOURCETYPE_VMWARE})
			require.NoError(t, err)
			cmd := api.WorkerCommand{Command: api.WORKERCOMMAND_POST_IMPORT, ExecutionID: w.executionID, SourceType: api.SOURCETYPE_VMWARE, Source: src}
			if tc.failTask {
				cmd.OSType = api.OSTYPE_FORTIGATE
				cmd.IncusAgent = &api.IncusAgentConfig{Features: &api.IncusAgentFeatures{}}
			}

			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			done, err := w.doPostImportTasks(ctx, cmd)
			server.Close()

			require.NoError(t, ctx.Err())
			require.Equal(t, int32(1), connects.Load())
			require.Equal(t, int32(2), attempts.Load())
			require.Equal(t, bodies[0], bodies[1])
			var report api.WorkerResponse
			require.NoError(t, json.Unmarshal(bodies[0], &report))
			require.Equal(t, cmd.Command, report.Command)
			if tc.connectErr != nil {
				require.Zero(t, heartbeats.Load())
				require.False(t, done)
				require.Zero(t, conversions.Load())
				require.ErrorIs(t, err, tc.connectErr)
			} else {
				require.Positive(t, heartbeats.Load())
				require.True(t, done)
				require.Equal(t, int32(1), conversions.Load())
				if !tc.failTask {
					require.NoError(t, err)
					require.Equal(t, api.WORKERRESPONSE_SUCCESS, report.Status)
					return
				}

				require.EqualError(t, err, "Cannot configure Incus agent on Fortigate")
			}

			require.Equal(t, api.WORKERRESPONSE_FAILED, report.Status)
			require.Equal(t, err.Error(), report.StatusMessage)
			require.Equal(t, logs, report.Metadata)
		})
	}
}

func TestTerminalAttemptDeadline(t *testing.T) {
	shortBounds(t, 100*time.Millisecond)
	var attempts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if attempts.Add(1) == 1 {
			<-r.Context().Done()
			return
		}

		rw.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(server.Close)

	w := testWorker(t, server.URL)
	w.command = api.WORKERCOMMAND_IMPORT_DISKS
	start := time.Now()
	err := w.sendStatusResponse(t.Context(), api.WORKERRESPONSE_SUCCESS, "done")
	require.NoError(t, err)
	require.GreaterOrEqual(t, time.Since(start), 90*time.Millisecond)
	require.Equal(t, int32(2), attempts.Load())
}

func TestImportReportDeadline(t *testing.T) {
	shortBounds(t, time.Minute)
	importReportBudget = 300 * time.Millisecond
	terminalRetryDelay = 50 * time.Millisecond
	release := make(chan struct{})
	var attempts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if attempts.Add(1) == 1 {
			rw.WriteHeader(http.StatusServiceUnavailable)
			return
		}

		stall(rw, r, release)
	}))
	t.Cleanup(server.Close)
	t.Cleanup(func() { close(release) })

	w := testWorker(t, server.URL)
	w.command = api.WORKERCOMMAND_FINALIZE_IMPORT
	var deadlines []time.Time
	transport := w.daemonClient().Transport
	w.client.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
		end, _ := req.Context().Deadline()
		deadlines = append(deadlines, end)
		return transport.RoundTrip(req)
	})

	var err error
	bounded(t, 2*time.Second, func() {
		err = w.sendStatusResponse(t.Context(), api.WORKERRESPONSE_SUCCESS, "done")
	})

	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Equal(t, int32(2), attempts.Load())
	require.Len(t, deadlines, 2)
	require.False(t, deadlines[0].IsZero())
	require.Equal(t, deadlines[0], deadlines[1])
}

func TestShutdownDuringReportBackoff(t *testing.T) {
	shortBounds(t, time.Minute)
	terminalRetryDelay = 10 * time.Second
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	w, reports := reportWorker(t, true, func() { time.AfterFunc(50*time.Millisecond, cancel) })
	w.command = api.WORKERCOMMAND_IMPORT_DISKS
	bounded(t, 2*time.Second, func() { w.reportFailure(ctx, errors.New("copy failed")) })
	require.True(t, w.Interrupted())
	require.Equal(t, int32(1), reports.Load())
}

func TestImportReportBudgetResumesPolling(t *testing.T) {
	shortBounds(t, time.Second)
	shortHeartbeat(t)
	importReportBudget = 200 * time.Millisecond
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	var polls, reports, heartbeats atomic.Int32
	w := testWorker(t, "https://test.invalid")
	w.daemonClient().Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path == "/internal/worker/vm/:command" {
			if polls.Add(1) == 2 {
				if w.heartbeatStop != nil {
					t.Error("Heartbeat still registered when polling resumed")
				}

				cancel()
				return nil, r.Context().Err()
			}

			// The fixture UUID fails the import before any disk work.
			rw := httptest.NewRecorder()
			cmd := api.WorkerCommand{Command: api.WORKERCOMMAND_IMPORT_DISKS, ExecutionID: "exec-1"}
			err := response.SyncResponse(true, cmd).Render(rw)
			if err != nil {
				return nil, err
			}

			return rw.Result(), nil
		}

		update, _ := readUpdate(t, r)
		if update.Command != api.WORKERCOMMAND_IMPORT_DISKS || update.ExecutionID != "exec-1" {
			t.Error("Wrong import identity")
		}

		if update.Status == api.WORKERRESPONSE_HEARTBEAT {
			heartbeats.Add(1)
			return progressResponse("{}"), nil
		}

		if update.Status != api.WORKERRESPONSE_FAILED {
			t.Errorf("Unexpected status %d", update.Status)
			return deliveryResponse(http.StatusBadRequest), nil
		}

		reports.Add(1)
		return deliveryResponse(http.StatusServiceUnavailable), nil
	})

	start := time.Now()
	bounded(t, 3*time.Second, func() { w.Run(ctx) })
	require.GreaterOrEqual(t, time.Since(start), importReportBudget)
	require.GreaterOrEqual(t, reports.Load(), int32(2))
	require.Positive(t, heartbeats.Load())
	require.Nil(t, w.heartbeatStop)
	require.Equal(t, int32(2), polls.Load())
	require.False(t, w.Interrupted())
}

// fileHandler serves an artifact file; release closes when the test ends.
type fileHandler func(rw http.ResponseWriter, r *http.Request, release <-chan struct{})

// artifactDaemon lists one VMware SDK artifact and serves its file with serveFile.
func artifactDaemon(t *testing.T, serveFile fileHandler) (*httptest.Server, api.Artifact) {
	t.Helper()

	artifact := api.Artifact{
		ArtifactPost: api.ArtifactPost{ArtifactPut: api.ArtifactPut{SourceType: api.SOURCETYPE_VMWARE}, Type: api.ARTIFACTTYPE_SDK},
		UUID:         uuid.New(),
		LastUpdated:  time.Now().UTC(),
		Files:        []string{"vmware-sdk.tar.gz"},
	}

	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		assertWorkerTokenTransport(t, r)
		if r.URL.Path == "/1.0/artifacts" {
			_ = response.SyncResponse(true, []api.Artifact{artifact}).Render(rw)
			return
		}

		serveFile(rw, r, release)
	}))
	t.Cleanup(server.Close)
	t.Cleanup(func() { close(release) })
	t.Cleanup(func() { _ = os.RemoveAll(filepath.Join("/tmp", artifact.UUID.String())) })

	return server, artifact
}

// roundTripFunc is an http.RoundTripper made from a function.
type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

// cancelAfter calls cancel on the first read after limit bytes were read.
type cancelAfter struct {
	io.ReadCloser
	limit  int
	read   int
	cancel context.CancelFunc
}

func (c *cancelAfter) Read(p []byte) (int, error) {
	if c.read >= c.limit {
		c.cancel()
	}

	n, err := c.ReadCloser.Read(p)
	c.read += n
	return n, err
}

// failingWriter fails every write.
type failingWriter struct {
	err error
}

func (f failingWriter) Write([]byte) (int, error) {
	return 0, f.err
}

// stall waits until the request or the test ends.
func stall(_ http.ResponseWriter, r *http.Request, release <-chan struct{}) {
	select {
	case <-r.Context().Done():
	case <-release:
	}
}

// flush sends the buffered answer to the worker.
func flush(rw http.ResponseWriter) {
	flusher, ok := rw.(http.Flusher)
	if ok {
		flusher.Flush()
	}
}

func TestArtifactDownload(t *testing.T) {
	tests := []struct {
		name      string
		serveFile fileHandler
		wantData  string
		wantErr   error
	}{
		{name: "a stall before the headers", serveFile: stall, wantErr: errDownloadStalled},
		{name: "a stall in the body", wantErr: errDownloadStalled, serveFile: func(rw http.ResponseWriter, r *http.Request, release <-chan struct{}) {
			_, _ = rw.Write([]byte("partial"))
			flush(rw)
			stall(rw, r, release)
		}},
		{name: "late headers and late data within the re-armed watchdog", wantData: "data", serveFile: func(rw http.ResponseWriter, _ *http.Request, _ <-chan struct{}) {
			time.Sleep(650 * time.Millisecond)
			rw.WriteHeader(http.StatusOK)
			flush(rw)
			time.Sleep(650 * time.Millisecond)
			_, _ = rw.Write([]byte("data"))
		}},
		{name: "a slow but steady download", wantData: "aaaaaa", serveFile: func(rw http.ResponseWriter, _ *http.Request, _ <-chan struct{}) {
			for range 6 {
				_, _ = rw.Write([]byte("a"))
				flush(rw)
				time.Sleep(200 * time.Millisecond)
			}
		}},
		{name: "a stalled error answer", wantErr: errDownloadStalled, serveFile: func(rw http.ResponseWriter, r *http.Request, release <-chan struct{}) {
			rw.WriteHeader(http.StatusServiceUnavailable)
			_, _ = rw.Write([]byte(`{"error":"busy`))
			flush(rw)
			stall(rw, r, release)
		}},
		{name: "an accepted answer that is not 200", serveFile: func(rw http.ResponseWriter, _ *http.Request, _ <-chan struct{}) {
			rw.WriteHeader(http.StatusAccepted)
			_, _ = rw.Write([]byte("data"))
		}},
		{name: "a redirect answer", serveFile: func(rw http.ResponseWriter, r *http.Request, _ <-chan struct{}) {
			if r.URL.Path == "/elsewhere" {
				_, _ = rw.Write([]byte("redirected"))
				return
			}

			http.Redirect(rw, r, "/elsewhere", http.StatusFound)
		}},
		{name: "an error answer", serveFile: func(rw http.ResponseWriter, _ *http.Request, _ <-chan struct{}) {
			rw.WriteHeader(http.StatusServiceUnavailable)
			_, _ = rw.Write([]byte(`{}`))
		}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			shortBounds(t, time.Second)
			server, artifact := artifactDaemon(t, tc.serveFile)
			w := testWorker(t, server.URL)

			var path string
			var err error
			bounded(t, 5*time.Second, func() {
				path, _, _, err = w.fetchArtifact(context.Background(), api.ARTIFACTTYPE_SDK, api.WorkerCommand{SourceType: api.SOURCETYPE_VMWARE}, "")
			})

			if tc.wantData != "" {
				require.NoError(t, err)
				data, err := os.ReadFile(path)
				require.NoError(t, err)
				require.Equal(t, tc.wantData, string(data))
				require.Contains(t, w.lastArtifactUpdates, artifact.UUID)
				return
			}

			require.Error(t, err)
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
			}

			// A failed download leaves no file and no cache record.
			require.NoDirExists(t, filepath.Join("/tmp", artifact.UUID.String()))
			require.NotContains(t, w.lastArtifactUpdates, artifact.UUID)
		})
	}

	t.Run("a failed write does not read the rest of the file", func(t *testing.T) {
		shortBounds(t, time.Minute)
		release := make(chan struct{})
		server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
			_, _ = rw.Write([]byte("first part"))
			flush(rw)
			select {
			case <-r.Context().Done():
			case <-release:
			}
		}))
		t.Cleanup(server.Close)
		t.Cleanup(func() { close(release) })

		w := testWorker(t, server.URL)
		errWrite := errors.New("disk full")
		var err error
		bounded(t, 5*time.Second, func() { err = w.download(context.Background(), "/file", "", failingWriter{err: errWrite}) })
		require.ErrorIs(t, err, errWrite)
	})

	t.Run("a shutdown ends a download", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		server, artifact := artifactDaemon(t, func(rw http.ResponseWriter, r *http.Request, release <-chan struct{}) {
			cancel()
			stall(rw, r, release)
		})
		w := testWorker(t, server.URL)

		var err error
		bounded(t, 2*time.Second, func() {
			_, _, _, err = w.fetchArtifact(ctx, api.ARTIFACTTYPE_SDK, api.WorkerCommand{SourceType: api.SOURCETYPE_VMWARE}, "")
		})
		require.ErrorIs(t, err, context.Canceled)
		require.NotErrorIs(t, err, errDownloadStalled)
		require.NoDirExists(t, filepath.Join("/tmp", artifact.UUID.String()))
	})
}

// countingDaemon answers every request with answer and counts the new connections and the closed ones.
func countingDaemon(t *testing.T, tlsServer bool, answer http.HandlerFunc) (*httptest.Server, *atomic.Int32, *atomic.Int32) {
	t.Helper()

	opened := &atomic.Int32{}
	closed := &atomic.Int32{}
	server := httptest.NewUnstartedServer(answer)
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		switch state {
		case http.StateNew:
			opened.Add(1)
		case http.StateClosed:
			closed.Add(1)
		}
	}

	if tlsServer {
		server.StartTLS()
	} else {
		server.Start()
	}

	t.Cleanup(server.Close)

	return server, opened, closed
}

func TestDaemonConnectionReuse(t *testing.T) {
	answers := []struct {
		name   string
		answer http.HandlerFunc
	}{
		{name: "small answer", answer: func(rw http.ResponseWriter, r *http.Request) {
			_, _ = rw.Write([]byte(`{"type":"sync","metadata":{}}`))
		}},
		{name: "chunked answer with a late last chunk", answer: func(rw http.ResponseWriter, r *http.Request) {
			_, _ = rw.Write([]byte(`{"type":"sync","metadata":{}}`))
			flush(rw)
			_, _ = rw.Write([]byte("\n"))
		}},
		{name: "answer larger than 64 KiB", answer: func(rw http.ResponseWriter, r *http.Request) {
			_, _ = rw.Write([]byte(`{"type":"sync","metadata":{}}` + strings.Repeat(" ", 70<<10)))
		}},
	}

	for _, tc := range answers {
		t.Run(tc.name, func(t *testing.T) {
			server, opened, _ := countingDaemon(t, false, tc.answer)
			w := testWorker(t, server.URL)
			for range 3 {
				_, err := w.controlRequest(context.Background(), "/1.0", http.MethodGet, "")
				require.NoError(t, err)
			}

			require.Equal(t, int32(1), opened.Load())
		})
	}

	t.Run("log uploads with a chunked answer", func(t *testing.T) {
		server, opened, _ := countingDaemon(t, false, func(rw http.ResponseWriter, r *http.Request) {
			assertWorkerTokenTransport(t, r)
			_, _ = rw.Write([]byte(`{"type":"sync","metadata":5}`))
			flush(rw)
			_, _ = rw.Write([]byte(strings.Repeat(" ", 70<<10)))
		})
		w := testWorker(t, server.URL)
		for range 3 {
			offset, err := w.sendLogs(context.Background(), api.WorkerLogBatch{})
			require.NoError(t, err)
			require.Equal(t, int64(5), offset)
		}

		require.Equal(t, int32(1), opened.Load())
	})
}

func TestDaemonFingerprint(t *testing.T) {
	answer := func(rw http.ResponseWriter, r *http.Request) {
		_, _ = rw.Write([]byte(`{"type":"sync","metadata":{}}`))
	}

	t.Run("the trusted daemon uses one connection", func(t *testing.T) {
		server, opened, _ := countingDaemon(t, true, answer)
		w := testWorker(t, server.URL)
		// The pinned fingerprint may be written in upper case with colons.
		fingerprint := incusTLS.CertFingerprint(server.Certificate())
		pairs := make([]string, 0, len(fingerprint)/2)
		for i := 0; i < len(fingerprint); i += 2 {
			pairs = append(pairs, fingerprint[i:i+2])
		}

		w.trustedFingerprint = strings.ToUpper(strings.Join(pairs, ":"))
		for range 3 {
			_, err := w.controlRequest(context.Background(), "/1.0", http.MethodGet, "")
			require.NoError(t, err)
		}

		require.Equal(t, int32(1), opened.Load())

		// A resumed TLS session would skip the fingerprint check.
		transport, ok := w.daemonClient().Transport.(*http.Transport)
		require.True(t, ok)
		require.Nil(t, transport.TLSClientConfig.ClientSessionCache)
	})

	t.Run("a new certificate after a good connection is refused", func(t *testing.T) {
		certs := make([]tls.Certificate, 2)
		fingerprints := make([]string, 2)
		for i := range certs {
			certPEM, keyPEM, err := incusTLS.GenerateMemCert(false, false)
			require.NoError(t, err)
			certs[i], err = tls.X509KeyPair(certPEM, keyPEM)
			require.NoError(t, err)
			fingerprints[i], err = incusTLS.CertFingerprintStr(string(certPEM))
			require.NoError(t, err)
		}

		// Both server configurations share one ticket key, so a client with a session cache could resume.
		var ticketKey [32]byte
		copy(ticketKey[:], "mmv2-test-session-ticket-key-32b")
		configs := make([]*tls.Config, len(certs))
		for i := range certs {
			configs[i] = &tls.Config{Certificates: certs[i : i+1]}
			configs[i].SetSessionTicketKeys([][32]byte{ticketKey})
		}

		var replaced atomic.Bool
		server := httptest.NewUnstartedServer(http.HandlerFunc(answer))
		server.TLS = &tls.Config{GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
			if replaced.Load() {
				return configs[1], nil
			}

			return configs[0], nil
		}}
		server.StartTLS()
		t.Cleanup(server.Close)

		w := testWorker(t, server.URL)
		w.trustedFingerprint = fingerprints[0]
		_, err := w.controlRequest(context.Background(), "/1.0", http.MethodGet, "")
		require.NoError(t, err)

		w.daemonClient().CloseIdleConnections()
		replaced.Store(true)
		_, err = w.controlRequest(context.Background(), "/1.0", http.MethodGet, "")
		require.ErrorContains(t, err, "Fingerprints do not match")
	})

	t.Run("another certificate is refused", func(t *testing.T) {
		server, _, _ := countingDaemon(t, true, answer)
		w := testWorker(t, server.URL)
		w.trustedFingerprint = strings.Repeat("0", 64)
		_, err := w.controlRequest(context.Background(), "/1.0", http.MethodGet, "")
		require.ErrorContains(t, err, "Fingerprints do not match")
	})
}

func TestDaemonErrorsHideTheToken(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	w := testWorker(t, server.URL)
	w.token = "tok-hidden-7f3a"
	server.Close()

	_, err := w.controlRequest(context.Background(), "/internal/worker/vm/:command", http.MethodPost, "")
	require.Error(t, err)
	require.NotContains(t, err.Error(), w.token)
	require.Contains(t, err.Error(), "POST /internal/worker/vm/:command")

	_, err = w.sendLogs(context.Background(), api.WorkerLogBatch{})
	require.Error(t, err)
	require.NotContains(t, err.Error(), w.token)

	err = w.download(context.Background(), "/1.0/artifacts/a/files/f", "", &bytes.Buffer{})
	require.Error(t, err)
	require.NotContains(t, err.Error(), w.token)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	w.uuid = w.token
	err = w.sendStatusResponse(ctx, api.WORKERRESPONSE_SUCCESS, "done")
	require.ErrorContains(t, err, "<redacted>")
	require.NotContains(t, err.Error(), w.token)
}

func TestDaemonControlAnswerNeeds2xx(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) {
		rw.Header().Set("Location", "/elsewhere")
		rw.WriteHeader(http.StatusFound)
		_, _ = rw.Write([]byte(`{}`))
	}))
	t.Cleanup(server.Close)

	w := testWorker(t, server.URL)
	_, err := w.controlRequest(context.Background(), "/1.0", http.MethodGet, "")
	require.ErrorContains(t, err, "Received HTTP status 302")
}

func TestDaemonStalledErrorAnswer(t *testing.T) {
	shortBounds(t, time.Second)
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		// The error answer starts at once, then its body stalls until the request bound ends it.
		rw.WriteHeader(http.StatusServiceUnavailable)
		_, _ = rw.Write([]byte(`{"type":"error","error":"bu`))
		flush(rw)
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	t.Cleanup(server.Close)
	t.Cleanup(func() { close(release) })

	w := testWorker(t, server.URL)
	_, err := w.controlRequest(context.Background(), "/1.0", http.MethodGet, "")
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.ErrorContains(t, err, "Received HTTP status 503")
}

func TestDaemonErrorTextsHideTheToken(t *testing.T) {
	var token string
	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		// A 200 answer can carry an error code too.
		if r.URL.Path != "/1.0/code" {
			rw.WriteHeader(http.StatusInternalServerError)
		}

		_, _ = rw.Write([]byte(`{"type":"error","error_code":500,"error":"bad request ` + r.URL.RequestURI() + ` ` + r.Header.Get(workertoken.Header) + `"}`))
	}))
	t.Cleanup(server.Close)

	w := testWorker(t, server.URL)
	token = "tok-echoed-5c1d"
	w.token = token
	_, err := w.controlRequest(context.Background(), "/internal/worker/vm/:command", http.MethodPost, "")
	require.ErrorContains(t, err, "<redacted>")
	require.NotContains(t, err.Error(), token)

	_, err = w.controlRequest(context.Background(), "/1.0/code", http.MethodGet, "")
	require.ErrorContains(t, err, "Received an error from the endpoint")
	require.ErrorContains(t, err, "<redacted>")
	require.NotContains(t, err.Error(), token)

	err = w.download(context.Background(), "/1.0/artifacts/a/files/f", "", &bytes.Buffer{})
	require.ErrorContains(t, err, "<redacted>")
	require.NotContains(t, err.Error(), token)

	_, err = w.sendLogs(context.Background(), api.WorkerLogBatch{})
	require.ErrorContains(t, err, "<redacted>")
	require.NotContains(t, err.Error(), token)
	require.NotContains(t, fmt.Sprintf("%#v", err), token)

	// Without a token nothing is replaced.
	w.token = ""
	_, err = w.controlRequest(context.Background(), "/1.0/code", http.MethodGet, "")
	require.ErrorContains(t, err, "bad request /1.0/code")
	require.NotContains(t, err.Error(), "<redacted>")
}

// textError is an error value whose fields %#v prints.
type textError struct {
	text string
}

func (e textError) Error() string {
	return e.text
}

func TestRedactedErrorFormats(t *testing.T) {
	w := &Worker{token: "tok-value-9e2b"}
	err := w.redact(textError{text: "answer " + w.token})
	require.Equal(t, "answer <redacted>", err.Error())
	for _, verb := range []string{"%v", "%s", "%+v", "%#v", "%d", "%x", "%q"} {
		require.NotContains(t, fmt.Sprintf(verb, err), w.token, verb)
	}

	var cause textError
	require.ErrorAs(t, err, &cause)
}

func TestDaemonProtocolSwitchIsRefused(t *testing.T) {
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) {
		hijacker, ok := rw.(http.Hijacker)
		if !ok {
			return
		}

		conn, buf, err := hijacker.Hijack()
		if err != nil {
			return
		}

		defer func() { _ = conn.Close() }()
		_, _ = buf.WriteString("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: test\r\n\r\n")
		_ = buf.Flush()
		select {
		case <-release:
		case <-time.After(time.Minute):
		}
	}))
	t.Cleanup(server.Close)
	t.Cleanup(func() { close(release) })

	w := testWorker(t, server.URL)
	var err error
	bounded(t, 5*time.Second, func() { _, err = w.controlRequest(context.Background(), "/1.0", http.MethodGet, "") })
	require.ErrorContains(t, err, "Received an unexpected protocol switch")

	shortBounds(t, 100*time.Millisecond)
	err = w.sendStatusResponse(t.Context(), api.WORKERRESPONSE_SUCCESS, "done")
	require.ErrorContains(t, err, "HTTP 101")
}

func TestDownloadErrorAnswer(t *testing.T) {
	t.Run("a slow but steady error answer is no stall", func(t *testing.T) {
		shortBounds(t, 300*time.Millisecond)
		server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) {
			rw.WriteHeader(http.StatusServiceUnavailable)
			_, _ = rw.Write([]byte(`{"error":"busy"`))
			for range 8 {
				flush(rw)
				time.Sleep(100 * time.Millisecond)
				_, _ = rw.Write([]byte(" "))
			}

			_, _ = rw.Write([]byte("}"))
		}))
		t.Cleanup(server.Close)

		w := testWorker(t, server.URL)
		err := w.download(context.Background(), "/file", "", &bytes.Buffer{})
		require.ErrorContains(t, err, "(503): busy")
		require.NotErrorIs(t, err, errDownloadStalled)
	})

	t.Run("a malformed error answer keeps the deadline of its drain", func(t *testing.T) {
		shortBounds(t, time.Minute)
		release := make(chan struct{})
		server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
			rw.WriteHeader(http.StatusServiceUnavailable)
			_, _ = rw.Write([]byte("!"))
			flush(rw)
			select {
			case <-r.Context().Done():
			case <-release:
			}
		}))
		t.Cleanup(server.Close)
		t.Cleanup(func() { close(release) })

		w := testWorker(t, server.URL)
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		err := w.download(ctx, "/file", "", &bytes.Buffer{})
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.ErrorContains(t, err, "(503)")
	})

	t.Run("a decoded error answer keeps its text when the rest of the body fails", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) {
			rw.WriteHeader(http.StatusServiceUnavailable)
			_, _ = rw.Write([]byte(`{"error":"busy"}`))
			flush(rw)
			panic(http.ErrAbortHandler)
		}))
		t.Cleanup(server.Close)

		w := testWorker(t, server.URL)
		err := w.download(context.Background(), "/file", "", &bytes.Buffer{})
		require.ErrorContains(t, err, "(503): busy")
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	})

	t.Run("a read error of an error answer stays in the result", func(t *testing.T) {
		shortBounds(t, time.Minute)
		release := make(chan struct{})
		server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
			rw.WriteHeader(http.StatusServiceUnavailable)
			_, _ = rw.Write([]byte(`{"error":"bu`))
			flush(rw)
			select {
			case <-r.Context().Done():
			case <-release:
			}
		}))
		t.Cleanup(server.Close)
		t.Cleanup(func() { close(release) })

		w := testWorker(t, server.URL)
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		err := w.download(ctx, "/file", "", &bytes.Buffer{})
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.ErrorContains(t, err, "(503)")
	})
}

func TestStopLogsClosesIdleConnections(t *testing.T) {
	var mu sync.Mutex
	var uploaded []byte
	server, _, closed := countingDaemon(t, false, func(rw http.ResponseWriter, r *http.Request) {
		assertWorkerTokenTransport(t, r)
		var batch api.WorkerLogBatch
		err := json.NewDecoder(r.Body).Decode(&batch)
		if err != nil {
			_ = response.BadRequest(err).Render(rw)
			return
		}

		mu.Lock()
		uploaded = append(uploaded, batch.Data...)
		mu.Unlock()
		_ = response.SyncResponse(true, batch.Offset+int64(len(batch.Data))).Render(rw)
	})

	w := testWorker(t, server.URL)
	require.NoError(t, os.WriteFile(w.logFile, []byte("last message\n"), 0o600))
	ctx, cancel := context.WithCancel(context.Background())
	stopLogs := w.StartLogForwarding(ctx)
	cancel()
	stopLogs()

	// The final flush uploads the log after the cancel, and its connection does not stay open.
	mu.Lock()
	require.Equal(t, "last message\n", string(uploaded))
	mu.Unlock()
	require.Eventually(t, func() bool { return closed.Load() >= 1 }, 2*time.Second, time.Millisecond)
}

// assertWorkerTokenTransport checks the wire header name independently of the shared constant.
func assertWorkerTokenTransport(t *testing.T, r *http.Request) {
	t.Helper()
	values := r.Header.Values("X-Migration-Manager-Worker-Token")
	if len(values) != 1 || values[0] != "token" {
		t.Error("Expected exactly one worker token header with the fixture token")
	}

	query, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		t.Error("Worker sent a malformed query")
		return
	}

	if query.Has("secret") {
		t.Error("Worker sent a token query parameter")
	}
}

func TestHeartbeatUsesWorkerTokenHeader(t *testing.T) {
	oldInterval := heartbeatInterval
	heartbeatInterval = time.Millisecond
	t.Cleanup(func() { heartbeatInterval = oldInterval })
	requests := make(chan *http.Request, 1)
	var once sync.Once
	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		once.Do(func() { requests <- r.Clone(context.Background()) })
		_, _ = rw.Write([]byte(`{}`))
	}))
	defer server.Close()

	w := testWorker(t, server.URL)
	w.startHeartbeat(t.Context())
	defer w.stopHeartbeat()
	select {
	case req := <-requests:
		w.stopHeartbeat()
		assertWorkerTokenTransport(t, req)
		require.Equal(t, "/internal/worker/vm/:update", req.URL.Path)
		require.Equal(t, http.MethodPost, req.Method)
	case <-time.After(5 * time.Second):
		t.Fatal("No heartbeat reached the daemon")
	}
}
