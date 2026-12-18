package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/server/response"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// shortAck sets the wait for the accepted RUNNING of a conversion to d.
func shortAck(t *testing.T, d time.Duration) {
	t.Helper()

	budget := conversionAckBudget
	conversionAckBudget = d
	t.Cleanup(func() { conversionAckBudget = budget })
}

// postImportSource makes every source connection succeed for the test.
func postImportSource(t *testing.T) json.RawMessage {
	t.Helper()

	orig := source.NewVMSource
	t.Cleanup(func() { source.NewVMSource = orig })
	source.NewVMSource = func(api.Source) (source.Source, error) {
		return &source.SourceMock{ConnectFunc: func(context.Context) error { return nil }}, nil
	}

	src, err := json.Marshal(api.Source{SourceType: api.SOURCETYPE_VMWARE})
	require.NoError(t, err)
	return src
}

// The conversion starts only after the migration manager accepted its RUNNING; until then no heartbeat is sent.
func TestPostImportWaitsForTheAcceptedRunning(t *testing.T) {
	tests := []struct {
		name      string
		answers   []int
		cancel    bool
		converted bool
	}{
		{name: "accepted after failures", answers: []int{http.StatusInternalServerError, http.StatusInternalServerError, http.StatusOK}, converted: true},
		{name: "refused", answers: []int{http.StatusBadRequest}},
		{name: "never accepted", answers: []int{http.StatusServiceUnavailable}},
		{name: "shutdown after the acknowledgement", answers: []int{http.StatusOK}, cancel: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			shortBounds(t, time.Second)
			shortHeartbeat(t)
			shortAck(t, 300*time.Millisecond)
			terminalRetryDelay = 10 * time.Millisecond
			src := postImportSource(t)

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			var mu sync.Mutex
			var events []string
			record := func(event string) {
				mu.Lock()
				events = append(events, event)
				mu.Unlock()
			}

			var runs atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/1.0/instances/vm" {
					record("conversion")
					_ = response.SyncResponse(true, api.Instance{}).Render(rw)
					return
				}

				var update api.WorkerResponse
				err := json.NewDecoder(r.Body).Decode(&update)
				if err != nil {
					t.Error("Invalid worker update")
					rw.WriteHeader(http.StatusBadRequest)
					return
				}

				switch update.Status {
				case api.WORKERRESPONSE_RUNNING:
					code := tc.answers[min(int(runs.Add(1)), len(tc.answers))-1]
					record(fmt.Sprintf("running %d", code))
					rw.WriteHeader(code)
				case api.WORKERRESPONSE_HEARTBEAT:
					record("heartbeat")
					rw.WriteHeader(http.StatusOK)
				default:
					record(fmt.Sprintf("report %d", update.Status))
					rw.WriteHeader(http.StatusOK)
				}
			}))
			t.Cleanup(server.Close)

			w := testWorker(t, server.URL)
			w.diskGuard = &recordingGuard{}
			w.executionID = "exec-1"
			if tc.cancel {
				// The shutdown comes after the accepted RUNNING reached the worker.
				transport := w.daemonClient().Transport
				w.client.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
					resp, err := transport.RoundTrip(req)
					if err == nil && resp.StatusCode == http.StatusOK && req.URL.Path == "/internal/worker/vm/:update" {
						cancel()
					}

					return resp, err
				})
			}

			cmd := api.WorkerCommand{Command: api.WORKERCOMMAND_POST_IMPORT, SourceType: api.SOURCETYPE_VMWARE, Source: src}

			done, err := w.doPostImportTasks(ctx, cmd)
			w.stopHeartbeat()

			mu.Lock()
			got := slices.Clone(events)
			mu.Unlock()

			accepted := slices.Index(got, "running 200")
			heartbeat := slices.Index(got, "heartbeat")
			conversion := slices.Index(got, "conversion")
			require.Equal(t, tc.converted, done, "%v", got)
			if !tc.converted {
				require.Error(t, err)
				require.Equal(t, -1, conversion, "%v", got)
				require.Equal(t, -1, heartbeat, "%v", got)
				require.NotContains(t, got, fmt.Sprintf("report %d", api.WORKERRESPONSE_FAILED))
				if tc.answers[0] == http.StatusBadRequest {
					require.Equal(t, []string{"running 400"}, got)
				}

				return
			}

			require.NoError(t, err)
			require.Equal(t, len(tc.answers)-1, accepted, "%v", got)
			require.Greater(t, conversion, accepted, "%v", got)
			require.True(t, heartbeat == -1 || heartbeat > accepted, "%v", got)
		})
	}
}

// The command loop starts no heartbeat for a conversion whose RUNNING is not accepted.
func TestRunStartsNoHeartbeatBeforeTheConversionIsAccepted(t *testing.T) {
	shortBounds(t, time.Second)
	shortHeartbeat(t)
	shortAck(t, 200*time.Millisecond)
	terminalRetryDelay = 10 * time.Millisecond
	src := postImportSource(t)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	var polls, heartbeats, conversions atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/internal/worker/vm/:command":
			if polls.Add(1) == 2 {
				cancel()
				return
			}

			_ = response.SyncResponse(true, api.WorkerCommand{Command: api.WORKERCOMMAND_POST_IMPORT, ExecutionID: "exec-1", SourceType: api.SOURCETYPE_VMWARE, Source: src}).Render(rw)
		case "/1.0/instances/vm":
			conversions.Add(1)
			_ = response.SyncResponse(true, api.Instance{}).Render(rw)
		default:
			var update api.WorkerResponse
			_ = json.NewDecoder(r.Body).Decode(&update)
			if update.Status == api.WORKERRESPONSE_HEARTBEAT {
				heartbeats.Add(1)
				rw.WriteHeader(http.StatusOK)
				return
			}

			rw.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	t.Cleanup(server.Close)

	w := testWorker(t, server.URL)
	w.diskGuard = &recordingGuard{}
	bounded(t, 3*time.Second, func() { w.Run(ctx) })
	require.Equal(t, int32(2), polls.Load())
	require.Zero(t, heartbeats.Load())
	require.Zero(t, conversions.Load())
}
