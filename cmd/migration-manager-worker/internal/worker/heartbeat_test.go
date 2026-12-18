package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migratekit/passprogress"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// updateRecorder is a daemon that records every update and answers it.
type updateRecorder struct {
	mu      sync.Mutex
	updates []api.WorkerResponse
}

func (u *updateRecorder) list() []api.WorkerResponse {
	u.mu.Lock()
	defer u.mu.Unlock()

	return append([]api.WorkerResponse{}, u.updates...)
}

func newUpdateRecorder(t *testing.T) (*updateRecorder, *Worker) {
	t.Helper()

	u := &updateRecorder{}
	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		var resp api.WorkerResponse
		err := json.NewDecoder(r.Body).Decode(&resp)
		if err != nil {
			rw.WriteHeader(http.StatusBadRequest)
			return
		}

		u.mu.Lock()
		u.updates = append(u.updates, resp)
		u.mu.Unlock()
		_, _ = rw.Write([]byte(`{}`))
	}))
	t.Cleanup(server.Close)

	return u, testWorker(t, server.URL)
}

func shortHeartbeat(t *testing.T) {
	t.Helper()

	interval, timeout := heartbeatInterval, heartbeatTimeout
	heartbeatInterval, heartbeatTimeout = 10*time.Millisecond, time.Second
	t.Cleanup(func() { heartbeatInterval, heartbeatTimeout = interval, timeout })
}

func TestHeartbeatUntilTheTerminalReport(t *testing.T) {
	tests := []struct {
		name   string
		report func(w *Worker) error
		status api.WorkerResponseType
	}{
		{name: "success", report: func(w *Worker) error {
			return w.sendStatusResponse(context.Background(), api.WORKERRESPONSE_SUCCESS, "done")
		}, status: api.WORKERRESPONSE_SUCCESS},
		{name: "failure", report: func(w *Worker) error {
			return w.sendErrorResponse(context.Background(), errors.New("copy failed"))
		}, status: api.WORKERRESPONSE_FAILED},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				updates := make(chan api.WorkerResponse, 8)
				w := progressWorker(api.WORKERCOMMAND_IMPORT_DISKS, func(r *http.Request) (*http.Response, error) {
					update, _ := readUpdate(t, r)
					if update.Command != api.WORKERCOMMAND_IMPORT_DISKS || update.ExecutionID != "exec-1" {
						t.Error("Wrong import identity")
					}

					// Hold the terminal reply across one delivery tick.
					if update.Status == tc.status {
						time.Sleep(heartbeatInterval + time.Second)
					}

					updates <- update
					return progressResponse("{}"), nil
				})
				w.executionID = "exec-1"

				t.Cleanup(w.stopHeartbeat)
				w.startHeartbeat(passprogress.With(t.Context(), passprogress.New(api.WorkerStageCopy)))
				time.Sleep(2*heartbeatInterval + time.Second)
				synctest.Wait()
				require.Len(t, updates, 2)
				for range 2 {
					work := <-updates
					require.Equal(t, api.WORKERRESPONSE_HEARTBEAT, work.Status)
					require.NotNil(t, work.Progress)
				}

				w.sendRunning(t.Context(), "copying")
				require.NoError(t, tc.report(w))
				require.Nil(t, w.heartbeatStop)
				require.Len(t, updates, 3)
				require.Equal(t, api.WORKERRESPONSE_RUNNING, (<-updates).Status)
				contact := <-updates
				require.Equal(t, api.WORKERRESPONSE_HEARTBEAT, contact.Status)
				require.Nil(t, contact.Progress)
				require.Equal(t, tc.status, (<-updates).Status)

				time.Sleep(2 * heartbeatInterval)
				synctest.Wait()
				require.Empty(t, updates)
			})
		})
	}
}

func TestHeartbeatEndsWithItsContext(t *testing.T) {
	shortHeartbeat(t)
	u, w := newUpdateRecorder(t)
	w.command = api.WORKERCOMMAND_POST_IMPORT

	ctx, cancel := context.WithCancel(context.Background())
	w.startHeartbeat(ctx)
	require.Eventually(t, func() bool { return len(u.list()) >= 1 }, 5*time.Second, time.Millisecond)
	cancel()

	// After the end of the context the stop returns at once, and no heartbeat follows.
	start := time.Now()
	w.stopHeartbeat()
	require.Less(t, time.Since(start), time.Second)
	sent := len(u.list())
	time.Sleep(50 * time.Millisecond)
	require.Len(t, u.list(), sent)
}

func TestHeartbeatRestartReplacesTheOldOne(t *testing.T) {
	shortHeartbeat(t)
	u, w := newUpdateRecorder(t)
	w.command = api.WORKERCOMMAND_IMPORT_DISKS
	w.executionID = "exec-1"
	w.startHeartbeat(context.Background())
	require.Eventually(t, func() bool { return len(u.list()) >= 1 }, 5*time.Second, time.Millisecond)

	w.command = api.WORKERCOMMAND_FINALIZE_IMPORT
	w.executionID = "exec-2"
	w.startHeartbeat(context.Background())
	mark := len(u.list())
	require.Eventually(t, func() bool { return len(u.list()) >= mark+2 }, 5*time.Second, time.Millisecond)
	w.stopHeartbeat()

	// Only the new execution sends heartbeats after the restart.
	for _, update := range u.list()[mark:] {
		require.Equal(t, "exec-2", update.ExecutionID)
		require.Equal(t, api.WORKERCOMMAND_FINALIZE_IMPORT, update.Command)
	}
}

// A terminal report waits for the last progress heartbeat to return.
func TestHeartbeatBarrierBeforeTheTerminalReport(t *testing.T) {
	for _, command := range []api.WorkerCommandType{api.WORKERCOMMAND_IMPORT_DISKS, api.WORKERCOMMAND_FINALIZE_IMPORT, api.WORKERCOMMAND_POST_IMPORT} {
		testHeartbeatBarrier(t, command)
	}
}

func testHeartbeatBarrier(t *testing.T, command api.WorkerCommandType) {
	t.Helper()

	tests := []struct {
		name   string
		report func(w *Worker) error
		status api.WorkerResponseType
	}{
		{name: "success", report: func(w *Worker) error {
			return w.sendStatusResponse(context.Background(), api.WORKERRESPONSE_SUCCESS, "done")
		}, status: api.WORKERRESPONSE_SUCCESS},
		{name: "failure", report: func(w *Worker) error {
			return w.sendErrorResponse(context.Background(), errors.New("copy failed"))
		}, status: api.WORKERRESPONSE_FAILED},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			shortHeartbeat(t)
			// Only the stop of the terminal report may end the hung heartbeat, never its own request timeout.
			heartbeatTimeout = time.Hour
			u, w := newUpdateRecorder(t)
			w.command = command
			w.executionID = "exec-1"

			var mu sync.Mutex
			var events []string
			record := func(event string) {
				mu.Lock()
				defer mu.Unlock()
				events = append(events, event)
			}

			inFlight := make(chan struct{}, 1)
			base := w.daemonClient().Transport
			w.client.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
				body, err := io.ReadAll(req.Body)
				if err != nil {
					return nil, err
				}

				req.Body = io.NopCloser(bytes.NewReader(body))
				var resp api.WorkerResponse
				err = json.Unmarshal(body, &resp)
				if err != nil {
					return nil, err
				}

				if resp.Status == api.WORKERRESPONSE_HEARTBEAT {
					if resp.Progress == nil {
						return progressResponse("{}"), nil
					}

					if req.Context().Err() != nil {
						return nil, req.Context().Err()
					}

					// A hung heartbeat request: only its context ends it.
					select {
					case inFlight <- struct{}{}:
					default:
					}

					<-req.Context().Done()
					if !errors.Is(req.Context().Err(), context.Canceled) {
						t.Errorf("The heartbeat request ended with %v, not by the stop", req.Context().Err())
					}

					time.Sleep(2 * heartbeatInterval)
					record("heartbeat ended")
					return nil, req.Context().Err()
				}

				record("report")
				return base.RoundTrip(req)
			})

			t.Cleanup(w.stopHeartbeat)
			w.startHeartbeat(passprogress.With(t.Context(), passprogress.New(api.WorkerStageCopy)))
			select {
			case <-inFlight:
			case <-time.After(time.Minute):
				t.Fatal("no heartbeat request in flight")
			}

			require.NoError(t, tc.report(w))
			got := u.list()
			require.Len(t, got, 1)
			require.Equal(t, command, got[0].Command)
			require.Equal(t, w.executionID, got[0].ExecutionID)
			require.Equal(t, tc.status, got[0].Status)

			mu.Lock()
			defer mu.Unlock()
			require.Equal(t, []string{"heartbeat ended", "report"}, events)
		})
	}
}
