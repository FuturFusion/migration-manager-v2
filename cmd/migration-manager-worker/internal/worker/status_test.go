package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/shared/api"
)

func TestStatusMailboxDoesNotBlock(t *testing.T) {
	block := make(chan struct{})
	started := make(chan struct{}, 1)
	var mu sync.Mutex
	sent := []string{}
	m := newStatusMailbox(func(status string) {
		started <- struct{}{}
		<-block
		mu.Lock()
		sent = append(sent, status)
		mu.Unlock()
	})

	m.publish("first", true)
	<-started

	// Updates while a send is blocked return at once.
	published := make(chan struct{})
	go func() {
		for i := range 1000 {
			m.publish(fmt.Sprint("update ", i), true)
		}

		close(published)
	}()

	select {
	case <-published:
	case <-time.After(5 * time.Second):
		t.Fatal("publish blocked on a send in flight")
	}

	closed := make(chan struct{})
	go func() {
		m.closeAndWait()
		close(closed)
	}()

	require.Eventually(t, func() bool {
		m.mu.Lock()
		defer m.mu.Unlock()
		return m.closed
	}, 5*time.Second, time.Millisecond)

	select {
	case <-closed:
		t.Fatal("closeAndWait returned before the send in flight finished")
	default:
	}

	close(block)
	<-closed
	m.publish("late", true)

	// The pending update was dropped and nothing follows the barrier.
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []string{"first"}, sent)
}

func TestStatusMailboxThrottle(t *testing.T) {
	sent := make(chan string, 10)
	m := newStatusMailbox(func(status string) { sent <- status })

	m.publish("important", true)
	require.Equal(t, "important", <-sent)
	m.publish("progress", false)
	select {
	case status := <-sent:
		t.Fatalf("Throttled update %q was sent", status)
	case <-time.After(100 * time.Millisecond):
	}

	m.publish("next important", true)
	require.Equal(t, "next important", <-sent)
	m.closeAndWait()

	require.Empty(t, sent)
}

func TestSendRunningTimeout(t *testing.T) {
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-release
	}))
	defer server.Close()
	defer close(release)

	endpoint, err := url.Parse(server.URL)
	require.NoError(t, err)
	w := &Worker{endpoint: endpoint, uuid: "vm", token: "token"}

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	w.sendRunning(ctx, "progress")
	require.Less(t, time.Since(start), 5*time.Second)
}

func TestProgressMailboxOrder(t *testing.T) {
	old := statusSendTimeout
	statusSendTimeout = 100 * time.Millisecond
	defer func() { statusSendTimeout = old }()

	var mu sync.Mutex
	statuses := []api.WorkerResponseType{}
	commands := []api.WorkerCommandType{}
	var runningSeen atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		var resp api.WorkerResponse
		err := json.NewDecoder(r.Body).Decode(&resp)
		if err != nil {
			return
		}

		mu.Lock()
		statuses = append(statuses, resp.Status)
		commands = append(commands, resp.Command)
		mu.Unlock()

		// A stalled daemon never answers a progress update.
		if resp.Status == api.WORKERRESPONSE_RUNNING {
			runningSeen.Store(true)
			<-r.Context().Done()
			return
		}

		_, _ = rw.Write([]byte(`{}`))
	}))
	defer server.Close()

	endpoint, err := url.Parse(server.URL)
	require.NoError(t, err)
	w := &Worker{endpoint: endpoint, uuid: "vm", token: "token", command: api.WORKERCOMMAND_IMPORT_DISKS}

	m := w.newProgressMailbox(context.Background())
	m.publish("copying", true)
	require.Eventually(t, runningSeen.Load, 5*time.Second, time.Millisecond)

	start := time.Now()
	m.closeAndWait()
	require.Less(t, time.Since(start), 5*time.Second)

	err = w.sendStatusResponse(context.Background(), api.WORKERRESPONSE_SUCCESS, "done")
	require.NoError(t, err)
	m.publish("late", true)
	time.Sleep(100 * time.Millisecond)

	// The terminal status is the last update the daemon received.
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []api.WorkerResponseType{api.WORKERRESPONSE_RUNNING, api.WORKERRESPONSE_SUCCESS}, statuses)
	require.Equal(t, []api.WorkerCommandType{api.WORKERCOMMAND_IMPORT_DISKS, api.WORKERCOMMAND_IMPORT_DISKS}, commands)
}

// reportWorker returns a worker whose daemon answers reports; the daemon can fail them and calls onReport while it
// handles one.
func reportWorker(t *testing.T, fail bool, onReport func()) (*Worker, *atomic.Int32) {
	t.Helper()

	reports := &atomic.Int32{}
	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		reports.Add(1)
		if onReport != nil {
			onReport()
		}

		if fail {
			rw.WriteHeader(http.StatusInternalServerError)
			_, _ = rw.Write([]byte(`{"type":"error","error_code":500,"error":"daemon failed"}`))
			return
		}

		_, _ = rw.Write([]byte(`{}`))
	}))
	t.Cleanup(server.Close)

	endpoint, err := url.Parse(server.URL)
	require.NoError(t, err)

	return &Worker{endpoint: endpoint, uuid: "vm", token: "token", logFile: filepath.Join(t.TempDir(), "worker.log")}, reports
}

func TestReportFailure(t *testing.T) {
	tests := []struct {
		name            string
		cancelBefore    bool
		cancelDuring    bool
		daemonFails     bool
		wantReports     int32
		wantInterrupted bool
	}{
		{name: "shutting down: not reported", cancelBefore: true, wantReports: 0, wantInterrupted: true},
		{name: "reported", wantReports: 1},
		{name: "report fails during a shutdown", cancelDuring: true, daemonFails: true, wantReports: 1, wantInterrupted: true},
		{name: "report fails while the worker runs", daemonFails: true},
		{name: "report delivered during a shutdown", cancelDuring: true, wantReports: 1},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if tc.cancelBefore {
				cancel()
			}

			var onReport func()
			if tc.cancelDuring {
				onReport = cancel
			}

			shortBounds(t, 100*time.Millisecond)
			w, reports := reportWorker(t, tc.daemonFails, onReport)
			w.command = api.WORKERCOMMAND_IMPORT_DISKS
			w.reportFailure(ctx, errors.New("copy failed"))
			if tc.daemonFails && !tc.cancelDuring {
				require.GreaterOrEqual(t, reports.Load(), int32(2))
			} else {
				require.Equal(t, tc.wantReports, reports.Load())
			}

			require.Equal(t, tc.wantInterrupted, w.Interrupted())
		})
	}
}

func TestReportSuccess(t *testing.T) {
	tests := []struct {
		name            string
		cancelDuring    bool
		daemonFails     bool
		wantInterrupted bool
	}{
		{name: "reported"},
		{name: "report fails during a shutdown", cancelDuring: true, daemonFails: true, wantInterrupted: true},
		{name: "report fails while the worker runs", daemonFails: true},
		{name: "report delivered during a shutdown", cancelDuring: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			var onReport func()
			if tc.cancelDuring {
				onReport = cancel
			}

			shortBounds(t, 100*time.Millisecond)
			w, reports := reportWorker(t, tc.daemonFails, onReport)
			w.command = api.WORKERCOMMAND_FINALIZE_IMPORT
			w.reportSuccess(ctx, "Disk import completed successfully", nil)
			if tc.daemonFails && !tc.cancelDuring {
				require.GreaterOrEqual(t, reports.Load(), int32(2))
			} else {
				require.Equal(t, int32(1), reports.Load())
			}

			require.Equal(t, tc.wantInterrupted, w.Interrupted())
		})
	}
}
