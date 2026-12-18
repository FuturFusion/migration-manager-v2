package worker

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migratekit/nbdkit"
	"github.com/FuturFusion/migration-manager/internal/migratekit/passprogress"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/shared/api"
)

func TestCopyProgress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tracker := passprogress.New(api.WorkerStageCopy)
		ctx := passprogress.With(t.Context(), tracker)
		block := make(chan struct{})
		started := make(chan struct{})
		var once sync.Once
		mail := newStatusMailbox(func(string) {
			once.Do(func() { close(started) })
			<-block
		})

		release := sync.OnceFunc(func() { close(block) })
		defer mail.closeAndWait()
		defer release()

		var want uint64
		report := importStatus(passprogress.From(ctx), func(message string, important bool) {
			require.Equal(t, want, tracker.Snapshot().Sequence)
			mail.publish(message, important)
		})

		report("Creating snapshot", true)
		<-started
		report("Done creating snapshot", true)
		report("Removing snapshot", true)
		report("Done removing snapshot", true)
		require.Zero(t, tracker.Snapshot().Sequence)

		// Two equal percentages and two writes at the same position are separate events.
		for _, message := range []string{"0%", "1%", "1%", "100%", "scan 9", "scan 9", "scan 10"} {
			want++
			report(message, false)
		}

		require.Equal(t, uint64(7), tracker.Snapshot().Sequence)
		ctx = passprogress.With(ctx, passprogress.New(api.WorkerStagePrepare))
		want++
		report("late", false)
		require.Equal(t, uint64(8), tracker.Snapshot().Sequence)
		require.Equal(t, passprogress.Snapshot{Stage: api.WorkerStagePrepare}, passprogress.From(ctx).Snapshot())
	})
}

type progressTransport func(*http.Request) (*http.Response, error)

func (f progressTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func progressWorker(command api.WorkerCommandType, send progressTransport) *Worker {
	w := &Worker{
		command:     command,
		executionID: "execution",
		endpoint:    &url.URL{Scheme: "https", Host: "test.invalid"},
		source:      &source.SourceMock{},
	}

	w.clientOnce.Do(func() { w.client = &http.Client{Transport: send} })

	return w
}

func progressResponse(body string) *http.Response {
	return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body))}
}

func TestProgressHeartbeats(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := passprogress.New(api.WorkerStagePrepare)
		ctx := passprogress.With(t.Context(), p)
		events := make(chan api.WorkerResponse, 8)
		canceled := make(chan struct{})
		release := make(chan struct{})
		unblock := sync.OnceFunc(func() { close(release) })
		w := progressWorker(api.WORKERCOMMAND_IMPORT_DISKS, func(r *http.Request) (*http.Response, error) {
			resp, _ := readUpdate(t, r)

			events <- resp
			if resp.Status == api.WORKERRESPONSE_SUCCESS {
				time.Sleep(heartbeatInterval + time.Second)
			}

			if resp.Progress != nil && resp.Progress.Stage == api.WorkerStageCopy {
				<-r.Context().Done()
				close(canceled)
				<-release
				return nil, r.Context().Err()
			}

			return progressResponse("{}"), nil
		})

		legacy, err := heartbeatContent(w.command, w.executionID, nil)
		require.NoError(t, err)
		require.NotContains(t, string(legacy), `"progress"`)

		w.startHeartbeat(ctx)
		defer w.stopHeartbeat()
		defer unblock()

		first := <-events
		require.Equal(t, api.WORKERRESPONSE_HEARTBEAT, first.Status)
		require.NotNil(t, first.Progress)
		require.Equal(t, uint8(api.WorkerProgressVersion), first.Progress.Version)
		require.Equal(t, api.WorkerStagePrepare, first.Progress.Stage)
		require.NotNil(t, first.Progress.Sequence)
		require.Zero(t, *first.Progress.Sequence)

		p.Enter(api.WorkerStageCopy)
		second := <-events
		require.Equal(t, api.WORKERRESPONSE_HEARTBEAT, second.Status)
		require.Equal(t, "execution", second.ExecutionID)
		require.NotNil(t, second.Progress)
		require.Equal(t, api.WorkerStageCopy, second.Progress.Stage)
		require.NotNil(t, second.Progress.Sequence)
		require.Equal(t, uint64(1), *second.Progress.Sequence)

		p.Tick()
		w.sendRunning(ctx, "copy")
		running := <-events
		require.Equal(t, api.WORKERRESPONSE_RUNNING, running.Status)
		require.Nil(t, running.Progress)
		require.Equal(t, uint64(2), p.Snapshot().Sequence)

		done := make(chan error, 1)
		go func() { done <- w.sendStatusResponse(ctx, api.WORKERRESPONSE_SUCCESS, "done") }()
		<-canceled
		synctest.Wait()
		require.Empty(t, events)
		unblock()
		require.NoError(t, <-done)
		require.Len(t, events, 2)
		report := <-events
		require.Equal(t, api.WORKERRESPONSE_SUCCESS, report.Status)
		require.Nil(t, report.Progress)
		contact := <-events
		require.Equal(t, api.WORKERRESPONSE_HEARTBEAT, contact.Status)
		require.Nil(t, contact.Progress)
		time.Sleep(2 * heartbeatInterval)
		synctest.Wait()
		require.Empty(t, events)
	})
}

func TestProgressCursorEcho(t *testing.T) {
	p := passprogress.New(api.WorkerStageCopy)
	ctx := passprogress.With(t.Context(), p)
	match := false
	w := progressWorker(api.WORKERCOMMAND_IMPORT_DISKS, func(r *http.Request) (*http.Response, error) {
		var resp api.WorkerResponse
		err := json.NewDecoder(r.Body).Decode(&resp)
		if err != nil {
			return nil, err
		}

		if resp.Cursor == nil || resp.Progress != nil {
			return nil, errors.New("invalid cursor envelope")
		}

		if !match {
			resp.Cursor.ChangeID = "wrong"
		}

		data, err := json.Marshal(map[string]any{"metadata": resp.Cursor})
		if err != nil {
			return nil, err
		}

		return progressResponse(string(data)), nil
	})

	cursor := &api.Cursor{Seq: 3, Generation: "g"}
	require.Error(t, w.sendCursor(ctx, cursor, api.CursorPublish, "disk", "a"))
	require.Zero(t, p.Snapshot().Sequence)
	match = true
	for _, change := range []string{"a", "a", "b", "a"} {
		require.NoError(t, w.sendCursor(ctx, cursor, api.CursorPublish, "disk", change))
	}

	require.Equal(t, uint64(2), p.Snapshot().Sequence)
	require.NoError(t, w.sendCursor(ctx, cursor, api.CursorPublish, "disk a", "b"))
	require.NoError(t, w.sendCursor(ctx, cursor, api.CursorPublish, "disk", "a b"))
	require.Equal(t, uint64(4), p.Snapshot().Sequence)
}

func TestProgressPreclean(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := passprogress.New(api.WorkerStagePrepare)
		ctx := passprogress.With(t.Context(), p)
		failure := errors.New("instance lookup")
		started := make(chan struct{})
		release := make(chan struct{})
		w := progressWorker(api.WORKERCOMMAND_IMPORT_DISKS, func(*http.Request) (*http.Response, error) {
			return nil, failure
		})
		w.source = &source.SourceMock{
			DeleteVMSnapshotFunc: func(context.Context, uuid.UUID, string) error {
				close(started)
				<-release
				return nil
			},
		}

		result := make(chan error, 1)
		go func() {
			result <- w.importDisksHelper(ctx, api.WorkerCommand{}, uuid.New(), nbdkit.DiskLibrary{})
		}()

		<-started
		sample := p.Snapshot()
		close(release)
		require.ErrorIs(t, <-result, failure)
		require.Equal(t, passprogress.Snapshot{Stage: api.WorkerStageVCenterTask, Sequence: 1}, sample)
		require.Equal(t, passprogress.Snapshot{Stage: api.WorkerStagePrepare, Sequence: 2}, p.Snapshot())
	})
}

type progressGuard struct {
	tracker *passprogress.Tracker
	stage   string
}

func (g *progressGuard) ImportedDisks(ctx context.Context, _ api.Instance) ([]string, error) {
	g.tracker = passprogress.From(ctx)
	g.stage = g.tracker.Snapshot().Stage
	return nil, nil
}

func (*progressGuard) Protect(context.Context, []string) error { return nil }
func (*progressGuard) SetWritable([]string) error              { return nil }

func TestProgressPostImport(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		guard := &progressGuard{}
		updates := make(chan api.WorkerResponse, 8)
		w := progressWorker(api.WORKERCOMMAND_POST_IMPORT, func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodGet {
				return progressResponse(`{"metadata":{}}`), nil
			}

			resp, _ := readUpdate(t, r)
			if resp.Status == api.WORKERRESPONSE_RUNNING || resp.Status == api.WORKERRESPONSE_SUCCESS {
				time.Sleep(heartbeatInterval + time.Second)
			}

			updates <- resp
			return progressResponse("{}"), nil
		})
		w.diskGuard = guard
		preview := passprogress.New(api.WorkerStageCopy)
		ctx := passprogress.With(t.Context(), preview)
		require.NoError(t, w.previewPostImport(ctx, api.WorkerCommand{}))
		require.Same(t, preview, guard.tracker)
		require.Equal(t, api.WorkerStagePreview, guard.stage)

		w.syncFilesystems = func() {
			require.NotSame(t, preview, guard.tracker)
			require.Equal(t, api.WorkerStageConvert, guard.stage)
			require.Equal(t, passprogress.Snapshot{Stage: api.WorkerStageSync, Sequence: 1}, guard.tracker.Snapshot())
			require.Len(t, updates, 1)
			start := <-updates
			require.Equal(t, api.WORKERRESPONSE_RUNNING, start.Status)
			require.Nil(t, start.Progress)
			heartbeat := <-updates
			require.Equal(t, api.WORKERRESPONSE_HEARTBEAT, heartbeat.Status)
			require.NotNil(t, heartbeat.Progress)
			require.Equal(t, api.WorkerStageSync, heartbeat.Progress.Stage)
		}

		done, err := w.doPostImportTasks(t.Context(), api.WorkerCommand{Command: w.command})
		require.NoError(t, err)
		require.True(t, done)
		require.Len(t, updates, 2)
		contact := <-updates
		require.Equal(t, api.WORKERRESPONSE_HEARTBEAT, contact.Status)
		require.Nil(t, contact.Progress)
		require.Equal(t, api.WORKERRESPONSE_SUCCESS, (<-updates).Status)
	})
}
