package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi/vim25/types"

	"github.com/FuturFusion/migration-manager/internal/migratekit/nbdkit"
	"github.com/FuturFusion/migration-manager/internal/migratekit/target"
	"github.com/FuturFusion/migration-manager/internal/migratekit/vmware"
	"github.com/FuturFusion/migration-manager/internal/server/response"
	"github.com/FuturFusion/migration-manager/internal/source"
	internalWorker "github.com/FuturFusion/migration-manager/internal/worker"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// guardDisk numbers the disks of the test guards, so every test worker has its own cursor files.
var guardDisk atomic.Int64

// recordingGuard records the calls to the disk guard, in order, with the cursors at each call, and can fail a call.
type recordingGuard struct {
	mu      sync.Mutex
	calls   []string
	fail    map[string]error
	disks   []string
	cursors map[string][]string
}

func (g *recordingGuard) record(call string) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.calls = append(g.calls, call)
	if g.cursors == nil {
		g.cursors = map[string][]string{}
	}

	g.cursors[call] = readCursors(g.disks)
	return g.fail[call]
}

// readCursors returns the cursor of every disk; a cursor that is not a readable file reads as "none".
func readCursors(disks []string) []string {
	cursors := make([]string, 0, len(disks))
	for _, disk := range disks {
		data, err := os.ReadFile(target.ChangeIDPathForDevice(disk))
		if err != nil {
			cursors = append(cursors, "none")
			continue
		}

		cursors = append(cursors, string(data))
	}

	return cursors
}

func (g *recordingGuard) ImportedDisks(context.Context, api.Instance) ([]string, error) {
	err := g.record("disks")
	if err != nil {
		return nil, err
	}

	return g.disks, nil
}

func (g *recordingGuard) Protect(context.Context, []string) error { return g.record("protect") }

func (g *recordingGuard) SetWritable([]string) error { return g.record("writable") }

func newGuardTestWorker(t *testing.T, guard *recordingGuard, src source.Source) *Worker {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/1.0/instances/vm":
			_ = response.SyncResponse(true, api.Instance{}).Render(w)
		default:
			_ = response.EmptySyncResponse.Render(w)
		}
	}))

	t.Cleanup(server.Close)

	endpoint, err := url.Parse(server.URL)
	require.NoError(t, err)

	// Two disks with names of this test only; their cursor files do not outlive the test.
	for range 2 {
		disk := fmt.Sprintf("/dev/mmv2-guard-%d-%d", os.Getpid(), guardDisk.Add(1))
		guard.disks = append(guard.disks, disk)
		t.Cleanup(func() { _ = os.RemoveAll(target.ChangeIDPathForDevice(disk)) })
	}

	return &Worker{endpoint: endpoint, uuid: "vm", logFile: filepath.Join(t.TempDir(), "worker.log"), source: src, diskGuard: guard}
}

func TestPostImportTasksGuard(t *testing.T) {
	errGuard := errors.New("guard failed")
	tests := []struct {
		name      string
		mode      internalWorker.PostImportMode
		cmd       api.WorkerCommand
		fail      map[string]error
		wantCalls []string
		wantErr   string
	}{
		{
			name:      "preview protects the disks",
			mode:      internalWorker.PostImportClonesOnly,
			wantCalls: []string{"disks", "protect"},
		},
		{
			name:      "final conversion makes the disks writable",
			mode:      internalWorker.PostImportWritesOriginals,
			wantCalls: []string{"disks", "writable"},
		},
		{
			name:    "invalid mode touches no disk",
			mode:    0,
			wantErr: "Invalid post-import mode 0",
		},
		{
			name:    "an unsupported agent request touches no disk",
			mode:    internalWorker.PostImportClonesOnly,
			cmd:     api.WorkerCommand{OSType: api.OSTYPE_FORTIGATE, IncusAgent: &api.IncusAgentConfig{Features: &api.IncusAgentFeatures{}}},
			wantErr: "Cannot configure Incus agent on Fortigate",
		},
		{
			name:      "a failed disk lookup stops the preview",
			mode:      internalWorker.PostImportClonesOnly,
			fail:      map[string]error{"disks": errGuard},
			wantCalls: []string{"disks"},
			wantErr:   "guard failed",
		},
		{
			name:      "a failed protection stops the preview before the conversion",
			mode:      internalWorker.PostImportClonesOnly,
			cmd:       api.WorkerCommand{OSType: api.OSTYPE_LINUX},
			fail:      map[string]error{"protect": errGuard},
			wantCalls: []string{"disks", "protect"},
			wantErr:   "guard failed",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			guard := &recordingGuard{fail: tc.fail}
			w := newGuardTestWorker(t, guard, &source.SourceMock{})
			err := w.postImportTasks(context.Background(), tc.cmd, tc.mode)
			if tc.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.EqualError(t, err, tc.wantErr)
			}

			require.Equal(t, tc.wantCalls, guard.calls)
		})
	}
}

func TestPostImportTasksInvalidatesChangeIDs(t *testing.T) {
	errGuard := errors.New("guard failed")
	errMarked := fmt.Errorf("%w: a writable volume", internalWorker.ErrOriginalsUnprotected)
	valid := []string{"uuid/1", "uuid/2"}
	tests := []struct {
		name        string
		mode        internalWorker.PostImportMode
		fail        map[string]error
		blocked     bool
		wantCalls   []string
		wantAtCall  []string
		wantCursors []string
		wantIs      error
		wantErr     string
	}{
		{
			name:        "the final conversion finds no valid change ID",
			mode:        internalWorker.PostImportWritesOriginals,
			wantCalls:   []string{"disks", "writable"},
			wantAtCall:  []string{"", ""},
			wantCursors: []string{"", ""},
		},
		{
			name:        "a failed invalidation stops the final conversion",
			mode:        internalWorker.PostImportWritesOriginals,
			blocked:     true,
			wantCalls:   []string{"disks"},
			wantCursors: []string{"none", ""},
			wantErr:     "Failed to invalidate the change IDs before the conversion",
		},
		{
			name:        "an unprotected preview invalidates the change IDs",
			mode:        internalWorker.PostImportClonesOnly,
			fail:        map[string]error{"protect": errMarked},
			wantCalls:   []string{"disks", "protect"},
			wantAtCall:  valid,
			wantCursors: []string{"", ""},
			wantIs:      internalWorker.ErrOriginalsUnprotected,
		},
		{
			name:        "a failed invalidation after an unprotected preview is reported with the preview error",
			mode:        internalWorker.PostImportClonesOnly,
			fail:        map[string]error{"protect": errMarked},
			blocked:     true,
			wantCalls:   []string{"disks", "protect"},
			wantAtCall:  []string{"none", "uuid/2"},
			wantCursors: []string{"none", ""},
			wantIs:      internalWorker.ErrOriginalsUnprotected,
			wantErr:     "Failed to invalidate the change ID of",
		},
		{
			name:        "another preview failure keeps the change IDs",
			mode:        internalWorker.PostImportClonesOnly,
			fail:        map[string]error{"protect": errGuard},
			wantCalls:   []string{"disks", "protect"},
			wantAtCall:  valid,
			wantCursors: valid,
			wantIs:      errGuard,
		},
		{
			name:        "a clean preview keeps the change IDs",
			mode:        internalWorker.PostImportClonesOnly,
			wantCalls:   []string{"disks", "protect"},
			wantAtCall:  valid,
			wantCursors: valid,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			guard := &recordingGuard{fail: tc.fail}
			w := newGuardTestWorker(t, guard, &source.SourceMock{})
			for i, disk := range guard.disks {
				require.NoError(t, os.WriteFile(target.ChangeIDPathForDevice(disk), []byte(valid[i]), 0o644))
			}

			// A directory with content at the first cursor can be neither replaced nor removed.
			if tc.blocked {
				cursor := target.ChangeIDPathForDevice(guard.disks[0])
				require.NoError(t, os.Remove(cursor))
				require.NoError(t, os.Mkdir(cursor, 0o755))
				require.NoError(t, os.WriteFile(filepath.Join(cursor, "keep"), nil, 0o600))
			}

			err := w.postImportTasks(context.Background(), api.WorkerCommand{}, tc.mode)
			if tc.wantIs == nil && tc.wantErr == "" {
				require.NoError(t, err)
			}

			if tc.wantIs != nil {
				require.ErrorIs(t, err, tc.wantIs)
			}

			// A failed invalidation is in the returned error, with its device.
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				require.ErrorContains(t, err, guard.disks[0])
			}

			// The guard saw the cursors of its last call: no disk is writable while a change ID is valid.
			require.Equal(t, tc.wantCalls, guard.calls)
			if tc.wantAtCall != nil {
				require.Equal(t, tc.wantAtCall, guard.cursors[tc.wantCalls[len(tc.wantCalls)-1]])
			}

			require.Equal(t, tc.wantCursors, readCursors(guard.disks))
		})
	}
}

func interceptCursors(t *testing.T, w *Worker, reply func(http.ResponseWriter, api.CursorReport)) {
	t.Helper()
	w.command = api.WORKERCOMMAND_IMPORT_DISKS
	w.executionID = "execution"
	w.heartbeatStop = func() { t.Error("Cursor stopped the heartbeat") }
	client := w.daemonClient()
	base := client.Transport
	client.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.URL.Path != "/internal/worker/vm/:update" {
			return base.RoundTrip(req)
		}

		defer func() { _ = req.Body.Close() }()
		var update api.WorkerResponse
		require.NoError(t, json.NewDecoder(req.Body).Decode(&update))
		require.Equal(t, api.WORKERRESPONSE_CURSOR, update.Status)
		require.Equal(t, w.command, update.Command)
		require.Equal(t, w.executionID, update.ExecutionID)
		require.NotNil(t, update.Cursor)
		rw := httptest.NewRecorder()
		reply(rw, *update.Cursor)
		return rw.Result(), nil
	})
}

func TestCommandDiskCursor(t *testing.T) {
	const name = "[ds] root.vmdk"
	tests := []struct {
		name     string
		refuse   bool
		wrongAck bool
		lost     int
		fail     int
		requests int
		wantID   string
	}{
		{"refused", true, false, 0, 0, 1, "uuid/1"},
		{"lost until the budget ends", false, false, 1 << 30, 0, 0, "uuid/1"},
		{"budget before retry", false, false, 1 << 30, 0, 1, "uuid/1"},
		{"wrong disk", false, true, 0, 0, 1, "uuid/1"},
		{"lost then committed", false, false, 1, 0, 2, "uuid/2"},
		{"daemon error then committed", false, false, 0, 2, 3, "uuid/2"},
		{"sibling failure during retry", false, false, 0, 1, 2, "uuid/2"},
	}

	delay, budget := terminalRetryDelay, importReportBudget
	terminalRetryDelay, importReportBudget = time.Millisecond, 200*time.Millisecond
	t.Cleanup(func() { terminalRetryDelay, importReportBudget = delay, budget })

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			terminalRetryDelay = time.Millisecond
			if tc.name == "budget before retry" {
				terminalRetryDelay = 2 * importReportBudget
			}

			guard := &recordingGuard{}
			src := &source.SourceMock{DeleteVMSnapshotFunc: func(context.Context, uuid.UUID, string) error { return nil }}
			w := newGuardTestWorker(t, guard, src)
			requests := 0
			sibling := func() {}
			interceptCursors(t, w, func(rw http.ResponseWriter, report api.CursorReport) {
				requests++
				require.Equal(t, api.CursorReport{Operation: api.CursorPublish, Seq: 7, Generation: "gen", SourceDisk: name, ChangeID: "uuid/2"}, report)
				if tc.refuse {
					rw.WriteHeader(http.StatusBadRequest)
					return
				}

				if requests <= tc.lost {
					return
				}

				if requests <= tc.fail {
					if tc.name == "sibling failure during retry" {
						sibling()
					}

					rw.WriteHeader(http.StatusServiceUnavailable)
					return
				}

				if tc.wrongAck {
					report.SourceDisk = "other"
				}

				require.NoError(t, response.SyncResponse(true, api.CursorAck(report)).Render(rw))
			})

			cursor := &api.Cursor{Seq: 7, Generation: "gen", Disks: map[string]api.CursorDisk{name: {State: api.CursorComplete, ChangeID: "uuid/1"}}}
			cmd := api.WorkerCommand{Command: w.command, Cursor: cursor}
			device := filepath.Join(t.TempDir(), filepath.Base(guard.disks[0]))
			require.NoError(t, os.WriteFile(device, nil, 0o600))
			require.NoError(t, os.WriteFile(target.ChangeIDPathForDevice(device), []byte("local/5"), 0o600))
			var publishTime time.Duration
			src.ImportDisksFunc = func(ctx context.Context, _ uuid.UUID, _ nbdkit.DiskLibrary, _ []api.InstancePropertiesDisk, _ func(string, bool)) error {
				base := &types.VirtualDiskFlatVer2BackingInfo{}
				base.FileName = name
				disk := &types.VirtualDisk{}
				snapshot := &types.VirtualDiskFlatVer2BackingInfo{Parent: base, ChangeId: "uuid/2"}
				disk.Backing = snapshot
				first := &target.DiskTarget{Disk: disk, DeviceTarget: device}
				id, err := first.GetCurrentChangeID(ctx)
				require.NoError(t, err)
				require.Equal(t, "uuid/1", id.Value)
				stopped, stop := context.WithCancel(ctx)
				stop()
				require.ErrorIs(t, first.WriteChangeID(stopped, &vmware.ChangeID{Value: "uuid/2"}), context.Canceled)
				require.NoError(t, target.CursorError(ctx))
				// Another disk can fail and cancel the attempt while the publish waits for a retry.
				publishCtx, cancelPublish := context.WithCancel(ctx)
				defer cancelPublish()
				sibling = cancelPublish
				start := time.Now()
				publishErr := first.WriteChangeID(publishCtx, &vmware.ChangeID{Value: "uuid/2"})
				publishTime = time.Since(start)

				// A retry creates a fresh target under the same pass context.
				next := &target.DiskTarget{Disk: disk, DeviceTarget: device}
				id, err = next.GetCurrentChangeID(ctx)
				require.NoError(t, err)
				require.Equal(t, tc.wantID, id.Value)
				for value, full := range map[string]bool{"uuid/3": false, "other/3": true, "": true} {
					snapshot.ChangeId = value
					needFull, _, err := target.NeedsFullCopy(ctx, next)
					require.NoError(t, err)
					require.Equal(t, full, needFull)
				}

				return publishErr
			}

			// The parent context outlives the report budget, so only the budget can end a lost report.
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			err := w.importDisksHelper(ctx, cmd, uuid.New(), nbdkit.DiskLibrary{})
			require.NoError(t, ctx.Err())
			if tc.wantID == "uuid/2" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}

			if tc.requests == 0 {
				require.Greater(t, requests, 1)
				require.GreaterOrEqual(t, publishTime, importReportBudget)
			} else {
				require.Equal(t, tc.requests, requests)
			}

			require.Equal(t, "local/5", readCursors(guard.disks)[0])
		})
	}
}

func TestCommandPostImport(t *testing.T) {
	ordinary := errors.New("preview failed")
	unprotected := fmt.Errorf("wrapped: %w", internalWorker.ErrOriginalsUnprotected)
	tests := []struct {
		name   string
		fail   error
		refuse api.CursorOperation
		write  bool
		want   []string
	}{
		{name: "ok", want: []string{"PREVIEW_BEGIN", "disks", "protect", "PREVIEW_END"}},
		{name: "ordinary", fail: ordinary, want: []string{"PREVIEW_BEGIN", "disks", "protect", "PREVIEW_END"}},
		{name: "unprotected", fail: unprotected, want: []string{"PREVIEW_BEGIN", "disks", "protect"}},
		{name: "begin refused", refuse: api.CursorPreviewBegin, want: []string{"PREVIEW_BEGIN"}},
		{name: "end refused", refuse: api.CursorPreviewEnd, want: []string{"PREVIEW_BEGIN", "disks", "protect", "PREVIEW_END"}},
		{name: "conversion", write: true, want: []string{"disks", "writable"}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			guard := &recordingGuard{fail: map[string]error{"protect": tc.fail}}
			w := newGuardTestWorker(t, guard, &source.SourceMock{})
			interceptCursors(t, w, func(rw http.ResponseWriter, report api.CursorReport) {
				require.NoError(t, guard.record(string(report.Operation)))
				if report.Operation == tc.refuse {
					rw.WriteHeader(http.StatusConflict)
					return
				}

				require.NoError(t, response.SyncResponse(true, api.CursorAck(report)).Render(rw))
			})

			cmd := api.WorkerCommand{Command: w.command, Cursor: &api.Cursor{Seq: 7, Generation: "gen"}}
			mode := internalWorker.PostImportClonesOnly
			if tc.write {
				cmd.Command = api.WORKERCOMMAND_POST_IMPORT
				mode = internalWorker.PostImportWritesOriginals
			}

			err := w.postImportTasks(t.Context(), cmd, mode)
			if tc.refuse == api.CursorPreviewBegin {
				require.Error(t, err)
			} else {
				require.ErrorIs(t, err, tc.fail)
			}

			require.Equal(t, tc.want, guard.calls)
			require.Equal(t, []string{"none", "none"}, readCursors(guard.disks))
		})
	}
}

func TestImportDisksHelperMakesDisksWritableFirst(t *testing.T) {
	guard := &recordingGuard{}
	id := uuid.New()
	src := &source.SourceMock{
		DeleteVMSnapshotFunc: func(ctx context.Context, instUUID uuid.UUID, snapshotName string) error {
			require.Equal(t, id, instUUID)
			return guard.record("snapshot-clean")
		},
		ImportDisksFunc: func(ctx context.Context, instUUID uuid.UUID, library nbdkit.DiskLibrary, disks []api.InstancePropertiesDisk, statusCallback func(string, bool)) error {
			require.Equal(t, id, instUUID)
			return guard.record("import")
		},
	}

	w := newGuardTestWorker(t, guard, src)
	require.NoError(t, w.importDisksHelper(context.Background(), api.WorkerCommand{}, id, nbdkit.DiskLibrary{}))
	require.Equal(t, []string{"snapshot-clean", "disks", "writable", "import"}, guard.calls)

	// The copy does not start on disks that could not be made writable.
	guard = &recordingGuard{fail: map[string]error{"writable": errors.New("still read-only")}}
	w = newGuardTestWorker(t, guard, &source.SourceMock{
		DeleteVMSnapshotFunc: func(context.Context, uuid.UUID, string) error { return nil },
		ImportDisksFunc: func(context.Context, uuid.UUID, nbdkit.DiskLibrary, []api.InstancePropertiesDisk, func(string, bool)) error {
			return guard.record("import")
		},
	})

	require.EqualError(t, w.importDisksHelper(context.Background(), api.WorkerCommand{}, uuid.New(), nbdkit.DiskLibrary{}), "still read-only")
	require.Equal(t, []string{"disks", "writable"}, guard.calls)
}

// At shutdown the END of a preview makes its first attempt and no retry.
func TestCursorReportStopsAtShutdown(t *testing.T) {
	delay, budget := terminalRetryDelay, importReportBudget
	terminalRetryDelay, importReportBudget = time.Millisecond, 200*time.Millisecond
	t.Cleanup(func() { terminalRetryDelay, importReportBudget = delay, budget })

	w := newGuardTestWorker(t, &recordingGuard{}, &source.SourceMock{})
	ends := 0
	interceptCursors(t, w, func(rw http.ResponseWriter, report api.CursorReport) {
		if report.Operation == api.CursorPreviewBegin {
			require.NoError(t, response.SyncResponse(true, api.CursorAck(report)).Render(rw))
			return
		}

		ends++
		rw.WriteHeader(http.StatusServiceUnavailable)
	})

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	cmd := api.WorkerCommand{Command: w.command, Cursor: &api.Cursor{Seq: 7, Generation: "gen"}}
	_ = w.postImportTasks(ctx, cmd, internalWorker.PostImportClonesOnly)
	require.Equal(t, 1, ends)
}
