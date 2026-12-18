package worker

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migratekit/nbdkit"
	"github.com/FuturFusion/migration-manager/internal/migratekit/target"
	"github.com/FuturFusion/migration-manager/internal/server/response"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// A protected final pass without a COMPLETE cursor stops before the source is powered off, with the operator message.
func TestFinalPassWithoutCursorKeepsSourceOn(t *testing.T) {
	devincus := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		_, _ = rw.Write([]byte("gen"))
	}))
	t.Cleanup(devincus.Close)
	addr := strings.TrimPrefix(devincus.URL, "http://")
	incus := &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, _ string, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", addr)
	}}}

	const refused = "Final import stopped before a full copy of the disks (no valid cursor). A full copy while the source is powered off is not allowed. If the source was powered off, the migration manager tries to power it on again; check its power state before you retry. Fix the cause, or allow a full copy at finalize in the batch configuration."
	// The library step runs before the power-off; an empty library name fails it.
	const reachedLibrary = `Unknown disk library ""`
	tests := []struct {
		name        string
		forbid      bool
		disks       map[string]api.CursorDisk
		wantMessage string
	}{
		{"protected, no disk", true, nil, refused},
		{"protected, no COMPLETE disk", true, map[string]api.CursorDisk{"[ds] vm.vmdk": {State: api.CursorInvalid}}, refused},
		{"protected, a COMPLETE disk", true, map[string]api.CursorDisk{"[ds] vm.vmdk": {State: api.CursorComplete, ChangeID: "uuid/1"}}, reachedLibrary},
		{"not protected, no disk", false, nil, reachedLibrary},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			var updates []api.WorkerResponse
			server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
				var update api.WorkerResponse
				if strings.HasSuffix(r.URL.Path, "/:update") && json.NewDecoder(r.Body).Decode(&update) == nil {
					mu.Lock()
					updates = append(updates, update)
					mu.Unlock()
				}

				_ = response.EmptySyncResponse.Render(rw)
			}))
			t.Cleanup(server.Close)

			endpoint, err := url.Parse(server.URL)
			require.NoError(t, err)
			src := &source.SourceMock{PowerOffVMFunc: func(context.Context, uuid.UUID) error { return nil }}
			w := &Worker{endpoint: endpoint, uuid: uuid.NewString(), logFile: filepath.Join(t.TempDir(), "worker.log"), source: src, incusClient: incus}
			cmd := api.WorkerCommand{
				Command:        api.WORKERCOMMAND_FINALIZE_IMPORT,
				Cursor:         &api.Cursor{Seq: 1, Generation: "gen", Disks: tc.disks},
				ForbidFullCopy: tc.forbid,
			}

			_, err = w.importDisks(t.Context(), cmd)
			require.Error(t, err)
			require.Empty(t, src.PowerOffVMCalls())
			if tc.wantMessage == refused {
				var refusal *target.FinalFullCopyError
				require.ErrorAs(t, err, &refusal)
				require.Equal(t, target.FinalFullCopyError{Reason: target.ReasonNoCursor}, *refusal)
			}

			mu.Lock()
			defer mu.Unlock()
			require.Len(t, updates, 1)
			require.Equal(t, api.WORKERRESPONSE_FAILED, updates[0].Status)
			require.Equal(t, tc.wantMessage, updates[0].StatusMessage)
		})
	}
}

// A FAILED report of a refused full copy carries the operator message and every joined error; other errors stay as they are.
func TestOperatorError(t *testing.T) {
	other := errors.New("copy failed")
	require.Equal(t, other, operatorError(other))
	refusal := errors.Join(&target.FinalFullCopyError{Disk: "[ds] vm.vmdk", Reason: target.ReasonCBTReset}, errors.New("Failed to remove the migration snapshot"))
	const refused = "Final import stopped before a full copy of disk \"[ds] vm.vmdk\" (the change tracking (CBT) of the source disk was reset)"
	require.EqualError(t, operatorError(refusal), refused+". A full copy while the source is powered off is not allowed. If the source was powered off, the migration manager tries to power it on again; check its power state before you retry. Fix the cause, or allow a full copy at finalize in the batch configuration. Full error: "+refused+"; Failed to remove the migration snapshot")
}

// The copy of a protected pass runs with the full-copy mark; an unprotected pass runs without it.
func TestImportPassCarriesFullCopyMark(t *testing.T) {
	for _, forbid := range []bool{true, false} {
		seen := !forbid
		src := &source.SourceMock{
			DeleteVMSnapshotFunc: func(context.Context, uuid.UUID, string) error { return nil },
			ImportDisksFunc: func(ctx context.Context, _ uuid.UUID, _ nbdkit.DiskLibrary, _ []api.InstancePropertiesDisk, _ func(string, bool)) error {
				seen = target.FullCopyForbidden(ctx)
				return nil
			},
		}

		w := newGuardTestWorker(t, &recordingGuard{}, src)
		cmd := api.WorkerCommand{Command: api.WORKERCOMMAND_FINALIZE_IMPORT, ForbidFullCopy: forbid}
		require.NoError(t, w.importDisksHelper(t.Context(), cmd, uuid.New(), nbdkit.DiskLibrary{}))
		require.Equal(t, forbid, seen)
	}
}
