package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	incusAPI "github.com/lxc/incus/v7/shared/api"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/target"
	"github.com/FuturFusion/migration-manager/shared/api"
)

type cancelStopFixture struct {
	*watchdogFixture
	stop     func(context.Context) error
	stops    []string
	cleanups map[string]int
}

func newCancelStopFixture(t *testing.T) *cancelStopFixture {
	t.Helper()

	f := &cancelStopFixture{watchdogFixture: newWatchdogFixture(t), cleanups: map[string]int{}}
	t.Cleanup(func() { require.NoError(t, f.d.db.Close()) })

	members := map[string]uuid.UUID{"vm1": f.vm1, "vm2": f.vm2}
	owners := map[string]string{}
	for name, id := range members {
		f.setEntry(t, id, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, false)
		owners[name] = f.vm.owner
	}

	require.NotEqual(t, owners["vm1"], owners["vm2"])
	factory := target.NewTarget
	t.Cleanup(func() { target.NewTarget = factory })
	target.NewTarget = func(tgt api.Target) (target.Target, error) {
		it, err := factory(tgt)
		require.NoError(t, err)
		mock, ok := it.(*target.TargetMock)
		require.True(t, ok)

		get := mock.GetInstanceFunc
		mock.GetInstanceFunc = func(name string) (*incusAPI.Instance, string, error) {
			vm, etag, err := get(name)
			require.NoError(t, err)
			vm.Config["user.migration_owner"] = owners[name]
			return vm, etag, nil
		}

		mock.ExecCheckedFunc = func(ctx context.Context, name string, cmd []string) error {
			require.True(t, stopCommand(cmd), "unexpected command %q", cmd)
			deadline, ok := ctx.Deadline()
			require.True(t, ok)
			require.Equal(t, 2*time.Minute, time.Until(deadline))
			f.stops = append(f.stops, name)
			return f.stop(ctx)
		}

		mock.CleanupVMFunc = func(_ context.Context, name string, _ target.Owner, _ bool) error {
			require.Equal(t, api.MIGRATIONSTATUS_CANCELED, f.entry(t, members[name]).MigrationStatus)
			f.cleanups[name]++
			return nil
		}

		return mock, nil
	}

	return f
}

func waitForStopDeadline(ctx context.Context) error {
	<-ctx.Done()
	return ctx.Err()
}

func TestQueueCancelWaitsForWorkerStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newCancelStopFixture(t)
		before := f.entry(t, f.vm2)
		f.stop = func(ctx context.Context) error {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(45 * time.Second):
			}

			require.Equal(t, before, f.entry(t, f.vm2))
			return nil
		}

		start := time.Now()
		require.Equal(t, http.StatusOK, f.cancelMember(t, "1"))
		require.Equal(t, 45*time.Second, time.Since(start))
		require.Equal(t, []string{"vm2"}, f.stops)
		require.Equal(t, api.MIGRATIONSTATUS_CANCELED, f.entry(t, f.vm2).MigrationStatus)
		require.Equal(t, map[string]int{"vm2": 1}, f.cleanups)
		require.Zero(t, f.d.owners.Len())
	})
}

func TestQueueCancelStopDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newCancelStopFixture(t)
		before := f.entry(t, f.vm2)
		f.stop = waitForStopDeadline

		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/:cancel?cleanup=1", nil)
		req.SetPathValue("uuid", f.vm2.String())
		rec := httptest.NewRecorder()
		start := time.Now()
		require.NoError(t, queueCancel(f.d, req).Render(rec))
		require.Equal(t, 2*time.Minute, time.Since(start))
		require.Equal(t, http.StatusInternalServerError, rec.Code)
		require.Contains(t, rec.Body.String(), "Failed to stop the migration worker, the queue entry was not canceled: context deadline exceeded")
		require.Equal(t, []string{"vm2"}, f.stops)
		require.Equal(t, before, f.entry(t, f.vm2))
		require.Zero(t, f.vm.stops)
		require.Empty(t, f.cleanups)
		require.Zero(t, f.d.owners.Len())
	})
}

func (f *cancelStopFixture) reset(t *testing.T, ctx context.Context) *httptest.ResponseRecorder {
	t.Helper()

	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/:reset?force=1", nil)
	req.SetPathValue("name", "b1")
	rec := httptest.NewRecorder()
	require.NoError(t, batchResetPost(f.d, req).Render(rec))
	return rec
}

func (f *cancelStopFixture) requireResetFinished(t *testing.T) {
	t.Helper()

	require.Equal(t, map[string]int{"vm1": 1, "vm2": 1}, f.cleanups)
	entries, err := f.d.queue.GetAllByBatch(t.Context(), "b1")
	require.NoError(t, err)
	require.Empty(t, entries)
	b := currentBatch(t, f.d)
	require.False(t, b.ResetSince.Valid)
	require.Equal(t, api.BATCHSTATUS_DEFINED, b.Status)
	require.Zero(t, f.d.owners.Len())
}

func TestBatchResetStopBudgetPerMember(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newCancelStopFixture(t)
		requestCtx, cancel := context.WithCancel(t.Context())
		defer cancel()

		f.stop = func(ctx context.Context) error {
			if len(f.stops) == 2 {
				time.AfterFunc(10*time.Second, cancel)
			}

			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(70 * time.Second):
				return nil
			}
		}

		start := time.Now()
		rec := f.reset(t, requestCtx)
		require.ErrorIs(t, requestCtx.Err(), context.Canceled)
		require.Equal(t, http.StatusOK, rec.Code)
		require.Equal(t, 140*time.Second, time.Since(start))
		require.ElementsMatch(t, []string{"vm1", "vm2"}, f.stops)
		f.requireResetFinished(t)
	})
}

func TestBatchResetRetriesTimedOutStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newCancelStopFixture(t)
		f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_BACKGROUND, false)
		before := f.entry(t, f.vm1)
		f.stop = waitForStopDeadline

		start := time.Now()
		rec := f.reset(t, t.Context())
		require.Equal(t, 2*time.Minute, time.Since(start))
		require.Equal(t, http.StatusInternalServerError, rec.Code)
		require.Contains(t, rec.Body.String(), "Batch reset incomplete")
		require.Contains(t, rec.Body.String(), "context deadline exceeded")
		require.Equal(t, []string{"vm1"}, f.stops)
		require.True(t, currentBatch(t, f.d).ResetSince.Valid)
		require.Equal(t, before, f.entry(t, f.vm1))
		require.True(t, f.entry(t, f.vm2).ResetDone())
		require.Equal(t, map[string]int{"vm2": 1}, f.cleanups)
		require.Zero(t, f.d.owners.Len())

		f.stop = func(context.Context) error { return nil }

		require.Equal(t, http.StatusOK, f.reset(t, t.Context()).Code)
		require.Equal(t, []string{"vm1", "vm1"}, f.stops)
		f.requireResetFinished(t)
	})
}
