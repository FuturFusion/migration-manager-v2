package api

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	incusAPI "github.com/lxc/incus/v7/shared/api"
	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi/find"

	"github.com/FuturFusion/migration-manager/internal/db"
	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/server/response"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/internal/target"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// render runs handler on a request for path with the given path values and body, and returns the status code.
func render(t *testing.T, handler func(*Daemon, *http.Request) response.Response, d *Daemon, method string, path string, body string, values map[string]string) int {
	t.Helper()

	req := httptest.NewRequestWithContext(t.Context(), method, path, strings.NewReader(body))
	if body != "" {
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	}

	for key, value := range values {
		req.SetPathValue(key, value)
	}

	rec := httptest.NewRecorder()
	require.NoError(t, handler(d, req).Render(rec))
	return rec.Code
}

// acquire gives id to an operation of the given kind for the rest of the test, or until the returned release runs.
func (f *watchdogFixture) acquire(t *testing.T, kind migration.OwnerKind, ids ...uuid.UUID) func() {
	t.Helper()

	owners, err := f.d.queue.AcquireEntries(t.Context(), kind, ids...)
	require.NoError(t, err)
	released := false
	release := func() {
		if !released {
			released = true
			f.d.queue.ReleaseEntries(owners)
		}
	}

	t.Cleanup(release)
	return release
}

// A poll of an owned entry gets IDLE: no dispatch, no execution, no status write and no final power check. Its contact
// counts, but it shows no heartbeat. After the release the same poll gets its command.
func TestOwnedEntryPollGetsIdle(t *testing.T) {
	f := newWatchdogFixture(t)
	close(f.d.migrationCh)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_FINAL_IMPORT, migration.IMPORTSTAGE_FINAL, false)
	contact := f.silent(t, f.vm2, time.Minute, false)
	release := f.acquire(t, migration.OwnerCancel, f.vm2)

	code, cmd := f.postCommand(t, f.vm2)
	require.Equal(t, http.StatusOK, code)
	require.Equal(t, api.WORKERCOMMAND_IDLE, cmd.Command)
	require.Empty(t, cmd.ExecutionID)
	require.Nil(t, cmd.Cursor)
	f.checkDispatches(t, f.vm2, 0, false)
	require.Zero(t, f.sourceConnects)
	require.Equal(t, api.MIGRATIONSTATUS_FINAL_IMPORT, f.entry(t, f.vm2).MigrationStatus)
	require.True(t, f.d.queueHandler.LastWorkerUpdate(f.vm2).After(contact))
	require.False(t, f.d.queueHandler.HeartbeatSeen(f.vm2))

	release()
	code, cmd = f.postCommand(t, f.vm2)
	require.Equal(t, http.StatusOK, code)
	require.Equal(t, api.WORKERCOMMAND_FINALIZE_IMPORT, cmd.Command)
	require.NotEmpty(t, cmd.ExecutionID)
	f.checkDispatches(t, f.vm2, 1, false)
}

// A cancel owns its entry from the stop of the worker to the end of its target cleanup: no other operation changes or
// removes the entry meanwhile, and the cancel releases it at the end.
func TestCancelOwnsItsEntryUntilItEnds(t *testing.T) {
	f := newWatchdogFixture(t)
	ctx := t.Context()
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, false)

	// During the worker stop, before the cancel commits.
	var stopChecked bool
	f.vm.onStop = func() {
		stopChecked = true
		require.ErrorIs(t, f.d.owners.Busy(f.vm2), migration.ErrEntryBusy)
		require.ErrorIs(t, f.d.instance.UpdateOverride(ctx, f.vm2, api.InstanceOverride{}), migration.ErrEntryBusy)
		_, err := f.d.queue.AcquireEntries(ctx, migration.OwnerReset, f.vm1, f.vm2)
		require.ErrorIs(t, err, migration.ErrEntryBusy)
		require.NoError(t, f.d.owners.Busy(f.vm1), "a refused acquisition owns nothing")

		// The entry still copies, but the owner decides first: the refusal is the retryable 503, not a 400.
		require.Equal(t, http.StatusServiceUnavailable, render(t, queueDelete, f.d, http.MethodDelete, "/1.0/queue/"+f.vm2.String(), "", map[string]string{"uuid": f.vm2.String()}))
		require.ErrorIs(t, f.d.instance.DeleteByUUID(ctx, f.vm2), migration.ErrEntryBusy)
	}

	// During the target cleanup, after the cancel committed.
	var cleanupChecked bool
	fixtureTarget := target.NewTarget
	t.Cleanup(func() { target.NewTarget = fixtureTarget })
	target.NewTarget = func(tgt api.Target) (target.Target, error) {
		it, err := fixtureTarget(tgt)
		if err != nil {
			return nil, err
		}

		mock, ok := it.(*target.TargetMock)
		require.True(t, ok)
		cleanup := mock.CleanupVMFunc
		mock.CleanupVMFunc = func(ctx context.Context, name string, owner target.Owner, requireWorkerVolume bool) error {
			cleanupChecked = true
			require.Equal(t, api.MIGRATIONSTATUS_CANCELED, f.entry(t, f.vm2).MigrationStatus)
			require.Equal(t, http.StatusServiceUnavailable, render(t, queueDelete, f.d, http.MethodDelete, "/1.0/queue/"+f.vm2.String(), "", map[string]string{"uuid": f.vm2.String()}))
			require.ErrorIs(t, f.d.instance.DeleteByUUID(ctx, f.vm2), migration.ErrEntryBusy)
			require.ErrorIs(t, f.d.instance.UpdateOverride(ctx, f.vm2, api.InstanceOverride{}), migration.ErrEntryBusy)
			_, err := f.d.queue.PrepareRetry(ctx, f.vm2, f.d.network)
			require.ErrorIs(t, err, migration.ErrEntryBusy)
			return cleanup(ctx, name, owner, requireWorkerVolume)
		}

		return mock, nil
	}

	code := render(t, queueCancel, f.d, http.MethodPost, "/1.0/queue/"+f.vm2.String()+"/:cancel", "cleanup=1", map[string]string{"uuid": f.vm2.String()})
	require.Equal(t, http.StatusOK, code)
	require.True(t, stopChecked, "the cancel did not stop the worker")
	require.True(t, cleanupChecked, "the cancel did not clean up the target")
	require.Zero(t, f.d.owners.Len())
	require.Equal(t, api.MIGRATIONSTATUS_CANCELED, f.entry(t, f.vm2).MigrationStatus)

	// The released entry can be removed.
	require.Equal(t, http.StatusOK, render(t, queueDelete, f.d, http.MethodDelete, "/1.0/queue/"+f.vm2.String(), "", map[string]string{"uuid": f.vm2.String()}))
}

// While another operation owns an entry, every operation that would change or remove it is refused with 503, and it
// changes nothing. The refusals end with the release.
func TestOwnedEntryRefusesOtherOperations(t *testing.T) {
	f := newWatchdogFixture(t)
	ctx := t.Context()
	f.setEntry(t, f.vm1, api.MIGRATIONSTATUS_CANCELED, migration.IMPORTSTAGE_BACKGROUND, false)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_CONFLICT, migration.IMPORTSTAGE_BACKGROUND, false)
	release := f.acquire(t, migration.OwnerFinalize, f.vm2)

	vm2 := map[string]string{"uuid": f.vm2.String()}
	b1 := map[string]string{"name": "b1"}
	require.Equal(t, http.StatusServiceUnavailable, render(t, queueResolve, f.d, http.MethodPost, "/1.0/queue/"+f.vm2.String()+"/:resolve", "", vm2))
	require.Equal(t, http.StatusServiceUnavailable, render(t, queueCancel, f.d, http.MethodPost, "/1.0/queue/"+f.vm2.String()+"/:cancel", "cleanup=1", vm2))
	require.Equal(t, http.StatusServiceUnavailable, render(t, queueDelete, f.d, http.MethodDelete, "/1.0/queue/"+f.vm2.String(), "", vm2))
	require.Equal(t, http.StatusServiceUnavailable, render(t, batchResetPost, f.d, http.MethodPost, "/1.0/batches/b1/:reset", "force=1", b1))
	require.ErrorIs(t, f.d.instance.UpdateOverride(ctx, f.vm2, api.InstanceOverride{}), migration.ErrEntryBusy)
	require.ErrorIs(t, f.d.instance.DeleteByUUID(ctx, f.vm2), migration.ErrEntryBusy)

	// The stopped batch has no active entry: only the owner refuses its delete.
	_, err := f.d.batch.UpdateStatusByName(ctx, "b1", api.BATCHSTATUS_STOPPED, "")
	require.NoError(t, err)
	require.Equal(t, http.StatusServiceUnavailable, render(t, batchDelete, f.d, http.MethodDelete, "/1.0/batches/b1", "", b1))

	// Nothing changed: no worker stop, no target or source call, both entries and the batch are there.
	require.Empty(t, f.vm.execs)
	require.Zero(t, f.targetConnects)
	require.Zero(t, f.sourceConnects)
	require.Equal(t, api.MIGRATIONSTATUS_CONFLICT, f.entry(t, f.vm2).MigrationStatus)
	require.Equal(t, api.MIGRATIONSTATUS_CANCELED, f.entry(t, f.vm1).MigrationStatus)
	require.Equal(t, 1, f.d.owners.Len())

	release()
	require.Equal(t, http.StatusOK, render(t, queueResolve, f.d, http.MethodPost, "/1.0/queue/"+f.vm2.String()+"/:resolve", "", vm2))
	require.Equal(t, api.MIGRATIONSTATUS_WAITING, f.entry(t, f.vm2).MigrationStatus)
}

// A batch with an entry in a migration phase is not deleted: its queue rows would go with it while its worker runs
// (#235). The refusal names the way out.
func TestBatchDeleteRefusesAnActiveEntry(t *testing.T) {
	f := newWatchdogFixture(t)
	ctx := t.Context()
	f.setEntry(t, f.vm1, api.MIGRATIONSTATUS_CANCELED, migration.IMPORTSTAGE_BACKGROUND, false)
	_, err := f.d.batch.UpdateStatusByName(ctx, "b1", api.BATCHSTATUS_STOPPED, "")
	require.NoError(t, err)

	for _, status := range []api.MigrationStatusType{api.MIGRATIONSTATUS_BACKGROUND_IMPORT, api.MIGRATIONSTATUS_FINAL_IMPORT, api.MIGRATIONSTATUS_WORKER_DONE, api.MIGRATIONSTATUS_IDLE} {
		f.setEntry(t, f.vm2, status, migration.IMPORTSTAGE_BACKGROUND, false)
		req := httptest.NewRequestWithContext(ctx, http.MethodDelete, "/1.0/batches/b1", nil)
		req.SetPathValue("name", "b1")
		rec := httptest.NewRecorder()
		require.NoError(t, batchDelete(f.d, req).Render(rec))
		require.Equal(t, http.StatusBadRequest, rec.Code, status)
		require.Contains(t, rec.Body.String(), "cancel its active entries first", status)
		require.Equal(t, status, f.entry(t, f.vm2).MigrationStatus)
	}

	// With no active entry the delete goes ahead.
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_CANCELED, migration.IMPORTSTAGE_BACKGROUND, false)
	require.Equal(t, http.StatusOK, render(t, batchDelete, f.d, http.MethodDelete, "/1.0/batches/b1", "", map[string]string{"name": "b1"}))
	_, err = f.d.queue.GetByInstanceUUID(ctx, f.vm2)
	require.ErrorIs(t, err, migration.ErrNotFound)
}

// Both watchdog writers leave an owned entry to its owner, before any remote step; a later pass acts.
func TestWatchdogLeavesAnOwnedEntry(t *testing.T) {
	t.Run("silent worker", func(t *testing.T) {
		f := newWatchdogFixture(t)
		f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, false)
		f.silent(t, f.vm2, 24*time.Hour, false)
		release := f.acquire(t, migration.OwnerCancel, f.vm2)

		f.pass(t)
		require.Empty(t, f.vm.execs)
		require.Zero(t, f.vm.stops)
		require.Zero(t, f.targetConnects)
		require.False(t, f.entry(t, f.vm2).WorkerRecoverySince.Valid)

		release()
		f.pass(t)
		require.True(t, len(f.vm.execs) > 0 || f.vm.stops > 0, "the watchdog did not act after the release")
	})

	t.Run("claimed recovery", func(t *testing.T) {
		f := newWatchdogFixture(t)
		f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, false)
		q := f.entry(t, f.vm2)
		q.WorkerRecoverySince = sql.NullTime{Time: time.Now().UTC(), Valid: true}
		q.MigrationStatusMessage = "Stopping the migration worker: test"
		require.NoError(t, f.d.queue.Update(t.Context(), q))
		release := f.acquire(t, migration.OwnerCancel, f.vm2)

		f.pass(t)
		require.Empty(t, f.vm.execs)
		require.Zero(t, f.vm.stops)
		require.Zero(t, f.targetConnects)
		require.True(t, f.entry(t, f.vm2).WorkerRecoveryClaimed())

		release()
		f.pass(t)
		require.Equal(t, api.MIGRATIONSTATUS_ERROR, f.entry(t, f.vm2).MigrationStatus)
	})
}

// The finalizer owns each entry that it checks until its pass ends, and it leaves an entry that another operation owns.
func TestFinalizerOwnsItsEntriesAndLeavesOwnedOnes(t *testing.T) {
	f := newWatchdogFixture(t)
	f.setEntry(t, f.vm1, api.MIGRATIONSTATUS_WORKER_DONE, migration.IMPORTSTAGE_COMPLETE, true)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_WORKER_DONE, migration.IMPORTSTAGE_COMPLETE, true)
	release := f.acquire(t, migration.OwnerCancel, f.vm2)

	errStop := errors.New("stop after the final read")
	var checked [][]string
	source.NewVMSource = func(api.Source) (source.Source, error) {
		return &source.SourceMock{
			TimeoutFunc:    func() time.Duration { return time.Second },
			ConnectFunc:    func(ctx context.Context) error { return nil },
			DisconnectFunc: func(ctx context.Context) error { return nil },
			GetAllVMsFunc: func(ctx context.Context, ids ...string) (migration.Instances, migration.Networks, migration.Warnings, error) {
				checked = append(checked, slices.Sorted(slices.Values(ids)))
				require.ErrorIs(t, f.d.owners.Busy(f.vm1), migration.ErrEntryBusy, "the finalizer does not own the entry that it checks")
				return nil, nil, nil, errStop
			},
		}, nil
	}

	require.ErrorIs(t, f.d.finalizeCompleteInstances(t.Context()), errStop)
	require.Equal(t, [][]string{{"VirtualMachine:vm-1"}}, checked)
	require.NoError(t, f.d.owners.Busy(f.vm1), "the finalizer did not release its entry")
	require.Equal(t, 1, f.d.owners.Len())

	release()
	checked = nil
	require.ErrorIs(t, f.d.finalizeCompleteInstances(t.Context()), errStop)
	require.Equal(t, [][]string{{"VirtualMachine:vm-1", "VirtualMachine:vm-2"}}, checked)
	require.Zero(t, f.d.owners.Len())
}

// The admission leaves an entry that another operation owns as it is: no creation and no wait message. It owns each
// entry that it admits (the admit helper checks it).
func TestAdmitCreationsLeavesAnOwnedEntry(t *testing.T) {
	f := newAdmissionFixture(t, "")
	f.source(t, "src", admissionDefaultSource)
	f.batch(t, "b", time.Time{})
	f.batch(t, "far", time.Now().UTC().Add(migration.FinalOnlyCreateLead+time.Hour))
	owned := f.vm(t, "owned", "src", "b", true)
	ownedFar := f.vm(t, "owned-far", "src", "far", false)
	free := f.vm(t, "free", "src", "b", true)
	owners, err := f.d.queue.AcquireEntries(t.Context(), migration.OwnerCancel, owned, ownedFar)
	require.NoError(t, err)
	defer f.d.queue.ReleaseEntries(owners)

	state, err := f.admit(t)
	require.NoError(t, err)
	f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, owned, ownedFar)
	f.requireStatus(t, api.MIGRATIONSTATUS_CREATING, free)
	require.Equal(t, "queued", f.entry(t, owned).MigrationStatusMessage)
	require.Equal(t, "queued", f.entry(t, ownedFar).MigrationStatusMessage)
	require.NotContains(t, state["b"].Instances, owned)
	require.Contains(t, state["b"].Instances, free)
}

// A reset owns every entry of its batch until its cleanups end, and releases them; a member that another operation
// owns refuses the whole reset before any write.
func TestResetOwnsEveryEntryUntilItEnds(t *testing.T) {
	f := newWatchdogFixture(t)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, false)

	// Remote work runs with all owners but without either lock or the database.
	var cleanups int
	fixtureTarget := target.NewTarget
	t.Cleanup(func() { target.NewTarget = fixtureTarget })
	target.NewTarget = func(tgt api.Target) (target.Target, error) {
		it, err := fixtureTarget(tgt)
		if err != nil {
			return nil, err
		}

		mock, ok := it.(*target.TargetMock)
		require.True(t, ok)
		cleanup := mock.CleanupVMFunc
		mock.CleanupVMFunc = func(ctx context.Context, name string, owner target.Owner, requireWorkerVolume bool) error {
			cleanups++
			require.True(t, workerLock.TryLock())
			workerLock.Unlock()
			require.True(t, requireWorkerVolume)
			require.True(t, currentBatch(t, f.d).ResetSince.Valid)
			require.ErrorIs(t, f.d.queue.EntryBusy(f.vm2), migration.ErrEntryBusy)
			require.ErrorIs(t, f.d.owners.Busy(f.vm1), migration.ErrEntryBusy)
			require.ErrorIs(t, f.d.owners.Busy(f.vm2), migration.ErrEntryBusy)
			require.Equal(t, 2, f.d.owners.Len())
			return cleanup(ctx, name, owner, requireWorkerVolume)
		}

		return mock, nil
	}

	b1 := map[string]string{"name": "b1"}
	release := f.acquire(t, migration.OwnerCancel, f.vm1)
	require.Equal(t, http.StatusServiceUnavailable, render(t, batchResetPost, f.d, http.MethodPost, "/1.0/batches/b1/:reset", "force=0", b1))
	require.Zero(t, cleanups)
	require.Equal(t, 1, f.d.owners.Len())
	require.Equal(t, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, f.entry(t, f.vm2).MigrationStatus)

	release()
	require.Equal(t, http.StatusOK, render(t, batchResetPost, f.d, http.MethodPost, "/1.0/batches/b1/:reset", "force=0", b1))
	require.Len(t, f.vm.execs, 1)
	require.True(t, stopCommand(f.vm.execs[0]))
	require.Equal(t, 2, cleanups)
	require.Zero(t, f.d.owners.Len())
}

// A worker report is contact only when it commits: a refused report publishes nothing.
func TestWorkerUpdatePublishesContactAfterItsCommit(t *testing.T) {
	f := newWatchdogFixture(t)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, false)
	execution := f.dispatch(t, f.vm2)
	contact := f.silent(t, f.vm2, time.Minute, false)

	// A report of another execution is refused.
	_, err := f.d.queue.ProcessWorkerUpdate(t.Context(), f.vm2, api.WorkerResponse{Status: api.WORKERRESPONSE_HEARTBEAT, Command: api.WORKERCOMMAND_IMPORT_DISKS, ExecutionID: "other"})
	require.Error(t, err)
	require.Equal(t, contact, f.d.queueHandler.LastWorkerUpdate(f.vm2))
	require.False(t, f.d.queueHandler.HeartbeatSeen(f.vm2))

	// An accepted heartbeat is contact and shows a worker that sends heartbeats.
	_, err = f.d.queue.ProcessWorkerUpdate(t.Context(), f.vm2, api.WorkerResponse{Status: api.WORKERRESPONSE_HEARTBEAT, Command: api.WORKERCOMMAND_IMPORT_DISKS, ExecutionID: execution})
	require.NoError(t, err)
	require.True(t, f.d.queueHandler.LastWorkerUpdate(f.vm2).After(contact))
	require.True(t, f.d.queueHandler.HeartbeatSeen(f.vm2))
}

// A cancel whose worker stop fails changes nothing and releases its entry: the worker watchdog handles the entry in its
// next pass.
func TestFailedCancelThenWatchdogPass(t *testing.T) {
	f := newWatchdogFixture(t)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, false)
	before := *f.entry(t, f.vm2)

	f.vm.execErr = errors.New("exec failed")
	code := render(t, queueCancel, f.d, http.MethodPost, "/1.0/queue/"+f.vm2.String()+"/:cancel", "cleanup=0", map[string]string{"uuid": f.vm2.String()})
	require.Equal(t, http.StatusInternalServerError, code)
	require.True(t, slices.ContainsFunc(f.vm.execs, stopCommand), "the cancel did not try to stop the worker")
	require.Equal(t, before, *f.entry(t, f.vm2))
	require.Zero(t, f.d.owners.Len(), "the failed cancel kept its entry")

	// The worker stays silent: the next pass of the watchdog stops it and ends the migration.
	f.vm.execErr = nil
	f.vm.execs = nil
	f.silent(t, f.vm2, 16*time.Minute, true)
	f.pass(t)
	require.True(t, slices.ContainsFunc(f.vm.execs, stopCommand), "the watchdog skipped the entry after the failed cancel")
	require.Equal(t, api.MIGRATIONSTATUS_ERROR, f.entry(t, f.vm2).MigrationStatus)
	require.Zero(t, f.d.owners.Len())
}

// The refusal of a poll during an authorized conversion stays a refusal for an owned entry: the owner does not turn it
// into IDLE, and the refused poll is no contact.
func TestOwnedEntryPollKeepsThePostImportRefusal(t *testing.T) {
	f := newWatchdogFixture(t)
	close(f.d.migrationCh)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_POST_IMPORT, migration.IMPORTSTAGE_COMPLETE, false)
	q := f.entry(t, f.vm2)
	q.LastWorkerStatus = api.WORKERRESPONSE_RUNNING
	require.NoError(t, f.d.queue.Update(t.Context(), q))
	f.d.queueHandler.RemoveFromCache(f.vm2)
	before := *f.entry(t, f.vm2)

	release := f.acquire(t, migration.OwnerCancel, f.vm2)
	code, cmd := f.postCommand(t, f.vm2)
	require.Equal(t, http.StatusBadRequest, code)
	require.Empty(t, cmd.ExecutionID)
	require.True(t, f.d.queueHandler.LastWorkerUpdate(f.vm2).IsZero(), "a refused poll is no contact")
	require.Equal(t, before, *f.entry(t, f.vm2))

	// The refusal does not come from the owner: it is the same without one.
	release()
	code, _ = f.postCommand(t, f.vm2)
	require.Equal(t, http.StatusBadRequest, code)
	require.True(t, f.d.queueHandler.LastWorkerUpdate(f.vm2).IsZero())
}

// A cancel and a batch reset take no entry and no worker lock before their request body is complete: a slow client must
// not hold an entry or stop the workers.
func TestCancelAndResetTakeNothingBeforeTheBody(t *testing.T) {
	tests := []struct {
		name    string
		handler func(*Daemon, *http.Request) response.Response
		path    string
		key     string
		value   func(f *watchdogFixture) string
		body    string
	}{
		{name: "cancel", handler: queueCancel, path: "/1.0/queue/entry/:cancel", key: "uuid", value: func(f *watchdogFixture) string { return f.vm1.String() }, body: "cleanup=0"},
		{name: "reset", handler: batchResetPost, path: "/1.0/batches/b1/:reset", key: "name", value: func(*watchdogFixture) string { return "b1" }, body: "force=1"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newWatchdogFixture(t)
			f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, false)
			reader, writer := io.Pipe()
			req := httptest.NewRequestWithContext(context.WithoutCancel(t.Context()), http.MethodPost, tc.path, reader)
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			req.SetPathValue(tc.key, tc.value(f))

			done := make(chan int, 1)
			go func() {
				defer func() { _ = reader.Close() }()
				rec := httptest.NewRecorder()
				_ = tc.handler(f.d, req).Render(rec)
				done <- rec.Code
			}()

			// The write of the first byte returns when the handler has read it: the handler is in its body read now.
			defer func() { _ = writer.Close() }()
			_, err := writer.Write([]byte(tc.body[:1]))
			require.NoError(t, err)
			require.True(t, workerLock.TryLock(), "the handler holds the worker lock while it reads the request")
			workerLock.Unlock()
			require.Zero(t, f.d.owners.Len(), "the handler owns an entry while it reads the request")

			_, err = writer.Write([]byte(tc.body[1:]))
			require.NoError(t, err)
			require.NoError(t, writer.Close())
			select {
			case code := <-done:
				require.Equal(t, http.StatusOK, code)
			case <-time.After(10 * time.Second):
				t.Fatal("the handler did not end")
			}

			require.Zero(t, f.d.owners.Len())
		})
	}
}

// A stopped batch can start again for its unfinished entries alone. While an operation owns one of its entries, the start
// is refused and changes nothing; it works after the release.
func TestBatchStartRefusesAnOwnedEntryOfTheBatch(t *testing.T) {
	f := newWatchdogFixture(t)
	ctx := t.Context()
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_WORKER_DONE, migration.IMPORTSTAGE_COMPLETE, false)
	_, err := f.d.batch.UpdateStatusByName(ctx, "b1", api.BATCHSTATUS_STOPPED, "")
	require.NoError(t, err)
	release := f.acquire(t, migration.OwnerFinalize, f.vm2)

	_, err = f.d.batch.StartBatchByName(ctx, "b1", f.d.window, f.d.network, f.d.queue)
	require.ErrorIs(t, err, migration.ErrEntryBusy)
	batch, err := f.d.batch.GetByName(ctx, "b1")
	require.NoError(t, err)
	require.Equal(t, api.BATCHSTATUS_STOPPED, batch.Status)

	release()
	_, err = f.d.batch.StartBatchByName(ctx, "b1", f.d.window, f.d.network, f.d.queue)
	require.NoError(t, err)
	batch, err = f.d.batch.GetByName(ctx, "b1")
	require.NoError(t, err)
	require.Equal(t, api.BATCHSTATUS_RUNNING, batch.Status)
}

// The reassessment leaves an entry that another operation owns as it is: one owned before the pass is not read, and one
// that gets an owner during the source call is not written. The free entry is unblocked.
func TestReassessmentLeavesAnOwnedEntry(t *testing.T) {
	f := newSplitFixture(t)
	free := f.instance(t, "vm1", "src")
	ownedBefore := f.instance(t, "vm2", "src")
	ownedDuring := f.instance(t, "vm3", "src")
	for _, inst := range []migration.Instance{free, ownedBefore, ownedDuring} {
		inst.Properties.Disks[0].BackgroundImportVerified = false
		require.NoError(t, f.d.instance.Update(t.Context(), &inst, true))
	}

	// The batch b1 of the queue entries, created here: the fixture's batch helper keeps its existing calls.
	_, err := f.d.batch.Create(t.Context(), migration.Batch{
		Name:              "b1",
		Defaults:          api.BatchDefaults{Placement: api.BatchPlacement{Target: "default", TargetProject: "default", StoragePool: "default"}},
		Status:            api.BATCHSTATUS_DEFINED,
		IncludeExpression: "true",
		Config:            api.BatchConfig{BackgroundSyncInterval: api.AsDuration(10 * time.Minute), FinalBackgroundSyncLimit: api.AsDuration(10 * time.Minute)},
	})
	require.NoError(t, err)
	_, err = f.d.batch.UpdateStatusByName(t.Context(), "b1", api.BATCHSTATUS_RUNNING, string(api.BATCHSTATUS_RUNNING))
	require.NoError(t, err)

	for _, inst := range []migration.Instance{free, ownedBefore, ownedDuring} {
		f.queue(t, inst, api.MIGRATIONSTATUS_BLOCKED, "blocked before")
	}

	before, err := f.d.queue.AcquireEntries(t.Context(), migration.OwnerCancel, ownedBefore.UUID)
	require.NoError(t, err)
	defer f.d.queue.ReleaseEntries(before)

	var during []*migration.Owner
	defer func() { f.d.queue.ReleaseEntries(during) }()

	var verified []uuid.UUID
	orig := source.NewVMSource
	t.Cleanup(func() { source.NewVMSource = orig })
	source.NewVMSource = func(s api.Source) (source.Source, error) {
		return &source.SourceMock{
			TimeoutFunc: func() time.Duration { return time.Minute },
			ConnectFunc: func(ctx context.Context) error { return nil },
			VerifyBackgroundImportFunc: func(ctx context.Context, instances migration.Instances) (migration.Instances, error) {
				for _, inst := range instances {
					verified = append(verified, inst.UUID)
				}

				var err error
				during, err = f.d.queue.AcquireEntries(ctx, migration.OwnerCancel, ownedDuring.UUID)
				require.NoError(t, err)
				return instances, nil
			},
			DisconnectFunc: func(context.Context) error { return nil },
		}, nil
	}

	ready, err := f.d.reassessBlockedInstances(t.Context(), new([]loginKey))
	require.NoError(t, err)
	require.NotContains(t, verified, ownedBefore.UUID, "the reassessment read an owned entry")
	require.Contains(t, verified, ownedDuring.UUID, "the entry that gets an owner during the source call was not read")
	require.Contains(t, ready.Queue(), free.UUID)
	require.NotContains(t, ready.Queue(), ownedBefore.UUID)
	require.NotContains(t, ready.Queue(), ownedDuring.UUID)

	require.Equal(t, api.MIGRATIONSTATUS_WAITING, f.entry(t, free.UUID).MigrationStatus)
	for _, id := range []uuid.UUID{ownedBefore.UUID, ownedDuring.UUID} {
		q := f.entry(t, id)
		require.Equal(t, api.MIGRATIONSTATUS_BLOCKED, q.MigrationStatus)
		require.Equal(t, "blocked before", q.MigrationStatusMessage)
		stored, err := f.d.instance.GetByUUID(t.Context(), id)
		require.NoError(t, err)
		require.False(t, stored.Properties.Disks[0].BackgroundImportVerified)
	}
}

// blockedCancel starts the cancel of the copying entry of id and returns when the cancel waits in the stop of its
// worker. The returned function lets the stop end and returns the status code of the cancel, or 0 when the cancel did
// not end.
func (f *watchdogFixture) blockedCancel(t *testing.T, id uuid.UUID) func() int {
	t.Helper()

	entered := make(chan struct{})
	release := make(chan struct{})
	f.vm.onStop = func() {
		close(entered)
		<-release
	}

	req := httptest.NewRequestWithContext(context.WithoutCancel(t.Context()), http.MethodPost, "/1.0/queue/"+id.String()+"/:cancel", strings.NewReader("cleanup=0"))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.SetPathValue("uuid", id.String())
	done := make(chan int, 1)
	go func() {
		rec := httptest.NewRecorder()
		_ = queueCancel(f.d, req).Render(rec)
		done <- rec.Code
	}()

	released := false
	finish := func() int {
		if !released {
			released = true
			close(release)
		}

		select {
		case code := <-done:
			done <- code
			return code
		case <-time.After(10 * time.Second):
			return 0
		}
	}

	t.Cleanup(func() { _ = finish() })
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the cancel did not reach the stop of its worker")
	}

	return finish
}

// A batch delete and a batch reset do not run while a cancel owns an entry of the batch: each waits for the cancel or
// is refused with 503, and it changes nothing meanwhile. Each works when the cancel is done.
func TestBatchDeleteAndResetDoNotRunDuringACancel(t *testing.T) {
	tests := []struct {
		name    string
		handler func(*Daemon, *http.Request) response.Response
		method  string
		batch   string
		path    string
		body    string
		entry   func(f *watchdogFixture) uuid.UUID

		// deleted is set when the operation removes the batch; else it returns the batch to DEFINED.
		deleted bool
	}{
		{name: "delete", handler: batchDelete, method: http.MethodDelete, batch: "b2", path: "/1.0/batches/b2", entry: func(f *watchdogFixture) uuid.UUID { return f.vm3 }, deleted: true},
		{name: "reset", handler: batchResetPost, method: http.MethodPost, batch: "b1", path: "/1.0/batches/b1/:reset", body: "force=1", entry: func(f *watchdogFixture) uuid.UUID { return f.vm2 }},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newWatchdogFixture(t)
			ctx := t.Context()
			id := tc.entry(f)
			f.setEntry(t, id, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, false)
			before := *f.entry(t, id)
			batchBefore, err := f.d.batch.GetByName(ctx, tc.batch)
			require.NoError(t, err)

			finish := f.blockedCancel(t, id)
			busy := f.d.owners.Busy(id)
			require.ErrorIs(t, busy, migration.ErrEntryBusy)
			require.ErrorContains(t, busy, string(migration.OwnerCancel))

			// The competing operation starts while the cancel stops its worker.
			req := httptest.NewRequestWithContext(context.WithoutCancel(ctx), tc.method, tc.path, strings.NewReader(tc.body))
			if tc.body != "" {
				req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			}

			req.SetPathValue("name", tc.batch)
			done := make(chan int, 1)
			go func() {
				rec := httptest.NewRecorder()
				_ = tc.handler(f.d, req).Render(rec)
				done <- rec.Code
			}()

			// It waits or it is refused. In both cases the entry and the batch stay as they are.
			var code int
			select {
			case code = <-done:
				require.Equal(t, http.StatusServiceUnavailable, code)
			case <-time.After(200 * time.Millisecond):
			}

			require.Equal(t, before, *f.entry(t, id))
			batchNow, err := f.d.batch.GetByName(ctx, tc.batch)
			require.NoError(t, err)
			require.Equal(t, batchBefore.Status, batchNow.Status)

			require.Equal(t, http.StatusOK, finish())
			if code == 0 {
				select {
				case code = <-done:
				case <-time.After(10 * time.Second):
					t.Fatal("the competing operation did not end")
				}
			}

			// An operation that was refused meanwhile works now.
			if code == http.StatusServiceUnavailable {
				code = render(t, tc.handler, f.d, tc.method, tc.path, tc.body, map[string]string{"name": tc.batch})
			}

			require.Equal(t, http.StatusOK, code)
			batchAfter, err := f.d.batch.GetByName(ctx, tc.batch)
			if tc.deleted {
				require.ErrorIs(t, err, migration.ErrNotFound)
			} else {
				require.NoError(t, err)
				require.Equal(t, api.BATCHSTATUS_DEFINED, batchAfter.Status)
			}

			entries, err := f.d.queue.GetAllByBatch(ctx, tc.batch)
			require.NoError(t, err)
			require.Empty(t, entries)
			require.Zero(t, f.d.owners.Len())
		})
	}
}

// A started source VM makes the deadline reset final: a worker report that arrives after the power-on does not stop the
// reset, so the worker is stopped, the entry is rewound and the final import runs again in the next window.
func TestDeadlineResetGoesOnAfterThePowerOn(t *testing.T) {
	f := newWatchdogFixture(t)
	f.expiredFinalImport(t, true)
	d, id, ctx := f.d, f.vm2, t.Context()

	var reportErr error
	fixtureSource := source.NewVMSource
	t.Cleanup(func() { source.NewVMSource = fixtureSource })
	source.NewVMSource = func(s api.Source) (source.Source, error) {
		is, err := fixtureSource(s)
		if err != nil {
			return nil, err
		}

		mock, ok := is.(*source.SourceMock)
		require.True(t, ok)
		powerOn := mock.PowerOnVMFunc
		mock.PowerOnVMFunc = func(ctx context.Context, instUUID uuid.UUID) error {
			err := powerOn(ctx, instUUID)

			// The worker finishes its final import right after the power-on.
			_, reportErr = d.queue.ProcessWorkerUpdate(ctx, id, api.WorkerResponse{Command: api.WORKERCOMMAND_FINALIZE_IMPORT, Status: api.WORKERRESPONSE_SUCCESS})
			return err
		}

		return mock, nil
	}

	require.NoError(t, d.finalizeCompleteInstances(ctx))
	require.NoError(t, reportErr)
	require.Equal(t, 1, f.powerOns)
	require.True(t, slices.ContainsFunc(f.vm.execs, stopCommand), "the reset stopped after the power-on")
	q := f.entry(t, id)
	require.Equal(t, api.MIGRATIONSTATUS_IDLE, q.MigrationStatus)
	require.Equal(t, migration.IMPORTSTAGE_FINAL, q.ImportStage)
	require.False(t, q.MigrationWindowName.Valid)
	require.Zero(t, d.owners.Len())
}

// Before its first irreversible step the deadline reset checks again that it owns the entry and that the window still
// ended; a failed check stops it before that step.
func TestDeadlineResetChecksBeforeEachStep(t *testing.T) {
	tests := []struct {
		name    string
		status  api.MigrationStatusType
		running bool

		// loseOwner releases the owner when the reset connects to the source; extend moves the window end into the future
		// when the reset reads the target VM.
		loseOwner bool
		extend    bool
	}{
		{name: "owner lost before the power-on", status: api.MIGRATIONSTATUS_FINAL_IMPORT, running: true, loseOwner: true},
		{name: "window extended before the worker stop", status: api.MIGRATIONSTATUS_FINAL_IMPORT, extend: true},
		{name: "window extended before the target cleanup", status: api.MIGRATIONSTATUS_POST_IMPORT, extend: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newWatchdogFixture(t)
			d, id, ctx := f.d, f.vm2, t.Context()
			q := f.expiredFinalImport(t, tc.running)
			if tc.status != api.MIGRATIONSTATUS_FINAL_IMPORT {
				f.setEntry(t, id, tc.status, migration.IMPORTSTAGE_COMPLETE, tc.running)
			}

			batch, err := d.batch.GetByName(ctx, q.BatchName)
			require.NoError(t, err)
			states, err := d.queueHandler.GetMigrationState(ctx, batch.Status, tc.status)
			require.NoError(t, err)
			state := states[q.BatchName]
			require.Contains(t, state.QueueEntries, id)
			before := *f.entry(t, id)

			owner, err := d.owners.TryAcquire(id, migration.OwnerFinalize)
			require.NoError(t, err)
			defer d.owners.Release(owner)

			var powerOns, cleanups int
			fixtureSource := source.NewVMSource
			t.Cleanup(func() { source.NewVMSource = fixtureSource })
			source.NewVMSource = func(api.Source) (source.Source, error) {
				return &source.SourceMock{
					TimeoutFunc: func() time.Duration { return time.Minute },
					ConnectFunc: func(context.Context) error {
						if tc.loseOwner {
							d.owners.Release(owner)
						}

						return nil
					},
					DisconnectFunc: func(context.Context) error { return nil },
					PowerOnVMFunc: func(context.Context, uuid.UUID) error {
						powerOns++
						return nil
					},
				}, nil
			}

			fixtureTarget := target.NewTarget
			t.Cleanup(func() { target.NewTarget = fixtureTarget })
			target.NewTarget = func(tgt api.Target) (target.Target, error) {
				it, err := fixtureTarget(tgt)
				if err != nil {
					return nil, err
				}

				mock, ok := it.(*target.TargetMock)
				require.True(t, ok)
				getInstance := mock.GetInstanceFunc
				mock.GetInstanceFunc = func(name string) (*incusAPI.Instance, string, error) {
					if tc.extend {
						_, err := d.db.DB.ExecContext(ctx, "UPDATE migration_windows SET end = ? WHERE name = ?", time.Now().UTC().Add(time.Hour), "night")
						require.NoError(t, err)
					}

					return getInstance(name)
				}

				cleanup := mock.CleanupVMFunc
				mock.CleanupVMFunc = func(ctx context.Context, name string, owner target.Owner, requireWorkerVolume bool) error {
					cleanups++
					return cleanup(ctx, name, owner, requireWorkerVolume)
				}

				return mock, nil
			}

			require.ErrorIs(t, d.resetQueueEntry(ctx, id, state, owner), errDeadlineChanged)
			require.Zero(t, powerOns, "the reset powered the source on")
			require.Zero(t, cleanups, "the reset cleaned up the target")
			require.False(t, slices.ContainsFunc(f.vm.execs, stopCommand), "the reset stopped the worker")
			require.Equal(t, before, *f.entry(t, id))
		})
	}
}

// After its first action that changes the outside world, the deadline reset goes on to its end, also when the window
// changes: a stopped worker is restarted after the rewind, and a removed target VM gets its rewind.
func TestDeadlineResetEndsAfterItsFirstAction(t *testing.T) {
	tests := []struct {
		name   string
		status api.MigrationStatusType

		// The window end moves into the future on the first or the second read of the target VM (the second is before
		// the restart), or during the cleanup. absent makes the target VM missing.
		onFirstRead  bool
		onSecondRead bool
		onCleanup    bool
		absent       bool

		wantStatus api.MigrationStatusType
		wantStage  migration.ImportStage
		wantExecs  int
	}{
		{name: "window extended before the restart", status: api.MIGRATIONSTATUS_FINAL_IMPORT, onSecondRead: true, wantStatus: api.MIGRATIONSTATUS_IDLE, wantStage: migration.IMPORTSTAGE_FINAL, wantExecs: 2},
		{name: "window extended during the cleanup", status: api.MIGRATIONSTATUS_POST_IMPORT, onCleanup: true, wantStatus: api.MIGRATIONSTATUS_WAITING, wantStage: migration.IMPORTSTAGE_BACKGROUND},
		{name: "window extended with an absent target VM", status: api.MIGRATIONSTATUS_POST_IMPORT, onFirstRead: true, absent: true, wantStatus: api.MIGRATIONSTATUS_WAITING, wantStage: migration.IMPORTSTAGE_BACKGROUND},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newWatchdogFixture(t)
			d, id, ctx := f.d, f.vm2, t.Context()
			q := f.expiredFinalImport(t, false)
			if tc.status != api.MIGRATIONSTATUS_FINAL_IMPORT {
				f.setEntry(t, id, tc.status, migration.IMPORTSTAGE_COMPLETE, false)
			}

			if tc.absent {
				f.vm.status = 0
			}

			batch, err := d.batch.GetByName(ctx, q.BatchName)
			require.NoError(t, err)
			states, err := d.queueHandler.GetMigrationState(ctx, batch.Status, tc.status)
			require.NoError(t, err)
			state := states[q.BatchName]

			owner, err := d.owners.TryAcquire(id, migration.OwnerFinalize)
			require.NoError(t, err)
			defer d.owners.Release(owner)

			changeWindow := func() {
				_, err := d.db.DB.ExecContext(ctx, "UPDATE migration_windows SET end = ? WHERE name = ?", time.Now().UTC().Add(time.Hour), "night")
				require.NoError(t, err)
			}

			var reads, cleanups int
			fixtureTarget := target.NewTarget
			t.Cleanup(func() { target.NewTarget = fixtureTarget })
			target.NewTarget = func(tgt api.Target) (target.Target, error) {
				it, err := fixtureTarget(tgt)
				if err != nil {
					return nil, err
				}

				mock, ok := it.(*target.TargetMock)
				require.True(t, ok)
				getInstance := mock.GetInstanceFunc
				mock.GetInstanceFunc = func(name string) (*incusAPI.Instance, string, error) {
					reads++
					if (tc.onFirstRead && reads == 1) || (tc.onSecondRead && reads == 2) {
						changeWindow()
					}

					return getInstance(name)
				}

				cleanup := mock.CleanupVMFunc
				mock.CleanupVMFunc = func(ctx context.Context, name string, owner target.Owner, requireWorkerVolume bool) error {
					cleanups++
					if tc.onCleanup {
						changeWindow()
					}

					return cleanup(ctx, name, owner, requireWorkerVolume)
				}

				return mock, nil
			}

			require.NoError(t, d.resetQueueEntry(ctx, id, state, owner))
			require.Len(t, f.vm.execs, tc.wantExecs)
			if tc.wantExecs == 2 {
				require.True(t, stopCommand(f.vm.execs[0]))
				require.Equal(t, []string{"systemctl", "restart", "migration-manager-worker.service"}, f.vm.execs[1])
			}

			require.Equal(t, tc.onCleanup, cleanups == 1)
			entry := f.entry(t, id)
			require.Equal(t, tc.wantStatus, entry.MigrationStatus)
			require.Equal(t, tc.wantStage, entry.ImportStage)
			require.False(t, entry.MigrationWindowName.Valid)
		})
	}
}

// A final deadline reset still stops for a lost owner: after the worker stop another operation owns the entry, and the
// reset writes no rewind and does not restart the worker.
func TestDeadlineResetStopsForALostOwnerAfterTheStop(t *testing.T) {
	f := newWatchdogFixture(t)
	d, id, ctx := f.d, f.vm2, t.Context()
	q := f.expiredFinalImport(t, false)
	batch, err := d.batch.GetByName(ctx, q.BatchName)
	require.NoError(t, err)
	states, err := d.queueHandler.GetMigrationState(ctx, batch.Status, api.MIGRATIONSTATUS_FINAL_IMPORT)
	require.NoError(t, err)
	before := *f.entry(t, id)

	owner, err := d.owners.TryAcquire(id, migration.OwnerFinalize)
	require.NoError(t, err)
	var other []*migration.Owner
	defer func() { d.queue.ReleaseEntries(other) }()

	// The owner is lost during the worker stop, and a cancel takes the entry.
	f.vm.onStop = func() {
		d.owners.Release(owner)
		other, err = d.queue.AcquireEntries(ctx, migration.OwnerCancel, id)
		require.NoError(t, err)
	}

	require.ErrorIs(t, d.resetQueueEntry(ctx, id, states[q.BatchName], owner), errDeadlineChanged)
	require.Len(t, f.vm.execs, 1)
	require.True(t, stopCommand(f.vm.execs[0]))
	require.Equal(t, before, *f.entry(t, id))
}

// After the stored rewind the restart follows with no further database check: a check that would fail there (here a
// changed attempt token, which stands for a failed read) does not leave the stopped worker without its restart.
func TestDeadlineResetRestartsAfterTheRewindWithoutAnotherCheck(t *testing.T) {
	f := newWatchdogFixture(t)
	d, id, ctx := f.d, f.vm2, t.Context()
	q := f.expiredFinalImport(t, false)
	batch, err := d.batch.GetByName(ctx, q.BatchName)
	require.NoError(t, err)
	states, err := d.queueHandler.GetMigrationState(ctx, batch.Status, api.MIGRATIONSTATUS_FINAL_IMPORT)
	require.NoError(t, err)

	owner, err := d.owners.TryAcquire(id, migration.OwnerFinalize)
	require.NoError(t, err)
	defer d.owners.Release(owner)

	// The first read of the target VM is before the worker stop, the second before the restart (after the rewind).
	var reads int
	fixtureTarget := target.NewTarget
	t.Cleanup(func() { target.NewTarget = fixtureTarget })
	target.NewTarget = func(tgt api.Target) (target.Target, error) {
		it, err := fixtureTarget(tgt)
		if err != nil {
			return nil, err
		}

		mock, ok := it.(*target.TargetMock)
		require.True(t, ok)
		getInstance := mock.GetInstanceFunc
		mock.GetInstanceFunc = func(name string) (*incusAPI.Instance, string, error) {
			reads++
			if reads == 2 {
				_, err := d.db.DB.ExecContext(ctx, "UPDATE queue SET secret_token = ? WHERE id = ?", uuid.NewString(), q.ID)
				require.NoError(t, err)
			}

			return getInstance(name)
		}

		return mock, nil
	}

	require.NoError(t, d.resetQueueEntry(ctx, id, states[q.BatchName], owner))
	require.Len(t, f.vm.execs, 2)
	require.True(t, stopCommand(f.vm.execs[0]))
	require.Equal(t, []string{"systemctl", "restart", "migration-manager-worker.service"}, f.vm.execs[1])
}

// A report may win during inspection. Only a terminal report loses during ExecChecked.
func TestCancelTerminalFence(t *testing.T) {
	for _, during := range []bool{false, true} {
		name := "before"
		if during {
			name = "during"
		}

		t.Run(name, func(t *testing.T) {
			f := newWatchdogFixture(t)
			d, id := f.d, f.vm2
			close(d.migrationCh)
			f.setEntry(t, id, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, true)
			contact := f.silent(t, id, time.Minute, false)
			entered, resume := make(chan struct{}), make(chan struct{})
			powering, finish := make(chan struct{}), make(chan struct{})
			gate := func() {
				close(entered)
				<-resume
			}

			if during {
				f.vm.onStop = gate
			} else {
				makeTarget := target.NewTarget
				target.NewTarget = func(tgt api.Target) (target.Target, error) {
					it, err := makeTarget(tgt)
					if err != nil {
						return nil, err
					}

					m, ok := it.(*target.TargetMock)
					if !ok {
						return nil, errors.New("not a target mock")
					}

					get := m.GetInstanceFunc
					m.GetInstanceFunc = func(name string) (*incusAPI.Instance, string, error) {
						gate()
						return get(name)
					}

					return m, err
				}
			}

			makeSource := source.NewVMSource
			source.NewVMSource = func(src api.Source) (source.Source, error) {
				s, err := makeSource(src)
				if err != nil {
					return nil, err
				}

				m, ok := s.(*source.SourceMock)
				if !ok {
					return nil, errors.New("not a source mock")
				}

				on := m.PowerOnVMFunc
				m.PowerOnVMFunc = func(ctx context.Context, id uuid.UUID) error {
					close(powering)
					<-finish
					return on(ctx, id)
				}

				return m, err
			}

			req := httptest.NewRequest(http.MethodPost, "/:cancel", nil)
			req.SetPathValue("uuid", id.String())
			done := make(chan int, 1)
			go func() {
				w := httptest.NewRecorder()
				_ = queueCancel(d, req).Render(w)
				done <- w.Code
			}()

			unblock, release := sync.OnceFunc(func() { close(resume) }), sync.OnceFunc(func() { close(finish) })
			t.Cleanup(func() {
				unblock()
				release()
				select {
				case <-done:
				case <-time.After(5 * time.Second):
					t.Error("cancel did not return")
				}
			})
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				t.Fatal("worker inspection did not start")
			}

			body, err := json.Marshal(api.WorkerResponse{Status: api.WORKERRESPONSE_FAILED, Command: api.WORKERCOMMAND_IMPORT_DISKS})
			require.NoError(t, err)
			report := httptest.NewRequest(http.MethodPost, "/:update", bytes.NewReader(body))
			report.SetPathValue("uuid", id.String())
			reply := make(chan int, 1)
			go func() {
				w := httptest.NewRecorder()
				_ = workerUpdatePost(d, report).Render(w)
				reply <- w.Code
			}()
			select {
			case code := <-reply:
				if during {
					require.Equal(t, http.StatusServiceUnavailable, code)
					require.Equal(t, contact, d.queueHandler.LastWorkerUpdate(id))
					require.NoError(t, legacyUpdate(t, f, id))
				} else {
					require.Equal(t, http.StatusOK, code)
					require.Equal(t, api.MIGRATIONSTATUS_ERROR, f.entry(t, id).MigrationStatus)
				}

			case <-time.After(5 * time.Second):
				t.Fatal("report waited for cancel or recovery")
			}

			unblock()
			if !during {
				select {
				case <-powering:
				case <-time.After(5 * time.Second):
					t.Fatal("the owner skipped recovery")
				}

				require.Equal(t, migration.RestoreOwed, f.entry(t, id).Obligations)
				require.ErrorIs(t, d.owners.Busy(id), migration.ErrEntryBusy)
				require.Equal(t, 503, render(t, queueRetry, d, http.MethodPost, "/:retry", "", map[string]string{"uuid": id.String()}))
			}

			release()
			select {
			case code := <-done:
				done <- code
				require.Equal(t, http.StatusOK, code)
			case <-time.After(5 * time.Second):
				t.Fatal("cancel stuck")
			}

			if during {
				require.Len(t, f.vm.execs, 1)
				require.Zero(t, f.powerOns)
			} else {
				require.Empty(t, f.vm.execs)
				require.Equal(t, 1, f.powerOns)
			}

			require.Equal(t, f.sourceConnects, f.sourceDisconnects)
			q := f.entry(t, id)
			if during {
				require.Zero(t, q.Obligations)
			} else {
				require.Equal(t, migration.RestoreOwed, q.Obligations)
			}

			require.Equal(t, api.MIGRATIONSTATUS_CANCELED, q.MigrationStatus)
			require.Zero(t, d.owners.Len())
		})
	}
}

func TestFinalizeOwesWorkerRecovery(t *testing.T) {
	f := newWatchdogFixture(t)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, true)
	release := f.acquire(t, migration.OwnerFinalize, f.vm2)
	makeSource := source.NewVMSource
	source.NewVMSource = func(src api.Source) (source.Source, error) {
		s, err := makeSource(src)
		if err != nil {
			return nil, err
		}

		m, ok := s.(*source.SourceMock)
		if !ok {
			return nil, errors.New("not a source mock")
		}

		m.DisconnectFunc = func(context.Context) error {
			require.ErrorIs(t, f.d.owners.Busy(f.vm2), migration.ErrEntryBusy)
			f.sourceDisconnects++
			return nil
		}

		return m, err
	}

	code, _ := postWorkerReport(t, t.Context(), f.sourceHostFixture, api.WORKERRESPONSE_FAILED)
	require.Equal(t, 200, code)
	require.Zero(t, f.sourceConnects)
	release()
	require.Equal(t, 1, f.powerOns)
	require.Equal(t, 1, f.sourceDisconnects)
	require.Equal(t, migration.RestoreOwed, f.entry(t, f.vm2).Obligations)
	require.Zero(t, f.d.owners.Len())
}

func TestWorkerAttemptRotation(t *testing.T) {
	for _, route := range []APIEndpoint{workerCommandCmd, workerUpdateCmd} {
		t.Run(route.Path, func(t *testing.T) {
			f := newWatchdogFixture(t)
			d, id := f.d, f.vm2
			close(d.migrationCh)
			f.setEntry(t, id, api.MIGRATIONSTATUS_CANCELED, migration.IMPORTSTAGE_BACKGROUND, false)
			old := f.entry(t, id)
			entered, resume := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(resume) })
			handle := route.Post.Handler
			var once sync.Once
			route.Post.Handler = func(d *Daemon, r *http.Request) response.Response {
				once.Do(func() {
					close(entered)
					<-resume
				})
				return handle(d, r)
			}

			admin, base := startTestDaemon(t, d, nil, []APIEndpoint{route})
			defer unblock()
			tr := admin.Transport.(*http.Transport).Clone()
			tr.TLSClientConfig.Certificates = nil
			defer tr.CloseIdleConnections()
			client := &http.Client{Transport: tr, Timeout: 10 * time.Second}
			body, err := json.Marshal(api.WorkerResponse{Status: api.WORKERRESPONSE_RUNNING, StatusMessage: "stale"})
			require.NoError(t, err)
			path := strings.Replace(route.Path, "{uuid}", id.String(), 1)
			url := base + "/internal/" + path + "?secret=" + old.SecretToken.String()
			result := make(chan int, 1)
			go func() {
				resp, err := client.Post(url, "application/json", bytes.NewReader(body))
				if err != nil {
					result <- 0
					return
				}

				_ = resp.Body.Close()
				result <- resp.StatusCode
			}()

			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				t.Fatal("token authentication did not reach the handler")
			}

			next, err := d.queue.RetryByUUID(t.Context(), id, d.network)
			require.NoError(t, err)
			require.NotEqual(t, old.SecretToken, next.SecretToken)
			require.NotEqual(t, uuid.Nil, next.SecretToken)
			previous, err := old.OwnerID()
			require.NoError(t, err)
			current, err := next.OwnerID()
			require.NoError(t, err)
			require.NotEqual(t, previous, current)
			// A stale report and a resend would both be valid in this phase.
			f.setEntry(t, id, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, false)
			before := f.entry(t, id)
			contact := f.silent(t, id, time.Minute, false)
			unblock()
			require.Equal(t, 401, <-result)
			require.Equal(t, before, f.entry(t, id))
			require.Equal(t, contact, d.queueHandler.LastWorkerUpdate(id))
			f.checkDispatches(t, id, 0, false)
			code, _ := probeAPI(t, admin, http.MethodPost, url, bytes.NewReader(body), nil)
			require.Equal(t, 200, code)
		})
	}
}

func (f *watchdogFixture) cancelMember(t *testing.T, cleanup string) int {
	t.Helper()
	return render(t, queueCancel, f.d, http.MethodPost, "/:cancel", "cleanup="+cleanup, map[string]string{"uuid": f.vm2.String()})
}

func requireSettling(t *testing.T, res response.Response, message string) {
	t.Helper()
	rec := httptest.NewRecorder()
	require.NoError(t, res.Render(rec))
	require.Equal(t, http.StatusOK, rec.Code)
	var body struct {
		Type     string            `json:"type"`
		Metadata map[string]string `json:"metadata"`
	}

	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	require.Equal(t, "sync", body.Type)
	require.Equal(t, map[string]string{"state": "settling", "message": message}, body.Metadata)
}

func TestCancelSettling(t *testing.T) {
	f := newWatchdogFixture(t)
	now := time.Now().UTC()
	useClock(t, &now)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_WORKER_DONE, migration.IMPORTSTAGE_COMPLETE, true)
	f.sourceOn = true
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/:cancel", nil)
	req.SetPathValue("uuid", f.vm2.String())
	requireSettling(t, queueCancel(f.d, req), "Canceled. The source restore completes after the settle time.")
	require.Equal(t, migration.RestoreOwed, f.entry(t, f.vm2).Obligations)
	require.Zero(t, f.d.owners.Len())
	require.Zero(t, f.powerOns)

	// A late shutdown invalidates the first ON. Power-on earns no elapsed time.
	now = now.Add(time.Minute)
	f.sourceOn = false
	f.pass(t)
	require.Equal(t, 1, f.powerOns)
	now = now.Add(sourceRestoreSettle)
	f.pass(t)
	require.Equal(t, migration.RestoreOwed, f.entry(t, f.vm2).Obligations)

	// Restart after a full interval, before the confirming observation.
	now = now.Add(sourceRestoreSettle)
	f.d.workerWatchdog = nil
	f.d.workerWatchdogOnce = sync.Once{}
	f.pass(t)
	require.Equal(t, migration.RestoreOwed, f.entry(t, f.vm2).Obligations)
	now = now.Add(sourceRestoreSettle)
	f.pass(t)
	require.Zero(t, f.entry(t, f.vm2).Obligations)
	require.Equal(t, f.sourceConnects, f.sourceDisconnects)
}

func TestResetSettling(t *testing.T) {
	f := newWatchdogFixture(t)
	now := time.Now().UTC()
	useClock(t, &now)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_WAITING, migration.IMPORTSTAGE_BACKGROUND, true)
	var events bytes.Buffer
	f.d.logHandler.AddHandler(struct{ slog.Handler }{slog.NewJSONHandler(&events, nil)})
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/:reset", nil)
	req.SetPathValue("name", "b1")
	requireSettling(t, batchResetPost(f.d, req), "The reset completes when the source restores settle.")
	require.True(t, currentBatch(t, f.d).ResetSince.Valid)
	require.True(t, f.entry(t, f.vm1).ResetDone())
	require.Equal(t, migration.RestoreOwed, f.entry(t, f.vm2).Obligations)
	require.Zero(t, f.d.owners.Len())
	require.Empty(t, events.String())

	f.pass(t)
	require.True(t, currentBatch(t, f.d).ResetSince.Valid)
	require.Empty(t, events.String())
	now = now.Add(sourceRestoreSettle)
	f.pass(t)
	b := currentBatch(t, f.d)
	require.False(t, b.ResetSince.Valid)
	require.Equal(t, api.BATCHSTATUS_DEFINED, b.Status)
	rows, err := f.d.queue.GetAllByBatch(t.Context(), "b1")
	require.NoError(t, err)
	require.Empty(t, rows)
	require.NotEmpty(t, events.String())

	f.pass(t)
	var logged struct {
		Event api.EventLifecycle `json:"event"`
	}

	require.NoError(t, json.Unmarshal(events.Bytes(), &logged))
	require.Equal(t, "batch-reset", logged.Event.Action)
	require.Nil(t, logged.Event.Requestor)
	require.Equal(t, []string{"/1.0/batches/b1"}, logged.Event.Entities)
	var batch api.Batch
	require.NoError(t, json.Unmarshal(logged.Event.Metadata, &batch))
	require.Equal(t, api.BATCHSTATUS_DEFINED, batch.Status)
	events.Reset()
	require.Equal(t, http.StatusOK, f.resetBatch(t, "0"))

	// The explicit reset of the defined batch reports itself, with its requestor.
	var raw struct {
		Event struct {
			Action    string `json:"action"`
			Requestor any    `json:"requestor"`
		} `json:"event"`
	}

	require.NoError(t, json.Unmarshal(events.Bytes(), &raw))
	require.Equal(t, "batch-reset", raw.Event.Action)
	require.NotNil(t, raw.Event.Requestor)
}

func TestResetFailureBeatsSettling(t *testing.T) {
	f := newWatchdogFixture(t)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_WAITING, migration.IMPORTSTAGE_BACKGROUND, true)
	f.setEntry(t, f.vm1, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, false)
	f.vm.execErr = errors.New("stop failed")
	require.Equal(t, http.StatusInternalServerError, f.resetBatch(t, "1"))
	require.Equal(t, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, f.entry(t, f.vm1).MigrationStatus)
	require.Equal(t, migration.RestoreOwed, f.entry(t, f.vm2).Obligations)
	require.True(t, currentBatch(t, f.d).ResetSince.Valid)
	require.Zero(t, f.d.owners.Len())
}

func TestRestoreMissingOnRead(t *testing.T) {
	f := newWatchdogFixture(t)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_WORKER_DONE, migration.IMPORTSTAGE_COMPLETE, true)
	factory := source.NewVMSource
	source.NewVMSource = func(src api.Source) (source.Source, error) {
		s, err := factory(src)
		require.NoError(t, err)
		mock, ok := s.(*source.SourceMock)
		require.True(t, ok)
		mock.IsRunningFunc = func(context.Context, uuid.UUID) (bool, error) {
			return false, &find.NotFoundError{}
		}

		return mock, nil
	}

	f.sourceErr = &find.NotFoundError{}
	require.Equal(t, 500, f.cancelMember(t, "0"))
	require.Equal(t, migration.RestoreOwed, f.entry(t, f.vm2).Obligations)
	f.sourceErr = nil
	require.Equal(t, 200, f.cancelMember(t, "0"))
	require.Zero(t, f.entry(t, f.vm2).Obligations)
	require.Zero(t, f.powerOns)

	q := f.entry(t, f.vm1)
	q.MigrationStatus = api.MIGRATIONSTATUS_ERROR
	q.WorkerRecoverySince = sql.NullTime{Time: watchdogNow(), Valid: true}
	require.NoError(t, f.d.queue.Update(t.Context(), q))
	f.pass(t)
	require.True(t, f.entry(t, f.vm1).SourceRestorePending())
	require.Equal(t, 2, f.sourceDisconnects)
}

func TestReconcileIndependentBudgets(t *testing.T) {
	f := newWatchdogFixture(t)
	now := time.Now().UTC()
	useClock(t, &now)
	q := f.entry(t, f.vm2)
	q.MigrationStatus = api.MIGRATIONSTATUS_CANCELED
	q.Obligations = migration.CleanupOwed | migration.RestoreOwed
	require.NoError(t, f.d.queue.Update(t.Context(), q))
	f.sourceOn = true
	original := workerStageTimeout
	t.Cleanup(func() { workerStageTimeout = original })
	workerStageTimeout = 250 * time.Millisecond
	factory := target.NewTarget
	target.NewTarget = func(tgt api.Target) (target.Target, error) {
		it, err := factory(tgt)
		require.NoError(t, err)
		mock, ok := it.(*target.TargetMock)
		require.True(t, ok)
		mock.CleanupVMFunc = func(ctx context.Context, _ string, _ target.Owner, _ bool) error {
			<-ctx.Done()
			return ctx.Err()
		}

		return mock, nil
	}

	checkPass := func(targetConnects int) {
		t.Helper()
		f.pass(t)
		require.Equal(t, targetConnects, f.targetConnects)
		require.Empty(t, f.sourceVMs)
		require.Zero(t, f.sourceConnects)
		require.Equal(t, q.Obligations, f.entry(t, f.vm2).Obligations)
		require.Zero(t, f.d.watchdogState().due(*q))
		require.Zero(t, f.d.owners.Len())
	}

	checkPass(1)
	checkPass(1)
	now = now.Add(sourceRestoreSettle)
	checkPass(2)
}

func TestReconcileRestoreWaitsForCleanup(t *testing.T) {
	f := newWatchdogFixture(t)
	now := time.Now().UTC()
	useClock(t, &now)
	q := f.entry(t, f.vm2)
	q.MigrationStatus = api.MIGRATIONSTATUS_CANCELED
	q.Obligations = migration.CleanupOwed | migration.RestoreOwed
	require.NoError(t, f.d.queue.Update(t.Context(), q))

	w := f.d.watchdogState()
	w.recordResult(restoreFor(*q), migration.CleanupOwed, errors.New("offline"))
	require.Equal(t, migration.RestoreOwed, w.due(*q))

	retryAt := now.Add(5 * time.Minute)
	for _, delay := range []time.Duration{0, 10 * time.Second} {
		now = now.Add(delay)
		f.pass(t)
		require.Zero(t, f.targetConnects)
		require.Zero(t, f.sourceConnects)
		require.Zero(t, f.powerOns)
		require.Equal(t, q.Obligations, f.entry(t, f.vm2).Obligations)
		require.Zero(t, w.due(*q))
		require.Zero(t, f.d.owners.Len())
	}

	var events []string
	f.pause = func(step string) {
		if step == "cleanup" || step == "restore" {
			events = append(events, step)
		}
	}

	now = retryAt
	require.Equal(t, q.Obligations, w.due(*q))
	f.pass(t)
	require.Equal(t, []string{"cleanup", "restore"}, events)
	require.Equal(t, 1, f.powerOns)
	require.Equal(t, migration.RestoreOwed, f.entry(t, f.vm2).Obligations)

	// The first ON observation starts the settle interval.
	f.pass(t)
	require.Equal(t, migration.RestoreOwed, f.entry(t, f.vm2).Obligations)
	now = now.Add(sourceRestoreSettle)
	f.pass(t)
	require.Zero(t, f.entry(t, f.vm2).Obligations)
	require.Equal(t, 1, f.powerOns)
	require.Zero(t, f.d.owners.Len())
}

func TestReconcileStaggeredCleanupAndRestore(t *testing.T) {
	f := newWatchdogFixture(t)
	start := time.Now().UTC()
	now := start
	useClock(t, &now)
	q := f.entry(t, f.vm2)
	q.MigrationStatus = api.MIGRATIONSTATUS_CANCELED
	q.Obligations = migration.CleanupOwed | migration.RestoreOwed
	require.NoError(t, f.d.queue.Update(t.Context(), q))

	cleanups := 0
	makeTarget := target.NewTarget
	target.NewTarget = func(tgt api.Target) (target.Target, error) {
		it, err := makeTarget(tgt)
		require.NoError(t, err)
		mock, ok := it.(*target.TargetMock)
		require.True(t, ok)
		mock.CleanupVMFunc = func(context.Context, string, target.Owner, bool) error {
			cleanups++
			return &target.VolumeCleanupError{Err: errors.New("volume busy")}
		}

		return mock, nil
	}

	makeSource := source.NewVMSource
	source.NewVMSource = func(src api.Source) (source.Source, error) {
		s, err := makeSource(src)
		require.NoError(t, err)
		mock, ok := s.(*source.SourceMock)
		require.True(t, ok)
		connect := mock.ConnectFunc
		mock.ConnectFunc = func(ctx context.Context) error {
			err := connect(ctx)
			if err != nil {
				now = now.Add(20 * time.Second)
			}

			return err
		}

		return mock, nil
	}

	f.sourceErr = errors.New("offline")
	f.pass(t)
	f.sourceErr = nil
	require.Equal(t, 1, cleanups)
	require.Equal(t, 1, f.sourceConnects)
	require.Zero(t, f.powerOns)

	w := f.d.watchdogState()
	now = start.Add(5 * time.Minute)
	require.Equal(t, migration.CleanupOwed, w.due(*q))
	f.pass(t)
	require.Equal(t, 2, cleanups)
	require.Equal(t, 1, f.sourceConnects)

	now = now.Add(20 * time.Second)
	require.Equal(t, migration.RestoreOwed, w.due(*q))
	f.pass(t)
	require.Equal(t, 2, cleanups)
	require.Equal(t, 1, f.sourceConnects)
	require.Zero(t, w.due(*q))

	// The deferred restore must wait until the next cleanup, but no longer.
	now = start.Add(10*time.Minute - time.Second)
	require.Zero(t, w.due(*q))
	now = now.Add(time.Second)
	f.pass(t)
	require.Equal(t, 3, cleanups)
	require.Equal(t, 1, f.powerOns)
	require.Equal(t, 2, f.sourceConnects)
	require.Equal(t, q.Obligations, f.entry(t, f.vm2).Obligations)

	// The next cleanup permits the first ON observation.
	now = now.Add(5 * time.Minute)
	f.pass(t)
	now = now.Add(sourceRestoreSettle)
	f.pass(t)
	require.Equal(t, migration.CleanupOwed, f.entry(t, f.vm2).Obligations)
	require.Equal(t, 1, f.powerOns)
	require.Zero(t, f.d.owners.Len())
}

func TestCancelCleanupOutcome(t *testing.T) {
	for _, tc := range []struct {
		name       string
		failure    error
		code       int
		want       int
		power      int
		retryPower int
	}{
		{"removed", nil, 200, 4, 1, 1},
		{"kept", target.ErrOwnershipRefused, 200, 0, 0, 0},
		{"kept after power-on", target.ErrOwnershipRefused, 200, 0, 1, 1},
		{"unreachable", errors.New("offline"), 500, 5, 0, 1},
		{"volume after delete", &target.VolumeCleanupError{Err: target.ErrOwnershipRefused}, 500, 5, 1, 1},
		{"wrapped volume after delete", fmt.Errorf("volume cleanup: %w", &target.VolumeCleanupError{Err: errors.New("busy")}), 500, 5, 1, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newWatchdogFixture(t)
			f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_WORKER_DONE, migration.IMPORTSTAGE_COMPLETE, true)
			makeTarget := target.NewTarget
			calls := 0
			target.NewTarget = func(tgt api.Target) (target.Target, error) {
				it, err := makeTarget(tgt)
				require.NoError(t, err)
				mock, ok := it.(*target.TargetMock)
				require.True(t, ok)
				mock.CleanupVMFunc = func(context.Context, string, target.Owner, bool) error {
					calls++
					q := f.entry(t, f.vm2)
					require.Equal(t, api.MIGRATIONSTATUS_CANCELED, q.MigrationStatus)
					require.Equal(t, 5, q.Obligations)
					return tc.failure
				}

				return it, err
			}

			if tc.name == "kept after power-on" {
				require.Equal(t, 200, f.cancelMember(t, "0"))
			}

			require.Equal(t, tc.code, f.cancelMember(t, "1"))
			require.Equal(t, 1, calls)
			require.Equal(t, tc.power, f.powerOns)
			q := f.entry(t, f.vm2)
			require.Equal(t, tc.want, q.Obligations)
			if target.CleanupOutcome(tc.failure) == target.CleanupUncertain {
				require.Equal(t, "target state uncertain: verify it. This pass skipped source restore. Verify the source power state.", q.MigrationStatusMessage)
			}

			if tc.name == "unreachable" {
				require.Zero(t, f.sourceConnects)
			}

			target.NewTarget = makeTarget
			// cleanup=0 cannot withdraw outstanding work or recreate a restore.
			require.Equal(t, 200, f.cancelMember(t, "0"))
			cleanup := tc.want & migration.CleanupOwed
			require.Equal(t, 1+cleanup, f.targetConnects)
			require.Equal(t, tc.want&migration.RestoreOwed, f.entry(t, f.vm2).Obligations)
			require.Equal(t, tc.retryPower, f.powerOns)
		})
	}
}

func TestCancelDuplicateReconcile(t *testing.T) {
	f := newWatchdogFixture(t)
	now := time.Now().UTC()
	useClock(t, &now)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_WORKER_DONE, migration.IMPORTSTAGE_COMPLETE, true)
	f.sourceErr = errors.New("offline")
	require.Equal(t, 500, f.cancelMember(t, "0"))
	require.Equal(t, 4, f.entry(t, f.vm2).Obligations)
	require.Zero(t, f.targetConnects)
	require.Equal(t, 500, f.cancelMember(t, "1"))
	require.Equal(t, 1, f.targetConnects)
	require.Equal(t, 2, f.sourceConnects)
	require.Equal(t, 4, f.entry(t, f.vm2).Obligations)

	f.pass(t)
	require.Equal(t, 2, f.sourceConnects)
	now = now.Add(5 * time.Minute)
	release := f.acquire(t, migration.OwnerCancel, f.vm2)
	f.pass(t)
	require.Equal(t, 2, f.sourceConnects)
	release()
	makeSource := source.NewVMSource
	source.NewVMSource = func(src api.Source) (source.Source, error) {
		s, err := makeSource(src)
		if err != nil {
			return nil, err
		}

		m, ok := s.(*source.SourceMock)
		if !ok {
			return nil, errors.New("not a source mock")
		}

		connect := m.ConnectFunc
		m.ConnectFunc = func(ctx context.Context) error {
			require.ErrorContains(t, f.d.owners.Busy(f.vm2), "reconcile")
			end, ok := ctx.Deadline()
			require.True(t, ok)
			require.LessOrEqual(t, time.Until(end), time.Second)
			return connect(ctx)
		}

		return m, err
	}

	f.pass(t)
	require.Equal(t, 3, f.sourceConnects)
	require.Zero(t, f.d.owners.Len())
	f.sourceErr = nil
	now = now.Add(5*time.Minute - time.Second)
	f.pass(t)
	require.Equal(t, 3, f.sourceConnects)
	now = now.Add(time.Second)
	f.pass(t)
	require.Equal(t, 1, f.powerOns)
	require.Equal(t, migration.RestoreOwed, f.entry(t, f.vm2).Obligations)
	f.pass(t)
	require.Equal(t, 5, f.sourceConnects)
	now = now.Add(sourceRestoreSettle)
	f.pass(t)
	require.Zero(t, f.entry(t, f.vm2).Obligations)
	f.pass(t)
	require.Equal(t, 6, f.sourceConnects)
}

func TestCancelObligationsReopen(t *testing.T) {
	f := newWatchdogFixture(t)
	d := f.d
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_WORKER_DONE, migration.IMPORTSTAGE_COMPLETE, true)
	f.sourceErr = errors.New("offline")
	require.Equal(t, 500, f.cancelMember(t, "0"))
	q := f.entry(t, f.vm2)
	require.NoError(t, d.db.Close())
	node, _, err := db.OpenDatabase(d.db.Dir, true)
	require.NoError(t, err)
	defer func() { _ = node.Close() }()
	var bits int
	var pending bool
	var reset sql.NullTime
	err = node.DB.QueryRowContext(t.Context(), "SELECT obligations, final_power_check_pending, reset_since FROM queue JOIN batches ON queue.batch_id = batches.id WHERE queue.id = ?", q.ID).Scan(&bits, &pending, &reset)
	require.NoError(t, err)
	require.Equal(t, 4, bits)
	require.False(t, pending)
	require.False(t, reset.Valid)
}

func TestCancellationRefusals(t *testing.T) {
	f := newWatchdogFixture(t)
	d, id, ctx := f.d, f.vm2, t.Context()
	f.setEntry(t, f.vm1, api.MIGRATIONSTATUS_CANCELED, migration.IMPORTSTAGE_BACKGROUND, false)
	f.setEntry(t, id, api.MIGRATIONSTATUS_CANCELED, migration.IMPORTSTAGE_BACKGROUND, false)
	_, err := d.batch.UpdateStatusByName(ctx, "b1", api.BATCHSTATUS_STOPPED, "")
	require.NoError(t, err)
	plan, err := d.queue.PrepareRetry(ctx, id, d.network)
	require.NoError(t, err)
	q := f.entry(t, id)
	q.Obligations = migration.CleanupOwed
	require.NoError(t, d.queue.Update(ctx, q))
	release := f.acquire(t, migration.OwnerReconcile, id)
	for _, status := range []int{503, 400} {
		if status == 400 {
			release()
		}

		vm := map[string]string{"uuid": id.String()}
		batch := map[string]string{"name": "b1"}
		require.Equal(t, status, render(t, queueRetry, d, "POST", "/:retry", "", vm))
		require.Equal(t, status, render(t, queueResolve, d, "POST", "/:resolve", "", vm))
		require.Equal(t, status, render(t, queueDelete, d, "DELETE", "/queue", "", vm))
		require.Equal(t, status, render(t, batchDelete, d, "DELETE", "/batches/b1", "", batch))
		if status == http.StatusServiceUnavailable {
			require.Equal(t, status, render(t, batchResetPost, d, "POST", "/:reset", "force=1", batch))
		}

		require.Equal(t, status, render(t, instanceOverrideDelete, d, "DELETE", "/override", "", vm))
		require.Equal(t, status, render(t, instanceOverridePut, d, "PUT", "/override", `{"name":"renamed"}`, vm))
		require.Equal(t, status, render(t, instanceOverridePut, d, "PUT", "/override", `{"started_after_migration":true}`, vm))

		check := func(err error) {
			t.Helper()
			require.Equal(t, status, response.SmartError(err).Code())
			if status == 400 {
				require.ErrorContains(t, err, "the daemon retries")
			}
		}
		_, err := d.queue.ApplyRetry(ctx, plan, d.network)
		check(err)
		check(d.instance.DeleteByUUID(ctx, id))
		inst, err := d.instance.GetByUUID(ctx, id)
		require.NoError(t, err)
		_, err = d.syncInstancesFromSource(ctx, inst.Source, d.instance, map[uuid.UUID]migration.Instance{id: *inst}, nil, map[string]bool{})
		require.NoError(t, err)
		require.Equal(t, q, f.entry(t, id))
		require.Zero(t, f.targetConnects)
		require.Zero(t, f.sourceConnects)
	}
}

func TestCancelRestoreEvidence(t *testing.T) {
	for _, pending := range []bool{false, true} {
		t.Run(map[bool]string{true: "unchecked", false: "missing"}[pending], func(t *testing.T) {
			f := newWatchdogFixture(t)
			f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_FINAL_IMPORT, migration.IMPORTSTAGE_FINAL, true)
			q := f.entry(t, f.vm2)
			q.FinalPowerCheckPending = pending
			require.NoError(t, f.d.queue.Update(t.Context(), q))
			makeSource := source.NewVMSource
			source.NewVMSource = func(src api.Source) (source.Source, error) {
				s, err := makeSource(src)
				require.NoError(t, err)
				mock, ok := s.(*source.SourceMock)
				require.True(t, ok)
				mock.PowerOnVMFunc = func(ctx context.Context, id uuid.UUID) error {
					end, ok := ctx.Deadline()
					require.True(t, ok)
					require.LessOrEqual(t, time.Until(end), time.Second)
					f.powerOns++
					return &find.NotFoundError{}
				}

				return s, err
			}

			require.Equal(t, 200, f.cancelMember(t, "0"))
			require.Equal(t, map[bool]int{true: 0, false: 1}[pending], f.powerOns)
			q = f.entry(t, f.vm2)
			require.Zero(t, q.Obligations)
			require.False(t, q.FinalPowerCheckPending)
		})
	}
}

func TestStrandedCreationSkipsCancel(t *testing.T) {
	f, it := newCreationFixture(t)
	ctx := t.Context()
	c, err := f.d.queue.BeginCancellation(ctx, f.vm1, migration.OwnerCancel)
	require.NoError(t, err)
	defer c.Release()

	require.NoError(t, f.d.reconcileStrandedCreations(ctx, true))
	require.Empty(t, it.ConnectCalls())
	require.Contains(t, f.d.strandedCreations, f.vm1)
	require.Equal(t, api.MIGRATIONSTATUS_CREATING, f.entry(t, f.vm1).MigrationStatus)
	require.NoError(t, c.Commit(ctx, false, nil))
	require.Equal(t, api.MIGRATIONSTATUS_CANCELED, f.entry(t, f.vm1).MigrationStatus)
}

func TestWatchdogDoesNotRestartCanceledWorker(t *testing.T) {
	f := newWatchdogFixture(t)
	ctx, id := t.Context(), f.vm2
	f.setEntry(t, id, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, false)
	contact := f.silent(t, id, 6*time.Minute, true)
	observed := *f.entry(t, id)
	finish := f.blockedCancel(t, id)

	require.NoError(t, f.d.handleSilentWorker(ctx, observed, contact))
	require.Equal(t, http.StatusOK, finish())
	require.NoError(t, f.d.handleSilentWorker(ctx, observed, contact))
	require.Len(t, f.vm.execs, 1)
	require.True(t, stopCommand(f.vm.execs[0]))
	require.Equal(t, api.MIGRATIONSTATUS_CANCELED, f.entry(t, id).MigrationStatus)
}

func currentBatch(t *testing.T, d *Daemon) *migration.Batch {
	t.Helper()
	b, err := d.batch.GetByName(t.Context(), "b1")
	require.NoError(t, err)
	return b
}

func reserveReset(t *testing.T, d *Daemon, force bool) *migration.BatchReset {
	t.Helper()
	workerLock.Lock()
	r, err := d.resets.Begin(t.Context(), "b1", force)
	workerLock.Unlock()
	require.NoError(t, err)
	require.NotNil(t, r)
	t.Cleanup(r.Release)
	return r
}

func (f *watchdogFixture) resetBatch(t *testing.T, force string) int {
	t.Helper()
	return render(t, batchResetPost, f.d, "POST", "/:reset", "force="+force, map[string]string{"name": "b1"})
}

func TestResetReservationReopen(t *testing.T) {
	f := newWatchdogFixture(t)
	ctx, d := t.Context(), f.d
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_BACKGROUND, true)
	require.Equal(t, 200, f.cancelMember(t, "0"))
	q := f.entry(t, f.vm2)
	require.Zero(t, q.Obligations)
	first := f.entry(t, f.vm1)
	first.MigrationStatus = api.MIGRATIONSTATUS_CANCELED
	first.Obligations = migration.RestoreOwed
	require.NoError(t, d.queue.Update(ctx, first))

	r := reserveReset(t, d, false)
	require.Equal(t, 2, d.owners.Len())
	require.Equal(t, 7, f.entry(t, f.vm1).Obligations)
	r.Release()
	require.NoError(t, d.db.Close())
	node, _, err := db.OpenDatabase(d.db.Dir, true)
	require.NoError(t, err)
	defer func() { require.NoError(t, node.Close()) }()
	var bits int
	var marker sql.NullTime
	err = node.DB.QueryRowContext(ctx, "SELECT obligations, reset_since FROM queue JOIN batches ON queue.batch_id = batches.id WHERE queue.id = ?", q.ID).Scan(&bits, &marker)
	require.NoError(t, err)
	require.Equal(t, 3, bits)
	require.True(t, marker.Valid)
	require.False(t, marker.Time.IsZero())
	require.Zero(t, d.owners.Len())
}

func TestResetVolumeReplayAndResumption(t *testing.T) {
	f := newWatchdogFixture(t)
	now := time.Now().UTC()
	useClock(t, &now)
	f.setEntry(t, f.vm1, api.MIGRATIONSTATUS_WAITING, migration.IMPORTSTAGE_BACKGROUND, true)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_BACKGROUND, false)
	// Replace vm1's row so that queue order differs from instance order.
	q := f.entry(t, f.vm1)
	require.NoError(t, f.d.queue.DeleteByUUID(t.Context(), f.vm1))
	q.ID = 0
	_, err := f.d.queue.CreateEntry(t.Context(), *q)
	require.NoError(t, err)
	want, err := target.OwnerOf(*q)
	require.NoError(t, err)
	vol := target.OwnedVolume{Pool: "other", Location: "node-3", Name: "not-derived"}
	var cleanups []string
	var deletes []target.OwnedVolume
	var reconstructed int
	var attempt int
	factory := target.NewTarget
	target.NewTarget = func(tgt api.Target) (target.Target, error) {
		it, err := factory(tgt)
		require.NoError(t, err)
		m, ok := it.(*target.TargetMock)
		require.True(t, ok)
		m.CleanupVMFunc = func(_ context.Context, name string, _ target.Owner, worker bool) error {
			require.True(t, worker)
			cleanups = append(cleanups, name)
			return nil
		}

		m.CleanupCreationVolumesFunc = func(context.Context, migration.Instance, api.Placement, target.Owner, string) error {
			reconstructed++
			return nil
		}

		m.FindOwnedVolumesFunc = func(_ context.Context, owner target.Owner) ([]target.OwnedVolume, error) {
			if owner.ID != want.ID {
				return nil, nil
			}

			attempt++
			switch attempt {
			case 1:
				return nil, target.ErrInspectionIncomplete
			case 2:
				return nil, context.DeadlineExceeded
			default:
				return []target.OwnedVolume{vol}, nil
			}
		}

		m.DeleteOwnedVolumeFunc = func(_ context.Context, owner target.Owner, v target.OwnedVolume) error {
			require.Equal(t, want, owner)
			deletes = append(deletes, v)
			if attempt == 3 {
				return errors.New("member down")
			}

			return target.ErrOwnershipRefused
		}

		return m, nil
	}

	for _, force := range []string{"0", "1", "1"} {
		require.Equal(t, 500, f.resetBatch(t, force))
		require.Equal(t, 7, f.entry(t, f.vm1).Obligations)
		require.True(t, f.entry(t, f.vm2).ResetDone())
		require.Equal(t, 1, f.powerOns)
		require.True(t, currentBatch(t, f.d).ResetSince.Valid)
		require.Zero(t, f.d.owners.Len())
	}

	// Reconciliation must use the same replay and finish in this very pass.
	now = now.Add(sourceRestoreSettle)
	f.pass(t)
	require.Equal(t, []string{"vm2", "vm1", "vm1", "vm1", "vm1"}, cleanups)
	require.Equal(t, len(cleanups), reconstructed)
	require.Equal(t, []target.OwnedVolume{vol, vol}, deletes)
	b := currentBatch(t, f.d)
	require.Equal(t, api.BATCHSTATUS_DEFINED, b.Status)
	require.False(t, b.ResetSince.Valid)
	require.True(t, b.StartDate.IsZero())
	entries, err := f.d.queue.GetAllByBatch(t.Context(), "b1")
	require.NoError(t, err)
	require.Empty(t, entries)
	require.Zero(t, f.d.owners.Len())
}

func TestResetFinishedOffline(t *testing.T) {
	f := newWatchdogFixture(t)
	for _, id := range []uuid.UUID{f.vm1, f.vm2} {
		f.setEntry(t, id, api.MIGRATIONSTATUS_FINISHED, migration.IMPORTSTAGE_COMPLETE, true)
	}

	calls := 0
	target.NewTarget = func(api.Target) (target.Target, error) {
		calls++
		return nil, errors.New("offline")
	}

	require.Equal(t, 200, f.resetBatch(t, "1"))
	require.Zero(t, calls)
	require.Zero(t, f.sourceConnects)
	require.Zero(t, f.d.owners.Len())
}

func TestResetFinalizerErrorTargetOffline(t *testing.T) {
	const warning = "target configured; verify manually: finish write failed"
	for _, tc := range []struct {
		force string
		want  int
	}{
		{"0", 7},
		{"1", 5},
	} {
		t.Run("force="+tc.force, func(t *testing.T) {
			f := newWatchdogFixture(t)
			f.setEntry(t, f.vm1, api.MIGRATIONSTATUS_FINISHED, migration.IMPORTSTAGE_COMPLETE, false)
			f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_ERROR, migration.IMPORTSTAGE_BACKGROUND, true)
			q := f.entry(t, f.vm2)
			q.MigrationStatusMessage = warning
			require.NoError(t, f.d.queue.Update(t.Context(), q))

			factory := target.NewTarget
			target.NewTarget = func(tgt api.Target) (target.Target, error) {
				it, err := factory(tgt)
				require.NoError(t, err)
				mock, ok := it.(*target.TargetMock)
				require.True(t, ok)
				mock.ConnectFunc = func(context.Context) error {
					f.targetConnects++
					return errors.New("offline")
				}

				return mock, nil
			}

			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/:reset?force="+tc.force, nil)
			req.SetPathValue("name", "b1")
			rec := httptest.NewRecorder()
			require.NoError(t, batchResetPost(f.d, req).Render(rec))
			require.Equal(t, http.StatusInternalServerError, rec.Code)
			require.Contains(t, rec.Body.String(), "Batch reset incomplete")
			require.Contains(t, rec.Body.String(), "offline")

			q = f.entry(t, f.vm2)
			require.Equal(t, api.MIGRATIONSTATUS_CANCELED, q.MigrationStatus)
			require.Equal(t, tc.want, q.Obligations)
			require.Equal(t, warning, q.MigrationStatusMessage)
			require.True(t, currentBatch(t, f.d).ResetSince.Valid)
			require.Equal(t, 1, f.targetConnects)
			require.Zero(t, f.sourceConnects)
			require.Zero(t, f.powerOns)
			require.Zero(t, f.d.owners.Len())
		})
	}
}

func TestResetRefusals(t *testing.T) {
	f := newWatchdogFixture(t)
	ctx, d := t.Context(), f.d
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_CANCELED, migration.IMPORTSTAGE_BACKGROUND, false)
	plan, err := d.queue.PrepareRetry(ctx, f.vm2, d.network)
	require.NoError(t, err)
	r := reserveReset(t, d, false)
	require.NoError(t, r.Members()[1].Complete(ctx, migration.CleanupOwed|migration.RequireWorkerVolume, ""))
	id := map[string]string{"uuid": f.vm2.String()}
	batch := map[string]string{"name": "b1"}
	for _, code := range []int{503, 400} {
		if code == 400 {
			r.Release()
		}

		check := func(err error) {
			t.Helper()
			require.Equal(t, code, response.SmartError(err).Code())
			if code == 400 {
				require.ErrorIs(t, err, migration.ErrOperationNotPermitted)
				require.ErrorContains(t, err, "run the reset again")
			} else {
				require.ErrorIs(t, err, migration.ErrEntryBusy)
			}
		}

		_, err = d.batch.StartBatchByName(ctx, "b1", d.window, d.network, d.queue)
		check(err)
		_, err = d.batch.StopBatchByName(ctx, "b1")
		check(err)
		check(d.batch.Update(ctx, d.queue, "b1", currentBatch(t, d)))
		_, err = d.queue.ApplyRetry(ctx, plan, d.network)
		check(err)
		_, err = d.queue.CreateEntry(ctx, *f.entry(t, f.vm2))
		check(err)
		check(d.instance.DeleteByUUID(ctx, f.vm2))
		require.Equal(t, code, render(t, batchPut, d, "PUT", "/b1", "{}", batch))
		require.Equal(t, code, render(t, batchDelete, d, "DELETE", "/b1", "", batch))
		require.Equal(t, code, render(t, queueRetry, d, "POST", "/:retry", "", id))
		require.Equal(t, code, render(t, queueResolve, d, "POST", "/:resolve", "", id))
		require.Equal(t, code, f.cancelMember(t, "0"))
		require.Equal(t, code, render(t, queueDelete, d, "DELETE", "/queue", "", id))
		require.Equal(t, code, render(t, instanceOverrideDelete, d, "DELETE", "/override", "", id))
		require.Equal(t, code, render(t, instanceOverridePut, d, "PUT", "/override", `{"name":"new"}`, id))
		require.Equal(t, code, render(t, instanceOverridePut, d, "PUT", "/override", `{"started_after_migration":true}`, id))
	}

	require.Zero(t, d.owners.Len())
}

func TestResetDuringCreationAdmission(t *testing.T) {
	f := newAdmissionFixture(t, "")
	f.source(t, "src", admissionNoLimitSource)
	f.batch(t, "b", time.Time{})
	id := f.vm(t, "vm", "src", "b", true)
	f.placeDisk(t, id, "vm")
	ctx, d := t.Context(), f.d
	state, err := d.queueHandler.GetMigrationState(ctx, api.BATCHSTATUS_RUNNING, api.MIGRATIONSTATUS_WAITING)
	require.NoError(t, err)
	require.Contains(t, state["b"].Instances, id)

	reading := make(chan struct{})
	resume := make(chan struct{})
	read := readPoolSpaces
	t.Cleanup(func() { readPoolSpaces = read })
	readPoolSpaces = func(ctx context.Context, tgt migration.Target, pools []string) ([]migration.PoolSpace, error) {
		close(reading)
		<-resume
		return read(ctx, tgt, pools)
	}

	done := make(chan error, 1)
	go func() {
		creators, err := d.admitCreations(ctx, state)
		for _, owner := range creators {
			d.owners.Release(owner)
		}

		done <- err
	}()

	select {
	case <-reading:
	case err = <-done:
		t.Fatalf("admission skipped the pool read: %v", err)
	}

	// Simulate interruption after commit. The stale admission sees no live owner.
	workerLock.Lock()
	r, err := d.resets.Begin(ctx, "b", false)
	workerLock.Unlock()
	if r != nil {
		r.Release()
	}

	close(resume)
	require.NoError(t, <-done)
	require.NoError(t, err)
	require.NotNil(t, r)
	f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, id)
	require.NotContains(t, state["b"].Instances, id)
	require.NoError(t, d.beginImports(ctx, true))
	f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, id)
	require.Zero(t, d.owners.Len())
}

func TestResetSkipsFinalizerDeadlineAndRecovery(t *testing.T) {
	f := newWatchdogFixture(t)
	ctx, d := t.Context(), f.d
	f.setEntry(t, f.vm1, api.MIGRATIONSTATUS_WORKER_DONE, migration.IMPORTSTAGE_COMPLETE, false)
	q := f.expiredFinalImport(t, true)
	state, err := d.queueHandler.GetMigrationState(ctx, api.BATCHSTATUS_RUNNING, api.MIGRATIONSTATUS_FINAL_IMPORT)
	require.NoError(t, err)
	reserveReset(t, d, true).Release()
	require.NoError(t, d.finalizeCompleteInstances(ctx))
	f.silent(t, f.vm2, 16*time.Minute, true)
	f.pass(t)
	cmd, err := issueTestCommand(ctx, d.queue, f.vm2)
	require.NoError(t, err)
	require.Equal(t, api.WORKERCOMMAND_IDLE, cmd.Command)

	owners, err := d.queue.AcquireEntries(ctx, migration.OwnerFinalize, f.vm2)
	require.NoError(t, err)
	err = d.resetQueueEntry(ctx, f.vm2, state["b1"], owners[0])
	d.queue.ReleaseEntries(owners)
	require.ErrorIs(t, err, errDeadlineChanged)
	require.Equal(t, q, f.entry(t, f.vm2))
	require.Equal(t, api.MIGRATIONSTATUS_WORKER_DONE, f.entry(t, f.vm1).MigrationStatus)
	require.Zero(t, f.targetConnects)
	require.Zero(t, f.sourceConnects)
	require.Zero(t, d.owners.Len())
}

func TestResetStopFailureAndRetry(t *testing.T) {
	f := newWatchdogFixture(t)
	f.setEntry(t, f.vm1, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, false)
	f.vm.execErr = errors.New("stop failed")
	f.vm.onStop = func() {
		require.Equal(t, 2, f.d.owners.Len())
		require.ErrorIs(t, f.d.owners.Busy(f.vm2), migration.ErrEntryBusy)
	}

	q := f.entry(t, f.vm2)
	q.MigrationStatus = api.MIGRATIONSTATUS_WAITING
	q.Placement.Running = true
	q.FinalPowerCheckPending = true
	require.NoError(t, f.d.queue.Update(t.Context(), q))
	require.Equal(t, 500, f.resetBatch(t, "1"))
	require.Equal(t, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, f.entry(t, f.vm1).MigrationStatus)
	require.True(t, f.entry(t, f.vm2).ResetDone())
	require.Zero(t, f.powerOns)
	require.Zero(t, f.d.owners.Len())
	f.vm.execErr = nil
	require.Equal(t, 200, f.resetBatch(t, "1"))
	require.Len(t, f.vm.execs, 2)
	require.Equal(t, api.BATCHSTATUS_DEFINED, currentBatch(t, f.d).Status)
	require.Zero(t, f.d.owners.Len())
}

func TestResetFinalTransactionRechecksAttempt(t *testing.T) {
	f := newWatchdogFixture(t)
	ctx, d := t.Context(), f.d
	for _, id := range []uuid.UUID{f.vm1, f.vm2} {
		f.setEntry(t, id, api.MIGRATIONSTATUS_FINISHED, migration.IMPORTSTAGE_COMPLETE, false)
	}

	r := reserveReset(t, d, true)
	f.pass(t)
	q := f.entry(t, f.vm1)
	old := q.SecretToken
	q.SecretToken = uuid.New()
	require.NoError(t, d.queue.Update(ctx, q))
	_, err := r.Finish(ctx)
	require.ErrorIs(t, err, migration.ErrOperationNotPermitted)
	q.SecretToken = old
	require.NoError(t, d.queue.Update(ctx, q))
	r.Release()
	_, err = r.Finish(ctx)
	require.ErrorIs(t, err, migration.ErrOperationNotPermitted)
	require.True(t, currentBatch(t, d).ResetSince.Valid)
	f.pass(t)
	require.Equal(t, api.BATCHSTATUS_DEFINED, currentBatch(t, d).Status)
	require.Zero(t, d.owners.Len())
}

// A kept VM suppresses the restore in the database before the slow volume replay starts: an inspection that ends the
// budget leaves no restore owed next to a VM that may run (#144 section 7 step 4 (ii), section 8 step 4).
func TestResetUncertainSuppressesRestoreBeforeReplay(t *testing.T) {
	f := newWatchdogFixture(t)
	f.setEntry(t, f.vm1, api.MIGRATIONSTATUS_FINISHED, migration.IMPORTSTAGE_COMPLETE, false)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_BACKGROUND, true)
	var replays int
	factory := target.NewTarget
	t.Cleanup(func() { target.NewTarget = factory })
	target.NewTarget = func(tgt api.Target) (target.Target, error) {
		it, err := factory(tgt)
		if err != nil {
			return nil, err
		}

		m, ok := it.(*target.TargetMock)
		if !ok {
			return nil, errors.New("not a target mock")
		}

		m.CleanupVMFunc = func(_ context.Context, name string, _ target.Owner, _ bool) error {
			return fmt.Errorf("Instance %q belongs to another attempt: %w", name, target.ErrOwnershipRefused)
		}

		m.FindOwnedVolumesFunc = func(context.Context, target.Owner) ([]target.OwnedVolume, error) {
			replays++
			q := f.entry(t, f.vm2)
			require.Zero(t, q.Obligations&migration.RestoreOwed, "the restore is still owed while the replay runs")
			require.Contains(t, q.MigrationStatusMessage, "target state uncertain")
			return nil, target.ErrInspectionIncomplete
		}

		return m, nil
	}

	require.Equal(t, 500, f.resetBatch(t, "0"))
	require.Equal(t, 1, replays)
	require.Equal(t, migration.CleanupOwed|migration.RequireWorkerVolume, f.entry(t, f.vm2).Obligations)
	require.Zero(t, f.powerOns)
	require.Zero(t, f.d.owners.Len())
}
