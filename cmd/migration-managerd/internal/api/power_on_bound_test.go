package api

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// Call the returned check as soon as the finalizer or reset returns.
func expectPowerOnTimeout(t *testing.T, inst migration.Instance) func() {
	t.Helper()

	const timeout = 3 * time.Minute
	var calls []deadlineCall
	var restart *source.SourceMock
	useSource(t, func(connect, disconnect func(context.Context) error) *source.SourceMock {
		mock := &source.SourceMock{
			TimeoutFunc: func() time.Duration { return timeout },
			ConnectFunc: func(ctx context.Context) error {
				// Reusing the login deadline would shorten the power-on by one second.
				time.Sleep(time.Second)
				return connect(ctx)
			},
			DisconnectFunc: disconnect,
			GetAllVMsFunc: func(context.Context, ...string) (migration.Instances, migration.Networks, migration.Warnings, error) {
				return migration.Instances{inst}, nil, nil, nil
			},
		}

		mock.PowerOnVMFunc = func(ctx context.Context, id uuid.UUID) error {
			restart = mock
			call := recordDeadline(ctx, "PowerOnVM")
			calls = append(calls, call)
			if id != inst.UUID {
				t.Errorf("PowerOnVM got %s, want %s", id, inst.UUID)
			}

			// The finalizer runs this on a worker goroutine. Fail without blocking on an unbounded context.
			if !call.ok || call.err != nil || call.deadline.Sub(call.at) != timeout {
				err := fmt.Errorf("PowerOnVM needs a live deadline of %v, got %v (err %v)", call.at.Add(timeout), call.deadline, call.err)
				t.Error(err)
				return err
			}

			<-ctx.Done()
			return ctx.Err()
		}

		return mock
	})

	return func() {
		t.Helper()
		require.Len(t, calls, 1)
		require.Equal(t, timeout, time.Since(calls[0].at))
		require.ErrorIs(t, calls[0].ctxErr(), context.DeadlineExceeded)
		require.Len(t, restart.DisconnectCalls(), 1)
	}
}

func TestFinalizeRevertPowerOnTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newPostMigrationFixture(t, true, 1)
		t.Cleanup(func() { require.NoError(t, f.d.db.Close()) })

		f.d.instance.RecordPostMigrationRetry(f.inst.UUID)
		failure := errors.New("configuration failed")
		f.set = func() error { return failure }

		checkPowerOn := expectPowerOnTimeout(t, f.inst)

		err := f.d.finalizeCompleteInstances(t.Context())
		checkPowerOn()
		require.NoError(t, err)
		require.Zero(t, f.d.owners.Len())

		q, err := f.d.queue.GetByInstanceUUID(t.Context(), f.inst.UUID)
		require.NoError(t, err)
		require.Equal(t, api.MIGRATIONSTATUS_ERROR, q.MigrationStatus)
		want := fmt.Sprintf("Failed to update post-migration config for instance %q in %q: %v", f.inst.GetName(), f.q.Placement.TargetName, failure)
		require.Equal(t, want, q.MigrationStatusMessage)
		require.Zero(t, q.Obligations)
	})
}

func TestResetQueueEntryPowerOnTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newWatchdogFixture(t)
		t.Cleanup(func() { require.NoError(t, f.d.db.Close()) })

		ctx, d, id := t.Context(), f.d, f.vm2
		before := f.expiredFinalImport(t, true)
		states, err := d.queueHandler.GetMigrationState(ctx, api.BATCHSTATUS_RUNNING, api.MIGRATIONSTATUS_FINAL_IMPORT)
		require.NoError(t, err)
		state := states[before.BatchName]
		require.Contains(t, state.QueueEntries, id)

		owner, err := d.owners.TryAcquire(id, migration.OwnerFinalize)
		require.NoError(t, err)
		defer d.owners.Release(owner)

		checkPowerOn := expectPowerOnTimeout(t, state.Instances[id])
		err = d.resetQueueEntry(ctx, id, state, owner)
		checkPowerOn()
		require.ErrorIs(t, err, context.DeadlineExceeded)
		want := fmt.Sprintf("Failed to restart VM on source %q for next migration window: %v", state.Sources[id].Name, context.DeadlineExceeded)
		require.EqualError(t, err, want)
		require.Equal(t, before, f.entry(t, id))
		require.Zero(t, f.targetConnects)
		require.Empty(t, f.vm.execs)
	})
}
