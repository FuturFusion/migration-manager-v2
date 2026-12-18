package migration_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/shared/api"
)

type reopenCursors struct {
	cursorStub
	invalidate func(int64, string) error
}

func (c reopenCursors) Invalidate(_ context.Context, id int64, value string) error {
	return c.invalidate(id, value)
}

type reopenFixture struct {
	queue      migration.QueueService
	networks   *NetworkServiceMock
	owners     *migration.EntryOwners
	batch      migration.Batch
	entry      migration.QueueEntry
	placements int
	calls      []string
	cursorErr  error
	queueErr   error
	parentErr  error
}

func newReopenFixture(t *testing.T, status api.BatchStatusType, windows migration.Windows) *reopenFixture {
	t.Helper()
	f := &reopenFixture{
		owners: migration.NewEntryOwners(),
		batch:  migration.Batch{Name: "nightly", Status: status, StatusMessage: "previous result"},
		entry: migration.QueueEntry{
			ID:                     17,
			InstanceUUID:           uuidA,
			BatchName:              "nightly",
			MigrationStatus:        api.MIGRATIONSTATUS_CANCELED,
			MigrationStatusMessage: "old result",
			ImportStage:            migration.IMPORTSTAGE_FINAL,
			SecretToken:            uuid.New(),
			MigrationWindowName:    sql.NullString{String: "old", Valid: true},
			BackgroundPasses:       3,
			LastPassChangedBytes:   sql.NullInt64{Int64: 42, Valid: true},
			FinalGuardDiverted:     true,
			FinalRestoreSuppressed: true,
			FailedExecutionID:      uuid.NewString(),
			FailedCommand:          api.WORKERCOMMAND_IMPORT_DISKS,
			Placement:              api.Placement{TargetName: "old"},
		},
	}

	f.batch.Config.RestrictionOverrides = api.InstanceRestrictionOverride{AllowUnknownOS: true, AllowNoIPv4: true, AllowNoBackgroundImport: true, AllowExistingSnapshots: true}

	inst := migration.Instance{UUID: uuidA, Source: "src", SourceType: api.SOURCETYPE_VMWARE}
	inst.Properties.Name = "vm1"

	batches := &BatchServiceMock{
		GetByNameFunc: func(context.Context, string) (*migration.Batch, error) {
			b := f.batch
			return &b, nil
		},
		DeterminePlacementFunc: func(context.Context, migration.Instance, migration.Networks, migration.Batch, migration.Windows) (*api.Placement, error) {
			f.placements++
			return &api.Placement{TargetName: "new"}, nil
		},
		UpdateStatusByNameFunc: func(_ context.Context, name string, status api.BatchStatusType, message string) (*migration.Batch, error) {
			f.calls = append(f.calls, "parent")
			require.Equal(t, "nightly", name)
			require.Equal(t, api.BATCHSTATUS_RUNNING, status)
			require.Equal(t, "Running", message)
			if f.parentErr != nil {
				return nil, f.parentErr
			}

			f.batch.Status, f.batch.StatusMessage = status, message
			return &f.batch, nil
		},
	}

	instances := &InstanceServiceMock{
		GetByUUIDFunc: func(context.Context, uuid.UUID) (*migration.Instance, error) {
			return &inst, nil
		},
	}

	windowSvc := &WindowServiceMock{
		GetAllByBatchFunc: func(context.Context, string) (migration.Windows, error) {
			return windows, nil
		},
	}

	f.networks = &NetworkServiceMock{
		GetAllBySourceFunc: func(context.Context, string) (migration.Networks, error) {
			return nil, nil
		},
	}

	cursors := reopenCursors{invalidate: func(id int64, value string) error {
		f.calls = append(f.calls, "cursor")
		require.Equal(t, f.entry.ID, id)
		require.Empty(t, value)
		return f.cursorErr
	}}
	repo := progressRepo(&f.entry)
	update := repo.UpdateFunc
	repo.UpdateFunc = func(ctx context.Context, q migration.QueueEntry) error {
		f.calls = append(f.calls, "queue")
		if f.queueErr != nil {
			return f.queueErr
		}

		return update(ctx, q)
	}

	f.queue = migration.NewQueueService(repo, cursors, batches, instances, nil, nil, windowSvc, migration.WithQueueEntryOwners(f.owners))
	return f
}

func (f *reopenFixture) prepare(t *testing.T) *migration.RetryPlan {
	t.Helper()
	plan, err := f.queue.PrepareRetry(t.Context(), f.entry.InstanceUUID, f.networks)
	require.NoError(t, err)
	require.Equal(t, 1, f.placements)
	require.Empty(t, f.calls)
	return plan
}

func invalidReopenWindow() migration.Window {
	return migration.Window{Name: "backwards", Start: time.Unix(200, 0).UTC(), End: time.Unix(100, 0).UTC()}
}

func datedReopenWindow(name string, year int) migration.Window {
	start := time.Date(year, time.January, 1, 0, 0, 0, 0, time.UTC)
	return migration.Window{Name: name, Start: start, End: start.Add(time.Hour)}
}

func TestApplyRetryReopensFinishedBatch(t *testing.T) {
	good := migration.Window{Name: "open"}
	bad := invalidReopenWindow()
	future := datedReopenWindow("future", 2100)
	for _, tc := range []struct {
		name    string
		windows migration.Windows
	}{
		{"empty", migration.Windows{}},
		{"valid", migration.Windows{good}},
		{"future", migration.Windows{future}},
		{"mixed", migration.Windows{bad, good}},
		{"expired and future", migration.Windows{datedReopenWindow("expired", 2000), future}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, tc.windows.HasValidWindow())
			f := newReopenFixture(t, api.BATCHSTATUS_FINISHED, tc.windows)
			f.entry.FinalPowerCheckPending = true
			old := f.entry.SecretToken
			plan := f.prepare(t)
			q, err := f.queue.ApplyRetry(t.Context(), plan, f.networks)
			require.NoError(t, err)
			require.Equal(t, []string{"cursor", "queue", "parent"}, f.calls)
			require.Equal(t, api.BATCHSTATUS_RUNNING, f.batch.Status)
			require.Equal(t, "Running", f.batch.StatusMessage)
			require.Equal(t, f.entry, *q)
			require.Equal(t, api.MIGRATIONSTATUS_WAITING, q.MigrationStatus)
			require.Equal(t, "Performing initial migration checks", q.MigrationStatusMessage)
			require.NotEqual(t, old, q.SecretToken)
			require.NotEqual(t, uuid.Nil, q.SecretToken)
			require.Equal(t, migration.IMPORTSTAGE_BACKGROUND, q.ImportStage)
			require.Equal(t, api.Placement{TargetName: "new"}, q.Placement)
			require.Zero(t, q.MigrationWindowName)
			require.Zero(t, q.BackgroundPasses)
			require.Zero(t, q.LastPassChangedBytes)
			require.False(t, q.FinalGuardDiverted)
			require.False(t, q.FinalPowerCheckPending)
			require.False(t, q.FinalRestoreSuppressed)
			require.Empty(t, q.FailedExecutionID)
			require.Equal(t, api.WORKERCOMMAND_UNKNOWN, q.FailedCommand)
		})
	}
}

func TestApplyRetryLeavesOtherParentStatuses(t *testing.T) {
	for _, status := range []api.BatchStatusType{api.BATCHSTATUS_RUNNING, api.BATCHSTATUS_STOPPED, api.BATCHSTATUS_ERROR, api.BATCHSTATUS_DEFINED} {
		t.Run(string(status), func(t *testing.T) {
			windows := migration.Windows{invalidReopenWindow()}
			require.Error(t, windows.HasValidWindow())
			f := newReopenFixture(t, status, windows)
			before := f.batch
			plan := f.prepare(t)
			q, err := f.queue.ApplyRetry(t.Context(), plan, f.networks)
			require.NoError(t, err)
			require.NotNil(t, q)
			require.Equal(t, []string{"cursor", "queue"}, f.calls)
			require.Equal(t, api.MIGRATIONSTATUS_WAITING, f.entry.MigrationStatus)
			require.Equal(t, before, f.batch)
		})
	}
}

func TestApplyRetryRejectsInvalidReopenWindows(t *testing.T) {
	for _, w := range []migration.Window{invalidReopenWindow(), datedReopenWindow("expired", 2000)} {
		t.Run(w.Name, func(t *testing.T) {
			checkRejectedReopenWindow(t, w)
		})
	}
}

func checkRejectedReopenWindow(t *testing.T, w migration.Window) {
	t.Helper()
	windows := migration.Windows{w}
	require.EqualError(t, windows.HasValidWindow(), "No valid migration windows found")
	f := newReopenFixture(t, api.BATCHSTATUS_FINISHED, windows)
	before := f.entry
	plan := f.prepare(t)
	f.batch.StatusMessage = "changed"
	q, err := f.queue.ApplyRetry(t.Context(), plan, f.networks)
	require.Nil(t, q)
	require.ErrorIs(t, err, migration.ErrOperationNotPermitted)
	require.ErrorContains(t, err, "or its placement inputs changed, try again")
	require.Empty(t, f.calls)

	f.batch.StatusMessage = "previous result"
	q, err = f.queue.ApplyRetry(t.Context(), plan, f.networks)
	require.Nil(t, q)
	require.ErrorIs(t, err, migration.ErrOperationNotPermitted)
	require.EqualError(t, err, `Cannot reopen batch "nightly" with invalid migration windows: No valid migration windows found: Operation not permitted`)
	require.Empty(t, f.calls)
	require.Equal(t, before, f.entry)
}

func TestRetryRequiresCanceledEntry(t *testing.T) {
	for _, status := range []api.MigrationStatusType{api.MIGRATIONSTATUS_ERROR, api.MIGRATIONSTATUS_FINISHED} {
		t.Run(string(status), func(t *testing.T) {
			f := newReopenFixture(t, api.BATCHSTATUS_FINISHED, nil)
			f.entry.MigrationStatus = status
			plan, err := f.queue.PrepareRetry(t.Context(), f.entry.InstanceUUID, f.networks)
			require.Nil(t, plan)
			require.EqualError(t, err, fmt.Sprintf("Queue entry %q has not been cancelled and cleaned up", f.entry.InstanceUUID))
			require.Zero(t, f.placements)
			require.Empty(t, f.calls)
			require.Equal(t, status, f.entry.MigrationStatus)
		})
	}
}

func TestApplyRetryRejectsPlanAfterAnotherReopen(t *testing.T) {
	f := newReopenFixture(t, api.BATCHSTATUS_FINISHED, nil)
	plan := f.prepare(t)
	f.batch.Status = api.BATCHSTATUS_RUNNING
	f.batch.StatusMessage = "Running"

	q, err := f.queue.ApplyRetry(t.Context(), plan, f.networks)
	require.Nil(t, q)
	require.ErrorIs(t, err, migration.ErrOperationNotPermitted)
	require.EqualError(t, err, fmt.Sprintf("Queue entry %q or its placement inputs changed, try again: %v", f.entry.InstanceUUID, migration.ErrOperationNotPermitted))
	require.Empty(t, f.calls)
	require.Equal(t, api.MIGRATIONSTATUS_CANCELED, f.entry.MigrationStatus)
}

func TestApplyRetryPreservesMutationChecksBeforeReopen(t *testing.T) {
	for _, change := range []string{"owner", "reset", "obligation"} {
		t.Run(change, func(t *testing.T) {
			f := newReopenFixture(t, api.BATCHSTATUS_FINISHED, migration.Windows{invalidReopenWindow()})
			plan := f.prepare(t)
			want := migration.ErrOperationNotPermitted
			switch change {
			case "owner":
				owner, err := f.owners.TryAcquire(f.entry.InstanceUUID, migration.OwnerCancel)
				require.NoError(t, err)
				defer f.owners.Release(owner)
				want = migration.ErrEntryBusy
			case "reset":
				f.batch.ResetSince.Valid = true
			case "obligation":
				f.entry.Obligations = migration.CleanupOwed
			}

			q, err := f.queue.ApplyRetry(t.Context(), plan, f.networks)
			require.Nil(t, q)
			require.ErrorIs(t, err, want)
			require.NotContains(t, err.Error(), "invalid migration windows")
			require.NotContains(t, err.Error(), "placement inputs changed")
			require.Empty(t, f.calls)
		})
	}
}

func TestApplyRetryPropagatesReopenFailure(t *testing.T) {
	f := newReopenFixture(t, api.BATCHSTATUS_FINISHED, nil)
	f.parentErr = errors.New("write failed")
	plan := f.prepare(t)
	q, err := f.queue.ApplyRetry(t.Context(), plan, f.networks)
	require.Nil(t, q)
	require.ErrorIs(t, err, f.parentErr)
	require.EqualError(t, err, `Failed to reopen batch "nightly": write failed`)
	require.Equal(t, []string{"cursor", "queue", "parent"}, f.calls)
	require.NotEqual(t, api.MIGRATIONSTATUS_CANCELED, f.entry.MigrationStatus)
}

func TestApplyRetryDoesNotReopenAfterQueueFailure(t *testing.T) {
	for _, step := range []string{"cursor", "queue"} {
		t.Run(step, func(t *testing.T) {
			f := newReopenFixture(t, api.BATCHSTATUS_FINISHED, nil)
			failure := errors.New("write failed")
			calls := []string{"cursor"}
			if step == "cursor" {
				f.cursorErr = failure
			} else {
				f.queueErr = failure
				calls = append(calls, "queue")
			}

			plan := f.prepare(t)
			q, err := f.queue.ApplyRetry(t.Context(), plan, f.networks)
			require.Nil(t, q)
			require.ErrorIs(t, err, failure)
			require.Equal(t, calls, f.calls)
			require.Equal(t, api.MIGRATIONSTATUS_CANCELED, f.entry.MigrationStatus)
		})
	}
}
