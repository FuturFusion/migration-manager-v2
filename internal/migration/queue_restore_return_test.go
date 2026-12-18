package migration_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migratekit/vmware"
	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/migration/repo/mock"
	"github.com/FuturFusion/migration-manager/internal/testing/boom"
	"github.com/FuturFusion/migration-manager/internal/transaction"
	"github.com/FuturFusion/migration-manager/shared/api"
)

const (
	restoreLogMessage = "Queued one corrective background pass after source restore"
	restoreChangeID   = "52 54 00 12 34 56 78 9a-bc de f0 12 34 56 78 9a/1"
)

type restoreContact struct {
	updates    []uuid.UUID
	heartbeats int
}

func (c *restoreContact) RecordWorkerUpdate(id uuid.UUID) {
	c.updates = append(c.updates, id)
}

func (c *restoreContact) RecordWorkerHeartbeat(uuid.UUID) {
	c.heartbeats++
}

type restoreFixture struct {
	migration.CursorRepo
	t       *testing.T
	repo    *mock.QueueRepoMock
	owners  *migration.EntryOwners
	contact restoreContact
	log     bytes.Buffer

	seen     migration.QueueEntry
	row      migration.QueueEntry
	kind     migration.OwnerKind
	batch    migration.Batch
	instance migration.Instance
	cursor   migration.QueueCursor
	disks    map[string]string

	tx     context.Context
	steps  []string
	fail   string
	writes int
}

func newRestoreFixture(t *testing.T) *restoreFixture {
	t.Helper()
	f := &restoreFixture{
		t:      t,
		owners: migration.NewEntryOwners(),
		kind:   migration.OwnerRecovery,
		cursor: migration.QueueCursor{Generation: "g1"},
		disks:  map[string]string{},
	}

	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&f.log, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })

	f.row = migration.QueueEntry{
		ID:                     41,
		InstanceUUID:           uuidA,
		BatchName:              "one",
		SecretToken:            uuid.UUID{0xf1, 0x21},
		MigrationStatus:        api.MIGRATIONSTATUS_ERROR,
		MigrationStatusMessage: "transport interrupted",
		ImportStage:            migration.IMPORTSTAGE_FINAL,
		LastWorkerStatus:       api.WORKERRESPONSE_FAILED,
		FailedExecutionID:      "F1",
		FailedCommand:          api.WORKERCOMMAND_FINALIZE_IMPORT,
		Obligations:            migration.RestoreOwed,
		BackgroundPasses:       1,
		LastBackgroundSync:     time.Unix(100, 0).UTC(),
		LastPassChangedBytes:   sql.NullInt64{Int64: 42, Valid: true},
		MigrationWindowName:    sql.NullString{String: "cutover", Valid: true},
	}

	f.row.Placement.Running = true
	f.row.Placement.TargetName = "target"
	f.seen = f.row
	f.batch.Name = f.row.BatchName
	f.batch.Status = api.BATCHSTATUS_RUNNING
	f.instance.UUID = uuidA
	f.instance.Source = "source"
	f.instance.Properties = api.InstanceProperties{BackgroundImport: true, Disks: []api.InstancePropertiesDisk{{Name: "disk-0", Supported: true, BackgroundImportVerified: true}}}
	require.Len(t, f.instance.Properties.Disks, 1)
	require.Equal(t, "disk-0", f.instance.Properties.Disks[0].Name)
	require.True(t, f.instance.Properties.SupportsBackgroundImport())

	f.repo = &mock.QueueRepoMock{
		GetByInstanceUUIDFunc: func(ctx context.Context, id uuid.UUID) (*migration.QueueEntry, error) {
			require.Equal(t, uuidA, id)
			require.True(t, transaction.InTransaction(ctx), "the queue read ran outside a transaction")
			f.tx = ctx
			q := f.row
			return &q, f.step(ctx, "queue")
		},
		UpdateFunc: func(ctx context.Context, q migration.QueueEntry) error {
			f.writes++
			err := f.step(ctx, "update")
			if err == nil {
				f.row = q
			}

			return err
		},
	}

	return f
}

func (f *restoreFixture) step(ctx context.Context, name string) error {
	f.t.Helper()
	require.Same(f.t, f.tx, ctx, "%s used a different context", name)
	f.steps = append(f.steps, name)
	if name == f.fail {
		return boom.Error
	}

	return nil
}

func (f *restoreFixture) Get(ctx context.Context, id int64) (migration.QueueCursor, error) {
	require.Equal(f.t, f.row.ID, id)
	return f.cursor, f.step(ctx, "cursor")
}

func (f *restoreFixture) Complete(ctx context.Context, id int64, generation string) (map[string]string, error) {
	require.Equal(f.t, f.row.ID, id)
	require.Equal(f.t, f.cursor.Generation, generation)
	return f.disks, f.step(ctx, "complete")
}

func (f *restoreFixture) Invalidate(context.Context, int64, string) error {
	f.t.Error("unexpected cursor invalidation")
	return boom.Error
}

func (f *restoreFixture) RecordDelivery(ctx context.Context, id int64, resend, invalidated bool) error {
	require.Equal(f.t, f.row.ID, id)
	require.False(f.t, invalidated)
	require.Equal(f.t, f.cursor.Deliveries > 0, resend)
	f.cursor.Deliveries++
	return f.step(ctx, "delivery")
}

func (f *restoreFixture) Deliveries(ctx context.Context, id int64) (int64, error) {
	require.Equal(f.t, f.row.ID, id)
	return f.cursor.Deliveries, f.step(ctx, "deliveries")
}

func (f *restoreFixture) service() migration.QueueService {
	batches := &BatchServiceMock{
		GetByNameFunc: func(ctx context.Context, name string) (*migration.Batch, error) {
			require.Equal(f.t, f.row.BatchName, name)
			b := f.batch
			return &b, f.step(ctx, "batch")
		},
	}

	instances := &InstanceServiceMock{
		GetByUUIDFunc: func(ctx context.Context, id uuid.UUID) (*migration.Instance, error) {
			require.Equal(f.t, uuidA, id)
			inst := f.instance
			return &inst, f.step(ctx, "instance")
		},
	}

	sources := &SourceServiceMock{
		GetByNameFunc: func(_ context.Context, name string) (*migration.Source, error) {
			return &migration.Source{Name: name, Properties: json.RawMessage(`{}`)}, nil
		},
	}

	targets := &TargetServiceMock{
		GetByNameFunc: func(_ context.Context, name string) (*migration.Target, error) {
			return &migration.Target{Name: name, Properties: json.RawMessage(`{}`)}, nil
		},
	}

	return migration.NewQueueService(f.repo, f, batches, instances, sources, targets, nil,
		migration.WithQueueEntryOwners(f.owners),
		migration.WithWorkerContact(func() migration.WorkerContact { return &f.contact }))
}

func (f *restoreFixture) acquire() *migration.Owner {
	f.t.Helper()
	owner, err := f.owners.TryAcquire(uuidA, f.kind)
	require.NoError(f.t, err)
	f.t.Cleanup(func() {
		if !f.owners.Holds(owner) {
			f.t.Error("CompleteErrorRestore released its caller's owner")
			return
		}

		f.owners.Release(owner)
	})
	return owner
}

func (f *restoreFixture) checkCompletion(disk string) {
	f.t.Helper()
	t := f.t
	owner := f.acquire()
	want := f.row
	want.Obligations &^= migration.RestoreOwed
	if disk != "" {
		want.MigrationStatus = api.MIGRATIONSTATUS_IDLE
		want.ImportStage = migration.IMPORTSTAGE_BACKGROUND
		want.FinalGuardDiverted = true
		want.MigrationStatusMessage = fmt.Sprintf("Final import deferred. Disk %q has no valid change-tracking cursor. The source VM was observed running. One corrective background pass is queued (1/1).", disk)
	}

	err := f.service().CompleteErrorRestore(t.Context(), owner, f.seen)
	require.NoError(t, err)
	require.True(t, f.owners.Holds(owner))
	require.Equal(t, 1, f.writes)
	require.Equal(t, want, f.row)
	require.Zero(t, f.cursor.Deliveries)
	require.Zero(t, f.contact.heartbeats)
	log := f.log.String()
	if disk == "" {
		require.Empty(t, f.contact.updates)
		require.NotContains(t, log, restoreLogMessage)
		return
	}

	require.Equal(t, []uuid.UUID{uuidA}, f.contact.updates)
	require.Equal(t, 1, strings.Count(log, restoreLogMessage))
	require.Contains(t, log, `"level":"INFO"`)
	require.Contains(t, log, `"instance":"`+uuidA.String()+`"`)
	require.Contains(t, log, `"disk":"`+disk+`"`)
}

func TestQueueService_CompleteErrorRestoreCorrectiveBackground(t *testing.T) {
	f := newRestoreFixture(t)
	f.row.SourceHost = "new-host"
	f.row.SourceHostReadAt = time.Unix(200, 0).UTC()
	f.row.ChargedHost = "old-host"
	f.row.ChargedSessions = 2
	update := f.repo.UpdateFunc
	f.repo.UpdateFunc = func(ctx context.Context, q migration.QueueEntry) error {
		require.Empty(t, f.contact.updates)
		require.NotContains(t, f.log.String(), restoreLogMessage)
		return update(ctx, q)
	}

	f.checkCompletion("disk-0")
	require.Equal(t, []string{"queue", "batch", "instance", "cursor", "complete", "update"}, f.steps)
}

func TestQueueService_CompleteErrorRestoreEligibility(t *testing.T) {
	_, err := vmware.ParseChangeID(restoreChangeID)
	require.NoError(t, err)
	command := func(cmd api.WorkerCommandType) func(*restoreFixture) {
		return func(f *restoreFixture) {
			f.seen.FailedCommand = cmd
			f.row.FailedCommand = cmd
		}
	}

	second := func(name string, supported bool) func(*restoreFixture) {
		return func(f *restoreFixture) {
			f.disks["disk-0"] = restoreChangeID
			d := f.instance.Properties.Disks[0]
			d.Name = name
			d.Supported = supported
			f.instance.Properties.Disks = append(f.instance.Properties.Disks, d)
		}
	}

	for _, tc := range []struct {
		name string
		set  func(*restoreFixture)
		disk string
	}{
		{"unrelated message", nil, "disk-0"},
		{"empty execution", func(f *restoreFixture) {
			f.row.FailedExecutionID = ""
			f.seen.FailedExecutionID = ""
		}, ""},
		{"unknown", command(api.WORKERCOMMAND_UNKNOWN), ""},
		{"import", command(api.WORKERCOMMAND_IMPORT_DISKS), ""},
		{"post", command(api.WORKERCOMMAND_POST_IMPORT), ""},
		{"cancel", func(f *restoreFixture) { f.kind = migration.OwnerCancel }, ""},
		{"reset", func(f *restoreFixture) { f.kind = migration.OwnerReset }, ""},
		{"observed pending", func(f *restoreFixture) { f.seen.FinalPowerCheckPending = true }, ""},
		{"current pending", func(f *restoreFixture) { f.row.FinalPowerCheckPending = true }, ""},
		{"observed suppressed", func(f *restoreFixture) { f.seen.FinalRestoreSuppressed = true }, ""},
		{"current suppressed", func(f *restoreFixture) { f.row.FinalRestoreSuppressed = true }, ""},
		{"cleanup", func(f *restoreFixture) { f.row.Obligations |= migration.CleanupOwed }, ""},
		{"worker volume", func(f *restoreFixture) { f.row.Obligations |= migration.RequireWorkerVolume }, ""},
		{"stopped", func(f *restoreFixture) { f.batch.Status = api.BATCHSTATUS_STOPPED }, ""},
		{"batch reset", func(f *restoreFixture) { f.batch.ResetSince.Valid = true }, ""},
		{"no passes", func(f *restoreFixture) { f.row.BackgroundPasses = 0 }, ""},
		{"full copy", func(f *restoreFixture) { f.batch.Config.AllowFullCopyAtFinalize = true }, ""},
		{"diverted", func(f *restoreFixture) { f.row.FinalGuardDiverted = true }, ""},
		{"cold", func(f *restoreFixture) {
			f.instance.Properties.BackgroundImport = false
			require.False(f.t, f.instance.Properties.SupportsBackgroundImport())
		}, ""},
		{"unverified second disk", func(f *restoreFixture) {
			second("disk-1", true)(f)
			f.instance.Properties.Disks[1].BackgroundImportVerified = false
			require.False(f.t, f.instance.Properties.SupportsBackgroundImport())
		}, ""},
		{"no generation", func(f *restoreFixture) { f.cursor.Generation = "" }, ""},
		{"preview", func(f *restoreFixture) { f.cursor.Preview = true }, ""},
		{"complete", func(f *restoreFixture) { f.disks["disk-0"] = restoreChangeID }, ""},
		{"both complete", func(f *restoreFixture) {
			second("disk-1", true)(f)
			f.disks["disk-0"] = "uuid/1"
			f.disks["disk-1"] = "uuid/2"
		}, ""},
		{"malformed", func(f *restoreFixture) { f.disks["disk-0"] = "broken" }, "disk-0"},
		{"second", second("disk-1", true), "disk-1"},
		{"unnamed", second("", true), ""},
		{"unsupported", second("disk-1", false), ""},
	} {
		name := tc.name
		if tc.disk == "" {
			name = "GUARD/" + name
		}

		t.Run(name, func(t *testing.T) {
			f := newRestoreFixture(t)
			if tc.set != nil {
				tc.set(f)
			}

			f.checkCompletion(tc.disk)
		})
	}
}

func TestQueueService_CompleteErrorRestoreStale(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*migration.QueueEntry)
	}{
		{"execution", func(q *migration.QueueEntry) { q.FailedExecutionID = "F2" }},
		{"command", func(q *migration.QueueEntry) { q.FailedCommand = api.WORKERCOMMAND_IMPORT_DISKS }},
		{"stale and diverted", func(q *migration.QueueEntry) {
			q.FailedExecutionID = "F2"
			q.FinalGuardDiverted = true
		}},
		{"GUARD/queue ID", func(q *migration.QueueEntry) { q.ID++ }},
		{"GUARD/attempt", func(q *migration.QueueEntry) { q.SecretToken = uuid.UUID{0xf2} }},
		{"GUARD/status", func(q *migration.QueueEntry) { q.MigrationStatus = api.MIGRATIONSTATUS_IDLE }},
		{"GUARD/duty", func(q *migration.QueueEntry) { q.Obligations = 0 }},
		{"GUARD/watchdog", func(q *migration.QueueEntry) { q.WorkerRecoverySince.Valid = true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newRestoreFixture(t)
			tc.change(&f.row)
			before := f.row
			err := f.service().CompleteErrorRestore(t.Context(), f.acquire(), f.seen)
			require.ErrorIs(t, err, migration.ErrOperationNotPermitted)
			require.Equal(t, []string{"queue"}, f.steps)
			f.unchanged(before)
		})
	}

	t.Run("stale cancellation", func(t *testing.T) {
		f := newRestoreFixture(t)
		f.kind = migration.OwnerCancel
		f.row.FailedExecutionID = "F2"
		before := f.row
		err := f.service().CompleteErrorRestore(t.Context(), f.acquire(), f.seen)
		require.ErrorIs(t, err, migration.ErrOperationNotPermitted)
		require.Equal(t, []string{"queue"}, f.steps)
		require.Zero(t, f.writes)
		f.unchanged(before)
	})

	for _, name := range []string{"missing", "mismatched", "released"} {
		t.Run("GUARD/"+name, func(t *testing.T) {
			f := newRestoreFixture(t)
			var owner *migration.Owner
			switch name {
			case "mismatched":
				var err error
				owner, err = f.owners.TryAcquire(f.row.SecretToken, f.kind)
				require.NoError(t, err)
				defer f.owners.Release(owner)
			case "released":
				var err error
				owner, err = f.owners.TryAcquire(uuidA, f.kind)
				require.NoError(t, err)
				f.owners.Release(owner)
			}

			err := f.service().CompleteErrorRestore(t.Context(), owner, f.seen)
			require.ErrorIs(t, err, migration.ErrEntryBusy)
			require.Empty(t, f.steps)
			f.unchanged(f.seen)
		})
	}
}

func (f *restoreFixture) unchanged(before migration.QueueEntry) {
	f.t.Helper()
	require.Equal(f.t, before, f.row)
	require.Zero(f.t, f.contact)
	require.NotContains(f.t, f.log.String(), restoreLogMessage)
}

func TestQueueService_CompleteErrorRestoreFailure(t *testing.T) {
	steps := []string{"queue", "batch", "instance", "cursor", "complete", "update"}
	for i, step := range steps {
		name := step
		if step == "queue" {
			name = "GUARD/" + step
		}

		t.Run(name, func(t *testing.T) {
			f := newRestoreFixture(t)
			f.fail = step
			err := f.service().CompleteErrorRestore(t.Context(), f.acquire(), f.seen)
			boom.ErrorIs(t, err)
			require.Equal(t, steps[:i+1], f.steps)
			if step == "update" {
				require.Equal(t, 1, f.writes)
			} else {
				require.Zero(t, f.writes)
			}

			f.unchanged(f.seen)
		})
	}
}

func TestQueueService_BackgroundProgressSameState(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status api.MigrationStatusType
		stage  migration.ImportStage
	}{
		{"wait", api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_BACKGROUND},
		{"GUARD/creating", api.MIGRATIONSTATUS_CREATING, migration.IMPORTSTAGE_BACKGROUND},
		{"GUARD/final", api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_FINAL},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := migration.QueueEntry{
				InstanceUUID:         uuidA,
				MigrationStatus:      tc.status,
				ImportStage:          tc.stage,
				BackgroundPasses:     2,
				LastPassChangedBytes: sql.NullInt64{Int64: 42, Valid: true},
				FinalGuardDiverted:   true,
			}

			svc := migration.NewQueueService(progressRepo(&q), cursorStub{}, nil, nil, nil, nil, nil)
			const message = "Waiting for other instances to finish importing"
			want := q
			want.MigrationStatus = api.MIGRATIONSTATUS_IDLE
			want.ImportStage = migration.IMPORTSTAGE_BACKGROUND
			want.MigrationStatusMessage = message
			if tc.name != "wait" {
				want.BackgroundPasses = 0
				want.LastPassChangedBytes = sql.NullInt64{}
				want.FinalGuardDiverted = false
			}

			_, err := svc.UpdateStatusByUUID(t.Context(), uuidA, api.MIGRATIONSTATUS_IDLE, message, migration.IMPORTSTAGE_BACKGROUND, nil)
			require.NoError(t, err)
			require.Equal(t, want, q)
		})
	}
}

func TestQueueService_LateOriginalFailureAfterCorrectiveReturn(t *testing.T) {
	report := api.WorkerResponse{
		Status:        api.WORKERRESPONSE_FAILED,
		Command:       api.WORKERCOMMAND_FINALIZE_IMPORT,
		ExecutionID:   "F1",
		StatusMessage: "transport interrupted",
	}

	for _, tc := range []struct {
		name   string
		status api.MigrationStatusType
		stage  migration.ImportStage
	}{
		{"returned", api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_BACKGROUND},
		{"copying", api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND},
		{"waiting", api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_FINAL},
		{"later final", api.MIGRATIONSTATUS_FINAL_IMPORT, migration.IMPORTSTAGE_FINAL},
		{"done", api.MIGRATIONSTATUS_WORKER_DONE, migration.IMPORTSTAGE_COMPLETE},
		{"GUARD/error", api.MIGRATIONSTATUS_ERROR, migration.IMPORTSTAGE_FINAL},
		{"GUARD/canceled", api.MIGRATIONSTATUS_CANCELED, migration.IMPORTSTAGE_FINAL},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newRestoreFixture(t)
			f.row.MigrationStatus = tc.status
			f.row.ImportStage = tc.stage
			f.row.Obligations = 0
			f.row.FinalGuardDiverted = true
			before := f.row
			ctx := migration.WithWorkerAttempt(t.Context(), f.row.SecretToken)
			svc := f.service()
			got, err := svc.ProcessWorkerUpdate(ctx, uuidA, report)
			require.NoError(t, err)
			require.Equal(t, before, got)
			require.Nil(t, got.Recovery)
			require.Zero(t, f.writes)
			require.Zero(t, f.owners.Len())
			f.unchanged(before)
			if tc.status == api.MIGRATIONSTATUS_FINAL_IMPORT {
				next := report
				next.Status = api.WORKERRESPONSE_RUNNING
				next.ExecutionID = "F2"
				next.StatusMessage = "second final import"
				_, err = svc.ProcessWorkerUpdate(ctx, uuidA, next)
				require.NoError(t, err)
				require.Equal(t, 1, f.writes)
				require.Equal(t, next.StatusMessage, f.row.MigrationStatusMessage)
				require.Equal(t, []uuid.UUID{uuidA}, f.contact.updates)
			}
		})
	}

	for _, name := range []string{"repeat", "GUARD/execution", "GUARD/command", "GUARD/claimed"} {
		t.Run("undiverted idle/"+name, func(t *testing.T) {
			f := newRestoreFixture(t)
			f.row.MigrationStatus = api.MIGRATIONSTATUS_IDLE
			f.row.ImportStage = migration.IMPORTSTAGE_FINAL
			f.row.Obligations = 0
			f.row.BackgroundPasses = 0
			f.row.FinalGuardDiverted = false
			r := report
			switch name {
			case "GUARD/execution":
				r.ExecutionID = "other"
			case "GUARD/command":
				r.Command = api.WORKERCOMMAND_IMPORT_DISKS
			case "GUARD/claimed":
				f.row.WorkerRecoverySince.Valid = true
			}

			before := f.row
			ctx := migration.WithWorkerAttempt(t.Context(), f.row.SecretToken)
			got, err := f.service().ProcessWorkerUpdate(ctx, uuidA, r)
			if name == "repeat" {
				require.NoError(t, err)
				require.Equal(t, before, got)
				require.Nil(t, got.Recovery)
			} else {
				require.Error(t, err)
			}

			require.Zero(t, f.writes)
			require.Zero(t, f.owners.Len())
			f.unchanged(before)
		})
	}

	for _, name := range []string{"execution", "command", "empty", "unknown", "status", "claimed", "attempt"} {
		t.Run("GUARD/"+name, func(t *testing.T) {
			f := newRestoreFixture(t)
			r := report
			token := f.row.SecretToken
			switch name {
			case "execution":
				r.ExecutionID = "other"
			case "command":
				r.Command = api.WORKERCOMMAND_IMPORT_DISKS
			case "empty":
				r.ExecutionID = ""
				f.row.FailedExecutionID = ""
			case "unknown":
				r.Command = api.WORKERCOMMAND_UNKNOWN
				f.row.FailedCommand = api.WORKERCOMMAND_UNKNOWN
			case "status":
				r.Status = api.WORKERRESPONSE_RUNNING
			case "claimed":
				f.row.WorkerRecoverySince.Valid = true
			case "attempt":
				token = uuidA
			}

			before := f.row
			ctx := migration.WithWorkerAttempt(t.Context(), token)
			_, err := f.service().ProcessWorkerUpdate(ctx, uuidA, r)
			require.Error(t, err)
			require.Zero(t, f.writes)
			f.unchanged(before)
		})
	}
}
