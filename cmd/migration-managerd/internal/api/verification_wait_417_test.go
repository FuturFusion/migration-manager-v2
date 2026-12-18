package api

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/shared/api"
)

const initialChecks417 = "Performing initial migration checks"

type verificationFixture417 struct {
	*splitFixture
	inst     migration.Instance
	writes   *refusingQueue
	verifier *source.SourceMock
}

func newVerificationFixture417(t *testing.T) *verificationFixture417 {
	t.Helper()

	f := newSplitFixture(t)
	inst := f.instance(t, "vm", "src")
	inst.Overrides.IgnoreRestrictions = false
	inst.Properties.Disks[0].BackgroundImportVerified = false

	writes := &refusingQueue{QueueService: f.d.queue}
	f.d.queue = writes
	verifier := &source.SourceMock{
		TimeoutFunc:    func() time.Duration { return time.Minute },
		ConnectFunc:    func(context.Context) error { return nil },
		DisconnectFunc: func(context.Context) error { return nil },
		VerifyBackgroundImportFunc: func(context.Context, migration.Instances) (migration.Instances, error) {
			return nil, nil
		},
	}

	installPrivilegeSource(t, func(api.Source) (source.Source, error) { return verifier, nil })

	return &verificationFixture417{splitFixture: f, inst: inst, writes: writes, verifier: verifier}
}

func (f *verificationFixture417) enqueue(t *testing.T, overrides api.InstanceRestrictionOverride, status api.MigrationStatusType, message string) {
	t.Helper()

	ctx := t.Context()
	require.NoError(t, f.d.instance.Update(ctx, &f.inst, true))
	createSnapshotBatch(t, f.d, "b1", f.inst.Properties.Location, overrides)
	_, err := f.d.batch.UpdateStatusByName(ctx, "b1", api.BATCHSTATUS_RUNNING, string(api.BATCHSTATUS_RUNNING))
	require.NoError(t, err)
	f.queue(t, f.inst, status, message)
}

func (f *verificationFixture417) reassess(t *testing.T) (*migration.QueueEntry, bool) {
	t.Helper()

	var refused []loginKey
	ready, err := f.d.reassessBlockedInstances(t.Context(), &refused)
	require.NoError(t, err)
	require.Empty(t, refused)
	q := f.entry(t, f.inst.UUID)
	require.Equal(t, migration.IMPORTSTAGE_BACKGROUND, q.ImportStage)
	require.Nil(t, q.GetWindowName())
	entry, ok := ready.Queue()[f.inst.UUID]
	if ok {
		require.Equal(t, q.MigrationStatus, entry.MigrationStatus)
		require.Equal(t, q.MigrationStatusMessage, entry.MigrationStatusMessage)
	}

	return q, ok
}

// An entry whose restrictions are overridden, and whose disks the verification leaves out, shows the verification wait
// whatever its earlier status. A later pass writes nothing more, and a verification that succeeds releases the entry
// in the same pass (#417).
func Test417ReassessmentShowsTheVerificationWait(t *testing.T) {
	batch := api.InstanceRestrictionOverride{AllowNoBackgroundImport: true}
	for _, tc := range []struct {
		name               string
		overrides          api.InstanceRestrictionOverride
		ignoreRestrictions bool
		status             api.MigrationStatusType
		message            string
	}{
		{"batch override", batch, false, api.MIGRATIONSTATUS_WAITING, initialChecks417},
		{"instance override", api.InstanceRestrictionOverride{}, true, api.MIGRATIONSTATUS_WAITING, initialChecks417},
		{"stale block", batch, false, api.MIGRATIONSTATUS_BLOCKED, "Artifact error: gone"},
		{"waiting with the wait text", batch, false, api.MIGRATIONSTATUS_WAITING, migration.VerificationWaitMessage},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newVerificationFixture417(t)
			f.inst.Overrides.IgnoreRestrictions = tc.ignoreRestrictions
			f.enqueue(t, tc.overrides, tc.status, tc.message)
			id := f.inst.UUID

			for pass := 1; pass <= 3; pass++ {
				if pass == 3 {
					f.verifier.VerifyBackgroundImportFunc = func(_ context.Context, instances migration.Instances) (migration.Instances, error) {
						return instances, nil
					}
				}

				q, ready := f.reassess(t)
				calls := f.verifier.VerifyBackgroundImportCalls()
				require.Len(t, calls, pass)
				require.Len(t, calls[pass-1].Instances, 1)
				require.Equal(t, id, calls[pass-1].Instances[0].UUID)
				stored, err := f.d.instance.GetByUUID(t.Context(), id)
				require.NoError(t, err)
				require.Equal(t, tc.ignoreRestrictions, stored.Overrides.IgnoreRestrictions)
				if pass < 3 {
					require.False(t, ready)
					require.Equal(t, api.MIGRATIONSTATUS_BLOCKED, q.MigrationStatus)
					require.Equal(t, migration.VerificationWaitMessage, q.MigrationStatusMessage)
					require.Equal(t, []uuid.UUID{id}, f.writes.statuses)
					require.False(t, stored.Properties.Disks[0].BackgroundImportVerified)
					continue
				}

				require.True(t, ready)
				require.Equal(t, api.MIGRATIONSTATUS_WAITING, q.MigrationStatus)
				require.Equal(t, "Instance has been unblocked", q.MigrationStatusMessage)
				require.Equal(t, []uuid.UUID{id, id}, f.writes.statuses)
				require.True(t, stored.Properties.Disks[0].BackgroundImportVerified)
			}
		})
	}
}

// The earlier checks keep their place before the verification wait; an entry with verified disks (the large-Windows path) is
// ready with no write and no verification; a source that cannot be read for the login check shows the wait (#417).
func Test417ReassessmentControls(t *testing.T) {
	batch := api.InstanceRestrictionOverride{AllowNoBackgroundImport: true}

	t.Run("no override", func(t *testing.T) {
		f := newVerificationFixture417(t)
		f.enqueue(t, api.InstanceRestrictionOverride{}, api.MIGRATIONSTATUS_WAITING, initialChecks417)
		q, ready := f.reassess(t)
		require.False(t, ready)
		require.Equal(t, api.MIGRATIONSTATUS_BLOCKED, q.MigrationStatus)
		require.Equal(t, "Verifying background import support", q.MigrationStatusMessage)
	})

	t.Run("existing snapshot", func(t *testing.T) {
		f := newVerificationFixture417(t)
		f.inst.Properties.Snapshots = []api.InstancePropertiesSnapshot{{Name: "nightly"}}
		f.enqueue(t, batch, api.MIGRATIONSTATUS_WAITING, initialChecks417)
		q, ready := f.reassess(t)
		require.False(t, ready)
		require.Equal(t, api.MIGRATIONSTATUS_BLOCKED, q.MigrationStatus)
		require.Contains(t, q.MigrationStatusMessage, "Warm migration is blocked")
	})

	t.Run("verified disks", func(t *testing.T) {
		f := newVerificationFixture417(t)
		f.inst.Properties.Disks[0].BackgroundImportVerified = true
		f.enqueue(t, api.InstanceRestrictionOverride{}, api.MIGRATIONSTATUS_WAITING, initialChecks417)
		q, ready := f.reassess(t)
		require.True(t, ready)
		require.Equal(t, api.MIGRATIONSTATUS_WAITING, q.MigrationStatus)
		require.Equal(t, initialChecks417, q.MigrationStatusMessage)
		require.Empty(t, f.writes.statuses)
		require.Empty(t, f.verifier.VerifyBackgroundImportCalls())
	})

	t.Run("login recheck read failure", func(t *testing.T) {
		f := newVerificationFixture417(t)
		f.enqueue(t, batch, api.MIGRATIONSTATUS_WAITING, initialChecks417)
		reads := 0
		f.d.source = workerUpdateSources{f.d.source, func(context.Context) error {
			reads++
			return errors.New("source read failed")
		}}

		q, ready := f.reassess(t)
		require.Equal(t, 1, reads)
		require.Empty(t, f.verifier.ConnectCalls())
		require.Empty(t, f.verifier.VerifyBackgroundImportCalls())
		require.False(t, ready)
		require.Equal(t, api.MIGRATIONSTATUS_BLOCKED, q.MigrationStatus)
		require.Equal(t, migration.VerificationWaitMessage, q.MigrationStatusMessage)
		require.Equal(t, []uuid.UUID{f.inst.UUID}, f.writes.statuses)
	})
}

// The stats group the verification wait of an overridden VM with the same wait without the override (#417).
func Test417BlockedReasonVerificationWait(t *testing.T) {
	inst := uuidCache{}.newTestInstance("vm", map[int]bool{1: true}, nil, api.OSTYPE_LINUX, true)
	inst.Properties.Disks[0].BackgroundImportVerified = false
	s := statsSnapshot{instanceByUUID: map[uuid.UUID]migration.Instance{inst.UUID: inst}}
	q := migration.QueueEntry{
		InstanceUUID:           inst.UUID,
		MigrationStatus:        api.MIGRATIONSTATUS_BLOCKED,
		MigrationStatusMessage: migration.VerificationWaitMessage,
	}

	require.Equal(t, "Verifying background import", s.blockedReason(q))

	q.MigrationStatusMessage += ": other"
	require.Equal(t, "Unknown", s.blockedReason(q))
}
