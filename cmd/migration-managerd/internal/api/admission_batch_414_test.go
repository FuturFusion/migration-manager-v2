package api

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/migration/repo/sqlite"
	"github.com/FuturFusion/migration-manager/internal/target"
	"github.com/FuturFusion/migration-manager/internal/transaction"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// A batch that changes between the preparation and the admission transaction gives its entries no worker in that pass:
// their eligibility was decided with the batch that the preparation read (#414). The change lands in the memory read,
// after the upload recheck and before the transaction. The status message of the batch, which a pass writes itself, is
// no such change, and the entries of another batch are admitted.
func TestAdmitCreations_ChangedBatch(t *testing.T) {
	const uploading = "Uploading worker volume"
	toggleSnapshots := func(b *migration.Batch) {
		b.Config.RestrictionOverrides.AllowExistingSnapshots = !b.Config.RestrictionOverrides.AllowExistingSnapshots
	}

	for _, tc := range []struct {
		name    string
		message bool
		change  func(*migration.Batch)
	}{
		{name: "unchanged"},
		{name: "status message only", message: true},
		{name: "restriction overrides", change: toggleSnapshots},
		{name: "constraints", change: func(b *migration.Batch) { b.Constraints = admissionRules(2) }},
		{name: "defaults", change: func(b *migration.Batch) { b.Defaults.SyncLimit = 2 }},
		{name: "stopped", change: func(b *migration.Batch) { b.Status = api.BATCHSTATUS_STOPPED }},
		{name: "message and override", message: true, change: toggleSnapshots},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newAdmissionFixture(t, "")
			f.source(t, "src", admissionNoLimitSource)
			f.batch(t, "b1", time.Time{})
			f.batch(t, "b2", time.Time{})
			first := f.vm(t, "vm1", "src", "b1", true)
			second := f.vm(t, "vm2", "src", "b1", true)
			other := f.vm(t, "vm3", "src", "b2", true)

			state, err := f.d.queueHandler.GetMigrationState(t.Context(), api.BATCHSTATUS_RUNNING, api.MIGRATIONSTATUS_WAITING)
			require.NoError(t, err)
			require.Len(t, state["b1"].Instances, 2)
			prepared := state["b1"].Batch

			// Change the stored batch once, between preparation and the admission transaction.
			var once sync.Once
			var hookErr error
			f.memoryRead(t, func(string) target.TargetCapacity {
				once.Do(func() {
					ctx := context.Background()
					b := prepared
					if tc.message {
						b.StatusMessage = uploading
					}

					if tc.change != nil {
						tc.change(&b)
						// batchService.Update resets the batch in testing mode.
						hookErr = sqlite.NewBatch(transaction.Enable(f.d.db.DB)).Update(ctx, b.Name, b)
					} else if tc.message {
						_, hookErr = f.d.batch.UpdateStatusByName(ctx, b.Name, api.BATCHSTATUS_RUNNING, b.StatusMessage)
					}
				})

				return memoryTarget([]migration.MemberCapacity{memoryMember("none", 512, 0)}, nil)
			})

			err = f.admitState(t, state)
			require.NoError(t, hookErr)
			require.NoError(t, err)
			current, err := f.d.batch.GetByName(t.Context(), "b1")
			require.NoError(t, err)
			if tc.message {
				require.Equal(t, uploading, current.StatusMessage)
			}

			require.Contains(t, state, "b1")
			require.Equal(t, prepared.StatusMessage, state["b1"].Batch.StatusMessage)
			f.requireStatus(t, api.MIGRATIONSTATUS_CREATING, other)
			require.Contains(t, state["b2"].Instances, other)
			if tc.change == nil {
				f.requireStatus(t, api.MIGRATIONSTATUS_CREATING, first, second)
				require.Len(t, state["b1"].Instances, 2)
				require.Equal(t, 3, f.d.target.GetCachedCreations("tgt"))
				return
			}

			f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, first, second)
			require.Equal(t, "queued", f.entry(t, first).MigrationStatusMessage)
			require.Equal(t, "queued", f.entry(t, second).MigrationStatusMessage)
			require.Empty(t, state["b1"].QueueEntries)
			require.Empty(t, state["b1"].Instances)
			require.Empty(t, state["b1"].Sources)
			require.Empty(t, state["b1"].Targets)
			require.Equal(t, 1, f.d.target.GetCachedCreations("tgt"))
			if current.Status == api.BATCHSTATUS_STOPPED {
				return
			}

			next, err := f.admit(t)
			require.NoError(t, err)
			f.requireStatus(t, api.MIGRATIONSTATUS_CREATING, first, second)
			require.Len(t, next["b1"].Instances, 2)
			require.Equal(t, 3, f.d.target.GetCachedCreations("tgt"))
		})
	}
}
