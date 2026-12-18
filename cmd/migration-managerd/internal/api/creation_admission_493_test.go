package api

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/migration/repo/sqlite"
	"github.com/FuturFusion/migration-manager/internal/transaction"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// A target whose stored properties no longer decode holds only its own candidate, with a reason that names the
// property; the candidate of another target gets its worker in the same pass, and a later pass writes nothing new
// (#493).
func TestAdmitCreations_UnreadableTarget(t *testing.T) {
	f := newAdmissionFixture(t, "")
	f.source(t, "src", admissionOneImport)
	f.batch(t, "b1", time.Time{})

	// Bypass validation before the fixture reads the targets for admission.
	repo := sqlite.NewTarget(transaction.Enable(f.d.db.DB))
	_, err := repo.Create(t.Context(), migration.Target{
		Name:       "bad",
		TargetType: api.TARGETTYPE_INCUS,
		Properties: json.RawMessage(`{"endpoint":"bar","connection_timeout":"10m","connectivity_status":"OK","host_memory_reserve":"8GiB"}`),
	})
	require.NoError(t, err)

	bad := f.vm(t, "vm1", "src", "b1", true)
	good := f.vm(t, "vm2", "src", "b1", true)
	q := f.entry(t, bad)
	q.Placement.TargetName = "bad"
	require.NoError(t, f.d.queue.Update(t.Context(), q))

	probe := &recoveryQueue{QueueService: f.d.queue}
	f.d.queue = probe
	f.pass(t, good)
	const wait = `Waiting to create the migration worker: the properties of target "bad" cannot be read: json: cannot unmarshal string into Go struct field IncusProperties.host_memory_reserve of type int64`
	f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, bad)
	require.Equal(t, wait, f.entry(t, bad).MigrationStatusMessage)
	require.NoError(t, f.d.owners.Busy(bad))
	require.Zero(t, f.d.target.GetCachedCreations("bad"))
	require.Equal(t, 1, f.d.target.GetCachedCreations("tgt"))
	require.Equal(t, 2, probe.writes)

	f.pass(t)
	require.Equal(t, 2, probe.writes)
	require.Equal(t, wait, f.entry(t, bad).MigrationStatusMessage)
}
