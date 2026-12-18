package api

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// Check membership through the same instance service that the PUT uses.
func (f *loginFixture) setCredentialBatch(t *testing.T, status api.BatchStatusType) {
	t.Helper()
	ctx := t.Context()
	// The fixture creates its batches before its instances; a batch create assigns only existing instances.
	_, err := f.d.db.DB.ExecContext(ctx, `INSERT OR IGNORE INTO instances_batches (instance_id, batch_id)
SELECT instances.id, batches.id FROM instances JOIN sources ON instances.source_id = sources.id, batches
WHERE sources.name = 'src'`)
	require.NoError(t, err)
	_, err = f.d.db.DB.ExecContext(ctx, "UPDATE batches SET status = ?", status)
	require.NoError(t, err)
	ids, err := f.d.instance.GetAllUUIDsBySource(ctx, "src")
	require.NoError(t, err)
	members := 0
	for _, id := range ids {
		batches, err := f.d.instance.GetBatchesByUUID(ctx, id)
		require.NoError(t, err)
		for _, batch := range batches {
			require.Equal(t, status, batch.Status)
			members++
		}
	}

	require.Positive(t, members, "the fixture needs real batch membership for src")
}

func (f *loginFixture) credentialCandidate(t *testing.T) migration.Source {
	t.Helper()
	stored := f.stored(t)
	submitted := stored
	props, err := submitted.GetVMwareProperties()
	require.NoError(t, err)
	props.Password = "updated"
	submitted.Properties, err = json.Marshal(props)
	require.NoError(t, err)
	submitted.EndpointFunc = okSourceEndpoint
	candidate, ok, err := migration.CredentialCandidate(stored, submitted)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, f.d.source.PrepareUpdate(t.Context(), &candidate))
	require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_OK, candidate.GetExternalConnectivityStatus())
	return candidate
}

func TestSourceServiceCredentialUpdate(t *testing.T) {
	for _, status := range []api.BatchStatusType{api.BATCHSTATUS_RUNNING, api.BATCHSTATUS_STOPPED, api.BATCHSTATUS_ERROR} {
		t.Run(string(status), func(t *testing.T) {
			f := newLoginFixture(t)
			f.setCredentialBatch(t, status)
			ctx := t.Context()
			svc, instances := f.d.source, f.d.instance
			original := f.stored(t)
			candidate := f.credentialCandidate(t)
			err := svc.CheckModifiable(ctx, original.Name, instances)
			require.ErrorIs(t, err, migration.ErrSourceInActiveBatch)
			require.ErrorContains(t, err, "cannot be modified because it is part of an active batch")
			require.ErrorIs(t, svc.Update(ctx, original.Name, &candidate, instances), migration.ErrSourceInActiveBatch)
			require.ErrorIs(t, svc.DeleteByName(ctx, original.Name, instances), migration.ErrSourceInActiveBatch)
			require.Error(t, svc.UpdateCredentials(ctx, original.Name, &candidate, nil))
			require.Error(t, svc.CheckModifiable(ctx, original.Name, nil))

			for _, bad := range []api.ExternalConnectivityStatus{api.EXTERNALCONNECTIVITYSTATUS_AUTH_ERROR, api.EXTERNALCONNECTIVITYSTATUS_CANNOT_CONNECT} {
				refused := candidate
				refused.SetExternalConnectivityStatus(bad)
				require.Error(t, svc.UpdateCredentials(ctx, original.Name, &refused, instances))
			}

			for _, kind := range []api.SourceType{api.SOURCETYPE_NSX_T, api.SOURCETYPE_VROPS} {
				other := candidate
				other.SourceType = kind
				other.Properties = json.RawMessage(`{"endpoint":"https://vc.example","username":"user","password":"old","connectivity_status":"OK"}`)
				require.Error(t, svc.UpdateCredentials(ctx, original.Name, &other, instances))
				require.ErrorIs(t, svc.Update(ctx, original.Name, &other, instances), migration.ErrSourceInActiveBatch)
			}

			changed := candidate
			props, err := changed.GetVMwareProperties()
			require.NoError(t, err)
			props.SyncLimit++
			changed.Properties, err = json.Marshal(props)
			require.NoError(t, err)
			require.Error(t, svc.UpdateCredentials(ctx, original.Name, &changed, instances))
			require.Equal(t, original.Properties, f.stored(t).Properties)
			require.NoError(t, svc.UpdateCredentials(ctx, original.Name, &candidate, instances))
			require.Equal(t, candidate.Properties, f.stored(t).Properties)
		})
	}
}

func TestSourceServiceOrdinaryUpdate(t *testing.T) {
	for _, status := range []api.BatchStatusType{api.BATCHSTATUS_DEFINED, api.BATCHSTATUS_FINISHED} {
		t.Run(string(status), func(t *testing.T) {
			f := newLoginFixture(t)
			f.setCredentialBatch(t, status)
			ctx := t.Context()
			svc, instances := f.d.source, f.d.instance
			require.NoError(t, svc.CheckModifiable(ctx, "src", instances))
			change := f.credentialCandidate(t)
			change.SetExternalConnectivityStatus(api.EXTERNALCONNECTIVITYSTATUS_AUTH_ERROR)
			require.NoError(t, svc.Update(ctx, "src", &change, instances))
			require.Equal(t, change.Properties, f.stored(t).Properties)
		})
	}
}

type brokenSourceInstances struct {
	migration.InstanceService
	failure error
}

func (s brokenSourceInstances) GetAllUUIDsBySource(context.Context, string) ([]uuid.UUID, error) {
	return nil, s.failure
}

func TestSourceServiceCredentialErrors(t *testing.T) {
	f := newLoginFixture(t)
	f.setCredentialBatch(t, api.BATCHSTATUS_RUNNING)
	ctx := t.Context()
	svc, instances := f.d.source, f.d.instance
	original := f.stored(t)
	candidate := f.credentialCandidate(t)
	failure := errors.New("instance lookup failed")
	broken := brokenSourceInstances{instances, failure}
	require.ErrorIs(t, svc.CheckModifiable(ctx, "src", broken), failure)
	require.ErrorIs(t, svc.UpdateCredentials(ctx, "src", &candidate, broken), failure)

	_, err := f.d.db.DB.ExecContext(ctx, "CREATE TRIGGER fail_save BEFORE UPDATE ON sources BEGIN SELECT RAISE(FAIL, 'write failed'); END")
	require.NoError(t, err)
	require.ErrorContains(t, svc.UpdateCredentials(ctx, "src", &candidate, instances), "write failed")
	require.Equal(t, original.Properties, f.stored(t).Properties)

	_, err = f.d.db.DB.ExecContext(ctx, "ALTER TABLE batches RENAME TO unavailable_batches")
	require.NoError(t, err)
	err = svc.CheckModifiable(ctx, "src", instances)
	require.Error(t, err)
	require.NotErrorIs(t, err, migration.ErrSourceInActiveBatch)
	err = svc.UpdateCredentials(ctx, "src", &candidate, instances)
	require.Error(t, err)
	require.NotErrorIs(t, err, migration.ErrSourceInActiveBatch)
	require.NotContains(t, err.Error(), "write failed")
	require.Equal(t, original.Properties, f.stored(t).Properties)
}
