package api

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/internal/transaction"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// #80: the sync of one source waits for the sync lock while no transaction holds the database connection, as the sync
// of all sources does. With one database connection, the other order lets the two syncs wait for each other.
func TestSyncOneSourceWaitsForTheSyncLockWithNoOpenTransaction(t *testing.T) {
	origSource := source.NewVMSource
	t.Cleanup(func() { source.NewVMSource = origSource })

	fetched := make(chan struct{}, 1)
	connect, disconnect := trackSourceConnections(t)
	source.NewVMSource = func(s api.Source) (source.Source, error) {
		return &source.SourceMock{
			TimeoutFunc:    func() time.Duration { return time.Minute },
			ConnectFunc:    connect,
			DisconnectFunc: disconnect,
			GetAllVMsFunc: func(ctx context.Context, sourceSpecificIDs ...string) (migration.Instances, migration.Networks, migration.Warnings, error) {
				select {
				case fetched <- struct{}{}:
				default:
				}

				return nil, nil, nil, nil
			},
		}, nil
	}

	d := daemonSetup(t)
	src := createInventorySource(t, d, "src")

	syncLock.Lock()
	locked := true
	defer func() {
		if locked {
			syncLock.Unlock()
		}
	}()

	done := make(chan error, 1)
	go func() { done <- d.syncOneSource(t.Context(), src) }()

	// After the fetch, the sync goes on to the sync lock with no further call to the source.
	select {
	case <-fetched:
	case <-time.After(time.Minute):
		t.Fatal("the sync did not fetch the source")
	}

	time.Sleep(500 * time.Millisecond)

	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	var one int
	err := d.db.DB.QueryRowContext(ctx, "SELECT 1").Scan(&one)
	cancel()

	syncLock.Unlock()
	locked = false

	require.NoError(t, err, "the sync held a transaction while it waited for the sync lock")
	require.NoError(t, <-done)
}

// #415: an input with no inventory still validates the monitoring sources, as before the read order.
func TestSyncSourceDataWithoutInventoryValidatesMonitoring(t *testing.T) {
	d := daemonSetup(t)
	unknown := migration.Source{Name: "ops", SourceType: api.SOURCETYPE_VROPS, Properties: []byte(`{}`)}
	warnings, superseded, err := d.syncSourceData(t.Context(), nil, nil, nil, nil, migration.Sources{unknown})
	require.NoError(t, err)
	require.Empty(t, superseded)
	require.Len(t, warnings, 1)
	require.Equal(t, api.SourceUnavailable, warnings[0].Type)
	require.Contains(t, warnings[0].Messages[0], "changed during collection")
}

// #80: syncSourceData refuses a caller that holds a transaction, so the sync lock always comes before the transaction.
func TestSyncSourceDataRefusesAnOpenTransaction(t *testing.T) {
	d := daemonSetup(t)

	err := transaction.Do(t.Context(), func(ctx context.Context) error {
		_, _, err := d.syncSourceData(ctx, nil, nil, nil, nil, nil)
		require.ErrorContains(t, err, "outside a transaction")
		return nil
	})
	require.NoError(t, err)
}
