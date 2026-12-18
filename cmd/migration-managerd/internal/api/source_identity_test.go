package api

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// The operator's power action reaches the source VM by its instance UUID, not by its inventory path.
func TestInstancePowerUsesInstanceUUID(t *testing.T) {
	for _, state := range []api.PowerState{api.PowerStateOff, api.PowerStateOn} {
		t.Run(string(state), func(t *testing.T) {
			d := daemonSetup(t)
			src := createInventorySource(t, d, "src")
			vm := createInventoryInstance(t, d, src.Name, "vm", "vm-1")
			client, srvURL := startTestDaemon(t, d, []APIEndpoint{instancePowerCmd}, nil)

			original := source.NewVMSource
			t.Cleanup(func() { source.NewVMSource = original })
			// The handler runs outside the test goroutine: record the calls and check them afterwards.
			var mu sync.Mutex
			var calls []string
			record := func(op string, instUUID uuid.UUID) error {
				mu.Lock()
				defer mu.Unlock()
				calls = append(calls, op+" "+instUUID.String())
				return nil
			}

			source.NewVMSource = func(api.Source) (source.Source, error) {
				return &source.SourceMock{
					TimeoutFunc:    func() time.Duration { return time.Minute },
					ConnectFunc:    func(context.Context) error { return nil },
					DisconnectFunc: func(context.Context) error { return nil },
					PowerOffVMFunc: func(_ context.Context, instUUID uuid.UUID) error { return record("off", instUUID) },
					PowerOnVMFunc:  func(_ context.Context, instUUID uuid.UUID) error { return record("on", instUUID) },
				}, nil
			}

			statusCode, body := probeAPI(t, client, http.MethodPost, srvURL+"/1.0/instances/"+vm.UUID.String()+"/:power?state="+string(state), nil, nil)
			require.Equal(t, http.StatusOK, statusCode, "body: %s", body)
			mu.Lock()
			defer mu.Unlock()
			require.Equal(t, []string{string(state) + " " + vm.UUID.String()}, calls)
		})
	}
}

// The deadline reset powers the migrated VM back on by its instance UUID, not by its inventory path.
func TestResetQueueEntryPowersOnByInstanceUUID(t *testing.T) {
	f := newWatchdogFixture(t)
	d, instUUID := f.d, f.vm2
	q := f.expiredFinalImport(t, true)
	batch, err := d.batch.GetByName(t.Context(), q.BatchName)
	require.NoError(t, err)
	states, err := d.queueHandler.GetMigrationState(t.Context(), batch.Status, api.MIGRATIONSTATUS_FINAL_IMPORT)
	require.NoError(t, err)
	state := states[q.BatchName]
	require.Contains(t, state.QueueEntries, instUUID)

	owner, err := d.owners.TryAcquire(instUUID, migration.OwnerFinalize)
	require.NoError(t, err)
	defer d.owners.Release(owner)

	original := source.NewVMSource
	t.Cleanup(func() { source.NewVMSource = original })
	failure := errors.New("Power on failed")
	var powerOns []uuid.UUID
	source.NewVMSource = func(api.Source) (source.Source, error) {
		return &source.SourceMock{
			TimeoutFunc:    func() time.Duration { return time.Minute },
			ConnectFunc:    func(context.Context) error { return nil },
			DisconnectFunc: func(context.Context) error { return nil },
			PowerOnVMFunc: func(_ context.Context, id uuid.UUID) error {
				powerOns = append(powerOns, id)
				return failure
			},
		}, nil
	}

	// The power-on fails, so the reset stops before it reaches the target.
	require.ErrorIs(t, d.resetQueueEntry(t.Context(), instUUID, state, owner), failure)
	require.Equal(t, []uuid.UUID{instUUID}, powerOns)
}
