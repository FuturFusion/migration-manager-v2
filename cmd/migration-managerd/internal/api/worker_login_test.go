package api

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// A refused final power check suppresses further logins until the operator saves the source.
func TestFinalPowerStateRefusedLogin(t *testing.T) {
	f := newLoginFixture(t)
	ctx := t.Context()
	instances, err := f.d.instance.GetAllBySource(ctx, "src")
	require.NoError(t, err)
	id := instances[0].UUID
	f.client.IsRunningFunc = func(context.Context, uuid.UUID) (bool, error) { return false, nil }

	poll := func(src migration.Source) ([]loginKey, error) {
		var refused []loginKey
		_, err := f.d.sourcePowerState(ctx, src, id, &refused)
		for _, key := range refused {
			f.d.storeRefusal(ctx, key, "power")
		}

		return refused, err
	}

	f.connectErr = refusedLogin()
	refused, err := poll(f.stored(t))
	require.True(t, source.LoginRefused(err))
	require.Len(t, refused, 1)
	require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_AUTH_ERROR, f.stored(t).GetExternalConnectivityStatus())

	// The next polls do not log in.
	for range 3 {
		refused, err = poll(f.stored(t))
		require.ErrorIs(t, err, errLoginSkipped)
		require.Empty(t, refused)
	}

	require.Equal(t, 1, f.calls[0])

	// The operator saves the source: the check logs in again.
	f.connectErr = nil
	f.save(t)
	_, err = poll(f.stored(t))
	require.NoError(t, err)
	require.Equal(t, 2, f.calls[0])
}

// The recovery of a failed worker records a refused login and does not log in again until the operator saves.
func TestWorkerRecoveryRefusedLogin(t *testing.T) {
	f := newLoginFixture(t)
	ctx := t.Context()
	instances, err := f.d.instance.GetAllBySource(ctx, "src")
	require.NoError(t, err)
	id := instances[0].UUID
	powerOns := 0
	f.client.PowerOnVMFunc = func(context.Context, uuid.UUID) error {
		powerOns++
		return nil
	}

	f.connectErr = refusedLogin()
	err = recoverWorkerSource(ctx, f.d, id)
	require.True(t, source.LoginRefused(err))
	require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_AUTH_ERROR, f.stored(t).GetExternalConnectivityStatus())
	require.ErrorIs(t, recoverWorkerSource(ctx, f.d, id), errLoginSkipped)
	require.Equal(t, 1, f.calls[0])
	require.Zero(t, powerOns)

	f.connectErr = nil
	f.save(t)
	require.NoError(t, recoverWorkerSource(ctx, f.d, id))
	require.Equal(t, 2, f.calls[0])
	require.Equal(t, 1, powerOns)
}
