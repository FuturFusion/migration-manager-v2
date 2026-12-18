package migration_test

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
)

func TestEntryOwners(t *testing.T) {
	owners := migration.NewEntryOwners()
	id, other := uuid.New(), uuid.New()

	first, err := owners.TryAcquire(id, migration.OwnerAdmin)
	require.NoError(t, err)
	require.Equal(t, id, first.ID)
	require.Equal(t, migration.OwnerAdmin, first.Kind)
	require.ErrorIs(t, owners.Busy(id), migration.ErrEntryBusy)
	require.NoError(t, owners.Busy(other))

	// A second operation gets ErrEntryBusy and does not take the instance.
	_, err = owners.TryAcquire(id, migration.OwnerAdmin)
	require.ErrorIs(t, err, migration.ErrEntryBusy)
	require.ErrorContains(t, err, string(migration.OwnerAdmin))

	// Another instance stays free.
	second, err := owners.TryAcquire(other, migration.OwnerAdmin)
	require.NoError(t, err)

	// Only the holder releases; a released owner cannot release the next one.
	owners.Release(second)
	require.NoError(t, owners.Busy(other))
	owners.Release(first)
	require.NoError(t, owners.Busy(id))

	next, err := owners.TryAcquire(id, migration.OwnerAdmin)
	require.NoError(t, err)
	owners.Release(first)
	require.ErrorIs(t, owners.Busy(id), migration.ErrEntryBusy)
	owners.Release(next)
	require.NoError(t, owners.Busy(id))

	owners.Release(nil)
}

func TestEntryOwnersNil(t *testing.T) {
	var owners *migration.EntryOwners
	id := uuid.New()

	owner, err := owners.TryAcquire(id, migration.OwnerAdmin)
	require.NoError(t, err)
	require.Equal(t, id, owner.ID)
	require.NoError(t, owners.Busy(id))
	owners.Release(owner)
}

func TestEntryOwnersTryAcquireAll(t *testing.T) {
	owners := migration.NewEntryOwners()
	a, b, c := uuid.New(), uuid.New(), uuid.New()

	held, err := owners.TryAcquire(b, migration.OwnerCancel)
	require.NoError(t, err)

	// One owned instance refuses the whole set, and the others stay free.
	_, err = owners.TryAcquireAll([]uuid.UUID{a, b, c}, migration.OwnerReset)
	require.ErrorIs(t, err, migration.ErrEntryBusy)
	require.Equal(t, 1, owners.Len())
	require.NoError(t, owners.Busy(a))
	require.NoError(t, owners.Busy(c))

	// After the release every instance is acquired once, also one that is listed twice.
	owners.Release(held)
	all, err := owners.TryAcquireAll([]uuid.UUID{a, b, c, a}, migration.OwnerReset)
	require.NoError(t, err)
	require.Len(t, all, 3)
	require.Equal(t, 3, owners.Len())
	for _, owner := range all {
		require.Equal(t, migration.OwnerReset, owner.Kind)
		require.ErrorIs(t, owners.Busy(owner.ID), migration.ErrEntryBusy)
	}

	owners.ReleaseAll(all)
	require.Zero(t, owners.Len())

	// A nil registry grants every set and holds nothing.
	var none *migration.EntryOwners
	granted, err := none.TryAcquireAll([]uuid.UUID{a, b}, migration.OwnerReset)
	require.NoError(t, err)
	require.Len(t, granted, 2)
	none.ReleaseAll(granted)
}
