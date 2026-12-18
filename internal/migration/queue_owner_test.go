package migration

import (
	"crypto/sha256"
	"encoding/hex"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/shared/api"
)

func TestQueueEntryOwnerID(t *testing.T) {
	q := QueueEntry{
		SecretToken:  uuid.MustParse("00010203-0405-0607-0809-0a0b0c0d0e0f"),
		InstanceUUID: uuid.MustParse("10111213-1415-1617-1819-1a1b1c1d1e1f"),
	}

	q.MigrationStatus = api.MIGRATIONSTATUS_POST_IMPORT
	q.ImportStage = IMPORTSTAGE_COMPLETE
	q.MigrationWindowName.Valid = true

	input := []byte("migration-manager/target-owner/v1\x00")
	for i := range 32 {
		input = append(input, byte(i))
	}

	sum := sha256.Sum256(input)
	id, err := q.OwnerID()
	require.NoError(t, err)
	require.Equal(t, "v1:"+hex.EncodeToString(sum[:]), id)

	again, err := q.OwnerID()
	require.NoError(t, err)
	require.Equal(t, id, again)

	q.MigrationStatus = api.MIGRATIONSTATUS_WAITING
	q.ImportStage = IMPORTSTAGE_BACKGROUND
	q.MigrationWindowName.Valid = false
	afterReset, err := q.OwnerID()
	require.NoError(t, err)
	require.Equal(t, id, afterReset)

	for _, changeToken := range []bool{true, false} {
		changed := q
		field := &changed.InstanceUUID
		if changeToken {
			field = &changed.SecretToken
		}

		field[0] ^= 1
		other, err := changed.OwnerID()
		require.NoError(t, err)
		require.NotEqual(t, id, other)

		*field = uuid.Nil
		empty, err := changed.OwnerID()
		require.Error(t, err)
		require.Empty(t, empty)
	}
}
