package transaction_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/transaction"
)

func TestInTransaction(t *testing.T) {
	require.False(t, transaction.InTransaction(context.Background()))

	ctx, trans := transaction.Begin(context.Background())
	require.True(t, transaction.InTransaction(ctx))
	require.NoError(t, trans.Rollback())

	err := transaction.Do(context.Background(), func(ctx context.Context) error {
		require.True(t, transaction.InTransaction(ctx))
		return nil
	})
	require.NoError(t, err)
}
