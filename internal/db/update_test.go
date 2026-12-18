package db

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/db/sqlite"
)

// The update adds the final-import guard mark to an existing queue entry, unset.
func TestUpdateFromV25(t *testing.T) {
	conn, err := sqlite.Open(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	_, err = conn.ExecContext(t.Context(), "CREATE TABLE queue (id INTEGER PRIMARY KEY); INSERT INTO queue (id) VALUES (1);")
	require.NoError(t, err)

	tx, err := conn.BeginTx(t.Context(), nil)
	require.NoError(t, err)
	require.NoError(t, updateFromV25(t.Context(), tx))
	require.NoError(t, tx.Commit())

	var diverted int
	require.NoError(t, conn.QueryRowContext(t.Context(), "SELECT final_guard_diverted FROM queue WHERE id = 1").Scan(&diverted))
	require.Zero(t, diverted)
}
