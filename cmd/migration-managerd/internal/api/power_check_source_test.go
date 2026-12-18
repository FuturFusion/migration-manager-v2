package api

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// commandSourceName checks that the source of the worker command is not the stored source byte for byte (#489 writes
// the disk policy of the copy into its properties), and returns its name. The poll is aborted: the entry keeps the
// final import with its pending power check.
func commandSourceName(t *testing.T, f *watchdogFixture) string {
	t.Helper()

	poll, err := f.d.queue.BeginWorkerPoll(t.Context(), f.vm2)
	require.NoError(t, err)
	cmd := poll.Command()
	poll.Abort()
	require.Equal(t, api.WORKERCOMMAND_FINALIZE_IMPORT, cmd.Command)
	stored, err := f.d.source.GetByName(t.Context(), cmd.Source.Name)
	require.NoError(t, err)
	require.NotEqual(t, string(stored.Properties), string(cmd.Source.Properties))
	return cmd.Source.Name
}

// The final power check checks and records a refused login on the stored source, not on the source of the worker
// command, whose properties carry the disk policy (#270, #466).
func TestFinalPowerCheckUsesTheStoredSource(t *testing.T) {
	t.Run("pending refusal", func(t *testing.T) {
		f := newCutover(t, migration.IMPORTSTAGE_FINAL)
		name := commandSourceName(t, f)
		factory := source.NewVMSource
		installPrivilegeSource(t, func(src api.Source) (source.Source, error) {
			stored, err := f.d.source.GetByName(context.Background(), name)
			require.NoError(t, err)
			f.d.publishLoginRefusal(*stored)
			return factory(src)
		})

		code, _ := f.postCommand(t, f.vm2)
		require.GreaterOrEqual(t, code, http.StatusBadRequest)
		require.Zero(t, f.sourceConnects)
	})

	t.Run("observed refusal", func(t *testing.T) {
		f := newCutover(t, migration.IMPORTSTAGE_FINAL)
		name := commandSourceName(t, f)
		f.sourceErr = refusedLogin()
		code, _ := f.postCommand(t, f.vm2)
		require.GreaterOrEqual(t, code, http.StatusBadRequest)
		require.Equal(t, 1, f.sourceConnects)
		stored, err := f.d.source.GetByName(t.Context(), name)
		require.NoError(t, err)
		require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_AUTH_ERROR, stored.GetExternalConnectivityStatus())

		f.sourceErr = nil
		_, _ = f.postCommand(t, f.vm2)
		require.Equal(t, 1, f.sourceConnects)
	})
}
