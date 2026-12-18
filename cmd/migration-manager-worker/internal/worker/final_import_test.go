package worker

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migratekit/nbdkit"
	"github.com/FuturFusion/migration-manager/internal/migratekit/target"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// Only the copy of a final import runs with the final-import mark, with and without a cursor in the command.
func TestImportPassCarriesFinalImportMark(t *testing.T) {
	tests := []struct {
		command api.WorkerCommandType
		cursor  *api.Cursor
		final   bool
	}{
		{api.WORKERCOMMAND_FINALIZE_IMPORT, nil, true},
		{api.WORKERCOMMAND_FINALIZE_IMPORT, &api.Cursor{Seq: 1, Generation: "gen"}, true},
		{api.WORKERCOMMAND_IMPORT_DISKS, nil, false},
		{api.WORKERCOMMAND_IMPORT_DISKS, &api.Cursor{Seq: 1, Generation: "gen"}, false},
	}

	for _, tc := range tests {
		calls := 0
		seen := !tc.final
		src := &source.SourceMock{
			DeleteVMSnapshotFunc: func(context.Context, uuid.UUID, string) error { return nil },
			ImportDisksFunc: func(ctx context.Context, _ uuid.UUID, _ nbdkit.DiskLibrary, _ []api.InstancePropertiesDisk, _ func(string, bool)) error {
				calls++
				seen = target.FinalImport(ctx)
				return nil
			},
		}

		w := newGuardTestWorker(t, &recordingGuard{}, src)
		cmd := api.WorkerCommand{Command: tc.command, Cursor: tc.cursor}
		require.NoError(t, w.importDisksHelper(t.Context(), cmd, uuid.New(), nbdkit.DiskLibrary{}))
		require.Equal(t, 1, calls)
		require.Equal(t, tc.final, seen)
	}
}
