package api

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// The final-import guard reads the stored cursors after an interrupted preview is fenced.
func TestFinalGuardReadsStoredCursors(t *testing.T) {
	const deferred = `Final import deferred: disk "vm_disk" has no valid change-tracking cursor; copying it in the background first (1/1)`
	tests := []struct {
		name       string
		state      string
		generation string // empty is the current generation
		preview    bool
		want       api.WorkerCommandType
	}{
		{"valid cursor finalizes", "COMPLETE", "", false, api.WORKERCOMMAND_FINALIZE_IMPORT},
		{"lost PREVIEW_END diverts", "COMPLETE", "", true, api.WORKERCOMMAND_IMPORT_DISKS},
		{"INVALID cursor diverts", "INVALID", "", false, api.WORKERCOMMAND_IMPORT_DISKS},
		{"stale generation diverts", "COMPLETE", "old", false, api.WORKERCOMMAND_IMPORT_DISKS},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			f := newAdmissionFixture(t, "")
			f.source(t, "src", `{"endpoint":"bar","username":"u","password":"p","host_session_limit":4}`)
			f.batch(t, "batch", time.Time{})
			id := f.vm(t, "vm", "src", "batch", true)
			qid := f.entry(t, id).ID
			svc := f.d.queue
			_, err := f.admit(t)
			require.NoError(t, err)
			_, err = svc.UpdateStatusByUUID(ctx, id, api.MIGRATIONSTATUS_IDLE, "ready", migration.IMPORTSTAGE_BACKGROUND, nil)
			require.NoError(t, err)
			require.NoError(t, svc.UpdateSourceHosts(ctx, map[uuid.UUID]string{id: "host"}, time.Now().UTC()))

			// One background pass makes the entry warm.
			cmd, err := issueTestCommand(ctx, svc, id)
			require.NoError(t, err)
			require.Equal(t, api.WORKERCOMMAND_IMPORT_DISKS, cmd.Command)
			_, err = svc.ProcessWorkerUpdate(ctx, id, api.WorkerResponse{Command: cmd.Command, ExecutionID: cmd.ExecutionID, Status: api.WORKERRESPONSE_SUCCESS})
			require.NoError(t, err)
			require.Equal(t, 1, f.entry(t, id).BackgroundPasses)

			_, err = f.d.db.DB.ExecContext(ctx, `INSERT INTO queue_cursors (queue_id, source_disk, version, state, change_id, generation, revision, publish_seq)
SELECT id, 'vm_disk', 1, ?, 'uuid/1', coalesce(nullif(?, ''), cursor_generation), 1, cursor_seq FROM queue WHERE id = ?`, tc.state, tc.generation, qid)
			require.NoError(t, err)
			if tc.preview {
				_, err = f.d.db.DB.ExecContext(ctx, "UPDATE queue SET cursor_preview = 1 WHERE id = ?", qid)
				require.NoError(t, err)
			}

			cmd, err = issueTestCommand(ctx, svc, id)
			require.NoError(t, err)
			require.Equal(t, tc.want, cmd.Command)
			entry := f.entry(t, id)
			if tc.want == api.WORKERCOMMAND_FINALIZE_IMPORT {
				require.True(t, cmd.ForbidFullCopy)
				require.False(t, entry.FinalGuardDiverted)
				return
			}

			require.False(t, cmd.ForbidFullCopy)
			require.Equal(t, deferred, entry.MigrationStatusMessage)
			require.True(t, entry.FinalGuardDiverted)
		})
	}
}
