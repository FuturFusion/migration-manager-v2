package migration_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/shared/api"
)

func TestQueueEntry_ToAPIView(t *testing.T) {
	const mark = " (cold migration: full copy at cutover)"
	tests := []struct {
		name    string
		status  api.MigrationStatusType
		stage   migration.ImportStage
		passes  int
		support bool
		cold    bool
	}{
		{"waiting without support", api.MIGRATIONSTATUS_WAITING, migration.IMPORTSTAGE_BACKGROUND, 0, false, true},
		{"creating without support", api.MIGRATIONSTATUS_CREATING, migration.IMPORTSTAGE_BACKGROUND, 0, false, true},
		{"waiting with a stale count", api.MIGRATIONSTATUS_WAITING, migration.IMPORTSTAGE_BACKGROUND, 1, false, true},
		{"waiting with support", api.MIGRATIONSTATUS_WAITING, migration.IMPORTSTAGE_BACKGROUND, 0, true, false},
		{"creating with support", api.MIGRATIONSTATUS_CREATING, migration.IMPORTSTAGE_BACKGROUND, 0, true, false},
		{"idle background without support", api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_BACKGROUND, 0, false, true},
		{"idle final without support", api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_FINAL, 0, false, true},
		{"idle final, warm", api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_FINAL, 1, false, false},
		{"idle final, rewound cold with support", api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_FINAL, 0, true, true},
		{"idle background with support", api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_BACKGROUND, 0, true, false},
		{"idle complete", api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_COMPLETE, 0, false, false},
		{"final import", api.MIGRATIONSTATUS_FINAL_IMPORT, migration.IMPORTSTAGE_BACKGROUND, 0, false, false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			q := migration.QueueEntry{MigrationStatus: tc.status, MigrationStatusMessage: "Waiting", ImportStage: tc.stage, BackgroundPasses: tc.passes}
			inst := migration.Instance{Properties: api.InstanceProperties{BackgroundImport: tc.support}}
			require.Equal(t, tc.cold, q.ColdMigration(inst))
			want := "Waiting"
			if tc.cold {
				want += mark
			}

			require.Equal(t, want, q.ToAPIView(inst, time.Time{}, migration.Window{}).MigrationStatusMessage)
			require.Equal(t, "Waiting", q.ToAPI("", time.Time{}, migration.Window{}).MigrationStatusMessage)
			require.Equal(t, "Waiting", q.MigrationStatusMessage)
		})
	}
}
