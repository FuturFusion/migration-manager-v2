package migration_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// A worker whose constraint fails at run time gets a creation wait with the reason, and it holds no import place of
// its source; a compile failure stays an error and keeps the place (#299).
func TestCreationForecast_ConstraintEvaluationPromise299(t *testing.T) {
	for _, status := range []api.MigrationStatusType{api.MIGRATIONSTATUS_CREATING, api.MIGRATIONSTATUS_IDLE} {
		for _, expression := range []string{"disks[1].supported == true", "cpus =="} {
			t.Run(string(status)+"/"+expression, func(t *testing.T) {
				fx := &forecastFixture{
					sources:          map[string]string{"src": forecastImportOnly},
					targets:          map[string]string{"tgt": "{}"},
					batchConstraints: map[string][]api.BatchConstraint{"b1": {forecastRule(expression, 1)}},
				}

				worker, _ := fx.vm("src", 1, false, migration.QueueEntry{MigrationStatus: status})
				probe, inst := fx.vm("src", 1, true, migration.QueueEntry{BatchName: "other"})
				f := fx.build(t)
				d, err := f.CandidateWindow(t.Context(), worker)
				require.Nil(t, d.Window)
				require.False(t, d.Configured)
				if expression == "cpus ==" {
					require.ErrorContains(t, err, "Failed to compile include expression")
					require.Empty(t, d.Wait)
					require.Equal(t, `Waiting to create the migration worker: source "src" has no free import place (import_limit 1, worker_lookahead 0)`, f.Admit(probe, inst))
					return
				}

				require.NoError(t, err)
				require.Equal(t, migration.CreationWaitMessage(fmt.Sprintf(`constraint "rule" of batch "b1" failed at run time for instance %q`, worker.InstanceUUID)), d.Wait)
				require.Empty(t, f.Admit(probe, inst))
			})
		}
	}
}

// The poll of a worker whose constraint fails at run time succeeds and gives no final import (#299).
func TestBeginWorkerPoll_ConstraintEvaluation299(t *testing.T) {
	fx := &forecastFixture{
		sources:     map[string]string{"src": noHostLimit},
		targets:     map[string]string{"tgt": "{}"},
		constraints: []api.BatchConstraint{forecastRule("disks[1].supported == true", 1)},
		windows:     migration.Windows{forecastSlot("open", time.Now().Add(-time.Hour), 1)},
	}

	fx.vm("src", 1, false, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_IDLE, MigrationStatusMessage: "Waiting for worker to connect"})
	fx.poll(t, true, api.WORKERCOMMAND_IDLE)
}
