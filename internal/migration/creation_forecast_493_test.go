package migration_test

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// A target whose stored properties no longer decode does not stop the forecast; an idle worker on it holds no import
// place of its source, and a running copy on it still counts (#493).
func TestCreationForecast_UnreadableTarget(t *testing.T) {
	fx := &forecastFixture{
		sources: map[string]string{"src": forecastImportOnly},
		targets: map[string]string{"tgt": `{}`, "bad": `{"host_memory_reserve":"8GiB"}`},
	}

	fx.vm("src", 1, true, migration.QueueEntry{
		MigrationStatus: api.MIGRATIONSTATUS_IDLE,
		ImportStage:     migration.IMPORTSTAGE_BACKGROUND,
		Placement:       api.Placement{TargetName: "bad"},
	})
	entry, inst := fx.vm("src", 1, true, migration.QueueEntry{})
	require.Empty(t, fx.build(t).Admit(entry, inst))

	const full = `Waiting to create the migration worker: source "src" has no free import place (import_limit 1, worker_lookahead 0)`
	fx.entries[0].MigrationStatus = api.MIGRATIONSTATUS_BACKGROUND_IMPORT
	require.Equal(t, full, fx.build(t).Admit(entry, inst))

	fx.entries[0].MigrationStatus = api.MIGRATIONSTATUS_FINAL_IMPORT
	fx.entries[0].ImportStage = migration.IMPORTSTAGE_FINAL
	require.Equal(t, full, fx.build(t).Admit(entry, inst))
}

// The reason names the property of a type mismatch, but quotes no stored value (#493).
func TestTargetPropertyErrorMessage(t *testing.T) {
	var props api.IncusProperties
	err := json.Unmarshal([]byte(`{"connection_timeout":"private-text"}`), &props)
	require.Error(t, err)
	require.Equal(t, "invalid JSON or property value", migration.TargetPropertyErrorMessage(err))

	err = json.Unmarshal([]byte(`{"host_memory_reserve":9223372036854775808}`), &props)
	require.Error(t, err)
	require.Equal(t, "invalid JSON or property value", migration.TargetPropertyErrorMessage(err))
}
