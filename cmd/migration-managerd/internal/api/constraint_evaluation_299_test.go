package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/shared/api"
)

func constraintFixture299(t *testing.T) (*admissionFixture, uuid.UUID, uuid.UUID) {
	t.Helper()

	f := newAdmissionFixture(t, `, "create_limit": 1`)
	f.source(t, "src", admissionOneImport)
	start := time.Now().UTC().Add(-time.Minute)
	rules := []api.BatchConstraint{{Name: "second", IncludeExpression: "disks[1].supported == true", MaxConcurrentInstances: 1}}
	f.windowBatch(t, "broken", rules, migration.Windows{admissionSlot("open", start, 1)}, 0)
	f.batch(t, "healthy", start)
	bad := f.vm(t, "bad", "src", "broken", false)
	good := f.vm(t, "good", "src", "healthy", false)
	return f, bad, good
}

// A constraint that fails at run time for one VM holds only that VM, with its reason; another batch gets its worker in
// the same pass, and a later pass writes nothing new (#299).
func TestAdmitCreations_ConstraintEvaluationIsolation299(t *testing.T) {
	f, bad, good := constraintFixture299(t)
	q := &recoveryQueue{QueueService: f.d.queue}
	f.d.queue = q
	want := fmt.Sprintf(`Waiting to create the migration worker: constraint "second" of batch "broken" failed at run time for instance %q`, bad)

	f.pass(t, good)
	f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, bad)
	require.Equal(t, want, f.entry(t, bad).MigrationStatusMessage)
	require.Equal(t, 1, f.d.target.GetCachedCreations("tgt"))
	require.Equal(t, 2, q.writes)

	f.pass(t)
	require.Equal(t, 2, q.writes)
	require.Equal(t, want, f.entry(t, bad).MigrationStatusMessage)
	require.Equal(t, 1, f.d.target.GetCachedCreations("tgt"))
}

// The queue list and the entry views answer with a failing IDLE entry: it shows no predicted window, the healthy entry
// keeps its window (#299).
func TestQueueViews_ConstraintEvaluationIsolation299(t *testing.T) {
	f, bad, good := constraintFixture299(t)
	for _, id := range []uuid.UUID{bad, good} {
		f.status(t, id, api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_BACKGROUND, nil)
	}

	client, url := startTestDaemon(t, f.d, []APIEndpoint{queueRootCmd, queueCmd}, nil)
	status, body := probeAPI(t, client, http.MethodGet, url+"/1.0/queue?recursion=1", nil, nil)
	require.Equal(t, http.StatusOK, status)
	var list struct {
		Metadata []api.QueueEntry `json:"metadata"`
	}

	require.NoError(t, json.Unmarshal([]byte(body), &list))
	require.Len(t, list.Metadata, 2)
	rows := map[uuid.UUID]api.QueueEntry{}
	for _, row := range list.Metadata {
		rows[row.InstanceUUID] = row
	}

	for id, batch := range map[uuid.UUID]string{bad: "broken", good: "healthy"} {
		status, body := probeAPI(t, client, http.MethodGet, url+"/1.0/queue/"+id.String(), nil, nil)
		require.Equal(t, http.StatusOK, status)
		var one struct {
			Metadata api.QueueEntry `json:"metadata"`
		}

		require.NoError(t, json.Unmarshal([]byte(body), &one))
		for _, row := range []api.QueueEntry{rows[id], one.Metadata} {
			require.Equal(t, id, row.InstanceUUID)
			require.Equal(t, batch, row.BatchName)
			require.Equal(t, api.MIGRATIONSTATUS_IDLE, row.MigrationStatus)
			if id == bad {
				require.Equal(t, api.MigrationWindow{}, row.MigrationWindow)
			} else {
				require.Equal(t, "healthy-window", row.MigrationWindow.Name)
			}
		}
	}
}
