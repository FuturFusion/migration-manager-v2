package api

import (
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/shared/api"
)

// The queue views mark a VM without background import before its cutover; the stored message stays as it is.
func TestQueueViewsMarkColdMigration(t *testing.T) {
	const mark = "(cold migration: full copy at cutover)"
	f := newAdmissionFixture(t, "")
	f.source(t, "src", `{"endpoint":"bar","username":"u","password":"p"}`)
	f.batch(t, "batch", time.Time{})
	cold := f.vm(t, "cold", "src", "batch", false)
	warm := f.vm(t, "warm", "src", "batch", true)
	client, srvURL := startTestDaemon(t, f.d, []APIEndpoint{queueRootCmd, queueCmd}, nil)

	for id, want := range map[uuid.UUID]string{cold: "queued " + mark, warm: "queued"} {
		status, body := probeAPI(t, client, http.MethodGet, srvURL+"/1.0/queue/"+id.String(), nil, nil)
		require.Equal(t, http.StatusOK, status)
		var one struct {
			Metadata api.QueueEntry `json:"metadata"`
		}

		require.NoError(t, json.Unmarshal([]byte(body), &one))
		require.Equal(t, id, one.Metadata.InstanceUUID)
		require.Equal(t, want, one.Metadata.MigrationStatusMessage)
		require.Equal(t, "queued", f.entry(t, id).MigrationStatusMessage)
	}

	status, body := probeAPI(t, client, http.MethodGet, srvURL+"/1.0/queue?recursion=1", nil, nil)
	require.Equal(t, http.StatusOK, status)
	var list struct {
		Metadata []api.QueueEntry `json:"metadata"`
	}

	require.NoError(t, json.Unmarshal([]byte(body), &list))
	require.Len(t, list.Metadata, 2)
	require.ElementsMatch(t, []uuid.UUID{cold, warm}, []uuid.UUID{list.Metadata[0].InstanceUUID, list.Metadata[1].InstanceUUID})
	for _, entry := range list.Metadata {
		want := "queued"
		if entry.InstanceUUID == cold {
			want += " " + mark
		}

		require.Equal(t, want, entry.MigrationStatusMessage)
	}
}
