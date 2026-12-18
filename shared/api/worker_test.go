package api

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

func TestWorkerResponseChangedBytes(t *testing.T) {
	zero := int64(0)
	some := int64(1073741824)

	tests := []struct {
		name     string
		changed  *int64
		wantJSON string
		wantYAML string
	}{
		{name: "unknown is omitted", changed: nil, wantJSON: "", wantYAML: ""},
		{name: "a measured zero is sent", changed: &zero, wantJSON: `"changed_bytes":0`, wantYAML: "changed_bytes: 0"},
		{name: "a value is sent", changed: &some, wantJSON: `"changed_bytes":1073741824`, wantYAML: "changed_bytes: 1073741824"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resp := WorkerResponse{Status: WORKERRESPONSE_SUCCESS, ChangedBytes: tc.changed}

			b, err := json.Marshal(resp)
			require.NoError(t, err)
			y, err := yaml.Marshal(resp)
			require.NoError(t, err)
			if tc.wantJSON == "" {
				require.NotContains(t, string(b), "changed_bytes")
				require.NotContains(t, string(y), "changed_bytes")
			} else {
				require.Contains(t, string(b), tc.wantJSON)
				require.Contains(t, string(y), tc.wantYAML)
			}

			var back WorkerResponse
			require.NoError(t, json.Unmarshal(b, &back))
			require.Equal(t, tc.changed, back.ChangedBytes)
		})
	}

	// A response of an older worker has no field and decodes as unknown.
	var legacy WorkerResponse
	require.NoError(t, json.Unmarshal([]byte(`{"status":2,"status_message":"done","metadata":null}`), &legacy))
	require.Nil(t, legacy.ChangedBytes)
}
