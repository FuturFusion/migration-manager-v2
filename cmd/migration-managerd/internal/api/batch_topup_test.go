package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"testing"
)

func TestBatchPutResetsOmittedPrecutoverTopup(t *testing.T) {
	f := newAdmissionFixture(t, "")
	client, srvURL := startTestDaemon(t, f.d, []APIEndpoint{batchesCmd, batchCmd}, nil)
	batchesURL := srvURL + "/1.0/batches"
	batchURL := batchesURL + "/b"

	type topup struct {
		Mode           string `json:"precutover_topup,omitempty"`
		MaxPasses      int    `json:"precutover_topup_max_passes,omitempty"`
		ConvergedBytes int64  `json:"precutover_topup_converged_bytes,omitempty"`
	}

	saveAndCheck := func(method, url string, want topup) {
		t.Helper()

		config := struct {
			topup
			Interval string `json:"background_sync_interval"`
			Limit    string `json:"final_background_sync_limit"`
		}{want, "10m", "10m"}

		placement := map[string]string{
			"target":         "tgt",
			"target_project": "default",
			"storage_pool":   "default",
		}

		payload, err := json.Marshal(map[string]any{
			"name":               "b",
			"include_expression": "true",
			"config":             config,
			"defaults":           map[string]any{"placement": placement},
		})
		if err != nil {
			t.Fatal(err)
		}

		status, body := probeAPI(t, client, method, url, bytes.NewReader(payload), nil)
		if status < http.StatusOK || status >= http.StatusMultipleChoices {
			t.Fatalf("%s returned %d: %s", method, status, body)
		}

		status, body = probeAPI(t, client, http.MethodGet, batchURL, nil, nil)
		if status != http.StatusOK {
			t.Fatalf("GET returned %d: %s", status, body)
		}

		var response struct {
			Metadata struct {
				Name   string
				Config topup
			}
		}

		err = json.Unmarshal([]byte(body), &response)
		if err != nil {
			t.Fatal(err)
		}

		if response.Metadata.Name != "b" || response.Metadata.Config != want {
			t.Fatalf("after %s, got %s, want batch b with %+v", method, body, want)
		}
	}

	saveAndCheck(http.MethodPost, batchesURL, topup{
		Mode:           "bounded",
		MaxPasses:      3,
		ConvergedBytes: 4294967296,
	})
	saveAndCheck(http.MethodPut, batchURL, topup{})
}
