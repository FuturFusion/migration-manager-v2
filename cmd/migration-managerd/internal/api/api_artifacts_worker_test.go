package api

import (
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/shared/api"
)

func TestArtifactWorkerAccess(t *testing.T) {
	d := daemonSetup(t)
	close(d.migrationCh)

	instanceUUID := uuid.New()
	secret := uuid.New()
	d.queue = workerTokenQueue{
		QueueService: d.queue,
		entries: map[uuid.UUID]migration.QueueEntry{
			instanceUUID: {InstanceUUID: instanceUUID, SecretToken: secret},
		},
	}

	client, serverURL := startTestDaemon(t, d, []APIEndpoint{artifactsCmd, artifactCmd, artifactFilesCmd, artifactFileCmd}, nil)
	transport, ok := client.Transport.(*http.Transport)
	require.True(t, ok)
	workerTransport := transport.Clone()
	workerTransport.TLSClientConfig.Certificates = nil
	t.Cleanup(workerTransport.CloseIdleConnections)
	workerClient := &http.Client{Transport: workerTransport}

	artifact, err := d.artifact.Create(t.Context(), migration.Artifact{
		UUID: uuid.New(),
		Type: api.ARTIFACTTYPE_SDK,
		Properties: api.ArtifactPut{
			SourceType:  api.SOURCETYPE_VMWARE,
			Description: "original",
		},
	})
	require.NoError(t, err)

	const fileName = "vmware-sdk.tar.gz"
	const fileContent = "original SDK content"
	require.NoError(t, d.artifact.WriteFile(artifact.UUID, fileName, io.NopCloser(strings.NewReader(fileContent))))
	beforeArtifact, err := d.artifact.GetByUUID(t.Context(), artifact.UUID)
	require.NoError(t, err)
	beforeArtifacts, err := d.artifact.GetAll(t.Context())
	require.NoError(t, err)

	createJSON, err := json.Marshal(api.ArtifactPost{
		Type: api.ARTIFACTTYPE_DRIVER,
		ArtifactPut: api.ArtifactPut{
			OS:            api.OSTYPE_WINDOWS,
			Architectures: []string{"x86_64"},
			Versions:      []string{"Server 2022"},
		},
	})
	require.NoError(t, err)
	updatedProperties := api.ArtifactPut{
		SourceType:  api.SOURCETYPE_VMWARE,
		Description: "updated",
	}

	updateJSON, err := json.Marshal(updatedProperties)
	require.NoError(t, err)

	const collectionPath = "/1.0/artifacts"
	artifactPath := collectionPath + "/" + artifact.UUID.String()
	filesPath := artifactPath + "/files"
	filePath := filesPath + "/" + fileName
	workerQuery := "?" + url.Values{
		"instance": {instanceUUID.String()},
		"secret":   {secret.String()},
	}.Encode()

	checkReads := func(t *testing.T, readClient *http.Client, query string) {
		t.Helper()

		status, body := probeAPI(t, readClient, http.MethodGet, serverURL+collectionPath+query, nil, nil)
		require.Equal(t, http.StatusOK, status, body)
		var list struct {
			Metadata []api.Artifact `json:"metadata"`
		}

		require.NoError(t, json.Unmarshal([]byte(body), &list))
		require.Contains(t, list.Metadata, beforeArtifact.ToAPI())

		status, body = probeAPI(t, readClient, http.MethodGet, serverURL+filePath+query, nil, nil)
		require.Equal(t, http.StatusOK, status, body)
		require.Equal(t, fileContent, body)
	}

	checkReads(t, workerClient, workerQuery)
	tests := []struct {
		name   string
		method string
		path   string
		body   string
	}{
		{name: "create_artifact", method: http.MethodPost, path: collectionPath, body: string(createJSON)},
		{name: "get_artifact", method: http.MethodGet, path: artifactPath},
		{name: "update_artifact", method: http.MethodPut, path: artifactPath, body: string(updateJSON)},
		{name: "delete_artifact", method: http.MethodDelete, path: artifactPath},
		{name: "upload_file", method: http.MethodPost, path: filesPath, body: "replacement SDK content"},
		{name: "delete_file", method: http.MethodDelete, path: filePath},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			status, body := probeAPI(t, workerClient, tt.method, serverURL+tt.path+workerQuery, strings.NewReader(tt.body), nil)
			require.Equal(t, http.StatusUnauthorized, status, body)

			afterArtifacts, err := d.artifact.GetAll(t.Context())
			require.NoError(t, err)
			require.Len(t, afterArtifacts, len(beforeArtifacts))
			afterArtifact, err := d.artifact.GetByUUID(t.Context(), artifact.UUID)
			require.NoError(t, err)
			require.Equal(t, beforeArtifact, afterArtifact)
			checkReads(t, workerClient, workerQuery)
		})
	}

	t.Run("administrator", func(t *testing.T) {
		adminRequest := func(method, path, body string) string {
			t.Helper()
			status, responseBody := probeAPI(t, client, method, serverURL+path, strings.NewReader(body), nil)
			require.GreaterOrEqual(t, status, http.StatusOK, responseBody)
			require.Less(t, status, http.StatusMultipleChoices, responseBody)
			return responseBody
		}

		checkReads(t, client, "")
		body := adminRequest(http.MethodGet, artifactPath, "")
		var metadata struct {
			Metadata api.Artifact `json:"metadata"`
		}

		require.NoError(t, json.Unmarshal([]byte(body), &metadata))
		require.Equal(t, beforeArtifact.ToAPI(), metadata.Metadata)

		adminRequest(http.MethodPost, collectionPath, string(createJSON))
		all, err := d.artifact.GetAll(t.Context())
		require.NoError(t, err)
		require.Len(t, all, len(beforeArtifacts)+1)

		adminRequest(http.MethodPut, artifactPath, string(updateJSON))
		updated, err := d.artifact.GetByUUID(t.Context(), artifact.UUID)
		require.NoError(t, err)
		require.Equal(t, updatedProperties, updated.Properties)

		const replacementContent = "administrator SDK content"
		adminRequest(http.MethodPost, filesPath, replacementContent)
		require.Equal(t, replacementContent, adminRequest(http.MethodGet, filePath, ""))

		adminRequest(http.MethodDelete, filePath, "")
		files, err := d.artifact.GetFiles(artifact.UUID)
		require.NoError(t, err)
		require.NotContains(t, files, fileName)

		adminRequest(http.MethodDelete, artifactPath, "")
		_, err = d.artifact.GetByUUID(t.Context(), artifact.UUID)
		require.ErrorIs(t, err, migration.ErrNotFound)
		all, err = d.artifact.GetAll(t.Context())
		require.NoError(t, err)
		require.Len(t, all, len(beforeArtifacts))
	})
}
