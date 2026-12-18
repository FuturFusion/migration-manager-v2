package api

import (
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// artifactDeleteRecorder counts the file deletions that the handlers ask the artifact service for.
type artifactDeleteRecorder struct {
	migration.ArtifactService

	deletes atomic.Int64
}

func (r *artifactDeleteRecorder) DeleteFile(id uuid.UUID, fileName string) error {
	r.deletes.Add(1)
	return r.ArtifactService.DeleteFile(id, fileName)
}

// TestArtifactFileDeleteOnlyListedFile checks that a file delete never leaves the directory of the artifact: a name with
// an escaped path separator, or any name that the artifact does not list, answers 404 and deletes nothing.
func TestArtifactFileDeleteOnlyListedFile(t *testing.T) {
	d := daemonSetup(t)
	t.Cleanup(func() { require.NoError(t, d.db.Close()) })
	close(d.migrationCh)

	client, serverURL := startTestDaemon(t, d, []APIEndpoint{artifactCmd, artifactFilesCmd, artifactFileCmd}, nil)

	art, err := d.artifact.Create(t.Context(), migration.Artifact{
		UUID:       uuid.New(),
		Type:       api.ARTIFACTTYPE_SDK,
		Properties: api.ArtifactPut{SourceType: api.SOURCETYPE_VMWARE},
	})
	require.NoError(t, err)

	const fileName = "vmware-sdk.tar.gz"
	const fileContent = "SDK content"
	require.NoError(t, d.artifact.WriteFile(art.UUID, fileName, io.NopCloser(strings.NewReader(fileContent))))

	// The marker sits next to the directory of the artifact, inside the temporary folder of the test daemon.
	artifactDir := d.artifact.FileDirectory(art.UUID)
	marker := filepath.Join(filepath.Dir(artifactDir), "marker538")
	require.NoError(t, os.WriteFile(marker, []byte("marker"), 0o600))

	recorder := &artifactDeleteRecorder{ArtifactService: d.artifact}
	d.artifact = recorder

	filesURL := serverURL + "/1.0/artifacts/" + art.UUID.String() + "/files/"
	for _, name := range []string{"%2E%2E%2Fmarker538", "%2E%2E%2F%2E%2E%2Fmarker538", "not-listed.tar.gz"} {
		req, err := http.NewRequest(http.MethodDelete, filesURL+name, nil)
		require.NoError(t, err)
		require.True(t, strings.HasSuffix(req.URL.EscapedPath(), "/files/"+name), "The request must keep the escaped name %q", name)

		status, body := probeAPI(t, client, http.MethodDelete, filesURL+name, nil, nil)
		require.Equal(t, http.StatusNotFound, status, "%s: %s", name, body)
		require.Contains(t, body, "not found in artifact", name)

		content, err := os.ReadFile(marker)
		require.NoError(t, err, "%s removed the marker outside the artifact", name)
		require.Equal(t, "marker", string(content))
		content, err = os.ReadFile(filepath.Join(artifactDir, fileName))
		require.NoError(t, err, name)
		require.Equal(t, fileContent, string(content))
	}

	require.Zero(t, recorder.deletes.Load(), "A name that the artifact does not list reached the file deletion")

	status, body := probeAPI(t, client, http.MethodDelete, filesURL+fileName, nil, nil)
	require.Equal(t, http.StatusOK, status, body)
	_, err = os.Stat(filepath.Join(artifactDir, fileName))
	require.True(t, os.IsNotExist(err), "The listed file was not deleted: %v", err)

	status, body = probeAPI(t, client, http.MethodDelete, filesURL+fileName, nil, nil)
	require.Equal(t, http.StatusNotFound, status, body)
	require.Equal(t, int64(1), recorder.deletes.Load())

	_, err = os.Stat(marker)
	require.NoError(t, err)
}
