package migration_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/server/sys"
)

// TestArtifact_DeleteFileStaysInTheArtifactDirectory checks that DeleteFile accepts only one element of the directory of
// the artifact and never removes anything outside it.
func TestArtifact_DeleteFileStaysInTheArtifactDirectory(t *testing.T) {
	cases := []struct {
		name      string
		fileName  string
		wantValid bool
	}{
		{name: "empty", fileName: ""},
		{name: "dot", fileName: "."},
		{name: "parent", fileName: ".."},
		{name: "absolute", fileName: "/abs"},
		{name: "nested", fileName: "sub/file"},
		{name: "dot prefix", fileName: "./file"},
		{name: "parent inside", fileName: "sub/../file"},
		{name: "trailing separator", fileName: "file/"},
		{name: "escape to sibling", fileName: "../sibling"},
		{name: "file", fileName: "file", wantValid: true},
		{name: "part file", fileName: "file.part", wantValid: true},
		{name: "two dots in one element", fileName: "..x", wantValid: true},
		{name: "missing", fileName: "missing", wantValid: true},
		{name: "listed directory", fileName: "sub", wantValid: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			artifactDir := filepath.Join(root, "artifacts")
			svc := migration.NewArtifactService(nil, &sys.OS{ArtifactDir: artifactDir})
			id := uuid.New()

			dir := svc.FileDirectory(id)
			require.NoError(t, os.MkdirAll(filepath.Join(dir, "sub"), 0o755))
			for _, name := range []string{"file", "file.part", "..x", "sub/file"} {
				require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(name), 0o600))
			}

			sibling := filepath.Join(artifactDir, "sibling")
			require.NoError(t, os.WriteFile(sibling, []byte("sibling"), 0o600))
			abs := filepath.Join(root, "abs")
			require.NoError(t, os.WriteFile(abs, []byte("abs"), 0o600))

			err := svc.DeleteFile(id, tc.fileName)
			if !tc.wantValid {
				var validationErr migration.ErrValidation
				require.ErrorAs(t, err, &validationErr)

				for _, name := range []string{"file", "file.part", "..x", "sub/file"} {
					_, err := os.Stat(filepath.Join(dir, name))
					require.NoError(t, err, "%q was removed", name)
				}
			} else {
				require.NoError(t, err)
				_, err = os.Stat(filepath.Join(dir, tc.fileName))
				require.True(t, os.IsNotExist(err), "%q is still there: %v", tc.fileName, err)
			}

			_, err = os.Stat(sibling)
			require.NoError(t, err, "a file outside the artifact directory was removed")
			_, err = os.Stat(abs)
			require.NoError(t, err, "a file outside the artifact directory was removed")
		})
	}
}
