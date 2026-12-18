package worker

import (
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migratekit/nbdkit"
	"github.com/FuturFusion/migration-manager/shared/api"
)

func TestOpenVDDKLibrary(t *testing.T) {
	root := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(root, "lib"), 0o755))
	lib := filepath.Join(root, "lib", "libvixDiskLib.so.8.0.3")
	require.NoError(t, os.WriteFile(lib, []byte("kit"), 0o644))
	require.NoError(t, os.Symlink("libvixDiskLib.so.8.0.3", filepath.Join(root, "lib", "libvixDiskLib.so.8")))
	require.NoError(t, os.Symlink("lib", filepath.Join(root, "lib64")))

	sum := fmt.Sprintf("%x", sha256.Sum256([]byte("kit")))

	library, err := openVDDKLibrary(root, sum)
	require.NoError(t, err)
	require.Equal(t, nbdkit.DiskLibrary{Provider: api.DISKLIBRARY_OPENVDDK, Root: root, ExpectedSHA256: sum}, library)

	_, err = openVDDKLibrary(root, nbdkit.OpenVDDKLibrarySHA256)
	require.ErrorContains(t, err, "SHA-256 mismatch")

	_, err = openVDDKLibrary(filepath.Join(root, "missing"), sum)
	require.ErrorContains(t, err, "is missing from")

	link := filepath.Join(root, "lib", "libvixDiskLib.so.8")
	require.NoError(t, os.Rename(link, filepath.Join(root, "lib", "libvixDiskLib.so.7")))
	_, err = openVDDKLibrary(root, sum)
	require.ErrorIs(t, err, os.ErrNotExist)

	require.NoError(t, os.WriteFile(link, []byte("kit"), 0o644))
	_, err = openVDDKLibrary(root, sum)
	require.ErrorContains(t, err, "is missing from")
}
