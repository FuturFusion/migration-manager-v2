package sys

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// requireRemoved waits until path no longer exists.
func requireRemoved(t *testing.T, path string) {
	t.Helper()

	require.Eventually(t, func() bool {
		_, err := os.Stat(path)
		return errors.Is(err, fs.ErrNotExist)
	}, 10*time.Second, 10*time.Millisecond)
}

// prefixedEntries returns the entries of the cache that the crash cleanup removes.
func prefixedEntries(t *testing.T, s *OS) []string {
	t.Helper()

	matches, err := filepath.Glob(filepath.Join(s.CacheDir, WorkerImageBuildPrefix+"*"))
	require.NoError(t, err)
	return matches
}

// Two builds of the same architecture never share an image file: a build that starts while another one's image is
// read, with other inputs, does not change the bytes of that image, and the end of one build does not remove the other.
func TestLoadWorkerImageIsPrivate(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("Needs GNU tar")
	}

	s, _, binary := newWorkerTestOS(t)

	ctxA, cancelA := context.WithCancel(t.Context())
	defer cancelA()

	pathA, _, err := s.LoadWorkerImage(ctxA, "x86_64")
	require.NoError(t, err)

	// A reader of image A is open while image B is built.
	readerA, err := os.Open(pathA)
	require.NoError(t, err)
	defer func() { _ = readerA.Close() }()

	require.NoError(t, os.WriteFile(binary, []byte("another worker binary"), 0o755))
	ctxB, cancelB := context.WithCancel(t.Context())
	defer cancelB()

	pathB, _, err := s.LoadWorkerImage(ctxB, "x86_64")
	require.NoError(t, err)
	require.NotEqual(t, filepath.Dir(pathA), filepath.Dir(pathB))
	infoA, err := os.Stat(pathA)
	require.NoError(t, err)
	infoB, err := os.Stat(pathB)
	require.NoError(t, err)
	require.False(t, os.SameFile(infoA, infoB))

	// The reader of A reads the complete image A: its bytes have the checksum of its name.
	h := sha256.New()
	_, err = io.Copy(h, readerA)
	require.NoError(t, err)
	var sum [sha256.Size]byte
	copy(sum[:], h.Sum(nil))
	require.NoError(t, CheckWorkerImageCopy(pathA, sum))

	// The end of B removes B only.
	cancelB()
	requireRemoved(t, filepath.Dir(pathB))
	require.FileExists(t, pathA)

	cancelA()
	requireRemoved(t, filepath.Dir(pathA))
	require.Empty(t, prefixedEntries(t, s))
}

// A build that fails removes its private folder at once, also while the context is still live.
func TestLoadWorkerImageFailureCleanup(t *testing.T) {
	s, _, binary := newWorkerTestOS(t)

	// The worker binary is a directory: the raw image exists, but the binary copy fails.
	require.NoError(t, os.Remove(binary))
	require.NoError(t, os.Mkdir(binary, 0o755))

	_, _, err := s.LoadWorkerImage(t.Context(), "x86_64")
	require.Error(t, err)
	require.Empty(t, prefixedEntries(t, s))
}

// A context that cannot end would never remove the image, so it is refused before anything is written.
func TestLoadWorkerImageNeedsAnEndingContext(t *testing.T) {
	s, _, _ := newWorkerTestOS(t)

	_, _, err := s.LoadWorkerImage(context.Background(), "x86_64")
	require.ErrorContains(t, err, "context that can end")
	require.Empty(t, prefixedEntries(t, s))

	// The context is checked first: with a cache that does not exist, any later step would fail with another error.
	s.CacheDir = filepath.Join(t.TempDir(), "missing")
	_, _, err = s.LoadWorkerImage(context.Background(), "x86_64")
	require.ErrorContains(t, err, "context that can end")
}

// The check accepts only the checksum of the name.
func TestCheckWorkerImageCopy(t *testing.T) {
	sum := sha256.Sum256([]byte("worker image"))
	dir := t.TempDir()

	require.NoError(t, CheckWorkerImageCopy(filepath.Join(dir, fmt.Sprintf("%x.img", sum)), sum))
	require.Error(t, CheckWorkerImageCopy(filepath.Join(dir, fmt.Sprintf("%x.img", sha256.Sum256([]byte("other")))), sum))
	require.Error(t, CheckWorkerImageCopy(filepath.Join(dir, "worker.img"), sum))
	require.Error(t, CheckWorkerImageCopy(filepath.Join(dir, fmt.Sprintf("%X.img", sum)), sum))
}
