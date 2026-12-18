package sys

import (
	"archive/tar"
	"compress/gzip"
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

	"github.com/FuturFusion/migration-manager/internal/util"
)

// newWorkerTestOS returns an OS with a raw worker image and a worker binary for x86_64.
func newWorkerTestOS(t *testing.T) (*OS, string, string) {
	t.Helper()

	dir := t.TempDir()
	s := &OS{CacheDir: filepath.Join(dir, "cache"), UsrDir: filepath.Join(dir, "usr"), ImageDir: filepath.Join(dir, "images")}
	for _, d := range []string{s.CacheDir, s.UsrDir, s.ImageDir} {
		require.NoError(t, os.MkdirAll(d, 0o755))
	}

	raw := filepath.Join(s.CacheDir, util.RawWorkerImage("x86_64"))
	if util.IsIncusOS() {
		raw = filepath.Join(s.ImageDir, util.RawWorkerImage("x86_64"))
	}

	binary := filepath.Join(s.UsrDir, "migration-manager-worker")
	require.NoError(t, os.WriteFile(raw, []byte("raw image"), 0o644))
	require.NoError(t, os.WriteFile(binary, []byte("worker binary"), 0o755))
	require.NoError(t, os.Chmod(binary, 0o755))
	return s, raw, binary
}

func TestWorkerDigest(t *testing.T) {
	s, raw, binary := newWorkerTestOS(t)

	got, err := s.WorkerDigest("x86_64")
	require.NoError(t, err)
	raw0 := sha256.Sum256([]byte("raw image"))
	bin0 := sha256.Sum256([]byte("worker binary"))
	want := sha256.Sum256([]byte("migration-worker-v1\n" + string(raw0[:]) + string(bin0[:])))
	require.Equal(t, want, got)

	// A new instance with identical files gives the same digest.
	s2 := &OS{CacheDir: s.CacheDir, UsrDir: s.UsrDir, ImageDir: s.ImageDir}
	again, err := s2.WorkerDigest("x86_64")
	require.NoError(t, err)
	require.Equal(t, got, again)

	// A change of either file, also of the same size, gives another digest.
	require.NoError(t, os.WriteFile(raw, []byte("raw imagE"), 0o644))
	changedRaw, err := (&OS{CacheDir: s.CacheDir, UsrDir: s.UsrDir, ImageDir: s.ImageDir}).WorkerDigest("x86_64")
	require.NoError(t, err)
	require.NotEqual(t, got, changedRaw)

	require.NoError(t, os.WriteFile(binary, []byte("worker binarY"), 0o755))
	changedBoth, err := (&OS{CacheDir: s.CacheDir, UsrDir: s.UsrDir, ImageDir: s.ImageDir}).WorkerDigest("x86_64")
	require.NoError(t, err)
	require.NotEqual(t, changedRaw, changedBoth)

	// Missing files fail.
	require.NoError(t, os.Remove(binary))
	_, err = s2.WorkerDigest("x86_64")
	require.ErrorContains(t, err, "Missing worker binary")
	require.NoError(t, os.Remove(raw))
	_, err = s2.WorkerDigest("x86_64")
	require.ErrorContains(t, err, "Missing raw worker image")
}

func TestLoadWorkerImageDigest(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("Needs GNU tar")
	}

	s, _, binary := newWorkerTestOS(t)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	path, digest, err := s.LoadWorkerImage(ctx, "x86_64")
	require.NoError(t, err)
	require.FileExists(t, path)

	// The digest of the bytes that went into the image equals the digest of the files.
	want, err := s.WorkerDigest("x86_64")
	require.NoError(t, err)
	require.Equal(t, want, digest)

	// The worker binary is in the image at the seed offset, with its name and mode.
	f, err := os.Open(path)
	require.NoError(t, err)
	defer func() { _ = f.Close() }()

	_, err = f.Seek(616448*512, io.SeekStart)
	require.NoError(t, err)
	gz, err := gzip.NewReader(f)
	require.NoError(t, err)
	defer func() { _ = gz.Close() }()

	tr := tar.NewReader(gz)
	hdr, err := tr.Next()
	require.NoError(t, err)
	require.Equal(t, "migration-manager-worker", hdr.Name)
	info, err := os.Stat(binary)
	require.NoError(t, err)
	require.Equal(t, info.Mode().Perm(), hdr.FileInfo().Mode().Perm())
	payload, err := io.ReadAll(tr)
	require.NoError(t, err)
	require.Equal(t, []byte("worker binary"), payload)

	// The name of the image is the SHA-256 of its bytes, so the copy can be checked against it.
	_, err = f.Seek(0, io.SeekStart)
	require.NoError(t, err)
	h := sha256.New()
	_, err = io.Copy(h, f)
	require.NoError(t, err)
	var sum [sha256.Size]byte
	copy(sum[:], h.Sum(nil))
	require.Equal(t, fmt.Sprintf("%x.img", sum), filepath.Base(path))
	require.NoError(t, CheckWorkerImageCopy(path, sum))
	require.Error(t, CheckWorkerImageCopy(path, sha256.Sum256([]byte("other bytes"))))

	// The image lives in a private build folder in the cache (the crash cleanup finds it by its prefix) until the
	// context ends, also when no consumer ever reads it.
	dir := filepath.Dir(path)
	require.Equal(t, s.CacheDir, filepath.Dir(dir))
	matches, err := filepath.Glob(filepath.Join(s.CacheDir, WorkerImageBuildPrefix+"*"))
	require.NoError(t, err)
	require.Equal(t, []string{dir}, matches)
	cancel()
	require.Eventually(t, func() bool {
		_, err := os.Stat(dir)
		return errors.Is(err, fs.ErrNotExist)
	}, 10*time.Second, 10*time.Millisecond)
}

func TestCopyAndHash(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "src")
	require.NoError(t, os.WriteFile(src, []byte("content"), 0o750))
	require.NoError(t, os.Chmod(src, 0o750))

	dst := filepath.Join(dir, "dst")
	sum, err := copyAndHash(dst, src)
	require.NoError(t, err)
	require.Equal(t, sha256.Sum256([]byte("content")), sum)

	data, err := os.ReadFile(dst)
	require.NoError(t, err)
	require.Equal(t, []byte("content"), data)

	if runtime.GOOS == "linux" {
		info, err := os.Stat(dst)
		require.NoError(t, err)
		require.Equal(t, os.FileMode(0o750), info.Mode().Perm())
	}

	// An existing destination is not overwritten.
	_, err = copyAndHash(dst, src)
	require.Error(t, err)
}

// countOpens counts the files that fileDigest opens.
func countOpens(t *testing.T) *int {
	t.Helper()

	opens := 0
	orig := openFile
	openFile = func(name string) (*os.File, error) {
		opens++
		return orig(name)
	}

	t.Cleanup(func() { openFile = orig })
	return &opens
}

func TestWorkerDigestOpens(t *testing.T) {
	s, _, _ := newWorkerTestOS(t)
	opens := countOpens(t)

	first, err := s.WorkerDigest("x86_64")
	require.NoError(t, err)
	second, err := s.WorkerDigest("x86_64")
	require.NoError(t, err)
	require.Equal(t, first, second)

	// Linux keeps the digests; elsewhere every call reads both files and nothing is kept.
	if runtime.GOOS == "linux" {
		require.Equal(t, 2, *opens)
		require.Len(t, s.digests, 2)
	} else {
		require.Equal(t, 4, *opens)
		require.Empty(t, s.digests)
	}
}
