package sys

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestWorkerDigestCache(t *testing.T) {
	s, raw, _ := newWorkerTestOS(t)
	opens := countOpens(t)

	first, err := s.WorkerDigest("x86_64")
	require.NoError(t, err)
	require.Equal(t, 2, *opens)

	// A cache hit reads no file.
	again, err := s.WorkerDigest("x86_64")
	require.NoError(t, err)
	require.Equal(t, first, again)
	require.Equal(t, 2, *opens)

	// A rewrite of the same size with the modification time set back still changes the change time.
	info, err := os.Stat(raw)
	require.NoError(t, err)
	time.Sleep(10 * time.Millisecond)
	require.NoError(t, os.WriteFile(raw, []byte("raw imagE"), 0o644))
	require.NoError(t, os.Chtimes(raw, info.ModTime(), info.ModTime()))

	changed, err := s.WorkerDigest("x86_64")
	require.NoError(t, err)
	require.NotEqual(t, first, changed)
	require.Equal(t, 3, *opens)
}

func TestWorkerDigestReplacedWhileRead(t *testing.T) {
	s, raw, _ := newWorkerTestOS(t)

	// The path is replaced after the file was opened: the digest is returned but not kept.
	replaced := false
	orig := openFile
	openFile = func(name string) (*os.File, error) {
		f, err := orig(name)
		if err == nil && name == raw && !replaced {
			replaced = true
			next := filepath.Join(filepath.Dir(raw), "next.img")
			require.NoError(t, os.WriteFile(next, []byte("new image"), 0o644))
			require.NoError(t, os.Rename(next, raw))
		}

		return f, err
	}

	t.Cleanup(func() { openFile = orig })

	first, err := s.WorkerDigest("x86_64")
	require.NoError(t, err)
	require.True(t, replaced)
	require.NotContains(t, s.digests, raw)

	// The next call reads the new file instead of a kept digest of the old one.
	second, err := s.WorkerDigest("x86_64")
	require.NoError(t, err)
	require.NotEqual(t, first, second)
}
