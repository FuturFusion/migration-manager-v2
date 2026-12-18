package sys

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/util"
)

// The architecture is part of the worker image file name (#548): a value that is not one path element is refused before
// any file is read, also when a file exists at the path it would point to.
func TestWorkerImageArchitectureIsOneElement(t *testing.T) {
	s, raw, _ := newWorkerTestOS(t)
	folder := filepath.Dir(raw)

	const escape = "x/../../outside"
	outside := filepath.Join(folder, util.RawWorkerImage(escape))
	require.False(t, strings.HasPrefix(outside, folder+string(filepath.Separator)))
	require.NoError(t, os.WriteFile(outside, []byte("not a worker image"), 0o644))

	for _, arch := range []string{escape, "", "/", ".", "..", "a/b", "../x", "\x00", "x86_64\x00"} {
		want := fmt.Sprintf("Invalid worker image architecture %q", arch)
		path, err := s.WorkerImageExists(arch)
		require.ErrorContains(t, err, want)
		require.Empty(t, path, arch)

		digest, err := s.WorkerDigest(arch)
		require.ErrorContains(t, err, want)
		require.Empty(t, digest, arch)
	}

	path, err := s.WorkerImageExists("x86_64")
	require.NoError(t, err)
	require.Equal(t, raw, path)

	_, err = s.WorkerDigest("x86_64")
	require.NoError(t, err)
}
