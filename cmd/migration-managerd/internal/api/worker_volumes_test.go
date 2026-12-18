package api

import (
	"crypto/sha256"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/util"
)

func TestWorkerVolumesResolveOncePerArch(t *testing.T) {
	calls := map[string]int{}
	boom := errors.New("No worker image")
	w := newWorkerVolumes(func(arch string) ([sha256.Size]byte, error) {
		calls[arch]++
		if arch == "aarch64" {
			return [sha256.Size]byte{}, boom
		}

		return sha256.Sum256([]byte(arch)), nil
	})

	for range 3 {
		id, err := w.resolve("x86_64")
		require.NoError(t, err)
		require.Equal(t, sha256.Sum256([]byte("x86_64")), id.digest)
		require.Equal(t, util.WorkerVolume("x86_64", id.digest), id.volume)

		// An error is kept for the pass too, and does not affect the other architecture.
		_, err = w.resolve("aarch64")
		require.ErrorIs(t, err, boom)
	}

	require.Equal(t, map[string]int{"x86_64": 1, "aarch64": 1}, calls)
}
