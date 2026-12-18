package util

import (
	"crypto/sha256"
	"encoding/hex"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestWorkerNames(t *testing.T) {
	// The device name is frozen, so that VMs of every build are recognised.
	require.Equal(t, "migration-worker-x86_64-v0.8.4", WorkerDevice("x86_64"))
	require.Equal(t, "migration-worker-aarch64-v0.8.4", WorkerDevice("aarch64"))

	// The memory check recognises the device of every architecture spelling, and only the device.
	for _, arch := range []string{"x86_64", "aarch64", "amd64", "arm64"} {
		require.True(t, IsWorkerDevice(WorkerDevice(arch)), arch)
	}

	for _, name := range []string{"root", "migration-worker-x86_64-v0.8.5", "worker-x86_64-v0.8.4", "migration-worker-x86_64-v0.8.4.iso", WorkerVolume("x86_64", sha256.Sum256([]byte("worker")))} {
		require.False(t, IsWorkerDevice(name), name)
	}

	digest := sha256.Sum256([]byte("worker"))
	name := WorkerVolume("x86_64", digest)
	require.Regexp(t, `^migration-worker-x86_64-[0-9a-f]{32}$`, name)
	require.Equal(t, "migration-worker-x86_64-"+hex.EncodeToString(digest[:16]), name)

	// Another digest or architecture gives another name; no name equals a name with a release version.
	other := sha256.Sum256([]byte("other worker"))
	require.NotEqual(t, name, WorkerVolume("x86_64", other))
	require.NotEqual(t, name, WorkerVolume("aarch64", digest))
	require.NotEqual(t, WorkerDevice("x86_64"), name)

	// Only the first 16 bytes count.
	changedTail := digest
	changedTail[31]++
	require.Equal(t, name, WorkerVolume("x86_64", changedTail))
	changedHead := digest
	changedHead[15]++
	require.NotEqual(t, name, WorkerVolume("x86_64", changedHead))
}
