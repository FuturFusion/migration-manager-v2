//go:build linux

package api

import (
	"errors"
	"os"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
)

// networkTestLock is a fixed path, not os.TempDir(): test runs with different TMPDIR values share one host port.
const networkTestLock = "/tmp/migration-manager-network-test.lock"

// lockNetworkTest holds a host-wide lock until the test ends, so that two test runs on one host never bind the default
// port at the same time. The lock file stays: a removed file would let a waiter lock another inode.
func lockNetworkTest(t *testing.T) {
	t.Helper()

	f, err := os.OpenFile(networkTestLock, os.O_CREATE|os.O_RDWR, 0o666)
	require.NoError(t, err)
	t.Cleanup(func() { _ = f.Close() })

	for {
		err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX)
		if !errors.Is(err, syscall.EINTR) {
			break
		}
	}

	require.NoError(t, err)
	t.Cleanup(func() { _ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN) })
}
