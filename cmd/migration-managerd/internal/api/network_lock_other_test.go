//go:build !linux

package api

import (
	"testing"
)

// lockNetworkTest has no host-wide lock outside Linux: the gates of the shared build host run on Linux.
func lockNetworkTest(t *testing.T) {
	t.Helper()
}
