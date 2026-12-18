//go:build linux

package util

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestRunProbe(t *testing.T) {
	outer, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()

	require.Equal(t, 30*time.Second, ProbeTimeout)
	out, err := RunProbe(outer, ProbeTimeout, "/bin/sh", "-c", `printf %s "$1"`, "probe", "metadata")
	require.NoError(t, err)
	require.Equal(t, "metadata", out)

	_, err = RunProbe(outer, ProbeTimeout, "/bin/sh", "-c", "exit 8")
	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit)
	require.Equal(t, 8, exit.ExitCode())

	ctx, cancel := context.WithCancelCause(outer)
	cause := errors.New("Discovery stopped")
	cancel(cause)
	marker := filepath.Join(t.TempDir(), "started")
	_, err = RunProbe(ctx, ProbeTimeout, "/bin/sh", "-c", `: > "$1"`, "probe", marker)
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorIs(t, err, cause)
	require.NoFileExists(t, marker)
}

func TestRunProbeDeadline(t *testing.T) {
	outer, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()

	// Replace the shell so the probe has no descendant that could retain a pipe.
	ready := filepath.Join(t.TempDir(), "ready")
	done := make(chan error, 1)
	go func() {
		_, err := RunProbe(outer, time.Second, "/bin/sh", "-c", `echo $$ > "$1"; exec /bin/sleep 30`, "probe", ready)
		done <- err
	}()

	require.Eventually(t, func() bool {
		data, err := os.ReadFile(ready)
		return err == nil && bytes.HasSuffix(data, []byte("\n"))
	}, 3*time.Second, 5*time.Millisecond)

	data, err := os.ReadFile(ready)
	require.NoError(t, err)
	var pid int
	_, err = fmt.Sscan(string(data), &pid)
	require.NoError(t, err)
	require.Greater(t, pid, 1)
	process, err := os.FindProcess(pid)
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = process.Kill()
		_ = process.Release()
	})

	select {
	case err := <-done:
		require.NoError(t, outer.Err())
		require.ErrorIs(t, err, context.DeadlineExceeded)
		var exit *exec.ExitError
		require.ErrorAs(t, err, &exit)
	case <-outer.Done():
		t.Fatal("Probe exceeded the fixture deadline")
	}
}
