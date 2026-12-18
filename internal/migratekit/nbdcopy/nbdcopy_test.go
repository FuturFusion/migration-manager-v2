//go:build linux

package nbdcopy_test

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/lxc/incus/v7/shared/subprocess"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migratekit/nbdcopy"
)

func TestRun(t *testing.T) {
	tests := []struct {
		name   string
		script string
		stderr string
		failed bool
	}{
		{name: "success", script: "#!/bin/sh\nexit 0\n"},
		{
			name:   "stderr preserved",
			script: "#!/bin/sh\necho 'VixDiskLib_Open: The server refused connection' >&2\nexit 1\n",
			stderr: "VixDiskLib_Open: The server refused connection\n",
			failed: true,
		},
		{name: "empty stderr", script: "#!/bin/sh\nexit 1\n", failed: true},
		{name: "start failure", failed: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			binDir := t.TempDir()
			t.Setenv("PATH", binDir)
			if tt.script != "" {
				err := os.WriteFile(filepath.Join(binDir, "nbdcopy"), []byte(tt.script), 0o755)
				require.NoError(t, err)
			}

			err := nbdcopy.Run(context.Background(), "Importing disk", "source", "destination", 1024, 0, false, "disk", func(string, bool) {})
			if !tt.failed {
				require.NoError(t, err)
				return
			}

			require.Error(t, err)
			require.Contains(t, err.Error(), "Failed to run: nbdcopy --progress=3 --flush source destination")
			var runErr subprocess.RunError
			require.ErrorAs(t, err, &runErr)
			require.Equal(t, tt.stderr, runErr.StdErr().String())
			if tt.script == "" {
				var startErr *exec.Error
				require.ErrorAs(t, err, &startErr)
				return
			}

			require.Contains(t, err.Error(), "exit status 1")
			if tt.stderr != "" {
				require.Contains(t, err.Error(), "VixDiskLib_Open: The server refused connection")
			}

			var exitErr *exec.ExitError
			require.ErrorAs(t, err, &exitErr)
			require.Equal(t, 1, exitErr.ExitCode())
		})
	}
}

func TestRunArguments(t *testing.T) {
	tests := []struct {
		name        string
		clean       bool
		requestSize int64
		want        string
	}{
		{name: "used target", want: "--progress=3\n--flush\nsource\ndestination\n"},
		{name: "clean target", clean: true, want: "--progress=3\n--flush\nsource\ndestination\n--destination-is-zero\n"},
		{name: "request size", requestSize: 4194304, want: "--progress=3\n--flush\n--request-size=4194304\nsource\ndestination\n"},
		{name: "request size, clean target", clean: true, requestSize: 4194304, want: "--progress=3\n--flush\n--request-size=4194304\nsource\ndestination\n--destination-is-zero\n"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			binDir := t.TempDir()
			t.Setenv("PATH", binDir)
			record := filepath.Join(binDir, "args")
			script := "#!/bin/sh\nfor arg in \"$@\"; do echo \"$arg\" >> '" + record + "'; done\nexit 0\n"
			err := os.WriteFile(filepath.Join(binDir, "nbdcopy"), []byte(script), 0o755)
			require.NoError(t, err)

			err = nbdcopy.Run(context.Background(), "Importing disk", "source", "destination", 1024, tt.requestSize, tt.clean, "disk", func(string, bool) {})
			require.NoError(t, err)

			// The flush option is sent with every full copy.
			args, err := os.ReadFile(record)
			require.NoError(t, err)
			require.Equal(t, tt.want, string(args))
		})
	}
}

func TestRunCancel(t *testing.T) {
	binDir := t.TempDir()
	t.Setenv("PATH", binDir)
	script := "#!/bin/sh\necho 50/100 >&3\nexec /bin/sleep 30\n"
	err := os.WriteFile(filepath.Join(binDir, "nbdcopy"), []byte(script), 0o755)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var mu sync.Mutex
	updates := []string{}
	start := time.Now()
	err = nbdcopy.Run(ctx, "Importing disk", "source", "destination", 1024, 0, false, "disk", func(status string, _ bool) {
		mu.Lock()
		updates = append(updates, status)
		mu.Unlock()
		cancel()
	})

	require.ErrorContains(t, err, "signal: killed")
	require.Less(t, time.Since(start), 10*time.Second)

	// The progress reader is joined: its update was delivered before Run returned.
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []string{`Importing disk "disk": 50.00% complete`}, updates)
}

func TestRunJoinsProgress(t *testing.T) {
	for _, status := range []string{"0", "1"} {
		t.Run("exit "+status, func(t *testing.T) {
			binDir := t.TempDir()
			t.Setenv("PATH", binDir)
			script := "#!/bin/sh\necho 10/100 >&3\necho 50/100 >&3\necho 100/100 >&3\nexit " + status + "\n"
			err := os.WriteFile(filepath.Join(binDir, "nbdcopy"), []byte(script), 0o755)
			require.NoError(t, err)

			var mu sync.Mutex
			updates := 0
			err = nbdcopy.Run(context.Background(), "Importing disk", "source", "destination", 1024, 0, false, "disk", func(string, bool) {
				time.Sleep(50 * time.Millisecond)
				mu.Lock()
				updates++
				mu.Unlock()
			})
			if status == "0" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}

			// Slow callbacks for every line finished before Run returned.
			mu.Lock()
			defer mu.Unlock()
			require.Equal(t, 3, updates)
		})
	}
}
