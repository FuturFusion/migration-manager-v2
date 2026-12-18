package worker

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// TestFortigateDetermineVersion runs the real embedded version probe against a test tree: it must read only the
// regular gzip file that the config link names in the guest's config directory, and only its bounded first line.
func TestFortigateDetermineVersion(t *testing.T) {
	const (
		scriptName = "fortigate-determine-version.sh"
		leaf       = "global.conf.gz"
		version    = "7.4.3"
		header     = "#config-version=FGT60F-7.4.3-build1234"
		valid      = header + "\nother configuration\n"
		limit      = 4096
	)

	script, err := embeddedScripts.ReadFile("scripts/" + scriptName)
	if err != nil {
		t.Fatal(err)
	}

	scriptPath := filepath.Join(t.TempDir(), scriptName)
	err = os.WriteFile(scriptPath, script, 0o600)
	if err != nil {
		t.Fatal(err)
	}

	atLimit := header + strings.Repeat("x", limit-len(header)-1) + "\n"
	overLimit := header + strings.Repeat("x", limit-len(header)) + "\n"
	huge := header + strings.Repeat("x", 8<<20)

	tests := []struct {
		name   string
		layout string
		body   string
		want   string
	}{
		{"valid", "normal", valid, version},
		{"literal target basename", "literal", valid, version},
		{"payload symlink", "payload-link", valid, ""},
		{"config symlink", "config-link", valid, ""},
		{"payload FIFO", "fifo", "", ""},
		{"plain text payload", "plain", valid, ""},
		{"huge unterminated header", "normal", huge, ""},
		{"short unterminated header", "normal", header, ""},
		{"newline at limit", "normal", atLimit, version},
		{"newline beyond limit", "normal", overLimit, ""},
		{"missing prefix", "normal", "#other-version=FGT60F-7.4.3-build\n", ""},
		{"malformed version", "normal", "#config-version=FGT60F-7.4.x-build\n", ""},
		{"extra version component", "normal", "#config-version=FGT60F-7.4.3.1-build\n", ""},
		{"empty model, as before", "normal", "#config-version=-7.4.3-build\n", version},
		{"no build suffix, as before", "normal", "#config-version=FGT60F-7.4.3\n", version},
		{"embedded NUL in version", "normal", "#config-version=FGT60F-7.4.\x003-build\n", ""},
		{"invalid first line before a valid header", "normal", "junk\n" + valid, ""},
		{"valid header before a huge body", "normal", valid + huge, version},
		{"control is regular file", "regular-control", valid, ""},
		{"parent target", "parent", valid, ""},
		{"root target", "root", valid, ""},
		{"dot target", "dot", valid, ""},
		{"trailing newline in target", "newline-target", valid, ""},
		{"existing name with a trailing newline", "newline-name", valid, version},
		{"existing name with a leading dash", "dash-name", valid, version},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}

			prefix := t.TempDir()
			mount := filepath.Join(prefix, "run", "mount", "target")
			config := filepath.Join(mount, "config")
			outside := filepath.Join(prefix, "worker")

			must(os.MkdirAll(mount, 0o700))
			must(os.Mkdir(outside, 0o700))

			if tc.layout == "config-link" {
				must(os.Symlink(outside, config))
				config = outside
			} else {
				must(os.Mkdir(config, 0o700))
			}

			control := filepath.Join(config, "sys_global.conf.gz")
			payload := filepath.Join(config, leaf)
			target := leaf

			switch tc.layout {
			case "literal":
				// Resolving this target would select a different basename.
				target = filepath.Join(outside, leaf)
				must(os.Symlink("different.gz", target))
			case "payload-link":
				workerFile := filepath.Join(outside, leaf)
				must(os.Symlink(workerFile, payload))
				payload = workerFile
			case "parent":
				target = ".."
				payload = filepath.Join(config, filepath.Base(mount))
			case "root":
				target = "/"
			case "dot":
				target = "."
				payload = filepath.Join(config, "config")
			case "newline-target":
				target = leaf + "\n"
			case "newline-name":
				target = leaf + "\n"
				payload = filepath.Join(config, leaf+"\n")
			case "dash-name":
				target = "-" + leaf
				payload = filepath.Join(config, "-"+leaf)
			}

			if tc.layout == "regular-control" {
				payload = control
			} else {
				must(os.Symlink(target, control))
			}

			switch tc.layout {
			case "fifo":
				must(syscall.Mkfifo(payload, 0o600))
			case "plain":
				must(os.WriteFile(payload, []byte(tc.body), 0o600))
			default:
				var buf bytes.Buffer
				zw := gzip.NewWriter(&buf)
				_, err := zw.Write([]byte(tc.body))
				must(err)
				must(zw.Close())
				must(os.WriteFile(payload, buf.Bytes(), 0o600))
			}

			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()

			cmd := exec.CommandContext(ctx, "/bin/sh", scriptPath)
			cmd.Env = []string{"PATH=/usr/bin:/bin", "LC_ALL=C", "MM_TEST_ROOT=" + prefix}
			cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

			// Kill the shell and the pipeline children if the probe blocks.
			cmd.Cancel = func() error {
				err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
				if errors.Is(err, syscall.ESRCH) {
					return os.ErrProcessDone
				}

				return err
			}

			cmd.WaitDelay = time.Second

			var stderr bytes.Buffer
			cmd.Stderr = &stderr

			out, err := cmd.Output()
			if ctx.Err() != nil {
				t.Fatalf("probe timed out: %v", ctx.Err())
			}

			if tc.want == "" {
				var exitErr *exec.ExitError
				if !errors.As(err, &exitErr) || exitErr.ExitCode() != 1 {
					t.Fatalf("expected exit 1, got %v; stderr=%q", err, stderr.String())
				}
			} else if err != nil {
				t.Fatalf("probe failed: %v; stderr=%q", err, stderr.String())
			}

			if string(out) != tc.want {
				t.Fatalf("stdout = %q, want %q", out, tc.want)
			}
		})
	}
}
