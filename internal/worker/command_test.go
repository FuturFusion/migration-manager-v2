//go:build linux

package worker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lxc/incus/v7/shared/subprocess"
	"github.com/stretchr/testify/require"
)

func TestCommandTimeouts(t *testing.T) {
	policy := productionCommandPolicy()
	require.Equal(t, 10*time.Second, policy.termGrace)
	require.Equal(t, 15*time.Second, policy.waitDelay)
	require.Equal(t, 30*time.Second, probeTimeout)
	require.Equal(t, 2*time.Minute, storageTimeout)
	require.Equal(t, 30*time.Second, clonePopulateTimeout)
	require.Equal(t, 5*time.Minute, mountTimeout)
	require.Equal(t, 5*time.Minute, cloneScriptTimeout)
	require.Equal(t, 30*time.Minute, guestScriptTimeout)
	require.Equal(t, 5*time.Minute, windowsInjectTimeout)
}

func shortCommandPolicy() commandPolicy {
	policy := productionCommandPolicy()
	policy.termGrace = 250 * time.Millisecond
	policy.waitDelay = time.Second
	return policy
}

type commandFixture struct {
	outer  context.Context
	cancel context.CancelCauseFunc
	done   chan error
	marker string
	leader int
	child  int
}

// The background process inherits only the output pipe that the tests need to keep open.
const commandTree = `
/bin/sleep 30 2>/dev/null &
echo "$$ $!" > "$1"
wait "$!"
`

const commandTrap = `trap 'printf handled > "$2"; exit 0' TERM
`

func startCommandFixture(t *testing.T, policy commandPolicy, timeout time.Duration, script string) *commandFixture {
	t.Helper()

	outer, stop := context.WithTimeout(t.Context(), 6*time.Second)
	t.Cleanup(stop)
	ctx, cancel := context.WithCancelCause(outer)
	t.Cleanup(func() { cancel(nil) })

	dir := t.TempDir()
	ready := filepath.Join(dir, "ready")
	f := &commandFixture{
		outer:  outer,
		cancel: cancel,
		done:   make(chan error, 1),
		marker: filepath.Join(dir, "handled"),
	}

	go func() {
		_, _, err := runCommandWithPolicy(ctx, policy, timeout, nil, nil, "/bin/sh", "-c", script, "fixture", ready, f.marker)
		f.done <- err
	}()

	// Wait for the traps and both PIDs before sending any signal.
	require.Eventually(t, func() bool {
		data, err := os.ReadFile(ready)
		return err == nil && bytes.HasSuffix(data, []byte("\n"))
	}, 3*time.Second, 5*time.Millisecond)

	data, err := os.ReadFile(ready)
	require.NoError(t, err)
	_, err = fmt.Sscan(string(data), &f.leader, &f.child)
	require.NoError(t, err)

	// Kill each process independently so cleanup also works with broken group signalling.
	for _, pid := range []int{f.leader, f.child} {
		require.Greater(t, pid, 1)
		process, err := os.FindProcess(pid)
		require.NoError(t, err)
		t.Cleanup(func() {
			_ = process.Kill()
			_ = process.Release()
		})
	}

	return f
}

func (f *commandFixture) wait(t *testing.T) error {
	t.Helper()

	select {
	case err := <-f.done:
		require.NoError(t, f.outer.Err())
		return err
	case <-f.outer.Done():
		t.Fatal("Command exceeded the fixture deadline")
		return nil
	}
}

func commandProcessExited(pid int) bool {
	// A container's init may leave a dead grandchild unreaped.
	status, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
	return errors.Is(err, os.ErrNotExist) || bytes.Contains(status, []byte("\nState:\tZ"))
}

func (f *commandFixture) requireExit(t *testing.T) {
	t.Helper()

	require.Eventually(t, func() bool {
		return commandProcessExited(f.leader) && commandProcessExited(f.child)
	}, time.Second, 5*time.Millisecond)
}

type commandSignal struct {
	pgid int
	sig  syscall.Signal
	at   time.Time
}

func recordCommandSignals(policy *commandPolicy) <-chan commandSignal {
	sent := make(chan commandSignal, 4)
	kill := policy.kill
	policy.kill = func(pgid int, sig syscall.Signal) error {
		sent <- commandSignal{pgid: pgid, sig: sig, at: time.Now()}
		return kill(pgid, sig)
	}

	return sent
}

func requireCommandStopSignals(t *testing.T, sent <-chan commandSignal, pgid int) time.Duration {
	t.Helper()

	require.Len(t, sent, 2)
	term, kill := <-sent, <-sent
	require.Equal(t, pgid, term.pgid)
	require.Equal(t, pgid, kill.pgid)
	require.Equal(t, syscall.SIGTERM, term.sig)
	require.Equal(t, syscall.SIGKILL, kill.sig)

	return kill.at.Sub(term.at)
}

func TestRunCommandGroupTERMTrap(t *testing.T) {
	f := startCommandFixture(t, shortCommandPolicy(), time.Minute, commandTrap+commandTree)
	cause := errors.New("Import stopped")
	f.cancel(cause)
	err := f.wait(t)
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorIs(t, err, cause)
	require.ErrorContains(t, err, `Command "/bin/sh" interrupted: context canceled`)

	var exit *exec.ExitError
	if errors.As(err, &exit) {
		t.Fatalf("TERM handler failed: %v", exit)
	}

	data, err := os.ReadFile(f.marker)
	require.NoError(t, err)
	require.Equal(t, "handled", string(data))
	f.requireExit(t)
}

func TestRunCommandGroupEscalation(t *testing.T) {
	policy := shortCommandPolicy()
	sent := recordCommandSignals(&policy)
	f := startCommandFixture(t, policy, time.Minute, "trap '' TERM\n"+commandTree)
	f.cancel(nil)
	require.Never(t, func() bool {
		return commandProcessExited(f.leader) || commandProcessExited(f.child)
	}, policy.termGrace/2, 10*time.Millisecond)

	err := f.wait(t)
	require.ErrorIs(t, err, context.Canceled)

	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit)
	require.Equal(t, syscall.SIGKILL, exit.Sys().(syscall.WaitStatus).Signal())
	require.GreaterOrEqual(t, requireCommandStopSignals(t, sent, f.leader), policy.termGrace)
	f.requireExit(t)
}

func TestRunCommandGroupGrandchild(t *testing.T) {
	// Only the grandchild ignores TERM, so the leader exits while stdout still needs draining.
	script := `
trap '' TERM
/bin/sleep 30 2>/dev/null &
trap 'exit 0' TERM
echo "$$ $!" > "$1"
wait "$!"
`
	f := startCommandFixture(t, shortCommandPolicy(), time.Minute, script)
	require.False(t, commandProcessExited(f.leader))
	require.False(t, commandProcessExited(f.child))
	f.cancel(nil)
	require.ErrorIs(t, f.wait(t), context.Canceled)
	f.requireExit(t)
}

func TestRunCommandGroupGrandchildWithoutPipes(t *testing.T) {
	script := `
trap '' TERM
/bin/sleep 30 >/dev/null 2>&1 &
trap 'exit 0' TERM
echo "$$ $!" > "$1"
wait "$!"
`
	// The fixture deadline expires before the grace timer can fire.
	policy := productionCommandPolicy()
	sent := recordCommandSignals(&policy)
	f := startCommandFixture(t, policy, time.Minute, script)
	require.False(t, commandProcessExited(f.child))

	f.cancel(nil)
	require.ErrorIs(t, f.wait(t), context.Canceled)
	require.Less(t, requireCommandStopSignals(t, sent, f.leader), policy.termGrace)
	f.requireExit(t)
}

func TestRunCommandGroupWaitDelay(t *testing.T) {
	script := `
/bin/sleep 30 2>/dev/null &
echo "$$ $!" > "$1"
exit 0
`
	policy := shortCommandPolicy()
	policy.waitDelay = 200 * time.Millisecond
	sent := recordCommandSignals(&policy)
	f := startCommandFixture(t, policy, time.Minute, script)
	err := f.wait(t)
	require.ErrorIs(t, err, exec.ErrWaitDelay)
	require.NotErrorIs(t, err, context.DeadlineExceeded)
	require.Empty(t, sent)
	require.False(t, commandProcessExited(f.child))
}

func TestRunCommandGroupFinished(t *testing.T) {
	policy := shortCommandPolicy()
	sent := recordCommandSignals(&policy)
	f := startCommandFixture(t, policy, time.Minute, commandTrap+commandTree)
	f.cancel(nil)
	require.ErrorIs(t, f.wait(t), context.Canceled)
	requireCommandStopSignals(t, sent, f.leader)

	select {
	case late := <-sent:
		t.Fatalf("Signal after Wait: %v", late.sig)
	case <-time.After(2 * policy.termGrace):
	}
}

func TestRunCommandGroupSignalErrors(t *testing.T) {
	policy := shortCommandPolicy()
	kill := policy.kill
	policy.kill = func(pgid int, sig syscall.Signal) error {
		if sig == syscall.SIGTERM {
			return syscall.EPERM
		}

		err := kill(pgid, sig)
		return errors.Join(err, syscall.EIO)
	}

	f := startCommandFixture(t, policy, time.Minute, commandTree)
	f.cancel(nil)
	err := f.wait(t)
	require.ErrorIs(t, err, syscall.EPERM)
	require.ErrorIs(t, err, syscall.EIO)
	require.ErrorIs(t, err, context.Canceled)
	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit)
	f.requireExit(t)
}

func TestRunCommandGroupGone(t *testing.T) {
	policy := shortCommandPolicy()
	policy.kill = func(int, syscall.Signal) error { return syscall.ESRCH }
	sent := recordCommandSignals(&policy)
	f := startCommandFixture(t, policy, time.Minute, commandTree)
	f.cancel(nil)
	err := f.wait(t)
	require.ErrorIs(t, err, context.Canceled)
	require.NotErrorIs(t, err, syscall.ESRCH)
	require.Len(t, sent, 1)
	require.Equal(t, syscall.SIGTERM, (<-sent).sig)
}

func TestRunCommandGroupWriterError(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	cmd := exec.CommandContext(ctx, "/bin/sh", "-c", "printf overflow")
	cmd.Stdout = &limitedBuffer{limit: 1, strict: true}
	err := runCommandGroup(ctx, cmd, shortCommandPolicy())
	require.Error(t, err)
	require.NoError(t, ctx.Err())
	require.True(t, cmd.ProcessState.Success())
}

func TestRunCommandContextErrors(t *testing.T) {
	t.Run("already canceled", func(t *testing.T) {
		outer, stop := context.WithTimeout(t.Context(), 5*time.Second)
		defer stop()

		ctx, cancel := context.WithCancel(outer)
		cancel()
		marker := filepath.Join(t.TempDir(), "started")
		_, _, err := runCommand(ctx, time.Minute, nil, nil, "/bin/sh", "-c", `: > "$1"`, "fixture", marker)
		require.ErrorIs(t, err, context.Canceled)
		require.NoFileExists(t, marker)
	})

	t.Run("operation deadline", func(t *testing.T) {
		f := startCommandFixture(t, shortCommandPolicy(), time.Second, commandTree)
		err := f.wait(t)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.NoError(t, f.outer.Err())
		f.requireExit(t)
	})
}

func TestRunCommandOutput(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	t.Setenv("WORKER_INHERITED", "inherited")
	logFile, err := os.CreateTemp(t.TempDir(), "command")
	require.NoError(t, err)
	t.Cleanup(func() { _ = logFile.Close() })

	script := `printf %s "$WORKER_INHERITED"; printf diagnostic >&2; exit 23`
	stdout, stderr, err := runCommand(ctx, time.Minute, nil, logFile, "/bin/sh", "-c", script)
	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit)
	require.Equal(t, 23, exit.ExitCode())
	require.ErrorContains(t, err, "/bin/sh")
	require.Equal(t, "inherited", stdout)
	require.Equal(t, "diagnostic", stderr)

	// The two copy goroutines can write to the shared log in either order.
	_, err = logFile.Stat()
	require.NoError(t, err)
	data, err := os.ReadFile(logFile.Name())
	require.NoError(t, err)
	require.Contains(t, []string{stdout + stderr, stderr + stdout}, string(data))

	env := []string{"PATH=/restricted", "ONLY=present"}
	stdout, stderr, err = runCommand(ctx, time.Minute, env, nil, "/usr/bin/env")
	require.NoError(t, err)
	require.Equal(t, "PATH=/restricted\nONLY=present\n", stdout)
	require.Empty(t, stderr)

	stdout, _, err = runCommand(ctx, time.Minute, []string{}, nil, "/usr/bin/env")
	require.NoError(t, err)
	require.Empty(t, stdout)
}

func TestRunCommandRedaction(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	args := []string{"-c", `printf %s "$1" >&2; exit 1`, "fixture", "--recovery-password=placeholder"}
	_, _, err := runCommand(ctx, time.Minute, nil, nil, "/bin/sh", args...)
	require.Error(t, err)
	require.NotContains(t, err.Error(), "placeholder")
	require.Equal(t, "--recovery-password=placeholder", args[3])
}

func TestCommandTail(t *testing.T) {
	full := strings.Repeat("a", commandTailSize)
	big := strings.Repeat("0123456789", commandTailSize)

	for _, parts := range [][]string{
		{"", full, "b", "cd", full, "z"},
		{big, "end"},
		{"start", big, "end"},
	} {
		var tail commandTail
		var all string
		for _, part := range parts {
			n, err := tail.Write([]byte(part))
			require.NoError(t, err)
			require.Equal(t, len(part), n)
			all += part

			want := all
			if len(all) > commandTailSize {
				want = commandTailMark + all[len(all)-commandTailSize:]
			}

			var got bytes.Buffer
			tail.appendTo(&got)
			require.Equal(t, want, got.String())
		}
	}
}

func TestRunCommandLargeOutput(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "command")
	require.NoError(t, err)
	t.Cleanup(func() { _ = f.Close() })

	const script = `i=0
while [ "$i" -lt 4096 ]; do
    printf abcdefghijklmnop
    printf ABCDEFGHIJKLMNOP >&2
    i=$((i+1))
done
printf end
printf END >&2
exit 23`

	allOut := strings.Repeat("abcdefghijklmnop", 4096) + "end"
	allErr := strings.ToUpper(allOut)

	for _, log := range []*os.File{nil, f} {
		out, diag, err := runCommand(t.Context(), 15*time.Second,
			nil, log, "/bin/sh", "-c", script)

		var exit *exec.ExitError
		require.ErrorAs(t, err, &exit)
		require.Equal(t, 23, exit.ExitCode())

		wantOut, wantErr := allOut, allErr
		if log != nil {
			wantOut = commandTailMark + allOut[len(allOut)-commandTailSize:]
			wantErr = commandTailMark + allErr[len(allErr)-commandTailSize:]
		}

		require.Equal(t, wantOut, out)
		require.Equal(t, wantErr, diag)

		var runErr subprocess.RunError
		require.ErrorAs(t, err, &runErr)
		require.Equal(t, wantOut, runErr.StdOut().String())
		require.Equal(t, wantErr, runErr.StdErr().String())
		require.EqualError(t, err, "Failed to run: /bin/sh -c "+
			script+": "+exit.Error()+" ("+wantErr+")")
	}

	data, err := os.ReadFile(f.Name())
	require.NoError(t, err)
	require.Len(t, data, len(allOut)+len(allErr))

	// Disjoint alphabets allow arbitrary interleaving.
	var lower, upper bytes.Buffer
	for _, c := range data {
		if c >= 'a' && c <= 'z' {
			lower.WriteByte(c)
		} else {
			upper.WriteByte(c)
		}
	}

	require.Equal(t, allOut, lower.String())
	require.Equal(t, allErr, upper.String())
}

func TestRunCommandPasswordBoundary(t *testing.T) {
	const arg = "--recovery-password=placeholder"
	const script = `printf %s "$1$PAD"; printf %s "$1$PAD" >&2; exit 1`
	pad := strings.Repeat("x", commandTailSize-4)

	out, diag, err := runCommand(t.Context(), 5*time.Second,
		[]string{"PAD=" + pad}, nil, "/bin/sh", "-c",
		script, "fixture", arg)

	require.Equal(t, arg+pad, out)
	require.Equal(t, arg+pad, diag)

	var runErr subprocess.RunError
	require.ErrorAs(t, err, &runErr)
	want := "--recovery-password=[redacted]" + pad
	require.Equal(t, want, runErr.StdOut().String())
	require.Equal(t, want, runErr.StdErr().String())
	require.NotContains(t, err.Error(), "placeholder")
}

func TestRunCommandTailBoundary(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "command")
	require.NoError(t, err)
	t.Cleanup(func() { _ = f.Close() })

	// A successful logged command: 4096 bytes on stdout are kept whole, 4097 on stderr lose their first byte.
	const script = `i=0
while [ "$i" -lt 256 ]; do
    printf 0123456789abcdef
    i=$((i+1))
done
printf x >&2
i=0
while [ "$i" -lt 256 ]; do
    printf 0123456789abcdef >&2
    i=$((i+1))
done`

	block := strings.Repeat("0123456789abcdef", 256)
	require.Len(t, block, 4096)

	out, diag, err := runCommand(t.Context(), 15*time.Second, nil, f, "/bin/sh", "-c", script)
	require.NoError(t, err)
	require.Equal(t, block, out)
	require.Equal(t, "[earlier output truncated]\n"+block, diag)
}
