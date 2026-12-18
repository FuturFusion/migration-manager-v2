package worker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/lxc/incus/v7/shared/subprocess"
)

type commandPolicy struct {
	termGrace time.Duration
	waitDelay time.Duration
	kill      func(pgid int, sig syscall.Signal) error
}

func productionCommandPolicy() commandPolicy {
	return commandPolicy{
		termGrace: commandTermGrace,
		waitDelay: commandWaitDelay,
		kill: func(pgid int, sig syscall.Signal) error {
			return syscall.Kill(-pgid, sig)
		},
	}
}

// runCommand runs a command in its own process group. With a log file, the log keeps all output, and the returned
// strings and the error keep only the last commandTailSize bytes of each stream: a caller that parses the output
// passes no log file.
func runCommand(
	ctx context.Context,
	timeout time.Duration,
	env []string,
	logFile *os.File,
	name string,
	args ...string,
) (stdout, stderr string, err error) {
	return runCommandWithPolicy(ctx, productionCommandPolicy(), timeout, env, logFile, name, args...)
}

const (
	commandTailSize = 4096
	commandTailMark = "[earlier output truncated]\n"
)

type commandTail struct {
	data [commandTailSize]byte
	next int
	cut  bool
}

func (b *commandTail) Write(p []byte) (int, error) {
	n := len(p)
	if n > len(b.data) {
		b.cut = true
		p = p[n-len(b.data):]
	}

	k := copy(b.data[b.next:], p)
	b.next += k
	if k < len(p) {
		b.cut = true
		b.next = copy(b.data[:], p[k:])
	}

	return n, nil
}

// After wrapping, next points to the oldest retained byte.
func (b *commandTail) appendTo(dst *bytes.Buffer) {
	if b.cut {
		dst.WriteString(commandTailMark)
		dst.Write(b.data[b.next:])
	}

	dst.Write(b.data[:b.next])
}

func runCommandWithPolicy(
	ctx context.Context,
	policy commandPolicy,
	timeout time.Duration,
	env []string,
	logFile *os.File,
	name string,
	args ...string,
) (string, string, error) {
	opCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	var stdout, stderr bytes.Buffer
	var outTail, errTail *commandTail

	cmd := exec.CommandContext(opCtx, name, args...)
	cmd.Env = env
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	if logFile != nil {
		outTail, errTail = new(commandTail), new(commandTail)
		cmd.Stdout = io.MultiWriter(logFile, outTail)
		cmd.Stderr = io.MultiWriter(logFile, errTail)
	}

	err := runCommandGroup(opCtx, cmd, policy)
	if logFile != nil {
		outTail.appendTo(&stdout)
		errTail.appendTo(&stderr)
	}

	if err != nil {
		err = commandRunError(name, args, err, &stdout, &stderr)
	}

	// A TERM handler can finish successfully even though the operation was interrupted.
	ctxErr := opCtx.Err()
	if ctxErr != nil {
		cause := context.Cause(opCtx)
		if cause != ctxErr {
			ctxErr = errors.Join(ctxErr, cause)
		}

		err = errors.Join(fmt.Errorf("Command %q interrupted: %w", name, ctxErr), err)
	}

	return stdout.String(), stderr.String(), err
}

// Redact diagnostic copies of both streams in case dislocker echoes the recovery password.
func commandRunError(name string, args []string, err error, stdout, stderr *bytes.Buffer) error {
	args = slices.Clone(args)
	for i, arg := range args {
		password, ok := strings.CutPrefix(arg, "--recovery-password=")
		if !ok || password == "" {
			continue
		}

		args[i] = "--recovery-password=[redacted]"
		stdout = bytes.NewBufferString(strings.ReplaceAll(stdout.String(), password, "[redacted]"))
		stderr = bytes.NewBufferString(strings.ReplaceAll(stderr.String(), password, "[redacted]"))
	}

	return subprocess.NewRunError(name, args, err, stdout, stderr)
}

// Keep the caller's writers so a bounded hive export can report a failed write.
func runCommandGroup(ctx context.Context, cmd *exec.Cmd, policy commandPolicy) error {
	err := ctx.Err()
	if err != nil {
		return err
	}

	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.WaitDelay = policy.waitDelay

	var mu sync.Mutex
	var finished, killed bool
	var timer *time.Timer
	var timerDone chan struct{}
	var signalErr error

	// An exit error can mask a Cancel error, so keep signal failures separately.
	signalGroup := func(pgid int, sig syscall.Signal) bool {
		err := policy.kill(pgid, sig)
		if errors.Is(err, syscall.ESRCH) {
			return false
		}

		if err != nil {
			signalErr = errors.Join(signalErr, fmt.Errorf("Failed to send %s to process group %d: %w", sig, pgid, err))
		}

		return true
	}

	cmd.Cancel = func() error {
		mu.Lock()
		defer mu.Unlock()

		pgid := cmd.Process.Pid
		if !signalGroup(pgid, syscall.SIGTERM) {
			return os.ErrProcessDone
		}

		timerDone = make(chan struct{})
		timer = time.AfterFunc(policy.termGrace, func() {
			defer close(timerDone)

			mu.Lock()
			defer mu.Unlock()

			if !finished {
				signalGroup(pgid, syscall.SIGKILL)
				killed = true
			}
		})

		return nil
	}

	err = cmd.Run()

	// Serialize completion with signal delivery because the kernel can reuse the group ID.
	mu.Lock()
	// After a stop, a member that ignored TERM and holds no output pipe outlives its leader: end it now. The group ID
	// stays reserved while a member lives, and an empty group answers ESRCH.
	if timer != nil && !killed {
		signalGroup(cmd.Process.Pid, syscall.SIGKILL)
	}

	finished = true
	mu.Unlock()

	if timer != nil && !timer.Stop() {
		<-timerDone
	}

	if signalErr != nil {
		return errors.Join(err, signalErr)
	}

	return err
}
