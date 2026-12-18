package nbdkit

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"

	"github.com/FuturFusion/migration-manager/internal/migratekit/importerr"
	"github.com/FuturFusion/migration-manager/shared/api"
)

type NbdkitServer struct {
	cacheDir string
	cmd      *exec.Cmd
	socket   string
	pidFile  string
	vm       string
	disk     string
	provider api.DiskLibrary
	policy   api.VMwareDiskPolicy
	stderr   stderrWriter
	waitOnce sync.Once

	// The single cmd.Wait runs in one goroutine; done closes after it returned and the stderr stream was finished.
	waiterOnce sync.Once
	done       chan struct{}
	waitErr    error
}

// stderrWaitTimeout limits the wait for a killed process and the copy of its stderr (a variable for tests).
var stderrWaitTimeout = 10 * time.Second

func (s *NbdkitServer) Start() error {
	log := slog.With(
		"command", "nbdkit",
		"vm", s.vm,
		"disk", s.disk,
		"library", s.provider,
		"requested", strings.Join(s.policy.Transports, ":"),
	)
	s.stderr.log = log
	s.stderr.disk = s.disk
	s.stderr.provider = s.provider
	s.stderr.allowed = s.policy.Transports
	s.stderr.kill = s.kill
	s.cmd.Stdout = io.Discard
	s.cmd.Stderr = &s.stderr

	var overrides []any
	for _, setting := range nfcOverrides(s.policy) {
		overrides = append(overrides, slog.Int(setting.name, setting.value))
	}
	if len(overrides) > 0 {
		log.Info("Requested NFC overrides", overrides...)
	}

	fail := func(err error) error {
		_, tail := s.stderr.snapshot()
		log.Error("nbdkit failure diagnostics", "stderr", tail)
		return s.SyncResult(err)
	}

	log.Info("Running command", slog.Any("args", s.cmd))
	if err := s.cmd.Start(); err != nil {
		return fail(fmt.Errorf("failed to start nbdkit server: %w", err))
	}

	done := s.startWaiter()
	pidFileTimeout := time.After(10 * time.Second)
	tick := time.Tick(100 * time.Millisecond)

	for {
		select {
		case <-done:
			return fail(s.startupExitError())
		case <-pidFileTimeout:
			return fail(s.pidFileTimeoutError())
		case <-tick:
			ready, err := s.checkReadiness()
			if err != nil {
				return fail(err)
			}

			if ready {
				return nil
			}
		}
	}
}

// startWaiter starts the single cmd.Wait of the started process and returns the channel that closes after it.
func (s *NbdkitServer) startWaiter() <-chan struct{} {
	s.waiterOnce.Do(func() {
		s.done = make(chan struct{})
		go func() {
			s.waitErr = s.cmd.Wait()
			s.stderr.finish()
			close(s.done)
		}()
	})

	return s.done
}

// startupExitError reports a process that ended before it was ready. Call it only after done has closed.
func (s *NbdkitServer) startupExitError() error {
	if s.waitErr != nil {
		return fmt.Errorf("nbdkit exited before it was ready: %w", s.waitErr)
	}

	return errors.New("nbdkit exited before it was ready: exit status 0")
}

// checkReadiness reports whether the started process is ready: its pid file exists and it has not ended.
func (s *NbdkitServer) checkReadiness() (bool, error) {
	err := s.SyncResult(nil)
	if err != nil {
		return false, err
	}

	_, err = os.Stat(s.pidFile)
	if err != nil {
		return false, nil
	}

	select {
	case <-s.done:
		return false, s.startupExitError()
	default:
		return true, nil
	}
}

// pidFileTimeoutError reports a process that did not become ready in time; an ended process is reported as such.
func (s *NbdkitServer) pidFileTimeoutError() error {
	select {
	case <-s.done:
		return s.startupExitError()
	default:
	}

	_ = s.kill()
	s.waitDone()

	return fmt.Errorf("timeout waiting for pidfile to appear: %s", s.pidFile)
}

// SyncResult gives a reported transport violation precedence over the copy result.
func (s *NbdkitServer) SyncResult(err error) error {
	s.stderr.mu.Lock()
	defer s.stderr.mu.Unlock()

	if s.stderr.violation != nil {
		return s.stderr.violation
	}

	if s.stderr.incomplete {
		return fmt.Errorf("%w: the transport reports for disk %q could not all be checked", ErrTransportPolicy, s.stderr.disk)
	}

	return err
}

// waitDone waits, at most stderrWaitTimeout, until the process has ended and its stderr is read to the end, so that
// every transport report it wrote has been checked. The shared waiter reaps the process; Wait runs at most once.
func (s *NbdkitServer) waitDone() {
	if s.cmd == nil || s.cmd.Process == nil {
		return
	}

	done := s.startWaiter()
	s.waitOnce.Do(func() {
		select {
		case <-done:
		case <-time.After(stderrWaitTimeout):
			// Reports that are still being copied cannot be checked: fail closed.
			s.stderr.mu.Lock()
			s.stderr.incomplete = true
			s.stderr.mu.Unlock()
			// The warning must not hold up the stop when the log output is slow.
			go s.stderr.log.Warn("nbdkit or the check of its stderr did not finish in time after the stop; its transport reports could not all be checked")
		}
	})
}

func (s *NbdkitServer) kill() error {
	if s.cmd == nil || s.cmd.Process == nil {
		return nil
	}

	// A process that was already reaped ended by itself, unless an earlier kill ended it.
	err := s.cmd.Process.Kill()
	if errors.Is(err, os.ErrProcessDone) {
		return nil
	}

	if err == nil {
		s.stderr.markKilled()
	}

	return err
}

// Diagnosis returns what the stderr of this server told about its disk. Only a call after Stop sees the whole stream.
func (s *NbdkitServer) Diagnosis() importerr.Diagnosis {
	if s.cmd != nil && s.cmd.Process != nil {
		select {
		case <-s.startWaiter():
		default:
			// The stderr of a process that has not ended is not read to the end: a finding could be partial.
			return importerr.Diagnosis{Provider: string(s.provider), PID: s.cmd.Process.Pid}
		}
	}

	d, killed := s.stderr.diagnosis()
	d.Provider = string(s.provider)
	if s.cmd == nil || s.cmd.Process == nil {
		return d
	}

	d.PID = s.cmd.Process.Pid
	if !killed {
		d.Exit = "exit status 0"
		if s.waitErr != nil {
			d.Exit = s.waitErr.Error()
		}
	}

	return d
}

// ArmLogin sets the report of a refusal of the next login of this server; a matched refusal record calls it once (#466).
func (s *NbdkitServer) ArmLogin(refused func()) {
	s.stderr.mu.Lock()
	defer s.stderr.mu.Unlock()

	s.stderr.refused = refused
}

// CopyRequestSize returns the nbdcopy request size of a full copy from this server; 0 keeps the nbdcopy default.
func (s *NbdkitServer) CopyRequestSize() int64 {
	if s.stderr.retry {
		return copyRequestSize
	}

	return 0
}

// Interrupt kills the server so that a client blocked on its socket gets an error.
func (s *NbdkitServer) Interrupt() error {
	err := s.kill()
	if err != nil {
		return fmt.Errorf("failed to interrupt nbdkit server: %w", err)
	}

	return nil
}

func (s *NbdkitServer) Stop() error {
	defer func() {
		err := os.RemoveAll(s.cacheDir)
		if err != nil {
			slog.Warn("Failed to remove the nbdkit folder", slog.String("path", s.cacheDir), slog.Any("error", err))
		}
	}()

	err := s.kill()
	s.waitDone()
	if err != nil {
		return fmt.Errorf("failed to stop nbdkit server: %w", err)
	}

	os.Remove(s.socket)
	return nil
}

func (s *NbdkitServer) Socket() string {
	return s.socket
}

func (s *NbdkitServer) LibNBDExportName() string {
	return fmt.Sprintf("nbd+unix:///?socket=%s", s.socket)
}
