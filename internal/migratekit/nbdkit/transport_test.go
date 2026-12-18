package nbdkit

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migratekit/importerr"
	"github.com/FuturFusion/migration-manager/shared/api"
)

const reportPrefix = "nbdkit: vddk[7]: debug: transport mode: "

func TestParseTransport(t *testing.T) {
	tests := []struct {
		line string
		mode string
		ok   bool
	}{
		{reportPrefix + "nbdssl", "nbdssl", true},
		{"nbdkit: vddk: debug: transport mode: nbd", "nbd", true},
		{"nbdkit: debug: transport mode: ", "", true},
		{reportPrefix + " nbdssl \r", " nbdssl \r", true},
		{"transport mode: nbd", "", false},
		{"nbdkit: error: transport mode: nbd", "", false},
		{"nbdkit: debug: transport mode:nbd", "", false},
		{"nbdkit: debug:  transport mode: nbd", "", false},
		{"nbdkit: debug: nested: debug: transport mode: nbd", "", false},
	}

	for _, tt := range tests {
		mode, ok := parseTransport(tt.line)
		require.Equal(t, tt.ok, ok, "%q", tt.line)
		require.Equal(t, tt.mode, mode, "%q", tt.line)
	}
}

func testStderr() *stderrWriter {
	return &stderrWriter{
		log:     slog.New(slog.DiscardHandler),
		disk:    "disk.vmdk",
		allowed: []string{"nbdssl"},
	}
}

func writeStderr(t *testing.T, w *stderrWriter, data string) {
	t.Helper()
	n, err := w.Write([]byte(data))
	require.NoError(t, err)
	require.Equal(t, len(data), n)
}

func TestTransportRecordLimit(t *testing.T) {
	report := reportPrefix + "nbd"
	for _, size := range []int{8192, 8193} {
		w := testStderr()
		line := strings.Repeat("x", size-len(report)) + report
		writeStderr(t, w, line[:8192])
		writeStderr(t, w, line[8192:]+"\n")
		err, _ := w.snapshot()
		if size == 8192 {
			require.ErrorIs(t, err, ErrTransportPolicy)
		} else {
			require.NoError(t, err)
		}
	}
}

func TestTransportFloodAndRawTail(t *testing.T) {
	w := testStderr()
	var sent string
	for _, part := range []string{
		"initial line\n",
		strings.Repeat("x", 1<<20),
		reportPrefix + "nbd\n",
		strings.Repeat("\x00\xff1234\r\n", 3000),
		strings.Repeat("5678\n", 3000),
	} {
		writeStderr(t, w, part)
		sent += part
		err, tail := w.snapshot()
		require.NoError(t, err)
		require.Equal(t, sent[max(0, len(sent)-32*1024):], tail)
	}

	writeStderr(t, w, strings.Repeat("x", 8193)+"\n"+reportPrefix+"nbd\n")
	err, _ := w.snapshot()
	require.ErrorIs(t, err, ErrTransportPolicy)
}

func TestTransportExactMembership(t *testing.T) {
	for _, mode := range []string{"", " ", "nbd ", " nbdssl", "nbdssl\r", "NBDSSL", "(null)", "file", "unknown"} {
		w := testStderr()
		w.allowed = []string{"nbdssl", "nbd"}
		writeStderr(t, w, reportPrefix+mode+"\n")
		err, _ := w.snapshot()
		require.ErrorIs(t, err, ErrTransportPolicy)
		require.EqualError(t, err, fmt.Sprintf(`Disk transport not allowed: the disk library used transport %q for disk "disk.vmdk", the source allows nbdssl, nbd`, mode))
	}
}

func TestTransportReopenAndSyncResult(t *testing.T) {
	s := &NbdkitServer{}
	w := &s.stderr
	w.log = slog.New(slog.DiscardHandler)
	w.disk = "disk.vmdk"
	w.allowed = []string{"nbdssl"}
	var recorded error
	kills := 0
	w.kill = func() error {
		kills++
		recorded, _ = w.snapshot()
		return nil
	}

	copyErr := errors.New("Copy failed")
	writeStderr(t, w, reportPrefix+"nbdssl\nnbdkit: vddk[7]: deb")
	writeStderr(t, w, "ug: transport mo")
	writeStderr(t, w, "de: nbd")
	require.Zero(t, kills)
	require.NoError(t, s.SyncResult(nil))
	require.Same(t, copyErr, s.SyncResult(copyErr))

	writeStderr(t, w, "\n")
	require.Equal(t, 1, kills)
	require.ErrorIs(t, recorded, ErrTransportPolicy)
	require.EqualError(t, recorded, `Disk transport not allowed: the disk library used transport "nbd" for disk "disk.vmdk", the source allows nbdssl`)
	writeStderr(t, w, reportPrefix+"file\n"+reportPrefix+"nbdssl\n")
	require.Equal(t, 1, kills)
	require.Same(t, recorded, s.SyncResult(nil))
	require.Same(t, recorded, s.SyncResult(copyErr))
}

func TestTransportFinish(t *testing.T) {
	s := &NbdkitServer{}
	w := &s.stderr
	w.log, w.disk, w.allowed = slog.New(slog.DiscardHandler), "disk.vmdk", []string{"nbdssl"}
	kills := 0
	w.kill = func() error {
		kills++
		return nil
	}

	// A forbidden report without a line end is checked when the stream ends.
	writeStderr(t, w, reportPrefix+"nbdssl\n"+reportPrefix+"nbd")
	require.NoError(t, s.SyncResult(nil))
	w.finish()
	require.Equal(t, 1, kills)
	require.ErrorContains(t, s.SyncResult(nil), `used transport "nbd"`)

	// An allowed last report, an empty end and a discarded record do not count.
	s = &NbdkitServer{}
	w = &s.stderr
	w.log, w.disk, w.allowed = slog.New(slog.DiscardHandler), "disk.vmdk", []string{"nbdssl"}
	writeStderr(t, w, reportPrefix+"nbdssl")
	w.finish()
	w.finish()
	require.NoError(t, s.SyncResult(nil))
	writeStderr(t, w, reportPrefix+"nbd")
	writeStderr(t, w, strings.Repeat("x", 9*1024))
	w.finish()
	require.NoError(t, s.SyncResult(nil))
}

func TestTransportNBDWarning(t *testing.T) {
	for _, allowed := range [][]string{{"nbdssl", "nbd"}, {"nbdssl"}} {
		var logs bytes.Buffer
		w := testStderr()
		w.allowed = allowed
		w.log = slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
		w.kill = func() error {
			require.Empty(t, logs.String())
			return errors.New("Kill failed")
		}

		writeStderr(t, w, strings.Repeat(reportPrefix+"nbd\n", 2))
		output := logs.String()
		require.Equal(t, 2, strings.Count(output, `level=WARN msg="NBD transfers disk data in clear text" mode=nbd`))
		require.Equal(t, 2, strings.Count(output, `level=INFO msg="VDDK transport reported" mode=nbd`))
		require.Equal(t, 2, strings.Count(output, `level=DEBUG msg="nbdkit stderr" line=`))
		err, _ := w.snapshot()
		if len(allowed) == 1 {
			require.ErrorIs(t, err, ErrTransportPolicy)
			require.Equal(t, 1, strings.Count(output, `level=ERROR msg="Failed to kill nbdkit after transport policy violation" error="Kill failed"`))
		} else {
			require.NoError(t, err)
			require.NotContains(t, output, "level=ERROR")
		}
	}
}

func TestTransportConcurrentSnapshot(t *testing.T) {
	w := testStderr()
	done := make(chan struct{})
	go func() {
		defer close(done)
		report := []byte(reportPrefix + "nbdssl\n")
		for range 1024 {
			_, _ = w.Write(report)
		}
		_, _ = w.Write([]byte(reportPrefix + "nbd\n"))
	}()

	for range 256 {
		err, tail := w.snapshot()
		require.LessOrEqual(t, len(tail), 32*1024)
		if err != nil {
			require.ErrorIs(t, err, ErrTransportPolicy)
		}
	}
	<-done
	err, tail := w.snapshot()
	require.ErrorIs(t, err, ErrTransportPolicy)
	require.Len(t, tail, 32*1024)
	require.True(t, strings.HasSuffix(tail, reportPrefix+"nbd\n"))
}

func TestServerStartFailureDiagnostics(t *testing.T) {
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	s := &NbdkitServer{
		cmd:      exec.Command(filepath.Join(t.TempDir(), "missing")),
		vm:       "vm-42",
		disk:     "disk.vmdk",
		provider: api.DISKLIBRARY_OPENVDDK,
		policy: api.VMwareDiskPolicy{
			Transports:     []string{"nbdssl", "nbd"},
			NFCSessions:    2,
			NFCBufferCount: 5,
		},
	}
	require.Error(t, s.Start())
	require.Equal(t, io.Discard, s.cmd.Stdout)
	require.Same(t, &s.stderr, s.cmd.Stderr)
	require.NoError(t, s.stderr.kill())

	output := logs.String()
	require.Contains(t, output, "vm=vm-42 disk=disk.vmdk library=openvddk requested=nbdssl:nbd")
	require.Equal(t, 1, strings.Count(output, `level=INFO msg="Requested NFC overrides"`))
	require.Contains(t, output, "nfc_sessions=2 nfc_buffer_count=5")
	require.NotContains(t, output, "nfc_requests_in_flight")
	require.NotContains(t, output, "nfc_buffer_size_64kb")
	require.Contains(t, output, `level=ERROR msg="nbdkit failure diagnostics"`)
	require.Contains(t, output, `stderr=""`)
}

// gatedHandler blocks the first "nbdkit stderr" record of the line "nbdkit: debug: first" until release is closed.
type gatedHandler struct {
	slog.Handler
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (h *gatedHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *gatedHandler) Handle(ctx context.Context, r slog.Record) error {
	if r.Message == "nbdkit stderr" {
		r.Attrs(func(a slog.Attr) bool {
			if a.Key == "line" && a.Value.String() == "nbdkit: debug: first" {
				h.once.Do(func() { close(h.entered) })
				<-h.release
			}

			return true
		})
	}

	return nil
}

func (h *gatedHandler) WithAttrs([]slog.Attr) slog.Handler { return h }

func (h *gatedHandler) WithGroup(string) slog.Handler { return h }

func TestStopWaitsForStderr(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Needs a POSIX shell")
	}

	h := &gatedHandler{entered: make(chan struct{}), release: make(chan struct{})}
	previous := slog.Default()
	slog.SetDefault(slog.New(h))
	t.Cleanup(func() { slog.SetDefault(previous) })

	dir := t.TempDir()
	pidFile := filepath.Join(dir, "nbdkit.pid")
	script := `printf "nbdkit: debug: first\nnbdkit: vddk[1]: debug: transport mode: nbd\n" >&2; touch "$1"; exec sleep 30`
	s := &NbdkitServer{
		cmd:      exec.Command("sh", "-c", script, "sh", pidFile),
		pidFile:  pidFile,
		cacheDir: filepath.Join(dir, "cache"),
		disk:     "disk.vmdk",
		provider: api.DISKLIBRARY_OPENVDDK,
		policy:   api.VMwareDiskPolicy{Transports: []string{"nbdssl"}},
	}

	require.NoError(t, s.Start())
	select {
	case <-h.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("The first stderr line was not logged")
	}

	// The forbidden report waits behind the first line. Stop must not return before it has been checked.
	var released atomic.Bool
	time.AfterFunc(300*time.Millisecond, func() {
		released.Store(true)
		close(h.release)
	})
	start := time.Now()
	_ = s.Stop()
	require.True(t, released.Load())
	require.ErrorContains(t, s.SyncResult(nil), `used transport "nbd"`)

	// Stop waited for the report, not for its time limit.
	require.Less(t, time.Since(start), stderrWaitTimeout/2)
}

func TestStopIncompleteCheckFailsClosed(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Needs a POSIX shell")
	}

	h := &gatedHandler{entered: make(chan struct{}), release: make(chan struct{})}
	previous, previousTimeout := slog.Default(), stderrWaitTimeout
	slog.SetDefault(slog.New(h))
	stderrWaitTimeout = 200 * time.Millisecond
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(h.release) }) }
	t.Cleanup(func() {
		release()
		slog.SetDefault(previous)
		stderrWaitTimeout = previousTimeout
	})

	dir := t.TempDir()
	pidFile := filepath.Join(dir, "nbdkit.pid")
	script := `printf "nbdkit: debug: first\n" >&2; touch "$1"; exec sleep 30`
	s := &NbdkitServer{
		cmd:      exec.Command("sh", "-c", script, "sh", pidFile),
		pidFile:  pidFile,
		cacheDir: filepath.Join(dir, "cache"),
		disk:     "disk.vmdk",
		provider: api.DISKLIBRARY_OPENVDDK,
		policy:   api.VMwareDiskPolicy{Transports: []string{"nbdssl"}},
	}

	require.NoError(t, s.Start())
	select {
	case <-h.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("The first stderr line was not logged")
	}

	// The stderr copy is still blocked when the wait ends: the result is a terminal policy error, never success.
	_ = s.Stop()
	err := s.SyncResult(nil)
	require.ErrorIs(t, err, ErrTransportPolicy)
	require.ErrorContains(t, err, "could not all be checked")
	require.ErrorIs(t, s.SyncResult(errors.New("Copy failed")), ErrTransportPolicy)

	// A late end of the stderr copy does not clear the failure.
	release()
	select {
	case <-s.done:
	case <-time.After(10 * time.Second):
		t.Fatal("The process was not reaped")
	}

	require.ErrorContains(t, s.SyncResult(nil), "could not all be checked")
}

func TestStopAfterExit(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Needs a POSIX shell")
	}

	dir := t.TempDir()
	cacheDir := filepath.Join(dir, "cache")
	require.NoError(t, os.Mkdir(cacheDir, 0o700))
	s := &NbdkitServer{cmd: exec.Command("sh", "-c", "exit 0"), cacheDir: cacheDir, socket: filepath.Join(cacheDir, "nbdkit.sock")}
	s.stderr.log = slog.New(slog.DiscardHandler)
	s.cmd.Stderr = &s.stderr
	require.NoError(t, s.cmd.Start())
	s.waitDone()

	// The process is reaped: Stop still succeeds and removes the folder.
	require.NoError(t, s.Stop())
	require.NoDirExists(t, cacheDir)
	require.NoError(t, s.SyncResult(nil))
}

func TestStartFailsOnReportedViolation(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Needs a POSIX shell")
	}

	dir := t.TempDir()
	pidFile := filepath.Join(dir, "nbdkit.pid")
	script := `printf "nbdkit: vddk[1]: debug: transport mode: nbd\n" >&2; sleep 0.5; touch "$1"; exec sleep 30`
	s := &NbdkitServer{
		cmd:      exec.Command("sh", "-c", script, "sh", pidFile),
		pidFile:  pidFile,
		cacheDir: filepath.Join(dir, "cache"),
		disk:     "disk.vmdk",
		provider: api.DISKLIBRARY_OPENVDDK,
		policy:   api.VMwareDiskPolicy{Transports: []string{"nbdssl"}},
	}

	start := time.Now()
	err := s.Start()
	require.ErrorContains(t, err, `used transport "nbd"`)

	// The start ends at the report, not at the 10 second pid file limit.
	require.Less(t, time.Since(start), 5*time.Second)
	require.NoError(t, s.Stop())
}

func TestStopChecksLastRecord(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Needs a POSIX shell")
	}

	dir := t.TempDir()
	pidFile := filepath.Join(dir, "nbdkit.pid")
	script := `printf "nbdkit: vddk[1]: debug: transport mode: nbd" >&2; touch "$1"; exec sleep 30`
	s := &NbdkitServer{
		cmd:      exec.Command("sh", "-c", script, "sh", pidFile),
		pidFile:  pidFile,
		cacheDir: filepath.Join(dir, "cache"),
		disk:     "disk.vmdk",
		provider: api.DISKLIBRARY_OPENVDDK,
		policy:   api.VMwareDiskPolicy{Transports: []string{"nbdssl"}},
	}

	require.NoError(t, s.Start())
	require.NoError(t, s.SyncResult(nil))
	require.NoError(t, s.Stop())
	require.ErrorContains(t, s.SyncResult(nil), `used transport "nbd"`)
}

// scriptServer returns a server that runs script with the pid file path as $1; the transport policy allows nbdssl.
func scriptServer(t *testing.T, script string) *NbdkitServer {
	t.Helper()
	dir := t.TempDir()
	pidFile := filepath.Join(dir, "nbdkit.pid")

	return &NbdkitServer{
		cmd:      exec.Command("sh", "-c", script, "sh", pidFile),
		pidFile:  pidFile,
		cacheDir: filepath.Join(dir, "cache"),
		disk:     "disk.vmdk",
		provider: api.DISKLIBRARY_OPENVDDK,
		policy:   api.VMwareDiskPolicy{Transports: []string{"nbdssl"}},
	}
}

// startDirect starts the process of s without Start and returns once the shared waiter has reaped it.
func startDirect(t *testing.T, s *NbdkitServer) {
	t.Helper()
	s.stderr.log = slog.New(slog.DiscardHandler)
	s.cmd.Stderr = &s.stderr
	require.NoError(t, s.cmd.Start())
	select {
	case <-s.startWaiter():
	case <-time.After(10 * time.Second):
		t.Fatal("The process did not end")
	}
}

func TestStartExitsBeforeReady(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Needs a POSIX shell")
	}

	tests := []struct {
		script string
		status string
	}{
		{script: `printf "startup failed\n" >&2; exit 23`, status: "exit status 23"},
		{script: `exit 0`, status: "exit status 0"},
	}

	for _, tc := range tests {
		t.Run(tc.status, func(t *testing.T) {
			var logs bytes.Buffer
			previous := slog.Default()
			slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
			t.Cleanup(func() { slog.SetDefault(previous) })

			s := scriptServer(t, tc.script)
			require.NoError(t, os.Mkdir(s.cacheDir, 0o700))
			start := time.Now()
			err := s.Start()
			require.ErrorContains(t, err, "nbdkit exited before it was ready: "+tc.status)

			// The start ends at the exit, not at the 10 second pid file limit.
			require.Less(t, time.Since(start), 5*time.Second)
			require.Contains(t, logs.String(), `msg="nbdkit failure diagnostics"`)
			if tc.status == "exit status 23" {
				var exitErr *exec.ExitError
				require.ErrorAs(t, err, &exitErr)
				require.Equal(t, 23, exitErr.ExitCode())
				require.Contains(t, logs.String(), "startup failed")
			}

			// The stop finds the process reaped: it returns at once and removes the folder.
			start = time.Now()
			require.NoError(t, s.Stop())
			require.Less(t, time.Since(start), time.Second)
			_, statErr := os.Stat(s.cacheDir)
			require.ErrorIs(t, statErr, os.ErrNotExist)
		})
	}
}

func TestReadinessRejectsEndedProcess(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Needs a POSIX shell")
	}

	for _, code := range []int{24, 0} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			s := scriptServer(t, fmt.Sprintf(`touch "$1"; exit %d`, code))
			startDirect(t, s)
			require.FileExists(t, s.pidFile)

			// The pid file exists, but the process has ended: it is not ready.
			ready, err := s.checkReadiness()
			require.False(t, ready)
			require.ErrorContains(t, err, fmt.Sprintf("nbdkit exited before it was ready: exit status %d", code))
		})
	}
}

func TestPidFileTimeoutError(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Needs a POSIX shell")
	}

	// An ended process is reported with its exit status, not as a timeout.
	s := scriptServer(t, `exit 25`)
	startDirect(t, s)
	require.ErrorContains(t, s.pidFileTimeoutError(), "nbdkit exited before it was ready: exit status 25")

	// A running process is killed and reaped, and the timeout is reported.
	s = scriptServer(t, `exec sleep 30`)
	s.stderr.log = slog.New(slog.DiscardHandler)
	s.cmd.Stderr = &s.stderr
	require.NoError(t, s.cmd.Start())
	done := s.startWaiter()
	require.ErrorContains(t, s.pidFileTimeoutError(), "timeout waiting for pidfile to appear")
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("The process was not reaped")
	}
}

func TestStartExitChecksLastRecord(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Needs a POSIX shell")
	}

	// A forbidden transport in a last record with no line end wins over the exit.
	s := scriptServer(t, `printf "nbdkit: vddk[1]: debug: transport mode: nbd" >&2; exit 26`)
	err := s.Start()
	require.ErrorIs(t, err, ErrTransportPolicy)
	require.ErrorContains(t, err, `used transport "nbd"`)
	require.NoError(t, s.Stop())
}

func TestStartHealthyBeyondStderrWaitTimeout(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Needs a POSIX shell")
	}

	previousTimeout := stderrWaitTimeout
	stderrWaitTimeout = 200 * time.Millisecond
	t.Cleanup(func() { stderrWaitTimeout = previousTimeout })

	// The bounded wait starts at the stop, not at the start: a server that runs longer is not marked incomplete.
	s := scriptServer(t, `touch "$1"; exec sleep 30`)
	require.NoError(t, s.Start())
	time.Sleep(500 * time.Millisecond)
	select {
	case <-s.done:
		t.Fatal("The server ended")
	default:
	}

	require.NoError(t, s.SyncResult(nil))

	// The stop itself uses the normal bound, so a slow reap under load cannot mark the check incomplete.
	stderrWaitTimeout = previousTimeout
	require.NoError(t, s.Stop())
	require.NoError(t, s.SyncResult(nil))
}

func TestStartReportsExitAfterLastRecord(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Needs a POSIX shell")
	}

	h := &gatedHandler{entered: make(chan struct{}), release: make(chan struct{})}
	previous := slog.Default()
	slog.SetDefault(slog.New(h))
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(h.release) }) }
	t.Cleanup(func() {
		release()
		slog.SetDefault(previous)
	})

	// The last record has no line end, so only the waiter's finish checks it; the exit is reported after that check.
	s := scriptServer(t, `printf "nbdkit: debug: first" >&2; exit 0`)
	result := make(chan error, 1)
	go func() { result <- s.Start() }()
	select {
	case <-h.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("The last stderr record was not checked")
	}

	select {
	case <-s.done:
		t.Fatal("The exit was reported before the last stderr record was checked")
	case <-time.After(300 * time.Millisecond):
	}

	release()
	select {
	case err := <-result:
		require.ErrorContains(t, err, "nbdkit exited before it was ready: exit status 0")
	case <-time.After(10 * time.Second):
		t.Fatal("The start did not return")
	}

	require.NoError(t, s.Stop())
}

func TestParseDiagnosis(t *testing.T) {
	const capacityLine = "The ESXi host ended the NFC session for this disk: it accepted no more transfers."
	tests := []struct {
		name     string
		payload  string
		provider api.DiskLibrary
		want     finding
		ok       bool
	}{
		{"host ended the session", "OpenVDDK: VixDiskLib: VixDiskLib_Read: " + capacityLine, api.DISKLIBRARY_OPENVDDK, finding{"read", 1, importerr.Capacity, "VixDiskLib: VixDiskLib_Read: " + capacityLine}, true},
		{"sentence of the other library", capacityLine, api.DISKLIBRARY_VMWARE, finding{}, false},
		{"read 14009", "OpenVDDK: VixDiskLib: VixDiskLib_Read: Read 4096 sectors at 123 of [ds] a/a.vmdk failed: error 14009 (x): y", api.DISKLIBRARY_OPENVDDK, finding{"read", 14009, importerr.Transient, "VixDiskLib: VixDiskLib_Read: Read 4096 sectors at 123 of [ds] a/a.vmdk failed: error 14009 (x): y"}, true},
		{"asynchronous read 14009", "OpenVDDK: VixDiskLib: VixDiskLib_ReadAsync: ReadAsync 2048 sectors at 9 of d failed: error 14009 (x): y", api.DISKLIBRARY_OPENVDDK, finding{"read", 14009, importerr.Transient, "VixDiskLib: VixDiskLib_ReadAsync: ReadAsync 2048 sectors at 9 of d failed: error 14009 (x): y"}, true},
		{"read 14009 of the other library", "Read 8 sectors at 0 of d failed: error 14009 (x): y", api.DISKLIBRARY_VMWARE, finding{}, false},
		{"read 7", "OpenVDDK: VixDiskLib: VixDiskLib_Read: Read 8 sectors at 0 of d failed: error 7 (x): y", api.DISKLIBRARY_OPENVDDK, finding{"read", 7, importerr.Unknown, "VixDiskLib: VixDiskLib_Read: Read 8 sectors at 0 of d failed: error 7 (x): y"}, true},
		{"read 1 alone is no capacity", "OpenVDDK: VixDiskLib: VixDiskLib_Read: Read 8 sectors at 0 of d failed: error 1 (x): y", api.DISKLIBRARY_OPENVDDK, finding{"read", 1, importerr.Unknown, "VixDiskLib: VixDiskLib_Read: Read 8 sectors at 0 of d failed: error 1 (x): y"}, true},
		{"read 140091", "OpenVDDK: VixDiskLib: VixDiskLib_Read: Read 8 sectors at 0 of d failed: error 140091 (x): y", api.DISKLIBRARY_OPENVDDK, finding{"read", 140091, importerr.Unknown, "VixDiskLib: VixDiskLib_Read: Read 8 sectors at 0 of d failed: error 140091 (x): y"}, true},
		{"read with no code", "OpenVDDK: VixDiskLib: VixDiskLib_Read: Read 8 sectors at 0 of d failed: error x (x): y", api.DISKLIBRARY_OPENVDDK, finding{}, false},
		{"open 3014", "OpenVDDK: VixDiskLib: VixDiskLib_Open: Cannot open disk [ds] a/a.vmdk. Error 3014 (x): y", api.DISKLIBRARY_OPENVDDK, finding{"open", 3014, importerr.Terminal, "VixDiskLib: VixDiskLib_Open: Cannot open disk [ds] a/a.vmdk. Error 3014 (x): y"}, true},
		{"open 13", "OpenVDDK: VixDiskLib: VixDiskLib_Open: Cannot open disk d. Error 13 (x): y", api.DISKLIBRARY_OPENVDDK, finding{"open", 13, importerr.Terminal, "VixDiskLib: VixDiskLib_Open: Cannot open disk d. Error 13 (x): y"}, true},
		{"open 14009", "OpenVDDK: VixDiskLib: VixDiskLib_Open: Cannot open disk d. Error 14009 (x): y", api.DISKLIBRARY_OPENVDDK, finding{"open", 14009, importerr.Transient, "VixDiskLib: VixDiskLib_Open: Cannot open disk d. Error 14009 (x): y"}, true},
		{"thumbprint", "OpenVDDK: VixDiskLib: VixDiskLib_Open: Cannot open disk d. Error 1 (x): certificate thumbprint does not match the pinned value", api.DISKLIBRARY_OPENVDDK, finding{"open", 1, importerr.Terminal, "VixDiskLib: VixDiskLib_Open: Cannot open disk d. Error 1 (x): certificate thumbprint does not match the pinned value"}, true},
		{"thumbprint with a transient code", "OpenVDDK: Cannot open disk d. Error 14009 (x): certificate thumbprint does not match the pinned value", api.DISKLIBRARY_OPENVDDK, finding{"open", 14009, importerr.Terminal, "Cannot open disk d. Error 14009 (x): certificate thumbprint does not match the pinned value"}, true},
		{"session error of the VMware library", "NFC_SESSION_ERROR", api.DISKLIBRARY_VMWARE, finding{"read", 0, importerr.Transient, ""}, true},
		{"session error text in the other library", "NFC_SESSION_ERROR", api.DISKLIBRARY_OPENVDDK, finding{}, false},
		{"plugin connect", "VixDiskLib_ConnectEx: Unknown error", api.DISKLIBRARY_VMWARE, finding{operation: "open"}, true},
		{"plugin open", "VixDiskLib_Open: [ds] a/a.vmdk: Unknown error", api.DISKLIBRARY_OPENVDDK, finding{operation: "open"}, true},
		{"plugin asynchronous read", "command 7: asynchronous read failed: Unknown error", api.DISKLIBRARY_VMWARE, finding{operation: "read"}, true},
		{"plugin read", "VixDiskLib_ReadAsync: Unknown error", api.DISKLIBRARY_OPENVDDK, finding{operation: "read"}, true},
		{"plugin wait", "VixDiskLib_Wait: Unknown error", api.DISKLIBRARY_VMWARE, finding{operation: "read"}, true},
		{"library line that names a call", "OpenVDDK: VixDiskLib: VixDiskLib_Open: opened [ds] a/a.vmdk", api.DISKLIBRARY_OPENVDDK, finding{operation: "open"}, true},
		{"library connection line", `OpenVDDK: VixDiskLib: VixDiskLib_ConnectEx: connection to h, transports [nbdssl], snapshot "s", read-only true`, api.DISKLIBRARY_OPENVDDK, finding{operation: "open"}, true},
		{"progress line", "OpenVDDK: VixDiskLib: VixDiskLib_Read: read 10 GiB of d so far: 90 MiB/s since open", api.DISKLIBRARY_OPENVDDK, finding{}, false},
		{"transport report", "transport mode: nbdssl", api.DISKLIBRARY_OPENVDDK, finding{}, false},
	}

	// A line that names only a call counts only as an nbdkit error line: the libraries log healthy calls as debug lines.
	callOnly := map[string]bool{
		"plugin connect":                 true,
		"plugin open":                    true,
		"plugin asynchronous read":       true,
		"plugin read":                    true,
		"plugin wait":                    true,
		"library line that names a call": true,
		"library connection line":        true,
	}

	// For every other row, the nbdkit prefix and the level word of a line do not matter.
	const errorPrefix = "nbdkit: vddk[3]: error: "
	for _, prefix := range []string{errorPrefix, "nbdkit: debug: ", ""} {
		for _, tc := range tests {
			want, wantOK := tc.want, tc.ok
			if callOnly[tc.name] && prefix != errorPrefix {
				want, wantOK = finding{}, false
			}

			f, ok := parseDiagnosis(tc.provider, prefix+tc.payload)
			require.Equal(t, wantOK, ok, "%s %q", tc.name, prefix)
			require.Equal(t, want, f, "%s %q", tc.name, prefix)
		}
	}

	// A line with no library prefix keeps the matched sentence, without the nbdkit prefix.
	for _, prefix := range []string{"", "nbdkit: vddk[3]: error: "} {
		f, ok := parseDiagnosis(api.DISKLIBRARY_OPENVDDK, prefix+"Read 8 sectors at 0 of d failed: error 14009 (x): y")
		require.True(t, ok)
		require.Equal(t, finding{"read", 14009, importerr.Transient, "Read 8 sectors at 0 of d failed: error 14009 (x): y"}, f)
	}

	// A word that only ends in "Read" or starts with it, or a count that is not a number, is not a read sentence.
	for _, payload := range []string{"Ready: 8 sectors at 0 of d failed: error 14009 (x): y", "xRead 8 sectors at 0 of d failed: error 14009 (x): y", "Read the 8 sectors at 0 of d failed: error 14009 (x): y", "Read all sectors at 0 of d failed: error 7 (x): y"} {
		_, ok := parseDiagnosis(api.DISKLIBRARY_OPENVDDK, "nbdkit: vddk[3]: error: "+payload)
		require.False(t, ok, payload)
	}

	// A read sentence after a tab is found.
	f, ok := parseDiagnosis(api.DISKLIBRARY_OPENVDDK, "nbdkit: vddk[3]: error:\tRead 8 sectors at 0 of d failed: error 14009 (x): y")
	require.True(t, ok)
	require.Equal(t, finding{"read", 14009, importerr.Transient, "Read 8 sectors at 0 of d failed: error 14009 (x): y"}, f)

	f, ok = parseDiagnosis(api.DISKLIBRARY_OPENVDDK, "nbdkit: vddk[3]: error: Cannot open disk d. Error 3014 (x): y")
	require.True(t, ok)
	require.Equal(t, "Cannot open disk d. Error 3014 (x): y", f.text)

	// The kept sentence is bounded.
	f, ok = parseDiagnosis(api.DISKLIBRARY_OPENVDDK, "OpenVDDK: Cannot open disk "+strings.Repeat("d", 5000)+". Error 13 (x): y")
	require.True(t, ok)
	require.Len(t, f.text, findingTextLimit)
}

// A finding with a code replaces an earlier finding of the same class that has none.
func TestStderrDiagnosisPrefersACode(t *testing.T) {
	w := testStderr()
	w.provider = api.DISKLIBRARY_OPENVDDK
	writeStderr(t, w, "nbdkit: vddk[3]: error: command 1: asynchronous read failed: Unknown error\n")
	writeStderr(t, w, "nbdkit: vddk[3]: error: OpenVDDK: VixDiskLib: VixDiskLib_ReadAsync: ReadAsync 8 sectors at 0 of d failed: error 7 (x): y\n")
	writeStderr(t, w, "nbdkit: vddk[3]: error: OpenVDDK: VixDiskLib: VixDiskLib_ReadAsync: ReadAsync 8 sectors at 8 of d failed: error 9 (x): y\n")
	d, _ := w.diagnosis()
	require.Equal(t, "read", d.Operation)
	require.Equal(t, 7, d.Code)
	require.Equal(t, importerr.Unknown, d.Class)
}

func TestStderrDiagnosis(t *testing.T) {
	const read = "nbdkit: vddk[3]: error: OpenVDDK: VixDiskLib: VixDiskLib_Read: Read 8 sectors at 0 of d failed: error 14009 (x): y"
	w := testStderr()
	w.provider = api.DISKLIBRARY_OPENVDDK
	d, killed := w.diagnosis()
	require.Equal(t, importerr.Diagnosis{Complete: true}, d)
	require.False(t, killed)

	// A line that arrives in parts is one finding; the disk counts as opened only after a transport report.
	writeStderr(t, w, read[:20])
	writeStderr(t, w, read[20:60])
	d, _ = w.diagnosis()
	require.Empty(t, d.Operation)
	writeStderr(t, w, read[60:]+"\n")
	d, _ = w.diagnosis()
	require.Equal(t, importerr.Diagnosis{Operation: "read", Code: 14009, Class: importerr.Transient, Text: "VixDiskLib: VixDiskLib_Read: Read 8 sectors at 0 of d failed: error 14009 (x): y", Line: read, Complete: true}, d)
	writeStderr(t, w, reportPrefix+"nbdssl\n")
	d, _ = w.diagnosis()
	require.True(t, d.Opened)

	// The first finding of the highest class stays: a later line of the same or a lower class does not replace it.
	writeStderr(t, w, strings.Replace(read, "at 0", "at 99", 1)+"\nnbdkit: vddk[3]: error: VixDiskLib_ReadAsync: Unknown error\n")
	d, _ = w.diagnosis()
	require.Equal(t, read, d.Line)
	writeStderr(t, w, "nbdkit: vddk[3]: error: OpenVDDK: VixDiskLib: The ESXi host ended the NFC session for this disk: full\n"+read+"\n")
	d, _ = w.diagnosis()
	require.Equal(t, importerr.Capacity, d.Class)
	require.Equal(t, 1, d.Code)
	require.Equal(t, "VixDiskLib: The ESXi host ended the NFC session for this disk: full", d.Text)
	require.Equal(t, 5, w.matches)
	require.True(t, d.Complete)

	// A discarded line can hide a finding: the diagnosis is not complete.
	writeStderr(t, w, strings.Repeat("x", 9000)+"\n")
	d, _ = w.diagnosis()
	require.False(t, d.Complete)
	require.Equal(t, importerr.Capacity, d.Class)

	// The patterns of the other library do not match, and the last record with no line end is checked.
	w = testStderr()
	w.provider = api.DISKLIBRARY_VMWARE
	writeStderr(t, w, read+"\nnbdkit: vddk[3]: error: VixDiskLib_Open: d: Unknown error")
	d, _ = w.diagnosis()
	require.Empty(t, d.Operation)
	w.finish()
	d, _ = w.diagnosis()
	require.Equal(t, importerr.Diagnosis{Operation: "open", Line: "nbdkit: vddk[3]: error: VixDiskLib_Open: d: Unknown error", Complete: true}, d)

	w.markKilled()
	w.markKilled()
	d, killed = w.diagnosis()
	require.True(t, killed)
	require.True(t, d.Complete)

	// A stream that was not read to the end can hide a finding too.
	w.incomplete = true
	d, _ = w.diagnosis()
	require.False(t, d.Complete)
}

func TestServerDiagnosis(t *testing.T) {
	// A server that never started has no process to report.
	s := &NbdkitServer{provider: api.DISKLIBRARY_VMWARE}
	require.Equal(t, importerr.Diagnosis{Provider: "vmware", Complete: true}, s.Diagnosis())

	if runtime.GOOS == "windows" {
		t.Skip("Needs a POSIX shell")
	}

	// A server that ended by itself reports its exit and its findings; the failed start reaped it before the stop.
	s = scriptServer(t, `printf "nbdkit: vddk[1]: error: OpenVDDK: VixDiskLib: VixDiskLib_Open: Cannot open disk d. Error 3014 (x): y\n" >&2; exit 3`)
	require.NoError(t, os.Mkdir(s.cacheDir, 0o700))
	require.ErrorContains(t, s.Start(), "exit status 3")
	require.NoError(t, s.Stop())
	d := s.Diagnosis()
	require.Equal(t, "exit status 3", d.Exit)
	require.Equal(t, s.cmd.Process.Pid, d.PID)
	require.Equal(t, importerr.Diagnosis{Provider: "openvddk", PID: d.PID, Operation: "open", Code: 3014, Class: importerr.Terminal, Text: "VixDiskLib: VixDiskLib_Open: Cannot open disk d. Error 3014 (x): y", Line: "nbdkit: vddk[1]: error: OpenVDDK: VixDiskLib: VixDiskLib_Open: Cannot open disk d. Error 3014 (x): y", Complete: true, Exit: "exit status 3"}, d)

	// A server that runs still has a stderr that is not read to the end: no finding, not complete.
	s = scriptServer(t, `printf "nbdkit: vddk[1]: error: OpenVDDK: VixDiskLib: VixDiskLib_Open: Cannot open disk d. Error 3014 (x): y\n" >&2; touch "$1"; exec sleep 30`)
	require.NoError(t, os.Mkdir(s.cacheDir, 0o700))
	require.NoError(t, s.Start())
	require.Eventually(t, func() bool {
		found, _ := s.stderr.diagnosis()
		return found.Code == 3014
	}, 10*time.Second, 10*time.Millisecond)
	require.Equal(t, importerr.Diagnosis{Provider: "openvddk", PID: s.cmd.Process.Pid}, s.Diagnosis())
	require.NoError(t, s.Stop())
	d = s.Diagnosis()
	require.Equal(t, 3014, d.Code)
	require.True(t, d.Complete)
	require.Empty(t, d.Exit)

	// A server that MMv2 killed did not end by itself, also when a second kill finds it reaped.
	s = scriptServer(t, `printf "nbdkit: vddk[1]: debug: transport mode: nbdssl\n" >&2; touch "$1"; exec sleep 30`)
	require.NoError(t, os.Mkdir(s.cacheDir, 0o700))
	require.NoError(t, s.Start())
	require.Empty(t, s.Diagnosis().Exit)
	require.NoError(t, s.Interrupt())
	require.NoError(t, s.Stop())
	d = s.Diagnosis()
	require.Empty(t, d.Exit)
	require.True(t, d.Opened)
	require.True(t, d.Complete)
}

const (
	refusedOpen   = "nbdkit: vddk[2]: error: OpenVDDK: VixDiskLib: VixDiskLib_Open: Cannot open disk d. Error 3014 (x): y"
	refusedAgain  = "nbdkit: vddk[2]: error: OpenVDDK: VixDiskLib: VixDiskLib_Open: Cannot open disk d. Error 13 (x): y"
	pinnedOpen    = "nbdkit: vddk[2]: error: OpenVDDK: VixDiskLib: VixDiskLib_Open: Cannot open disk d. Error 14009 (x): certificate thumbprint does not match the pinned value"
	transientOpen = "nbdkit: vddk[2]: error: OpenVDDK: VixDiskLib: VixDiskLib_Open: Cannot open disk d. Error 14009 (x): y"
	transientRead = "nbdkit: vddk[2]: error: OpenVDDK: VixDiskLib: VixDiskLib_Read: Read 8 sectors at 0 of d failed: error 14009 (x): y"
	unknownRead   = "nbdkit: vddk[2]: error: OpenVDDK: VixDiskLib: VixDiskLib_Read: Read 8 sectors at 0 of d failed: error 7 (x): y"
	capacityRead  = "nbdkit: vddk[2]: error: OpenVDDK: VixDiskLib: The ESXi host ended the NFC session for this disk: full"
	uncodedOpen   = "nbdkit: vddk[2]: error: VixDiskLib_Open: d: Unknown error"
)

// retryStderr returns an OpenVDDK writer behind the retry filter. Its kill counts the calls, checks that the writer
// holds no lock and that the refusal is already latched, and returns killErr.
func retryStderr(t *testing.T, killErr error) (*stderrWriter, *int) {
	t.Helper()
	w := testStderr()
	w.provider = api.DISKLIBRARY_OPENVDDK
	w.retry = true
	kills := 0
	w.kill = func() error {
		kills++
		require.True(t, w.mu.TryLock(), "the kill must run outside the writer lock")
		latched := w.terminalOpen.operation != ""
		w.mu.Unlock()
		require.True(t, latched, "the refusal is latched before the kill")
		return killErr
	}

	return w, &kills
}

func TestRetryTerminalOpen(t *testing.T) {
	tests := []struct {
		name    string
		before  string
		line    string
		code    int
		opened  bool
		killErr error
	}{
		{name: "first open", line: refusedOpen, code: 3014},
		{name: "reopen", before: reportPrefix + "nbdssl\n" + transientRead + "\n", line: refusedOpen, code: 3014, opened: true},
		{name: "pinned thumbprint with 14009", line: pinnedOpen, code: 14009},
		{name: "failed kill", line: refusedOpen, code: 3014, killErr: errors.New("Kill failed")},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			w, kills := retryStderr(t, tt.killErr)
			writeStderr(t, w, tt.before+tt.line+"\n")
			require.Equal(t, 1, *kills)

			d, killed := w.diagnosis()
			require.False(t, killed)
			require.Equal(t, "open", d.Operation)
			require.Equal(t, tt.code, d.Code)
			require.Equal(t, importerr.Terminal, d.Class)
			require.Equal(t, tt.line, d.Line)
			require.Equal(t, tt.opened, d.Opened)
		})
	}
}

// The first refused open stays the diagnosis: a later refusal kills no more, and a later open does not clear it.
func TestRetryTerminalOpenSticky(t *testing.T) {
	w, kills := retryStderr(t, nil)
	writeStderr(t, w, refusedOpen+"\n"+refusedAgain+"\n"+reportPrefix+"nbdssl\n"+unknownRead+"\n")
	require.Equal(t, 1, *kills)

	d, _ := w.diagnosis()
	require.Equal(t, 3014, d.Code)
	require.Equal(t, importerr.Terminal, d.Class)
	require.Equal(t, refusedOpen, d.Line)
	require.True(t, d.Opened)

	// The ordinary finding still follows the reset and the later lines.
	w.mu.Lock()
	require.Equal(t, 7, w.found.code)
	w.mu.Unlock()
}

func TestRetryDoesNotKillRecoverableFindings(t *testing.T) {
	w, kills := retryStderr(t, nil)
	for _, line := range []string{transientOpen, capacityRead, transientRead, unknownRead, uncodedOpen} {
		writeStderr(t, w, line+"\n")
	}

	require.Zero(t, *kills)
	d, _ := w.diagnosis()
	require.Equal(t, importerr.Capacity, d.Class)
}

// Every transport report is an open: the failures before it no longer rate a later failure.
func TestRetryResetOnEveryTransport(t *testing.T) {
	w, kills := retryStderr(t, nil)
	writeStderr(t, w, transientOpen+"\n")
	d, _ := w.diagnosis()
	require.Equal(t, importerr.Transient, d.Class)

	writeStderr(t, w, reportPrefix+"nbdssl\n")
	d, _ = w.diagnosis()
	require.Equal(t, importerr.Diagnosis{Opened: true, Complete: true}, d)
	require.Zero(t, w.matches)

	writeStderr(t, w, capacityRead+"\n")
	d, _ = w.diagnosis()
	require.Equal(t, importerr.Capacity, d.Class)

	writeStderr(t, w, reportPrefix+"nbdssl\n")
	d, _ = w.diagnosis()
	require.Equal(t, importerr.Diagnosis{Opened: true, Complete: true}, d)

	// A failed reopen writes no transport report: its failure stays.
	writeStderr(t, w, transientRead+"\n"+transientOpen+"\n")
	d, _ = w.diagnosis()
	require.Equal(t, importerr.Transient, d.Class)
	require.Equal(t, transientRead, d.Line)
	require.Zero(t, *kills)
}

func TestRetryResetPreservesStickyState(t *testing.T) {
	w, _ := retryStderr(t, nil)
	writeStderr(t, w, refusedOpen+"\n")
	w.markKilled()
	writeStderr(t, w, strings.Repeat("x", 9000)+"\n")
	w.incomplete = true

	// A transport report that the source does not allow is an open too: the reset keeps the sticky state.
	writeStderr(t, w, reportPrefix+"nbd\n")
	violation, _ := w.snapshot()
	require.ErrorIs(t, violation, ErrTransportPolicy)

	d, killed := w.diagnosis()
	require.True(t, killed)
	require.True(t, d.Opened)
	require.False(t, d.Complete)
	require.Equal(t, 3014, d.Code)
	require.Equal(t, importerr.Terminal, d.Class)

	w.mu.Lock()
	require.True(t, w.oversize)
	require.True(t, w.incomplete)
	w.mu.Unlock()
}

// Without the retry filter nothing changes: no kill at a refused open, and an open does not clear a finding.
func TestRetryDisabledPreservesDiagnosis(t *testing.T) {
	for _, provider := range []api.DiskLibrary{api.DISKLIBRARY_OPENVDDK, api.DISKLIBRARY_VMWARE} {
		t.Run(string(provider), func(t *testing.T) {
			w := testStderr()
			w.provider = provider
			kills := 0
			w.kill = func() error {
				kills++
				return nil
			}

			writeStderr(t, w, refusedOpen+"\n"+reportPrefix+"nbdssl\n"+"nbdkit: vddk[2]: error: NFC_SESSION_ERROR\n")
			require.Zero(t, kills)
			d, _ := w.diagnosis()
			require.True(t, d.Opened)
			if provider == api.DISKLIBRARY_OPENVDDK {
				require.Equal(t, importerr.Terminal, d.Class)
				require.Equal(t, 3014, d.Code)
			} else {
				require.Equal(t, importerr.Transient, d.Class)
			}
		})
	}
}

// orderHandler records the message of every log call in events, next to the kill calls of a test.
type orderHandler struct {
	events *[]string
}

func (h orderHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h orderHandler) Handle(_ context.Context, r slog.Record) error {
	*h.events = append(*h.events, "log: "+r.Message)
	return nil
}

func (h orderHandler) WithAttrs([]slog.Attr) slog.Handler { return h }

func (h orderHandler) WithGroup(string) slog.Handler { return h }

// The kill comes before every log call of a refused open: a slow log must not give the filter the time to sign in again.
func TestRetryTerminalOpenKillsBeforeLog(t *testing.T) {
	events := []string{}
	w, kills := retryStderr(t, errors.New("Kill failed"))
	w.log = slog.New(orderHandler{events: &events})
	kill := w.kill
	w.kill = func() error {
		events = append(events, "kill")
		return kill()
	}

	writeStderr(t, w, refusedOpen+"\n")
	require.Equal(t, 1, *kills)
	require.Equal(t, []string{
		"kill",
		"log: Disk open refused behind the retry filter",
		"log: Failed to kill nbdkit after a refused disk open",
		"log: nbdkit stderr",
	}, events)
}

// A refused login behind the retry filter latches the open and calls the armed report: one kill, before the report and
// before every log call. A later armed refusal reports, with no second kill (#466).
func TestRetryLoginRefusalKillsOnce(t *testing.T) {
	useRefusalRows(t, `login refused`, `login refused`)

	events := []string{}
	w, kills := retryStderr(t, nil)
	w.log = slog.New(orderHandler{events: &events})
	kill := w.kill
	w.kill = func() error {
		events = append(events, "kill")
		return kill()
	}

	w.refused = func() { events = append(events, "report") }
	writeStderr(t, w, "OpenVDDK: VixDiskLib_Open: login refused for user secret-user\n")
	require.Equal(t, 1, *kills)
	require.Equal(t, []string{
		"kill",
		"report",
		"log: Disk open refused behind the retry filter",
		"log: nbdkit stderr",
	}, events)

	d, killed := w.diagnosis()
	require.False(t, killed)
	require.Equal(t, "open", d.Operation)
	require.Equal(t, importerr.Terminal, d.Class)
	require.Equal(t, loginRefusalText, d.Line)

	events = events[:0]
	w.refused = func() { events = append(events, "report") }
	writeStderr(t, w, "OpenVDDK: login refused again\n")
	require.Equal(t, 1, *kills)
	require.Equal(t, []string{"report", "log: nbdkit stderr"}, events)
}

// A refused open that latched first ended nbdkit: a later refusal record reports, with no second kill, and the first
// refusal stays the diagnosis (#466).
func TestRetryLatchThenLoginRefusal(t *testing.T) {
	useRefusalRows(t, `login refused`, `login refused`)

	w, kills := retryStderr(t, nil)
	writeStderr(t, w, pinnedOpen+"\n")
	require.Equal(t, 1, *kills)

	reports := 0
	w.refused = func() { reports++ }
	writeStderr(t, w, "OpenVDDK: login refused\n")
	require.Equal(t, 1, *kills)
	require.Equal(t, 1, reports)

	d, _ := w.diagnosis()
	require.Equal(t, 14009, d.Code)
	require.Equal(t, pinnedOpen, d.Line)
}
