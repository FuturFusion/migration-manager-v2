package worker

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/Microsoft/go-winio/pkg/guid"
	"github.com/lxc/distrobuilder/v3/shared"
	"github.com/lxc/distrobuilder/v3/windows"
	"github.com/lxc/incus/v7/shared/osinfo"
	"github.com/lxc/incus/v7/shared/units"
	"golang.org/x/sys/unix"

	"github.com/FuturFusion/migration-manager/internal/logger"
	"github.com/FuturFusion/migration-manager/internal/stagelog"
	internalUtil "github.com/FuturFusion/migration-manager/internal/util"
	migrationAPI "github.com/FuturFusion/migration-manager/shared/api"
)

// removeWindowsRootInputs removes every entry of the Windows root folder whose name matches one of names without case:
// Windows finds a case variant under the same name, and the first-boot runner treats inputs without their script as
// unfinished work (#156). Every match is removed; it returns the first path that could not be removed.
func removeWindowsRootInputs(guestPath string, names ...string) (string, error) {
	dir, err := os.Open(guestPath)
	if err != nil {
		return guestPath, err
	}

	defer func() { _ = dir.Close() }()

	// Read the folder in batches: guest content decides its size.
	failed, failure := "", error(nil)
	for {
		entries, err := dir.ReadDir(1024)
		for _, entry := range entries {
			if !slices.ContainsFunc(names, func(name string) bool { return asciiEqualFold(name, entry.Name()) }) {
				continue
			}

			path := filepath.Join(guestPath, entry.Name())
			removeErr := os.Remove(path)
			if removeErr != nil && !errors.Is(removeErr, fs.ErrNotExist) && failure == nil {
				failed, failure = path, removeErr
			}
		}

		if errors.Is(err, io.EOF) {
			return failed, failure
		}

		if err != nil {
			return guestPath, err
		}
	}
}

// prepareWindowsDisks replaces the disk inputs of an earlier migration, like prepareWindowsNICs does for the NIC
// inputs.
func prepareWindowsDisks(ctx context.Context, guestPath string, mountIDs string) error {
	script := filepath.Join(guestPath, "migration-manager-virtio-assign-diskcfg.ps1")
	ids := filepath.Join(guestPath, "migration_manager_disk_ids")
	path, err := removeWindowsRootInputs(guestPath, filepath.Base(script), filepath.Base(ids))
	if err != nil {
		return fmt.Errorf("Disk preparation failed removing %s: %w", path, err)
	}

	if len(mountIDs) == 0 {
		return nil
	}

	err = os.WriteFile(ids, []byte(mountIDs), 0o755)
	if err != nil {
		return fmt.Errorf("Disk preparation failed writing %s: %w", ids, err)
	}

	return injectScript(ctx, "virtio-assign-diskcfg.ps1", script, false)
}

type BitLockerState int

const (
	BITLOCKERSTATE_UNKNOWN BitLockerState = iota
	BITLOCKERSTATE_UNENCRYPTED
	BITLOCKERSTATE_ENCRYPTED
	BITLOCKERSTATE_CLEARKEY
)

const (
	bitLockerMountPath       string = "/run/mount/dislocker/"
	driversMountPath         string = "/run/mount/drivers/"
	windowsMainMountPath     string = "/run/mount/win_main/"
	windowsRecoveryMountPath string = "/run/mount/win_recovery/"
)

func init() {
	_ = windows.RegisterTemplateFilters()
}

// windowsDiscoveryTimeout bounds every command that Windows partition discovery runs.
const windowsDiscoveryTimeout = 2 * time.Minute

// windowsClearKeyReadyTimeout bounds the wait for the decrypted file of a read-only BitLocker view.
const windowsClearKeyReadyTimeout = 10 * time.Second

// OEM IDs at bytes 3 to 10 of a partition boot sector.
const (
	oemIDNTFS      = "NTFS    "
	oemIDBitLocker = "-FVE-FS-"
)

// errClearKeyTeardown marks a read-only BitLocker view that could not be removed.
var errClearKeyTeardown = errors.New("Failed to remove a read-only BitLocker view")

// windowsPartitionOps holds the probes of Windows partition discovery. Tests replace them.
type windowsPartitionOps struct {
	// oemID returns the OEM ID of the boot sector of a partition.
	oemID func(device string) (string, error)

	// list returns the entries of an NTFS directory; directory names end with a slash.
	list func(ctx context.Context, device string, dir string) ([]string, error)

	// bitLocker returns the BitLocker state of a partition.
	bitLocker func(ctx context.Context, device string) (BitLockerState, error)

	// clearKey runs inspect on the decrypted file of a read-only view of a clear-key BitLocker partition.
	clearKey func(ctx context.Context, device string, inspect func(file string) error) error
}

// windowsPartitionResult is what discovery learned about one partition of the root disk.
type windowsPartitionResult struct {
	name     string
	parent   string
	recType  bool
	outcome  string
	main     bool
	locked   bool
	failed   bool
	winRE    bool
	reFailed bool
}

// windowsSelection is the outcome of Windows partition discovery.
type windowsSelection struct {
	mainParent     string
	main           string
	recoveryParent string
	recovery       string

	// locked lists the BitLocker partitions without a clear key that discovery ignored.
	locked []string

	// recoveryNote says why no recovery partition was selected: "uncertain", "several" or "none".
	recoveryNote string

	// recoveryDetail lists the partitions behind recoveryNote.
	recoveryDetail []string
}

// isWindowsRecoveryType reports whether a partition type is a Windows recovery partition type.
func isWindowsRecoveryType(partType string) bool {
	return partType == "Windows recovery environment" || partType == "Hidden NTFS WinRE"
}

// A stopped probe or a failed teardown must survive discovery's ordinary retry and classification.
func windowsDiscoveryStop(ctx context.Context, err error) error {
	stop := stopError(ctx, err)
	if stop != nil {
		return stop
	}

	if errors.Is(err, errClearKeyTeardown) || errors.Is(err, errWindowsMountPolicy) {
		return err
	}

	return nil
}

func retryOnce(ctx context.Context, f func() error) error {
	var err error
	for range 2 {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		err = f()
		stop := windowsDiscoveryStop(ctx, err)
		if stop != nil {
			return stop
		}

		if err == nil {
			break
		}
	}

	return err
}

// isWindowsRoot reports whether an NTFS root listing holds both the Windows and the Program Files directories.
func isWindowsRoot(entries []string, code string) bool {
	return slices.Contains(entries, internalUtil.WindowsDirectory(code)+"/") && slices.Contains(entries, "Program Files/")
}

// findEntry returns the entry of a listing that matches name without regard to case.
func findEntry(entries []string, name string) (string, bool) {
	for _, entry := range entries {
		if strings.EqualFold(entry, name) {
			return entry, true
		}
	}

	return "", false
}

// hasWindowsRecoveryImage reports whether an NTFS partition holds Recovery/WindowsRE/winre.wim. The Recovery directory
// must match exactly, because the mounted partition is checked with that name; the other names may differ in case.
func hasWindowsRecoveryImage(ctx context.Context, device string, root []string, ops windowsPartitionOps) (bool, error) {
	if !slices.Contains(root, "Recovery/") {
		return false, nil
	}

	var recovery []string
	err := retryOnce(ctx, func() error {
		var err error
		recovery, err = ops.list(ctx, device, "/Recovery")
		return err
	})
	if err != nil {
		return false, err
	}

	dir, ok := findEntry(recovery, "WindowsRE/")
	if !ok {
		return false, nil
	}

	var windowsRE []string
	err = retryOnce(ctx, func() error {
		var err error
		windowsRE, err = ops.list(ctx, device, "/Recovery/"+strings.TrimSuffix(dir, "/"))
		return err
	})
	if err != nil {
		return false, err
	}

	_, ok = findEntry(windowsRE, "winre.wim")
	return ok, nil
}

// An interrupted probe cannot establish whether a partition is unreadable or locked.
func examineWindowsPartition(ctx context.Context, code string, part internalUtil.LSBLKFields, ops windowsPartitionOps) (windowsPartitionResult, error) {
	result := windowsPartitionResult{name: part.Name, parent: part.PKName, recType: isWindowsRecoveryType(part.PartTypeName)}
	device := "/dev/" + part.Name

	var oemID string
	err := retryOnce(ctx, func() error {
		var err error
		oemID, err = ops.oemID(device)
		return err
	})
	stop := windowsDiscoveryStop(ctx, err)
	if stop != nil {
		return result, stop
	}

	if err != nil {
		slog.Warn("Failed to read the boot sector of a partition", slog.String("partition", device), slog.Any("error", err))
		result.failed = true
		result.outcome = "boot sector unreadable"
		return result, nil
	}

	switch oemID {
	case oemIDNTFS:
		var root []string
		err = retryOnce(ctx, func() error {
			var err error
			root, err = ops.list(ctx, device, "/")
			return err
		})
		stop = windowsDiscoveryStop(ctx, err)
		if stop != nil {
			return result, stop
		}

		if err != nil {
			slog.Warn("Failed to list an NTFS partition", slog.String("partition", device), slog.Any("error", err))
			result.failed = true
			result.outcome = "NTFS root directory unreadable"
			return result, nil
		}

		result.main = isWindowsRoot(root, code)
		if result.recType && !result.main {
			result.winRE, err = hasWindowsRecoveryImage(ctx, device, root, ops)
			stop = windowsDiscoveryStop(ctx, err)
			if stop != nil {
				return result, stop
			}

			if err != nil {
				result.reFailed = true
			}
		}

	case oemIDBitLocker:
		var state BitLockerState
		err = retryOnce(ctx, func() error {
			var err error
			state, err = ops.bitLocker(ctx, device)
			if err == nil && state != BITLOCKERSTATE_ENCRYPTED && state != BITLOCKERSTATE_CLEARKEY {
				return errors.New("Inconclusive BitLocker status")
			}

			return err
		})
		stop = windowsDiscoveryStop(ctx, err)
		if stop != nil {
			return result, stop
		}

		switch {
		case err == nil && state == BITLOCKERSTATE_ENCRYPTED:
			result.reFailed = result.recType
			result.locked = true
			result.outcome = "BitLocker without a clear key"
			return result, nil
		case err != nil || state != BITLOCKERSTATE_CLEARKEY:
			slog.Warn("Failed to determine the BitLocker state of a partition", slog.String("partition", device), slog.Any("error", err))
			result.reFailed = result.recType
			result.failed = true
			result.outcome = "BitLocker state unknown"
			return result, nil
		}

		var root []string
		for range 2 {
			if ctx.Err() != nil {
				return result, ctx.Err()
			}

			inspected := false
			err = ops.clearKey(ctx, device, func(file string) error {
				inspected = true
				return retryOnce(ctx, func() error {
					var err error
					root, err = ops.list(ctx, file, "/")
					return err
				})
			})
			stop = windowsDiscoveryStop(ctx, err)
			if stop != nil {
				return result, stop
			}

			if err == nil || inspected {
				break
			}
		}

		if err != nil {
			slog.Warn("Failed to inspect a clear-key BitLocker partition", slog.String("partition", device), slog.Any("error", err))
			result.reFailed = result.recType
			result.failed = true
			result.outcome = "clear-key BitLocker view unreadable"
			return result, nil
		}

		result.main = isWindowsRoot(root, code)
		result.reFailed = result.recType && !result.main

	default:
		result.outcome = "unsupported signature"
		return result, nil
	}

	switch {
	case result.main:
		result.outcome = "Windows installation"
	case result.winRE:
		result.outcome = "Windows recovery image"
	default:
		result.outcome = "no Windows installation"
	}

	return result, nil
}

// selectWindowsPartitions finds the Windows installation and its recovery partition on the root disk by content.
func selectWindowsPartitions(ctx context.Context, code string, partitions internalUtil.LSBLKOutput, ops windowsPartitionOps) (windowsSelection, error) {
	var children []internalUtil.LSBLKFields
	roots := 0
	for _, dev := range partitions.BlockDevices {
		if dev.Serial != "incus_root" {
			continue
		}

		roots++
		children = append(children, dev.Children...)
	}

	if ctx.Err() != nil {
		return windowsSelection{}, ctx.Err()
	}

	if roots == 0 {
		return windowsSelection{}, fmt.Errorf("No disk with serial incus_root found")
	}

	// The preview clones only the disk of the selected partitions, so they must share one root disk.
	if roots > 1 {
		return windowsSelection{}, fmt.Errorf("Found %d disks with serial incus_root", roots)
	}

	slices.SortFunc(children, func(a, b internalUtil.LSBLKFields) int { return strings.Compare(a.Name, b.Name) })

	results := make([]windowsPartitionResult, 0, len(children))
	for _, child := range children {
		if ctx.Err() != nil {
			return windowsSelection{}, ctx.Err()
		}

		if child.Name == "" || child.PKName == "" {
			return windowsSelection{}, fmt.Errorf("Invalid Windows partition identity (name=%q, parent=%q)", child.Name, child.PKName)
		}

		result, err := examineWindowsPartition(ctx, code, child, ops)
		if err != nil {
			return windowsSelection{}, err
		}

		results = append(results, result)
	}

	var mains, locked, outcomes []string
	failed := false
	for _, result := range results {
		outcomes = append(outcomes, "/dev/"+result.name+": "+result.outcome)
		if result.main {
			mains = append(mains, "/dev/"+result.name)
		}

		if result.locked {
			locked = append(locked, "/dev/"+result.name)
		}

		failed = failed || result.failed
	}

	switch {
	case ctx.Err() != nil:
		return windowsSelection{}, ctx.Err()
	case len(mains) > 1:
		return windowsSelection{}, fmt.Errorf("Found more than one candidate Windows installation on the root disk: %s", strings.Join(mains, ", "))
	case len(mains) == 0 && len(locked) > 0:
		return windowsSelection{}, fmt.Errorf("No Windows installation identified on the root disk. BitLocker without a clear key detected on %s. Partition results: %s", strings.Join(locked, ", "), strings.Join(outcomes, ", "))
	case len(mains) == 0:
		return windowsSelection{}, fmt.Errorf("Could not find a Windows installation on the root disk: %s", strings.Join(outcomes, ", "))
	case failed:
		return windowsSelection{}, fmt.Errorf("Cannot establish a unique Windows installation on the root disk: %s", strings.Join(outcomes, ", "))
	}

	selection := windowsSelection{locked: locked}
	var images, uncertain []windowsPartitionResult
	for _, result := range results {
		if "/dev/"+result.name == mains[0] {
			selection.mainParent = result.parent
			selection.main = result.name
			continue
		}

		if !result.recType {
			continue
		}

		if result.reFailed {
			uncertain = append(uncertain, result)
		} else if result.winRE {
			images = append(images, result)
		}
	}

	names := func(list []windowsPartitionResult) []string {
		out := make([]string, 0, len(list))
		for _, result := range list {
			out = append(out, "/dev/"+result.name)
		}

		return out
	}

	switch {
	case ctx.Err() != nil:
		return windowsSelection{}, ctx.Err()
	case len(uncertain) > 0:
		selection.recoveryNote = "uncertain"
		selection.recoveryDetail = names(uncertain)
	case len(images) > 1:
		selection.recoveryNote = "several"
		selection.recoveryDetail = names(images)
	case len(images) == 0:
		selection.recoveryNote = "none"
	default:
		selection.recoveryParent = images[0].parent
		selection.recovery = images[0].name
	}

	return selection, nil
}

// windowsOEMID reads the OEM ID of the boot sector of a partition.
func windowsOEMID(device string) (string, error) {
	f, err := os.Open(device)
	if err != nil {
		return "", err
	}

	defer func() { _ = f.Close() }()

	buf := make([]byte, len(oemIDNTFS))
	_, err = f.ReadAt(buf, 3)
	if err != nil {
		return "", err
	}

	return string(buf), nil
}

// listNTFSDirectory lists a directory of an NTFS file system read-only; directory names end with a slash.
func listNTFSDirectory(ctx context.Context, device string, dir string) ([]string, error) {
	out, err := internalUtil.RunProbe(ctx, windowsDiscoveryTimeout, "ntfsls", "-a", "-F", "-p", dir, device)
	if err != nil {
		return nil, err
	}

	entries := []string{}
	for _, line := range strings.Split(out, "\n") {
		line = strings.TrimSuffix(line, "\r")
		if line == "" || line == "./" || line == "../" {
			continue
		}

		entries = append(entries, line)
	}

	return entries, nil
}

// clearKeyView opens read-only views of clear-key BitLocker partitions. Tests replace its functions.
type clearKeyView struct {
	// base is the directory for the view mount points.
	base string

	// run runs a command with a timeout.
	run func(ctx context.Context, name string, args ...string) error

	// A stopped probe must be distinguishable from a file that has not appeared yet.
	exists func(ctx context.Context, path string) (bool, error)

	sleep func(context.Context, time.Duration) error
}

// Probe in a separate process because an unresponsive FUSE daemon can block a local stat.
func windowsPathExists(ctx context.Context, path string) (bool, error) {
	_, err := internalUtil.RunProbe(ctx, probeTimeout, "/usr/bin/test", "-e", path)
	stop := stopError(ctx, err)
	return err == nil && stop == nil, stop
}

// liveClearKeyView returns the clearKeyView of the worker.
func liveClearKeyView() clearKeyView {
	return clearKeyView{
		base: "/run",
		run: func(ctx context.Context, name string, args ...string) error {
			_, _, err := runCommand(ctx, windowsDiscoveryTimeout, nil, nil, name, args...)
			return err
		},
		exists: windowsPathExists,
		sleep:  sleepContext,
	}
}

// inspect runs fn on the decrypted file of a read-only view of a clear-key BitLocker partition, then removes the view.
func (v clearKeyView) inspect(ctx context.Context, device string, fn func(file string) error) (err error) {
	if ctx.Err() != nil {
		return ctx.Err()
	}

	dir, err := os.MkdirTemp(v.base, "dislocker-discovery-")
	if err != nil {
		return fmt.Errorf("Failed to create a mount point for a read-only BitLocker view of %q: %w", device, err)
	}

	commands := windowsCommands{
		run: func(ctx context.Context, name string, args ...string) (string, error) {
			return "", v.run(ctx, name, args...)
		},
		sleep: v.sleep,
	}

	m := commands.newMount(winDiscovery, dir)
	defer func() {
		teardownErr := v.teardown(ctx, m)
		if teardownErr != nil {
			err = errors.Join(err, fmt.Errorf("%w of %q: %w", errClearKeyTeardown, device, teardownErr))
		}
	}()

	launchCtx, cancel := context.WithTimeout(ctx, windowsDiscoveryTimeout)
	defer cancel()

	_, err = m.acquire(launchCtx, func(ctx context.Context) (string, error) {
		return m.run(ctx, "dislocker-fuse", "-r", "-V", device, "--clearkey", "--", "-o", "ro,nodev,nosuid", dir)
	})
	if err != nil {
		return fmt.Errorf("Failed to open a read-only BitLocker view of %q: %w", device, err)
	}

	file := filepath.Join(dir, "dislocker-file")
	readyCtx, stop := context.WithTimeout(ctx, windowsClearKeyReadyTimeout)
	defer stop()

	deadline, _ := readyCtx.Deadline()
	for waited := time.Duration(0); waited <= windowsClearKeyReadyTimeout; waited += 100 * time.Millisecond {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		var ready bool
		ready, err = v.exists(readyCtx, file)
		if ctx.Err() != nil || errors.Is(err, context.Canceled) {
			return stopError(ctx, err)
		}

		// A check that timed out means "not ready yet"; only a stop of the operation ends discovery.
		if err != nil && !errors.Is(err, context.DeadlineExceeded) {
			return err
		}

		if readyCtx.Err() != nil || !time.Now().Before(deadline) {
			break
		}

		if err == nil && ready {
			return fn(file)
		}

		if waited == windowsClearKeyReadyTimeout {
			break
		}

		err = v.sleep(readyCtx, min(100*time.Millisecond, time.Until(deadline)))
		if ctx.Err() != nil {
			return stopError(ctx, err)
		}

		if err != nil {
			break
		}
	}

	// An ordinary failure: discovery opens the view once more, then reports the partition unreadable.
	return fmt.Errorf("Read-only BitLocker view of %q did not become ready within %s", device, windowsClearKeyReadyTimeout)
}

// A cancelled launch can leave a live view, so all ten attempts share a fresh release deadline.
func (v clearKeyView) teardown(ctx context.Context, m *windowsMount) error {
	if !m.armed {
		return os.Remove(m.target)
	}

	return runRelease(ctx, storageTimeout, func(ctx context.Context) error {
		var last error
		for attempt := 0; ; attempt++ {
			mounted, err := m.owned(true)
			if err != nil {
				return errors.Join(last, err)
			}

			if !mounted {
				break
			}

			if attempt == 10 || ctx.Err() != nil || isContextError(last) {
				return errors.Join(last, ctx.Err())
			}

			last = v.run(ctx, "umount", m.target)
			if last == nil {
				break
			}

			err = v.sleep(ctx, 100*time.Millisecond)
			if err != nil {
				last = errors.Join(last, err)
			}
		}

		err := m.waitAbsent(ctx, v.sleep)
		if err != nil {
			return err
		}

		return os.Remove(m.target)
	})
}

// liveWindowsPartitionOps returns the probes of Windows partition discovery in the worker.
func liveWindowsPartitionOps() windowsPartitionOps {
	return windowsPartitionOps{
		oemID:     windowsOEMID,
		list:      listNTFSDirectory,
		bitLocker: WindowsDetectBitLockerStatus,
		clearKey:  liveClearKeyView().inspect,
	}
}

func DetermineWindowsPartitions(ctx context.Context, code string) (mainParent string, base string, recoveryParent string, recovery string, ok bool, err error) {
	partitions, err := internalUtil.ScanPartitions(ctx, "")
	if err != nil {
		return "", "", "", "", false, err
	}

	selection, err := selectWindowsPartitions(ctx, code, partitions, liveWindowsPartitionOps())
	if err != nil {
		return "", "", "", "", false, err
	}

	if len(selection.locked) > 0 {
		slog.Warn("Ignoring BitLocker volumes without a clear key", slog.String("partitions", strings.Join(selection.locked, ", ")))
	}

	switch selection.recoveryNote {
	case "uncertain":
		slog.Warn("Cannot fully inspect the Windows recovery partitions; skipping recovery driver injection", slog.String("partitions", strings.Join(selection.recoveryDetail, ", ")))
	case "several":
		slog.Warn("Found more than one Windows recovery image; skipping recovery driver injection", slog.String("partitions", strings.Join(selection.recoveryDetail, ", ")))
	case "none":
		slog.Warn("No Windows recovery image found on the root disk; skipping recovery driver injection")
	}

	if selection.recovery == "" {
		return "/dev/" + selection.mainParent, "/dev/" + selection.main, "", "", false, nil
	}

	return "/dev/" + selection.mainParent, "/dev/" + selection.main, "/dev/" + selection.recoveryParent, "/dev/" + selection.recovery, true, nil
}

func WindowsDetectBitLockerStatus(ctx context.Context, partition string) (BitLockerState, error) {
	// Regexes to determine the BitLocker status.
	unencryptedRegex := regexp.MustCompile(`\[ERROR\] The signature of the volume \(.+\) doesn't match the BitLocker's ones \(-FVE-FS- or MSWIN4.1\). Abort.`)
	bitLockerEnabledRegex := regexp.MustCompile(`\[INFO\] =====================\[ BitLocker information structure \]=====================`)
	noClearKeyRegex := regexp.MustCompile(`\[INFO\] No clear key found.`)
	clearKeyRegex := regexp.MustCompile(`\[INFO\] =======\[ There's a clear key here \]========`)

	stdout, err := internalUtil.RunProbe(ctx, windowsDiscoveryTimeout, "dislocker-metadata", "-V", partition)
	stop := stopError(ctx, err)
	if stop != nil {
		return BITLOCKERSTATE_UNKNOWN, stop
	}

	// Return the status.
	if unencryptedRegex.Match([]byte(stdout)) {
		return BITLOCKERSTATE_UNENCRYPTED, nil
	}

	if bitLockerEnabledRegex.Match([]byte(stdout)) {
		if noClearKeyRegex.Match([]byte(stdout)) {
			return BITLOCKERSTATE_ENCRYPTED, nil
		}

		if clearKeyRegex.Match([]byte(stdout)) {
			return BITLOCKERSTATE_CLEARKEY, nil
		}
	}

	if err != nil {
		return BITLOCKERSTATE_UNKNOWN, err
	}

	return BITLOCKERSTATE_UNKNOWN, fmt.Errorf("Failed to determine BitLocker status for %s", partition)
}

func WindowsOpenBitLockerPartition(ctx context.Context, partition string, encryptionKey string) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}

	err := os.MkdirAll(bitLockerMountPath, 0o755)
	if err != nil {
		return fmt.Errorf("Failed to create mount target %q: %w", bitLockerMountPath, err)
	}

	return launchBitLocker(ctx, partition, encryptionKey)
}

func launchBitLocker(ctx context.Context, partition, encryptionKey string) error {
	key := "--clearkey"
	if encryptionKey != "" {
		key = "--recovery-password=" + encryptionKey
	}

	_, _, err := runCommand(ctx, mountTimeout, nil, nil, "dislocker-fuse", "-V", partition, key, "--", "-o", "nodev,nosuid", bitLockerMountPath)
	return err
}

// waitWindowsMounts waits until the mounted Windows file systems show their content. A preview (dryRun) polls slowly,
// from its first check: the preview clone is dm-clone with no hydration, so nothing on it populates (#10).
func waitWindowsMounts(ctx context.Context, dryRun bool, mounted func(context.Context) (bool, error), sleep func(context.Context, time.Duration) error) (err error) {
	if ctx.Err() != nil {
		return ctx.Err()
	}

	maxTries := 100
	interval := 100 * time.Millisecond
	if dryRun {
		// A preview polls slower than the conversion: up to 12 checks, 5 s apart.
		maxTries = 10
		interval = 5 * time.Second
	}

	span := stagelog.Begin(ctx, stagelog.MountWait, slog.Bool("dry_run", dryRun))
	defer func() { span.End(err) }()

	tries := 0
	if dryRun {
		defer func() {
			slog.Info("Windows mount wait ended", slog.Int("tries", tries), slog.Bool("ready", err == nil))
		}()
	}

	for ; ; tries++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		var ready bool
		ready, err = mounted(ctx)
		if ctx.Err() != nil || errors.Is(err, context.Canceled) {
			return stopError(ctx, err)
		}

		// Only the probe's own deadline can expire while the mount is still becoming ready.
		if err != nil && !errors.Is(err, context.DeadlineExceeded) {
			return err
		}

		if err == nil && ready {
			return nil
		}

		if tries > maxTries {
			if err != nil {
				// The checks only timed out: the mount never became ready, which is a mount failure, not a stop.
				return fmt.Errorf("Windows partitions failed to mount properly; can't inject drivers (last readiness check: %v)", err)
			}

			return fmt.Errorf("Windows partitions failed to mount properly; can't inject drivers")
		}

		slog.Warn("Windows partition failed to mount properly, retrying", slog.Int("retries", tries))
		err = sleep(ctx, interval)
		if err != nil {
			return err
		}
	}
}

// WindowsInjectDrivers prepares the imported Windows disks with drivers and agent settings.
func WindowsInjectDrivers(ctx context.Context, distroVersion string, osArchitecture, isoFile string, agent *migrationAPI.IncusAgentConfig, scope PostImportScope) (err error) {
	dryRun, err := scope.check()
	if err != nil {
		return err
	}

	slog.Info("Preparing to inject Windows drivers into VM")
	ctx, cancel := context.WithTimeout(ctx, windowsInjectTimeout)
	defer cancel()

	// Clear any existing logs from a previousr run.
	err = os.RemoveAll(filepath.Join("/tmp", logDir))
	if err != nil {
		return err
	}

	err = os.MkdirAll(filepath.Join("/tmp", logDir), 0o755)
	if err != nil {
		return err
	}

	versionCode, err := osinfo.MapWindowsVersionToAbbrev(distroVersion)
	if err != nil {
		return err
	}

	err = cleanupClones(ctx)
	if err != nil {
		return fmt.Errorf("Failed to attempt cleanup of stale clone state: %w", err)
	}

	defer finishCloneCleanup(ctx, &err)

	// Before the teardown, check that nothing writable reached an imported disk during the preview.
	defer scope.finish(&err)

	mainParent, mainPartition, recoveryParent, recoveryPartition, recoveryExists, err := DetermineWindowsPartitions(ctx, versionCode)
	if err != nil {
		return err
	}

	plan := map[string]mountInfo{mainPartition: {
		Parent:  mainParent,
		Path:    mainPartition,
		Type:    PARTITION_TYPE_PLAIN,
		Options: []string{},
		Root:    true,
	}}

	if dryRun {
		var mappings map[string]map[string]string
		mappings, err = setupDiskClone(ctx, plan)
		if err != nil {
			return err
		}

		mainClone := mappings[""][mainParent]
		if mainClone == "" {
			return fmt.Errorf("No clone of Windows main disk %q", mainParent)
		}

		mainPartition, err = windowsClonePartition(ctx, mainPartition, mainClone)
		if err != nil {
			return fmt.Errorf("Unexpected main partition location: %w", err)
		}

		if recoveryExists {
			recoveryClone := mappings[""][recoveryParent]
			if recoveryClone == "" {
				return fmt.Errorf("No clone of Windows recovery disk %q", recoveryParent)
			}

			recoveryPartition, err = windowsClonePartition(ctx, recoveryPartition, recoveryClone)
			if err != nil {
				return fmt.Errorf("Unexpected recovery partition location: %w", err)
			}
		}
	}

	hwAddrs, err := readWindowsHWAddrs(ctx, "/dev/incus/sock")
	if err != nil {
		return err
	}

	return liveWindowsMountOps().withMounts(ctx, isoFile, mainPartition, recoveryPartition, func() error {
		return injectMountedWindows(ctx, versionCode, osArchitecture, agent, hwAddrs, dryRun, recoveryExists)
	})
}

type windowsMountOps struct {
	windowsCommands
	mkdir  func(string, os.FileMode) error
	status func(context.Context, string) (BitLockerState, error)
	open   func(context.Context, string, string) error
}

func liveWindowsMountOps() windowsMountOps {
	return windowsMountOps{
		windowsCommands: liveWindowsCommands(),
		mkdir:           os.MkdirAll,
		status:          WindowsDetectBitLockerStatus,
		open:            launchBitLocker,
	}
}

func (ops windowsMountOps) prepare(ctx context.Context, kind windowsMountKind, target string) (*windowsMount, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}

	err := requireUnmounted(target)
	if err != nil {
		return nil, fmt.Errorf("Windows %s mount %q attempt 1: %w: %w", kind, target, errWindowsMountPolicy, err)
	}

	err = ops.mkdir(target, 0o755)
	if err != nil {
		return nil, fmt.Errorf("Failed to create mount target %q: %w", target, err)
	}

	return ops.newMount(kind, target), nil
}

func (ops windowsMountOps) withMounts(ctx context.Context, isoFile string, mainPartition string, recoveryPartition string, inject func() error) (err error) {
	iso, err := ops.prepare(ctx, winISO, driversMountPath)
	if err != nil {
		return err
	}

	defer finishWindowsMount(ctx, &err, iso)

	_, err = iso.acquire(ctx, func(ctx context.Context) (string, error) {
		return ops.run(ctx, "mount", "-o", "loop,ro,nodev,nosuid", isoFile, iso.target)
	})
	if err != nil {
		return err
	}

	return ops.withVolumes(ctx, mainPartition, recoveryPartition, inject)
}

func (ops windowsMountOps) withVolumes(ctx context.Context, mainPartition, recoveryPartition string, inject func() error) (err error) {
	state, err := ops.status(ctx, mainPartition)
	if err != nil || ctx.Err() != nil {
		return errors.Join(err, ctx.Err())
	}

	kind := winMain
	switch state {
	case BITLOCKERSTATE_UNENCRYPTED:
	case BITLOCKERSTATE_CLEARKEY:
		var backing *windowsMount
		backing, err = ops.prepare(ctx, winBacking, bitLockerMountPath)
		if err != nil {
			return err
		}

		defer finishWindowsMount(ctx, &err, backing)

		_, err = backing.acquire(ctx, func(ctx context.Context) (string, error) {
			return "", ops.open(ctx, mainPartition, "")
		})
		if err != nil {
			return err
		}

		kind = winDecrypted
		mainPartition = filepath.Join(backing.target, "dislocker-file")
	default:
		return fmt.Errorf("BitLocker without a clear key detected; bailing out for now")
	}

	main, err := ops.prepare(ctx, kind, windowsMainMountPath)
	if err != nil {
		return err
	}

	defer finishWindowsMount(ctx, &err, main)

	err = mountWindowsNTFS(ctx, main, mainPartition)
	if err != nil {
		return err
	}

	if recoveryPartition != "" {
		var recovery *windowsMount
		recovery, err = ops.prepare(ctx, winRecovery, windowsRecoveryMountPath)
		if err != nil {
			return err
		}

		defer finishWindowsMount(ctx, &err, recovery)

		err = mountWindowsNTFS(ctx, recovery, recoveryPartition)
		if err != nil {
			return err
		}
	}

	if ctx.Err() != nil {
		return ctx.Err()
	}

	return inject()
}

func injectMountedWindows(ctx context.Context, versionCode string, osArchitecture string, agent *migrationAPI.IncusAgentConfig, hwAddrs []string, dryRun bool, recoveryExists bool) error {
	mounted := func(ctx context.Context) (bool, error) {
		ready, err := windowsPathExists(ctx, filepath.Join(windowsMainMountPath, internalUtil.WindowsDirectory(versionCode)))
		if err != nil || !ready || !recoveryExists {
			return ready, err
		}

		return windowsPathExists(ctx, filepath.Join(windowsRecoveryMountPath, "Recovery"))
	}

	err := waitWindowsMounts(ctx, dryRun, mounted, sleepContext)
	if err != nil {
		return err
	}

	// Finally get around to injecting the drivers.
	targets, err := injectDriversHelper(ctx, versionCode, osArchitecture, recoveryExists)
	if err != nil {
		return err
	}

	err = protectWindowsDriverArtifacts(windowsMainMountPath, targets)
	if err != nil {
		return err
	}

	if versionCode != "2k3" {
		err = configureWindowsAgent(windowsMainMountPath, agent)
		if err != nil {
			return err
		}

		// Disable VM tools.
		err = disableVMwareTools(ctx, windowsMainMountPath, injectScript)
		if err != nil {
			return err
		}

		// Run CPU hotplug workarounds.
		err = injectScript(ctx, "hivex-cpu-hotplug-compat.sh", filepath.Join("/tmp", "hivex-cpu-hotplug-compat.sh"), true)
		if err != nil {
			return err
		}

		// Add the first-boot script.
		err = injectScript(ctx, "first-boot.ps1", filepath.Join(windowsMainMountPath, "migration-manager-first-boot.ps1"), false)
		if err != nil {
			return err
		}

		// Inject the service for the first-boot script.
		err = injectScript(ctx, "hivex-first-boot.sh", filepath.Join("/tmp", "hivex-first-boot.sh"), true)
		if err != nil {
			return err
		}

		mountIDs, err := GetWindowsMounts(ctx, windowsMainMountPath)
		if err != nil {
			return err
		}

		err = prepareWindowsDisks(ctx, windowsMainMountPath, mountIDs)
		if err != nil {
			return err
		}
	}

	// Remove stale NIC inputs even on versions without first boot.
	err = prepareWindowsNICs(ctx, windowsMainMountPath, versionCode, hwAddrs)
	if err != nil {
		return err
	}

	if !dryRun {
		srcDir := filepath.Join("/tmp", logDir)
		tgtDir := filepath.Join(windowsMainMountPath, "AppData", logDir)
		err = internalUtil.DirCopy(srcDir, tgtDir)
		if err != nil {
			return err
		}
	}

	// ntfs-3g gave every file and folder written above Everyone full control: allow only SYSTEM and Administrators
	// before the first boot.
	err = protectWindowsArtifacts(windowsMainMountPath)
	if err != nil {
		return fmt.Errorf("Failed to protect the migration files in the guest: %w", err)
	}

	slog.Info("Successfully injected drivers!")
	return nil
}

// The shared rooted writer can resolve an in-guest link itself. Refuse it before writing.
func configureWindowsAgent(path string, agent *migrationAPI.IncusAgentConfig) error {
	if agent == nil || agent.Features == nil {
		return nil
	}

	root, err := os.OpenRoot(path)
	if err != nil {
		return err
	}

	defer func() { _ = root.Close() }()

	name := filepath.Join("Program Files", "Incus-Agent", "incus-agent.yml")
	present, err := ntfsPresent(root, name)
	if err != nil {
		return err
	}

	if present {
		info, err := root.Lstat(name)
		if err != nil {
			return err
		}

		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("Refusing linked Windows agent configuration %q", name)
		}
	}

	return configureIncusAgent(path, name, agent)
}

// windowsClonePartition returns the partition of the dry-run clone that matches an imported partition.
func windowsClonePartition(ctx context.Context, partition string, clone string) (string, error) {
	part, err := getMatchingPartition(ctx, partition, clone)
	if err != nil {
		return "", err
	}

	err = verifyCloneBacked(ctx, part)
	if err != nil {
		return "", err
	}

	return part, nil
}

func injectDriversHelper(ctx context.Context, windowsVersion string, windowsArchitecture string, recoveryExists bool) ([]ntfsTarget, error) {
	cacheDir := "/tmp/inject-drivers"
	err := os.MkdirAll(cacheDir, 0o700)
	if err != nil {
		return nil, err
	}

	logrus := logger.SlogBackedLogrus()

	repackUtil := windows.NewRepackUtil(cacheDir, ctx, logrus)

	logrusWriter := logrus.Writer()
	defer func() { _ = logrusWriter.Close() }()
	repackUtil.SetOutput(logrusWriter, logrusWriter)

	var reWim string
	var reWimInfo windows.WimInfo
	if recoveryExists {
		reWim, err = shared.FindFirstMatch(windowsRecoveryMountPath, "Recovery/WindowsRE", "winre.wim")
		if err != nil {
			return nil, fmt.Errorf("Unable to find winre.wim: %w", err)
		}

		reWimInfo, err = repackUtil.GetWimInfo(reWim)
		if err != nil {
			return nil, fmt.Errorf("Failed to get RE wim info: %w", err)
		}

		windowsArchitecture = windows.DetectWindowsArchitecture(reWimInfo.Architecture(1))
		if windowsVersion == "" {
			windowsVersion = windows.DetectWindowsVersion(reWimInfo.Name(1))
		}
	} else {
		windowsArchitecture = windows.DetectWindowsArchitecture(windowsArchitecture)
		windowsVersion = windows.DetectWindowsVersion(windowsVersion)
	}

	if windowsVersion == "" {
		return nil, fmt.Errorf("Failed to detect Windows version")
	}

	if windowsArchitecture == "" {
		return nil, fmt.Errorf("Failed to detect Windows architecture")
	}

	repackUtil.SetWindowsVersionArchitecture(windowsVersion, windowsArchitecture)

	targets, err := deriveWindowsDriverManifest(windowsMainMountPath, driversMountPath, windowsVersion, windowsArchitecture)
	if err != nil {
		return nil, err
	}

	// Inject drivers into the RE wim image.
	if recoveryExists {
		span := stagelog.Begin(ctx, stagelog.WinREInject)
		err = checkRecoverySpace(&repackUtil, reWim, reWimInfo)
		if err != nil {
			span.End(err)
			return nil, err
		}

		ops := wimOps{windowsCommands: liveWindowsCommands(), inject: repackUtil.InjectDrivers}
		err = injectProtectedWIM(ctx, ops, reWim, reWimInfo, cacheDir, driversMountPath, windowsVersion, windowsArchitecture)
		span.End(err)
		if err != nil {
			return nil, fmt.Errorf("Failed to modify wim %q: %w", reWim, err)
		}
	}

	// Inject drivers into the Windows install.
	span := stagelog.Begin(ctx, stagelog.DriverInject)
	targets, err = prepareWindowsDriverDestinations(
		windowsMainMountPath, driversMountPath,
		windowsVersion, windowsArchitecture, targets,
	)
	if err != nil {
		span.End(err)
		return nil, fmt.Errorf("Failed to prepare Windows driver destinations: %w", err)
	}

	err = repackUtil.InjectDrivers(windowsMainMountPath, driversMountPath)
	span.End(err)
	if err != nil {
		return nil, fmt.Errorf("Failed to inject drivers: %w", err)
	}

	return targets, nil
}

// checkRecoverySpace returns an error if the recovery partition can't hold the drivers injected into the RE wim image.
func checkRecoverySpace(repackUtil *windows.RepackUtil, reWim string, reWimInfo windows.WimInfo) error {
	needed, err := repackUtil.EstimateWimInjectionSize(reWim, reWimInfo, driversMountPath, 0)
	if err != nil {
		return fmt.Errorf("Failed to estimate space needed to modify wim %q: %w", reWim, err)
	}

	var stat unix.Statfs_t
	err = unix.Statfs(windowsRecoveryMountPath, &stat)
	if err != nil {
		return fmt.Errorf("Failed to get recovery partition usage: %w", err)
	}

	capacity := int64(stat.Blocks) * stat.Bsize
	used := int64(stat.Blocks-stat.Bfree) * stat.Bsize

	slog.Info("Estimating required WIM size", slog.String("needed", units.GetByteSizeStringIEC(needed, 1)), slog.String("free", units.GetByteSizeStringIEC(capacity-used, 1)), slog.String("total", units.GetByteSizeStringIEC(capacity, 1)))

	if used+needed > capacity {
		return fmt.Errorf("Unable to inject drivers into recovery partition: %s needed, %s free", units.GetByteSizeStringIEC(needed, 1), units.GetByteSizeStringIEC(capacity-used, 1))
	}

	return nil
}

func parseWindowsMountID(b string) (string, error) {
	bytes, err := hex.DecodeString(strings.ReplaceAll(b, ",", ""))
	if err != nil {
		return "", err
	}

	switch len(bytes) {
	case 24:
		var guidBytes [16]byte
		copy(guidBytes[:], bytes[8:])
		return "{" + guid.FromWindowsArray(guidBytes).String() + "}", nil
	case 12:
		return fmt.Sprintf("%d", binary.LittleEndian.Uint32(bytes[:4])), nil
	default:
		return "", fmt.Errorf("Unknown byte sequence %q", b)
	}
}

func GetWindowsMounts(ctx context.Context, rootPath string) (string, error) {
	records, _, err := runCommand(ctx, hiveExportTimeout, nil, nil, "hivexregedit", "--export", "--prefix", "HKLM/SYSTEM", filepath.Join(rootPath, "Windows/System32/config/SYSTEM"), "MountedDevices")
	if err != nil {
		return "", fmt.Errorf("Failed to read mounted devices from registry: %w", err)
	}

	seen := map[string]bool{}
	sc := bufio.NewScanner(strings.NewReader(records))
	var b strings.Builder
	for sc.Scan() {
		line := sc.Text()
		if strings.HasPrefix(line, `"\\DosDevices\\`) {
			parts := strings.Split(line, ":")
			if len(parts) != 3 {
				continue
			}

			id, err := parseWindowsMountID(parts[2])
			if err != nil {
				// The path may not have been assigned to any disk we can parse, so just log and continue.
				slog.Warn("Could not parse Windows drive location", slog.String("letter", parts[0]), slog.Any("error", err))
				continue
			}

			if !seen[id] {
				_, err := b.WriteString(id + "\n")
				if err != nil {
					return "", err
				}

				seen[id] = true
			}
		}
	}

	return b.String(), nil
}
