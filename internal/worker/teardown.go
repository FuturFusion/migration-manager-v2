package worker

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"
)

type releaseFunc func(context.Context) error

// Start each budget at release time so an earlier failure cannot consume the next one.
func runRelease(ctx context.Context, timeout time.Duration, release releaseFunc) error {
	releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
	defer cancel()

	return release(releaseCtx)
}

func finishRelease(ctx context.Context, result *error, resource string, timeout time.Duration, release releaseFunc) {
	err := runRelease(ctx, timeout, release)
	if err != nil {
		*result = errors.Join(*result, fmt.Errorf("Failed to release %s: %w", resource, err))
	}
}

// finishVG deactivates exactly the named volume groups that this run activated; no name means no command.
func finishVG(ctx context.Context, result *error, names []string) {
	if len(names) == 0 {
		return
	}

	finishRelease(ctx, result, "volume groups", storageTimeout, func(ctx context.Context) error {
		return DeactivateVG(ctx, names)
	})
}

func finishUnmount(ctx context.Context, result *error, path string) {
	err := DoUnmount(ctx, path)
	if err != nil {
		*result = errors.Join(*result, err)
	}
}

// Refuse existing mounts before registering cleanup so we only unmount our own targets.
func requireUnmounted(path string) error {
	mounted, err := isMountPoint(path)
	if err != nil {
		return fmt.Errorf("Failed to inspect mount target %q: %w", path, err)
	}

	if mounted {
		return fmt.Errorf("Refusing already mounted target %q", path)
	}

	return nil
}

func sleepContext(ctx context.Context, duration time.Duration) error {
	timer := time.NewTimer(duration)
	defer timer.Stop()

	select {
	case <-ctx.Done():
	case <-timer.C:
	}

	return ctx.Err()
}

type unmountOps struct {
	mounted func(string) (bool, error)
	run     func(context.Context, string) error
	sleep   func(context.Context, time.Duration) error
}

// DoUnmount gives all retries for one target a single budget independent of the caller's cancellation.
func DoUnmount(ctx context.Context, path string) error {
	ops := unmountOps{
		mounted: isMountPoint,
		run: func(ctx context.Context, path string) error {
			_, _, err := runCommand(ctx, storageTimeout, nil, nil, "umount", path)
			return err
		},
		sleep: sleepContext,
	}

	return runRelease(ctx, storageTimeout, func(ctx context.Context) error {
		return doUnmount(ctx, path, ops)
	})
}

func doUnmount(ctx context.Context, path string, ops unmountOps) error {
	var last error
	for attempt := 0; ; attempt++ {
		// The mount may have disappeared even if the last command failed or timed out.
		mounted, err := ops.mounted(path)
		if err != nil {
			return fmt.Errorf("Failed to inspect mount %q: %w", path, errors.Join(last, err, ctx.Err()))
		}

		if !mounted {
			return nil
		}

		if attempt == 12 || ctx.Err() != nil || isContextError(last) {
			return fmt.Errorf("Failed to unmount %q: %w", path, errors.Join(last, ctx.Err()))
		}

		if attempt > 0 {
			err = ops.sleep(ctx, 100*time.Millisecond)
			if err != nil || ctx.Err() != nil {
				return fmt.Errorf("Failed to unmount %q: %w", path, errors.Join(last, err, ctx.Err()))
			}
		}

		err = ops.run(ctx, path)
		if errors.Is(err, errWindowsMountPolicy) {
			// The ownership check after the retry sleep refused the command.
			return fmt.Errorf("Failed to inspect mount %q: %w", path, errors.Join(last, err, ctx.Err()))
		}

		last = err
		if last == nil {
			return nil
		}
	}
}

// The root field is a path for most mounts but not for all: an nsfs mount shows "net:[<inode>]".
var (
	mountInfoPath   = "/proc/self/mountinfo"
	mountInfoPrefix = regexp.MustCompile(`^[0-9]+ [0-9]+ [0-9]+:[0-9]+ [^ ]+ /`)
)

// isMountPoint reports whether dir is a mount point. It reads the kernel mount table, so that it sends no request to
// a FUSE daemon that may not answer.
func isMountPoint(dir string) (bool, error) {
	return mountTableHas(mountInfoPath, dir)
}

// mountTableHas reports whether a mountinfo file lists dir as a mount point.
func mountTableHas(mountinfo string, dir string) (bool, error) {
	records, err := mountTableRecords(mountinfo, dir)
	if err != nil {
		return false, err
	}

	return len(records) > 0, nil
}

// mountRecord is one mountinfo record: its mount ID, its mount point and its per-mount options (field 6).
type mountRecord struct {
	ID      string
	Target  string
	Options []string
}

// mountTableRecords returns every mountinfo record of dir, after it checked the whole table (fail closed).
func mountTableRecords(mountinfo string, dir string) ([]mountRecord, error) {
	all, err := mountTable(mountinfo)
	if err != nil {
		return nil, err
	}

	return recordsAt(all, dir), nil
}

func recordsAt(all []mountRecord, dir string) []mountRecord {
	want := filepath.Clean(dir)
	var found []mountRecord
	for _, record := range all {
		if record.Target == want {
			found = append(found, record)
		}
	}

	return found
}

// mountTable returns every record of a mountinfo file; a malformed record or an empty table is an error.
func mountTable(mountinfo string) ([]mountRecord, error) {
	f, err := os.Open(mountinfo)
	if err != nil {
		return nil, err
	}

	defer func() { _ = f.Close() }()

	// The mount point is the fifth field; space, tab, newline and backslash are octal escapes.
	unescape := strings.NewReplacer(`\040`, " ", `\011`, "\t", `\012`, "\n", `\134`, `\`)
	var found []mountRecord
	var records int
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		records++
		line := sc.Text()
		fields := strings.Split(line, " ")
		if len(fields) < 10 || fields[len(fields)-4] != "-" || slices.Contains(fields, "") || !mountInfoPrefix.MatchString(line) {
			return nil, fmt.Errorf("Malformed mountinfo record %d", records)
		}

		found = append(found, mountRecord{ID: fields[0], Target: unescape.Replace(fields[4]), Options: strings.Split(fields[5], ",")})
	}

	err = sc.Err()
	if err != nil {
		return nil, err
	}

	if records == 0 {
		return nil, errors.New("Empty mount table")
	}

	return found, nil
}

// errLinuxMountPolicy marks a guest mount that is missing a mandatory per-mount flag; it is never a discovery
// non-match.
var errLinuxMountPolicy = errors.New("Guest mount policy not in effect")

// mountChecked runs one guest mount on dir, and checks before anything reads the guest content below dir that the
// mount added exactly one new mount there with every flag. A failed command that left a mount behind is a policy
// error too, never a plain mount failure.
func mountChecked(dir string, flags []string, mount func() error) error {
	before, err := mountTable(mountInfoPath)
	if err != nil {
		return fmt.Errorf("%w on %q: %w", errLinuxMountPolicy, dir, err)
	}

	err = mount()
	if err != nil {
		_, err = checkMountResult(dir, before, err, errLinuxMountPolicy)
		return err
	}

	return requireMountFlags(dir, before, flags...)
}

// Return a demonstrably new record even on command failure so cleanup can retain its identity.
func checkMountResult(dir string, before []mountRecord, commandErr, policyErr error) (mountRecord, error) {
	records, err := mountTableRecords(mountInfoPath, dir)
	if commandErr != nil {
		if err != nil {
			return mountRecord{}, errors.Join(commandErr, fmt.Errorf("%w on %q: the mount state after a failed mount command cannot be verified: %w", policyErr, dir, err))
		}

		if len(records) == 0 {
			return mountRecord{}, commandErr
		}

		commandErr = errors.Join(commandErr, fmt.Errorf("%w on %q: a mount remains after a failed mount command", policyErr, dir))
	}

	if err != nil {
		return mountRecord{}, fmt.Errorf("%w on %q: %w", policyErr, dir, err)
	}

	if len(records) != 1 {
		if commandErr != nil {
			return mountRecord{}, commandErr
		}

		return mountRecord{}, fmt.Errorf("%w on %q: %d mounts at the target", policyErr, dir, len(records))
	}

	if slices.ContainsFunc(before, func(r mountRecord) bool { return r.ID == records[0].ID }) {
		if commandErr != nil {
			return mountRecord{}, commandErr
		}

		return mountRecord{}, fmt.Errorf("%w on %q: mount %s existed before the mount", policyErr, dir, records[0].ID)
	}

	return records[0], commandErr
}

func checkEffectiveFlags(dir string, record mountRecord, policyErr error, flags ...string) error {
	var missing []string
	for _, flag := range flags {
		if !slices.Contains(record.Options, flag) {
			missing = append(missing, flag)
		}
	}

	if len(missing) > 0 {
		return fmt.Errorf("%w on %q: missing %s", policyErr, dir, strings.Join(missing, ","))
	}

	return nil
}

// requireMountFlags checks that dir is exactly one mount, not in the table before the mount, whose per-mount options
// hold every flag.
func requireMountFlags(dir string, before []mountRecord, flags ...string) error {
	var records [1]mountRecord
	var err error
	records[0], err = checkMountResult(dir, before, nil, errLinuxMountPolicy)
	if err != nil {
		return err
	}

	err = checkEffectiveFlags(dir, records[0], errLinuxMountPolicy, flags...)
	if err != nil {
		return err
	}

	slog.Info("Verified Linux mount", slog.String("target", dir), slog.String("flags", strings.Join(records[0].Options, ",")))
	return nil
}
