package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"
)

var errWindowsMountPolicy = errors.New("Windows mount policy not in effect")

type windowsMountKind string

const (
	winISO       windowsMountKind = "iso"
	winMain      windowsMountKind = "main"
	winDecrypted windowsMountKind = "decrypted"
	winRecovery  windowsMountKind = "recovery"
	winBacking   windowsMountKind = "dislocker"
	winDiscovery windowsMountKind = "discovery"
	winWIM       windowsMountKind = "winre"
)

type windowsCommands struct {
	run   func(context.Context, string, ...string) (string, error)
	sleep func(context.Context, time.Duration) error
}

func liveWindowsCommands() windowsCommands {
	return windowsCommands{run: liveMountOps().run, sleep: sleepContext}
}

type windowsMount struct {
	windowsCommands
	kind    windowsMountKind
	target  string
	device  string
	attempt int
	index   int
	before  []mountRecord
	id      string
	armed   bool
}

func (ops windowsCommands) newMount(kind windowsMountKind, target string) *windowsMount {
	return &windowsMount{windowsCommands: ops, kind: kind, target: target, attempt: 1}
}

func (m *windowsMount) logger() *slog.Logger {
	log := slog.With(slog.String("kind", string(m.kind)), slog.String("target", m.target), slog.Int("attempt", m.attempt))
	if m.index != 0 {
		log = log.With(slog.Int("index", m.index))
	}

	return log
}

func (m *windowsMount) begin() error {
	before, err := mountTable(mountInfoPath)
	if err != nil {
		return fmt.Errorf("%w: %w", errWindowsMountPolicy, err)
	}

	if len(recordsAt(before, m.target)) != 0 {
		return fmt.Errorf("%w: target already mounted", errWindowsMountPolicy)
	}

	m.before, m.id, m.armed = before, "", true
	m.logger().Info("Acquiring Windows mount", slog.Int("records", 0))
	return nil
}

func (m *windowsMount) check(record mountRecord, readOnly bool, flags ...string) error {
	mode, forbidden := "rw", "ro"
	if readOnly {
		mode, forbidden = forbidden, mode
	}

	if slices.Contains(record.Options, forbidden) {
		return fmt.Errorf("%w on %q: unexpected %s", errWindowsMountPolicy, m.target, forbidden)
	}

	return checkEffectiveFlags(m.target, record, errWindowsMountPolicy, append([]string{mode}, flags...)...)
}

func (m *windowsMount) verify() (mountRecord, error) {
	record, err := checkMountResult(m.target, m.before, nil, errWindowsMountPolicy)
	if err != nil {
		return mountRecord{}, err
	}

	if record.ID != m.id {
		return mountRecord{}, fmt.Errorf("%w on %q: mount ID changed from %s to %s", errWindowsMountPolicy, m.target, m.id, record.ID)
	}

	return record, m.check(record, m.kind == winDiscovery, "nodev", "nosuid", "nosymfollow")
}

func (m *windowsMount) remount(ctx context.Context) error {
	options := []string{"remount", "bind"}
	if m.kind == winDiscovery {
		options = append(options, "ro")
	}

	_, err := m.run(ctx, "mount", append(guestMountOptions(options, "nosymfollow"), m.target)...)
	if err != nil {
		return fmt.Errorf("%w: protection remount failed: %w", errWindowsMountPolicy, err)
	}

	return nil
}

// A true result authorizes only immediate release and repair, never content access.
func (m *windowsMount) acquire(ctx context.Context, launch func(context.Context) (string, error)) (repair bool, err error) {
	defer func() {
		if err != nil || ctx.Err() != nil {
			repair = false
			err = fmt.Errorf("Windows %s mount %q attempt %d: %w", m.kind, m.target, m.attempt, errors.Join(err, ctx.Err()))
		}
	}()

	if ctx.Err() != nil {
		return false, ctx.Err()
	}

	err = m.begin()
	if err != nil {
		return false, err
	}

	stderr, commandErr := launch(ctx)
	record, err := checkMountResult(m.target, m.before, commandErr, errWindowsMountPolicy)
	m.id = record.ID

	// A failed command keeps the release armed: its mount can take effect after the command reported the failure.
	// The release then reaches only one mount that is new against the snapshot taken before the command.
	if m.kind == winDiscovery && commandErr != nil && !errors.Is(err, errWindowsMountPolicy) {
		m.logger().Info("Windows discovery launch failed", slog.Int("records", 0))
	}

	if err != nil {
		return false, err
	}

	log := m.logger().With(slog.String("mount_id", m.id), slog.Int("records", 1))
	log.Info("Acquired Windows mount", slog.String("flags", strings.Join(record.Options, ",")))
	ntfs := m.kind == winMain || m.kind == winDecrypted || m.kind == winRecovery
	repair = ntfs && strings.Contains(stderr, ntfsFallback)
	flags := guestMountFlags
	if m.kind == winWIM {
		flags = nil
	}

	err = m.check(record, m.kind == winISO || m.kind == winDiscovery || repair, flags...)
	if err != nil || ctx.Err() != nil {
		return false, err
	}

	if repair {
		if m.attempt == 2 {
			return false, fmt.Errorf("%w: NTFS volume %q is still read-only after ntfsfix", errWindowsMountPolicy, m.device)
		}

		log.Info("Verified Windows repair fallback", slog.String("flags", strings.Join(record.Options, ",")))
		return true, nil
	}

	if m.kind != winISO {
		err = m.remount(ctx)
		if err != nil {
			return false, err
		}

		record, err = m.verify()
		if err != nil || ctx.Err() != nil {
			return false, err
		}
	}

	log.Info("Verified Windows mount", slog.String("flags", strings.Join(record.Options, ",")))
	return false, nil
}

func mountWindowsNTFS(ctx context.Context, m *windowsMount, device string) error {
	m.device = device
	var extra []string
	if m.kind == winDecrypted {
		extra = []string{"loop"}
	}

	options := append([]string{"-t", "ntfs-3g"}, guestMountOptions(extra)...)
	ops := mountOps{run: m.run}
	return ops.mountAttempts(ctx, device, m.target, options, func(number int, args []string) (bool, error) {
		m.attempt = number
		return m.acquire(ctx, func(ctx context.Context) (string, error) {
			return m.run(ctx, "mount", args...)
		})
	}, func(ctx context.Context, _ string) error {
		return m.release(ctx)
	})
}

// If the post-launch read failed, cleanup can still identify a single new mount against B.
func (m *windowsMount) owned(recoverID bool) (bool, error) {
	records, err := mountTableRecords(mountInfoPath, m.target)
	if err != nil {
		return false, fmt.Errorf("%w on %q: %w", errWindowsMountPolicy, m.target, err)
	}

	if len(records) == 0 {
		return false, nil
	}

	if len(records) != 1 {
		return false, fmt.Errorf("%w on %q: %d mounts during release", errWindowsMountPolicy, m.target, len(records))
	}

	id := records[0].ID
	if recoverID && m.id == "" && !slices.ContainsFunc(m.before, func(r mountRecord) bool { return r.ID == id }) {
		m.id = id
	}

	if id != m.id {
		return false, fmt.Errorf("%w on %q: refusing to release mount %s, expected %q", errWindowsMountPolicy, m.target, id, m.id)
	}

	return true, nil
}

// Successful FUSE release can precede removal from mountinfo. Poll only the table.
func (m *windowsMount) waitAbsent(ctx context.Context, sleep func(context.Context, time.Duration) error) error {
	for {
		present, err := m.owned(false)
		if err != nil {
			return err
		}

		if !present {
			m.armed = false
			m.logger().Info("Released Windows mount", slog.String("mount_id", m.id), slog.Int("records", 0))
			return nil
		}

		err = sleep(ctx, 100*time.Millisecond)
		if err != nil || ctx.Err() != nil {
			return fmt.Errorf("%w on %q: mount %s still present: %w", errWindowsMountPolicy, m.target, m.id, errors.Join(err, ctx.Err()))
		}
	}
}

func (m *windowsMount) release(ctx context.Context) error {
	if !m.armed {
		return nil
	}

	// A failed intermediate release consumes its budget too. Never retry it from the outer defer.
	m.armed = false
	err := runRelease(ctx, storageTimeout, func(ctx context.Context) error {
		err := doUnmount(ctx, m.target, unmountOps{
			mounted: func(string) (bool, error) { return m.owned(true) },
			run: func(ctx context.Context, path string) error {
				// doUnmount may have slept since its previous inspection.
				present, err := m.owned(false)
				if err != nil || !present {
					return err
				}

				_, err = m.run(ctx, "umount", path)
				return err
			},
			sleep: m.sleep,
		})
		if err != nil {
			return err
		}

		return m.waitAbsent(ctx, m.sleep)
	})
	if err != nil {
		return fmt.Errorf("Failed to release Windows mount %q attempt %d: %w", m.target, m.attempt, err)
	}

	return nil
}

func finishWindowsMount(ctx context.Context, result *error, m *windowsMount) {
	err := m.release(ctx)
	if err != nil {
		*result = errors.Join(*result, err)
	}
}
