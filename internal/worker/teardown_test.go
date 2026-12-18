package worker

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	internalUtil "github.com/FuturFusion/migration-manager/internal/util"
)

func TestFinishRelease(t *testing.T) {
	type key struct{}
	ctx, cancel := context.WithCancel(context.WithValue(t.Context(), key{}, "worker"))
	cancel()

	primary := errors.New("primary")
	first := errors.New("first")
	last := errors.New("last")
	result := primary
	finishRelease(ctx, &result, "one", time.Millisecond, func(ctx context.Context) error {
		require.Equal(t, "worker", ctx.Value(key{}))
		_, ok := ctx.Deadline()
		require.True(t, ok)
		<-ctx.Done()
		return errors.Join(first, ctx.Err())
	})

	finishRelease(ctx, &result, "two", time.Minute, func(ctx context.Context) error {
		require.NoError(t, ctx.Err())
		deadline, ok := ctx.Deadline()
		require.True(t, ok)
		require.Positive(t, time.Until(deadline))
		return last
	})

	for _, cause := range []error{primary, first, context.DeadlineExceeded, last} {
		require.ErrorIs(t, result, cause)
	}
}

func TestReleaseOrder(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("PATH", dir)
	t.Setenv("LOG", filepath.Join(dir, "log"))
	const script = `#!/bin/sh
printf '%s %s\n' "${0##*/}" "$*" >> "$LOG"
[ "${0##*/}" = umount ]
`
	for _, name := range []string{"umount", "dmsetup", "losetup"} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(script), 0o700))
	}

	saved := mountInfoPath
	t.Cleanup(func() { mountInfoPath = saved })
	mountInfoPath = filepath.Join(dir, "mountinfo")
	const root = "1 1 8:1 / / rw - ext4 /dev/sda rw\n"
	require.NoError(t, os.WriteFile(mountInfoPath, []byte(root), 0o600))
	o := discoveryOverlay{target: "/view", mapper: "snapshot", cowLoop: "cow", roLoop: "origin"}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	ok, err := o.mount(ctx, func(context.Context) error {
		require.NoError(t, os.WriteFile(mountInfoPath, []byte(root+"2 1 8:2 / /view ro - ext4 /dev/sdb ro\n"), 0o600))
		cancel()
		return nil
	})
	require.False(t, ok)
	require.ErrorIs(t, err, context.Canceled)
	err = errors.Join(err, o.close(ctx))
	for _, resource := range []string{"snapshot", "cow", "origin"} {
		require.ErrorContains(t, err, "Failed to release "+resource)
	}

	log, err := os.ReadFile(os.Getenv("LOG"))
	require.NoError(t, err)
	require.Equal(t, "umount /view\ndmsetup remove --retry snapshot\nlosetup -d cow\nlosetup -d origin\n", string(log))

	_, err = o.mount(t.Context(), func(context.Context) error {
		t.Fatal("Acquired an existing mount")
		return nil
	})
	require.ErrorContains(t, err, "/view")
	require.False(t, o.mounted)
}

func TestDoUnmount(t *testing.T) {
	busy := errors.New("busy")
	unreadable := errors.New("unreadable")
	for _, tc := range []struct {
		name     string
		absent   int
		bad      int
		success  int
		stop     bool
		runErr   error
		attempts int
		sleeps   int
		checks   int
		want     error
	}{
		{name: "absent", absent: 1, checks: 1},
		{name: "gone", absent: 2, attempts: 1, checks: 2},
		{name: "last", absent: 13, attempts: 12, sleeps: 11, checks: 13},
		{name: "retry", success: 2, attempts: 2, sleeps: 1, checks: 2},
		{name: "busy", attempts: 12, sleeps: 11, checks: 13, want: busy},
		{name: "initial read", bad: 1, checks: 1, want: unreadable},
		{name: "recheck", bad: 2, attempts: 1, checks: 2, want: unreadable},
		{name: "deadline", stop: true, attempts: 1, sleeps: 1, checks: 2, want: context.DeadlineExceeded},
		// The command's own limit ended while the release limit lives: no second attempt.
		{name: "command deadline", runErr: context.DeadlineExceeded, attempts: 1, checks: 2, want: context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var attempts, sleeps, checks int
			err := doUnmount(t.Context(), "/target", unmountOps{
				mounted: func(path string) (bool, error) {
					require.Equal(t, "/target", path)
					checks++
					if checks == tc.bad {
						return false, unreadable
					}

					return checks != tc.absent, nil
				},
				run: func(ctx context.Context, path string) error {
					require.Equal(t, t.Context(), ctx)
					require.Equal(t, "/target", path)
					attempts++
					if tc.runErr != nil {
						return tc.runErr
					}

					if attempts == tc.success {
						return nil
					}

					return busy
				},
				sleep: func(ctx context.Context, d time.Duration) error {
					require.Equal(t, t.Context(), ctx)
					require.Equal(t, 100*time.Millisecond, d)
					sleeps++
					if tc.stop {
						return context.DeadlineExceeded
					}

					return nil
				},
			})
			require.ErrorIs(t, err, tc.want)
			if tc.want != nil && attempts > 0 && tc.runErr == nil {
				require.ErrorIs(t, err, busy)
				require.ErrorContains(t, err, "/target")
			}

			require.Equal(t, tc.attempts, attempts)
			require.Equal(t, tc.sleeps, sleeps)
			require.Equal(t, tc.checks, checks)
		})
	}
}

func TestMountTableMalformed(t *testing.T) {
	table := filepath.Join(t.TempDir(), "mountinfo")
	for _, data := range []string{
		"",
		"short\n",
		"1 1 8:1 / / rw\n",
		"1 1 8:1 / / rw - ext4 dev rw\nbad\n",
		"1 1 8:1 / / rw a b c d\n",
		"1 1 8:1 / /other rw - ext4 dev rw\nbad\n",
		"1 1 8:1 / /x  rw - ext4 dev rw\n",
	} {
		require.NoError(t, os.WriteFile(table, []byte(data), 0o600))
		_, err := mountTableHas(table, "/other")
		require.Error(t, err)
	}
}

func TestMountTableNonPathRoot(t *testing.T) {
	// An nsfs mount (a bind-mounted network namespace) has "net:[<inode>]" as its root field, not a path; the table
	// must still parse, or every mount check fails while such a mount exists.
	table := filepath.Join(t.TempDir(), "mountinfo")
	content := "216 67 0:25 /netns /run/netns rw,nosuid,nodev,noexec,relatime shared:219 - tmpfs tmpfs rw\n" +
		"217 216 0:4 net:[4026533014] /run/netns/probe rw shared:220 - nsfs nsfs rw\n"
	require.NoError(t, os.WriteFile(table, []byte(content), 0o600))

	mounted, err := mountTableHas(table, "/run/netns/probe")
	require.NoError(t, err)
	require.True(t, mounted)

	mounted, err = mountTableHas(table, "/run/mount/target")
	require.NoError(t, err)
	require.False(t, mounted)
}

// identityResolve makes resolveDevice return every path unchanged for the test.
func identityResolve(t *testing.T) {
	t.Helper()
	old := resolveDevice
	resolveDevice = func(path string) (string, error) { return path, nil }
	t.Cleanup(func() { resolveDevice = old })
}

func TestVGReleaseFailure(t *testing.T) {
	newFakeSys(t).disk("sda", "0", "sda1")
	identityResolve(t)
	dir := t.TempDir()
	t.Setenv("PATH", dir)
	for name, body := range map[string]string{
		"lvs":   `echo '{"report":[{"lv":[{"vg_name":"vg","lv_name":"lv"}]}]}'`,
		"pvs":   `echo '{"report":[{"pv":[{"vg_name":"vg","pv_name":"/dev/sda1"}]}]}'`,
		"lsblk": `echo '{"blockdevices":[{"serial":"incus_root","path":"/dev/sda","children":[{"name":"sda1","pkname":"sda","partn":1,"path":"/dev/sda1"}]}]}'`,
		// The named activation works; the named deactivation fails. Every call is recorded.
		"vgchange": `echo "$*" >> "${0%/*}/vgchange.log"; [ "$*" = "-a y vg" ] || exit 17`,
	} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte("#!/bin/sh\n"+body+"\n"), 0o700))
	}

	match := func(context.Context, string, []string) (bool, error) { return true, nil }
	scope := PostImportScope{Mode: PostImportWritesOriginals, Disks: []string{"/dev/sda"}}
	_, root, _, _, err := determineRootPartition(t.Context(), match, scope, false)
	require.Equal(t, "/dev/sda1", root)
	require.ErrorContains(t, err, "volume groups")
	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit)
	require.Equal(t, 17, exit.ExitCode())

	calls, err := os.ReadFile(filepath.Join(dir, "vgchange.log"))
	require.NoError(t, err)
	require.Equal(t, "-a y vg\n-a n vg\n", string(calls))
}

func TestDiscoveryCancellation(t *testing.T) {
	for _, code := range []string{"2", "8", "32"} {
		exit := exec.CommandContext(t.Context(), "/bin/sh", "-c", "exit "+code).Run()
		require.Error(t, exit)
		classify := func(ctx context.Context, err error) (bool, error) {
			if code == "32" {
				return classifyDiscoveryMount(ctx, err)
			}

			return classifyBlkid(ctx, "", "", err)
		}

		ok, err := classify(t.Context(), exit)
		require.NoError(t, err)
		require.False(t, ok)
		for _, cause := range []error{context.DeadlineExceeded, context.Canceled} {
			_, err = classify(t.Context(), errors.Join(exit, cause))
			require.ErrorIs(t, err, exit)
			require.ErrorIs(t, err, cause)
		}

		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, err = classify(ctx, exit)
		require.ErrorIs(t, err, context.Canceled)
		require.ErrorIs(t, err, exit)
		_, err = classifyBlkid(ctx, "raid", "", nil)
		require.ErrorIs(t, err, context.Canceled)
	}

	err := lsblkWaitToPopulate(t.Context(), "part", "disk", 0)
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestSelectRootCancellation(t *testing.T) {
	var lvs LVSOutput
	require.NoError(t, json.Unmarshal([]byte(`{"report":[{}]}`), &lvs))
	disks := internalUtil.LSBLKOutput{BlockDevices: []internalUtil.LSBLKFields{{
		Serial: "incus_root",
		Children: []internalUtil.LSBLKFields{
			{Name: "sda1", PKName: "sda", PartN: 1, FSType: "btrfs"},
			{Name: "sda2", PKName: "sda", PartN: 2},
		},
	}}}

	for _, cause := range []error{context.Canceled, context.DeadlineExceeded, nil} {
		ctx, cancel := context.WithCancel(t.Context())
		calls := 0
		_, err := selectRoot(ctx, disks, lvs, LVSOutput{}, true, rootProbes{
			subvol: func(context.Context, string) (string, error) {
				if cause == nil {
					cancel()
				}

				return "", errors.Join(errNoBTRFSRoot, cause)
			},
			match: func(context.Context, string, []string) (bool, error) {
				calls++
				return false, nil
			},
		})
		cancel()
		if cause == nil {
			require.ErrorIs(t, err, context.Canceled)
		} else {
			require.ErrorIs(t, err, cause)
		}

		require.Zero(t, calls)
	}
}

func TestNTFSRepairCancellation(t *testing.T) {
	const dirty = "Falling back to read-only mount because the NTFS partition"
	repair := errors.New("repair")
	for _, tc := range []struct {
		stop string
		want string
		err  error
	}{
		{"mount", "mount", context.Canceled},
		{"deadline", "mount", context.DeadlineExceeded},
		{"umount", "mount umount", context.Canceled},
		{"ntfsfix", "mount umount ntfsfix", context.Canceled},
		{"failure", "mount umount ntfsfix", repair},
		{"", "mount umount ntfsfix mount", nil},
	} {
		write := useWindowsTable(t)
		mounted := false
		ctx, cancel := context.WithCancel(t.Context())
		var calls []string
		ops := mountOps{
			run: func(_ context.Context, name string, _ ...string) (string, error) {
				calls = append(calls, name)
				require.False(t, mounted)
				if name == "mount" {
					mounted = true
					if len(calls) == 1 {
						write(winRecord("2", "/target", "ro,nodev,nosuid"))
					} else {
						write(winRecord("3", "/target", "rw,nodev,nosuid"))
					}
				}

				if name == tc.stop {
					cancel()
				}

				if tc.stop == "deadline" || (name == "ntfsfix" && tc.stop == "failure") {
					return dirty, tc.err
				}

				return dirty, nil
			},
			unmount: func(context.Context, string) error {
				require.True(t, mounted)
				mounted = false
				write()
				calls = append(calls, "umount")
				if tc.stop == "umount" {
					cancel()
				}

				return nil
			},
		}

		err := ops.mount(ctx, "disk", "/target", nil, true)
		cancel()
		require.ErrorIs(t, err, tc.err)
		present, err := isMountPoint("/target")
		require.NoError(t, err)
		require.Equal(t, mounted, present)
		require.Equal(t, tc.want, strings.Join(calls, " "))
	}
}

func TestFortigateReplacementBoundary(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	calls := 0
	run := func(name string, args ...string) (string, error) {
		calls++
		require.Equal(t, "/bin/sh", name)
		require.Equal(t, []string{"replace"}, args)
		cancel()
		return "", nil
	}

	require.NoError(t, runFortigateReplacement(ctx, []string{"replace"}, run))
	require.ErrorIs(t, runFortigateReplacement(ctx, []string{"replace"}, run), context.Canceled)
	require.Equal(t, 1, calls)
}

func TestAgentReleaseTrap(t *testing.T) {
	script, err := embeddedScripts.ReadFile("scripts/install-incus-agent.sh")
	require.NoError(t, err)
	_, section, ok := strings.Cut(string(script), "# Install incus-agent into the target system.")
	require.True(t, ok)
	section, _, ok = strings.Cut(section, "# SELinux handling.")
	require.True(t, ok)
	section = strings.ReplaceAll(section, "/mnt/config/", `"$DIR/"`)
	section = strings.ReplaceAll(section, "cd /root", "cd /")

	const fixture = `set -ex
mount() {
  echo mount >> "$LOG"
  return "$MOUNT"
}

umount() {
  echo "umount $PWD" >> "$LOG"
  return "$RELEASE"
}

`
	for _, tc := range []struct {
		mount   string
		install string
		release string
		exit    int
	}{
		{"0", "exit 0", "0", 0},
		{"9", "exit 0", "0", 9},
		{"0", "exit 17", "1", 17},
		{"0", `kill -TERM "$PPID"`, "0", 143},
		{"0", "exit 0", "1", 1},
	} {
		dir := t.TempDir()
		log := filepath.Join(t.TempDir(), "calls")
		require.NoError(t, os.WriteFile(filepath.Join(dir, "install.sh"), []byte("#!/bin/sh\n"+tc.install+"\n"), 0o700))
		env := []string{"PATH=/usr/bin:/bin", "DIR=" + dir, "LOG=" + log, "MOUNT=" + tc.mount, "RELEASE=" + tc.release}
		_, _, err = runCommand(t.Context(), 5*time.Second, env, nil, "/bin/sh", "-c", fixture+section)
		if tc.exit == 0 {
			require.NoError(t, err)
		} else {
			var exit *exec.ExitError
			require.ErrorAs(t, err, &exit)
			require.Equal(t, tc.exit, exit.ExitCode())
		}

		data, err := os.ReadFile(log)
		require.NoError(t, err)
		require.Equal(t, "mount\numount /\n", string(data))
	}
}

func TestDiscoveryOverlayInterruptedMount(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("PATH", dir)
	log := filepath.Join(dir, "log")
	t.Setenv("LOG", log)
	const stub = `#!/bin/sh
echo "$1" >> "$LOG"
`
	require.NoError(t, os.WriteFile(filepath.Join(dir, "umount"), []byte(stub), 0o700))

	saved := mountInfoPath
	t.Cleanup(func() { mountInfoPath = saved })
	mountInfoPath = filepath.Join(dir, "mountinfo")
	target := filepath.Join(dir, "target")
	root := "1 1 8:1 / / rw - ext4 /dev/sda rw\n"
	require.NoError(t, os.WriteFile(mountInfoPath, []byte(root), 0o600))

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	o := &discoveryOverlay{target: target}
	// The kernel installs the mount, then the command reports the stop.
	ok, err := o.mount(ctx, func(context.Context) error {
		require.NoError(t, os.WriteFile(mountInfoPath, []byte(root+"2 1 8:2 / "+target+" rw - ext4 /dev/sdb rw\n"), 0o600))
		cancel()
		return context.Canceled
	})
	require.False(t, ok)
	require.ErrorIs(t, err, context.Canceled)

	require.NoError(t, o.close(ctx))
	got, err := os.ReadFile(log)
	require.NoError(t, err)
	require.Equal(t, target+"\n", string(got))
}

func TestDiscoveryRecheck(t *testing.T) {
	first := `{"blockdevices":[{"serial":"incus_root","path":"/dev/sda","children":[{"name":"sda1","pkname":"sda","partn":1,"path":"/dev/sda1"}]}]}`
	for _, tt := range []struct {
		name    string
		refresh string
		wantErr string
	}{
		{
			name:    "boot disk changed",
			refresh: `{"blockdevices":[{"serial":"incus_root","path":"/dev/sdb"},{"serial":"other","path":"/dev/sda","children":[{"name":"sda1","pkname":"sda","partn":1,"path":"/dev/sda1"}]}]}`,
			wantErr: `The boot disk "/dev/sdb" is not an imported disk`,
		},
		{
			name:    "selected root not admitted",
			refresh: `{"blockdevices":[{"serial":"incus_root","path":"/dev/sda","children":[{"name":"sda9","pkname":"sda","partn":9,"path":"/dev/sda9"},{"name":"sda1","pkname":"sda","partn":1,"path":"/dev/sda1"}]}]}`,
			wantErr: `Refusing to mount "/dev/sda9" (/dev/sda9): it is not on an imported disk`,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			newFakeSys(t).disk("sda", "0", "sda1")
			identityResolve(t)
			dir := t.TempDir()
			t.Setenv("PATH", dir)
			for name, body := range map[string]string{
				"lvs": `echo '{"report":[{"lv":[{"vg_name":"vg","lv_name":"lv"}]}]}'`,
				"pvs": `echo '{"report":[{"pv":[{"vg_name":"vg","pv_name":"/dev/sda1"}]}]}'`,
				// The scan before the activation sees the admitted boot disk; the scan after it sees another tree.
				"lsblk":    `if [ -e "${0%/*}/scanned" ]; then echo '` + tt.refresh + `'; else : > "${0%/*}/scanned"; echo '` + first + `'; fi`,
				"vgchange": `echo "$*" >> "${0%/*}/vgchange.log"`,
			} {
				require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte("#!/bin/sh\n"+body+"\n"), 0o700))
			}

			match := func(context.Context, string, []string) (bool, error) { return true, nil }
			scope := PostImportScope{Mode: PostImportWritesOriginals, Disks: []string{"/dev/sda"}}
			_, _, _, _, err := determineRootPartition(t.Context(), match, scope, false)
			require.ErrorContains(t, err, tt.wantErr)

			// The activated volume group is released by name after the refusal.
			calls, err := os.ReadFile(filepath.Join(dir, "vgchange.log"))
			require.NoError(t, err)
			require.Equal(t, "-a y vg\n-a n vg\n", string(calls))
		})
	}
}
