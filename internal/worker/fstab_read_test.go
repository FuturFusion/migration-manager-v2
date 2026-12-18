package worker

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestReadGuestFstab(t *testing.T) {
	line := "UUID=b /boot ext4 defaults\n"
	for _, tt := range []struct {
		name    string
		setup   func(t *testing.T, root string)
		want    string
		wantErr string
	}{
		{name: "no etc", setup: func(*testing.T, string) {}},
		{name: "no fstab", setup: func(t *testing.T, root string) {
			t.Helper()
			require.NoError(t, os.Mkdir(filepath.Join(root, "etc"), 0o755))
		}},
		{name: "regular file", want: line, setup: func(t *testing.T, root string) {
			t.Helper()
			require.NoError(t, os.Mkdir(filepath.Join(root, "etc"), 0o755))
			require.NoError(t, os.WriteFile(filepath.Join(root, "etc", "fstab"), []byte(line), 0o644))
		}},
		{name: "relative link inside the root", want: line, setup: func(t *testing.T, root string) {
			t.Helper()
			require.NoError(t, os.Mkdir(filepath.Join(root, "etc"), 0o755))
			require.NoError(t, os.WriteFile(filepath.Join(root, "etc", "fstab.real"), []byte(line), 0o644))
			require.NoError(t, os.Symlink("fstab.real", filepath.Join(root, "etc", "fstab")))
		}},
		{name: "dangling link", wantErr: "Failed to open the guest /etc/fstab", setup: func(t *testing.T, root string) {
			t.Helper()
			require.NoError(t, os.Mkdir(filepath.Join(root, "etc"), 0o755))
			require.NoError(t, os.Symlink("missing", filepath.Join(root, "etc", "fstab")))
		}},
		{name: "link out of the root", wantErr: "Failed to open the guest /etc/fstab", setup: func(t *testing.T, root string) {
			t.Helper()
			outside := filepath.Join(t.TempDir(), "fstab")
			require.NoError(t, os.WriteFile(outside, []byte(line), 0o644))
			require.NoError(t, os.Mkdir(filepath.Join(root, "etc"), 0o755))
			require.NoError(t, os.Symlink(outside, filepath.Join(root, "etc", "fstab")))
		}},
		{name: "fifo", wantErr: "not a regular file", setup: func(t *testing.T, root string) {
			t.Helper()
			require.NoError(t, os.Mkdir(filepath.Join(root, "etc"), 0o755))
			require.NoError(t, syscall.Mkfifo(filepath.Join(root, "etc", "fstab"), 0o644))
		}},
		{name: "directory", wantErr: "not a regular file", setup: func(t *testing.T, root string) {
			t.Helper()
			require.NoError(t, os.MkdirAll(filepath.Join(root, "etc", "fstab"), 0o755))
		}},
		{name: "exactly the limit", want: strings.Repeat("#", maxFstabBytes), setup: func(t *testing.T, root string) {
			t.Helper()
			require.NoError(t, os.Mkdir(filepath.Join(root, "etc"), 0o755))
			require.NoError(t, os.WriteFile(filepath.Join(root, "etc", "fstab"), []byte(strings.Repeat("#", maxFstabBytes)), 0o644))
		}},
		{name: "over the limit", wantErr: "larger than 1048576 bytes", setup: func(t *testing.T, root string) {
			t.Helper()
			require.NoError(t, os.Mkdir(filepath.Join(root, "etc"), 0o755))
			require.NoError(t, os.WriteFile(filepath.Join(root, "etc", "fstab"), []byte(strings.Repeat("#", maxFstabBytes+1)), 0o644))
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			root := t.TempDir()
			tt.setup(t, root)
			got, err := readGuestFstab(root)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				require.Nil(t, got)
				return
			}

			require.NoError(t, err)
			if tt.want == "" {
				require.Nil(t, got)
			} else {
				require.Equal(t, tt.want, string(got))
			}
		})
	}
}

func TestMountTableRecordsAndFlags(t *testing.T) {
	saved := mountInfoPath
	t.Cleanup(func() { mountInfoPath = saved })
	mountInfoPath = filepath.Join(t.TempDir(), "mountinfo")
	table := "1 1 8:1 / / rw - ext4 /dev/sda rw\n" +
		"20 1 8:2 / /run/mount/target ro,nosuid,nodev,relatime - ext4 /dev/sdb2 rw\n" +
		"21 20 8:3 / /run/mount/target/var rw,nosuid,relatime - ext4 /dev/sdb3 rw\n" +
		"22 1 8:4 / /run/mount/twice rw,nosuid,nodev - ext4 /dev/sdb4 rw\n" +
		"23 22 8:4 / /run/mount/twice rw,nosuid,nodev - ext4 /dev/sdb4 rw\n"
	require.NoError(t, os.WriteFile(mountInfoPath, []byte(table), 0o600))

	records, err := mountTableRecords(mountInfoPath, "/run/mount/target/")
	require.NoError(t, err)
	require.Equal(t, []mountRecord{{ID: "20", Target: "/run/mount/target", Options: []string{"ro", "nosuid", "nodev", "relatime"}}}, records)

	for _, flag := range []string{"nodev", "nosuid", "nosymfollow"} {
		r := mountRecord{Options: []string{flag + "x", "x" + flag}}
		err = checkEffectiveFlags("/target", r, errWindowsMountPolicy, flag)
		require.ErrorIs(t, err, errWindowsMountPolicy)
		require.NotErrorIs(t, err, errLinuxMountPolicy)
		require.ErrorContains(t, err, "missing "+flag)
	}

	require.NoError(t, requireMountFlags("/run/mount/target", nil, "ro", "nodev", "nosuid"))
	err = requireMountFlags("/run/mount/target/var", nil, "nodev", "nosuid")
	require.ErrorIs(t, err, errLinuxMountPolicy)
	require.ErrorContains(t, err, "missing nodev")
	err = requireMountFlags("/run/mount/twice", nil, "nodev")
	require.ErrorIs(t, err, errLinuxMountPolicy)
	require.ErrorContains(t, err, "2 mounts at the target")
	err = requireMountFlags("/run/mount/none", nil, "nodev")
	require.ErrorContains(t, err, "0 mounts at the target")

	// A mount that was in the table before the mount (at any target) is not the new mount.
	err = requireMountFlags("/run/mount/target", []mountRecord{{ID: "20", Target: "/elsewhere"}}, "nodev")
	require.ErrorIs(t, err, errLinuxMountPolicy)
	require.ErrorContains(t, err, "mount 20 existed before the mount")

	// Flags of the super block (after the separator) do not count.
	require.NoError(t, os.WriteFile(mountInfoPath, []byte("1 1 8:1 / / rw - ext4 /dev/sda rw,nodev,nosuid\n"), 0o600))
	require.ErrorIs(t, requireMountFlags("/", nil, "nodev"), errLinuxMountPolicy)

	require.NoError(t, os.WriteFile(mountInfoPath, []byte("bad\n"), 0o600))
	require.ErrorIs(t, requireMountFlags("/", nil, "nodev"), errLinuxMountPolicy)
}

func TestMountChecked(t *testing.T) {
	saved := mountInfoPath
	t.Cleanup(func() { mountInfoPath = saved })
	mountInfoPath = filepath.Join(t.TempDir(), "mountinfo")
	base := "1 1 8:1 / / rw - ext4 /dev/sda rw" + "\n"
	good := "30 1 8:2 / /run/mount/target ro,nosuid,nodev - ext4 /dev/sdb2 rw" + "\n"
	// A real exit status 32, as mount gives it for a failed mount.
	exit32 := exec.CommandContext(t.Context(), "/bin/sh", "-c", "exit 32").Run()
	for _, tt := range []struct {
		name    string
		before  string
		after   string
		mount   error
		wantErr string
		policy  bool
	}{
		{"new mount with the flags", base, base + good, nil, "", false},
		{"new mount without a flag", base, base + "30 1 8:2 / /run/mount/target ro,nosuid - ext4 /dev/sdb2 rw" + "\n", nil, "missing nodev", true},
		{"mount moved from elsewhere", base + "30 1 8:2 / /old ro,nosuid,nodev - ext4 /dev/sdb2 rw" + "\n", base + good, nil, "existed before the mount", true},
		{"failed command, no mount", base, base, exit32, "exit status 32", false},
		{"failed command, mount left", base, base + good, exit32, "a mount remains after a failed mount command", true},
		{"unreadable table before", "bad" + "\n", base + good, nil, "Malformed mountinfo record 1", true},
		{"failed command, table unreadable after", base, "bad" + "\n", exit32, "the mount state after a failed mount command cannot be verified", true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			require.NoError(t, os.WriteFile(mountInfoPath, []byte(tt.before), 0o600))
			mounted := false
			err := mountChecked("/run/mount/target", []string{"ro", "nodev", "nosuid"}, func() error {
				mounted = true
				require.NoError(t, os.WriteFile(mountInfoPath, []byte(tt.after), 0o600))
				return tt.mount
			})

			if tt.wantErr == "" {
				require.NoError(t, err)
				require.True(t, mounted)
				return
			}

			require.ErrorContains(t, err, tt.wantErr)
			require.NotErrorIs(t, err, errWindowsMountPolicy)
			require.Equal(t, tt.policy, errors.Is(err, errLinuxMountPolicy))
			ok, classErr := classifyDiscoveryMount(t.Context(), err)
			require.False(t, ok)
			if tt.policy {
				require.ErrorIs(t, classErr, errLinuxMountPolicy, "a policy error is never a discovery non-match")
			}
		})
	}
}
