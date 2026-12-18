package worker

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
)

// guestMountFixture is a guest root and a directory outside it, under one temporary parent.
type guestMountFixture struct {
	guest   string
	outside string
}

func newGuestMountFixture(t *testing.T) guestMountFixture {
	t.Helper()

	parent := t.TempDir()
	f := guestMountFixture{guest: filepath.Join(parent, "guest"), outside: filepath.Join(parent, "outside")}
	require.NoError(t, os.Mkdir(f.guest, 0o755))
	require.NoError(t, os.MkdirAll(filepath.Join(f.outside, "lib"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(f.outside, "sentinel"), []byte("keep"), 0o644))

	return f
}

// snapshot lists every path below dir with the content of each regular file.
func (f guestMountFixture) snapshot(t *testing.T) []string {
	t.Helper()

	var entries []string
	err := filepath.WalkDir(f.outside, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}

		entry := path
		if d.Type().IsRegular() {
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}

			entry += "=" + string(data)
		}

		entries = append(entries, entry)
		return nil
	})
	require.NoError(t, err)
	sort.Strings(entries)

	return entries
}

func TestGuestMountDir(t *testing.T) {
	tests := []struct {
		name    string
		setup   func(f guestMountFixture) error
		target  string
		want    string
		wantErr string
	}{
		{
			name:   "Existing directory",
			setup:  func(f guestMountFixture) error { return os.Mkdir(filepath.Join(f.guest, "dev"), 0o755) },
			target: "/dev",
			want:   "dev",
		},
		{
			name: "Existing nested directory",
			setup: func(f guestMountFixture) error {
				return errors.Join(
					os.MkdirAll(filepath.Join(f.guest, "var", "lib"), 0o755),
				)
			},
			target: "/var/lib",
			want:   "var/lib",
		},
		{name: "Missing nested directories", setup: func(f guestMountFixture) error { return nil }, target: "/var/lib/data", want: "var/lib/data"},
		{
			name:   "Partly existing parents",
			setup:  func(f guestMountFixture) error { return os.Mkdir(filepath.Join(f.guest, "var"), 0o755) },
			target: "/var/lib/data",
			want:   "var/lib/data",
		},
		{
			name:    "Leaf link outside",
			setup:   func(f guestMountFixture) error { return os.Symlink(f.outside, filepath.Join(f.guest, "dev")) },
			target:  "/dev",
			wantErr: `Refusing guest mount target "/dev": component "/dev" is a symlink`,
		},
		{
			name: "Leaf link inside the guest",
			setup: func(f guestMountFixture) error {
				return errors.Join(
					os.Mkdir(filepath.Join(f.guest, "real"), 0o755),
					os.Symlink("real", filepath.Join(f.guest, "dev")),
				)
			},
			target:  "/dev",
			wantErr: `Refusing guest mount target "/dev": component "/dev" is a symlink`,
		},
		{
			name:    "Dangling leaf link",
			setup:   func(f guestMountFixture) error { return os.Symlink("missing", filepath.Join(f.guest, "dev")) },
			target:  "/dev",
			wantErr: `Refusing guest mount target "/dev": component "/dev" is a symlink`,
		},
		{
			name:    "Intermediate link outside",
			setup:   func(f guestMountFixture) error { return os.Symlink(f.outside, filepath.Join(f.guest, "var")) },
			target:  "/var/lib",
			wantErr: `Refusing guest mount target "/var/lib": component "/var" is a symlink`,
		},
		{
			name: "Nested link",
			setup: func(f guestMountFixture) error {
				return errors.Join(
					os.Mkdir(filepath.Join(f.guest, "var"), 0o755),
					os.Symlink(f.outside, filepath.Join(f.guest, "var", "lib")),
				)
			},
			target:  "/var/lib/data",
			wantErr: `Refusing guest mount target "/var/lib/data": component "/var/lib" is a symlink`,
		},
		{
			name:    "No creation through a link",
			setup:   func(f guestMountFixture) error { return os.Symlink(f.outside, filepath.Join(f.guest, "var")) },
			target:  "/var/new/deep",
			wantErr: `Refusing guest mount target "/var/new/deep": component "/var" is a symlink`,
		},
		{
			name:    "File as leaf",
			setup:   func(f guestMountFixture) error { return os.WriteFile(filepath.Join(f.guest, "dev"), nil, 0o644) },
			target:  "/dev",
			wantErr: `Refusing guest mount target "/dev": component "/dev" is not a directory`,
		},
		{
			name:    "File as parent",
			setup:   func(f guestMountFixture) error { return os.WriteFile(filepath.Join(f.guest, "var"), nil, 0o644) },
			target:  "/var/lib",
			wantErr: `Refusing guest mount target "/var/lib": component "/var" is not a directory`,
		},
		{name: "Empty", setup: func(f guestMountFixture) error { return nil }, target: "", wantErr: `Invalid guest mount target ""`},
		{name: "Relative", setup: func(f guestMountFixture) error { return nil }, target: "var", wantErr: `Invalid guest mount target "var"`},
		{name: "Root", setup: func(f guestMountFixture) error { return nil }, target: "/", wantErr: `Invalid guest mount target "/"`},
		{name: "Trailing slash", setup: func(f guestMountFixture) error { return nil }, target: "/var/", wantErr: `Invalid guest mount target "/var/"`},
		{name: "Dot dot", setup: func(f guestMountFixture) error { return nil }, target: "/var/../etc", wantErr: `Invalid guest mount target "/var/../etc"`},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newGuestMountFixture(t)
			require.NoError(t, tc.setup(f))
			before := f.snapshot(t)

			got, err := guestMountDir(f.guest, tc.target)
			require.Equal(t, before, f.snapshot(t))
			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
				require.Empty(t, got)
				_, err := os.Lstat(filepath.Join(f.outside, "new"))
				require.ErrorIs(t, err, fs.ErrNotExist)
				return
			}

			require.NoError(t, err)
			require.Equal(t, filepath.Join(f.guest, tc.want), got)
			info, err := os.Lstat(got)
			require.NoError(t, err)
			require.True(t, info.IsDir())
		})
	}
}

func TestResolvConfMountTarget(t *testing.T) {
	tests := []struct {
		name     string
		setup    func(f guestMountFixture) error
		wantBind bool
		wantErr  string
		wantLink string
		wantIs   error
	}{
		{
			name:    "Linked etc",
			setup:   func(f guestMountFixture) error { return os.Symlink(f.outside, filepath.Join(f.guest, "etc")) },
			wantErr: `Failed to prepare guest mount target "/etc/resolv.conf": Refusing guest mount target "/etc": component "/etc" is a symlink`,
		},
		{
			name:    "File as etc",
			setup:   func(f guestMountFixture) error { return os.WriteFile(filepath.Join(f.guest, "etc"), nil, 0o644) },
			wantErr: `Failed to prepare guest mount target "/etc/resolv.conf": Refusing guest mount target "/etc": component "/etc" is not a directory`,
		},
		{name: "Missing etc", setup: func(f guestMountFixture) error { return nil }},
		{name: "Missing leaf", setup: func(f guestMountFixture) error { return os.Mkdir(filepath.Join(f.guest, "etc"), 0o755) }},
		{
			name: "Regular file",
			setup: func(f guestMountFixture) error {
				return errors.Join(
					os.Mkdir(filepath.Join(f.guest, "etc"), 0o755),
					os.WriteFile(filepath.Join(f.guest, "etc", "resolv.conf"), []byte("nameserver 192.0.2.1\n"), 0o644),
				)
			},
		},
		{
			name: "Directory",
			setup: func(f guestMountFixture) error {
				return errors.Join(
					os.MkdirAll(filepath.Join(f.guest, "etc", "resolv.conf"), 0o755),
				)
			},
		},
		{
			name: "FIFO",
			setup: func(f guestMountFixture) error {
				return errors.Join(
					os.MkdirAll(filepath.Join(f.guest, "etc"), 0o755),
					syscall.Mkfifo(filepath.Join(f.guest, "etc", "resolv.conf"), 0o600),
				)
			},
		},
		{
			name: "Resolving relative link",
			setup: func(f guestMountFixture) error {
				return errors.Join(
					os.MkdirAll(filepath.Join(f.guest, "etc"), 0o755),
					os.WriteFile(filepath.Join(f.guest, "real.conf"), nil, 0o644),
					os.Symlink("../real.conf", filepath.Join(f.guest, "etc", "resolv.conf")),
				)
			},
			wantLink: "../real.conf",
		},
		{
			name: "Resolving absolute link",
			setup: func(f guestMountFixture) error {
				return errors.Join(
					os.MkdirAll(filepath.Join(f.guest, "etc"), 0o755),
					os.Symlink(filepath.Join(f.outside, "sentinel"), filepath.Join(f.guest, "etc", "resolv.conf")),
				)
			},
			wantLink: "outside/sentinel",
		},
		{
			name: "Dangling relative link",
			setup: func(f guestMountFixture) error {
				return errors.Join(
					os.MkdirAll(filepath.Join(f.guest, "etc"), 0o755),
					os.Symlink("../run/systemd/resolve/stub-resolv.conf", filepath.Join(f.guest, "etc", "resolv.conf")),
				)
			},
			wantBind: true,
			wantLink: "../run/systemd/resolve/stub-resolv.conf",
		},
		{
			name: "Dangling absolute link",
			setup: func(f guestMountFixture) error {
				return errors.Join(
					os.MkdirAll(filepath.Join(f.guest, "etc"), 0o755),
					os.Symlink(filepath.Join(f.outside, "missing"), filepath.Join(f.guest, "etc", "resolv.conf")),
				)
			},
			wantBind: true,
			wantLink: "outside/missing",
		},
		{
			name: "Link loop",
			setup: func(f guestMountFixture) error {
				return errors.Join(
					os.MkdirAll(filepath.Join(f.guest, "etc"), 0o755),
					os.Symlink("resolv.conf", filepath.Join(f.guest, "etc", "resolv.conf")),
				)
			},
			wantErr:  `Failed to resolve guest mount target "/etc/resolv.conf"`,
			wantIs:   syscall.ELOOP,
			wantLink: "resolv.conf",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newGuestMountFixture(t)
			require.NoError(t, tc.setup(f))
			leaf := filepath.Join(f.guest, "etc", "resolv.conf")
			beforeLeaf, beforeErr := os.Lstat(leaf)
			before := f.snapshot(t)

			target, bind, err := resolvConfMountTarget(f.guest)
			require.Equal(t, before, f.snapshot(t))
			if tc.wantLink != "" {
				want := tc.wantLink
				rel, ok := strings.CutPrefix(want, "outside/")
				if ok {
					want = filepath.Join(f.outside, rel)
				}

				link, readErr := os.Readlink(leaf)
				require.NoError(t, readErr)
				require.Equal(t, want, link)
			}

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				if tc.wantIs != nil {
					require.ErrorIs(t, err, tc.wantIs)
				}

				require.Empty(t, target)
				require.False(t, bind)
				return
			}

			require.NoError(t, err)
			require.Equal(t, tc.wantBind, bind)
			if bind {
				require.Equal(t, leaf, target)
			} else {
				require.Empty(t, target)
			}

			// The leaf is never created, replaced or followed.
			afterLeaf, afterErr := os.Lstat(leaf)
			if beforeErr != nil {
				require.ErrorIs(t, afterErr, fs.ErrNotExist)
			} else {
				require.NoError(t, afterErr)
				require.Equal(t, beforeLeaf.Mode(), afterLeaf.Mode())
			}
		})
	}
}

func TestMountVerifiedGuest(t *testing.T) {
	const stub = `#!/bin/sh
name=${0##*/}
{
  printf '%s' "$name"
  for arg in "$@"; do
    printf '|%s' "$arg"
  done
  printf '\n'
} >> "$CALLS"

if [ -n "${NTFS_STDERR:-}" ]; then
  case "$name" in
    mount)
      id=37
      if [ ! -e "$CALLS.once" ]; then
        : > "$CALLS.once"
        echo "$NTFS_STDERR" >&2
        id=36
      fi
      printf '%s 1 8:1 / %s ro - ntfs /dev/sdb3 ro\n' "$id" "$POINT" >> "$TABLE" ;;
    umount) printf '%s\n' "$BASE" > "$TABLE" ;;
    ntfsfix) [ "$(while read -r line; do echo "$line"; done < "$TABLE")" = "$BASE" ] || exit 1 ;;
  esac
fi
`

	tests := []struct {
		name    string
		device  string
		options []string
		ntfs    bool
		want    []string
	}{
		{
			name:    "Bind",
			device:  "/dev/",
			options: []string{"-o", "bind"},
			want:    []string{"mount|--no-canonicalize|-o|bind|/dev/|TARGET"},
		},
		{
			name:   "No options",
			device: "/dev/sdb2",
			want:   []string{"mount|--no-canonicalize|/dev/sdb2|TARGET"},
		},
		{
			name:    "NTFS repair",
			device:  "/dev/sdb3",
			options: []string{"-o", "ro"},
			ntfs:    true,
			want: []string{
				"mount|--no-canonicalize|-o|ro|/dev/sdb3|TARGET",
				"umount|TARGET",
				"ntfsfix|/dev/sdb3",
				"mount|--no-canonicalize|-o|ro|/dev/sdb3|TARGET",
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			bin := t.TempDir()
			for _, name := range []string{"mount", "umount", "ntfsfix"} {
				require.NoError(t, os.WriteFile(filepath.Join(bin, name), []byte(stub), 0o700))
			}

			calls := filepath.Join(t.TempDir(), "calls")
			t.Setenv("PATH", bin)
			t.Setenv("CALLS", calls)
			if tc.ntfs {
				t.Setenv("NTFS_STDERR", "Falling back to read-only mount because the NTFS partition is in an unsafe state.")
			}

			// The target does not exist: the verified path goes to mount unchanged, and nothing creates it.
			target := filepath.Join(t.TempDir(), "absent")

			// Spare capacity holds markers: the mount arguments must never be built inside the caller's slice.
			spare := []string{"s1", "s2", "s3", "s4"}
			options := append(append(make([]string, 0, len(tc.options)+len(spare)), tc.options...), spare...)[:len(tc.options)]

			if tc.ntfs {
				useWindowsTable(t)
				t.Setenv("TABLE", mountInfoPath)
				t.Setenv("POINT", strings.ReplaceAll(target, " ", `\040`))
				t.Setenv("BASE", strings.TrimSpace(testMountRoot))
			}

			err := mountVerifiedGuest(t.Context(), tc.device, target, options)
			require.NoError(t, err)
			if tc.ntfs {
				records, err := mountTableRecords(mountInfoPath, target)
				require.NoError(t, err)
				require.Len(t, records, 1)
				require.Equal(t, "37", records[0].ID)
			}

			require.Equal(t, spare, options[len(tc.options):cap(options)])
			_, err = os.Lstat(target)
			require.ErrorIs(t, err, fs.ErrNotExist)

			data, err := os.ReadFile(calls)
			require.NoError(t, err)
			want := strings.ReplaceAll(strings.Join(tc.want, "\n")+"\n", "TARGET", target)
			require.Equal(t, want, string(data))
		})
	}

	t.Run("Dangling link target", func(t *testing.T) {
		bin := t.TempDir()
		for _, name := range []string{"mount", "umount", "ntfsfix"} {
			require.NoError(t, os.WriteFile(filepath.Join(bin, name), []byte(stub), 0o700))
		}

		calls := filepath.Join(t.TempDir(), "calls")
		t.Setenv("PATH", bin)
		t.Setenv("CALLS", calls)

		link := filepath.Join(t.TempDir(), "resolv.conf")
		require.NoError(t, os.Symlink("../run/systemd/resolve/stub-resolv.conf", link))

		err := mountVerifiedGuest(t.Context(), "/etc/resolv.conf", link, []string{"-o", "bind"})
		require.NoError(t, err)
		got, err := os.Readlink(link)
		require.NoError(t, err)
		require.Equal(t, "../run/systemd/resolve/stub-resolv.conf", got)

		data, err := os.ReadFile(calls)
		require.NoError(t, err)
		require.Equal(t, "mount|--no-canonicalize|-o|bind|/etc/resolv.conf|"+link+"\n", string(data))
	})
}
