//go:build linux

package nbdkit

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/shared/api"
)

// writeKit creates an installation with lib64 linking to lib, as in the OpenVDDK runtime kit.
func writeKit(t *testing.T, root string, content string) string {
	t.Helper()

	require.NoError(t, os.MkdirAll(filepath.Join(root, "lib"), 0o755))
	lib := filepath.Join(root, "lib", "libvixDiskLib.so.8.0.3")
	require.NoError(t, os.WriteFile(lib, []byte(content), 0o644))
	require.NoError(t, os.Symlink("libvixDiskLib.so.8.0.3", filepath.Join(root, "lib", "libvixDiskLib.so.8")))
	require.NoError(t, os.Symlink("lib", filepath.Join(root, "lib64")))

	return lib
}

// writeVDDK creates a plain installation with the given library names under lib64.
func writeVDDK(t *testing.T, root string, names ...string) {
	t.Helper()

	require.NoError(t, os.MkdirAll(filepath.Join(root, "lib64"), 0o755))
	for _, name := range names {
		require.NoError(t, os.WriteFile(filepath.Join(root, "lib64", name), []byte(name), 0o644))
	}
}

func TestFindLibraryRoot(t *testing.T) {
	tests := []struct {
		name      string
		setup     func(t *testing.T, dir string) string
		assertErr require.ErrorAssertionFunc
	}{
		{
			name: "standard folder name",
			setup: func(t *testing.T, dir string) string {
				root := filepath.Join(dir, "vmware-vix-disklib-distrib")
				writeVDDK(t, root, "libvixDiskLib.so.8")
				return root
			},
			assertErr: require.NoError,
		},
		{
			name: "renamed and nested folder with links",
			setup: func(t *testing.T, dir string) string {
				root := filepath.Join(dir, "a", "b", "c", "openvddk-runtime-0.7.6")
				writeKit(t, root, "kit")
				return root
			},
			assertErr: require.NoError,
		},
		{
			name: "several versions in one installation",
			setup: func(t *testing.T, dir string) string {
				root := filepath.Join(dir, "vddk")
				writeVDDK(t, root, "libvixDiskLib.so.7", "libvixDiskLib.so.6")
				got, err := LibraryCandidates(root)
				require.NoError(t, err)
				require.Equal(t, []string{
					filepath.Join(root, "lib64", "libvixDiskLib.so.7"),
					filepath.Join(root, "lib64", "libvixDiskLib.so.6"),
				}, got)
				return root
			},
			assertErr: require.NoError,
		},
		{
			name: "no installation",
			setup: func(t *testing.T, dir string) string {
				writeVDDK(t, filepath.Join(dir, "vddk"), "libvixDiskLib.so")
				return ""
			},
			assertErr: require.Error,
		},
		{
			name: "two installations",
			setup: func(t *testing.T, dir string) string {
				writeVDDK(t, filepath.Join(dir, "one"), "libvixDiskLib.so.8")
				writeVDDK(t, filepath.Join(dir, "two"), "libvixDiskLib.so.8")
				return ""
			},
			assertErr: require.Error,
		},
		{
			name: "library link outside the installation",
			setup: func(t *testing.T, dir string) string {
				root := filepath.Join(dir, "vddk")
				writeVDDK(t, root, "libvixDiskLib.so.7")
				require.NoError(t, os.WriteFile(filepath.Join(dir, "outside.so"), nil, 0o644))
				require.NoError(t, os.Symlink("../../outside.so", filepath.Join(root, "lib64", "libvixDiskLib.so.8")))
				return ""
			},
			assertErr: require.Error,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			want := tc.setup(t, dir)

			root, err := FindLibraryRoot(dir)
			tc.assertErr(t, err)
			require.Equal(t, want, root)
		})
	}
}

func TestCheckMapped(t *testing.T) {
	root := t.TempDir()
	lib := writeKit(t, root, "kit")
	sum, err := FileSHA256(lib)
	require.NoError(t, err)

	tests := []struct {
		name    string
		library DiskLibrary
		mapped  MappedLibrary
		wantErr bool
	}{
		{name: "openvddk with the pinned digest", library: DiskLibrary{Provider: api.DISKLIBRARY_OPENVDDK, Root: root, ExpectedSHA256: sum}, mapped: MappedLibrary{Path: lib, SHA256: sum}},
		{name: "openvddk with another digest", library: DiskLibrary{Provider: api.DISKLIBRARY_OPENVDDK, Root: root, ExpectedSHA256: sum}, mapped: MappedLibrary{Path: lib, SHA256: "other"}, wantErr: true},
		{name: "vmware library", library: DiskLibrary{Provider: api.DISKLIBRARY_VMWARE, Root: root}, mapped: MappedLibrary{Path: lib, SHA256: sum}},
		{name: "vmware selected but OpenVDDK loaded", library: DiskLibrary{Provider: api.DISKLIBRARY_VMWARE, Root: root}, mapped: MappedLibrary{Path: lib, SHA256: OpenVDDKLibrarySHA256}, wantErr: true},
		{name: "library outside the installation", library: DiskLibrary{Provider: api.DISKLIBRARY_VMWARE, Root: root}, mapped: MappedLibrary{Path: "/usr/lib/libvixDiskLib.so.8", SHA256: sum}, wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.library.CheckMapped(tc.mapped)
			if !tc.wantErr {
				require.NoError(t, err)
				return
			}

			require.True(t, errors.Is(err, ErrLibraryIdentity), "got %v", err)
		})
	}
}

func TestParseMappedLibrary(t *testing.T) {
	const lib = "/usr/lib/openvddk/0.7.6/lib/libvixDiskLib.so.8.0.3"
	const libc = "7f00a0000000-7f00a0028000 r--p 00000000 fd:01 1001 /usr/lib/x86_64-linux-gnu/libc.so.6\n"

	tests := []struct {
		name      string
		maps      string
		want      MappedLibrary
		assertErr require.ErrorAssertionFunc
	}{
		{
			name: "segments of one file",
			maps: libc +
				"7f00b0000000-7f00b0100000 r--p 00000000 fd:01 2002                       " + lib + "\n" +
				"7f00b0100000-7f00b0800000 r-xp 00100000 fd:01 2002                       " + lib + "\n" +
				"7f00b0800000-7f00b0900000 rw-p 00800000 fd:01 2002                       " + lib + "\n" +
				"7ffd00000000-7ffd00021000 rw-p 00000000 00:00 0                          [stack]\n",
			want:      MappedLibrary{Path: lib, Device: 0xfd01, Inode: 2002},
			assertErr: require.NoError,
		},
		{
			name:      "path with spaces",
			maps:      "7f00b0100000-7f00b0800000 r-xp 00100000 fd:01 2002 /tmp/vmware/my sdk/lib64/libvixDiskLib.so.8\n",
			want:      MappedLibrary{Path: "/tmp/vmware/my sdk/lib64/libvixDiskLib.so.8", Device: 0xfd01, Inode: 2002},
			assertErr: require.NoError,
		},
		{
			name: "no library",
			maps: libc,
			assertErr: func(t require.TestingT, err error, _ ...any) {
				require.ErrorIs(t, err, errNoLibrary)
			},
		},
		{
			name: "deleted library segment",
			maps: "7f00b0100000-7f00b0800000 r-xp 00100000 fd:01 2002 " + lib + "\n" +
				"7f00b0800000-7f00b0900000 rw-p 00800000 fd:01 2002 " + lib + " (deleted)\n",
			assertErr: require.Error,
		},
		{
			name: "two libraries",
			maps: "7f00b0100000-7f00b0800000 r-xp 00100000 fd:01 2002 " + lib + "\n" +
				"7f00c0100000-7f00c0800000 r-xp 00100000 fd:01 3003 /tmp/vmware/lib64/libvixDiskLib.so.8\n",
			assertErr: require.Error,
		},
		{
			name:      "no executable mapping",
			maps:      "7f00b0000000-7f00b0100000 r--p 00000000 fd:01 2002 " + lib + "\n",
			assertErr: require.Error,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseMappedLibrary(tc.maps)
			tc.assertErr(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}
