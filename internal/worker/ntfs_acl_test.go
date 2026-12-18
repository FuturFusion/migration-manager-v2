package worker

import (
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

// The descriptors as ntfs-3g 2022.10.3 stored and returned them in the lab (byte-equal, also after a remount).
const (
	labFileSD   = "010004901400000024000000000000003000000001020000000000052000000020020000010100000000000512000000020034000200000000001400ff011f0001010000000000051200000000001800ff011f0001020000000000052000000020020000"
	labFolderSD = "010004901400000024000000000000003000000001020000000000052000000020020000010100000000000512000000020034000200000000031400ff011f0001010000000000051200000000031800ff011f0001020000000000052000000020020000"
)

type testACE struct {
	kind  byte
	flags byte
	mask  uint32
	sid   string
}

// parseTestSD decodes a self-relative security descriptor without the code under test.
func parseTestSD(t *testing.T, sd []byte) (uint16, string, string, []testACE) {
	t.Helper()

	sid := func(off uint32) string {
		require.Less(t, int(off)+8, len(sd))
		count := int(sd[off+1])
		require.LessOrEqual(t, int(off)+8+4*count, len(sd))
		s := fmt.Sprintf("S-%d-%d", sd[off], binary.BigEndian.Uint64(append([]byte{0, 0}, sd[off+2:off+8]...)))
		for i := range count {
			s += "-" + strconv.FormatUint(uint64(binary.LittleEndian.Uint32(sd[int(off)+8+4*i:])), 10)
		}

		return s
	}

	require.GreaterOrEqual(t, len(sd), 20)
	require.Equal(t, byte(1), sd[0])
	control := binary.LittleEndian.Uint16(sd[2:])
	require.Zero(t, binary.LittleEndian.Uint32(sd[12:]), "SACL offset")
	dacl := binary.LittleEndian.Uint32(sd[16:])
	require.Equal(t, byte(2), sd[dacl])
	require.Equal(t, len(sd)-int(dacl), int(binary.LittleEndian.Uint16(sd[dacl+2:])), "DACL size")

	count := int(binary.LittleEndian.Uint16(sd[dacl+4:]))
	aces := make([]testACE, 0, count)
	off := dacl + 8
	for range count {
		size := uint32(binary.LittleEndian.Uint16(sd[off+2:]))
		aces = append(aces, testACE{kind: sd[off], flags: sd[off+1], mask: binary.LittleEndian.Uint32(sd[off+4:]), sid: sid(off + 8)})
		off += size
	}

	require.Equal(t, len(sd), int(off), "ACE sizes")

	return control, sid(binary.LittleEndian.Uint32(sd[4:])), sid(binary.LittleEndian.Uint32(sd[8:])), aces
}

func TestNTFSDescriptor(t *testing.T) {
	for _, tc := range []struct {
		dir   bool
		lab   string
		flags byte
	}{{false, labFileSD, 0x00}, {true, labFolderSD, 0x03}} {
		t.Run(fmt.Sprintf("dir=%v", tc.dir), func(t *testing.T) {
			sd := ntfsDescriptor(tc.dir)
			require.Equal(t, tc.lab, hex.EncodeToString(sd))

			control, owner, group, aces := parseTestSD(t, sd)
			require.Equal(t, uint16(0x9004), control, "self-relative, DACL present, DACL protected")
			require.Equal(t, "S-1-5-32-544", owner)
			require.Equal(t, "S-1-5-18", group)
			require.Equal(t, []testACE{
				{kind: 0, flags: tc.flags, mask: 0x001f01ff, sid: "S-1-5-18"},
				{kind: 0, flags: tc.flags, mask: 0x001f01ff, sid: "S-1-5-32-544"},
			}, aces)
		})
	}
}

// fakeNTFS replaces the ntfs-3g extended attributes: descriptors by inode, set order by name.
type fakeNTFS struct {
	guest  string
	acl    map[uint64][]byte
	dos    map[uint64]string
	order  []string
	setErr error
	getErr error
	mangle bool
	flip   bool
}

func inodeOf(t *testing.T, path string) uint64 {
	t.Helper()

	info, err := os.Lstat(path)
	require.NoError(t, err)

	return info.Sys().(*syscall.Stat_t).Ino
}

func useFakeNTFS(t *testing.T, guest string) *fakeNTFS {
	t.Helper()

	fake := &fakeNTFS{guest: guest, acl: map[uint64][]byte{}, dos: map[uint64]string{}}
	fdInode := func(fd int) uint64 {
		var stat unix.Stat_t
		require.NoError(t, unix.Fstat(fd, &stat))

		return stat.Ino
	}

	oldSet, oldGet := ntfsSetxattr, ntfsGetxattr
	t.Cleanup(func() { ntfsSetxattr, ntfsGetxattr = oldSet, oldGet })

	ntfsSetxattr = func(fd int, attr string, data []byte, flags int) error {
		require.Equal(t, ntfsACLAttr, attr)
		require.Zero(t, flags)
		if fake.setErr != nil {
			return fake.setErr
		}

		target, err := os.Readlink("/proc/self/fd/" + strconv.Itoa(fd))
		require.NoError(t, err)
		rel, err := filepath.Rel(guest, target)
		require.NoError(t, err)
		fake.order = append(fake.order, rel)
		fake.acl[fdInode(fd)] = append([]byte(nil), data...)

		return nil
	}

	ntfsGetxattr = func(fd int, attr string, dest []byte) (int, error) {
		switch attr {
		case ntfsDOSNameAttr:
			dos, ok := fake.dos[fdInode(fd)]
			if !ok {
				return 0, unix.ENODATA
			}

			return copy(dest, dos), nil
		case ntfsACLAttr:
			if fake.getErr != nil {
				return 0, fake.getErr
			}

			sd, ok := fake.acl[fdInode(fd)]
			if !ok {
				return 0, unix.ENODATA
			}

			if fake.mangle {
				sd = sd[:len(sd)-1]
			}

			if fake.flip {
				sd = append([]byte(nil), sd...)
				sd[len(sd)-1] ^= 0x01
			}

			return copy(dest, sd), nil
		}

		t.Fatalf("unexpected attribute %q", attr)

		return 0, nil
	}

	return fake
}

// writeGuest creates files (content "x") and folders (names ending in "/") below guest.
func writeGuest(t *testing.T, guest string, names ...string) {
	t.Helper()

	for _, name := range names {
		path := filepath.Join(guest, name)
		if name[len(name)-1] == '/' {
			require.NoError(t, os.MkdirAll(path, 0o755))
			continue
		}

		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
		require.NoError(t, os.WriteFile(path, []byte("x"), 0o644))
	}
}

func TestProtectWindowsArtifacts(t *testing.T) {
	file := ntfsDescriptor(false)
	folder := ntfsDescriptor(true)
	// The files the worker writes into C:\ (windows.go, windows_nic.go), listed here apart from the code under test.
	rootFiles := []string{
		"migration-manager-first-boot.ps1",
		"migration-manager-virtio-assign-diskcfg.ps1",
		"migration_manager_disk_ids",
		"migration-manager-virtio-assign-netcfg.ps1",
		"migration_manager_nics",
		"migration_manager_old_guids",
	}

	t.Run("protects every written object and nothing else", func(t *testing.T) {
		guest := t.TempDir()
		writeGuest(t, guest, append(append([]string{}, rootFiles...),
			"pagefile.sys", "Program Files/other.txt", "Program Files/Incus-Agent/incus-agent.yml",
			"Program Files/Incus-Agent/incus-agent.exe", "AppData/migration-manager/worker.log",
			"AppData/migration-manager/sub/disk.log", "AppData/migration-manager/empty/")...)
		fake := useFakeNTFS(t, guest)

		require.NoError(t, protectWindowsArtifacts(guest))

		want := map[string][]byte{
			"Program Files/Incus-Agent":                 folder,
			"Program Files/Incus-Agent/incus-agent.yml": file,
			"AppData":                                folder,
			"AppData/migration-manager":              folder,
			"AppData/migration-manager/worker.log":   file,
			"AppData/migration-manager/sub":          folder,
			"AppData/migration-manager/sub/disk.log": file,
			"AppData/migration-manager/empty":        folder,
		}

		for _, name := range rootFiles {
			want[name] = file
		}

		got := map[string][]byte{}
		for _, name := range []string{".", "pagefile.sys", "Program Files", "Program Files/other.txt", "Program Files/Incus-Agent/incus-agent.exe"} {
			_, ok := fake.acl[inodeOf(t, filepath.Join(guest, name))]
			require.False(t, ok, "%s must keep its descriptor", name)
		}

		for name := range want {
			got[name] = fake.acl[inodeOf(t, filepath.Join(guest, name))]
		}

		require.Equal(t, want, got)
		require.Len(t, fake.order, len(want))
		require.Equal(t, "AppData", fake.order[len(fake.order)-1], "C:\\AppData only after its folder")
	})

	t.Run("an empty guest is not an error", func(t *testing.T) {
		guest := t.TempDir()
		fake := useFakeNTFS(t, guest)

		require.NoError(t, protectWindowsArtifacts(guest))
		require.Empty(t, fake.order)
	})

	t.Run("AppData with other content keeps its descriptor", func(t *testing.T) {
		guest := t.TempDir()
		writeGuest(t, guest, "AppData/migration-manager/worker.log", "AppData/Vendor/")
		fake := useFakeNTFS(t, guest)

		require.NoError(t, protectWindowsArtifacts(guest))
		require.Equal(t, []string{"AppData/migration-manager", "AppData/migration-manager/worker.log"}, fake.order)
	})

	t.Run("AppData with only another entry keeps its descriptor", func(t *testing.T) {
		guest := t.TempDir()
		writeGuest(t, guest, "AppData/Vendor/", "migration_manager_nics")
		fake := useFakeNTFS(t, guest)

		require.NoError(t, protectWindowsArtifacts(guest))
		require.Equal(t, []string{"migration_manager_nics"}, fake.order)
	})

	t.Run("the agent folder only with its configuration", func(t *testing.T) {
		guest := t.TempDir()
		writeGuest(t, guest, "Program Files/Incus-Agent/incus-agent.exe")
		fake := useFakeNTFS(t, guest)

		require.NoError(t, protectWindowsArtifacts(guest))
		require.Empty(t, fake.order)
	})

	t.Run("a short name is not a second name", func(t *testing.T) {
		guest := t.TempDir()
		writeGuest(t, guest, "Program Files/Incus-Agent/incus-agent.yml")
		yml := filepath.Join(guest, "Program Files/Incus-Agent/incus-agent.yml")
		// ntfs-3g reports a long name with a short (8.3) name as two links.
		require.NoError(t, os.Link(yml, filepath.Join(guest, "Program Files/Incus-Agent/INCUS-~1.YML")))
		fake := useFakeNTFS(t, guest)
		fake.dos[inodeOf(t, yml)] = "INCUS-~1.YML"

		require.NoError(t, protectWindowsArtifacts(guest))
		require.Equal(t, file, fake.acl[inodeOf(t, yml)])
	})

	t.Run("an 8.3 name is one name", func(t *testing.T) {
		guest := t.TempDir()
		runs := filepath.Join(guest, "AppData/migration-manager/first-boot-state/runs")
		writeGuest(t, guest, "AppData/migration-manager/first-boot-state/runs")
		// Measured on the lab image: a Windows-made file named a155lo.txt has a link count of 1 and the short name
		// A155LO.TXT.
		fake := useFakeNTFS(t, guest)
		fake.dos[inodeOf(t, runs)] = "RUNS"

		require.NoError(t, protectWindowsArtifacts(guest))
		require.Equal(t, file, fake.acl[inodeOf(t, runs)])
	})

	t.Run("a Windows folder with a short name", func(t *testing.T) {
		guest := t.TempDir()
		writeGuest(t, guest, "Program Files/Incus-Agent/incus-agent.yml")
		agent := filepath.Join(guest, "Program Files/Incus-Agent")
		// Measured on the lab image: the Windows-made agent folder has a link count of 1 and the short name INCUS-~1.
		fake := useFakeNTFS(t, guest)
		fake.dos[inodeOf(t, agent)] = "INCUS-~1"

		require.NoError(t, protectWindowsArtifacts(guest))
		require.Equal(t, folder, fake.acl[inodeOf(t, agent)])
	})

	refusals := []struct {
		name      string
		prepare   func(t *testing.T, guest string, fake *fakeNTFS)
		message   string
		untouched []string
	}{
		{
			name: "a link at the end",
			prepare: func(t *testing.T, guest string, _ *fakeNTFS) {
				t.Helper()
				writeGuest(t, guest, "pagefile.sys")
				require.NoError(t, os.Symlink("pagefile.sys", filepath.Join(guest, "migration_manager_nics")))
			},
			message:   `Refusing to protect "migration_manager_nics": unexpected file type`,
			untouched: []string{"pagefile.sys"},
		},
		{
			name: "a link as a folder",
			prepare: func(t *testing.T, guest string, _ *fakeNTFS) {
				t.Helper()
				writeGuest(t, guest, "Windows/migration-manager/worker.log")
				require.NoError(t, os.Symlink("Windows", filepath.Join(guest, "AppData")))
			},
			message:   `Refusing to protect "AppData/migration-manager": "AppData" is not a folder`,
			untouched: []string{"Windows", "Windows/migration-manager", "Windows/migration-manager/worker.log"},
		},
		{
			name: "a link in the log folder",
			prepare: func(t *testing.T, guest string, _ *fakeNTFS) {
				t.Helper()
				writeGuest(t, guest, "pagefile.sys", "AppData/migration-manager/")
				require.NoError(t, os.Symlink("../../pagefile.sys", filepath.Join(guest, "AppData/migration-manager/worker.log")))
			},
			message:   `Refusing to protect "AppData/migration-manager/worker.log": unexpected file type`,
			untouched: []string{"pagefile.sys", "AppData"},
		},
		{
			name: "a folder where a file is written",
			prepare: func(t *testing.T, guest string, _ *fakeNTFS) {
				t.Helper()
				writeGuest(t, guest, "migration-manager-first-boot.ps1/")
			},
			message:   `Refusing to protect "migration-manager-first-boot.ps1": unexpected file type`,
			untouched: []string{"migration-manager-first-boot.ps1"},
		},
		{
			name: "a second name",
			prepare: func(t *testing.T, guest string, _ *fakeNTFS) {
				t.Helper()
				writeGuest(t, guest, "pagefile.sys")
				require.NoError(t, os.Link(filepath.Join(guest, "pagefile.sys"), filepath.Join(guest, "migration_manager_disk_ids")))
			},
			message:   `Refusing to protect "migration_manager_disk_ids": the file does not have exactly one name`,
			untouched: []string{"pagefile.sys"},
		},
		{
			name: "a second name next to a short name",
			prepare: func(t *testing.T, guest string, fake *fakeNTFS) {
				t.Helper()
				writeGuest(t, guest, "pagefile.sys")
				ids := filepath.Join(guest, "migration_manager_disk_ids")
				require.NoError(t, os.Link(filepath.Join(guest, "pagefile.sys"), ids))
				require.NoError(t, os.Link(ids, filepath.Join(guest, "MIGRAT~1")))
				fake.dos[inodeOf(t, ids)] = "MIGRAT~1"
			},
			message:   `Refusing to protect "migration_manager_disk_ids": the file does not have exactly one name`,
			untouched: []string{"pagefile.sys"},
		},
		{
			name: "a short name on a file with one link",
			prepare: func(t *testing.T, guest string, fake *fakeNTFS) {
				t.Helper()
				writeGuest(t, guest, "migration_manager_nics")
				fake.dos[inodeOf(t, filepath.Join(guest, "migration_manager_nics"))] = "MIGRAT~1"
			},
			message:   `Refusing to protect "migration_manager_nics": the file does not have exactly one name`,
			untouched: []string{"migration_manager_nics"},
		},
		{
			name: "an 8.3 name with a second name",
			prepare: func(t *testing.T, guest string, fake *fakeNTFS) {
				t.Helper()
				writeGuest(t, guest, "AppData/migration-manager/runs", "pagefile.sys")
				runs := filepath.Join(guest, "AppData/migration-manager/runs")
				require.NoError(t, os.Remove(runs))
				require.NoError(t, os.Link(filepath.Join(guest, "pagefile.sys"), runs))
				fake.dos[inodeOf(t, runs)] = "RUNS"
			},
			message:   `Refusing to protect "AppData/migration-manager/runs": the file does not have exactly one name`,
			untouched: []string{"pagefile.sys"},
		},
		{
			name: "the log folder is a file",
			prepare: func(t *testing.T, guest string, _ *fakeNTFS) {
				t.Helper()
				writeGuest(t, guest, "AppData/migration-manager")
			},
			message:   `Refusing to protect "AppData/migration-manager": unexpected file type`,
			untouched: []string{"AppData/migration-manager", "AppData"},
		},
		{
			name: "a link as a folder with nothing behind it",
			prepare: func(t *testing.T, guest string, _ *fakeNTFS) {
				t.Helper()
				writeGuest(t, guest, "Vendor/")
				require.NoError(t, os.Symlink("Vendor", filepath.Join(guest, "AppData")))
			},
			message:   `Refusing to protect "AppData/migration-manager": "AppData" is not a folder`,
			untouched: []string{"Vendor"},
		},
		{
			name: "an object replaced while it is opened",
			prepare: func(t *testing.T, guest string, _ *fakeNTFS) {
				t.Helper()
				writeGuest(t, guest, "migration_manager_nics", "pagefile.sys")
				oldOpen := ntfsOpen
				t.Cleanup(func() { ntfsOpen = oldOpen })
				ntfsOpen = func(root *os.Root, _ string) (*os.File, error) { return root.Open("pagefile.sys") }
			},
			message:   `Refusing to protect "migration_manager_nics": it changed while it was opened`,
			untouched: []string{"migration_manager_nics", "pagefile.sys"},
		},
		{
			name: "a failed write",
			prepare: func(t *testing.T, guest string, fake *fakeNTFS) {
				t.Helper()
				writeGuest(t, guest, "migration_manager_nics")
				fake.setErr = unix.EOPNOTSUPP
			},
			message: `Failed to set the security descriptor of "migration_manager_nics"`,
		},
		{
			name: "a failed read-back",
			prepare: func(t *testing.T, guest string, fake *fakeNTFS) {
				t.Helper()
				writeGuest(t, guest, "migration_manager_nics")
				fake.getErr = unix.EIO
			},
			message: `Failed to read back the security descriptor of "migration_manager_nics"`,
		},
		{
			name: "a different read-back",
			prepare: func(t *testing.T, guest string, fake *fakeNTFS) {
				t.Helper()
				writeGuest(t, guest, "migration_manager_nics")
				fake.mangle = true
			},
			message: `The security descriptor of "migration_manager_nics" did not read back as written`,
		},
		{
			name: "a changed byte in the read-back",
			prepare: func(t *testing.T, guest string, fake *fakeNTFS) {
				t.Helper()
				writeGuest(t, guest, "migration_manager_nics")
				fake.flip = true
			},
			message: `The security descriptor of "migration_manager_nics" did not read back as written`,
		},
	}

	for _, tc := range refusals {
		t.Run(tc.name, func(t *testing.T) {
			guest := t.TempDir()
			fake := useFakeNTFS(t, guest)
			tc.prepare(t, guest, fake)

			err := protectWindowsArtifacts(guest)
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.message)
			for _, name := range tc.untouched {
				_, ok := fake.acl[inodeOf(t, filepath.Join(guest, name))]
				require.False(t, ok, "%s must keep its descriptor", name)
			}
		})
	}

	t.Run("a failed DOS name read", func(t *testing.T) {
		guest := t.TempDir()
		writeGuest(t, guest, "migration_manager_nics")
		fake := useFakeNTFS(t, guest)
		oldGet := ntfsGetxattr
		ntfsGetxattr = func(fd int, attr string, dest []byte) (int, error) {
			if attr == ntfsDOSNameAttr {
				return 0, errors.New("broken")
			}

			return oldGet(fd, attr, dest)
		}

		err := protectWindowsArtifacts(guest)
		require.ErrorContains(t, err, `Failed to count the names of "migration_manager_nics": broken`)
		require.Empty(t, fake.order)
	})
}
