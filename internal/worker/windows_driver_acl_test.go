//go:build linux

package worker

import (
	"encoding/binary"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

// The expected driver descriptors, computed independently of the code under test.
const (
	driverFileSD   = "01000490140000002400000000000000300000000102000000000005200000002002000001010000000000051200000002007c000500000000001400ff011f0001010000000000051200000000001800ff011f000102000000000005200000002002000000001800a90012000102000000000005200000002102000000001800a9001200010200000000000f020000000100000000001800a9001200010200000000000f0200000002000000"
	driverFolderSD = "01000490140000002400000000000000300000000102000000000005200000002002000001010000000000051200000002007c000500000000031400ff011f0001010000000000051200000000031800ff011f000102000000000005200000002002000000031800a90012000102000000000005200000002102000000031800a9001200010200000000000f020000000100000000031800a9001200010200000000000f0200000002000000"
)

func TestDriverNTFSDescriptor(t *testing.T) {
	for _, dir := range []bool{false, true} {
		sd := driverNTFSDescriptor(dir)
		require.Len(t, sd, 172)
		want := driverFileSD
		if dir {
			want = driverFolderSD
		}

		require.Equal(t, want, hex.EncodeToString(sd))
		require.Equal(t, []byte{1, 0, 4, 0x90}, sd[:4])
		for field, offset := range map[int]uint32{4: 20, 8: 36, 12: 0, 16: 48} {
			require.Equal(t, offset, binary.LittleEndian.Uint32(sd[field:field+4]))
		}

		checkSID := func(start, end int) {
			require.GreaterOrEqual(t, start, 0)
			require.LessOrEqual(t, end, len(sd))
			require.GreaterOrEqual(t, end-start, 8)
			require.Equal(t, byte(1), sd[start])
			require.Equal(t, end-start, 8+4*int(sd[start+1]))
		}

		checkSID(20, 36)
		checkSID(36, 48)
		require.Equal(t, []byte{2, 0, 124, 0, 5, 0, 0, 0}, sd[48:56])
		bounds := []int{56, 76, 100, 124, 148, 172}
		for i := 0; i < len(bounds)-1; i++ {
			start, end := bounds[i], bounds[i+1]
			require.GreaterOrEqual(t, end-start, 8)
			require.LessOrEqual(t, end, len(sd))
			require.Equal(t, end-start, int(binary.LittleEndian.Uint16(sd[start+2:start+4])))
			checkSID(start+8, end)
		}

		flags := byte(0)
		if dir {
			flags = 3
		}

		control, owner, group, aces := parseTestSD(t, sd)
		require.Equal(t, uint16(0x9004), control)
		require.Equal(t, "S-1-5-32-544", owner)
		require.Equal(t, "S-1-5-18", group)
		require.Equal(t, []testACE{
			{kind: 0, flags: flags, mask: 0x001f01ff, sid: "S-1-5-18"},
			{kind: 0, flags: flags, mask: 0x001f01ff, sid: "S-1-5-32-544"},
			{kind: 0, flags: flags, mask: 0x001200a9, sid: "S-1-5-32-545"},
			{kind: 0, flags: flags, mask: 0x001200a9, sid: "S-1-15-2-1"},
			{kind: 0, flags: flags, mask: 0x001200a9, sid: "S-1-15-2-2"},
		}, aces)
	}
}

func TestProtectWindowsDriverArtifacts(t *testing.T) {
	guest := t.TempDir()
	writeGuest(t, guest, "owned/sub/driver.sys", "other.dll")
	fake := useFakeNTFS(t, guest)
	targets := []ntfsTarget{
		{name: "owned/sub/driver.sys", required: true},
		{name: "owned/sub", dir: true, required: true},
		{name: "owned", dir: true, required: true},
		{name: "setupapi.log.old"},
	}

	setter := ntfsSetxattr
	calls := 0
	ntfsSetxattr = func(fd int, attr string, data []byte, flags int) error {
		calls++
		if calls == 2 {
			return unix.EIO
		}

		return setter(fd, attr, data, flags)
	}

	require.ErrorContains(t, protectWindowsDriverArtifacts(guest, targets), "owned/sub")
	require.Equal(t, []string{"owned"}, fake.order)
	ntfsSetxattr = setter
	fake.order = nil
	require.NoError(t, protectWindowsDriverArtifacts(guest, targets))
	require.Equal(t, []string{"owned", "owned/sub", "owned/sub/driver.sys"}, fake.order)
	for _, target := range targets[:3] {
		require.Equal(t, driverNTFSDescriptor(target.dir), fake.acl[inodeOf(t, filepath.Join(guest, target.name))])
	}

	_, changed := fake.acl[inodeOf(t, filepath.Join(guest, "other.dll"))]
	require.False(t, changed)
	fake.order = nil
	writeGuest(t, guest, "setupapi.log.old")
	require.NoError(t, protectWindowsDriverArtifacts(guest, targets))
	require.Equal(t, []string{"owned", "owned/sub", "owned/sub/driver.sys", "setupapi.log.old"}, fake.order)
	require.Equal(t, driverNTFSDescriptor(false), fake.acl[inodeOf(t, filepath.Join(guest, "setupapi.log.old"))])
}

func TestWindowsDriverProtectionRefusals(t *testing.T) {
	for _, scenario := range []string{
		"missing", "missing parent", "file link", "folder link", "extra name", "wrong type",
		"changed open", "set", "read", "truncated", "changed byte", "DOS read",
	} {
		t.Run(scenario, func(t *testing.T) {
			guest := t.TempDir()
			writeGuest(t, guest, "owned/sub/driver.sys", "other.dll")
			fake := useFakeNTFS(t, guest)
			name := "owned/sub/driver.sys"
			path := filepath.Join(guest, name)
			want := "unexpected file type"
			switch scenario {
			case "missing":
				require.NoError(t, os.Remove(path))
				want = "is missing"
			case "missing parent":
				require.NoError(t, os.Remove(path))
				require.NoError(t, os.Remove(filepath.Dir(path)))
				want = "is missing"
			case "file link":
				require.NoError(t, os.Remove(path))
				require.NoError(t, os.Symlink("../../other.dll", path))
			case "folder link":
				require.NoError(t, os.Rename(filepath.Join(guest, "owned"), filepath.Join(guest, "moved")))
				require.NoError(t, os.Symlink("moved", filepath.Join(guest, "owned")))
				want = "not a folder"
			case "extra name":
				require.NoError(t, os.Link(path, filepath.Join(guest, "alias.sys")))
				want = "does not have exactly one name"
			case "wrong type":
				require.NoError(t, os.Remove(path))
				require.NoError(t, os.Mkdir(path, 0o755))
			case "changed open":
				oldOpen := ntfsOpen
				t.Cleanup(func() { ntfsOpen = oldOpen })
				ntfsOpen = func(root *os.Root, _ string) (*os.File, error) { return root.Open("other.dll") }
				want = "changed while it was opened"
			case "set":
				fake.setErr = unix.EOPNOTSUPP
				want = "Failed to set"
			case "read":
				fake.getErr = unix.EIO
				want = "Failed to read back"
			case "truncated":
				fake.mangle = true
				want = "did not read back as written"
			case "changed byte":
				fake.flip = true
				want = "did not read back as written"
			case "DOS read":
				get := ntfsGetxattr
				ntfsGetxattr = func(fd int, attr string, dest []byte) (int, error) {
					if attr == ntfsDOSNameAttr {
						return 0, unix.EIO
					}

					return get(fd, attr, dest)
				}

				want = "Failed to count the names"
			}

			err := protectWindowsDriverArtifacts(guest, []ntfsTarget{{name: name, required: true}})
			require.ErrorContains(t, err, name)
			require.ErrorContains(t, err, want)
			_, changed := fake.acl[inodeOf(t, filepath.Join(guest, "other.dll"))]
			require.False(t, changed)
		})
	}
}

func TestNTFSDefaultDescriptor(t *testing.T) {
	require.Equal(t,
		"0100048014000000240000000000000034000000010200000000000520000000200200000102000000000005200000002002000002001c000100000000031400ff011f00010100000000000100000000",
		hex.EncodeToString([]byte(ntfsDefaultDescriptor)))
}

func TestWindowsDriverNamePolicy(t *testing.T) {
	for _, tt := range []struct {
		name      string
		existed   bool
		links     int
		dos       string
		defaultSD bool
		wantErr   bool
		keep      bool
	}{
		{name: "existing Windows hard link", existed: true, links: 1, keep: true},
		{name: "new Windows hard link", links: 1, wantErr: true},
		{name: "existing F1 hard link", existed: true, links: 1, defaultSD: true, wantErr: true},
		{name: "new F1 hard link", links: 1, defaultSD: true, wantErr: true},
		{name: "existing single name", existed: true},
		{name: "existing single name F1", existed: true, defaultSD: true},
		{name: "new single name F1", defaultSD: true},
		{name: "short name only", existed: true, links: 1, dos: "DRIVER~1.SYS"},
		{name: "existing hard link and short name", existed: true, links: 2, dos: "DRIVER~1.SYS", keep: true},
		{name: "new hard link and short name", links: 2, dos: "DRIVER~1.SYS", wantErr: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			guest := t.TempDir()
			writeGuest(t, guest, "driver.sys")
			path := filepath.Join(guest, "driver.sys")
			for _, alias := range []string{"alias-a.sys", "alias-b.sys"}[:tt.links] {
				require.NoError(t, os.Link(path, filepath.Join(guest, alias)))
			}

			fake := useFakeNTFS(t, guest)
			original := ntfsDescriptor(false)
			if tt.defaultSD {
				original = []byte(ntfsDefaultDescriptor)
			}

			inode := inodeOf(t, path)
			fake.acl[inode] = append([]byte(nil), original...)
			if tt.dos != "" {
				get := ntfsGetxattr
				ntfsGetxattr = func(fd int, attr string, dest []byte) (int, error) {
					if attr == ntfsDOSNameAttr {
						return copy(dest, tt.dos), nil
					}

					return get(fd, attr, dest)
				}
			}

			err := protectWindowsDriverArtifacts(guest, []ntfsTarget{{
				name: "driver.sys", required: true, existed: tt.existed,
			}})
			if tt.wantErr {
				require.ErrorContains(t, err, "does not have exactly one name")
			} else {
				require.NoError(t, err)
			}

			if tt.wantErr || tt.keep {
				require.Empty(t, fake.order)
				require.Equal(t, original, fake.acl[inode])
				return
			}

			require.Equal(t, []string{"driver.sys"}, fake.order)
			require.Equal(t, driverNTFSDescriptor(false), fake.acl[inode])
		})
	}
}

func TestWindowsDriverCurrentDescriptorRefusals(t *testing.T) {
	for _, site := range []string{"Program Files", "driver.sys"} {
		for _, scenario := range []string{"changed open", "read"} {
			t.Run(site+"/"+scenario, func(t *testing.T) {
				guest, media := newWindowsDriverFixture(t, "2k25", "amd64")
				writeGuest(t, guest, "Program Files/", "driver.sys", "other.dll")
				require.NoError(t, os.Link(filepath.Join(guest, "driver.sys"), filepath.Join(guest, "alias.sys")))
				fake := useFakeNTFS(t, guest)
				fake.acl[inodeOf(t, filepath.Join(guest, "Program Files"))] = []byte(ntfsDefaultDescriptor)
				fake.acl[inodeOf(t, filepath.Join(guest, "driver.sys"))] = ntfsDescriptor(false)
				want := "Failed to read the security descriptor"
				if scenario == "changed open" {
					oldOpen := ntfsOpen
					t.Cleanup(func() { ntfsOpen = oldOpen })
					ntfsOpen = func(root *os.Root, _ string) (*os.File, error) { return root.Open("other.dll") }
					want = "changed while it was opened"
				} else {
					get := ntfsGetxattr
					ntfsGetxattr = func(fd int, attr string, dest []byte) (int, error) {
						if attr == ntfsACLAttr {
							return 0, unix.EIO
						}

						return get(fd, attr, dest)
					}
				}

				var err error
				if site == "Program Files" {
					_, err = deriveWindowsDriverManifest(guest, media, "2k25", "amd64")
				} else {
					err = protectWindowsDriverArtifacts(guest, []ntfsTarget{{
						name: "driver.sys", required: true, existed: true,
					}})
				}

				require.ErrorContains(t, err, want)
				require.Empty(t, fake.order)
			})
		}
	}
}

func TestWindowsDriverTargetValidation(t *testing.T) {
	for _, name := range []string{"", ".", "../escape", "/absolute", "owned/../other", "owned//file", `owned\file`, "owned:stream"} {
		t.Run(name, func(t *testing.T) {
			guest := t.TempDir()
			writeGuest(t, guest, "valid")
			fake := useFakeNTFS(t, guest)
			err := protectWindowsDriverArtifacts(guest, []ntfsTarget{{name: "valid", required: true}, {name: name, required: true}})
			require.ErrorContains(t, err, "Invalid Windows driver target path")
			require.Empty(t, fake.order)
		})
	}
}
