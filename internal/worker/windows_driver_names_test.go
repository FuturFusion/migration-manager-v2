//go:build linux

package worker

import (
	"bytes"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"github.com/lxc/distrobuilder/v3/shared"
	"github.com/lxc/distrobuilder/v3/windows"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

const testDriverOEM = "Program Files/Virtio-Win"

func driverTestRoot(t *testing.T, guest string) *os.Root {
	t.Helper()

	root, err := os.OpenRoot(guest)
	require.NoError(t, err)
	t.Cleanup(func() { _ = root.Close() })

	return root
}

// The tests name the temporaries by attempt; TestDriverTempNameRandom checks the random production names.
var randomDriverTempName = driverTempName

func init() {
	driverTempName = func(attempt int) string { return ".mm-separate-" + strconv.Itoa(attempt) }
}

func TestASCIIEqualFold(t *testing.T) {
	require.True(t, asciiEqualFold("Viostor", "vIOSTOR"))
	require.False(t, asciiEqualFold("viostor", "vio\u017ftor"))
	require.False(t, asciiEqualFold("netkvm", "net\u212avm"))
	require.False(t, asciiEqualFold("viostor", "viostor2"))
	require.False(t, asciiEqualFold("vio[tor", "vio{tor"))
}

func TestDriverTempNameRandom(t *testing.T) {
	a, b := randomDriverTempName(0), randomDriverTempName(0)
	require.NotEqual(t, a, b)
	require.True(t, strings.HasPrefix(a, ".mm-separate-"))
	require.Len(t, a, len(".mm-separate-")+26)
}

func swapDriverHook[T any](t *testing.T, hook *T, replacement T) {
	t.Helper()

	old := *hook
	*hook = replacement
	t.Cleanup(func() { *hook = old })
}

func driverTestContents(t *testing.T, path string) string {
	t.Helper()

	data, err := os.ReadFile(path)
	require.NoError(t, err)

	return string(data)
}

func driverTestLinkCount(t *testing.T, path string) uint64 {
	t.Helper()

	info, err := os.Lstat(path)
	require.NoError(t, err)

	return info.Sys().(*syscall.Stat_t).Nlink
}

func driverTestPair(t *testing.T, fake *fakeNTFS, name, peer string) uint64 {
	t.Helper()

	writeGuest(t, fake.guest, name)
	path := filepath.Join(fake.guest, name)
	require.NoError(t, os.Link(path, filepath.Join(fake.guest, peer)))
	ino := inodeOf(t, path)
	fake.acl[ino] = ntfsDescriptor(false)

	return ino
}

func driverTestTarget(t *testing.T, targets []ntfsTarget, name string) ntfsTarget {
	t.Helper()

	for _, target := range targets {
		if target.name == name {
			return target
		}
	}

	t.Fatalf("Missing driver target %q", name)
	return ntfsTarget{}
}

func TestAlignWindowsDriverCase(t *testing.T) {
	guest := t.TempDir()
	root := driverTestRoot(t, guest)
	old := "Program Files/virtio-win"
	writeGuest(t, guest, old+"/Viostor/Tools/keep", old+"/Balloon/msi", old+"/Viostor/disk.sys")
	targets := []ntfsTarget{
		{name: testDriverOEM + "/viostor/tools", dir: true},
		{name: testDriverOEM + "/viostor", dir: true},
		{name: testDriverOEM + "/viostor/disk.sys"},
		{name: testDriverOEM + "/Balloon", dir: true},
		{name: testDriverOEM + "/missing/deeper", dir: true},
		{name: testDriverOEM + "/absent", dir: true},
		{name: testDriverOEM, dir: true},
	}

	sortDriverTargets(targets)
	folders := map[string]uint64{
		testDriverOEM:                    inodeOf(t, filepath.Join(guest, old)),
		testDriverOEM + "/viostor":       inodeOf(t, filepath.Join(guest, old, "Viostor")),
		testDriverOEM + "/viostor/tools": inodeOf(t, filepath.Join(guest, old, "Viostor/Tools")),
		testDriverOEM + "/Balloon":       inodeOf(t, filepath.Join(guest, old, "Balloon")),
	}

	changed, err := alignWindowsDriverCase(root, targets)
	require.NoError(t, err)
	require.True(t, changed)
	for name, ino := range folders {
		require.Equal(t, ino, inodeOf(t, filepath.Join(guest, name)))
		entries, err := os.ReadDir(filepath.Join(guest, filepath.Dir(name)))
		require.NoError(t, err)
		matches := 0
		for _, entry := range entries {
			if strings.EqualFold(entry.Name(), filepath.Base(name)) {
				matches++
			}
		}

		require.Equal(t, 1, matches, "%s", name)
	}

	require.Equal(t, "x", driverTestContents(t, filepath.Join(guest, testDriverOEM, "viostor/tools/keep")))
	require.Equal(t, "x", driverTestContents(t, filepath.Join(guest, testDriverOEM, "Balloon/msi")))
	for _, name := range []string{"missing", "absent"} {
		present, err := ntfsPresent(root, testDriverOEM+"/"+name)
		require.NoError(t, err)
		require.False(t, present)
	}

	changed, err = alignWindowsDriverCase(root, targets)
	require.NoError(t, err)
	require.False(t, changed)
}

func TestAlignWindowsDriverCaseScope(t *testing.T) {
	for _, tc := range []struct {
		old    string
		wanted string
		dir    bool
	}{
		{"program files/", "Program Files", true},
		{"program files/virtio-win/", testDriverOEM, true},
		{"Program Files/Other/", "Program Files/other", true},
		{"Program Files/virtio-win2/", testDriverOEM + "2", true},
		{"Windows/system32/", "Windows/System32", true},
		{"Windows/DriverStore/FileRepository/Pkg/", "Windows/DriverStore/FileRepository/pkg", true},
		{testDriverOEM + "/Disk.SYS", testDriverOEM + "/disk.sys", false},
		{testDriverOEM + "/Disk.SYS/", testDriverOEM + "/disk.sys", false},
	} {
		t.Run(tc.old, func(t *testing.T) {
			guest := t.TempDir()
			writeGuest(t, guest, tc.old)
			path := filepath.Join(guest, tc.old)
			before := inodeOf(t, path)
			root := driverTestRoot(t, guest)
			changed, err := alignWindowsDriverCase(root, []ntfsTarget{{name: tc.wanted, dir: tc.dir}})
			require.NoError(t, err)
			require.False(t, changed)
			require.Equal(t, before, inodeOf(t, path))
			_, err = root.Lstat(tc.wanted)
			require.ErrorIs(t, err, fs.ErrNotExist)
		})
	}
}

func TestAlignWindowsDriverCaseConflicts(t *testing.T) {
	for _, scenario := range []string{
		"two folders", "mixed matches", "exact", "manifest", "file", "link", "ancestor",
		"wrong file", "wrong folder", "junction", "file link", "lone file", "lone link",
	} {
		t.Run(scenario, func(t *testing.T) {
			guest := t.TempDir()
			root := driverTestRoot(t, guest)
			old, wanted := testDriverOEM+"/Viostor", testDriverOEM+"/viostor"
			targets := []ntfsTarget{
				{name: wanted, dir: true},
				{name: wanted + "/tools", dir: true},
				{name: wanted + "/tools/helper"},
				{name: wanted + "/disk.sys"},
			}

			writeGuest(t, guest, old+"/")
			switch scenario {
			case "two folders":
				writeGuest(t, guest, testDriverOEM+"/VIOSTOR/")
			case "mixed matches":
				writeGuest(t, guest, testDriverOEM+"/VIOSTOR")
			case "exact":
				writeGuest(t, guest, wanted+"/tools/")
			case "manifest":
				targets = append(targets, ntfsTarget{name: testDriverOEM + "/VIOSTOR", dir: true})
			case "file":
				require.NoError(t, root.Remove(old))
				writeGuest(t, guest, old)
			case "link":
				require.NoError(t, root.Rename(old, old+".real"))
				require.NoError(t, os.Symlink("Viostor.real", filepath.Join(guest, old)))
			case "ancestor":
				require.NoError(t, root.Rename(testDriverOEM, "real"))
				require.NoError(t, os.Symlink("../real", filepath.Join(guest, testDriverOEM)))
			case "wrong file":
				writeGuest(t, guest, old+"/disk.sys/")
			case "wrong folder":
				writeGuest(t, guest, old+"/tools")
			case "junction":
				writeGuest(t, guest, old+"/real/helper")
				require.NoError(t, os.Symlink("real", filepath.Join(guest, old, "tools")))
			case "file link":
				writeGuest(t, guest, old+"/real")
				require.NoError(t, os.Symlink("real", filepath.Join(guest, old, "disk.sys")))
			case "lone file":
				// No target below the folder: only the candidate's own kind keeps it.
				targets = targets[:1]
				require.NoError(t, root.Remove(old))
				writeGuest(t, guest, old)
			case "lone link":
				targets = targets[:1]
				require.NoError(t, root.Rename(old, old+".real"))
				require.NoError(t, os.Symlink("Viostor.real", filepath.Join(guest, old)))
			}

			swapDriverHook(t, &ntfsOpen, func(r *os.Root, name string) (*os.File, error) {
				require.NotEqual(t, "ancestor", scenario)
				require.Equal(t, testDriverOEM, name)
				return r.Open(name)
			})
			before := inodeOf(t, filepath.Join(guest, old))
			sortDriverTargets(targets)
			changed, err := alignWindowsDriverCase(root, targets)
			require.NoError(t, err)
			require.False(t, changed)
			require.Equal(t, before, inodeOf(t, filepath.Join(guest, old)))
			_, err = root.Lstat(wanted)
			if scenario == "exact" {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, fs.ErrNotExist)
			}
		})
	}
}

func TestAlignWindowsDriverCaseFailure(t *testing.T) {
	for _, scenario := range []string{"read", "unchanged", "different", "appeared"} {
		t.Run(scenario, func(t *testing.T) {
			guest := t.TempDir()
			root := driverTestRoot(t, guest)
			old := testDriverOEM + "/A"
			writeGuest(t, guest, old+"/", testDriverOEM+"/B/")
			targets := []ntfsTarget{{name: testDriverOEM + "/a", dir: true}, {name: testDriverOEM + "/b", dir: true}}
			before := inodeOf(t, filepath.Join(guest, old))
			if scenario == "read" {
				first := true
				swapDriverHook(t, &driverReadDir, func(dir *os.File, n int) ([]os.DirEntry, error) {
					entries, err := dir.ReadDir(n)
					if first {
						first = false
						return entries, unix.EIO
					}

					return entries, err
				})
			} else {
				swapDriverHook(t, &driverRename, func(r *os.Root, from, to string) error {
					if from != old {
						return r.Rename(from, to)
					}

					switch scenario {
					case "different":
						require.NoError(t, r.Rename(from, from+".saved"))
						require.NoError(t, r.Mkdir(from, 0o755))
					case "appeared":
						require.NoError(t, r.Mkdir(to, 0o755))
					}

					return unix.EIO
				})
			}

			changed, err := alignWindowsDriverCase(root, targets)
			if scenario == "different" || scenario == "appeared" {
				require.ErrorIs(t, err, unix.EIO)
				require.ErrorContains(t, err, old)
				require.False(t, changed)
				return
			}

			require.NoError(t, err)
			require.True(t, changed)
			require.Equal(t, before, inodeOf(t, filepath.Join(guest, old)))
			require.DirExists(t, filepath.Join(guest, testDriverOEM, "b"))
		})
	}
}

func TestPrepareWindowsDriverDestinationsRefresh(t *testing.T) {
	guest, media := newWindowsDriverFixture(t, "2k25", "amd64")
	fake := useFakeNTFS(t, guest)
	writeGuest(t, media, "viostor/2k25/amd64/disk.sys")
	old := testDriverOEM + "/Viostor/disk.sys"
	name := testDriverOEM + "/viostor/disk.sys"
	before := driverTestPair(t, fake, old, "peer")
	fake.acl[inodeOf(t, filepath.Join(guest, "Program Files"))] = ntfsDescriptor(true)
	initial, err := deriveWindowsDriverManifest(guest, media, "2k25", "amd64")
	require.NoError(t, err)
	require.False(t, driverTestTarget(t, initial, name).existed)

	targets, err := prepareWindowsDriverDestinations(guest, media, "2k25", "amd64", initial)
	require.NoError(t, err)
	require.True(t, driverTestTarget(t, targets, name).existed)
	require.NotEqual(t, before, inodeOf(t, filepath.Join(guest, name)))
	require.Equal(t, before, inodeOf(t, filepath.Join(guest, "peer")))

	// A second derivation would fail without the media.
	missing := filepath.Join(media, "missing")
	again, err := prepareWindowsDriverDestinations(guest, missing, "2k25", "amd64", targets)
	require.NoError(t, err)
	require.Equal(t, targets, again)

	root := driverTestRoot(t, guest)
	require.NoError(t, root.Rename(filepath.Dir(name), filepath.Dir(old)))
	_, err = prepareWindowsDriverDestinations(guest, missing, "2k25", "amd64", initial)
	require.ErrorContains(t, err, "refresh")
}

func TestSeparateWindowsDriverLinks(t *testing.T) {
	for _, tc := range []struct {
		names    int
		old      string
		incoming string
	}{
		{2, "same", "same"},
		{3, "original", "upgrade"},
		{2, "", "new"},
	} {
		t.Run(fmt.Sprintf("%d-%s", tc.names, tc.incoming), func(t *testing.T) {
			guest, media := newWindowsDriverFixture(t, "2k25", "amd64")
			fake := useFakeNTFS(t, guest)
			name := "wInDoWs/sYsTeM32/dRiVeRs/disk.sys"
			path, peer := filepath.Join(guest, name), filepath.Join(guest, "peer")
			before := driverTestPair(t, fake, name, "peer")
			if tc.names == 3 {
				require.NoError(t, os.Link(peer, filepath.Join(guest, "extra")))
			}

			source := filepath.Join(media, "viostor/2k25/amd64/disk.sys")
			require.NoError(t, os.WriteFile(source, []byte(tc.incoming), 0o644))
			require.NoError(t, os.WriteFile(path, []byte(tc.old), 0o644))
			targets, err := deriveWindowsDriverManifest(guest, media, "2k25", "amd64")
			require.NoError(t, err)
			targets, err = prepareWindowsDriverDestinations(guest, media, "2k25", "amd64", targets)
			require.NoError(t, err)
			after := inodeOf(t, path)
			require.NotEqual(t, before, after)
			require.Equal(t, before, inodeOf(t, peer))
			require.Equal(t, uint64(1), driverTestLinkCount(t, path))
			require.Equal(t, uint64(tc.names-1), driverTestLinkCount(t, peer))
			for _, file := range []string{path, peer} {
				require.Equal(t, tc.old, driverTestContents(t, file))
				require.Equal(t, ntfsDescriptor(false), fake.acl[inodeOf(t, file)])
			}

			_, err = prepareWindowsDriverDestinations(guest, media, "2k25", "amd64", targets)
			require.NoError(t, err)
			require.Equal(t, after, inodeOf(t, path))
			require.Equal(t, []string{filepath.Join(filepath.Dir(name), ".mm-separate-0")}, fake.order)
			require.NoError(t, shared.Copy(source, path))
			require.Equal(t, tc.incoming, driverTestContents(t, path))
			require.Equal(t, tc.old, driverTestContents(t, peer))
		})
	}
}

func TestSeparateWindowsDriverLinksDOS(t *testing.T) {
	for _, tc := range []struct {
		names    int
		dos      string
		separate bool
		fail     bool
	}{
		{1, "", false, false},
		{1, "DISK.SYS", false, false},
		{2, "DISK~1.SYS", false, false},
		{2, "DISK.SYS", true, false},
		{3, "DISK~1.SYS", true, false},
		{2, "", false, true},
	} {
		t.Run(fmt.Sprintf("%d-%s", tc.names, tc.dos), func(t *testing.T) {
			guest := t.TempDir()
			fake := useFakeNTFS(t, guest)
			name := "disk.sys"
			path := filepath.Join(guest, name)
			writeGuest(t, guest, name)
			for i := range tc.names - 1 {
				require.NoError(t, os.Link(path, filepath.Join(guest, fmt.Sprintf("peer%d", i))))
			}

			before := inodeOf(t, path)
			fake.acl[before] = ntfsDescriptor(false)
			if tc.dos != "" {
				fake.dos[before] = tc.dos
			}

			if tc.fail {
				swapDriverHook(t, &ntfsGetxattr, func(_ int, attr string, _ []byte) (int, error) {
					require.Equal(t, ntfsDOSNameAttr, attr)
					return 0, unix.EIO
				})
			}

			targets := []ntfsTarget{{name: name, required: true, existed: true}}
			err := separateWindowsDriverLinks(driverTestRoot(t, guest), targets)
			if tc.fail {
				require.ErrorIs(t, err, unix.EIO)
				require.ErrorContains(t, err, "count the names")
			} else {
				require.NoError(t, err)
			}

			require.Equal(t, tc.separate, before != inodeOf(t, path))
		})
	}
}

func TestSeparateWindowsDriverLinksSkipped(t *testing.T) {
	guest := t.TempDir()
	fake := useFakeNTFS(t, guest)
	writeGuest(t, guest, "single", "folder/", "marked-dir/")
	require.NoError(t, os.Symlink("absent", filepath.Join(guest, "optional-wof")))
	for _, name := range []string{"new", "setupapi.log.old"} {
		driverTestPair(t, fake, name, name+".peer")
	}

	targets := []ntfsTarget{
		{name: "missing", required: true, existed: true},
		{name: "missing/leaf", required: true, existed: true},
		{name: "single", required: true, existed: true},
		{name: "folder", dir: true, required: true, existed: true},
		{name: "marked-dir", dir: true, required: true, existed: true},
		{name: "optional-wof", existed: true},
		{name: "new", required: true},
		{name: "setupapi.log.old", existed: true},
	}

	swapDriverHook(t, &ntfsOpen, func(_ *os.Root, name string) (*os.File, error) {
		t.Fatalf("Unexpected open of %q", name)
		return nil, unix.EIO
	})
	root := driverTestRoot(t, guest)
	require.NoError(t, separateWindowsDriverLinks(root, targets))
	require.Empty(t, fake.order)
	_, err := root.Lstat("missing")
	require.ErrorIs(t, err, fs.ErrNotExist)
	link, err := os.Readlink(filepath.Join(guest, "optional-wof"))
	require.NoError(t, err)
	require.Equal(t, "absent", link)
}

// TestSeparateWindowsDriverLinksRefusesLinkedTargets: an existing required destination that is a link or of another kind
// is refused before the injection writes through it (the protection pass refuses the same objects after it).
func TestSeparateWindowsDriverLinksRefusesLinkedTargets(t *testing.T) {
	for _, tc := range []struct {
		name   string
		target ntfsTarget
		make   func(t *testing.T, guest string)
	}{
		{"file link", ntfsTarget{name: "dest.dll", required: true, existed: true}, func(t *testing.T, guest string) {
			t.Helper()
			require.NoError(t, os.Symlink("other.dll", filepath.Join(guest, "dest.dll")))
		}},
		{"dangling link", ntfsTarget{name: "dest.dll", required: true, existed: true}, func(t *testing.T, guest string) {
			t.Helper()
			require.NoError(t, os.Symlink("absent", filepath.Join(guest, "dest.dll")))
		}},
		{"folder at a file", ntfsTarget{name: "dest.dll", required: true, existed: true}, func(t *testing.T, guest string) {
			t.Helper()
			writeGuest(t, guest, "dest.dll/")
		}},
		{"folder link", ntfsTarget{name: "dest", dir: true, required: true, existed: true}, func(t *testing.T, guest string) {
			t.Helper()
			require.NoError(t, os.Symlink("real", filepath.Join(guest, "dest")))
		}},
		{"file at a folder", ntfsTarget{name: "dest", dir: true, required: true, existed: true}, func(t *testing.T, guest string) {
			t.Helper()
			writeGuest(t, guest, "dest")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			guest := t.TempDir()
			writeGuest(t, guest, "other.dll", "real/")
			useFakeNTFS(t, guest)
			tc.make(t, guest)
			err := separateWindowsDriverLinks(driverTestRoot(t, guest), []ntfsTarget{tc.target})
			require.ErrorContains(t, err, "unexpected file type")
			require.Equal(t, "x", driverTestContents(t, filepath.Join(guest, "other.dll")))
		})
	}
}

func TestSeparateWindowsDriverLinksFailure(t *testing.T) {
	for _, tc := range []struct {
		fault   string
		message string
		cause   error
	}{
		{"open", "changed while it was opened", nil},
		{"read", "Failed to read", unix.EIO},
		{"create", "Failed to create", unix.EACCES},
		{"set", "Failed to set", unix.EOPNOTSUPP},
		{"readback", "Failed to read back", unix.EIO},
		{"verify", "did not read back as written", nil},
		{"short", "Copied 0 of 1", io.ErrShortWrite},
		{"space", "Failed to copy", unix.ENOSPC},
		{"sync", "Failed to sync", unix.EIO},
		{"close", "Failed to close", unix.EIO},
		{"changed", "changed before replacement", nil},
		{"replace", "Failed to replace", unix.EIO},
		{"cleanup", "Failed to set", unix.ENOSPC},
	} {
		t.Run(tc.fault, func(t *testing.T) {
			guest := t.TempDir()
			root := driverTestRoot(t, guest)
			fake := useFakeNTFS(t, guest)
			name, tmp := "disk.sys", ".mm-separate-0"
			path, peer := filepath.Join(guest, name), filepath.Join(guest, "peer")
			before := driverTestPair(t, fake, name, "peer")
			other := filepath.Join(guest, "other")
			require.NoError(t, os.WriteFile(other, []byte("other"), 0o644))
			different := inodeOf(t, other)
			switch tc.fault {
			case "open":
				swapDriverHook(t, &ntfsOpen, func(r *os.Root, _ string) (*os.File, error) {
					return r.Open("other")
				})
			case "read":
				fake.getErr = tc.cause
			case "create":
				swapDriverHook(t, &driverTempOpen, func(_ *os.Root, _ string, flags int, mode os.FileMode) (*os.File, error) {
					require.Equal(t, os.O_CREATE|os.O_EXCL|os.O_RDWR, flags)
					require.Equal(t, os.FileMode(0o600), mode)
					return nil, tc.cause
				})
			case "set":
				fake.setErr = tc.cause
			case "readback", "verify":
				set := ntfsSetxattr
				swapDriverHook(t, &ntfsSetxattr, func(fd int, attr string, data []byte, flags int) error {
					err := set(fd, attr, data, flags)
					fake.getErr = tc.cause
					fake.flip = tc.fault == "verify"
					return err
				})
			case "short", "space":
				swapDriverHook(t, &driverTempCopy, func(_ io.Writer, _ io.Reader) (int64, error) {
					require.Equal(t, ntfsDescriptor(false), fake.acl[inodeOf(t, filepath.Join(guest, tmp))])
					if tc.fault == "short" {
						return 0, nil
					}

					return 0, unix.ENOSPC
				})
			case "sync":
				swapDriverHook(t, &driverTempSync, func(*os.File) error { return unix.EIO })
			case "close", "changed", "cleanup":
				if tc.fault == "cleanup" {
					fake.setErr = unix.ENOSPC
				}

				swapDriverHook(t, &driverTempClose, func(f *os.File) error {
					require.NoError(t, f.Close())
					if tc.fault == "changed" {
						return root.Rename("other", name)
					}

					return unix.EIO
				})
			case "replace":
				swapDriverHook(t, &driverRename, func(_ *os.Root, from, to string) error {
					require.Equal(t, tmp, from)
					require.Equal(t, name, to)
					require.Equal(t, before, inodeOf(t, path))
					return unix.EIO
				})
			}

			targets := []ntfsTarget{{name: name, required: true, existed: true}}
			err := separateWindowsDriverLinks(root, targets)
			require.ErrorContains(t, err, name)
			require.ErrorContains(t, err, tc.message)
			if tc.cause != nil {
				require.ErrorIs(t, err, tc.cause)
			}

			if tc.fault == "cleanup" {
				require.ErrorIs(t, err, unix.EIO)
				require.ErrorContains(t, err, "Failed to close")
			}

			if tc.fault == "changed" {
				require.Equal(t, different, inodeOf(t, path))
				require.Equal(t, "other", driverTestContents(t, path))
			} else {
				require.Equal(t, before, inodeOf(t, path))
				require.Equal(t, "x", driverTestContents(t, path))
			}

			require.Equal(t, before, inodeOf(t, peer))
			require.Equal(t, "x", driverTestContents(t, peer))
			require.Equal(t, ntfsDescriptor(false), fake.acl[before])
			_, err = root.Lstat(tmp)
			require.ErrorIs(t, err, fs.ErrNotExist)
		})
	}
}

func TestSeparateWindowsDriverTemporaryCollision(t *testing.T) {
	guest := t.TempDir()
	root := driverTestRoot(t, guest)
	fake := useFakeNTFS(t, guest)
	name := "Driver/" + strings.Repeat("d", 250)
	before := driverTestPair(t, fake, name, "peer")
	prefix := "Driver/.mm-separate-"
	writeGuest(t, guest, prefix+"0", prefix+"2/", prefix+"5")
	require.NoError(t, os.Link(filepath.Join(guest, "peer"), filepath.Join(guest, prefix+"1")))
	require.NoError(t, os.Symlink(".mm-separate-0", filepath.Join(guest, prefix+"3")))
	require.NoError(t, os.WriteFile(filepath.Join(guest, prefix+"4"), []byte("partial"), 0o600))
	fake.acl[inodeOf(t, filepath.Join(guest, prefix+"5"))] = ntfsDescriptor(false)
	existing := make([]uint64, 0, 6)
	for i := range 6 {
		existing = append(existing, inodeOf(t, filepath.Join(guest, fmt.Sprintf("%s%d", prefix, i))))
	}

	targets := []ntfsTarget{
		{name: name, required: true, existed: true},
		{name: "driver/.MM-SEPARATE-6", required: true},
	}

	require.NoError(t, separateWindowsDriverLinks(root, targets))
	require.NotEqual(t, before, inodeOf(t, filepath.Join(guest, name)))
	require.Equal(t, []string{prefix + "7"}, fake.order)
	for i, ino := range existing {
		require.Equal(t, ino, inodeOf(t, filepath.Join(guest, fmt.Sprintf("%s%d", prefix, i))))
	}

	for _, suffix := range []string{"0", "1", "5"} {
		require.Equal(t, "x", driverTestContents(t, filepath.Join(guest, prefix+suffix)))
	}

	require.Equal(t, "partial", driverTestContents(t, filepath.Join(guest, prefix+"4")))
	require.DirExists(t, filepath.Join(guest, prefix+"2"))
	link, err := os.Readlink(filepath.Join(guest, prefix+"3"))
	require.NoError(t, err)
	require.Equal(t, ".mm-separate-0", link)
	for _, absent := range []string{prefix + "6", prefix + "7", targets[1].name} {
		_, err = root.Lstat(absent)
		require.ErrorIs(t, err, fs.ErrNotExist)
	}

	// Leave only the reserved name available.
	for i := 7; i < 100; i++ {
		writeGuest(t, guest, fmt.Sprintf("%s%d", prefix, i))
	}

	require.NoError(t, os.Link(filepath.Join(guest, name), filepath.Join(guest, "second")))
	current := inodeOf(t, filepath.Join(guest, name))
	require.ErrorIs(t, separateWindowsDriverLinks(root, targets), fs.ErrExist)
	require.Equal(t, current, inodeOf(t, filepath.Join(guest, name)))
	require.Equal(t, []string{prefix + "7"}, fake.order)
}

func TestSeparateWindowsDriverLargeDescriptor(t *testing.T) {
	guest := t.TempDir()
	root := driverTestRoot(t, guest)
	fake := useFakeNTFS(t, guest)
	old := driverTestPair(t, fake, "disk.sys", "peer")
	descriptor := bytes.Repeat([]byte{1, 2, 3}, 2048)
	fake.acl[old] = descriptor
	targets := []ntfsTarget{{name: "disk.sys", required: true, existed: true}}
	require.NoError(t, separateWindowsDriverLinks(root, targets))
	current := inodeOf(t, filepath.Join(guest, "disk.sys"))
	require.NotEqual(t, old, current)
	require.Equal(t, descriptor, fake.acl[current])

	f, _, err := openNTFSObject(root, "disk.sys", false)
	require.NoError(t, err)
	defer func() { _ = f.Close() }()

	fake.flip = true
	require.ErrorContains(t, writeNTFSDescriptor(f, "disk.sys", descriptor), "did not read back as written")
}

func TestPrepareWindowsDriverRoutes(t *testing.T) {
	for _, version := range []string{"2k25", "2k8", "2k8R2", "2k3", "xp"} {
		t.Run(version, func(t *testing.T) {
			guest, media := newWindowsDriverFixture(t, version, "amd64")
			fake := useFakeNTFS(t, guest)
			source := filepath.Join(media, "viostor", version, "amd64")
			writeGuest(t, source, "nested/helper.dat", "symbols.pdb", "disk.inf", "disk.cat", "disk.dll",
				"tool.exe", "disk.sys", "viosocksvc.exe", "viosocklib_x64.dll", "viosocklib_x86.dll")
			inf := "wInDoWs/iNf/"
			system := "wInDoWs/sYsTeM32/"
			repo := system + "dRiVeRsToRe/fIlErEpOsItOrY/"
			fallback := version == "xp" || version == "2k3"
			if fallback {
				repo = inf
			}

			pkg := repo + windows.Drivers["viostor"].PackageName + "/"
			names := []string{
				testDriverOEM + "/viostor/nested/helper.dat", testDriverOEM + "/viostor/symbols.pdb",
				pkg + "disk.inf", pkg + "disk.cat", pkg + "disk.dll", pkg + "tool.exe", pkg + "disk.sys",
				inf + "oem-disk.inf", system + "dRiVeRs/disk.dll", system + "dRiVeRs/disk.sys",
				system + "viosocksvc.exe", system + "viosocklib.dll", "wInDoWs/sYsWoW64/viosocklib.dll",
			}

			if slices.Contains(windows.LegacyWindowsVersions, version) {
				names = append(names, inf+"disk.dll", inf+"disk.sys")
			}

			for i, name := range names {
				driverTestPair(t, fake, name, fmt.Sprintf("peer%d", i))
			}

			log := "wInDoWs/setupapi.log.old"
			if fallback {
				driverTestPair(t, fake, log, "log-peer")
			}

			fake.acl[inodeOf(t, filepath.Join(guest, "Program Files"))] = ntfsDescriptor(true)
			targets, err := deriveWindowsDriverManifest(guest, media, version, "amd64")
			require.NoError(t, err)
			targets, err = prepareWindowsDriverDestinations(guest, media, version, "amd64", targets)
			require.NoError(t, err)
			for i, name := range names {
				target := driverTestTarget(t, targets, name)
				require.True(t, target.required && target.existed && !target.dir, "%s", name)
				peer := filepath.Join(guest, fmt.Sprintf("peer%d", i))
				require.NotEqual(t, inodeOf(t, peer), inodeOf(t, filepath.Join(guest, name)), "%s", name)
			}

			require.Len(t, fake.order, len(names))
			if fallback {
				target := driverTestTarget(t, targets, log)
				require.True(t, target.existed && !target.required)
				require.Equal(t, inodeOf(t, filepath.Join(guest, "log-peer")), inodeOf(t, filepath.Join(guest, log)))
			}
		})
	}
}

func TestPrepareWindowsDriverThenCopyAndProtect(t *testing.T) {
	guest, media := newWindowsDriverFixture(t, "2k25", "amd64")
	fake := useFakeNTFS(t, guest)
	name := "wInDoWs/sYsTeM32/dRiVeRs/disk.sys"
	peer := "wInDoWs/Untargeted/disk.sys"
	writeGuest(t, guest, "wInDoWs/Untargeted/")
	before := driverTestPair(t, fake, name, peer)
	source := filepath.Join(media, "viostor/2k25/amd64/disk.sys")
	require.NoError(t, os.WriteFile(source, []byte("injected"), 0o644))
	targets, err := deriveWindowsDriverManifest(guest, media, "2k25", "amd64")
	require.NoError(t, err)
	targets, err = prepareWindowsDriverDestinations(guest, media, "2k25", "amd64", targets)
	require.NoError(t, err)
	path := filepath.Join(guest, name)
	after := inodeOf(t, path)
	require.NotEqual(t, before, after)
	require.Equal(t, "x", driverTestContents(t, path))
	require.Equal(t, ntfsDescriptor(false), fake.acl[after])
	for _, target := range targets {
		dest := filepath.Join(guest, target.name)
		if target.dir {
			require.NoError(t, os.MkdirAll(dest, 0o755))
			continue
		}

		require.NoError(t, shared.Copy(source, dest))
	}

	require.NoError(t, protectWindowsDriverArtifacts(guest, targets))
	require.Equal(t, "injected", driverTestContents(t, path))
	require.Equal(t, driverNTFSDescriptor(false), fake.acl[inodeOf(t, path)])
	require.Equal(t, before, inodeOf(t, filepath.Join(guest, peer)))
	require.Equal(t, "x", driverTestContents(t, filepath.Join(guest, peer)))
	require.Equal(t, ntfsDescriptor(false), fake.acl[before])
}

// Keep each top-level statement together, including its nested blocks.
func driverTestStatements(t *testing.T, path, name string) []string {
	t.Helper()

	src, err := os.ReadFile(path)
	require.NoError(t, err)
	files := token.NewFileSet()
	file, err := parser.ParseFile(files, path, src, parser.SkipObjectResolution)
	require.NoError(t, err)
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Name.Name != name {
			continue
		}

		var statements []string
		for _, stmt := range fn.Body.List {
			start := files.Position(stmt.Pos()).Offset
			end := files.Position(stmt.End()).Offset
			statements = append(statements, strings.Join(strings.Fields(string(src[start:end])), " "))
		}

		return statements
	}

	t.Fatalf("Missing function %q", name)
	return nil
}

func TestInjectDriversPreparationOrder(t *testing.T) {
	body := driverTestStatements(t, "windows.go", "injectDriversHelper")
	start := slices.Index(body, "span := stagelog.Begin(ctx, stagelog.DriverInject)")
	require.GreaterOrEqual(t, start, 3)
	require.Contains(t, body[start-3], "targets, err := deriveWindowsDriverManifest(")
	require.Contains(t, body[start-2], "if err != nil { return nil, err }")
	recovery := body[start-1]
	require.True(t, strings.HasPrefix(recovery, "if recoveryExists {"))
	require.Contains(t, recovery, "err = injectProtectedWIM(")
	require.Contains(t, recovery, "windowsArchitecture) span.End(err) if err != nil { return nil,")
	main := body[start:]
	require.Len(t, main, 7)
	require.Contains(t, main[1], "targets, err = prepareWindowsDriverDestinations(")
	require.Contains(t, main[1], "windowsMainMountPath, driversMountPath, windowsVersion, windowsArchitecture, targets")
	require.Contains(t, main[2], "if err != nil { span.End(err) return nil, fmt.Errorf(")
	require.NotContains(t, main[2], "InjectDrivers(")
	require.Equal(t, "err = repackUtil.InjectDrivers(windowsMainMountPath, driversMountPath)", main[3])
	require.Equal(t, "span.End(err)", main[4])
	require.Contains(t, main[5], "if err != nil { return nil, fmt.Errorf(")
	require.Equal(t, "return targets, nil", main[6])

	prep := driverTestStatements(t, "windows_driver_names.go", "prepareWindowsDriverDestinations")
	align := slices.Index(prep, "changed, err := alignWindowsDriverCase(root, targets)")
	require.GreaterOrEqual(t, align, 0)
	steps := prep[align:]
	require.Len(t, steps, 6)
	require.Equal(t, "if err != nil { return nil, err }", steps[1])
	require.Contains(t, steps[2], "if changed { targets, err = deriveWindowsDriverManifest(guestPath, driverPath, version, architecture) if err != nil { return nil,")
	require.Equal(t, "err = separateWindowsDriverLinks(root, targets)", steps[3])
	require.Equal(t, "if err != nil { return nil, err }", steps[4])
	require.Equal(t, "return targets, nil", steps[5])
}
