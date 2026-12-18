package worker

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"
)

const (
	// ntfsACLAttr is the ntfs-3g extended attribute that holds the NTFS security descriptor of a file or folder.
	ntfsACLAttr = "system.ntfs_acl"

	// ntfsDOSNameAttr is the ntfs-3g extended attribute that holds the short (8.3) name of a file.
	ntfsDOSNameAttr = "system.ntfs_dos_name"
)

// The ntfs-3g calls and the open, replaceable in tests (the test file systems refuse system.ntfs_acl).
var (
	ntfsSetxattr = unix.Fsetxattr
	ntfsGetxattr = unix.Fgetxattr
	ntfsOpen     = func(root *os.Root, name string) (*os.File, error) { return root.Open(name) }
)

// windowsFirstBootFiles are the files the worker writes into the root of the Windows volume for the first boot.
var windowsFirstBootFiles = []string{
	"migration-manager-first-boot.ps1",
	"migration-manager-virtio-assign-diskcfg.ps1",
	"migration_manager_disk_ids",
	"migration-manager-virtio-assign-netcfg.ps1",
	"migration_manager_nics",
	"migration_manager_old_guids",
}

// ntfsDescriptor returns the self-relative security descriptor O:BAG:SYD:P(A;;FA;;;SY)(A;;FA;;;BA), with both entries
// inherited by files and subfolders (OICI) for a folder.
func ntfsDescriptor(dir bool) []byte {
	flags := byte(0x00)
	if dir {
		flags = 0x03 // OBJECT_INHERIT_ACE | CONTAINER_INHERIT_ACE
	}

	return []byte{
		// Revision 1; control SE_SELF_RELATIVE | SE_DACL_PROTECTED | SE_DACL_PRESENT; owner at 20, group at 36, no SACL,
		// DACL at 48.
		0x01, 0x00, 0x04, 0x90, 0x14, 0, 0, 0, 0x24, 0, 0, 0, 0, 0, 0, 0, 0x30, 0, 0, 0,
		// Owner S-1-5-32-544 (Administrators).
		0x01, 0x02, 0, 0, 0, 0, 0, 0x05, 0x20, 0, 0, 0, 0x20, 0x02, 0, 0,
		// Group S-1-5-18 (SYSTEM).
		0x01, 0x01, 0, 0, 0, 0, 0, 0x05, 0x12, 0, 0, 0,
		// DACL revision 2, 52 bytes, two entries.
		0x02, 0x00, 0x34, 0x00, 0x02, 0x00, 0x00, 0x00,
		// ACCESS_ALLOWED, FILE_ALL_ACCESS, S-1-5-18.
		0x00, flags, 0x14, 0x00, 0xff, 0x01, 0x1f, 0x00, 0x01, 0x01, 0, 0, 0, 0, 0, 0x05, 0x12, 0, 0, 0,
		// ACCESS_ALLOWED, FILE_ALL_ACCESS, S-1-5-32-544.
		0x00, flags, 0x18, 0x00, 0xff, 0x01, 0x1f, 0x00, 0x01, 0x02, 0, 0, 0, 0, 0, 0x05, 0x20, 0, 0, 0, 0x20, 0x02, 0, 0,
	}
}

// protectWindowsArtifacts gives the files and folders the worker wrote for the first boot a descriptor that allows only
// SYSTEM and Administrators. ntfs-3g gives every object it creates owner Administrators and Everyone full control and
// does not inherit a parent DACL, so this runs once after the last write.
func protectWindowsArtifacts(guestPath string) error {
	root, err := os.OpenRoot(guestPath)
	if err != nil {
		return fmt.Errorf("Failed to open guest filesystem: %w", err)
	}

	defer func() { _ = root.Close() }()

	for _, name := range windowsFirstBootFiles {
		err := protectNTFSIfPresent(root, name, false)
		if err != nil {
			return err
		}
	}

	agentConfig := filepath.Join("Program Files", "Incus-Agent", "incus-agent.yml")
	present, err := ntfsPresent(root, agentConfig)
	if err != nil {
		return err
	}

	if present {
		for _, step := range []struct {
			name string
			dir  bool
		}{{filepath.Dir(agentConfig), true}, {agentConfig, false}} {
			err := protectNTFSObject(root, step.name, step.dir, ntfsDescriptor(step.dir))
			if err != nil {
				return err
			}
		}
	}

	tree := filepath.Join("AppData", logDir)
	present, err = ntfsPresent(root, tree)
	if err != nil {
		return err
	}

	if !present {
		return nil
	}

	err = fs.WalkDir(root.FS(), tree, func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}

		dir := name == tree || entry.IsDir()

		return protectNTFSObject(root, name, dir, ntfsDescriptor(dir))
	})
	if err != nil {
		return fmt.Errorf("Failed to protect %q: %w", tree, err)
	}

	// The first-boot runner protects C:\AppData only while it holds nothing but the log folder, and only after the
	// folder: the same rule here keeps other content of C:\AppData unchanged. The log folder exists here, so a single
	// entry is the log folder.
	entries, err := fs.ReadDir(root.FS(), "AppData")
	if err != nil {
		return fmt.Errorf("Failed to read %q: %w", "AppData", err)
	}

	if len(entries) == 1 {
		return protectNTFSObject(root, "AppData", true, ntfsDescriptor(true))
	}

	return nil
}

// ntfsPresent reports whether name exists, without following a link at its end. Its folders are checked from the
// outermost one first, so a link among them is refused also when name does not exist.
func ntfsPresent(root *os.Root, name string) (bool, error) {
	present, err := ntfsFolders(root, name)
	if err != nil || !present {
		return false, err
	}

	_, err = root.Lstat(name)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}

	if err != nil {
		return false, fmt.Errorf("Failed to inspect %q: %w", name, err)
	}

	return true, nil
}

// ntfsFolders checks the folders of name from the outermost one: a link (ntfs-3g shows a junction as a symbolic link)
// or another file type is an error, and a missing folder reports false.
func ntfsFolders(root *os.Root, name string) (bool, error) {
	folder := ""
	for _, part := range strings.Split(filepath.Dir(name), string(filepath.Separator)) {
		if part == "." {
			break
		}

		folder = filepath.Join(folder, part)
		info, err := root.Lstat(folder)
		if errors.Is(err, fs.ErrNotExist) {
			return false, nil
		}

		if err != nil {
			return false, fmt.Errorf("Failed to inspect %q: %w", folder, err)
		}

		if !info.IsDir() {
			return false, fmt.Errorf("Refusing to protect %q: %q is not a folder", name, folder)
		}
	}

	return true, nil
}

func protectNTFSIfPresent(root *os.Root, name string, dir bool) error {
	present, err := ntfsPresent(root, name)
	if err != nil || !present {
		return err
	}

	return protectNTFSObject(root, name, dir, ntfsDescriptor(dir))
}

// openNTFSObject checks the type and identity of an object before any descriptor access.
func openNTFSObject(root *os.Root, name string, dir bool) (*os.File, os.FileInfo, error) {
	info, err := root.Lstat(name)
	if err != nil {
		return nil, nil, fmt.Errorf("Failed to inspect %q: %w", name, err)
	}

	if dir && !info.IsDir() || !dir && !info.Mode().IsRegular() {
		return nil, nil, fmt.Errorf("Refusing to protect %q: unexpected file type %q", name, info.Mode().Type().String())
	}

	f, err := ntfsOpen(root, name)
	if err != nil {
		return nil, nil, fmt.Errorf("Failed to open %q: %w", name, err)
	}

	opened, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, nil, fmt.Errorf("Failed to inspect %q: %w", name, err)
	}

	if !os.SameFile(info, opened) {
		_ = f.Close()
		return nil, nil, fmt.Errorf("Refusing to protect %q: it changed while it was opened", name)
	}

	return f, opened, nil
}

// protectNTFSObject writes the protected descriptor to one file or folder and reads it back. A link (ntfs-3g shows a
// junction as a symbolic link) at its end, another file type or a file without exactly one name is refused, so the
// descriptor never lands on another object. The callers check the folders: ntfsPresent for the fixed names, and the
// walk of the log folder does not enter a link.
func protectNTFSObject(root *os.Root, name string, dir bool, want []byte) error {
	f, opened, err := openNTFSObject(root, name, dir)
	if err != nil {
		return err
	}

	defer func() { _ = f.Close() }()

	if !dir {
		single, err := ntfsSingleName(f, opened)
		if err != nil {
			return fmt.Errorf("Failed to count the names of %q: %w", name, err)
		}

		if !single {
			return fmt.Errorf("Refusing to protect %q: the file does not have exactly one name", name)
		}
	}

	return writeNTFSDescriptor(f, name, want)
}

func writeNTFSDescriptor(f *os.File, name string, want []byte) error {
	err := ntfsSetxattr(int(f.Fd()), ntfsACLAttr, want, 0)
	if err != nil {
		return fmt.Errorf("Failed to set the security descriptor of %q: %w", name, err)
	}

	got := make([]byte, max(4096, len(want)))
	n, err := ntfsGetxattr(int(f.Fd()), ntfsACLAttr, got)
	if err != nil {
		return fmt.Errorf("Failed to read back the security descriptor of %q: %w", name, err)
	}

	if !bytes.Equal(got[:n], want) {
		return fmt.Errorf("The security descriptor of %q did not read back as written", name)
	}

	return nil
}

// ntfsSingleName reports whether an open file has one name. ntfs-3g reports a short (8.3) name for a file that has one:
// when the short name differs from the file's name, Windows stored it as a second name record, which ntfs-3g counts as
// a link (link count 2, one name); when the file's own name is a valid short name, it is the same record (link count 1).
func ntfsSingleName(f *os.File, info os.FileInfo) (bool, error) {
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return false, errors.New("No link count")
	}

	dos := make([]byte, 64)
	n, err := ntfsGetxattr(int(f.Fd()), ntfsDOSNameAttr, dos)
	if errors.Is(err, unix.ENODATA) || (err == nil && strings.EqualFold(string(dos[:n]), info.Name())) {
		return stat.Nlink == 1, nil
	}

	if err != nil {
		return false, err
	}

	return stat.Nlink == 2, nil
}
