//go:build linux

package nbdkit

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"
)

// errNoLibrary means that the process maps no VixDiskLib file, for example because nbdkit already exited.
var errNoLibrary = errors.New("no mapped VixDiskLib library found")

// LoadedLibrary returns the VixDiskLib file that the running nbdkit process mapped.
func (s *NbdkitServer) LoadedLibrary() (MappedLibrary, error) {
	pid := s.cmd.Process.Pid
	maps, err := os.ReadFile(fmt.Sprintf("/proc/%d/maps", pid))
	if err != nil {
		return MappedLibrary{}, fmt.Errorf("Failed to read the mappings of nbdkit PID %d, it may have exited: %w", pid, err)
	}

	m, err := parseMappedLibrary(string(maps))
	if errors.Is(err, errNoLibrary) {
		return MappedLibrary{}, fmt.Errorf("nbdkit PID %d has no VixDiskLib library mapped, it may have exited: %w", pid, err)
	}

	if err != nil {
		return MappedLibrary{}, fmt.Errorf("%w: nbdkit PID %d: %w", ErrLibraryIdentity, pid, err)
	}

	m.PID = pid

	// Hash the file through the descriptor whose device and inode match the mapping.
	f, err := os.Open(m.Path)
	if err != nil {
		return MappedLibrary{}, fmt.Errorf("%w: %w", ErrLibraryIdentity, err)
	}

	defer func() { _ = f.Close() }()

	info, err := f.Stat()
	if err != nil {
		return MappedLibrary{}, fmt.Errorf("%w: %w", ErrLibraryIdentity, err)
	}

	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok || !info.Mode().IsRegular() || uint64(st.Dev) != m.Device || st.Ino != m.Inode {
		return MappedLibrary{}, fmt.Errorf("%w: mapped library %q does not match the opened file", ErrLibraryIdentity, m.Path)
	}

	m.SHA256, err = hashFile(f)
	if err != nil {
		return MappedLibrary{}, fmt.Errorf("%w: %w", ErrLibraryIdentity, err)
	}

	return m, nil
}

// parseMappedLibrary finds the single VixDiskLib file in the content of /proc/<pid>/maps.
func parseMappedLibrary(maps string) (MappedLibrary, error) {
	type mapped struct {
		lib  MappedLibrary
		exec bool
	}

	found := map[[2]uint64]*mapped{}
	for _, line := range strings.Split(maps, "\n") {
		// Fields: address, perms, offset, device, inode, then the path, which may contain spaces.
		var fields [5]string
		rest := line
		for i := range fields {
			fields[i], rest, _ = strings.Cut(strings.TrimLeft(rest, " "), " ")
		}

		path := strings.TrimLeft(rest, " ")
		if !strings.HasPrefix(filepath.Base(path), "libvixDiskLib.so") {
			continue
		}

		if strings.HasSuffix(path, " (deleted)") {
			return MappedLibrary{}, fmt.Errorf("mapped library %q was deleted", path)
		}

		major, minor, ok := strings.Cut(fields[3], ":")
		if !ok {
			return MappedLibrary{}, fmt.Errorf("invalid device %q in maps line %q", fields[3], line)
		}

		maj, err := strconv.ParseUint(major, 16, 32)
		if err != nil {
			return MappedLibrary{}, fmt.Errorf("invalid device %q in maps line %q", fields[3], line)
		}

		mnr, err := strconv.ParseUint(minor, 16, 32)
		if err != nil {
			return MappedLibrary{}, fmt.Errorf("invalid device %q in maps line %q", fields[3], line)
		}

		inode, err := strconv.ParseUint(fields[4], 10, 64)
		if err != nil {
			return MappedLibrary{}, fmt.Errorf("invalid inode %q in maps line %q", fields[4], line)
		}

		key := [2]uint64{unix.Mkdev(uint32(maj), uint32(mnr)), inode}
		entry, ok := found[key]
		if !ok {
			entry = &mapped{lib: MappedLibrary{Path: path, Device: key[0], Inode: inode}}
			found[key] = entry
		}

		if strings.Contains(fields[1], "x") {
			entry.exec = true
		}
	}

	if len(found) == 0 {
		return MappedLibrary{}, errNoLibrary
	}

	if len(found) > 1 {
		return MappedLibrary{}, fmt.Errorf("%d VixDiskLib libraries mapped, expected one", len(found))
	}

	for _, entry := range found {
		if !entry.exec {
			return MappedLibrary{}, fmt.Errorf("mapped library %q has no executable mapping", entry.lib.Path)
		}

		return entry.lib, nil
	}

	return MappedLibrary{}, nil
}
