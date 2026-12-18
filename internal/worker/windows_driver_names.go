package worker

import (
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
)

// Tests replace these operations to exercise filesystem failures.
var (
	driverReadDir   = (*os.File).ReadDir
	driverRename    = (*os.Root).Rename
	driverTempOpen  = (*os.Root).OpenFile
	driverTempCopy  = io.Copy
	driverTempSync  = (*os.File).Sync
	driverTempClose = (*os.File).Close

	// driverTempName names the temporary of one attempt. The name is random, so guest content cannot occupy every
	// name in advance and make the separation fail.
	driverTempName = func(int) string { return ".mm-separate-" + rand.Text() }
)

// prepareWindowsDriverDestinations makes the driver injection write only its own objects (#419, #426). A folder below
// Program Files/Virtio-Win whose name differs from the injection's only in case gets the injection's name, and an
// existing destination file with more than one name gets its own copy. It returns the targets as they are right
// before the injection.
func prepareWindowsDriverDestinations(guestPath, driverPath, version, architecture string, targets []ntfsTarget) ([]ntfsTarget, error) {
	root, err := os.OpenRoot(guestPath)
	if err != nil {
		return nil, fmt.Errorf("Failed to open guest filesystem: %w", err)
	}

	defer func() { _ = root.Close() }()

	changed, err := alignWindowsDriverCase(root, targets)
	if err != nil {
		return nil, err
	}

	// A rename can expose files missing from the original inventory.
	if changed {
		targets, err = deriveWindowsDriverManifest(guestPath, driverPath, version, architecture)
		if err != nil {
			return nil, fmt.Errorf("Failed to refresh Windows driver manifest: %w", err)
		}
	}

	err = separateWindowsDriverLinks(root, targets)
	if err != nil {
		return nil, err
	}

	return targets, nil
}

// asciiEqualFold compares two names without ASCII case only. NTFS compares names through its own upcase table, which
// does not fold every non-ASCII letter that strings.EqualFold folds (the Kelvin sign and k, the long s and s): the
// input and driver names are ASCII, so an ASCII comparison never matches a name that Windows keeps apart.
func asciiEqualFold(a string, b string) bool {
	if len(a) != len(b) {
		return false
	}

	for i := range len(a) {
		x, y := a[i], b[i]
		if 'A' <= x && x <= 'Z' {
			x += 'a' - 'A'
		}

		if 'A' <= y && y <= 'Z' {
			y += 'a' - 'A'
		}

		if x != y {
			return false
		}
	}

	return true
}

// alignWindowsDriverCase renames each existing folder below Program Files/Virtio-Win whose name matches a target folder
// only without case (the virtio-win MSI writes Viostor, the injection viostor). ntfs-3g looks names up with case, so
// the injection would otherwise create a second folder that Windows cannot tell apart from the first. An unclear or
// unsafe candidate stays as it is, and the injection writes its own folder, as before.
func alignWindowsDriverCase(root *os.Root, targets []ntfsTarget) (bool, error) {
	const oem = "Program Files/Virtio-Win"

	changed := false
	for _, target := range targets {
		wanted := target.name
		if !target.dir || wanted != oem && !strings.HasPrefix(wanted, oem+"/") {
			continue
		}

		old, before, err := windowsDriverCaseCandidate(root, wanted, targets)
		if err != nil {
			slog.Warn("Skipping Windows driver folder case change", slog.String("path", wanted), slog.Any("err", err))
			continue
		}

		if old == "" {
			continue
		}

		err = driverRename(root, old, wanted)
		if err != nil {
			current, oldErr := root.Lstat(old)
			_, newErr := root.Lstat(wanted)
			same := oldErr == nil && current.IsDir() && os.SameFile(before, current)
			if !same || !errors.Is(newErr, fs.ErrNotExist) {
				return changed, fmt.Errorf("Failed to rename %q to %q: %w (same folder: %t, old lookup: %v, new lookup: %v)", old, wanted, err, same, oldErr, newErr)
			}

			slog.Warn("Failed to rename Windows driver folder", slog.String("from", old), slog.String("to", wanted), slog.Any("err", err))
			continue
		}

		changed = true
		slog.Info("Renamed Windows driver folder", slog.String("from", old), slog.String("to", wanted))
	}

	return changed, nil
}

func windowsDriverCaseCandidate(root *os.Root, wanted string, targets []ntfsTarget) (string, os.FileInfo, error) {
	present, err := ntfsFolders(root, wanted)
	if err != nil || !present {
		return "", nil, err
	}

	_, err = root.Lstat(wanted)
	if !errors.Is(err, fs.ErrNotExist) {
		return "", nil, err
	}

	parent, base := filepath.Dir(wanted), filepath.Base(wanted)
	for _, other := range targets {
		if other.name != wanted && filepath.Dir(other.name) == parent && asciiEqualFold(filepath.Base(other.name), base) {
			return "", nil, fmt.Errorf("Conflicting manifest spelling %q", other.name)
		}
	}

	dir, _, err := openNTFSObject(root, parent, true)
	if err != nil {
		return "", nil, err
	}

	// Read the folder in batches: guest content decides its size.
	old := ""
	matches := 0
	for {
		entries, err := driverReadDir(dir, 1024)
		for _, entry := range entries {
			if asciiEqualFold(entry.Name(), base) {
				old = filepath.Join(parent, entry.Name())
				matches++
			}
		}

		if errors.Is(err, io.EOF) {
			break
		}

		if err != nil {
			_ = dir.Close()
			return "", nil, fmt.Errorf("Failed to list %q: %w", parent, err)
		}
	}

	_ = dir.Close()

	if matches == 0 {
		return "", nil, nil
	}

	if matches > 1 {
		return "", nil, fmt.Errorf("Found %d matching names in %q", matches, parent)
	}

	info, err := root.Lstat(old)
	if err != nil {
		return "", nil, err
	}

	if !info.IsDir() {
		return "", nil, fmt.Errorf("%q is not a folder", old)
	}

	// Check only destinations that the new spelling would expose.
	for _, target := range targets {
		suffix, below := strings.CutPrefix(target.name, wanted+"/")
		if !below {
			continue
		}

		mapped := filepath.Join(old, suffix)
		leaf, err := inspectWindowsDriverTarget(root, mapped)
		if err != nil {
			return "", nil, err
		}

		if leaf == nil {
			continue
		}

		if target.dir && !leaf.IsDir() || !target.dir && !leaf.Mode().IsRegular() {
			return "", nil, fmt.Errorf("Unexpected file type at %q", mapped)
		}
	}

	return old, info, nil
}

// A missing parent or leaf gives a nil result.
func inspectWindowsDriverTarget(root *os.Root, name string) (os.FileInfo, error) {
	present, err := ntfsFolders(root, name)
	if err != nil || !present {
		return nil, err
	}

	info, err := root.Lstat(name)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}

	return info, err
}

// separateWindowsDriverLinks gives each existing destination file with more than one name its own copy. The injection
// opens its destinations with truncation, which would otherwise also change the file's other names, for example the
// file in Windows' own driver store package. An existing destination that is a link or of another kind is refused
// first.
func separateWindowsDriverLinks(root *os.Root, targets []ntfsTarget) error {
	for _, target := range targets {
		if !target.required || !target.existed {
			continue
		}

		// The protection pass after the injection refuses an existing destination that is a link or of another kind;
		// refuse it here, before the injection writes through it.
		info, err := inspectWindowsDriverTarget(root, target.name)
		if err != nil {
			return fmt.Errorf("Failed to inspect Windows driver destination %q: %w", target.name, err)
		}

		if info != nil && (target.dir && !info.IsDir() || !target.dir && !info.Mode().IsRegular()) {
			return fmt.Errorf("Refusing Windows driver destination %q: unexpected file type %q", target.name, info.Mode().Type().String())
		}

		if target.dir {
			continue
		}

		err = separateWindowsDriverFile(root, target.name, targets)
		if err != nil {
			return fmt.Errorf("Failed to separate Windows driver destination %q: %w", target.name, err)
		}
	}

	return nil
}

func separateWindowsDriverFile(root *os.Root, name string, targets []ntfsTarget) error {
	info, err := inspectWindowsDriverTarget(root, name)
	if err != nil || info == nil || !info.Mode().IsRegular() {
		return err
	}

	stat, ok := info.Sys().(*syscall.Stat_t)
	if ok && stat.Nlink == 1 {
		return nil
	}

	f, opened, err := openNTFSObject(root, name, false)
	if err != nil {
		return err
	}

	defer func() { _ = f.Close() }()

	single, err := ntfsSingleName(f, opened)
	if err != nil {
		return fmt.Errorf("Failed to count the names of %q: %w", name, err)
	}

	if single {
		return nil
	}

	descriptor, err := readNTFSDescriptor(f, name)
	if err != nil {
		return err
	}

	return replaceWindowsDriverLink(root, name, f, opened, descriptor, targets)
}

// createWindowsDriverTemp creates a new temporary file next to name. It never reuses or removes an existing entry: an
// interrupted earlier attempt or the guest itself may own one with the same name.
func createWindowsDriverTemp(root *os.Root, name string, targets []ntfsTarget) (*os.File, string, error) {
	parent := filepath.Dir(name)
	for i := range 100 {
		tmp := filepath.Join(parent, driverTempName(i))
		reserved := slices.ContainsFunc(targets, func(target ntfsTarget) bool {
			return asciiEqualFold(tmp, target.name)
		})
		if reserved {
			continue
		}

		f, err := driverTempOpen(root, tmp, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
		if errors.Is(err, fs.ErrExist) {
			continue
		}

		if err != nil {
			return nil, "", fmt.Errorf("Failed to create %q: %w", tmp, err)
		}

		return f, tmp, nil
	}

	return nil, "", fmt.Errorf("No free temporary name in %q after 100 attempts: %w", parent, fs.ErrExist)
}

// replaceWindowsDriverLink copies the descriptor and the bytes of the open file into a new file and renames it over
// name. Until the rename, name is the unchanged file; after it, name has its own copy and the other names keep the old
// file.
func replaceWindowsDriverLink(root *os.Root, name string, original *os.File, opened os.FileInfo, descriptor []byte, targets []ntfsTarget) (err error) {
	tmpFile, tmp, err := createWindowsDriverTemp(root, name, targets)
	if err != nil {
		return err
	}

	defer func() {
		if tmpFile != nil {
			closeErr := driverTempClose(tmpFile)
			if closeErr != nil {
				err = errors.Join(err, fmt.Errorf("Failed to close %q: %w", tmp, closeErr))
			}
		}

		if tmp != "" {
			removeErr := root.Remove(tmp)
			if removeErr != nil {
				err = errors.Join(err, fmt.Errorf("Failed to remove %q: %w", tmp, removeErr))
			}
		}
	}()

	err = writeNTFSDescriptor(tmpFile, tmp, descriptor)
	if err != nil {
		return err
	}

	n, err := driverTempCopy(tmpFile, original)
	if err != nil {
		return fmt.Errorf("Failed to copy to %q: %w", tmp, err)
	}

	if n != opened.Size() {
		return fmt.Errorf("Copied %d of %d bytes to %q: %w", n, opened.Size(), tmp, io.ErrShortWrite)
	}

	err = driverTempSync(tmpFile)
	if err != nil {
		return fmt.Errorf("Failed to sync %q: %w", tmp, err)
	}

	err = driverTempClose(tmpFile)
	tmpFile = nil
	if err != nil {
		return fmt.Errorf("Failed to close %q: %w", tmp, err)
	}

	current, err := root.Lstat(name)
	if err != nil {
		return fmt.Errorf("Failed to recheck %q: %w", name, err)
	}

	if !current.Mode().IsRegular() || !os.SameFile(opened, current) {
		return fmt.Errorf("Destination %q changed before replacement", name)
	}

	err = driverRename(root, tmp, name)
	if err != nil {
		return fmt.Errorf("Failed to replace %q with %q: %w", name, tmp, err)
	}

	tmp = ""
	slog.Info("Separated Windows driver file from its other names", slog.String("path", name))

	return nil
}
