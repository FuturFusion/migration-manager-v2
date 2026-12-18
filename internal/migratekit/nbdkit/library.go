package nbdkit

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/FuturFusion/migration-manager/shared/api"
)

// Pinned OpenVDDK runtime kit in the worker image; keep in step with worker/mkosi.conf.d/12-openvddk.sh.
const (
	OpenVDDKVersion       = "0.7.6"
	OpenVDDKCommit        = "bbfde2bf3776"
	OpenVDDKPath          = "/usr/lib/openvddk/0.7.6"
	OpenVDDKLibrarySHA256 = "0ee1984a15adf9c8935612467928aec699f98f44fb3e3fc1e2effbf91ffd514f"
)

// ErrLibraryIdentity marks a loaded disk library that is not the selected one.
var ErrLibraryIdentity = errors.New("Disk library identity check failed")

// libraryNames are the supported VixDiskLib files of an installation, in the load order of nbdkit's VDDK plugin.
var libraryNames = []string{"lib64/libvixDiskLib.so.8", "lib64/libvixDiskLib.so.7", "lib64/libvixDiskLib.so.6"}

// DiskLibrary identifies the VixDiskLib installation that nbdkit loads.
type DiskLibrary struct {
	Provider            api.DiskLibrary
	Root                string
	ExpectedSHA256      string
	ArtifactUUID        uuid.UUID
	ArtifactLastUpdated time.Time
}

// MappedLibrary is the VixDiskLib file mapped by a running nbdkit process.
type MappedLibrary struct {
	PID    int
	Path   string
	Device uint64
	Inode  uint64
	SHA256 string
}

// LibraryCandidates returns the resolved supported libraries of an installation root.
func LibraryCandidates(root string) ([]string, error) {
	realRoot, err := filepath.EvalSymlinks(root)
	if err != nil {
		return nil, err
	}

	candidates := []string{}
	for _, name := range libraryNames {
		path := filepath.Join(root, name)
		_, err := os.Lstat(path)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}

		if err != nil {
			return nil, err
		}

		resolved, err := filepath.EvalSymlinks(path)
		if err != nil {
			return nil, fmt.Errorf("VDDK library %q is a broken link: %w", path, err)
		}

		rel, err := filepath.Rel(realRoot, resolved)
		if err != nil || !filepath.IsLocal(rel) {
			return nil, fmt.Errorf("VDDK library %q resolves outside its installation", path)
		}

		info, err := os.Stat(resolved)
		if err != nil {
			return nil, err
		}

		if !info.Mode().IsRegular() {
			return nil, fmt.Errorf("VDDK library %q is not a regular file", path)
		}

		candidates = append(candidates, resolved)
	}

	return candidates, nil
}

// FindLibraryRoot returns the only VixDiskLib installation root under dir.
func FindLibraryRoot(dir string) (string, error) {
	roots := []string{}
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}

		if !d.IsDir() {
			return nil
		}

		candidates, err := LibraryCandidates(path)
		if err != nil {
			return err
		}

		if len(candidates) > 0 {
			roots = append(roots, path)
		}

		return nil
	})
	if err != nil {
		return "", err
	}

	if len(roots) == 0 {
		return "", fmt.Errorf("No supported VDDK installation found in SDK artifact (expected lib64/libvixDiskLib.so.8, .7 or .6)")
	}

	if len(roots) > 1 {
		return "", fmt.Errorf("SDK artifact contains %d VDDK installations, expected exactly one", len(roots))
	}

	return roots[0], nil
}

// FileSHA256 returns the SHA-256 of a regular file.
func FileSHA256(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}

	defer func() { _ = f.Close() }()

	info, err := f.Stat()
	if err != nil {
		return "", err
	}

	if !info.Mode().IsRegular() {
		return "", fmt.Errorf("%q is not a regular file", path)
	}

	return hashFile(f)
}

func hashFile(f *os.File) (string, error) {
	h := sha256.New()
	_, err := io.Copy(h, f)
	if err != nil {
		return "", err
	}

	return hex.EncodeToString(h.Sum(nil)), nil
}

// CheckMapped verifies that the mapped library belongs to the selected installation.
func (l DiskLibrary) CheckMapped(m MappedLibrary) error {
	candidates, err := LibraryCandidates(l.Root)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrLibraryIdentity, err)
	}

	if !slices.Contains(candidates, m.Path) {
		return fmt.Errorf("%w: nbdkit PID %d mapped %q, which is not a library of %q", ErrLibraryIdentity, m.PID, m.Path, l.Root)
	}

	switch l.Provider {
	case api.DISKLIBRARY_OPENVDDK:
		if m.SHA256 != l.ExpectedSHA256 {
			return fmt.Errorf("%w: mapped OpenVDDK library SHA-256 mismatch, expected %s, got %s", ErrLibraryIdentity, l.ExpectedSHA256, m.SHA256)
		}

	case api.DISKLIBRARY_VMWARE:
		if m.SHA256 == OpenVDDKLibrarySHA256 {
			return fmt.Errorf("%w: VMware VDDK selected but the mapped library is the pinned OpenVDDK %s binary", ErrLibraryIdentity, OpenVDDKVersion)
		}

	default:
		return fmt.Errorf("%w: unknown disk library %q", ErrLibraryIdentity, l.Provider)
	}

	return nil
}
