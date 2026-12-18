//go:build linux && cgo

package api

import (
	"archive/tar"
	"bufio"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"
)

var renameExchange = func(live string, staged string) error {
	return unix.Renameat2(unix.AT_FDCWD, live, unix.AT_FDCWD, staged, unix.RENAME_EXCHANGE)
}

var restoreMountID = func(dir string) (uint64, error) {
	var stat unix.Statx_t
	err := unix.Statx(unix.AT_FDCWD, dir, unix.AT_SYMLINK_NOFOLLOW, unix.STATX_MNT_ID, &stat)
	if err != nil {
		return 0, err
	}

	if stat.Mask&unix.STATX_MNT_ID == 0 {
		return 0, errors.New("mount ID unavailable")
	}

	return stat.Mnt_id, nil
}

// Refuse to recursively remove data on a nested mount after the exchange.
func checkRestoreMounts(live string) error {
	var liveID uint64
	return filepath.WalkDir(live, func(dir string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}

		if !entry.IsDir() {
			if dir == live {
				return errors.New("data directory changed during restore")
			}

			return nil
		}

		id, err := restoreMountID(dir)
		if err != nil {
			return fmt.Errorf("cannot check mount ID of %q: %w", dir, err)
		}

		if dir == live {
			liveID = id
		} else if id != liveID {
			return fmt.Errorf("nested mount at %q", dir)
		}

		return nil
	})
}

// Consume the trigger even when the upload cannot be opened or verified.
func takeBackupUpload(name string) (*os.File, error) {
	info, err := os.Lstat(name)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}

	if err != nil {
		return nil, fmt.Errorf("Failed to inspect backup upload %q: %w", name, err)
	}

	var file *os.File
	if !info.Mode().IsRegular() {
		err = errors.New("upload is not a regular file")
	} else {
		file, err = os.OpenFile(name, os.O_RDONLY|unix.O_NOFOLLOW, 0)
		if err == nil {
			var opened os.FileInfo
			opened, err = file.Stat()
			if err == nil && (!opened.Mode().IsRegular() || !os.SameFile(info, opened)) {
				err = errors.New("upload changed while opening")
			}
		}
	}

	removeErr := os.Remove(name)
	if removeErr != nil {
		err = errors.Join(err, fmt.Errorf("failed to remove pending backup upload %q, trigger may remain: %w", name, removeErr))
	}

	if err != nil {
		if file != nil {
			err = errors.Join(err, file.Close())
		}

		return nil, fmt.Errorf("Refused backup: %w", err)
	}

	return file, nil
}

func restoreDirectory(dataDir string, cacheDir string) (string, error) {
	live, err := filepath.Abs(dataDir)
	if err != nil {
		return "", err
	}

	cache, err := filepath.Abs(cacheDir)
	if err != nil {
		return "", err
	}

	info, err := os.Lstat(live)
	if err != nil {
		return "", err
	}

	if !info.IsDir() {
		return "", errors.New("data directory must be a real directory")
	}

	err = checkRestoreLayout(live, cache)
	if err != nil {
		return "", err
	}

	resolvedLive, err := filepath.EvalSymlinks(live)
	if err != nil {
		return "", err
	}

	resolvedCache, err := filepath.EvalSymlinks(cache)
	if err != nil {
		return "", err
	}

	return live, checkRestoreLayout(resolvedLive, resolvedCache)
}

func checkRestoreLayout(live string, cache string) error {
	for _, pair := range [][2]string{{live, cache}, {cache, live}} {
		rel, err := filepath.Rel(pair[0], pair[1])
		if err != nil {
			return err
		}

		if rel == "." || filepath.IsLocal(rel) {
			return errors.New("data and cache directories overlap")
		}
	}

	return nil
}

type restoreArchive struct {
	base      string
	seen      map[string]bool // True for explicit members, false for implicit directories.
	remaining uint64
}

func restoreBudget(blocks uint64, blockSize uint64) (uint64, error) {
	if blockSize == 0 || blocks > math.MaxUint64/blockSize {
		return 0, errors.New("invalid staging filesystem size")
	}

	// Round 90% down without multiplying the full byte count by nine.
	available := blocks * blockSize
	return available/10*9 + available%10*9/10, nil
}

func extractBackup(ctx context.Context, upload io.Reader, stage string, base string) (retErr error) {
	err := os.Chmod(stage, 0o700)
	if err != nil {
		return err
	}

	var stat unix.Statfs_t
	err = unix.Statfs(stage, &stat)
	if err != nil {
		return err
	}

	if stat.Bsize <= 0 {
		return errors.New("invalid staging block size")
	}

	budget, err := restoreBudget(stat.Bavail, uint64(stat.Bsize))
	if err != nil {
		return err
	}

	root, err := os.OpenRoot(stage)
	if err != nil {
		return err
	}

	defer func() { retErr = errors.Join(retErr, root.Close()) }()

	stream, err := gzip.NewReader(bufio.NewReader(upload))
	if err != nil {
		return fmt.Errorf("Refused backup: invalid gzip header: %w", err)
	}

	defer func() { retErr = errors.Join(retErr, stream.Close()) }()
	stream.Multistream(false)

	archive := restoreArchive{base: base, seen: make(map[string]bool), remaining: budget}
	reader := tar.NewReader(stream)
	for {
		err = ctx.Err()
		if err != nil {
			return err
		}

		hdr, err := reader.Next()
		if err == io.EOF {
			break
		}

		if err != nil && hdr == nil {
			return fmt.Errorf("Refused backup: invalid or truncated archive: %w", err)
		}

		var name string
		if err == nil {
			name, err = archive.accept(hdr)
		}

		if err == nil {
			err = writeBackupMember(root, reader, hdr, name)
		}

		if err != nil {
			return fmt.Errorf("Refused backup member %q: %w", hdr.Name[:min(len(hdr.Name), 256)], err)
		}
	}

	// Tar EOF can precede the gzip trailer. Verify the first stream through EOF.
	const tailLimit = 1 << 20
	n, err := io.Copy(io.Discard, io.LimitReader(stream, tailLimit+1))
	if err != nil {
		return fmt.Errorf("Refused backup: invalid gzip stream: %w", err)
	}

	if n > tailLimit {
		return errors.New("Refused backup: too much data after tar EOF")
	}

	return nil
}

func (a *restoreArchive) accept(hdr *tar.Header) (string, error) {
	if len(hdr.Name) > 4096 {
		return "", errors.New("name exceeds 4096 bytes")
	}

	if hdr.Linkname != "" {
		return "", errors.New("link target")
	}

	for key := range hdr.PAXRecords {
		if strings.HasPrefix(key, "GNU.sparse.") {
			return "", errors.New("sparse file")
		}
	}

	name := hdr.Name
	switch hdr.Typeflag {
	case tar.TypeDir:
		if hdr.Size != 0 {
			return "", errors.New("non-empty directory header")
		}

		name = strings.TrimSuffix(name, "/")
	case tar.TypeReg:
		if hdr.Size < 0 || uint64(hdr.Size) > a.remaining {
			return "", errors.New("expanded size exceeds staging budget")
		}

	default:
		return "", errors.New("unsupported type")
	}

	if strings.ContainsAny(name, "\x00\\") || !filepath.IsLocal(name) || path.Clean(name) != name {
		return "", errors.New("non-canonical path")
	}

	relative, inside := strings.CutPrefix(name, a.base+"/")
	if !inside && (name != a.base || hdr.Typeflag != tar.TypeDir) {
		return "", errors.New("path outside data directory")
	}

	explicit, known := a.seen[name]
	if explicit || (known && hdr.Typeflag != tar.TypeDir) {
		return "", errors.New("duplicate name")
	}

	// An implicit directory at the patch path also interferes with schema startup.
	const patch = "database/patch.local.sql"
	if relative == patch || strings.HasPrefix(relative, patch+"/") {
		return "", errors.New("reserved database patch")
	}

	switch relative {
	case "server.crt", "server.key", "server.ca", "ca.crl", "config.yml":
		if hdr.Size > 16<<20 {
			return "", errors.New("validation file exceeds 16 MiB")
		}
	}

	// Retain the bounded name and its prefixes without retaining the PAX record.
	name = strings.Clone(name)
	var parents []string
	for dir := path.Dir(name); dir != "."; dir = path.Dir(dir) {
		_, found := a.seen[dir]
		if found {
			break
		}

		parents = append(parents, dir)
	}

	if !known && len(a.seen)+len(parents)+1 > 65536 {
		return "", errors.New("too many members")
	}

	for _, dir := range parents {
		a.seen[dir] = false
	}

	a.seen[name] = true
	a.remaining -= uint64(hdr.Size)
	return name, nil
}

// Keep unbounded paths out of member diagnostics.
func restoreIOError(err error) error {
	fileErr, ok := err.(*os.PathError)
	if ok {
		return fmt.Errorf("%s: %w", fileErr.Op, fileErr.Err)
	}

	return err
}

func writeBackupMember(root *os.Root, reader io.Reader, hdr *tar.Header, name string) error {
	if hdr.Typeflag == tar.TypeDir {
		return restoreIOError(root.MkdirAll(name, 0o700))
	}

	err := root.MkdirAll(path.Dir(name), 0o700)
	if err != nil {
		return restoreIOError(err)
	}

	file, err := root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return restoreIOError(err)
	}

	n, err := io.CopyN(file, reader, hdr.Size)
	if err == nil && n != hdr.Size {
		err = io.ErrUnexpectedEOF
	}

	return errors.Join(restoreIOError(err), restoreIOError(file.Close()))
}
