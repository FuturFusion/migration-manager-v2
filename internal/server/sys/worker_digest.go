package sys

import (
	"crypto/sha256"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// workerDigestFormat names the way a worker volume is built from its inputs. Change it when that way changes, so that
// a new volume is created.
const workerDigestFormat = "migration-worker-v1\n"

// openFile opens a file for hashing. Tests replace it to count reads.
var openFile = os.Open

// cachedDigest is the SHA-256 of a file, valid for as long as the file has the same key.
type cachedDigest struct {
	key fileKey
	sum [sha256.Size]byte
}

// combineWorkerDigest returns the worker digest of the digests of the raw worker image and the worker binary.
func combineWorkerDigest(raw [sha256.Size]byte, binary [sha256.Size]byte) [sha256.Size]byte {
	h := sha256.New()
	_, _ = io.WriteString(h, workerDigestFormat)
	_, _ = h.Write(raw[:])
	_, _ = h.Write(binary[:])

	var sum [sha256.Size]byte
	copy(sum[:], h.Sum(nil))
	return sum
}

// workerBinaryPath returns the path of the worker binary that goes into the worker volume.
func (s *OS) workerBinaryPath() string {
	return filepath.Join(s.UsrDir, "migration-manager-worker")
}

// WorkerDigest returns the identity of the worker volume for the architecture: a digest of the raw worker image and of
// the worker binary.
func (s *OS) WorkerDigest(arch string) ([sha256.Size]byte, error) {
	rawPath, err := s.WorkerImageExists(arch)
	if err != nil {
		return [sha256.Size]byte{}, err
	}

	raw, err := s.fileDigest(rawPath)
	if err != nil {
		return [sha256.Size]byte{}, fmt.Errorf("Failed to read the raw worker image %q: %w", rawPath, err)
	}

	binary, err := s.fileDigest(s.workerBinaryPath())
	if err != nil {
		return [sha256.Size]byte{}, fmt.Errorf("Failed to read the worker binary %q: %w", s.workerBinaryPath(), err)
	}

	return combineWorkerDigest(raw, binary), nil
}

// fileDigest returns the SHA-256 of a file. Where statKey gives a key (Linux: device, inode, size, modification time and
// change time), the result is kept for as long as the file keeps the same key. This is a metadata heuristic: a change
// that keeps all of these values is not seen. A result is kept only when the opened file had the same key before and
// after it was read, and the path still names that file. Without a key, every call reads the file.
func (s *OS) fileDigest(path string) ([sha256.Size]byte, error) {
	info, err := os.Stat(path)
	if err != nil {
		return [sha256.Size]byte{}, err
	}

	key, cacheable := statKey(info)
	if cacheable {
		s.digestLock.Lock()
		entry, ok := s.digests[path]
		s.digestLock.Unlock()
		if ok && entry.key == key {
			return entry.sum, nil
		}
	}

	f, err := openFile(path)
	if err != nil {
		return [sha256.Size]byte{}, err
	}

	defer func() { _ = f.Close() }()

	before, err := f.Stat()
	if err != nil {
		return [sha256.Size]byte{}, err
	}

	h := sha256.New()
	_, err = io.Copy(h, f)
	if err != nil {
		return [sha256.Size]byte{}, err
	}

	var sum [sha256.Size]byte
	copy(sum[:], h.Sum(nil))

	after, err := f.Stat()
	if err != nil {
		return [sha256.Size]byte{}, err
	}

	current, err := os.Stat(path)
	if err != nil {
		return [sha256.Size]byte{}, err
	}

	keyBefore, okBefore := statKey(before)
	keyAfter, okAfter := statKey(after)
	keyPath, okPath := statKey(current)
	if okBefore && okAfter && okPath && keyBefore == keyAfter && keyAfter == keyPath {
		s.digestLock.Lock()
		if s.digests == nil {
			s.digests = map[string]cachedDigest{}
		}

		s.digests[path] = cachedDigest{key: keyAfter, sum: sum}
		s.digestLock.Unlock()
	}

	return sum, nil
}

// copyAndHash copies the file src to the new file dst with the same permissions, and returns the SHA-256 of the copied
// bytes.
func copyAndHash(dst string, src string) ([sha256.Size]byte, error) {
	in, err := os.Open(src)
	if err != nil {
		return [sha256.Size]byte{}, err
	}

	defer func() { _ = in.Close() }()

	info, err := in.Stat()
	if err != nil {
		return [sha256.Size]byte{}, err
	}

	out, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return [sha256.Size]byte{}, err
	}

	h := sha256.New()
	_, err = io.Copy(out, io.TeeReader(in, h))
	if err != nil {
		_ = out.Close()
		return [sha256.Size]byte{}, err
	}

	// Set the mode after the copy, so that the umask of the daemon does not change it.
	err = out.Chmod(info.Mode().Perm())
	if err != nil {
		_ = out.Close()
		return [sha256.Size]byte{}, err
	}

	err = out.Close()
	if err != nil {
		return [sha256.Size]byte{}, err
	}

	var sum [sha256.Size]byte
	copy(sum[:], h.Sum(nil))
	return sum, nil
}
