package sys

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"

	incusUtil "github.com/lxc/incus/v7/shared/util"

	"github.com/FuturFusion/migration-manager/internal/util"
)

// WorkerImageBuildPrefix is the prefix used for all files that are written as part of the storage volume creation process for the worker image.
const WorkerImageBuildPrefix = "worker-img-build_"

// OS is a high-level facade for accessing operating-system level functionalities.
type OS struct {
	// A lock to manage filesystem access during writes.
	writeLock sync.Mutex

	// File digests of the worker inputs, see fileDigest.
	digestLock sync.Mutex
	digests    map[string]cachedDigest

	// Directories
	CacheDir string // Cache directory (e.g., /var/cache/migration-manager/)
	LogDir   string // Log directory (e.g. /var/log/).
	RunDir   string // Runtime directory (e.g. /run/migration-manager/).
	VarDir   string // Data directory (e.g. /var/lib/migration-manager/).
	ShareDir string // Static directory (e.g. /usr/share/migration-manager/).
	UsrDir   string // Static directory (e.g. /usr/lib/migration-manager/).

	ArtifactDir string // Location of user-supplied files (e.g. /var/lib/migration-manager/artifacts/).
	ImageDir    string // Location of the worker images (e.g. /usr/share/migration-manager/images/).
	DatabaseDir string // Location of the database files (e.g. /var/lib/migration-manager/database/).
	ACMEDir     string // Location of ACME account files (e.g. /var/cache/migration-manager/acme/).

	ConfigFile string // System config yaml file (e.g. /var/lib/migration-manager/config.yml).
}

// DefaultOS returns a fresh uninitialized OS instance with default values.
func DefaultOS() *OS {
	newOS := &OS{
		CacheDir:    util.CachePath(),
		LogDir:      util.LogPath(),
		RunDir:      util.RunPath(),
		VarDir:      util.VarPath(),
		UsrDir:      util.UsrPath(),
		ShareDir:    util.SharePath(),
		ArtifactDir: util.VarPath("artifacts"),
		ImageDir:    util.SharePath("images"),
		DatabaseDir: util.VarPath("database"),
		ACMEDir:     util.CachePath("acme"),
		ConfigFile:  util.VarPath("config.yml"),
	}

	return newOS
}

func (s *OS) Init() error {
	// Make sure expected directories exist and create them if missing.
	for _, dir := range []string{
		s.CacheDir,
		s.LogDir,
		s.RunDir,
		s.VarDir,
		s.UsrDir,
		s.ShareDir,
		s.ArtifactDir,
		s.ImageDir,
		s.DatabaseDir,
	} {
		if !incusUtil.PathExists(dir) {
			err := os.MkdirAll(dir, 0o755)
			if err != nil {
				return err
			}
		}
	}

	return nil
}

// GetUnixSocket returns the full path to the unix.socket file that this daemon is listening on.
func (s *OS) GetUnixSocket() string {
	path := os.Getenv("MIGRATION_MANAGER_SOCKET")
	if path != "" {
		return path
	}

	return filepath.Join(s.RunDir, "unix.socket")
}

// WorkerImageExists checks if the worker image and binary exist on the filesystem.
func (s *OS) WorkerImageExists(arch string) (string, error) {
	// The architecture is part of the file name: it must be one path element.
	if arch == "" || arch == "." || arch == ".." || strings.ContainsRune(arch, filepath.Separator) || strings.ContainsRune(arch, 0) {
		return "", fmt.Errorf("Invalid worker image architecture %q", arch)
	}

	rawWorkerPath := filepath.Join(s.CacheDir, util.RawWorkerImage(arch))
	if util.IsIncusOS() {
		rawWorkerPath = filepath.Join(s.ImageDir, util.RawWorkerImage(arch))
	}

	_, err := os.Stat(rawWorkerPath)
	if err != nil && !os.IsNotExist(err) {
		return "", err
	}

	// If the image doesn't exist yet, then fail.
	if err != nil {
		return "", fmt.Errorf("Missing raw worker image %q: %w", rawWorkerPath, err)
	}

	binaryPath := s.workerBinaryPath()
	_, err = os.Stat(binaryPath)
	if err != nil && !os.IsNotExist(err) {
		return "", err
	}

	if err != nil {
		return "", fmt.Errorf("Missing worker binary %q: %w", binaryPath, err)
	}

	return rawWorkerPath, nil
}

// LoadWorkerImage writes the VMWare vix tarball to the worker image.
// If the worker image does not exist, it is fetched from the current project version's corresponding GitHub release.
// It also returns the worker digest of the raw image and binary bytes that it used (see WorkerDigest).
// The image is built in a private folder of this call, so no other build can change it, and its file name is the
// SHA-256 of its bytes (see CheckWorkerImageCopy). The folder is removed when ctx ends, so ctx must be able to end.
func (s *OS) LoadWorkerImage(ctx context.Context, arch string) (string, [sha256.Size]byte, error) {
	if ctx.Done() == nil {
		return "", [sha256.Size]byte{}, errors.New("Loading the worker image needs a context that can end")
	}

	s.writeLock.Lock()
	defer s.writeLock.Unlock()

	rawWorkerPath, err := s.WorkerImageExists(arch)
	if err != nil {
		return "", [sha256.Size]byte{}, err
	}

	// Copy the worker binary into a private folder, so that the hashed bytes are the bytes in the tarball.
	buildDir, err := os.MkdirTemp(s.CacheDir, WorkerImageBuildPrefix)
	if err != nil {
		return "", [sha256.Size]byte{}, err
	}

	// On failure the folder goes at once. On success it goes when ctx ends: this deferred function runs after the
	// deferred file closes, so the cleanup is handed over only when no file of the folder is open.
	cleanup := func() { _ = os.RemoveAll(buildDir) }
	success := false
	defer func() {
		if success {
			context.AfterFunc(ctx, cleanup)
		} else {
			cleanup()
		}
	}()

	binaryCopy := filepath.Join(buildDir, "migration-manager-worker")
	binarySum, err := copyAndHash(binaryCopy, s.workerBinaryPath())
	if err != nil {
		return "", [sha256.Size]byte{}, fmt.Errorf("Failed to copy the worker binary: %w", err)
	}

	// Create a tarball for the worker binary.
	binaryPath := filepath.Join(buildDir, "migration-manager-worker.tar.gz")
	err = util.CreateTarball(ctx, binaryPath, binaryCopy)
	if err != nil {
		return "", [sha256.Size]byte{}, err
	}

	binaryFile, err := os.Open(binaryPath)
	if err != nil {
		return "", [sha256.Size]byte{}, err
	}

	defer binaryFile.Close()

	rawImgFile, err := os.OpenFile(rawWorkerPath, os.O_RDONLY, 0o600)
	if err != nil {
		return "", [sha256.Size]byte{}, err
	}

	defer rawImgFile.Close()

	// Make a copy of the worker image in the private folder.
	tmpImgPath := filepath.Join(buildDir, "worker.img")
	tmpImgFile, err := os.OpenFile(tmpImgPath, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return "", [sha256.Size]byte{}, fmt.Errorf("Failed to open file %q for writing: %w", tmpImgPath, err)
	}

	defer tmpImgFile.Close()

	// Copy across to the file, and hash the raw image bytes that are used.
	rawHash := sha256.New()
	_, err = io.Copy(tmpImgFile, io.TeeReader(rawImgFile, rawHash))
	if err != nil {
		return "", [sha256.Size]byte{}, fmt.Errorf("Failed to write file content: %w", err)
	}

	// Move to the first partition offset.
	_, err = tmpImgFile.Seek(616448*512, io.SeekStart)
	if err != nil {
		return "", [sha256.Size]byte{}, err
	}

	// Write the migration manager worker at the offset.
	_, err = io.Copy(tmpImgFile, binaryFile)
	if err != nil {
		return "", [sha256.Size]byte{}, err
	}

	// A write error can show only at close: the image must be complete before it is imported under its digest.
	err = tmpImgFile.Close()
	if err != nil {
		return "", [sha256.Size]byte{}, fmt.Errorf("Failed to write file %q: %w", tmpImgPath, err)
	}

	// The checksum of the complete image names it, so that a consumer can check the bytes that it copies.
	imageSum, err := hashFile(tmpImgPath)
	if err != nil {
		return "", [sha256.Size]byte{}, fmt.Errorf("Failed to read file %q: %w", tmpImgPath, err)
	}

	err = ctx.Err()
	if err != nil {
		return "", [sha256.Size]byte{}, err
	}

	imgPath := filepath.Join(buildDir, workerImageName(imageSum))
	err = os.Rename(tmpImgPath, imgPath)
	if err != nil {
		return "", [sha256.Size]byte{}, err
	}

	// The caller imports the image before ctx ends.
	success = true

	var rawSum [sha256.Size]byte
	copy(rawSum[:], rawHash.Sum(nil))
	return imgPath, combineWorkerDigest(rawSum, binarySum), nil
}

// workerImageName returns the file name of a worker image whose bytes have the SHA-256 sum.
func workerImageName(sum [sha256.Size]byte) string {
	return fmt.Sprintf("%x.img", sum)
}

// CheckWorkerImageCopy checks that sum, the SHA-256 of the bytes copied from the worker image at imagePath, is the
// SHA-256 that LoadWorkerImage put into its file name: the copy has the bytes of the complete image that was built.
func CheckWorkerImageCopy(imagePath string, sum [sha256.Size]byte) error {
	if filepath.Base(imagePath) != workerImageName(sum) {
		return fmt.Errorf("The worker image %q was changed: its bytes do not have the checksum of its name", imagePath)
	}

	return nil
}

// hashFile returns the SHA-256 of the file at path.
func hashFile(path string) ([sha256.Size]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return [sha256.Size]byte{}, err
	}

	defer func() { _ = f.Close() }()

	h := sha256.New()
	_, err = io.Copy(h, f)
	if err != nil {
		return [sha256.Size]byte{}, err
	}

	var sum [sha256.Size]byte
	copy(sum[:], h.Sum(nil))
	return sum, nil
}
