package util

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"

	"github.com/FuturFusion/migration-manager/internal/version"
)

// The frozen parts of the worker device name.
const (
	workerDevicePrefix = "migration-worker-"
	workerDeviceSuffix = "-v0.8.4"
)

// WorkerDevice is the device name of the worker volume in a migration VM. It is frozen at the name of release 0.8.4
// on purpose: VMs that any build created must stay recognisable for finalization and cleanup.
func WorkerDevice(arch string) string {
	return workerDevicePrefix + arch + workerDeviceSuffix
}

// IsWorkerDevice reports whether a device name is the worker device of some architecture, also of an architecture
// spelled another way than the one that the instance reports. Only the memory check uses it: finalization, cleanup
// and the watchdog check the exact name.
func IsWorkerDevice(name string) bool {
	return strings.HasPrefix(name, workerDevicePrefix) && strings.HasSuffix(name, workerDeviceSuffix)
}

// WorkerVolume returns the name of the storage volume containing the migration worker: the architecture and the
// first 16 bytes of the worker digest (the raw worker image and the worker binary), so that a changed image or binary
// gets a new volume. It never equals a name that carries a release version.
func WorkerVolume(arch string, digest [sha256.Size]byte) string {
	return "migration-worker-" + arch + "-" + hex.EncodeToString(digest[:16])
}

// RawWorkerImage represents the raw worker image supplied to an Incus target.
func RawWorkerImage(arch string) string {
	prefix := "worker-" + arch
	if !IsIncusOS() {
		prefix = prefix + "-" + version.GoVersion()
	}

	return prefix + ".img"
}

// CachePath returns the directory that migration manager should use for caching assets. If MIGRATION_MANAGER_DIR is
// set, this path is $MIGRATION_MANAGER_DIR/cache, otherwise it is /var/cache/migration-manager.
func CachePath(path ...string) string {
	varDir := os.Getenv("MIGRATION_MANAGER_DIR")
	cacheDir := "/var/cache/migration-manager"
	if varDir != "" {
		cacheDir = filepath.Join(varDir, "cache")
	}

	items := make([]string, 0, len(path)+1)
	items = append(items, cacheDir)
	items = append(items, path...)
	return filepath.Join(items...)
}

// LogPath returns the directory that migration manager should put logs under. If MIGRATION_MANAGER_DIR is
// set, this path is $MIGRATION_MANAGER_DIR/logs, otherwise it is /var/log.
func LogPath(path ...string) string {
	varDir := os.Getenv("MIGRATION_MANAGER_DIR")
	logDir := "/var/log"
	if varDir != "" {
		logDir = filepath.Join(varDir, "logs")
	}

	items := make([]string, 0, len(path)+1)
	items = append(items, logDir)
	items = append(items, path...)
	return filepath.Join(items...)
}

// RunPath returns the directory that migration manager should put runtime data under.
// If MIGRATION_MANAGER_DIR is set, this path is $MIGRATION_MANAGER_DIR/run, otherwise it is /run/migration-manager.
func RunPath(path ...string) string {
	varDir := os.Getenv("MIGRATION_MANAGER_DIR")
	runDir := "/run/migration-manager"
	if varDir != "" {
		runDir = filepath.Join(varDir, "run")
	}

	items := make([]string, 0, len(path)+1)
	items = append(items, runDir)
	items = append(items, path...)
	return filepath.Join(items...)
}

// VarPath returns the provided path elements joined by a slash and
// appended to the end of $MIGRATION_MANAGER_DIR, which defaults to /var/lib/migration-manager.
func VarPath(path ...string) string {
	varDir := os.Getenv("MIGRATION_MANAGER_DIR")
	if varDir == "" {
		varDir = "/var/lib/migration-manager"
	}

	items := make([]string, 0, len(path)+1)
	items = append(items, varDir)
	items = append(items, path...)
	return filepath.Join(items...)
}

// SharePath returns the directory that migration manager should put static content under.
// If MIGRATION_MANAGER_DIR is set, this path is $MIGRATION_MANAGER_DIR/share, otherwise it is /usr/share/migration-manager.
func SharePath(path ...string) string {
	varDir := os.Getenv("MIGRATION_MANAGER_DIR")
	usrDir := "/usr/share/migration-manager"
	if varDir != "" {
		usrDir = filepath.Join(varDir, "share")
	}

	items := make([]string, 0, len(path)+1)
	items = append(items, usrDir)
	items = append(items, path...)
	return filepath.Join(items...)
}

// UsrPath returns the directory that migration manager should put static library & binary content under.
// If MIGRATION_MANAGER_DIR is set, this path is $MIGRATION_MANAGER_DIR/lib, otherwise it is /usr/lib/migration-manager.
func UsrPath(path ...string) string {
	varDir := os.Getenv("MIGRATION_MANAGER_DIR")
	usrDir := "/usr/lib/migration-manager"
	if varDir != "" {
		usrDir = filepath.Join(varDir, "lib")
	}

	items := make([]string, 0, len(path)+1)
	items = append(items, usrDir)
	items = append(items, path...)
	return filepath.Join(items...)
}

// IsDir returns true if the given path is a directory.
func IsDir(name string) bool {
	stat, err := os.Stat(name)
	if err != nil {
		return false
	}

	return stat.IsDir()
}

// IsUnixSocket returns true if the given path is either a Unix socket
// or a symbolic link pointing at a Unix socket.
func IsUnixSocket(path string) bool {
	stat, err := os.Stat(path)
	if err != nil {
		return false
	}

	return (stat.Mode() & os.ModeSocket) == os.ModeSocket
}
