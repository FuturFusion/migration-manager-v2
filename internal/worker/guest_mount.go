package worker

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
)

// guestMountDir returns the worker-side path of the directory guestPath below the mounted guest root, ready for a
// mount. Every component, the last one too, must be a real directory. A symbolic link is refused, also one that stays
// inside the guest, because mount resolves the target in the worker's file system, where a guest link can point at any
// worker directory. A missing component is created with os.Mkdir after its parent was checked.
//
// The check is sound only while nothing else changes the guest tree between the check and the mount, an NTFS repair
// and its remount included: no guest code runs before these mounts are done, and no other writer uses the tree. The
// synchronous worker gives that; the order of the calls alone does not prove it.
func guestMountDir(root string, guestPath string) (string, error) {
	if guestPath == "" || guestPath == "/" || !filepath.IsAbs(guestPath) || filepath.Clean(guestPath) != guestPath {
		return "", fmt.Errorf("Invalid guest mount target %q", guestPath)
	}

	current := filepath.Clean(root)
	prefix := ""
	for _, component := range strings.Split(strings.TrimPrefix(guestPath, "/"), "/") {
		current = filepath.Join(current, component)
		prefix += "/" + component

		info, err := os.Lstat(current)
		if errors.Is(err, fs.ErrNotExist) {
			err = os.Mkdir(current, 0o755)
			if err != nil {
				return "", fmt.Errorf("Failed to create component %q of guest mount target %q: %w", prefix, guestPath, err)
			}

			continue
		}

		if err != nil {
			return "", fmt.Errorf("Failed to inspect component %q of guest mount target %q: %w", prefix, guestPath, err)
		}

		if info.Mode()&os.ModeSymlink != 0 {
			return "", fmt.Errorf("Refusing guest mount target %q: component %q is a symlink", guestPath, prefix)
		}

		if !info.IsDir() {
			return "", fmt.Errorf("Refusing guest mount target %q: component %q is not a directory", guestPath, prefix)
		}
	}

	return current, nil
}

// resolvConfMountTarget returns the worker-side path to bind the worker's /etc/resolv.conf on, and whether to bind.
// It binds only onto a dangling symbolic link, such as the systemd-resolved stub link of Ubuntu: the bind then lands on
// the link itself (measured with util-linux 2.41.5 on the worker kernel 7.3.8-1), and a mount that followed the link
// would fail, because the link's target does not exist. An existing file, directory or resolving link keeps the
// guest's resolver configuration, and a missing file stays missing.
func resolvConfMountTarget(root string) (string, bool, error) {
	etc, err := guestMountDir(root, "/etc")
	if err != nil {
		return "", false, fmt.Errorf("Failed to prepare guest mount target %q: %w", "/etc/resolv.conf", err)
	}

	target := filepath.Join(etc, "resolv.conf")
	info, err := os.Lstat(target)
	if errors.Is(err, fs.ErrNotExist) {
		slog.Info("Skipping resolv.conf bind because /etc/resolv.conf is missing")
		return "", false, nil
	}

	if err != nil {
		return "", false, fmt.Errorf("Failed to inspect guest mount target %q: %w", "/etc/resolv.conf", err)
	}

	if info.Mode()&os.ModeSymlink == 0 {
		return "", false, nil
	}

	_, err = os.Stat(target)
	if err == nil {
		return "", false, nil
	}

	if !errors.Is(err, fs.ErrNotExist) {
		return "", false, fmt.Errorf("Failed to resolve guest mount target %q: %w", "/etc/resolv.conf", err)
	}

	return target, true, nil
}

// mountVerifiedGuest mounts device on a target that guestMountDir or resolvConfMountTarget returned. --no-canonicalize
// keeps mount from resolving the target again, and the NTFS repair retry reuses the same arguments.
func mountVerifiedGuest(ctx context.Context, device string, target string, options []string) error {
	args := append([]string{"--no-canonicalize"}, options...)
	return mountPrepared(ctx, device, target, args, true)
}
