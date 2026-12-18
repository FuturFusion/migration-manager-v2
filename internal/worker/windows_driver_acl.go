package worker

import (
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// ntfsDefaultDescriptor is the measured ntfs-3g descriptor for a newly created object (F1).
const ntfsDefaultDescriptor = "\x01\x00\x04\x80\x14\x00\x00\x00\x24\x00\x00\x00\x00\x00\x00\x00\x34\x00\x00\x00" +
	"\x01\x02\x00\x00\x00\x00\x00\x05\x20\x00\x00\x00\x20\x02\x00\x00" +
	"\x01\x02\x00\x00\x00\x00\x00\x05\x20\x00\x00\x00\x20\x02\x00\x00" +
	"\x02\x00\x1c\x00\x01\x00\x00\x00" +
	"\x00\x03\x14\x00\xff\x01\x1f\x00\x01\x01\x00\x00\x00\x00\x00\x01\x00\x00\x00\x00"

// driverNTFSDescriptor grants administrators full control and readers execute access.
// Both the DACL and its inherited copies on owned folders exclude unprivileged writes.
func driverNTFSDescriptor(dir bool) []byte {
	flags := byte(0)
	if dir {
		flags = 0x03
	}

	return []byte{
		// Self-relative, protected DACL; owner BA, group SY.
		0x01, 0x00, 0x04, 0x90, 0x14, 0, 0, 0, 0x24, 0, 0, 0, 0, 0, 0, 0, 0x30, 0, 0, 0,
		// S-1-5-32-544.
		0x01, 0x02, 0, 0, 0, 0, 0, 0x05, 0x20, 0, 0, 0, 0x20, 0x02, 0, 0,
		// S-1-5-18.
		0x01, 0x01, 0, 0, 0, 0, 0, 0x05, 0x12, 0, 0, 0,
		// DACL revision 2, 124 bytes, five ACEs.
		0x02, 0x00, 0x7c, 0x00, 0x05, 0x00, 0x00, 0x00,
		// SYSTEM: full control.
		0x00, flags, 0x14, 0x00, 0xff, 0x01, 0x1f, 0x00, 0x01, 0x01, 0, 0, 0, 0, 0, 0x05, 0x12, 0, 0, 0,
		// Administrators: full control.
		0x00, flags, 0x18, 0x00, 0xff, 0x01, 0x1f, 0x00, 0x01, 0x02, 0, 0, 0, 0, 0, 0x05, 0x20, 0, 0, 0, 0x20, 0x02, 0, 0,
		// Users: read and execute.
		0x00, flags, 0x18, 0x00, 0xa9, 0x00, 0x12, 0x00, 0x01, 0x02, 0, 0, 0, 0, 0, 0x05, 0x20, 0, 0, 0, 0x21, 0x02, 0, 0,
		// ALL APPLICATION PACKAGES: read and execute.
		0x00, flags, 0x18, 0x00, 0xa9, 0x00, 0x12, 0x00, 0x01, 0x02, 0, 0, 0, 0, 0, 0x0f, 0x02, 0, 0, 0, 0x01, 0, 0, 0,
		// ALL RESTRICTED APPLICATION PACKAGES: read and execute.
		0x00, flags, 0x18, 0x00, 0xa9, 0x00, 0x12, 0x00, 0x01, 0x02, 0, 0, 0, 0, 0, 0x0f, 0x02, 0, 0, 0, 0x02, 0, 0, 0,
	}
}

func validateDriverTargetPath(name string) error {
	if name == "." || !filepath.IsLocal(name) || filepath.Clean(name) != name || strings.ContainsAny(name, "\\:\x00") {
		return fmt.Errorf("Invalid Windows driver target path %q", name)
	}

	return nil
}

func sortDriverTargets(targets []ntfsTarget) {
	sort.Slice(targets, func(i, j int) bool {
		a, b := targets[i], targets[j]
		if a.dir != b.dir {
			return a.dir
		}

		if a.dir {
			aDepth := strings.Count(a.name, string(filepath.Separator))
			bDepth := strings.Count(b.name, string(filepath.Separator))
			if aDepth != bDepth {
				return aDepth < bDepth
			}
		}

		return a.name < b.name
	})
}

func protectWindowsDriverObject(root *os.Root, target ntfsTarget) error {
	f, opened, err := openNTFSObject(root, target.name, target.dir)
	if err != nil {
		return err
	}

	defer func() { _ = f.Close() }()

	if !target.dir {
		single, err := ntfsSingleName(f, opened)
		if err != nil {
			return fmt.Errorf("Failed to count the names of %q: %w", target.name, err)
		}

		if !single {
			if target.existed {
				got, err := readNTFSDescriptor(f, target.name)
				if err != nil {
					return err
				}

				if string(got) != ntfsDefaultDescriptor {
					slog.Info("Keeping the Windows descriptor of an injected driver file with more than one name", slog.String("path", target.name))
					return nil
				}
			}

			return fmt.Errorf("Refusing to protect %q: the file does not have exactly one name", target.name)
		}
	}

	return writeNTFSDescriptor(f, target.name, driverNTFSDescriptor(target.dir))
}

func readNTFSDescriptor(f *os.File, name string) ([]byte, error) {
	// Linux limits an extended attribute value to 64 KiB.
	got := make([]byte, 64*1024)
	n, err := ntfsGetxattr(int(f.Fd()), ntfsACLAttr, got)
	if err != nil {
		return nil, fmt.Errorf("Failed to read the security descriptor of %q: %w", name, err)
	}

	return got[:n], nil
}

// protectWindowsDriverArtifacts protects injected targets while preserving existing Windows descriptors on shared files.
func protectWindowsDriverArtifacts(guestPath string, targets []ntfsTarget) error {
	targets = append([]ntfsTarget(nil), targets...)
	for _, target := range targets {
		err := validateDriverTargetPath(target.name)
		if err != nil {
			return err
		}
	}

	sortDriverTargets(targets)
	root, err := os.OpenRoot(guestPath)
	if err != nil {
		return fmt.Errorf("Failed to open guest filesystem: %w", err)
	}

	defer func() { _ = root.Close() }()

	for _, target := range targets {
		present, err := ntfsPresent(root, target.name)
		if err != nil {
			return err
		}

		if !present {
			if target.required {
				return fmt.Errorf("Required Windows driver artifact %q is missing", target.name)
			}

			continue
		}

		err = protectWindowsDriverObject(root, target)
		if err != nil {
			return err
		}
	}

	return nil
}
