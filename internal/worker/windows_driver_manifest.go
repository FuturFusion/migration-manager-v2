package worker

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/lxc/distrobuilder/v3/shared"
	"github.com/lxc/distrobuilder/v3/windows"
)

type ntfsTarget struct {
	name     string
	dir      bool
	required bool
	existed  bool
}

// deriveWindowsDriverManifest inventories destinations before injection creates any folders.
func deriveWindowsDriverManifest(guestPath, driverPath, version, architecture string) ([]ntfsTarget, error) {
	root, err := os.OpenRoot(guestPath)
	if err != nil {
		return nil, fmt.Errorf("Failed to open guest filesystem: %w", err)
	}

	defer func() { _ = root.Close() }()

	dirs := make(map[string]string)
	for _, lookup := range []struct {
		key   string
		parts []string
	}{
		{"inf", []string{"windows", "inf"}},
		{"drivers", []string{"windows", "system32", "drivers"}},
		{"filerepository", []string{"windows", "system32", "driverstore", "filerepository"}},
		{"system32", []string{"windows", "system32"}},
		{"syswow64", []string{"windows", "syswow64"}},
	} {
		path, err := shared.FindFirstMatch(guestPath, lookup.parts...)
		if err != nil && lookup.key == "filerepository" && (version == "2k3" || version == "xp") {
			dirs[lookup.key] = dirs["inf"]
			continue
		}

		if err != nil {
			return nil, fmt.Errorf("Failed to resolve Windows driver anchor %q: %w", lookup.key, err)
		}

		relative, err := filepath.Rel(guestPath, path)
		if err != nil {
			return nil, fmt.Errorf("Failed to make Windows driver anchor %q relative: %w", path, err)
		}

		err = validateDriverTargetPath(relative)
		if err != nil {
			return nil, err
		}

		dirs[lookup.key] = relative
	}

	oemAnchor := "Program Files"
	info, err := root.Lstat(oemAnchor)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		oemAnchor = "."
	case err != nil:
		return nil, fmt.Errorf("Failed to inspect Windows driver anchor %q: %w", oemAnchor, err)
	case !info.IsDir():
		return nil, fmt.Errorf("Refusing Windows driver anchor %q: not a folder", oemAnchor)
	default:
		f, _, err := openNTFSObject(root, oemAnchor, true)
		if err != nil {
			return nil, err
		}

		descriptor, err := readNTFSDescriptor(f, oemAnchor)
		_ = f.Close()
		if err != nil {
			return nil, err
		}

		if string(descriptor) == ntfsDefaultDescriptor {
			oemAnchor = "."
		}
	}

	driverNames := make([]string, 0, len(windows.Drivers))
	for name := range windows.Drivers {
		driverNames = append(driverNames, name)
	}

	slices.Sort(driverNames)
	targets := map[string]ntfsTarget{}
	for _, driver := range driverNames {
		packageName := windows.Drivers[driver].PackageName
		for _, part := range []string{driver, packageName} {
			err := validateDriverTargetPath(part)
			if err != nil {
				return nil, err
			}

			if filepath.Base(part) != part {
				return nil, fmt.Errorf("Invalid Windows driver destination component %q", part)
			}
		}

		source := filepath.Join(driverPath, driver, version, architecture)
		err = filepath.WalkDir(source, func(path string, entry fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}

			if entry.IsDir() {
				return nil
			}

			rel, err := filepath.Rel(source, path)
			if err != nil {
				return err
			}

			return addDriverRoute(targets, oemAnchor, filepath.Join("Program Files", "Virtio-Win", driver, rel))
		})
		if err != nil {
			return nil, fmt.Errorf("Failed to inventory Windows driver %q: %w", driver, err)
		}

		for _, pattern := range []string{"*.inf", "*.cat", "*.dll", "*.exe", "*.sys", "*svc.exe", "*lib_x64.dll", "*lib_x86.dll"} {
			matches, err := shared.FindAllMatches(source, pattern)
			if err != nil {
				continue
			}

			for _, match := range matches {
				name := filepath.Base(match)
				if strings.HasPrefix(pattern, "*.") {
					err = addDriverRoute(targets, dirs["filerepository"], filepath.Join(dirs["filerepository"], packageName, name))
					if err != nil {
						return nil, err
					}

					switch pattern {
					case "*.inf":
						err = addDriverRoute(targets, dirs["inf"], filepath.Join(dirs["inf"], "oem-"+name))
					case "*.dll", "*.sys":
						err = addDriverRoute(targets, dirs["drivers"], filepath.Join(dirs["drivers"], name))
						if err == nil && slices.Contains(windows.LegacyWindowsVersions, version) {
							err = addDriverRoute(targets, dirs["inf"], filepath.Join(dirs["inf"], name))
						}
					}
				} else {
					anchor := dirs["system32"]
					if pattern == "*lib_x86.dll" {
						anchor = dirs["syswow64"]
					}

					if strings.HasSuffix(pattern, ".dll") {
						separator := strings.LastIndexByte(name, '_')
						if separator < 0 {
							continue
						}

						name = name[:separator] + ".dll"
					}

					err = addDriverRoute(targets, anchor, filepath.Join(anchor, name))
				}

				if err != nil {
					return nil, err
				}
			}
		}
	}

	if version == "2k3" || version == "xp" {
		name := filepath.Join(filepath.Dir(dirs["inf"]), "setupapi.log.old")
		targets[name] = ntfsTarget{name: name}
	}

	result := make([]ntfsTarget, 0, len(targets))
	for _, target := range targets {
		present, err := ntfsPresent(root, target.name)
		if err != nil {
			return nil, err
		}

		target.existed = present
		result = append(result, target)
	}

	sortDriverTargets(result)

	return result, nil
}

// addDriverRoute includes owned folders up to, but not including, the anchor.
func addDriverRoute(targets map[string]ntfsTarget, anchor string, name string) error {
	err := validateDriverTargetPath(name)
	if err != nil {
		return err
	}

	rel, err := filepath.Rel(anchor, name)
	if err != nil {
		return fmt.Errorf("Invalid Windows driver route %q: %w", name, err)
	}

	if rel == "." || !filepath.IsLocal(rel) {
		return fmt.Errorf("Windows driver target %q is outside anchor %q", name, anchor)
	}

	target := ntfsTarget{name: name, required: true}
	for target.name != anchor {
		previous, exists := targets[target.name]
		if exists && previous.dir != target.dir {
			return fmt.Errorf("Conflicting Windows driver target types for %q", target.name)
		}

		targets[target.name] = target
		target = ntfsTarget{name: filepath.Dir(target.name), dir: true, required: true}
	}

	return nil
}
