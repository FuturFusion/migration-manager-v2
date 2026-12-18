package util

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
)

type LSBLKFields struct {
	Name         string `json:"name"`
	UUID         string `json:"uuid"`
	Size         string `json:"size"`
	Serial       string `json:"serial"`
	FSType       string `json:"fstype"`
	PartLabel    string `json:"partlabel"`
	PartUUID     string `json:"partuuid"`
	PartTypeName string `json:"parttypename"`
	PKName       string `json:"pkname"`
	PartN        int    `json:"partn"`
	Path         string `json:"path"`
	Label        string `json:"label"`

	Children []LSBLKFields `json:"children"`
}

type LSBLKOutput struct {
	BlockDevices []LSBLKFields `json:"blockdevices"`
}

func ScanPartitions(ctx context.Context, device string) (LSBLKOutput, error) {
	ret := LSBLKOutput{}
	args := []string{"-J", "-o", "NAME,UUID,SIZE,SERIAL,FSTYPE,PARTLABEL,PARTUUID,PARTTYPENAME,PKNAME,PARTN,PATH,LABEL"}
	if device != "" {
		args = append(args, device)
	}

	output, err := RunProbe(ctx, ProbeTimeout, "lsblk", args...)
	if err != nil {
		return ret, err
	}

	err = json.Unmarshal([]byte(output), &ret)
	if err != nil {
		return ret, err
	}

	return ret, nil
}

// FindDisk returns the associated root device path and device path from lsblk, for the given device path, name, or UUID.
func (l LSBLKOutput) FindDisk(ctx context.Context, disk string) (string, string, error) {
	err := ctx.Err()
	if err != nil {
		return "", "", err
	}

	realDiskPath := disk
	if strings.HasPrefix(disk, "/dev") {
		realDiskPath, err = filepath.EvalSymlinks(disk)
		if err != nil {
			return "", "", err
		}
	}

	return l.findDevice(ctx, disk, func(c LSBLKFields, realPath string) bool {
		// A device path names one device: a UUID, name or label that happens to equal it must not select another.
		if strings.HasPrefix(disk, "/dev") {
			return realPath == realDiskPath
		}

		return realPath == realDiskPath || c.UUID == disk || c.Name == disk || c.Label == disk
	})
}

// findTag resolves a tag such as ID=<value> to a device path with libblkid, like mount(8). Tests replace it.
var findTag = func(ctx context.Context, tag string) (string, error) {
	out, err := RunProbe(ctx, ProbeTimeout, "findfs", tag)
	if err != nil {
		return "", err
	}

	return strings.TrimSpace(out), nil
}

// FindFstabDevice returns the root device path and the device path of an fstab source: a device path, or an ID=,
// UUID=, LABEL=, PARTUUID= or PARTLABEL= tag (upper case, as libmount reads them) whose value can be in quotes. A tag
// matches only its own field, and only one device.
func (l LSBLKOutput) FindFstabDevice(ctx context.Context, source string) (string, string, error) {
	err := ctx.Err()
	if err != nil {
		return "", "", err
	}

	tag, value, ok := strings.Cut(source, "=")
	if strings.HasPrefix(source, "/") {
		// A path names one device: only its resolved identity counts, never a name, UUID or label equal to it.
		path, err := filepath.EvalSymlinks(source)
		if err != nil {
			return "", "", fmt.Errorf("Failed to resolve fstab source %q: %w", source, err)
		}

		return l.findDevice(ctx, source, func(_ LSBLKFields, realPath string) bool {
			return realPath == path
		})
	}

	if !ok {
		return "", "", fmt.Errorf("Unsupported fstab source %q", source)
	}

	if len(value) >= 2 && (value[0] == '"' || value[0] == '\'') && value[len(value)-1] == value[0] {
		value = value[1 : len(value)-1]
	}

	if value == "" {
		return "", "", fmt.Errorf("Empty fstab tag value in %q", source)
	}

	var match func(c LSBLKFields) bool
	switch tag {
	case "ID":
		// mount(8) resolves ID= through libblkid, which encodes the value first: use the same lookup.
		dev, err := findTag(ctx, "ID="+value)
		if err != nil {
			return "", "", fmt.Errorf("Failed to resolve fstab source %q: %w", source, err)
		}

		realDev, err := filepath.EvalSymlinks(dev)
		if err != nil {
			return "", "", err
		}

		return l.findDevice(ctx, source, func(_ LSBLKFields, realPath string) bool {
			return realPath == realDev
		})
	case "UUID":
		match = func(c LSBLKFields) bool { return c.UUID == value }
	case "LABEL":
		match = func(c LSBLKFields) bool { return c.Label == value }
	case "PARTUUID":
		match = func(c LSBLKFields) bool { return strings.EqualFold(c.PartUUID, value) }
	case "PARTLABEL":
		match = func(c LSBLKFields) bool { return c.PartLabel == value }
	default:
		return "", "", fmt.Errorf("Unsupported fstab source %q", source)
	}

	// Several devices with one tag (for example cloned disks) leave the device to chance: refuse it.
	n := l.countDevices(match)
	if n > 1 {
		return "", "", fmt.Errorf("Ambiguous fstab source %q: %d devices match", source, n)
	}

	return l.findDevice(ctx, source, func(c LSBLKFields, _ string) bool { return match(c) })
}

// countDevices counts the distinct devices, by resolved path, that match accepts. lsblk can list one device (a
// logical volume on several physical volumes) more than once.
func (l LSBLKOutput) countDevices(match func(c LSBLKFields) bool) int {
	seen := map[string]bool{}
	var walk func(devs []LSBLKFields)
	walk = func(devs []LSBLKFields) {
		for _, c := range devs {
			if match(c) {
				realPath, err := filepath.EvalSymlinks(c.Path)
				if err == nil {
					seen[realPath] = true
				}
			}

			walk(c.Children)
		}
	}

	walk(l.BlockDevices)

	return len(seen)
}

// findDevice returns the root device path and the path of the first device that match accepts; a logical volume is
// returned as /dev/<vg>/<lv>. A device whose path does not resolve is skipped.
func (l LSBLKOutput) findDevice(ctx context.Context, name string, match func(c LSBLKFields, realPath string) bool) (string, string, error) {
	return l.findDeviceWith(ctx, name, match, filepath.EvalSymlinks, dmsetupInfo)
}

func dmsetupInfo(ctx context.Context, path string) (string, error) {
	return RunProbe(ctx, ProbeTimeout, "dmsetup", "info", "-c", "--noheadings", "-o", "vg_name,lv_name", "--separator", "/", path)
}

func (l LSBLKOutput) findDeviceWith(
	ctx context.Context,
	name string,
	match func(LSBLKFields, string) bool,
	resolve func(string) (string, error),
	info func(context.Context, string) (string, error),
) (string, string, error) {
	compare := func(c LSBLKFields) (string, bool) {
		realPath, err := resolve(c.Path)
		return realPath, err == nil && match(c, realPath)
	}

	var recurseChildren func(children []LSBLKFields) (string, bool, error)
	recurseChildren = func(children []LSBLKFields) (string, bool, error) {
		for _, c := range children {
			err := ctx.Err()
			if err != nil {
				return "", false, err
			}

			resolved, matched := compare(c)
			if matched {
				// Convert /dev/mapper/vg-lv to /dev/vg/lv, and check that it is the same device.
				if strings.HasPrefix(c.Path, "/dev/mapper/") {
					out, err := info(ctx, c.Path)
					if ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
						return "", false, errors.Join(err, ctx.Err())
					}

					if err != nil {
						return "", false, fmt.Errorf("Failed to inspect mapper %q: %w", c.Path, err)
					}

					out = strings.TrimSpace(out)
					if out != "/" {
						path := "/dev/" + out
						translated, err := resolve(path)
						if err != nil {
							return "", false, fmt.Errorf("Failed to resolve LV %q: %w", path, err)
						}

						if resolved != translated {
							return "", false, fmt.Errorf("Mapper %q does not match LV %q", c.Path, path)
						}

						return path, true, nil
					}
				}

				return c.Path, true, nil
			}

			path, ok, err := recurseChildren(c.Children)
			if err != nil || ok {
				return path, ok, err
			}
		}

		return "", false, ctx.Err()
	}

	for _, b := range l.BlockDevices {
		err := ctx.Err()
		if err != nil {
			return "", "", err
		}

		_, matched := compare(b)
		if matched {
			return b.Path, b.Path, nil
		}

		path, ok, err := recurseChildren(b.Children)
		if err != nil {
			return "", "", err
		}

		if ok {
			return b.Path, path, nil
		}
	}

	b, err := json.Marshal(l)
	if err != nil {
		return "", "", err
	}

	err = ctx.Err()
	if err != nil {
		return "", "", err
	}

	return "", "", fmt.Errorf("Disk %q not found in block devices: %s", name, string(b))
}
