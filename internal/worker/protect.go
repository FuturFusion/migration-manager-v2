package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"golang.org/x/sys/unix"

	internalUtil "github.com/FuturFusion/migration-manager/internal/util"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// ErrOriginalsUnprotected marks a preview in which an imported disk was reachable for writing. The disk may differ
// from the source, so the changed-block cursors of the imported disks must not be used again.
var ErrOriginalsUnprotected = errors.New("An imported disk was not protected during the preview")

// PostImportMode says whether a post-import run may write the imported disks.
type PostImportMode int

const (
	// PostImportClonesOnly is the preview after a copy pass: it only reads the imported disks.
	PostImportClonesOnly PostImportMode = iota + 1

	// PostImportWritesOriginals is the final conversion: it writes the imported disks.
	PostImportWritesOriginals
)

// PostImportScope is what a post-import run may write: its mode and the worker devices of the imported disks.
type PostImportScope struct {
	Mode  PostImportMode
	Disks []string
}

// incusDiskPrefix is the /dev/disk/by-id name of an Incus SCSI disk, followed by the Incus device name.
const incusDiskPrefix = "scsi-0QEMU_QEMU_HARDDISK_incus_"

// lvmNoAutoActivation is the lvmconfig output when the worker image disables LVM autoactivation.
const lvmNoAutoActivation = "auto_activation_volume_list=[]"

var (
	// sysBlock, diskByID, incusDevices, lvmAutoActivation and setDiskReadOnly are replaced in tests.
	sysBlock = "/sys/class/block"
	diskByID = "/dev/disk/by-id"

	incusDevices      = getIncusDevices
	lvmAutoActivation = getLVMAutoActivation
	setDiskReadOnly   = setBlockDeviceReadOnly

	vgNameRegex = regexp.MustCompile(`^[A-Za-z0-9+_.][A-Za-z0-9+_.-]*$`)
)

// check validates the scope at the start of a post-import entry point and reports whether the run is a preview.
// A preview requires every imported disk to be protected by ProtectImportedDisks.
func (s PostImportScope) check() (bool, error) {
	if s.Mode != PostImportClonesOnly && s.Mode != PostImportWritesOriginals {
		return false, fmt.Errorf("Invalid post-import mode %d", s.Mode)
	}

	if len(s.Disks) == 0 {
		return false, fmt.Errorf("No imported disks given for the post-import run")
	}

	if s.Mode == PostImportWritesOriginals {
		return false, nil
	}

	err := checkReadOnly(s.Disks, true)
	if err != nil {
		return false, fmt.Errorf("Imported disks are not protected for the preview: %w", err)
	}

	err = s.verifyHolders()
	if err != nil {
		return false, err
	}

	return true, nil
}

// verifyHolders checks, in a preview, that no writable device-mapper device is stacked on an imported disk.
// A violation means the disk was reachable for writing, so it carries ErrOriginalsUnprotected.
func (s PostImportScope) verifyHolders() error {
	if s.Mode != PostImportClonesOnly {
		return nil
	}

	err := checkHolders(s.Disks)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrOriginalsUnprotected, err)
	}

	return nil
}

// finish checks, at the end of a preview and before its teardown, that every imported disk is still read-only and
// that nothing writable is stacked on it. It keeps the error of the run. Register it with defer on the named result
// of the entry point, at function scope.
func (s PostImportScope) finish(result *error) {
	if s.Mode != PostImportClonesOnly {
		return
	}

	err := checkReadOnly(s.Disks, true)
	if err != nil {
		err = fmt.Errorf("%w: %w", ErrOriginalsUnprotected, err)
	}

	*result = errors.Join(*result, err, s.verifyHolders())
}

// ImportedDisk is one imported disk: its source disk, its Incus device and its worker device.
type ImportedDisk struct {
	Source string
	Device string
	Path   string
}

// ResolveImportedDisks returns every Incus disk device with user.migration_source, with its worker device
// (/dev/disk/by-id/scsi-0QEMU_QEMU_HARDDISK_incus_<device>). The disk copy and the disk guard share this rule.
func ResolveImportedDisks(ctx context.Context) ([]ImportedDisk, error) {
	bySource, err := importedDevices(ctx)
	if err != nil {
		return nil, err
	}

	return importedDiskPaths(bySource)
}

// ImportedDisks returns the worker device of every imported disk: each Incus disk device with
// user.migration_source, resolved like the disk copy does (/dev/disk/by-id/scsi-0QEMU_QEMU_HARDDISK_incus_<device>).
// Every disk of the instance that is migrated must have exactly one such device.
func ImportedDisks(ctx context.Context, instance api.Instance) ([]string, error) {
	bySource, err := importedDevices(ctx)
	if err != nil {
		return nil, err
	}

	for i, disk := range instance.Disks {
		// The first disk is always the root disk; the others are migrated only when supported.
		if i > 0 && !disk.Supported {
			continue
		}

		_, ok := bySource[disk.Name]
		if !ok {
			return nil, fmt.Errorf("Migrated disk %q has no Incus device", disk.Name)
		}
	}

	resolved, err := importedDiskPaths(bySource)
	if err != nil {
		return nil, err
	}

	disks := make([]string, 0, len(resolved))
	for _, disk := range resolved {
		disks = append(disks, disk.Path)
	}

	return disks, nil
}

// importedDevices returns the Incus device name of every device with user.migration_source, by source disk.
func importedDevices(ctx context.Context) (map[string]string, error) {
	devices, err := incusDevices(ctx)
	if err != nil {
		return nil, fmt.Errorf("Failed to get the Incus devices: %w", err)
	}

	bySource := map[string]string{}
	for name, config := range devices {
		source := config["user.migration_source"]
		if source == "" {
			continue
		}

		if name == "" || strings.Contains(name, "/") {
			return nil, fmt.Errorf("Unexpected Incus device name %q", name)
		}

		other, ok := bySource[source]
		if ok {
			return nil, fmt.Errorf("Devices %q and %q have the same migration source %q", other, name, source)
		}

		bySource[source] = name
	}

	if len(bySource) == 0 {
		return nil, fmt.Errorf("No Incus device has a migration source")
	}

	return bySource, nil
}

// importedDiskPaths resolves the worker device of every Incus device and returns the disks sorted by that device.
func importedDiskPaths(bySource map[string]string) ([]ImportedDisk, error) {
	disks := make([]ImportedDisk, 0, len(bySource))
	for source, name := range bySource {
		path, err := filepath.EvalSymlinks(filepath.Join(diskByID, incusDiskPrefix+name))
		if err != nil {
			return nil, fmt.Errorf("Failed to find the worker device of Incus device %q: %w", name, err)
		}

		base := filepath.Base(path)
		_, err = os.Stat(filepath.Join(sysBlock, base))
		if err != nil {
			return nil, fmt.Errorf("Worker device %q of Incus device %q is not a block device: %w", path, name, err)
		}

		_, err = os.Stat(filepath.Join(sysBlock, base, "partition"))
		if err == nil {
			return nil, fmt.Errorf("Worker device %q of Incus device %q is a partition, not a disk", path, name)
		}

		if !errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("Failed to inspect the partition attribute of %q: %w", path, err)
		}

		if slices.ContainsFunc(disks, func(disk ImportedDisk) bool { return disk.Path == path }) {
			return nil, fmt.Errorf("Worker device %q belongs to more than one Incus device", path)
		}

		disks = append(disks, ImportedDisk{Source: source, Device: name, Path: path})
	}

	slices.SortFunc(disks, func(a, b ImportedDisk) int { return strings.Compare(a.Path, b.Path) })

	return disks, nil
}

// ProtectImportedDisks makes every imported disk read-only in the worker kernel, with its partitions, before a
// preview. It refuses a worker in which LVM autoactivates volume groups, because an activated logical volume can
// still write a read-only disk. On error, the disks protected so far stay read-only: the next writer clears them.
func ProtectImportedDisks(ctx context.Context, disks []string) error {
	if len(disks) == 0 {
		return fmt.Errorf("No imported disks to protect")
	}

	config, err := lvmAutoActivation(ctx)
	if err != nil {
		return fmt.Errorf("Failed to read the LVM autoactivation setting: %w", err)
	}

	if config != lvmNoAutoActivation {
		return fmt.Errorf("LVM autoactivation is not disabled in the worker (got %q)", config)
	}

	for _, disk := range disks {
		err = ctx.Err()
		if err != nil {
			return err
		}

		err = setDiskReadOnly(disk, true)
		if err != nil {
			return fmt.Errorf("Failed to make %q read-only: %w", disk, err)
		}
	}

	err = checkReadOnly(disks, true)
	if err != nil {
		return err
	}

	// A writable logical volume that exists already may have written an imported disk before the preview.
	return PostImportScope{Mode: PostImportClonesOnly, Disks: disks}.verifyHolders()
}

// SetImportedDisksWritable clears the read-only flag of every imported disk. A copy pass and the final conversion
// call it before they write; a preview that was stopped leaves the flag set.
func SetImportedDisksWritable(disks []string) error {
	if len(disks) == 0 {
		return fmt.Errorf("No imported disks to make writable")
	}

	var errs []error
	for _, disk := range disks {
		err := setDiskReadOnly(disk, false)
		if err != nil {
			errs = append(errs, fmt.Errorf("Failed to make %q writable: %w", disk, err))
		}
	}

	if len(errs) > 0 {
		return errors.Join(errs...)
	}

	return checkReadOnly(disks, false)
}

// checkReadOnly checks the kernel read-only flag of every disk and of each of its partitions.
func checkReadOnly(disks []string, readOnly bool) error {
	want := "0"
	if readOnly {
		want = "1"
	}

	for _, disk := range disks {
		devices, err := diskAndPartitions(filepath.Base(disk))
		if err != nil {
			return err
		}

		for _, dev := range devices {
			value, err := os.ReadFile(filepath.Join(sysBlock, dev, "ro"))
			if err != nil {
				return fmt.Errorf("Failed to read the read-only flag of %q: %w", dev, err)
			}

			if strings.TrimSpace(string(value)) != want {
				return fmt.Errorf("Device %q has read-only flag %q, expected %q", dev, strings.TrimSpace(string(value)), want)
			}
		}
	}

	return nil
}

// diskAndPartitions returns the sysfs path, relative to sysBlock, of a disk and of each of its partitions.
func diskAndPartitions(disk string) ([]string, error) {
	entries, err := os.ReadDir(filepath.Join(sysBlock, disk))
	if err != nil {
		return nil, fmt.Errorf("Failed to read the partitions of %q: %w", disk, err)
	}

	devices := []string{disk}
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}

		_, err := os.Stat(filepath.Join(sysBlock, disk, entry.Name(), "partition"))
		if err == nil {
			devices = append(devices, filepath.Join(disk, entry.Name()))
		} else if !errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("Failed to inspect partition %q of %q: %w", entry.Name(), disk, err)
		}
	}

	return devices, nil
}

// checkHolders refuses a writable device-mapper device stacked on an imported disk or one of its partitions, at any
// depth. The only exception is the dry-run clone of a whole disk, clone_<disk>: dm-clone opens its source read-only.
// A logical volume can never match that name, because its device-mapper name always contains a '-'.
func checkHolders(disks []string) error {
	seen := map[string]bool{}

	var walk func(dev string, clone string) error
	walk = func(dev string, clone string) error {
		holders, err := os.ReadDir(filepath.Join(sysBlock, dev, "holders"))
		if err != nil {
			return fmt.Errorf("Failed to read the holders of %q: %w", dev, err)
		}

		for _, holder := range holders {
			name := holder.Name()

			// Every device stacked above a holder is checked too, also above the exempt clone.
			if !seen[name] {
				seen[name] = true
				err := walk(name, "")
				if err != nil {
					return err
				}
			}

			dmName, err := os.ReadFile(filepath.Join(sysBlock, name, "dm", "name"))
			if err == nil && clone != "" && strings.TrimSuffix(string(dmName), "\n") == clone {
				continue
			}

			value, err := os.ReadFile(filepath.Join(sysBlock, name, "ro"))
			if err != nil {
				return fmt.Errorf("Failed to read the read-only flag of %q: %w", name, err)
			}

			if strings.TrimSpace(string(value)) != "1" {
				return fmt.Errorf("Writable device %q (%s) is stacked on imported disk device %q", name, strings.TrimSpace(string(dmName)), dev)
			}
		}

		return nil
	}

	for _, disk := range disks {
		base := filepath.Base(disk)
		devices, err := diskAndPartitions(base)
		if err != nil {
			return err
		}

		for _, dev := range devices {
			clone := ""
			if dev == base {
				clone = "clone_" + base
			}

			err := walk(dev, clone)
			if err != nil {
				return err
			}
		}
	}

	return nil
}

// activateDiscoveryVGs activates the named, admitted volume groups for discovery, which never writes a logical volume.
// A preview activates them read-only and then checks that nothing writable is stacked on an imported disk.
func activateDiscoveryVGs(ctx context.Context, names []string, scope PostImportScope) error {
	if len(names) == 0 {
		return nil
	}

	// The final conversion writes the imported disks anyway: it activates the volume groups as before, by name. A
	// read-only activation there could stay active if its deactivation failed, and the conversion would then fail.
	if scope.Mode != PostImportClonesOnly {
		return activateNamedVGs(ctx, names)
	}

	args := make([]string, 0, 1+len(names))
	args = append(args, readOnlyVGConfig(names))
	args = append(args, names...)
	err := ActivateVG(ctx, args...)
	if err != nil {
		return errors.Join(err, scope.verifyHolders())
	}

	return scope.verifyHolders()
}

// readOnlyVGConfig is the LVM configuration that activates the logical volumes of the volume groups read-only.
func readOnlyVGConfig(names []string) string {
	quoted := make([]string, 0, len(names))
	for _, name := range names {
		quoted = append(quoted, `"`+name+`"`)
	}

	return "activation { read_only_volume_list = [ " + strings.Join(quoted, ", ") + " ] }"
}

// cloneFilter is the LVM device filter for a dry-run clone volume group: it accepts only the clone loop devices and
// their partitions, and rejects every other device.
func cloneFilter(clones []string) (string, error) {
	if len(clones) == 0 {
		return "", fmt.Errorf("No clone devices for the volume group")
	}

	rules := make([]string, 0, len(clones)+1)
	for _, clone := range clones {
		if !discoveryLoopPath.MatchString(clone) {
			return "", fmt.Errorf("Unexpected clone device %q", clone)
		}

		rules = append(rules, fmt.Sprintf("'a|^%s$|', 'a|^%sp[0-9]+$|'", clone, clone))
	}

	rules = append(rules, "'r|.*|'")

	return "devices { filter = [ " + strings.Join(rules, ", ") + " ] }", nil
}

// getIncusDevices returns the devices of this instance from the Incus guest API.
func getIncusDevices(ctx context.Context) (map[string]map[string]string, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://unix.socket/1.0/devices", nil)
	if err != nil {
		return nil, err
	}

	resp, err := internalUtil.UnixHTTPClient("/dev/incus/sock").Do(req)
	if err != nil {
		return nil, err
	}

	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("Unexpected status %d", resp.StatusCode)
	}

	out, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}

	devices := map[string]map[string]string{}
	err = json.Unmarshal(out, &devices)
	if err != nil {
		return nil, err
	}

	return devices, nil
}

// getLVMAutoActivation returns the effective LVM autoactivation list of the worker.
func getLVMAutoActivation(ctx context.Context) (string, error) {
	out, err := internalUtil.RunProbe(ctx, probeTimeout, "lvmconfig", "--type", "full", "activation/auto_activation_volume_list")
	return strings.TrimSpace(out), err
}

// setBlockDeviceReadOnly sets or clears the kernel read-only flag of a block device (BLKROSET).
func setBlockDeviceReadOnly(device string, readOnly bool) error {
	f, err := os.OpenFile(device, os.O_RDONLY, 0)
	if err != nil {
		return err
	}

	value := 0
	if readOnly {
		value = 1
	}

	err = unix.IoctlSetPointerInt(int(f.Fd()), unix.BLKROSET, value)

	return errors.Join(err, f.Close())
}
