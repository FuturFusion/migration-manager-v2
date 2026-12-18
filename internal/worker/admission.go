package worker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	internalUtil "github.com/FuturFusion/migration-manager/internal/util"
)

// resolveDevice resolves a device path to its canonical /dev node. Tests replace it.
var resolveDevice = resolveBlockDevice

// resolveBlockDevice resolves a device path and checks that the result is a block device: a stale regular file at a
// device name is not the device.
func resolveBlockDevice(path string) (string, error) {
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		return "", err
	}

	info, err := os.Stat(resolved)
	if err != nil {
		return "", err
	}

	if info.Mode()&os.ModeDevice == 0 || info.Mode()&os.ModeCharDevice != 0 {
		return "", fmt.Errorf("%q is not a block device", resolved)
	}

	return resolved, nil
}

// pvInfo is one physical volume of an admitted volume group and the imported disk it is on.
type pvInfo struct {
	Path   string
	Parent string
}

// admittedStorage is the storage that a post-import run may use: the imported disks, their partitions, and the volume
// groups whose physical volumes are all on them. Nothing else is activated, cloned or mounted.
type admittedStorage struct {
	// devices maps each imported disk and each of its partitions to the imported disk.
	devices map[string]string

	// vgs maps each admitted volume group to its physical volumes.
	vgs map[string][]pvInfo

	// lvs holds the logical volumes of the admitted volume groups, as "<vg>/<lv>".
	lvs map[string]bool
}

// admitStorage decides, before any volume group is activated, which devices a post-import run may use.
func admitStorage(scope PostImportScope, disks internalUtil.LSBLKOutput, lvs LVSOutput, pvs LVSOutput) (admittedStorage, error) {
	a := admittedStorage{devices: map[string]string{}, vgs: map[string][]pvInfo{}, lvs: map[string]bool{}}
	for _, disk := range scope.Disks {
		path, err := resolveDevice(disk)
		if err != nil {
			return admittedStorage{}, fmt.Errorf("Failed to resolve imported disk %q: %w", disk, err)
		}

		members, err := diskAndPartitions(filepath.Base(path))
		if err != nil {
			return admittedStorage{}, err
		}

		for _, member := range members {
			a.devices["/dev/"+filepath.Base(member)] = path
		}
	}

	err := a.checkBoot(disks)
	if err != nil {
		return admittedStorage{}, err
	}

	err = checkVGNames(lvs, pvs)
	if err != nil {
		return admittedStorage{}, err
	}

	byVG := map[string][]string{}
	for _, report := range pvs.Report {
		for _, pv := range report.PV {
			if pv.VGName != "" {
				byVG[pv.VGName] = append(byVG[pv.VGName], pv.PVName)
			}
		}
	}

	names := make([]string, 0, len(byVG))
	for name := range byVG {
		names = append(names, name)
	}

	slices.Sort(names)
	for _, name := range names {
		var admitted []pvInfo
		var foreign []string
		for _, pv := range byVG[name] {
			path := ""
			err := errors.New("not a device path")
			if strings.HasPrefix(pv, "/dev/") {
				path, err = resolveDevice(pv)
			}

			if err != nil {
				// pvs names a missing physical volume "[unknown]": the volume group is incomplete.
				return admittedStorage{}, fmt.Errorf("Volume group %q has a missing or unresolvable physical volume %q", name, pv)
			}

			parent, ok := a.devices[path]
			if !ok {
				foreign = append(foreign, pv)
				continue
			}

			admitted = append(admitted, pvInfo{Path: path, Parent: parent})
		}

		if len(admitted) > 0 && len(foreign) > 0 {
			return admittedStorage{}, fmt.Errorf("Volume group %q has physical volumes outside the imported disks: %s", name, strings.Join(foreign, ", "))
		}

		if len(admitted) > 0 {
			a.vgs[name] = admitted
		}
	}

	// A volume group with logical volumes but no physical volume record is neither admitted nor known to be foreign.
	for _, report := range lvs.Report {
		for _, lv := range report.LV {
			_, ok := byVG[lv.VGName]
			if !ok {
				return admittedStorage{}, fmt.Errorf("No PV record for volume group %q", lv.VGName)
			}

			_, ok = a.vgs[lv.VGName]
			if ok {
				a.lvs[lv.VGName+"/"+lv.LVName] = true
			}
		}
	}

	return a, nil
}

// checkBoot checks that exactly one disk has the serial incus_root, and that it is an imported disk.
func (a admittedStorage) checkBoot(disks internalUtil.LSBLKOutput) error {
	var boot []string
	for _, disk := range disks.BlockDevices {
		if disk.Serial == "incus_root" {
			boot = append(boot, disk.Path)
		}
	}

	if len(boot) == 0 {
		return errors.New("No disk with serial incus_root")
	}

	if len(boot) > 1 {
		return errors.New("Multiple disks with serial incus_root")
	}

	path, err := resolveDevice(boot[0])
	if err != nil {
		return fmt.Errorf("Failed to resolve the boot disk %q: %w", boot[0], err)
	}

	if a.devices[path] != path {
		return fmt.Errorf("The boot disk %q is not an imported disk", boot[0])
	}

	return nil
}

// admittedRoot admits the selected root device again and returns the name of its volume group (none for a plain root)
// and the physical volumes of that group.
func admittedRoot(ctx context.Context, scope PostImportScope, root string, kind PartitionType) ([]string, []pvInfo, error) {
	_, _, _, admitted, err := scanAdmitted(ctx, scope)
	if err != nil {
		return nil, nil, err
	}

	_, pvs, err := admitted.device(root, root, kind)
	if err != nil || kind != PARTITION_TYPE_LVM {
		return nil, nil, err
	}

	dev, _ := strings.CutPrefix(root, "/dev/")
	vg, _, _ := strings.Cut(dev, "/")
	return []string{vg}, pvs, nil
}

// checkVGNames refuses two volume groups with one name (for example disks of cloned VMs): their /dev paths are
// ambiguous.
func checkVGNames(lvs LVSOutput, pvs LVSOutput) error {
	uuids := map[string]string{}
	var vgs [][2]string
	for _, report := range lvs.Report {
		for _, lv := range report.LV {
			vgs = append(vgs, [2]string{lv.VGName, lv.VGUUID})
		}
	}

	for _, report := range pvs.Report {
		for _, pv := range report.PV {
			if pv.VGName != "" {
				vgs = append(vgs, [2]string{pv.VGName, pv.VGUUID})
			}
		}
	}

	for _, vg := range vgs {
		uuid, ok := uuids[vg[0]]
		if ok && uuid != vg[1] {
			return fmt.Errorf("Several volume groups have the name %q", vg[0])
		}

		uuids[vg[0]] = vg[1]
	}

	return nil
}

// activeNames returns the sorted admitted volume groups that hold logical volumes: the only ones to activate.
func (a admittedStorage) activeNames(lvs LVSOutput) ([]string, error) {
	var names []string
	for _, report := range lvs.Report {
		for _, lv := range report.LV {
			_, ok := a.vgs[lv.VGName]
			if !ok || slices.Contains(names, lv.VGName) {
				continue
			}

			if !vgNameRegex.MatchString(lv.VGName) {
				return nil, fmt.Errorf("Unexpected volume group name %q", lv.VGName)
			}

			names = append(names, lv.VGName)
		}
	}

	slices.Sort(names)
	return names, nil
}

// filter returns the reports with the rows of admitted volume groups only.
func (a admittedStorage) filter(lvs LVSOutput, pvs LVSOutput) (LVSOutput, LVSOutput) {
	// Each report gets new row slices: [:0:0] keeps the element type and shares no array with the input.
	outLVs := LVSOutput{Report: slices.Clone(lvs.Report)}
	for i := range outLVs.Report {
		rows := outLVs.Report[i].LV[:0:0]
		for _, lv := range lvs.Report[i].LV {
			_, ok := a.vgs[lv.VGName]
			if ok {
				rows = append(rows, lv)
			}
		}

		outLVs.Report[i].LV = rows
	}

	outPVs := LVSOutput{Report: slices.Clone(pvs.Report)}
	for i := range outPVs.Report {
		rows := outPVs.Report[i].PV[:0:0]
		for _, pv := range pvs.Report[i].PV {
			_, ok := a.vgs[pv.VGName]
			if ok {
				rows = append(rows, pv)
			}
		}

		outPVs.Report[i].PV = rows
	}

	return outLVs, outPVs
}

// device checks that a mount source is admitted: a plain device on an imported disk, or a logical volume of an
// admitted volume group. It returns the imported disk of a plain device, and the physical volumes of a logical volume.
func (a admittedStorage) device(source string, path string, kind PartitionType) (string, []pvInfo, error) {
	if kind == PARTITION_TYPE_LVM {
		dev, ok := strings.CutPrefix(path, "/dev/")
		vg, lv, _ := strings.Cut(dev, "/")
		pvs, admitted := a.vgs[vg]
		if !ok || lv == "" || strings.Contains(lv, "/") || !admitted || !a.lvs[dev] {
			return "", nil, fmt.Errorf("Refusing to mount %q (%s): it is not a logical volume of an imported disk", source, path)
		}

		return "", pvs, nil
	}

	resolved, err := resolveDevice(path)
	if err != nil {
		return "", nil, fmt.Errorf("Failed to resolve %q (%s): %w", source, path, err)
	}

	parent, ok := a.devices[resolved]
	if !ok {
		return "", nil, fmt.Errorf("Refusing to mount %q (%s): it is not on an imported disk", source, path)
	}

	return parent, nil, nil
}
