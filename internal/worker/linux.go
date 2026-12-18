package worker

import (
	"bufio"
	"bytes"
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"syscall"

	"github.com/lxc/incus/v7/shared/osinfo"
	"github.com/lxc/incus/v7/shared/util"

	internalUtil "github.com/FuturFusion/migration-manager/internal/util"
	"github.com/FuturFusion/migration-manager/shared/api"
)

//go:embed scripts/*
var embeddedScripts embed.FS

type PartitionType string

const (
	PARTITION_TYPE_UNKNOWN PartitionType = "unknown"
	PARTITION_TYPE_PLAIN   PartitionType = "plain"
	PARTITION_TYPE_LVM     PartitionType = "lvm"
)

type LVSOutput struct {
	Report []struct {
		LV []struct {
			VGName string `json:"vg_name"`
			VGUUID string `json:"vg_uuid"`
			LVName string `json:"lv_name"`
		} `json:"lv"`
		PV []struct {
			VGName string `json:"vg_name"`
			VGUUID string `json:"vg_uuid"`
			PVName string `json:"pv_name"`
		} `json:"pv"`
	} `json:"report"`
}

const (
	chrootMountPath string = "/run/mount/target/"
	logDir          string = "migration-manager"
)

// LinuxDoPostMigrationConfig prepares the guest OS and agent on the imported disks.
func LinuxDoPostMigrationConfig(ctx context.Context, instance api.Instance, distro osinfo.Distro, distroVersion string, agent *api.IncusAgentConfig, scope PostImportScope) (err error) {
	dryRun, err := scope.check()
	if err != nil {
		return err
	}

	// Clear any existing logs from a previousr run.
	err = os.RemoveAll(filepath.Join("/tmp", logDir))
	if err != nil {
		return err
	}

	err = os.MkdirAll(filepath.Join("/tmp", logDir), 0o755)
	if err != nil {
		return err
	}

	// Get the disto's major version, if possible.
	if distro == osinfo.OtherDistro {
		if agent != nil && agent.Features != nil {
			return fmt.Errorf("Cannot configure Incus agent for an unknown Linux distribution")
		}

		slog.Info("Could not determine Linux distribution, not performing any post-migration actions")
		return nil
	}

	slog.Info("Preparing to perform post-migration configuration of VM")

	err = cleanupClones(ctx)
	if err != nil {
		return fmt.Errorf("Failed to attempt cleanup of stale clone state: %w", err)
	}

	var mappings map[string]map[string]string
	defer finishCloneCleanup(ctx, &err)

	// Before the teardown, check that nothing writable reached an imported disk during the preview.
	defer scope.finish(&err)

	// Determine the root partition.
	rootParent, rootPart, rootType, rootOpts, err := determineRootPartition(ctx, looksLikeLinuxRootPartition, scope, true)
	if err != nil {
		return err
	}

	plan, err := getRequiredMounts(ctx, looksLikeLinuxRootPartition, scope)
	if err != nil {
		return err
	}

	err = checkRootPlan(plan, rootParent, rootPart, rootType, rootOpts)
	if err != nil {
		return err
	}

	if dryRun {
		mappings, err = setupDiskClone(ctx, plan.Devices)
		if err != nil {
			return err
		}

		for vgName, sourceToClone := range mappings {
			if vgName != "" {
				// Only the clone devices may provide the volume group, never the imported disks.
				clones := []string{}
				for _, clone := range sourceToClone {
					clones = append(clones, clone)
				}

				slices.Sort(clones)
				var filter string
				filter, err = cloneFilter(clones)
				if err != nil {
					return err
				}

				slog.Info("Activating volume groups with filter", slog.String("config", filter), slog.String("vg_name", vgName))
				err = ActivateVG(ctx, filter, vgName)
				if err != nil {
					return errors.Join(err, scope.verifyHolders())
				}

				err = scope.verifyHolders()
				if err != nil {
					return err
				}
			}

			for src, clone := range sourceToClone {
				partType := PARTITION_TYPE_PLAIN
				if vgName != "" {
					partType = PARTITION_TYPE_LVM
				}

				if partType == PARTITION_TYPE_PLAIN && src == rootParent {
					var clonePart string
					clonePart, err = getMatchingPartition(ctx, rootPart, clone)
					if err != nil {
						return err
					}

					rootPart = clonePart
				}

				// After activating the VG, ensure the mapping is to a dry-run clone.
				err = verifyCloneBacked(ctx, clone)
				if err != nil {
					return err
				}
			}
		}

		err = verifyCloneBacked(ctx, rootPart)
		if err != nil {
			return err
		}
	} else {
		var names []string
		names, err = mountPlanVGs(plan.Devices)
		if err != nil {
			return err
		}

		// Registered before the activation, so that a partial activation is released too.
		defer finishVG(ctx, &err, names)

		err = activateNamedVGs(ctx, names)
		if err != nil {
			return err
		}
	}

	// Mount the migrated root partition.
	err = requireUnmounted(chrootMountPath)
	if err != nil {
		return err
	}

	defer finishUnmount(ctx, &err, chrootMountPath)

	err = mountChecked(chrootMountPath, guestMountFlags, func() error {
		return DoMount(ctx, rootPart, chrootMountPath, guestMountOptions(optionTokens(rootOpts)))
	})
	if err != nil {
		return err
	}

	// Check each target after its parent is mounted so guest links cannot redirect the bind.
	bindOpts := []string{"-o", "bind"}
	for _, source := range []string{"/dev", "/proc", "/sys"} {
		var target string
		target, err = guestMountDir(chrootMountPath, source)
		if err != nil {
			return err
		}

		err = requireUnmounted(target)
		if err != nil {
			return err
		}

		defer finishUnmount(ctx, &err, target) //nolint:revive

		err = mountVerifiedGuest(ctx, source+"/", target, bindOpts)
		if err != nil {
			return err
		}
	}

	// Sometimes resolv.conf is a symlink to /run/... which wouldn't exist in a chroot.
	resolvTarget, bind, err := resolvConfMountTarget(chrootMountPath)
	if err != nil {
		return err
	}

	if bind {
		slog.Info("Bind-mounting /etc/resolv.conf")
		err = requireUnmounted(resolvTarget)
		if err != nil {
			return err
		}

		defer finishUnmount(ctx, &err, resolvTarget)

		err = mountVerifiedGuest(ctx, "/etc/resolv.conf", resolvTarget, bindOpts)
		if err != nil {
			return err
		}
	}

	// Mount additional file systems, such as /var/ on a different partition, as the plan read them once from fstab.
	for _, mnt := range plan.Mounts {
		opts := mnt.Options

		// Both modes mount the device that the plan resolved, so the preview and the final conversion use the same one.
		p, ok := plan.Devices[mnt.Device]
		if !ok {
			return fmt.Errorf("Refusing to mount fstab device %q: it is not in the mount plan", mnt.Source)
		}

		log := slog.With(slog.String("fstab", mnt.Source), slog.String("path", p.Path), slog.String("parent", p.Parent))
		dev := p.Path
		if dryRun {
			// A dry run mounts only dry-run clones; it never falls back to the imported device.
			log.Info("Finding fstab entry in lsblk")
			if p.Type != PARTITION_TYPE_LVM {
				// The filtered activation above builds the logical volumes on the clones; a partition needs its clone.
				dev = ""
				for _, sourceToClone := range mappings {
					clone, ok := sourceToClone[p.Parent]
					if ok {
						var part string
						part, err = getMatchingPartition(ctx, p.Path, clone)
						if err != nil {
							return err
						}

						log.Info("Found a matching fstab clone", slog.String("clone", part))
						dev = part
						break
					}
				}

				if dev == "" {
					return fmt.Errorf("Refusing to mount fstab device %q in a dry run: no clone of %q", mnt.Source, p.Parent)
				}
			}

			err = verifyCloneBacked(ctx, dev)
			if err != nil {
				return err
			}
		}

		// Checked after the parent mounts, which the plan orders first, so the walk sees the tree that the mount will use.
		var target string
		target, err = guestMountDir(chrootMountPath, mnt.Target)
		if err != nil {
			return err
		}

		err = requireUnmounted(target)
		if err != nil {
			return err
		}

		defer finishUnmount(ctx, &err, target) //nolint:revive

		log.Info("Mounting the disk from fstab", slog.String("device", dev), slog.String("target", target), slog.String("opts", strings.Join(opts, ",")))
		err = mountChecked(target, guestMountFlags, func() error {
			return mountVerifiedGuest(ctx, dev, target, opts)
		})
		if err != nil {
			return err
		}
	}

	var versionInt int
	if distro != osinfo.UbuntuLinux && distroVersion != "" {
		versionInt, err = strconv.Atoi(distroVersion)
		if err != nil {
			return fmt.Errorf("Failed to parse distro version %q for distro %q: %w", distroVersion, distro, err)
		}
	}

	err = configureIncusAgent(chrootMountPath, filepath.Join("etc", "incus-agent.yml"), agent)
	if err != nil {
		return err
	}

	// Install incus-agent into the VM.
	err = runScriptInChroot(ctx, "install-incus-agent.sh")
	if err != nil {
		return err
	}

	if distro.IsRHELDerivative() && distro != osinfo.AmazonLinux {
		err = runScriptInChroot(ctx, "redhat-purge-open-vm-tools.sh")
		if err != nil {
			return err
		}

		err = runScriptInChroot(ctx, "dracut-add-virtio-drivers.sh", string(rootType))
		if err != nil {
			return err
		}

		if distroVersion != "" {
			// Setup incus-agent service override for older versions of RHEL.
			if versionInt > 0 && versionInt <= 7 {
				err = runScriptInChroot(ctx, "add-incus-agent-override-for-old-systemd.sh")
				if err != nil {
					return err
				}
			}
		}
	}

	if distro == osinfo.DebianLinux {
		if distroVersion != "" && versionInt <= 8 {
			err = runScriptInChroot(ctx, "add-incus-agent-override-for-old-systemd.sh")
			if err != nil {
				return err
			}
		}
	}

	switch distro {
	case osinfo.DebianLinux, osinfo.UbuntuLinux:
		err = runScriptInChroot(ctx, "debian-purge-open-vm-tools.sh")
		if err != nil {
			return err
		}

	case osinfo.SUSELinux:
		err = runScriptInChroot(ctx, "suse-purge-open-vm-tools.sh")
		if err != nil {
			return err
		}

		err = runScriptInChroot(ctx, "dracut-add-virtio-drivers.sh", string(rootType))
		if err != nil {
			return err
		}
	}

	// Setup udev rules to create network device aliases.
	err = applyLinuxUdevRules(ctx, "/dev/incus/sock", func(name string, args ...string) error {
		return runScriptInChroot(ctx, name, args...)
	})
	if err != nil {
		return err
	}

	if !instance.LegacyBoot {
		err = runScriptInChroot(ctx, "reinstall-grub-uefi.sh")
		if err != nil {
			return err
		}
	}

	if !dryRun {
		srcDir := filepath.Join("/tmp", logDir)
		tgtDir := filepath.Join(chrootMountPath, "var/log", logDir)
		err = internalUtil.DirCopy(srcDir, tgtDir)
		if err != nil {
			return err
		}
	}

	slog.Info("Post-migration configuration complete!")
	return nil
}

// ActivateVG activates volume groups with an LVM configuration and the names that follow it; without them vgchange
// would activate every visible volume group.
func ActivateVG(ctx context.Context, opts ...string) error {
	if len(opts) < 2 || opts[0] == "" {
		return errors.New("No volume group to activate")
	}

	err := checkVGNameArgs(opts[1:])
	if err != nil {
		return err
	}

	args := make([]string, 0, len(opts)+3)
	args = append(args, "-a", "y", "--config")
	args = append(args, opts...)
	_, _, err = runCommand(ctx, storageTimeout, nil, nil, "vgchange", args...)
	return err
}

// checkVGNameArgs checks that each vgchange argument after the options is a volume group name, never an option.
func checkVGNameArgs(names []string) error {
	for _, name := range names {
		if !vgNameRegex.MatchString(name) {
			return fmt.Errorf("Unexpected volume group name %q", name)
		}
	}

	return nil
}

func mountPlanVGs(plan map[string]mountInfo) ([]string, error) {
	var names []string
	for _, mnt := range plan {
		if mnt.Type != PARTITION_TYPE_LVM {
			continue
		}

		dev, ok := strings.CutPrefix(mnt.Path, "/dev/")
		vg, lv, _ := strings.Cut(dev, "/")
		if !ok || !vgNameRegex.MatchString(vg) || lv == "" || strings.Contains(lv, "/") {
			return nil, fmt.Errorf("Invalid LVM mount path %q", mnt.Path)
		}

		names = append(names, vg)
	}

	slices.Sort(names)
	return slices.Compact(names), nil
}

func activateNamedVGs(ctx context.Context, names []string) error {
	// Without a name vgchange would activate every visible VG.
	if len(names) == 0 {
		return nil
	}

	err := checkVGNameArgs(names)
	if err != nil {
		return err
	}

	args := append([]string{"-a", "y"}, names...)
	_, _, err = runCommand(ctx, storageTimeout, nil, nil, "vgchange", args...)
	return err
}

// DeactivateVG deactivates the named volume groups only; without a name vgchange would touch every visible group.
func DeactivateVG(ctx context.Context, names []string) error {
	if len(names) == 0 {
		return nil
	}

	err := checkVGNameArgs(names)
	if err != nil {
		return err
	}

	args := append([]string{"-a", "n"}, names...)
	_, _, err = runCommand(ctx, storageTimeout, nil, nil, "vgchange", args...)
	return err
}

var errNoBTRFSRoot = errors.New("No btrfs root")

type rootCandidate struct {
	parent string
	path   string
	kind   PartitionType
	btrfs  bool
	opts   []string
}

type rootMatcher func(context.Context, string, []string) (bool, error)

type rootProbes struct {
	resolve func(string) (string, error)
	lstat   func(string) (os.FileInfo, error)
	subvol  func(context.Context, string) (string, error)
	match   rootMatcher
}

// A device may occur below multiple disks. Any boot-disk ancestry counts.
func rootVGs(disks internalUtil.LSBLKOutput, pvs LVSOutput, resolve func(string) (string, error)) (map[string]bool, error) {
	// First by the path that lsblk shows, as a device can be below several disks; then by the resolved path.
	paths := map[string]bool{}
	var visit func(internalUtil.LSBLKFields, bool)
	visit = func(dev internalUtil.LSBLKFields, boot bool) {
		paths[dev.Path] = paths[dev.Path] || boot
		for _, child := range dev.Children {
			visit(child, boot)
		}
	}

	for _, disk := range disks.BlockDevices {
		visit(disk, disk.Serial == "incus_root")
	}

	raws := make([]string, 0, len(paths))
	for raw := range paths {
		raws = append(raws, raw)
	}

	slices.Sort(raws)

	owners := map[string]bool{}
	var bootErr error
	for _, raw := range raws {
		// A device that does not resolve cannot back a PV: a PV on it then has no backing disk. But below the boot
		// disk, it can hide that an alias of a PV is on the boot disk.
		path, err := resolve(raw)
		if err != nil {
			if paths[raw] && bootErr == nil {
				bootErr = fmt.Errorf("Failed to resolve block device %q of the boot disk: %w", raw, err)
			}

			continue
		}

		owners[path] = owners[path] || paths[raw]
	}

	groups := map[string]bool{}
	for _, pv := range pvs.Report[0].PV {
		path, err := resolve(pv.PVName)
		if err != nil {
			return nil, fmt.Errorf("Failed to resolve PV %q: %w", pv.PVName, err)
		}

		boot, found := owners[path]
		if !found {
			return nil, fmt.Errorf("No backing disk for PV %q in volume group %q", pv.PVName, pv.VGName)
		}

		// A PV without a volume group is checked, but it holds no LV.
		if pv.VGName != "" {
			groups[pv.VGName] = groups[pv.VGName] || boot
		}
	}

	for _, onBoot := range groups {
		if !onBoot && bootErr != nil {
			return nil, bootErr
		}
	}

	return groups, nil
}

func rootCandidates(disks internalUtil.LSBLKOutput, lvs, pvs LVSOutput, resolve func(string) (string, error)) ([]rootCandidate, []rootCandidate, error) {
	var boot, other []rootCandidate
	found := false
	for _, disk := range disks.BlockDevices {
		if disk.Serial != "incus_root" {
			continue
		}

		if found {
			return nil, nil, errors.New("Multiple disks with serial incus_root")
		}

		found = true
		for _, p := range disk.Children {
			if p.PartN <= 0 {
				continue
			}

			if p.Name == "" || p.PKName == "" {
				return nil, nil, fmt.Errorf("Unable to determine root disk: %+v", disk)
			}

			boot = append(boot, rootCandidate{
				parent: "/dev/" + p.PKName,
				path:   "/dev/" + p.Name,
				kind:   PARTITION_TYPE_PLAIN,
				btrfs:  p.FSType == "btrfs",
			})
		}
	}

	if !found {
		return nil, nil, errors.New("No disk with serial incus_root")
	}

	volumes := slices.Clone(lvs.Report[0].LV)
	if len(volumes) == 0 {
		return boot, nil, nil
	}

	err := checkVGNames(lvs, pvs)
	if err != nil {
		return nil, nil, err
	}

	groups, err := rootVGs(disks, pvs, resolve)
	if err != nil {
		return nil, nil, err
	}

	sort.Slice(volumes, func(i, j int) bool {
		if volumes[i].VGName != volumes[j].VGName {
			return volumes[i].VGName < volumes[j].VGName
		}

		return volumes[i].LVName < volumes[j].LVName
	})

	for _, lv := range volumes {
		onBoot, ok := groups[lv.VGName]
		if !ok {
			return nil, nil, fmt.Errorf("No PV record for volume group %q", lv.VGName)
		}

		path := "/dev/" + lv.VGName + "/" + lv.LVName
		candidate := rootCandidate{parent: path, path: path, kind: PARTITION_TYPE_LVM}
		if onBoot {
			boot = append(boot, candidate)
		} else {
			other = append(other, candidate)
		}
	}

	return boot, other, nil
}

func selectRoot(ctx context.Context, disks internalUtil.LSBLKOutput, lvs, pvs LVSOutput, unique bool, probe rootProbes) (rootCandidate, error) {
	err := ctx.Err()
	if err != nil {
		return rootCandidate{}, err
	}

	boot, other, err := rootCandidates(disks, lvs, pvs, probe.resolve)
	if err != nil {
		return rootCandidate{}, err
	}

	// A root on the top level of a btrfs file system is a last resort: it is tried only when no other root matches on
	// either stage, so that it never changes a selection that works without it.
	type rootStage struct {
		where      string
		candidates []rootCandidate
		topLevel   *rootStage
	}

	topBoot := &rootStage{where: "on"}
	topOther := &rootStage{where: "outside"}
	for _, stage := range []*rootStage{
		{where: "on", candidates: boot, topLevel: topBoot},
		{where: "outside", candidates: other, topLevel: topOther},
		topBoot,
		topOther,
	} {
		var root rootCandidate
		var matches []string
		for _, c := range stage.candidates {
			err = ctx.Err()
			if err != nil {
				return rootCandidate{}, err
			}

			if c.kind == PARTITION_TYPE_LVM {
				_, err = probe.lstat(c.path)
				stop := stopError(ctx, err)
				if stop != nil {
					return rootCandidate{}, stop
				}

				if errors.Is(err, os.ErrNotExist) {
					slog.Debug("Skipping inactive LV", slog.String("path", c.path))
					continue
				}

				if err != nil {
					return rootCandidate{}, fmt.Errorf("Failed to inspect LV %q: %w", c.path, err)
				}
			}

			if c.btrfs && stage.topLevel != nil {
				subvol, err := probe.subvol(ctx, c.path)
				stop := stopError(ctx, err)
				if stop != nil {
					return rootCandidate{}, stop
				}

				if errors.Is(err, errNoBTRFSRoot) {
					slog.Debug("Skipping btrfs partition", slog.String("path", c.path), slog.Any("reason", err))
					continue
				}

				if err != nil {
					return rootCandidate{}, err
				}

				c.opts = []string{"-o", subvol}
				if btrfsTopLevelRoot(subvol) {
					stage.topLevel.candidates = append(stage.topLevel.candidates, c)
					continue
				}
			}

			ok, err := probe.match(ctx, c.path, c.opts)
			if err != nil || ctx.Err() != nil {
				return rootCandidate{}, errors.Join(err, ctx.Err())
			}

			if ok {
				root = c
				matches = append(matches, c.path)
				if !unique {
					break
				}
			}
		}

		if len(matches) > 1 {
			slices.Sort(matches)
			return rootCandidate{}, fmt.Errorf("Ambiguous guest root %s the boot disk: %s", stage.where, strings.Join(matches, ", "))
		}

		if len(matches) == 1 {
			if stage.where == "outside" {
				slog.Info("Selected guest root outside the boot disk", slog.String("path", root.path))
			}

			return root, nil
		}
	}

	err = ctx.Err()
	if err != nil {
		return rootCandidate{}, err
	}

	return rootCandidate{}, errors.New("Failed to determine the root partition")
}

// btrfsTopLevelRoot reports a selector of a root on the top level of a btrfs file system: getBTRFSTopSubvol returns
// a subvolid selector only for that root, and a subvol path for every other root.
func btrfsTopLevelRoot(selector string) bool {
	return strings.HasPrefix(selector, "subvolid=")
}

func determineRootPartition(ctx context.Context, match rootMatcher, scope PostImportScope, unique bool) (parent string, partition string, kind PartitionType, opts []string, err error) {
	lvs, pvs, partitions, admitted, err := scanAdmitted(ctx, scope)
	if err != nil {
		return "", "", PARTITION_TYPE_UNKNOWN, nil, err
	}

	names, err := admitted.activeNames(lvs)
	if err != nil {
		return "", "", PARTITION_TYPE_UNKNOWN, nil, err
	}

	// Registered before the activation, so that a partial activation is released too.
	defer finishVG(ctx, &err, names)

	err = activateDiscoveryVGs(ctx, names, scope)
	if err != nil {
		return "", "", PARTITION_TYPE_UNKNOWN, nil, err
	}

	if len(names) > 0 {
		// The activated logical volumes appear only now.
		partitions, err = internalUtil.ScanPartitions(ctx, "")
		if err != nil {
			return "", "", PARTITION_TYPE_UNKNOWN, nil, err
		}

		err = admitted.checkBoot(partitions)
		if err != nil {
			return "", "", PARTITION_TYPE_UNKNOWN, nil, err
		}
	}

	// Only the admitted volume groups give root candidates.
	lvs, pvs = admitted.filter(lvs, pvs)
	root, err := selectRoot(ctx, partitions, lvs, pvs, unique, rootProbes{
		resolve: resolveDevice,
		lstat:   os.Lstat,
		subvol:  getBTRFSTopSubvol,
		match:   match,
	})
	if err != nil {
		return "", "", PARTITION_TYPE_UNKNOWN, nil, err
	}

	// The selected root must be admitted storage, and its options a valid btrfs selector.
	_, _, err = admitted.device(root.path, root.path, root.kind)
	if err != nil {
		return "", "", PARTITION_TYPE_UNKNOWN, nil, err
	}

	err = checkSelectorOptions(root.opts)
	if err != nil {
		return "", "", PARTITION_TYPE_UNKNOWN, nil, err
	}

	return root.parent, root.path, root.kind, root.opts, nil
}

// scanAdmitted reads the LVM reports and the block devices without activating anything, and admits the storage that
// the run may use.
func scanAdmitted(ctx context.Context, scope PostImportScope) (lvs LVSOutput, pvs LVSOutput, partitions internalUtil.LSBLKOutput, admitted admittedStorage, err error) {
	lvs, err = scanVGs(ctx)
	if err != nil {
		return lvs, pvs, partitions, admitted, err
	}

	pvs, err = scanPVs(ctx)
	if err != nil {
		return lvs, pvs, partitions, admitted, err
	}

	partitions, err = internalUtil.ScanPartitions(ctx, "")
	if err != nil {
		return lvs, pvs, partitions, admitted, err
	}

	admitted, err = admitStorage(scope, partitions, lvs, pvs)
	return lvs, pvs, partitions, admitted, err
}

func runScriptInChroot(ctx context.Context, scriptName string, args ...string) error {
	logFile, _ := strings.CutSuffix(scriptName, ".sh")

	slog.Info("Executing script", slog.String("command", strings.Join(append([]string{scriptName}, args...), " ")))
	// Get the embedded script's contents.
	script, err := embeddedScripts.ReadFile(filepath.Join("scripts/", scriptName))
	if err != nil {
		return err
	}

	err = ctx.Err()
	if err != nil {
		return err
	}

	err = os.WriteFile(filepath.Join(chrootMountPath, scriptName), script, 0o755)
	if err != nil {
		return err
	}

	defer func() { _ = os.Remove(filepath.Join(chrootMountPath, scriptName)) }()

	// Run the script within the chroot.
	cmdArgs := make([]string, 0, len(args)+2)
	cmdArgs = append(cmdArgs, chrootMountPath, filepath.Join("/", scriptName))
	cmdArgs = append(cmdArgs, args...)

	env := []string{"PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"}
	f, err := os.Create(filepath.Join("/tmp", logDir, logFile+".log"))
	if err != nil {
		return err
	}

	defer f.Close()

	_, _, err = runCommand(ctx, guestScriptTimeout, env, f, "chroot", cmdArgs...)
	return err
}

func scanVGs(ctx context.Context) (LVSOutput, error) {
	return scanLVM(ctx, "lvs", "vg_name,vg_uuid,lv_name")
}

func scanPVs(ctx context.Context) (LVSOutput, error) {
	return scanLVM(ctx, "pvs", "vg_name,vg_uuid,pv_name")
}

func scanLVM(ctx context.Context, command, fields string) (LVSOutput, error) {
	ret := LVSOutput{}
	output, _, err := runCommand(ctx, storageTimeout, nil, nil, command, "-o", fields, "--reportformat", "json")
	if err != nil {
		return ret, err
	}

	err = json.Unmarshal([]byte(output), &ret)
	if err != nil {
		return ret, err
	}

	if len(ret.Report) != 1 {
		return ret, fmt.Errorf("Unexpected report count from %s: %d", command, len(ret.Report))
	}

	return ret, nil
}

func isRootFS(base string) bool {
	// If /usr/ and /etc/ exist, this is probably the root partition.
	return util.PathExists(filepath.Join(base, "usr")) && util.PathExists(filepath.Join(base, "etc"))
}

func looksLikeLinuxRootPartition(ctx context.Context, partition string, opts []string) (bool, error) {
	// Mount the potential root partition through a discovery overlay: the imported device is never written.
	closeMount, ok, err := mountDiscovery(ctx, partition, opts)
	if err != nil || !ok {
		return false, err
	}

	isRoot := isRootFS(chrootMountPath)

	return isRoot, closeMount()
}

// maxFstabBytes is the largest guest /etc/fstab that the conversion reads.
const maxFstabBytes = 1 << 20

func getAdditionalMounts(root string) ([]map[string]string, error) {
	data, err := readGuestFstab(root)
	if err != nil || data == nil {
		return nil, err
	}

	return parseFstab(bytes.NewReader(data))
}

// readGuestFstab reads the guest /etc/fstab inside the guest root only: a link that leaves the root is refused, and a
// FIFO, device or socket is refused before a read can block. It returns nil when the guest has no /etc/fstab.
func readGuestFstab(root string) ([]byte, error) {
	r, err := os.OpenRoot(root)
	if err != nil {
		return nil, err
	}

	defer func() { _ = r.Close() }()

	f, err := r.OpenFile("etc/fstab", os.O_RDONLY|syscall.O_NONBLOCK|syscall.O_NOCTTY|syscall.O_CLOEXEC, 0)
	if errors.Is(err, fs.ErrNotExist) {
		// Only a missing /etc/fstab is no fstab; a link to a missing file must not silently skip /boot or /var.
		_, lstatErr := r.Lstat("etc/fstab")
		if errors.Is(lstatErr, fs.ErrNotExist) {
			return nil, nil
		}

		return nil, fmt.Errorf("Failed to open the guest /etc/fstab: %w", errors.Join(err, lstatErr))
	}

	if err != nil {
		return nil, fmt.Errorf("Failed to open the guest /etc/fstab: %w", err)
	}

	defer func() { _ = f.Close() }()

	info, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("Failed to inspect the guest /etc/fstab: %w", err)
	}

	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("Refusing the guest /etc/fstab: not a regular file (%s)", info.Mode().Type())
	}

	data, err := io.ReadAll(io.LimitReader(f, maxFstabBytes+1))
	if err != nil {
		return nil, fmt.Errorf("Failed to read the guest /etc/fstab: %w", err)
	}

	if len(data) > maxFstabBytes {
		return nil, fmt.Errorf("Refusing the guest /etc/fstab: larger than %d bytes", maxFstabBytes)
	}

	return data, nil
}

func parseFstab(r io.Reader) ([]map[string]string, error) {
	var mounts []map[string]string
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), maxFstabBytes+1)
	for line := 1; sc.Scan(); line++ {
		// Like libmount, only a space or a tab separates fields.
		fields := strings.FieldsFunc(sc.Text(), func(r rune) bool { return r == ' ' || r == '\t' })
		if len(fields) == 0 || strings.HasPrefix(fields[0], "#") {
			continue
		}

		var target, top string
		if len(fields) >= 2 {
			target = filepath.Clean(decodeFstabField(fields[1]))
			if !filepath.IsAbs(target) {
				continue
			}

			top, _, _ = strings.Cut(target[1:], "/")
		}

		selected := top == "boot" || top == "var" || top == "usr"
		if len(fields) < 3 {
			if selected {
				return nil, fmt.Errorf("Missing filesystem type for %q on /etc/fstab line %d", target, line)
			}

			slog.Warn("Skipping malformed fstab entry", slog.Int("line", line))
			continue
		}

		if !selected {
			continue
		}

		// A file system without a guest block device (tmpfs, a network or FUSE file system) is not mounted.
		if slices.Contains(fstabNoDevice, fields[2]) || fields[2] == "fuse" || strings.HasPrefix(fields[2], "fuse.") {
			slog.Info("Skipping an fstab entry without a guest block device", slog.Int("line", line), slog.String("target", target), slog.String("type", fields[2]))
			continue
		}

		opts := ""
		if len(fields) > 3 {
			opts = decodeFstabField(fields[3])
		}

		mounts = append(mounts, map[string]string{"device": decodeFstabField(fields[0]), "path": target, "type": fields[2], "options": opts, "line": strconv.Itoa(line)})
	}

	err := sc.Err()
	if err != nil {
		return nil, fmt.Errorf("Failed to read /etc/fstab: %w", err)
	}

	slices.SortStableFunc(mounts, func(a, b map[string]string) int {
		return strings.Count(a["path"], "/") - strings.Count(b["path"], "/")
	})

	return mounts, nil
}

// fstabNoDevice are file system types without a guest block device: the conversion needs none of them.
var fstabNoDevice = []string{
	"swap", "tmpfs", "ramfs", "proc", "sysfs", "devpts", "devtmpfs", "mqueue", "hugetlbfs", "cgroup", "cgroup2",
	"securityfs", "debugfs", "tracefs", "configfs", "efivarfs", "pstore", "bpf", "binfmt_misc", "autofs",
	"nfs", "nfs4", "cifs", "smb3", "smbfs", "9p", "virtiofs", "ceph", "glusterfs", "overlay",
}

var fstabEscape = regexp.MustCompile(`\\[0-3][0-7]{2}`)

func decodeFstabField(field string) string {
	ret := fstabEscape.ReplaceAllStringFunc(field, func(escape string) string {
		value, _ := strconv.ParseUint(escape[1:], 8, 8)
		return string([]byte{byte(value)})
	})

	return ret
}

func getBTRFSTopSubvol(ctx context.Context, partition string) (subvol string, err error) {
	// Mount the partition so we can get the list of subvolumes, through a discovery overlay.
	closeMount, ok, err := mountDiscovery(ctx, partition, nil)
	if err != nil {
		return "", err
	}

	if !ok {
		err = ctx.Err()
		if err != nil {
			return "", err
		}

		return "", fmt.Errorf("%w: failed to mount btrfs partition %q", errNoBTRFSRoot, partition)
	}

	defer func() {
		closeErr := closeMount()
		if closeErr != nil {
			// A failed cleanup must never be skipped as a non-root partition.
			if errors.Is(err, errNoBTRFSRoot) && !isContextError(err) {
				err = nil
			}

			subvol, err = "", errors.Join(err, closeErr)
		}
	}()

	// Get the subvolumes.
	output, _, err := runCommand(ctx, storageTimeout, nil, nil, "btrfs", "subvolume", "get-default", chrootMountPath)
	if err != nil {
		return "", err
	}

	// Get the top level subvolume. The whole output must be one line of the expected form.
	output = strings.TrimSuffix(output, "\n")
	submatch := regexp.MustCompile(`^ID \d+ gen \d+ top level \d+ path (.+)$`).FindStringSubmatch(output)
	if len(submatch) > 1 {
		// The selector comes from guest file system metadata and becomes a mount argument.
		selector := "subvol=" + submatch[1]
		err = validateBTRFSSelector(selector)
		if err != nil {
			return "", err
		}

		return selector, nil
	}

	submatch = regexp.MustCompile(`^ID (\d+) \(FS_TREE\)$`).FindStringSubmatch(output)
	if len(submatch) > 1 {
		subvolid := submatch[1]
		err = validateBTRFSSelector("subvolid=" + subvolid)
		if err != nil {
			return "", err
		}

		output, _, err = runCommand(ctx, storageTimeout, nil, nil, "btrfs", "subvolume", "list", chrootMountPath)
		if err != nil {
			return "", err
		}

		err = closeMount()
		err = errors.Join(err, ctx.Err())
		closeMount = func() error { return nil }
		if err != nil {
			return "", err
		}

		closeMount, ok, err = mountDiscovery(ctx, partition, []string{"-o", "subvolid=" + subvolid})
		if err != nil {
			closeMount = func() error { return nil }
			return "", err
		}

		if !ok {
			closeMount = func() error { return nil }
			return "", fmt.Errorf("Failed to mount subvolume %s of btrfs partition %q", subvolid, partition)
		}

		sc := bufio.NewScanner(strings.NewReader(output))
		for sc.Scan() {
			err = ctx.Err()
			if err != nil {
				return "", err
			}

			submatch := regexp.MustCompile(`^ID \d+ gen \d+ top level ` + subvolid + ` path (.+)$`).FindStringSubmatch(sc.Text())
			if len(submatch) <= 1 {
				continue
			}

			// Checked before the path is joined to the mount point or used as a mount argument.
			selector := "subvol=" + submatch[1]
			err = validateBTRFSSelector(selector)
			if err != nil {
				return "", err
			}

			if isRootFS(filepath.Join(chrootMountPath, submatch[1])) {
				return selector, nil
			}
		}

		err = errors.Join(sc.Err(), ctx.Err())
		if err != nil {
			return "", err
		}

		// With no root subvolume, the top level itself can be the root. It is tested after the subvolumes, so that a root
		// subvolume keeps its selection. selectRoot treats this selector as a last resort (btrfsTopLevelRoot).
		if isRootFS(chrootMountPath) {
			return "subvolid=" + subvolid, nil
		}

		return "", fmt.Errorf("%w: unable to determine top level subvolume for partition %s", errNoBTRFSRoot, partition)
	}

	err = ctx.Err()
	if err != nil {
		return "", err
	}

	return "", fmt.Errorf("Unable to determine top level subvolume for partition %s", partition)
}

// checkRootPlan checks that the root entry of the plan is the root that the conversion selected: the plan comes from
// a discovery of its own, and the conversion mounts the selected root with the plan's mounts.
func checkRootPlan(plan *linuxMountPlan, parent string, path string, kind PartitionType, opts []string) error {
	root, ok := plan.Devices[path]
	if !ok || !root.Root || root.Path != path || root.Type != kind || !slices.Equal(root.Options, opts) || (kind == PARTITION_TYPE_PLAIN && root.Parent != parent) {
		return fmt.Errorf("Inconsistent mount plan for %q", path)
	}

	return nil
}

// planMount is one additional file system of the guest, in fstab order: its diagnostic source (the fstab source, or
// /etc/fstab line N when it contains "@"), the device path in the inventory, its guest target and its complete -o argument.
type planMount struct {
	Source  string
	Device  string
	Target  string
	Options []string
}

// linuxMountPlan is the validated mount plan: the admitted devices by path, each once, and the additional mounts in
// fstab order. The conversion mounts only what it holds; it never reads fstab again.
type linuxMountPlan struct {
	Devices map[string]mountInfo
	Mounts  []planMount
}

// checkFstabEntry checks a selected entry before device lookup. It returns the diagnostic source and kept options,
// leaving the original source unchanged for lookup.
func checkFstabEntry(mnt map[string]string, duplicateTarget bool) (string, []string, error) {
	source := mnt["device"]
	if !strings.HasPrefix(source, "/") && !hasAnyPrefix(source, []string{"ID=", "UUID=", "LABEL=", "PARTUUID=", "PARTLABEL="}) {
		return "", nil, fmt.Errorf("Refusing fstab entry on /etc/fstab line %s for %q (%s): unsupported source form", mnt["line"], mnt["path"], mnt["type"])
	}

	if strings.Contains(source, "@") {
		source = fmt.Sprintf("/etc/fstab line %s", mnt["line"])
	}

	if duplicateTarget {
		return "", nil, fmt.Errorf("Refusing fstab entry %q on line %s: %q is mounted more than once", source, mnt["line"], mnt["path"])
	}

	kept, err := fstabMountOptions(mnt["type"], mnt["options"])
	if err != nil {
		return "", nil, fmt.Errorf("Refusing fstab entry %q on %q (%s) on line %s: %w", source, mnt["path"], mnt["type"], mnt["line"], err)
	}

	return source, kept, nil
}

// fstabLookupError preserves ordinary lookup errors. For a redacted source it discards the resolver error, which
// may quote the original source, while preserving cancellation without exposing the context's cause.
func fstabLookupError(ctx context.Context, device string, source string, err error) error {
	if source != device {
		// Keep a cancellation or a deadline that only the resolver saw, without its text.
		stop := ctx.Err()
		if stop == nil {
			switch {
			case errors.Is(err, context.DeadlineExceeded):
				stop = context.DeadlineExceeded
			case errors.Is(err, context.Canceled):
				stop = context.Canceled
			}
		}

		return errors.Join(fmt.Errorf("Unknown disk %q", source), stop)
	}

	return fmt.Errorf("Unknown disk %q: %w", source, err)
}

// getRequiredMounts returns the validated mount plan of the guest, from the /etc/fstab of its root partition.
func getRequiredMounts(ctx context.Context, partFunc rootMatcher, scope PostImportScope) (plan *linuxMountPlan, err error) {
	// Determine the root partition.
	_, rootPartition, rootPartitionType, rootMountOpts, err := determineRootPartition(ctx, partFunc, scope, true)
	if err != nil {
		return nil, err
	}

	lvs, _, _, admitted, err := scanAdmitted(ctx, scope)
	if err != nil {
		return nil, err
	}

	names, err := admitted.activeNames(lvs)
	if err != nil {
		return nil, err
	}

	// Registered before the activation, so that a partial activation is released too. A failed release gives no plan.
	defer func() {
		finishVG(ctx, &err, names)
		if err != nil {
			plan = nil
		}
	}()

	err = activateDiscoveryVGs(ctx, names, scope)
	if err != nil {
		return nil, err
	}

	lsblk, err := internalUtil.ScanPartitions(ctx, "")
	if err != nil {
		return nil, err
	}

	parent, _, err := lsblk.FindDisk(ctx, rootPartition)
	if err != nil {
		return nil, err
	}

	admittedParent, rootPVs, err := admitted.device(rootPartition, rootPartition, rootPartitionType)
	if err != nil {
		return nil, err
	}

	if admittedParent != "" {
		// The imported disk of a plain device comes from the admission, not from a match in the lsblk tree.
		parent = admittedParent
	}

	plan = &linuxMountPlan{Devices: map[string]mountInfo{rootPartition: {
		Parent:  parent,
		Path:    rootPartition,
		Type:    rootPartitionType,
		Options: rootMountOpts,
		Root:    true,
		PVs:     rootPVs,
	}}}

	// Mount the migrated root partition read-only through a discovery overlay, as we are just inspecting /etc/fstab.
	closeMount, ok, err := mountDiscovery(ctx, rootPartition, rootMountOpts)
	if err != nil {
		return nil, err
	}

	if !ok {
		return nil, fmt.Errorf("Failed to mount root partition %q", rootPartition)
	}

	defer func() {
		closeErr := closeMount()
		if closeErr != nil {
			plan, err = nil, errors.Join(err, closeErr)
		}
	}()

	mounts, err := getAdditionalMounts(chrootMountPath)
	if err != nil {
		return nil, err
	}

	targets := map[string]bool{}
	for _, mnt := range mounts {
		var source string
		var kept []string
		source, kept, err = checkFstabEntry(mnt, targets[mnt["path"]])
		if err != nil {
			return nil, err
		}

		targets[mnt["path"]] = true

		var path string
		parent, path, err = lsblk.FindFstabDevice(ctx, mnt["device"])
		if err != nil {
			return nil, fstabLookupError(ctx, mnt["device"], source, err)
		}

		// The inventory holds each device once, by its path; several entries can mount one device (btrfs subvolumes).
		plan.Mounts = append(plan.Mounts, planMount{Source: source, Device: path, Target: mnt["path"], Options: guestMountOptions(kept)})
		_, seen := plan.Devices[path]
		if seen {
			continue
		}

		partType := PARTITION_TYPE_PLAIN
		for _, lv := range lvs.Report[0].LV {
			if path == "/dev/"+lv.VGName+"/"+lv.LVName {
				partType = PARTITION_TYPE_LVM
			}
		}

		var admittedParent string
		var pvs []pvInfo
		admittedParent, pvs, err = admitted.device(source, path, partType)
		if err != nil {
			return nil, err
		}

		if admittedParent != "" {
			parent = admittedParent
		}

		plan.Devices[path] = mountInfo{Parent: parent, Path: path, Type: partType, PVs: pvs}
	}

	return plan, nil
}

// optionTokens returns the comma-separated items of a "-o" option list.
func optionTokens(options []string) []string {
	if len(options) < 2 || options[0] != "-o" {
		return nil
	}

	return strings.Split(strings.Join(options[1:], ","), ",")
}
