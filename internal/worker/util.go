package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/lxc/incus/v7/shared/subprocess"
	"github.com/lxc/incus/v7/shared/util"

	internalUtil "github.com/FuturFusion/migration-manager/internal/util"
)

// VMwareSDKRoot is where the VMware SDK artifact is unpacked.
const VMwareSDKRoot = "/tmp/vmware"

func DoMount(ctx context.Context, device string, path string, options []string) error {
	return doMount(ctx, device, path, options, true)
}

// doMount mounts device on path; allowRepair lets it run ntfsfix on an unclean NTFS file system.
func doMount(ctx context.Context, device string, path string, options []string, allowRepair bool) error {
	if !util.PathExists(path) {
		err := os.MkdirAll(path, 0o755)
		if err != nil {
			return fmt.Errorf("Failed to create mount target %q: %w", path, err)
		}
	}

	return mountPrepared(ctx, device, path, options, allowRepair)
}

type mountOps struct {
	run     func(context.Context, string, ...string) (string, error)
	unmount func(context.Context, string) error
}

func mountPrepared(ctx context.Context, device string, path string, options []string, allowRepair bool) error {
	return liveMountOps().mount(ctx, device, path, options, allowRepair)
}

func liveMountOps() mountOps {
	return mountOps{
		run: func(ctx context.Context, name string, args ...string) (string, error) {
			_, stderr, err := runCommand(ctx, mountTimeout, nil, nil, name, args...)
			return stderr, err
		},
		unmount: DoUnmount,
	}
}

const ntfsFallback = "Falling back to read-only mount because the NTFS partition"

func (ops mountOps) mount(ctx context.Context, device string, path string, options []string, allowRepair bool) error {
	return ops.mountAttempts(ctx, device, path, options, func(number int, args []string) (bool, error) {
		stderr, err := ops.run(ctx, "mount", args...)
		if number == 2 {
			return false, err
		}

		stop := stopError(ctx, err)
		if stop != nil {
			return false, stop
		}

		// Preserve the original repair decision even for a non-zero first exit.
		if allowRepair && strings.Contains(stderr, ntfsFallback) {
			return true, nil
		}

		return false, err
	}, ops.unmount)
}

type mountAttempt func(number int, args []string) (bool, error)

func (ops mountOps) mountAttempts(ctx context.Context, device, target string, options []string, attempt mountAttempt, drop func(context.Context, string) error) error {
	args := append(slices.Clip(options), device, target)
	repair, err := attempt(1, args)
	if err != nil || !repair {
		return err
	}

	err = drop(ctx, target)
	if err != nil || ctx.Err() != nil {
		return errors.Join(err, ctx.Err())
	}

	_, err = ops.run(ctx, "ntfsfix", device)
	if err != nil {
		return fmt.Errorf("NTFS partition %s contains an unclean file system; running `ntfsfix` failed. Please cleanly shutdown the source VM, then re-try migration: %w", device, errors.Join(err, ctx.Err()))
	}

	err = ctx.Err()
	if err != nil {
		return err
	}

	_, err = attempt(2, args)
	return err
}

type mountInfo struct {
	Parent  string
	Path    string
	Type    PartitionType
	Options []string
	Root    bool

	// PVs are the physical volumes of a logical volume's volume group, each with its imported disk.
	PVs []pvInfo
}

// cloneRequest is one imported disk to clone as a whole, and the devices on it whose partitions must appear on the
// clone.
type cloneRequest struct {
	disk  string
	waits []string
}

// cloneRequests returns the imported disks that the plan needs, once each, and the disks of each volume group. A
// logical volume needs the disks of all physical volumes of its admitted volume group, never a disk that the clone
// script would look up by the volume group name.
func cloneRequests(plan map[string]mountInfo) ([]cloneRequest, map[string][]string, error) {
	var requests []cloneRequest
	vgDisks := map[string][]string{}
	add := func(disk string, wait string) {
		i := slices.IndexFunc(requests, func(r cloneRequest) bool { return r.disk == disk })
		if i < 0 {
			requests = append(requests, cloneRequest{disk: disk})
			i = len(requests) - 1
		}

		if !slices.Contains(requests[i].waits, wait) {
			requests[i].waits = append(requests[i].waits, wait)
		}
	}

	for _, entry := range plan {
		if entry.Type != PARTITION_TYPE_LVM {
			add(entry.Parent, entry.Path)
			continue
		}

		dev, _ := strings.CutPrefix(entry.Path, "/dev/")
		vg, _, _ := strings.Cut(dev, "/")
		if vg == "" || len(entry.PVs) == 0 {
			return nil, nil, fmt.Errorf("No admitted physical volumes for %q", entry.Path)
		}

		for _, pv := range entry.PVs {
			add(pv.Parent, pv.Path)
			if !slices.Contains(vgDisks[vg], pv.Parent) {
				vgDisks[vg] = append(vgDisks[vg], pv.Parent)
			}
		}
	}

	slices.SortFunc(requests, func(a, b cloneRequest) int { return strings.Compare(a.disk, b.disk) })
	for i := range requests {
		slices.Sort(requests[i].waits)
	}

	return requests, vgDisks, nil
}

// setupDiskClone starts a device-mapper clone of every imported disk that the plan needs, and returns the clone of
// each disk by volume group ("" for a plain partition's disk).
func setupDiskClone(ctx context.Context, plan map[string]mountInfo) (cloneMappings map[string]map[string]string, err error) {
	scriptName := "setup-root-disk-clone.sh"
	script, err := embeddedScripts.ReadFile(filepath.Join("scripts/", scriptName))
	if err != nil {
		return nil, err
	}

	err = ctx.Err()
	if err != nil {
		return nil, err
	}

	err = os.WriteFile(filepath.Join("/tmp", scriptName), script, 0o755)
	if err != nil {
		return nil, err
	}

	requests, vgDisks, err := cloneRequests(plan)
	if err != nil {
		return nil, err
	}

	args := []string{filepath.Join("/tmp", scriptName)}
	for _, request := range requests {
		args = append(args, string(PARTITION_TYPE_PLAIN)+"="+request.disk)
	}

	slog.Info("Creating clones for mounts", slog.String("plan", strings.Join(args, " ")))
	// An interrupted setup can leave marked devices even when it never prints their names.
	defer func() {
		if err != nil {
			finishCloneCleanup(ctx, &err)
		}
	}()

	output, _, err := runCommand(ctx, cloneScriptTimeout, nil, nil, "/bin/sh", args...)
	if err != nil {
		return nil, err
	}

	if output == "" {
		return nil, fmt.Errorf("Failed to read cloned disk mappings")
	}

	clones, err := parseCloneMappings(output, len(requests))
	if err != nil {
		return nil, err
	}

	cloneOf := func(disk string) (string, error) {
		resolved, err := resolveDevice(disk)
		if err != nil {
			return "", fmt.Errorf("Failed to resolve %q: %w", disk, err)
		}

		clone, ok := clones[resolved]
		if !ok {
			return "", fmt.Errorf("No clone of %q in %q", disk, output)
		}

		return clone, nil
	}

	cloneMappings = map[string]map[string]string{"": {}}
	for _, request := range requests {
		var clone string
		clone, err = cloneOf(request.disk)
		if err != nil {
			return nil, err
		}

		// Wait until the clone shows every partition that the plan needs on this disk.
		for _, wait := range request.waits {
			err = lsblkWaitToPopulate(ctx, wait, clone, clonePopulateTimeout)
			if err != nil {
				return nil, fmt.Errorf("Error waiting for lsblk to populate fields: %w", err)
			}
		}

		cloneMappings[""][request.disk] = clone
	}

	for vg, disks := range vgDisks {
		cloneMappings[vg] = map[string]string{}
		for _, disk := range disks {
			cloneMappings[vg][disk] = cloneMappings[""][disk]
		}
	}

	return cloneMappings, nil
}

// parseCloneMappings reads the clone script output: one "=/dev/<disk>=<clone loop>" per requested disk. Each disk has
// its own clone, so two disks never share one.
func parseCloneMappings(output string, want int) (map[string]string, error) {
	clones := map[string]string{}
	loops := map[string]bool{}
	for _, m := range strings.Split(output, " ") {
		slog.Info("Created clone", slog.String("mapping", m))
		parts := strings.Split(m, "=")
		if len(parts) != 3 || parts[0] != "" || !strings.HasPrefix(parts[1], "/dev/") || !discoveryLoopPath.MatchString(parts[2]) {
			return nil, fmt.Errorf("Unable to determine disk mappings from %q", output)
		}

		_, seen := clones[parts[1]]
		if seen || loops[parts[2]] {
			return nil, fmt.Errorf("Duplicate clone mapping %q in %q", m, output)
		}

		clones[parts[1]] = parts[2]
		loops[parts[2]] = true
	}

	if len(clones) != want {
		return nil, fmt.Errorf("Expected %d clones, got %q", want, output)
	}

	return clones, nil
}

func finishCloneCleanup(ctx context.Context, result *error) {
	finishRelease(ctx, result, "post-import storage", cloneScriptTimeout, cleanupClones)
}

// cleanupClones closes all device-mapper clones and cleans up the filesystem.
func cleanupClones(ctx context.Context) error {
	scriptName := "setup-root-disk-clone.sh"
	script, err := embeddedScripts.ReadFile(filepath.Join("scripts/", scriptName))
	if err != nil {
		return err
	}

	err = os.WriteFile(filepath.Join("/tmp", scriptName), script, 0o755)
	if err != nil {
		return err
	}

	_, _, err = runCommand(ctx, cloneScriptTimeout, nil, nil, "/bin/sh", filepath.Join("/tmp", scriptName), "cleanup")

	return err
}

// An incomplete scan must not be reported as a missing partition after a stop.
func partitionError(ctx context.Context, format string, args ...any) error {
	err := ctx.Err()
	if err != nil {
		return err
	}

	return fmt.Errorf(format, args...)
}

// getMatchingPartition returns the partition on 'disk' matching the partition number of 'partition'.
// if 'disk' is also a partition, it attempts to read the pkname to determine its parent disk.
func getMatchingPartition(ctx context.Context, partition string, disk string) (string, error) {
	lsblk, err := internalUtil.ScanPartitions(ctx, partition)
	if err != nil {
		return "", err
	}

	if len(lsblk.BlockDevices) == 0 {
		return "", partitionError(ctx, "Unable to inspect partition %q", partition)
	}

	partNum := lsblk.BlockDevices[0].PartN

	// If the source disk is not a partition, then there's nothing to do.
	if partNum == 0 {
		return disk, nil
	}

	lsblk, err = internalUtil.ScanPartitions(ctx, disk)
	if err != nil {
		return "", err
	}

	if len(lsblk.BlockDevices) == 0 {
		return "", partitionError(ctx, "Unable to inspect disk %q", disk)
	}

	// If the disk has no children, assume it is already a partition and traverse up.
	if len(lsblk.BlockDevices[0].Children) == 0 {
		if lsblk.BlockDevices[0].PKName == "" {
			return "", partitionError(ctx, "No disks found matching %q", disk)
		}

		lsblk, err = internalUtil.ScanPartitions(ctx, "/dev/"+lsblk.BlockDevices[0].PKName)
		if err != nil {
			return "", err
		}

		if len(lsblk.BlockDevices) == 0 {
			return "", partitionError(ctx, "Unable to inspect parent disk %q", disk)
		}
	}

	var matchingPart string
	for _, part := range lsblk.BlockDevices[0].Children {
		if part.PartN == partNum {
			matchingPart = part.Name
			break
		}
	}

	if matchingPart == "" {
		return "", partitionError(ctx, "Unable to determine partition on %q matching %q partition number %d", disk, partition, partNum)
	}

	return "/dev/" + matchingPart, nil
}

func lsblkWaitToPopulate(ctx context.Context, minPartition string, disk string, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	_, _, err := runCommand(ctx, storageTimeout, nil, nil, "udevadm", "settle")
	if err != nil {
		return err
	}

	lsblk, err := internalUtil.ScanPartitions(ctx, minPartition)
	if err != nil {
		return err
	}

	if len(lsblk.BlockDevices) == 0 {
		return partitionError(ctx, "Unable to inspect partition %q", minPartition)
	}

	minPartNum := lsblk.BlockDevices[0].PartN

	for ctx.Err() == nil {
		loop, err := internalUtil.ScanPartitions(ctx, disk)
		if err != nil {
			return err
		}

		if len(loop.BlockDevices) == 0 {
			return partitionError(ctx, "Unable to inspect disk %q", disk)
		}

		var foundMatch bool

		// If the source is not a partition, there will be no children to check.
		if minPartNum == 0 {
			foundMatch = loop.BlockDevices[0].Name != ""
		} else {
			for _, part := range loop.BlockDevices[0].Children {
				if part.PartN == 0 || part.PKName == "" {
					foundMatch = false
					break
				}

				if part.PartN == minPartNum {
					foundMatch = true
				}
			}
		}

		if !foundMatch {
			err = sleepContext(ctx, time.Second)
			if err != nil {
				return err
			}

			continue
		}

		break
	}

	return ctx.Err()
}

// discoverySeq numbers the discovery overlays of this process, so that each gets its own device-mapper name.
var discoverySeq atomic.Uint64

// discoveryOverlay is a throwaway device-mapper snapshot of an imported device: the device is only opened through a
// read-only loop, and every write (a journal or log replay at mount time) goes to a sparse copy-on-write file.
type discoveryOverlay struct {
	target  string
	mounted bool
	mapper  string
	cowLoop string
	cowFile string
	roLoop  string
}

// A busy overlay must not prevent independent releases from getting their own deadlines.
func (o *discoveryOverlay) close(ctx context.Context) error {
	var result error
	release := func(resource string, name string, args ...string) {
		finishRelease(ctx, &result, resource, storageTimeout, func(ctx context.Context) error {
			_, _, err := runCommand(ctx, storageTimeout, nil, nil, name, args...)
			return err
		})
	}

	if o.mounted {
		finishUnmount(ctx, &result, o.target)
		o.mounted = false
	}

	if o.mapper != "" {
		release(o.mapper, "dmsetup", "remove", "--retry", o.mapper)
		o.mapper = ""
	}

	for _, loop := range []*string{&o.cowLoop, &o.roLoop} {
		if *loop != "" {
			release(*loop, "losetup", "-d", *loop)
			*loop = ""
		}
	}

	if o.cowFile != "" {
		err := os.Remove(o.cowFile)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			result = errors.Join(result, err)
		}

		o.cowFile = ""
	}

	return result
}

// readOnlyOptions returns the discovery mount options: "ro", the btrfs selector of an existing "-o" option list, and
// the mandatory guest mount flags last.
func readOnlyOptions(options []string) []string {
	return guestMountOptions(append([]string{"ro"}, optionTokens(options)...))
}

func isContextError(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

// A local command deadline can expire while the worker is still live.
func stopError(ctx context.Context, err error) error {
	ctxErr := ctx.Err()
	if ctxErr != nil && !errors.Is(err, ctxErr) {
		return errors.Join(err, ctxErr)
	}

	if isContextError(err) {
		return err
	}

	return nil
}

func classifyBlkid(ctx context.Context, usage string, stderr string, err error) (bool, error) {
	stop := stopError(ctx, err)
	if stop != nil {
		return false, stop
	}

	if err != nil {
		// A silent exit 2 means no signature. Exit 8 means ambivalent signatures.
		var exitErr *exec.ExitError
		empty := strings.TrimSpace(usage) == "" && strings.TrimSpace(stderr) == ""
		if errors.As(err, &exitErr) && (exitErr.ExitCode() == 8 || (exitErr.ExitCode() == 2 && empty)) {
			return false, nil
		}

		return false, err
	}

	// An overlay of a volume group or RAID member would expose a duplicate signature.
	return strings.TrimSpace(usage) == "filesystem", nil
}

func classifyDiscoveryMount(ctx context.Context, err error) (bool, error) {
	// A mount without the guest flags, or one left by a failed command, is never a non-match.
	if errors.Is(err, errLinuxMountPolicy) {
		return false, err
	}

	stop := stopError(ctx, err)
	if stop != nil {
		return false, stop
	}

	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) && exitErr.ExitCode() == 32 {
		return false, nil
	}

	return err == nil, err
}

func (o *discoveryOverlay) mount(ctx context.Context, acquire func(context.Context) error) (bool, error) {
	err := requireUnmounted(o.target)
	if err != nil {
		return false, err
	}

	// The kernel may have installed the mount before the command was interrupted.
	o.mounted = true
	err = acquire(ctx)
	ok, failure := classifyDiscoveryMount(ctx, err)
	if !ok && failure == nil {
		slog.Debug("Discovery mount failed", slog.String("target", o.target), slog.Any("error", err))
	}

	return ok, failure
}

// Discovery uses a snapshot because even a read-only mount can replay a journal.
func mountDiscovery(ctx context.Context, device string, options []string) (func() error, bool, error) {
	probeCtx, cancel := context.WithTimeout(ctx, probeTimeout)
	usage, stderr, err := subprocess.RunCommandSplit(probeCtx, nil, nil, "blkid", "-p", "-o", "value", "-s", "USAGE", device)
	ok, err := classifyBlkid(probeCtx, usage, stderr, err)
	cancel()
	if err != nil {
		return nil, false, fmt.Errorf("Failed to probe %q: %w", device, err)
	}

	if !ok {
		return nil, false, ctx.Err()
	}

	err = checkSelectorOptions(options)
	if err != nil {
		return nil, false, err
	}

	o := &discoveryOverlay{target: chrootMountPath}
	closeMount := func() error { return o.close(ctx) }
	fail := func(err error) (func() error, bool, error) {
		return nil, false, errors.Join(err, closeMount(), ctx.Err())
	}

	o.roLoop, _, err = runCommand(ctx, storageTimeout, nil, nil, "losetup", "-r", "-f", "--show", "--loop-ref", "mm-discovery", device)
	o.roLoop = strings.TrimSpace(o.roLoop)
	if err != nil {
		return fail(fmt.Errorf("Failed to create a read-only loop device for %q: %w", device, err))
	}

	out, err := internalUtil.RunProbe(ctx, probeTimeout, "blockdev", "--getsz", o.roLoop)
	if err != nil {
		return fail(fmt.Errorf("Failed to get the size of %q: %w", device, err))
	}

	sectors, err := strconv.ParseInt(strings.TrimSpace(out), 10, 64)
	if err != nil {
		return fail(fmt.Errorf("Failed to parse the size of %q: %w", device, err))
	}

	if sectors <= 0 || sectors > math.MaxInt64/512 {
		return fail(fmt.Errorf("Unexpected size %q of %q", strings.TrimSpace(out), device))
	}

	cow, err := os.CreateTemp("", "mm-discovery-cow-*")
	if err != nil {
		return fail(fmt.Errorf("Failed to create a copy-on-write file: %w", err))
	}

	o.cowFile = cow.Name()
	err = cow.Truncate(sectors * 512)
	err = errors.Join(err, cow.Close())
	if err != nil {
		return fail(fmt.Errorf("Failed to size the copy-on-write file: %w", err))
	}

	o.cowLoop, _, err = runCommand(ctx, storageTimeout, nil, nil, "losetup", "-f", "--show", "--loop-ref", "mm-discovery", o.cowFile)
	o.cowLoop = strings.TrimSpace(o.cowLoop)
	if err != nil {
		return fail(fmt.Errorf("Failed to create a loop device for the copy-on-write file: %w", err))
	}

	// The loop device keeps the unlinked file; a crash then leaves no file behind, only loops for cleanupClones.
	err = os.Remove(o.cowFile)
	if err != nil {
		return fail(fmt.Errorf("Failed to unlink the copy-on-write file: %w", err))
	}

	o.cowFile = ""
	id := fmt.Sprintf("%d-%d", os.Getpid(), discoverySeq.Add(1))
	name := "mm-discovery-" + id
	uuid := "MM-POSTIMPORT-discovery-" + id
	table := fmt.Sprintf("0 %d snapshot %s %s N 8", sectors, o.roLoop, o.cowLoop)
	_, _, err = runCommand(ctx, storageTimeout, nil, nil, "dmsetup", "create", name, "--uuid", uuid, "--table", table)
	if err != nil {
		return fail(fmt.Errorf("Failed to create the discovery overlay of %q: %w", device, err))
	}

	o.mapper = name
	_, _, err = runCommand(ctx, storageTimeout, nil, nil, "udevadm", "settle")
	if err != nil {
		return fail(fmt.Errorf("Failed to settle the discovery overlay of %q: %w", device, err))
	}

	// The flags must be in effect before any caller reads the guest content.
	flags := append([]string{"ro"}, guestMountFlags...)
	ok, err = o.mount(ctx, func(ctx context.Context) error {
		return mountChecked(o.target, flags, func() error {
			return doMount(ctx, filepath.Join("/dev/mapper", name), o.target, readOnlyOptions(options), false)
		})
	})
	if err != nil {
		return fail(fmt.Errorf("Failed to run the discovery mount of %q: %w", device, err))
	}

	if !ok {
		return fail(nil)
	}

	return closeMount, true, nil
}

// lsblkAncestor is one entry of the inverse block-device stack.
// Requesting --tree preserves the dependencies of each branch.
type lsblkAncestor struct {
	Path     string          `json:"path"`
	Type     string          `json:"type"`
	Children []lsblkAncestor `json:"children"`
}

// checkCloneAncestry checks the `lsblk --inverse --json` output of a dry-run mount source, which lists the device and
// every device it is built on: only partitions, logical volumes and loop devices on a dry-run clone (cloneLoop
// decides) are allowed, so an imported disk anywhere in the stack refuses it; at least one clone loop must be there.
func checkCloneAncestry(output []byte, cloneLoop func(loop string) (bool, error)) error {
	var tree struct {
		BlockDevices []lsblkAncestor `json:"blockdevices"`
	}

	err := json.Unmarshal(output, &tree)
	if err != nil {
		return fmt.Errorf("Failed to parse the device stack: %w", err)
	}

	nested := slices.ContainsFunc(tree.BlockDevices, func(dev lsblkAncestor) bool {
		return len(dev.Children) > 0
	})

	var verified int
	var check func(devs []lsblkAncestor) error
	check = func(devs []lsblkAncestor) error {
		for _, dev := range devs {
			if dev.Path == "" {
				return fmt.Errorf("Missing device path in the device stack")
			}

			switch dev.Type {
			case "part", "lvm":
				if nested && len(dev.Children) == 0 {
					return fmt.Errorf("Missing dependencies for %q", dev.Path)
				}

			case "loop":
				if len(dev.Children) != 0 {
					return fmt.Errorf("Unexpected dependencies of loop device %q", dev.Path)
				}

				ok, err := cloneLoop(dev.Path)
				if err != nil {
					return err
				}

				if !ok {
					return fmt.Errorf("Loop device %q is not backed by a dry-run clone", dev.Path)
				}

				verified++
			default:
				return fmt.Errorf("Device %q (%s) is not a dry-run clone", dev.Path, dev.Type)
			}

			err := check(dev.Children)
			if err != nil {
				return err
			}
		}

		return nil
	}

	err = check(tree.BlockDevices)
	if err != nil {
		return err
	}

	if verified == 0 {
		return fmt.Errorf("No dry-run clone found under the device")
	}

	return nil
}

var (
	discoveryLoopPath   = regexp.MustCompile(`^/dev/loop[0-9]+$`)
	discoveryMapperPath = regexp.MustCompile(`^/dev/dm-[0-9]+$`)
)

// isCloneLoop reports whether a loop device is backed by a dry-run clone (device-mapper name clone_*).
func isCloneLoop(loop string) (bool, error) {
	if !discoveryLoopPath.MatchString(loop) {
		return false, fmt.Errorf("Invalid loop device path %q", loop)
	}

	data, err := os.ReadFile(filepath.Join("/sys/block", filepath.Base(loop), "loop", "backing_file"))
	if err != nil {
		return false, fmt.Errorf("Failed to read the backing file of %q: %w", loop, err)
	}

	backing, err := filepath.EvalSymlinks(strings.TrimSuffix(string(data), "\n"))
	if err != nil {
		return false, fmt.Errorf("Failed to resolve the backing of %q: %w", loop, err)
	}

	base := filepath.Base(backing)
	if !discoveryMapperPath.MatchString(backing) {
		return false, nil
	}

	name, err := os.ReadFile(filepath.Join("/sys/block", base, "dm", "name"))
	if err != nil {
		return false, fmt.Errorf("Failed to read the device-mapper name of %q: %w", backing, err)
	}

	suffix, ok := strings.CutPrefix(strings.TrimSuffix(string(name), "\n"), "clone_")
	return ok && suffix != "", nil
}

// verifyCloneBacked refuses a dry-run mount source that is not built only on dry-run clones.
func verifyCloneBacked(ctx context.Context, device string) error {
	out, err := internalUtil.RunProbe(ctx, probeTimeout, "lsblk", "--inverse", "--json", "--tree", "-o", "PATH,TYPE", device)
	if err != nil {
		return fmt.Errorf("Failed to inspect the device stack of %q: %w", device, err)
	}

	err = checkCloneAncestry([]byte(out), isCloneLoop)
	if err != nil {
		return fmt.Errorf("Refusing to use %q in a dry run: %w", device, err)
	}

	return nil
}

func injectScript(ctx context.Context, scriptName string, finalPath string, run bool, args ...string) error {
	slog.Debug("Injecting script", slog.String("script", scriptName), slog.String("location", finalPath))
	script, err := embeddedScripts.ReadFile(filepath.Join("scripts/", scriptName))
	if err != nil {
		return err
	}

	err = ctx.Err()
	if err != nil {
		return err
	}

	err = os.WriteFile(finalPath, script, 0o755)
	if err != nil {
		return err
	}

	if run {
		cmdArgs := make([]string, 0, len(args)+1)
		cmdArgs = append(cmdArgs, finalPath)
		cmdArgs = append(cmdArgs, args...)

		slog.Debug("Running script", slog.String("script", scriptName), slog.Any("args", cmdArgs))

		logFile, _ := strings.CutSuffix(scriptName, ".sh")
		f, err := os.Create(filepath.Join("/tmp", logDir, logFile+".log"))
		if err != nil {
			return err
		}

		defer f.Close()

		_, _, err = runCommand(ctx, guestScriptTimeout, nil, f, "/bin/sh", cmdArgs...)
		if err != nil {
			return fmt.Errorf("Failed to run %q: %w", scriptName, err)
		}
	}

	return nil
}
