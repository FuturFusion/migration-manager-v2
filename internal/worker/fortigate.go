package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"

	"github.com/lxc/incus/v7/shared/subprocess"
	"github.com/lxc/incus/v7/shared/util"
)

func DetermineFortigateVersion(ctx context.Context, scope PostImportScope) (version string, err error) {
	_, err = scope.check()
	if err != nil {
		return "", err
	}

	// Remove leftovers of an interrupted run, as the other post-import steps do before their discovery.
	err = cleanupClones(ctx)
	if err != nil {
		return "", fmt.Errorf("Failed to attempt cleanup of stale clone state: %w", err)
	}

	defer finishCloneCleanup(ctx, &err)

	// Determine the root partition.
	_, rootPartition, rootPartitionType, rootMountOpts, err := determineRootPartition(ctx, looksLikeFortigateRootPartition, scope, false)
	if err != nil {
		return "", err
	}

	// Activate the admitted volume group of the root prior to mounting, if needed. This only reads, so it is activated
	// read-only in a preview.
	if rootPartitionType == PARTITION_TYPE_LVM {
		var names []string
		names, _, err = admittedRoot(ctx, scope, rootPartition, rootPartitionType)
		if err != nil {
			return "", err
		}

		defer finishVG(ctx, &err, names)

		err = activateDiscoveryVGs(ctx, names, scope)
		if err != nil {
			return "", err
		}
	}

	// Before the teardown, check that nothing writable reached an imported disk during the preview.
	defer scope.finish(&err)

	// Mount the migrated root partition read-only through a discovery overlay: this only reads the version.
	closeMount, ok, err := mountDiscovery(ctx, rootPartition, rootMountOpts)
	if err != nil {
		return "", err
	}

	if !ok {
		return "", fmt.Errorf("Failed to mount root partition %q", rootPartition)
	}

	defer func() {
		closeErr := closeMount()
		if closeErr != nil {
			version, err = "", errors.Join(err, closeErr)
		}
	}()

	scriptName := "fortigate-determine-version.sh"
	script, err := embeddedScripts.ReadFile(filepath.Join("scripts/", scriptName))
	if err != nil {
		return "", err
	}

	// Write the fortigateVersion script to /tmp.
	err = os.WriteFile(filepath.Join("/tmp", scriptName), script, 0o755)
	if err != nil {
		return "", err
	}

	args := []string{filepath.Join("/tmp", scriptName)}
	version, _, err = runCommand(ctx, storageTimeout, nil, nil, "/bin/sh", args...)
	if err != nil {
		return "", err
	}

	return version, nil
}

func ReplaceFortigateBoot(ctx context.Context, kvmFile string, scope PostImportScope) (err error) {
	dryRun, err := scope.check()
	if err != nil {
		return err
	}

	err = cleanupClones(ctx)
	if err != nil {
		return err
	}

	var mappings map[string]map[string]string
	defer finishCloneCleanup(ctx, &err)

	// Before the teardown, check that nothing writable reached an imported disk during the preview.
	defer scope.finish(&err)

	rootParent, rootPartition, rootPartitionType, rootMountOpts, err := determineRootPartition(ctx, looksLikeFortigateRootPartition, scope, false)
	if err != nil {
		return err
	}

	rootVGs, rootPVs, err := admittedRoot(ctx, scope, rootPartition, rootPartitionType)
	if err != nil {
		return err
	}

	plan := map[string]mountInfo{rootPartition: {
		Parent:  rootParent,
		Path:    rootPartition,
		Type:    rootPartitionType,
		Options: rootMountOpts,
		Root:    true,
		PVs:     rootPVs,
	}}

	if dryRun {
		mappings, err = setupDiskClone(ctx, plan)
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
					var clonePartition string
					clonePartition, err = getMatchingPartition(ctx, rootPartition, clone)
					if err != nil {
						return err
					}

					rootPartition = clonePartition
				}

				// After activating the VG, ensure the mapping is to a loop device if performing dry-run.
				err = verifyCloneBacked(ctx, clone)
				if err != nil {
					return err
				}
			}
		}

		err = verifyCloneBacked(ctx, rootPartition)
		if err != nil {
			return err
		}
	}

	// Activate the admitted volume group of the root prior to mounting, if needed.
	if !dryRun && rootPartitionType == PARTITION_TYPE_LVM {
		defer finishVG(ctx, &err, rootVGs)

		err = activateNamedVGs(ctx, rootVGs)
		if err != nil {
			return err
		}
	}

	scriptName := "fortigate-replace-boot.sh"
	script, err := embeddedScripts.ReadFile(filepath.Join("scripts/", scriptName))
	if err != nil {
		return err
	}

	// Write the fortigateVersion script to /tmp.
	err = os.WriteFile(filepath.Join("/tmp", scriptName), script, 0o755)
	if err != nil {
		return err
	}

	args := make([]string, 0, len(rootMountOpts)+3)
	args = append(args, filepath.Join("/tmp", scriptName), kvmFile, rootPartition)
	args = append(args, rootMountOpts...)
	return runFortigateReplacement(ctx, args, subprocess.RunCommand)
}

// Until replacement can restore the boot disk, interruption is safe only before it starts.
func runFortigateReplacement(ctx context.Context, args []string, run func(string, ...string) (string, error)) error {
	err := ctx.Err()
	if err != nil {
		return err
	}

	_, err = run("/bin/sh", args...)
	return err
}

func looksLikeFortigateRootPartition(ctx context.Context, partition string, opts []string) (bool, error) {
	// Mount the potential root partition through a discovery overlay: the imported device is never written.
	closeMount, ok, err := mountDiscovery(ctx, partition, opts)
	if err != nil || !ok {
		return false, err
	}

	isRoot := util.PathExists(filepath.Join(chrootMountPath, "rootfs.gz"))

	return isRoot, closeMount()
}
