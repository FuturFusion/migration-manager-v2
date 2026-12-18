package target

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
)

// errOwnerWithoutIdentity is the error of a volume search or delete for an owner with no identity. It is an ordinary
// error: it is neither "nothing found" nor an ownership refusal.
var errOwnerWithoutIdentity = errors.New("Target owner has no identity")

// FindOwnedVolumes lists the custom volumes of every storage pool of the target in the current project, on every
// cluster member, and returns those whose owner key equals the owner's ID, sorted by pool, location and name. When a
// pool or a member cannot be read it returns an error that wraps ErrInspectionIncomplete, and no list.
func (t *InternalIncusTarget) FindOwnedVolumes(ctx context.Context, owner Owner) ([]OwnedVolume, error) {
	if owner.ID == "" {
		return nil, errOwnerWithoutIdentity
	}

	err := ctx.Err()
	if err != nil {
		return nil, err
	}

	pools, err := t.incusClient.GetStoragePools()
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}

	if err != nil {
		return nil, fmt.Errorf("Failed to list the storage pools of target %q: %w: %w", t.GetName(), ErrInspectionIncomplete, err)
	}

	// On a cluster, a volume of a local pool belongs to one member; the driver tells whether a pool is shared.
	clustered := t.incusClient.IsClustered()
	shared := map[string]bool{}
	if clustered && len(pools) > 0 {
		server, _, err := t.incusClient.GetServer()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}

		if err != nil {
			return nil, fmt.Errorf("Failed to read the storage drivers of target %q: %w: %w", t.GetName(), ErrInspectionIncomplete, err)
		}

		for _, driver := range server.Environment.StorageSupportedDrivers {
			_, seen := shared[driver.Name]
			if !seen {
				shared[driver.Name] = driver.Remote
			}
		}
	}

	found := []OwnedVolume{}
	for _, pool := range pools {
		err := ctx.Err()
		if err != nil {
			return nil, err
		}

		perMember := false
		if clustered {
			remote, known := shared[pool.Driver]
			if !known {
				return nil, fmt.Errorf("Storage pool %q of target %q has the unknown driver %q: %w", pool.Name, t.GetName(), pool.Driver, ErrInspectionIncomplete)
			}

			perMember = !remote
		}

		// One list per pool: Incus lists the volumes of every member from its database.
		volumes, err := t.incusClient.GetStoragePoolVolumes(pool.Name)
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}

		if err != nil {
			return nil, fmt.Errorf("Failed to list the volumes of storage pool %q on target %q: %w: %w", pool.Name, t.GetName(), ErrInspectionIncomplete, err)
		}

		for _, vol := range volumes {
			// A snapshot name holds a slash. The owner ID is not empty, so a volume without the key never matches.
			if vol.Type != "custom" || strings.Contains(vol.Name, "/") || vol.Config[ownerKey] != owner.ID {
				continue
			}

			location := ""
			if perMember {
				if vol.Location == "" {
					return nil, fmt.Errorf("Volume %q of storage pool %q on target %q has no cluster member: %w", vol.Name, pool.Name, t.GetName(), ErrInspectionIncomplete)
				}

				location = vol.Location
			}

			found = append(found, OwnedVolume{Pool: pool.Name, Location: location, Name: vol.Name})
		}
	}

	slices.SortFunc(found, func(a OwnedVolume, b OwnedVolume) int {
		return cmp.Or(cmp.Compare(a.Pool, b.Pool), cmp.Compare(a.Location, b.Location), cmp.Compare(a.Name, b.Name))
	})

	err = ctx.Err()
	if err != nil {
		return nil, err
	}

	return found, nil
}

// DeleteOwnedVolume reads the volume again on its pool and member, checks that its owner key equals the owner's ID,
// and deletes it. A volume that is gone counts as deleted. A volume with another or no owner key is refused with
// ErrOwnershipRefused and is not deleted.
func (t *InternalIncusTarget) DeleteOwnedVolume(ctx context.Context, owner Owner, vol OwnedVolume) error {
	if owner.ID == "" {
		return errOwnerWithoutIdentity
	}

	err := ctx.Err()
	if err != nil {
		return err
	}

	client := t.incusClient
	if vol.Location != "" {
		client = client.UseTarget(vol.Location)
	}

	return t.deleteOwnedVolumeContext(ctx, client, vol.Pool, vol.Name, owner)
}
