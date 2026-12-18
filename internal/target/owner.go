package target

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	incus "github.com/lxc/incus/v7/client"
	incusAPI "github.com/lxc/incus/v7/shared/api"

	"github.com/FuturFusion/migration-manager/internal/migration"
)

const ownerKey = "user.migration_owner"

// ErrOwnershipRefused indicates that a target resource does not belong to the queue entry.
var ErrOwnershipRefused = errors.New("Target ownership mismatch")

// ErrInspectionIncomplete indicates that a target could not be read completely, so its result is not a confirmed absence.
var ErrInspectionIncomplete = errors.New("Target inspection incomplete")

// OwnedVolume is a custom storage volume of one migration attempt.
type OwnedVolume struct {
	Pool string

	// Location is the cluster member of a volume on a local pool of a cluster; it is empty for a volume on a shared pool
	// or on a single server.
	Location string

	Name string
}

// Owner contains the persistent identity and the legacy migration identity.
type Owner struct {
	ID           string
	Token        string
	InstanceUUID string
}

// OwnerOf returns the target identity of a queue entry.
func OwnerOf(q migration.QueueEntry) (Owner, error) {
	id, err := q.OwnerID()
	if err != nil {
		return Owner{}, err
	}

	return Owner{ID: id, Token: q.SecretToken.String(), InstanceUUID: q.InstanceUUID.String()}, nil
}

func ownerFromDefinition(def incusAPI.InstancesPost) Owner {
	return Owner{
		ID:           def.Config[ownerKey],
		Token:        def.Config["user.migration.token"],
		InstanceUUID: def.Config["user.migration.uuid"],
	}
}

// CheckVM verifies ownership and reports whether the legacy identity was used.
func (o Owner) CheckVM(config map[string]string, operation string, name string, project string, targetName string) (bool, error) {
	id, present := config[ownerKey]
	if present {
		if id != "" && id == o.ID {
			return false, nil
		}
	} else if o.ID != "" && o.Token != "" && o.InstanceUUID != "" &&
		config["user.migration.token"] == o.Token && config["user.migration.uuid"] == o.InstanceUUID {
		return true, nil
	}

	return false, fmt.Errorf("%w: cannot %s instance %q in project %q on target %q", ErrOwnershipRefused, operation, name, project, targetName)
}

func (t *InternalIncusTarget) checkVolumeOwner(client incus.InstanceServer, pool string, name string, owner Owner, allowLegacy bool) error {
	vol, _, err := client.GetStoragePoolVolume(pool, "custom", name)
	if err != nil {
		return err
	}

	id, present := vol.Config[ownerKey]
	if (present && id != "" && id == owner.ID) || (!present && allowLegacy) {
		return nil
	}

	return fmt.Errorf("%w: cannot delete volume %q on pool %q in project %q on target %q", ErrOwnershipRefused, name, pool, t.project, t.GetName())
}

func (t *InternalIncusTarget) deleteOwnedVolume(client incus.InstanceServer, pool string, name string, owner Owner) error {
	return t.deleteOwnedVolumeContext(context.Background(), client, pool, name, owner)
}

// deleteOwnedVolumeContext deletes a volume after it checks the owner of the volume. When ctx ends during the check,
// it deletes nothing.
func (t *InternalIncusTarget) deleteOwnedVolumeContext(ctx context.Context, client incus.InstanceServer, pool string, name string, owner Owner) error {
	err := t.checkVolumeOwner(client, pool, name, owner, false)
	if incusAPI.StatusErrorCheck(err, http.StatusNotFound) {
		return nil
	}

	if err != nil {
		return err
	}

	err = ctx.Err()
	if err != nil {
		return err
	}

	err = client.DeleteStoragePoolVolume(pool, "custom", name)
	if err != nil && !incusAPI.StatusErrorCheck(err, http.StatusNotFound) {
		return fmt.Errorf("Failed to delete storage volume %q on pool %q: %w", name, pool, err)
	}

	return nil
}
