package target

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"

	incus "github.com/lxc/incus/v7/client"
	incusAPI "github.com/lxc/incus/v7/shared/api"
	incusUtil "github.com/lxc/incus/v7/shared/util"

	"github.com/FuturFusion/migration-manager/internal/migration"
)

// This file reads the free space of storage pools of an Incus target for the storage gate of the creation admission
// (issue 420). It only reads. A failed read of one pool holds only the creations on that pool; a read that hangs until the
// deadline also holds the later pools of the target for that pass.

// PoolCapacityReader is a target that can read the free space of its storage pools.
type PoolCapacityReader interface {
	// ReadPoolCapacity returns one result per pool name, in the order of pools without repeats. The context limits the
	// time of the read.
	ReadPoolCapacity(ctx context.Context, pools []string) []migration.PoolSpace
}

var _ PoolCapacityReader = &InternalIncusTarget{}

// The production client binds a context: the reader relies on it, so that a read that hangs ends at the deadline.
var _ interface {
	WithContext(ctx context.Context) incus.InstanceServer
} = (*incus.ProtocolIncus)(nil)

// ReadPoolCapacity reads the total and the used space of each pool: once for a shared pool (a driver that Incus marks
// remote) and of a standalone server, per cluster member for a local pool. Members on which Incus places no new
// instance are left out. The status of a pool is CapacityDenied when the target answers a read with 403, and
// CapacityUnavailable for every other failure.
func (t *InternalIncusTarget) ReadPoolCapacity(ctx context.Context, pools []string) []migration.PoolSpace {
	names := make([]string, 0, len(pools))
	for _, name := range pools {
		if !slices.Contains(names, name) {
			names = append(names, name)
		}
	}

	result := make([]migration.PoolSpace, 0, len(names))
	for _, name := range names {
		result = append(result, migration.PoolSpace{Target: t.GetName(), Pool: name, Status: migration.CapacityUnavailable})
	}

	if t.incusClient == nil {
		return poolReadFailed(result, fmt.Errorf("Not connected to endpoint %q", t.Endpoint))
	}

	client := t.incusClient
	withContext, ok := client.(interface {
		WithContext(ctx context.Context) incus.InstanceServer
	})
	if ok {
		client = withContext.WithContext(ctx)
	}

	err := ctx.Err()
	if err != nil {
		return poolReadFailed(result, err)
	}

	server, _, err := client.GetServer()
	if err != nil {
		return poolReadFailed(result, err)
	}

	// The member list is read once, and only for a local pool of a cluster: a failed member read holds only those pools.
	var members []string
	var membersErr error
	membersRead := false
	localMembers := func() ([]string, error) {
		if !membersRead {
			membersRead = true
			membersErr = ctx.Err()
			if membersErr == nil {
				members, membersErr = poolCapacityMembers(client)
			}
		}

		return members, membersErr
	}

	for i := range result {
		result[i] = readPoolSpace(ctx, client, server, localMembers, result[i])
	}

	return result
}

// capacityManualSchedulers are the values of scheduler.instance with which Incus places no instance that has no target
// on the member (Incus GetCandidateMembers): "manual" takes only an instance aimed at the member, "group" only one aimed
// at its group. The migration creates its VM with no target.
var capacityManualSchedulers = []string{"manual", "group"}

// poolCapacityMembers returns the cluster members that can take a new instance with no target.
func poolCapacityMembers(client incus.InstanceServer) ([]string, error) {
	clusterMembers, err := client.GetClusterMembers()
	if err != nil {
		return nil, fmt.Errorf("Failed to read the cluster members: %w", err)
	}

	members := make([]string, 0, len(clusterMembers))
	seen := make(map[string]bool, len(clusterMembers))
	for _, m := range clusterMembers {
		if m.ServerName == "" {
			return nil, errors.New("A cluster member has no name")
		}

		// A repeated name is a malformed answer: its two entries could disagree on the status.
		if seen[m.ServerName] {
			return nil, fmt.Errorf("Cluster member %q appears twice", m.ServerName)
		}

		seen[m.ServerName] = true
		if slices.Contains(capacityNoPlacementStatuses, m.Status) || slices.Contains(capacityManualSchedulers, m.Config["scheduler.instance"]) {
			continue
		}

		members = append(members, m.ServerName)
	}

	slices.Sort(members)
	return members, nil
}

// readPoolSpace reads one pool. A local pool of a cluster with no member that can take an instance is unavailable with
// ErrNoEligibleMember: the gate holds its creations with its own reason.
func readPoolSpace(ctx context.Context, client incus.InstanceServer, server *incusAPI.Server, localMembers func() ([]string, error), space migration.PoolSpace) migration.PoolSpace {
	err := ctx.Err()
	if err != nil {
		return poolReadFailed([]migration.PoolSpace{space}, err)[0]
	}

	pool, _, err := client.GetStoragePool(space.Pool)
	if err != nil {
		return poolReadFailed([]migration.PoolSpace{space}, err)[0]
	}

	space.Driver = pool.Driver
	space.Thick = poolThick(pool.Driver, pool.Config)
	for _, driver := range server.Environment.StorageSupportedDrivers {
		if driver.Name == pool.Driver {
			space.Shared = driver.Remote
			break
		}
	}

	read := func(c incus.InstanceServer, member string) error {
		err := ctx.Err()
		if err != nil {
			return err
		}

		res, err := c.GetStoragePoolResources(space.Pool)
		if err != nil {
			return err
		}

		space.Members = append(space.Members, migration.PoolMemberSpace{Member: member, Total: capacityBytes(res.Space.Total), Used: capacityBytes(res.Space.Used)})
		return nil
	}

	if space.Shared || !server.Environment.ServerClustered {
		err = read(client, "")
	} else {
		var members []string
		members, err = localMembers()
		if err == nil && len(members) == 0 {
			err = migration.ErrNoEligibleMember
		}

		for _, member := range members {
			err = read(client.UseTarget(member), member)
			if err != nil {
				break
			}
		}
	}

	if err != nil {
		space.Members = nil
		return poolReadFailed([]migration.PoolSpace{space}, err)[0]
	}

	space.Status = migration.CapacityRead
	return space
}

// poolThick reports whether a pool takes the full size of a volume when it is created: lvmcluster has no thin pool, and lvm
// has one unless lvm.use_thinpool is false (Incus usesThinpool). Every other driver and value counts as thin.
func poolThick(driver string, config map[string]string) bool {
	return driver == "lvmcluster" || (driver == "lvm" && incusUtil.IsFalse(config["lvm.use_thinpool"]))
}

// poolReadFailed marks every pool of spaces as not read: denied for a 403 answer, unavailable otherwise.
func poolReadFailed(spaces []migration.PoolSpace, err error) []migration.PoolSpace {
	status := migration.CapacityUnavailable
	if incusAPI.StatusErrorCheck(err, http.StatusForbidden) {
		status = migration.CapacityDenied
	}

	for i := range spaces {
		spaces[i].Status = status
		spaces[i].Members = nil
		spaces[i].Err = err
	}

	return spaces
}
