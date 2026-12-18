package target

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	incus "github.com/lxc/incus/v7/client"
	incusAPI "github.com/lxc/incus/v7/shared/api"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/util"
)

// This file is the capacity reader of an Incus target (issue 228). It only reads: the cluster members, the memory of
// each member that can take a new instance, and the instances of the projects that the credential can see. It changes
// nothing on the target. It returns no error: the status of the snapshot says whether the read is complete, so a
// failed read holds only its own target.

const (
	// migrationUUIDKey is the instance key of the UUID of the source instance.
	migrationUUIDKey = "user.migration.uuid"

	// migrationTokenKey is the instance key of the token of the migration attempt (the identity of an older version).
	migrationTokenKey = "user.migration.token"

	// standaloneMember is the member name of a server that is not clustered.
	standaloneMember = "none"
)

// capacityNoPlacementStatuses are the statuses of a cluster member on which Incus places no new instance. A member
// with any other status, also an unknown one, must be read.
var capacityNoPlacementStatuses = []string{"Offline", "Evacuated", "Evacuating", "Restoring"}

// CapacityInstance is one instance of the inventory of a target.
type CapacityInstance struct {
	Project string
	Name    string
	Type    string

	// Location is the cluster member of the instance.
	Location   string
	Status     string
	StatusCode incusAPI.StatusCode

	// OwnerID is the value of the owner key of the instance. It is empty for an instance with no owner key.
	OwnerID string

	// MigrationUUID is the UUID of the source instance. It is empty after the conversion to the final guest.
	MigrationUUID string

	// HasOwnerKey reports that the instance has the owner key, also an empty one.
	HasOwnerKey bool

	// LegacyOwnerID is the owner derived from the token and the UUID of an instance with no owner key, as the queue entry
	// derives its owner. It is empty when the instance has an owner key or no valid token and UUID. The token is not kept.
	LegacyOwnerID string

	// HasExpandedConfig reports that the target returned the expanded configuration of the instance.
	HasExpandedConfig bool

	// MemoryLimit is limits.memory of the expanded configuration. It is empty when it is not set.
	MemoryLimit string

	// HasWorkerDevice reports that one of the instance's own devices (not a profile device) is a migration worker device.
	HasWorkerDevice bool

	// DevicesUnknown reports that the target returned no own devices for the instance.
	DevicesUnknown bool
}

// MemoryInstance returns the instance as the memory check sees it.
func (i CapacityInstance) MemoryInstance() migration.MemoryInstance {
	ownerID := i.OwnerID
	if !i.HasOwnerKey {
		ownerID = i.LegacyOwnerID
	}

	return migration.MemoryInstance{
		Type:              i.Type,
		Location:          i.Location,
		Stopped:           i.StatusCode == incusAPI.Stopped,
		HasExpandedConfig: i.HasExpandedConfig,
		MemoryLimit:       i.MemoryLimit,
		HasWorkerDevice:   i.HasWorkerDevice,
		DevicesUnknown:    i.DevicesUnknown,
		OwnerID:           ownerID,
	}
}

// hasWorkerDevice reports whether one of the devices is a migration worker device.
func hasWorkerDevice(devices map[string]map[string]string) bool {
	for name := range devices {
		if util.IsWorkerDevice(name) {
			return true
		}
	}

	return false
}

// legacyOwnerID returns the owner of an instance with no owner key, from its token and UUID, as QueueEntry.OwnerID
// derives it. Both must be canonical and not zero; otherwise the instance has no owner.
func legacyOwnerID(config map[string]string) string {
	token, err := uuid.Parse(config[migrationTokenKey])
	if err != nil || token == uuid.Nil || token.String() != config[migrationTokenKey] {
		return ""
	}

	instanceUUID, err := uuid.Parse(config[migrationUUIDKey])
	if err != nil || instanceUUID == uuid.Nil || instanceUUID.String() != config[migrationUUIDKey] {
		return ""
	}

	id, err := (migration.QueueEntry{SecretToken: token, InstanceUUID: instanceUUID}).OwnerID()
	if err != nil {
		return ""
	}

	return id
}

// CapacitySkippedMember is a cluster member that the read left out, because Incus places no new instance on it: its
// status, or its scheduler.instance (capacityManualSchedulers).
type CapacitySkippedMember struct {
	Name      string
	Status    string
	Scheduler string
}

// TargetCapacity is the result of one capacity read of a target.
type TargetCapacity struct {
	// Snapshot holds the target name, the status and the members. The caller sets Check, HostReserveBytes and
	// Generation. The members and the instances are empty when the status is not CapacityRead.
	Snapshot migration.TargetCapacitySnapshot

	// Instances are the instances of every project that the credential can see, by project and name.
	Instances []CapacityInstance

	// SkippedMembers are for the log.
	// Instances on skipped members add no commitment. Their unfinished entries count on every readable member.
	SkippedMembers []CapacitySkippedMember

	// ObservedAt is a time before the first read. Every member of the snapshot carries it, so the age of the snapshot
	// covers each read: the member list, the memory of each member and the instances.
	ObservedAt time.Time

	// Err is the reason of a status that is not CapacityRead. It is for the log.
	Err error
}

// CapacityReader is a target that can read its memory capacity.
type CapacityReader interface {
	// ReadCapacity reads the memory of the members and the instance inventory of the target. The context limits the
	// time of the read.
	ReadCapacity(ctx context.Context) TargetCapacity
}

var _ CapacityReader = &InternalIncusTarget{}

// ReadCapacity reads the memory of the members and the instance inventory of the target. The status is
// CapacityDenied when the target answers a read with 403, and CapacityUnavailable for every other failure.
func (t *InternalIncusTarget) ReadCapacity(ctx context.Context) TargetCapacity {
	observedAt := time.Now()
	result := TargetCapacity{
		Snapshot:   migration.TargetCapacitySnapshot{Target: t.GetName(), Status: migration.CapacityUnavailable},
		ObservedAt: observedAt,
	}

	if t.incusClient == nil {
		result.Err = fmt.Errorf("Not connected to endpoint %q", t.Endpoint)
		return result
	}

	// The Incus client keeps the context of its connection. A client that can take another context gets this one, so
	// a read that hangs ends at the deadline.
	client := t.incusClient
	withContext, ok := client.(interface {
		WithContext(ctx context.Context) incus.InstanceServer
	})
	if ok {
		client = withContext.WithContext(ctx)
	}

	members, skipped, err := readCapacityMembers(ctx, client, observedAt)

	var instances []CapacityInstance
	if err == nil {
		instances, err = readCapacityInstances(ctx, client)
	}

	if err == nil && ctx.Err() != nil {
		err = fmt.Errorf("The capacity read did not end in time: %w", ctx.Err())
	}

	if err != nil {
		if incusAPI.StatusErrorCheck(err, http.StatusForbidden) {
			result.Snapshot.Status = migration.CapacityDenied
		}

		result.Err = err
		return result
	}

	result.Snapshot.Status = migration.CapacityRead
	result.Snapshot.Members = members
	result.Instances = instances
	result.SkippedMembers = skipped

	return result
}

// readCapacityMembers returns the memory of each member that can take a new instance, by name, and the members that
// it left out.
func readCapacityMembers(ctx context.Context, client incus.InstanceServer, observedAt time.Time) ([]migration.MemberCapacity, []CapacitySkippedMember, error) {
	// The cluster mode is read again: the client caches it from the time of the connection.
	err := ctx.Err()
	if err != nil {
		return nil, nil, fmt.Errorf("Failed to read the server: %w", err)
	}

	server, _, err := client.GetServer()
	if err != nil {
		return nil, nil, fmt.Errorf("Failed to read the server: %w", err)
	}

	if !server.Environment.ServerClustered {
		member, err := readCapacityMemory(ctx, client, standaloneMember, observedAt)
		if err != nil {
			return nil, nil, err
		}

		return []migration.MemberCapacity{member}, nil, nil
	}

	err = ctx.Err()
	if err != nil {
		return nil, nil, fmt.Errorf("Failed to read the cluster members: %w", err)
	}

	clusterMembers, err := client.GetClusterMembers()
	if err != nil {
		return nil, nil, fmt.Errorf("Failed to read the cluster members: %w", err)
	}

	members := make([]migration.MemberCapacity, 0, len(clusterMembers))
	var skipped []CapacitySkippedMember
	seen := make(map[string]bool, len(clusterMembers))
	for _, clusterMember := range clusterMembers {
		name := clusterMember.ServerName
		if name == "" {
			return nil, nil, errors.New("A cluster member has no name")
		}

		// A repeated name is a malformed answer: one occurrence could hide the other from the budget.
		if seen[name] {
			return nil, nil, fmt.Errorf("Cluster member %q appears twice", name)
		}

		seen[name] = true

		// The same members as the pool read (poolCapacityMembers): the migration creates its VM with no target.
		scheduler := clusterMember.Config["scheduler.instance"]
		if slices.Contains(capacityNoPlacementStatuses, clusterMember.Status) || slices.Contains(capacityManualSchedulers, scheduler) {
			skipped = append(skipped, CapacitySkippedMember{Name: name, Status: clusterMember.Status, Scheduler: scheduler})
			continue
		}

		member, err := readCapacityMemory(ctx, client.UseTarget(name), name, observedAt)
		if err != nil {
			return nil, nil, err
		}

		members = append(members, member)
	}

	if len(members) == 0 {
		return nil, nil, fmt.Errorf("No cluster member can take a new instance (%d members)", len(clusterMembers))
	}

	slices.SortFunc(members, func(a migration.MemberCapacity, b migration.MemberCapacity) int {
		return strings.Compare(a.Name, b.Name)
	})

	slices.SortFunc(skipped, func(a CapacitySkippedMember, b CapacitySkippedMember) int {
		return strings.Compare(a.Name, b.Name)
	})

	return members, skipped, nil
}

// readCapacityMemory returns the total and the used memory of the member of the client.
func readCapacityMemory(ctx context.Context, client incus.InstanceServer, name string, observedAt time.Time) (migration.MemberCapacity, error) {
	err := ctx.Err()
	if err != nil {
		return migration.MemberCapacity{}, fmt.Errorf("Failed to read the resources of member %q: %w", name, err)
	}

	resources, err := client.GetServerResources()
	if err != nil {
		return migration.MemberCapacity{}, fmt.Errorf("Failed to read the resources of member %q: %w", name, err)
	}

	return migration.MemberCapacity{
		Name:       name,
		TotalBytes: capacityBytes(resources.Memory.Total),
		UsedBytes:  capacityBytes(resources.Memory.Used),
		ObservedAt: observedAt,
	}, nil
}

// readCapacityInstances returns the instances of every project that the credential can see, by project and name.
func readCapacityInstances(ctx context.Context, client incus.InstanceServer) ([]CapacityInstance, error) {
	err := ctx.Err()
	if err != nil {
		return nil, fmt.Errorf("Failed to read the instances of the visible projects: %w", err)
	}

	instances, err := client.GetInstancesAllProjects(incusAPI.InstanceTypeAny)
	if err != nil {
		return nil, fmt.Errorf("Failed to read the instances of the visible projects: %w", err)
	}

	inventory := make([]CapacityInstance, 0, len(instances))
	for _, instance := range instances {
		ownerID, hasOwnerKey := instance.Config[ownerKey]
		legacy := ""
		if !hasOwnerKey {
			legacy = legacyOwnerID(instance.Config)
		}

		inventory = append(inventory, CapacityInstance{
			Project:           instance.Project,
			Name:              instance.Name,
			Type:              instance.Type,
			Location:          instance.Location,
			Status:            instance.Status,
			StatusCode:        instance.StatusCode,
			OwnerID:           ownerID,
			MigrationUUID:     instance.Config[migrationUUIDKey],
			HasOwnerKey:       hasOwnerKey,
			LegacyOwnerID:     legacy,
			HasExpandedConfig: instance.ExpandedConfig != nil,
			MemoryLimit:       instance.ExpandedConfig["limits.memory"],
			HasWorkerDevice:   hasWorkerDevice(instance.Devices),
			DevicesUnknown:    instance.Devices == nil,
		})
	}

	slices.SortFunc(inventory, func(a CapacityInstance, b CapacityInstance) int {
		return cmp.Or(strings.Compare(a.Project, b.Project), strings.Compare(a.Name, b.Name))
	})

	return inventory, nil
}

// capacityBytes returns an amount of the target as an int64, or the largest int64 when it does not fit.
func capacityBytes(amount uint64) int64 {
	if amount > math.MaxInt64 {
		return math.MaxInt64
	}

	return int64(amount)
}
