package migration

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"math/bits"
	"slices"
	"strconv"
	"strings"

	"github.com/lxc/incus/v7/shared/units"

	"github.com/FuturFusion/migration-manager/shared/api"
)

// This file is the pure part of the memory check of the creation admission that derives what a target has committed
// (issue 228): the memory that the instances on each member are allowed to use, and the memory that unfinished
// migrations still need on top of it. Nothing in it reads the database, the clock or a remote system.

const (
	// MemoryInstanceVM is the type of a virtual machine in the inventory of a target.
	MemoryInstanceVM = "virtual-machine"

	// MemoryInstanceContainer is the type of a container in the inventory of a target.
	MemoryInstanceContainer = "container"

	// memoryVMDefault is the memory of an Incus virtual machine with no limits.memory.
	memoryVMDefault = 1024 * capacityMiB

	// workerSmallLimit and workerLargeLimit are the limits.memory of a migration worker (WorkerMemoryLimit).
	workerSmallLimit int64 = 4 << 30
	workerLargeLimit int64 = 8 << 30
)

// MemoryInstance is one instance of the inventory of a target, as the memory check sees it.
type MemoryInstance struct {
	// Type is MemoryInstanceVM or MemoryInstanceContainer.
	Type string

	// Location is the cluster member of the instance. It is empty when the target does not say.
	Location string

	// Stopped is set only for an instance that is confirmed stopped: it holds no memory. Every other state counts.
	Stopped bool

	// HasExpandedConfig reports that the inventory carried the expanded configuration of the instance.
	HasExpandedConfig bool

	// MemoryLimit is limits.memory of the expanded configuration. It is empty when it is not set.
	MemoryLimit string

	// HasWorkerDevice reports that one of the instance's own devices is a migration worker device: the VM is still a
	// worker and needs its worker memory when it starts. A VM with the expanded configuration and no worker device is a
	// converted guest; a VM with neither is unknown.
	HasWorkerDevice bool

	// DevicesUnknown reports that the inventory did not carry the instance's own devices: whether the VM is still a
	// worker is unknown, so it is never taken for a converted guest.
	DevicesUnknown bool

	// OwnerID is the owner of the instance: its owner key, or for an instance of an older version the owner derived from
	// its token and UUID. It is empty when the instance has no owner.
	OwnerID string
}

// memoryOwner is the instance of one owner in the inventory of a target.
type memoryOwner struct {
	// member is the readable member of the instance. It is empty when the member is unknown or not readable.
	member string

	// commitment is the commitment of the instance on that member.
	commitment int64

	// count is the number of instances with this owner. Only a count of one is a join.
	count int

	// converted reports that the joined VM is a converted guest: it no longer needs worker memory.
	converted bool

	// workerMax is the largest worker memory that an instance of this owner needs when it starts, from every instance of
	// the owner, also when the owner is not joined.
	workerMax int64
}

// MemoryIndex holds the owners of the instances of one target, for the join of the queue entries.
type MemoryIndex struct {
	owners map[string]memoryOwner
}

// MemoryEntry is a queue entry that can still need memory on its target.
type MemoryEntry struct {
	ID      int64
	OwnerID string

	// GuestCharge is the memory that the guest needs when it starts after the migration (R); 0 for a guest that stays
	// stopped.
	GuestCharge int64

	// WorkerRule is the memory that the worker of the entry needs when it runs (W), from WorkerMemoryLimit.
	WorkerRule int64
}

// WorkerMemoryLimit returns limits.memory of the migration worker of an instance: 8 GiB for a Windows instance or one
// that supports background import, otherwise 4 GiB. The creation of the worker and the memory check both use it.
func WorkerMemoryLimit(i Instance) int64 {
	p := i.Properties
	p.Apply(i.Overrides.InstancePropertiesConfigurable)

	if p.SupportsBackgroundImport() || i.GetOSType(true) == api.OSTYPE_WINDOWS {
		return workerLargeLimit
	}

	return workerSmallLimit
}

// parseMemoryLimit returns the bytes of a limits.memory value: a size with units, or a percentage of the memory of the
// member.
func parseMemoryLimit(limit string, memberTotal int64) (int64, error) {
	if limit == "" {
		return 0, errors.New("Empty memory limit")
	}

	percent, isPercent := strings.CutSuffix(limit, "%")
	if isPercent {
		value, err := strconv.ParseInt(percent, 10, 64)
		if err != nil || value < 0 {
			return 0, fmt.Errorf("Invalid memory limit %q", limit)
		}

		// The product has 128 bits, so a percentage whose result fits is never refused.
		hi, lo := bits.Mul64(uint64(max(memberTotal, 0)), uint64(value))
		if hi >= 100 {
			return 0, fmt.Errorf("Memory limit %q overflows", limit)
		}

		amount, _ := bits.Div64(hi, lo, 100)
		if amount > math.MaxInt64 {
			return 0, fmt.Errorf("Memory limit %q overflows", limit)
		}

		return int64(amount), nil
	}

	value, err := units.ParseByteSizeString(limit)
	if err != nil || value < 0 {
		return 0, fmt.Errorf("Invalid memory limit %q", limit)
	}

	return value, nil
}

// instanceCommitment returns the memory that an instance is allowed to use on a member with the given total memory. A
// virtual machine is charged as a running guest (its limit plus the guest overhead); a container is charged its limit,
// and nothing when it has none (its memory is in the used memory of the member). A stopped instance holds nothing.
func instanceCommitment(instance MemoryInstance, memberTotal int64) (int64, error) {
	if instance.Stopped {
		return 0, nil
	}

	if !instance.HasExpandedConfig {
		return 0, errors.New("The memory limit of a running instance is unknown")
	}

	switch instance.Type {
	case MemoryInstanceVM:
		limit := memoryVMDefault
		if instance.MemoryLimit != "" {
			var err error
			limit, err = parseMemoryLimit(instance.MemoryLimit, memberTotal)
			if err != nil {
				return 0, err
			}
		}

		return GuestMemoryCharge(limit, true), nil
	case MemoryInstanceContainer:
		if instance.MemoryLimit == "" {
			return 0, nil
		}

		return parseMemoryLimit(instance.MemoryLimit, memberTotal)
	default:
		return 0, fmt.Errorf("Unknown instance type %q", instance.Type)
	}
}

// observedWorkerCharge returns the worker memory that an instance needs when it starts: the charge of its limit for a
// worker, nothing for a converted guest or another rendered instance, and the charge of the largest worker when the
// instance or its limit is unknown. A percentage needs the total of the member (totalKnown).
func observedWorkerCharge(instance MemoryInstance, memberTotal int64, totalKnown bool) int64 {
	fallback := GuestMemoryCharge(workerLargeLimit, true)
	if !instance.HasWorkerDevice {
		if instance.HasExpandedConfig && !instance.DevicesUnknown {
			return 0
		}

		return fallback
	}

	if !instance.HasExpandedConfig {
		return fallback
	}

	if instance.MemoryLimit == "" {
		if instance.Stopped {
			return fallback
		}

		return GuestMemoryCharge(memoryVMDefault, true)
	}

	if strings.HasSuffix(instance.MemoryLimit, "%") && !totalKnown {
		return fallback
	}

	limit, err := parseMemoryLimit(instance.MemoryLimit, memberTotal)
	if err != nil {
		return fallback
	}

	return GuestMemoryCharge(limit, true)
}

// CommittedCapacity returns the snapshot with the committed memory of each member, and the owners of the instances. An
// instance on a member that the snapshot does not hold and that is not skipped counts on every member, because the
// target does not say where it is. An instance on a skipped member counts on none. An error means that the commitment
// of a running instance is unknown: the caller holds the target.
func CommittedCapacity(snapshot TargetCapacitySnapshot, skipped []string, instances []MemoryInstance) (TargetCapacitySnapshot, MemoryIndex, error) {
	members := slices.Clone(snapshot.Members)
	position := make(map[string]int, len(members))
	for i, member := range members {
		members[i].CommittedBytes = 0
		position[member.Name] = i
	}

	index := MemoryIndex{owners: map[string]memoryOwner{}}
	for _, instance := range instances {
		owner := memoryOwner{}
		var worker int64
		i, readable := position[instance.Location]
		switch {
		case readable:
			commitment, err := instanceCommitment(instance, members[i].TotalBytes)
			if err != nil {
				return TargetCapacitySnapshot{}, MemoryIndex{}, err
			}

			members[i].CommittedBytes = capacityAdd(members[i].CommittedBytes, commitment)
			worker = observedWorkerCharge(instance, members[i].TotalBytes, true)

			// Only a VM can be the worker or the guest of an entry: another instance with the same owner gives no credit,
			// but it still makes the owner ambiguous.
			if instance.Type == MemoryInstanceVM {
				owner = memoryOwner{member: instance.Location, commitment: commitment, converted: !instance.HasWorkerDevice && instance.HasExpandedConfig && !instance.DevicesUnknown}
			}

		case instance.Location != "" && slices.Contains(skipped, instance.Location):
			// Incus places no new instance on a skipped member: its instances take no memory of the members that are read.
			// Its worker evidence still counts for its owner.
			worker = observedWorkerCharge(instance, 0, false)
		default:
			for i := range members {
				commitment, err := instanceCommitment(instance, members[i].TotalBytes)
				if err != nil {
					return TargetCapacitySnapshot{}, MemoryIndex{}, err
				}

				members[i].CommittedBytes = capacityAdd(members[i].CommittedBytes, commitment)
				worker = max(worker, observedWorkerCharge(instance, members[i].TotalBytes, true))
			}
		}

		if instance.OwnerID == "" {
			continue
		}

		// An owner with several instances is not joined, whatever the order of the instances; it keeps the largest worker
		// memory of all of them.
		previous := index.owners[instance.OwnerID]
		owner.count = previous.count + 1
		owner.workerMax = max(previous.workerMax, worker)
		if owner.count > 1 {
			owner.member = ""
			owner.commitment = 0
			owner.converted = false
		}

		index.owners[instance.OwnerID] = owner
	}

	snapshot.Members = members
	return snapshot, index, nil
}

// memoryCharges returns the charge of the guest of an entry when it starts after the migration (R, 0 when it stays
// stopped), with the overrides applied, and the charge of its worker (W).
func memoryCharges(entry QueueEntry, instance Instance) (int64, int64) {
	props := instance.Properties
	props.Apply(instance.Overrides.InstancePropertiesConfigurable)

	return GuestMemoryCharge(props.Memory, entry.Placement.Running), GuestMemoryCharge(WorkerMemoryLimit(instance), true)
}

// MemoryNeed covers the current guest and both worker sizes, since creation uses the prepared instance.
func MemoryNeed(entry QueueEntry, current Instance, prepared Instance) int64 {
	guest, worker := memoryCharges(entry, current)

	return max(guest, worker, GuestMemoryCharge(WorkerMemoryLimit(prepared), true))
}

// MemoryMayHold reports whether a queue entry can still need memory on top of what its instance is allowed to use: from
// the creation of its worker until its guest is configured. An entry that waits holds nothing; a finished, failed or
// canceled entry is charged only through its instance, if one runs. An unknown status holds.
func MemoryMayHold(entry QueueEntry) bool {
	switch entry.MigrationStatus {
	case api.MIGRATIONSTATUS_WAITING, api.MIGRATIONSTATUS_BLOCKED, api.MIGRATIONSTATUS_FINISHED, api.MIGRATIONSTATUS_ERROR,
		api.MIGRATIONSTATUS_CANCELED:
		return false
	case api.MIGRATIONSTATUS_CONFLICT:
		return entry.ImportStage == IMPORTSTAGE_COMPLETE
	default:
		return true
	}
}

// NewMemoryEntry returns the memory entry of a queue entry. An entry with no owner keeps its full charge on every member.
func NewMemoryEntry(entry QueueEntry, instance Instance) MemoryEntry {
	ownerID, err := entry.OwnerID()
	if err != nil {
		ownerID = ""
	}

	guest, worker := memoryCharges(entry, instance)

	return MemoryEntry{ID: entry.ID, OwnerID: ownerID, GuestCharge: guest, WorkerRule: worker}
}

// PendingCapacity returns the obligations of the entries on top of the commitments of their instances. The charge of an
// entry is the larger one of its guest charge, its worker charge and the worker memory of the instances of its owner;
// a joined converted guest needs only its guest charge. An entry whose owner has exactly one instance on a readable
// member needs the rest of its charge on that member; every other entry needs its full charge on every member. Each
// entry keeps, per member, the larger obligation of its reads.
func PendingCapacity(index MemoryIndex, reads ...[]MemoryEntry) []CapacityObligation {
	type pending struct {
		common  int64
		members map[string]int64
	}

	entries := map[int64]*pending{}
	for _, read := range reads {
		for _, entry := range read {
			p := entries[entry.ID]
			if p == nil {
				p = &pending{members: map[string]int64{}}
				entries[entry.ID] = p
			}

			owner, ok := index.owners[entry.OwnerID]
			if entry.OwnerID == "" || !ok {
				owner = memoryOwner{}
			}

			charge := max(entry.GuestCharge, entry.WorkerRule, owner.workerMax, 0)
			if owner.count != 1 || owner.member == "" {
				p.common = max(p.common, charge)
				continue
			}

			if owner.converted {
				charge = max(entry.GuestCharge, 0)
			}

			p.members[owner.member] = max(p.members[owner.member], max(charge-owner.commitment, 0))
		}
	}

	var obligations []CapacityObligation
	for _, id := range slices.Sorted(maps.Keys(entries)) {
		p := entries[id]
		if p.common > 0 {
			obligations = append(obligations, CapacityObligation{ChargeBytes: p.common})
		}

		for _, member := range slices.Sorted(maps.Keys(p.members)) {
			rest := p.members[member] - p.common
			if rest > 0 {
				obligations = append(obligations, CapacityObligation{Member: member, ChargeBytes: rest})
			}
		}
	}

	return obligations
}
