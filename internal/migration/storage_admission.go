package migration

import (
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/lxc/incus/v7/shared/units"

	"github.com/FuturFusion/migration-manager/shared/api"
)

// This file is the pure core of the storage gate of the creation admission (issue 420): a VM is created only when its
// disks fit in the free space of their target storage pools, after the space that unfinished migrations still need and
// a safety margin. Nothing in it reads the database, the clock or a remote system.

// storageMarginFloor is the smallest safety margin of a pool; the margin is max(10 GiB, 5 % of the pool, rounded up).
const storageMarginFloor int64 = 10 << 30

// ErrNoEligibleMember means that no cluster member that can take an instance was left to read a local pool on.
var ErrNoEligibleMember = errors.New("No cluster member can take a new instance")

// storageConfigVolume is the config volume that Incus creates on the root pool of every VM: the root disk's size.state,
// or 500 MiB (Incus DefaultVMBlockFilesystemSize) when the root disk has a size and no size.state, as MMv2 creates it. A
// thick pool takes it at creation; a thin pool takes almost nothing of it (R_420), so only a thick pool counts it.
const storageConfigVolume int64 = 500 << 20

// PoolMemberSpace is the space of a storage pool on one cluster member. Member is empty for a shared pool.
type PoolMemberSpace struct {
	Member string
	Total  int64
	Used   int64
}

// PoolSpace is the space of one storage pool of a target, from one read. A local pool has one entry per cluster member
// that can take a new instance; a shared pool has one entry.
type PoolSpace struct {
	Target string
	Pool   string
	Driver string
	Shared bool

	// Thick reports that the pool takes the full size of a volume when it is created (R_420: lvmcluster, and lvm with
	// lvm.use_thinpool false), so that the disks of a created VM are in the used space while their copy runs.
	Thick bool

	Status  CapacityStatus
	Members []PoolMemberSpace

	// Err is the reason of a status that is not CapacityRead. It goes to the log; ErrNoEligibleMember in it also selects
	// the reason of the gate.
	Err error
}

// StorageEntry is a queue entry that can hold space in the pools of its target: its status and its need per pool.
type StorageEntry struct {
	ID     int64
	Target string
	Status api.MigrationStatusType
	Need   map[string]PoolNeed
}

// PoolNeed is the need of a VM in one pool: the bytes of its supported disks there, and whether the pool is the pool of
// its root disk, which also holds its config volume.
type PoolNeed struct {
	Bytes int64
	Root  bool
}

// StorageNeed returns the need of inst in each pool of the placement of entry: the bytes of its supported disks, and the
// pool of its root disk (the first disk), when that disk has a pool.
func StorageNeed(entry QueueEntry, inst Instance) map[string]PoolNeed {
	need := map[string]PoolNeed{}
	for i, d := range inst.Properties.Disks {
		// Only a supported disk counts its bytes. The root disk also marks its pool for the config volume when it is not
		// supported; its own bytes are then not counted.
		pool := entry.Placement.StoragePools[d.Name]
		if pool == "" || (!d.Supported && i != 0) {
			continue
		}

		n := need[pool]
		if i == 0 {
			n.Root = true
		}

		if d.Supported {
			n.Bytes = storageAdd(n.Bytes, max(d.Capacity, 0))
		}

		need[pool] = n
	}

	return need
}

// fullNeed returns the bytes of n in a pool: on a thick pool, the root pool also holds the config volume of the VM.
func fullNeed(n PoolNeed, thick bool) int64 {
	if thick && n.Root {
		return storageAdd(n.Bytes, storageConfigVolume)
	}

	return n.Bytes
}

// storageAdd adds two amounts of bytes that are not negative and stops at the largest int64 instead of wrapping.
func storageAdd(a int64, b int64) int64 {
	if a > math.MaxInt64-b {
		return math.MaxInt64
	}

	return a + b
}

// storageCharged reports whether an admitted entry with status still has its full need promised in its pools. An
// entry that waits is not admitted yet and holds nothing; an unknown status holds its full need.
func storageCharged(status api.MigrationStatusType, thick bool) bool {
	switch status {
	case api.MIGRATIONSTATUS_CREATING:
		return true
	case api.MIGRATIONSTATUS_BACKGROUND_IMPORT, api.MIGRATIONSTATUS_IDLE, api.MIGRATIONSTATUS_WAITING_IMPORT,
		api.MIGRATIONSTATUS_FINAL_IMPORT, api.MIGRATIONSTATUS_POST_IMPORT:
		return !thick
	case api.MIGRATIONSTATUS_WAITING, api.MIGRATIONSTATUS_BLOCKED, api.MIGRATIONSTATUS_WORKER_DONE,
		api.MIGRATIONSTATUS_FINISHED, api.MIGRATIONSTATUS_ERROR, api.MIGRATIONSTATUS_CANCELED, api.MIGRATIONSTATUS_CONFLICT:
		return false
	default:
		return true
	}
}

// StorageMayHold reports whether an entry with status can hold space in a pool; an unknown status can.
func StorageMayHold(status api.MigrationStatusType) bool {
	return storageCharged(status, false)
}

// storageKey is a storage pool of a target.
type storageKey struct {
	target string
	pool   string
}

// storagePromise is what the admitted entries need in a pool: Full counts every entry that can hold space, Credited
// leaves out the entries with a created VM, whose disks a thick pool already shows in its used space.
type storagePromise struct {
	Full     int64
	Credited int64
}

// StorageGate decides whether the disks of a candidate fit in their pools. Reserve books an admitted candidate, so the
// next candidates of the same pass see its need.
type StorageGate struct {
	spaces   map[storageKey]PoolSpace
	exempt   map[string]bool
	promised map[storageKey]storagePromise
	reserved map[storageKey]int64
}

// NewStorageGate builds the gate of one admission pass. spaces are the pool reads; a target in exempt cannot read pool
// space and gets no check, and a pool of another target that has no read is unavailable. before are the entries read
// before the pool read, now the entries read in the admission transaction: each entry is charged per pool with the
// larger charge of the two reads, so an entry that moved to a lower charge after the pool read keeps its charge until a
// newer read covers it. The full and the credited promise each take their own larger charge.
func NewStorageGate(spaces []PoolSpace, exempt map[string]bool, before []StorageEntry, now []StorageEntry) *StorageGate {
	g := &StorageGate{
		spaces:   map[storageKey]PoolSpace{},
		exempt:   exempt,
		promised: map[storageKey]storagePromise{},
		reserved: map[storageKey]int64{},
	}

	for _, s := range spaces {
		g.spaces[storageKey{s.Target, s.Pool}] = s
	}

	type charge struct {
		entry int64
		key   storageKey
	}

	charges := map[charge]storagePromise{}
	for _, list := range [][]StorageEntry{before, now} {
		for _, e := range list {
			for pool, n := range e.Need {
				key := storageKey{e.Target, pool}
				c := charge{e.ID, key}
				bytes := fullNeed(n, g.spaces[key].Thick)
				p := charges[c]
				if storageCharged(e.Status, false) {
					p.Full = max(p.Full, bytes)
				}

				if storageCharged(e.Status, true) {
					p.Credited = max(p.Credited, bytes)
				}

				charges[c] = p
			}
		}
	}

	for c, p := range charges {
		sum := g.promised[c.key]
		sum.Full = storageAdd(sum.Full, p.Full)
		sum.Credited = storageAdd(sum.Credited, p.Credited)
		g.promised[c.key] = sum
	}

	return g
}

// storageMargin returns the safety margin of a pool of total bytes: max(10 GiB, 5 % rounded up).
func storageMargin(total int64) int64 {
	share := total / 20
	if total%20 != 0 {
		share++
	}

	return max(storageMarginFloor, share)
}

// Admit returns the reason why the need of a candidate on target does not fit, or an empty string when it fits or the
// target has no storage check. On a thick pool, only a member that reports used space above zero gets the credit for the
// volumes of created VMs; a member that reports no used space keeps the full promise.
func (g *StorageGate) Admit(target string, need map[string]PoolNeed) string {
	if g.exempt[target] {
		return ""
	}

	pools := make([]string, 0, len(need))
	for pool := range need {
		pools = append(pools, pool)
	}

	slices.Sort(pools)
	for _, pool := range pools {
		key := storageKey{target, pool}
		s, ok := g.spaces[key]
		switch {
		case ok && s.Status == CapacityUnavailable && errors.Is(s.Err, ErrNoEligibleMember):
			return fmt.Sprintf("storage pool %q: no cluster member is available to check its free space", pool)
		case !ok || s.Status == CapacityUnavailable || s.Status == "":
			return fmt.Sprintf("storage pool %q: its free space cannot be read (unavailable)", pool)
		case s.Status == CapacityDenied:
			return fmt.Sprintf("storage pool %q: its free space cannot be read (permission denied)", pool)
		case len(s.Members) == 0:
			return fmt.Sprintf("storage pool %q: no cluster member is available to check its free space", pool)
		}

		bytes := fullNeed(need[pool], s.Thick)
		for _, m := range s.Members {
			promise := g.promised[key].Full
			if s.Thick && m.Used > 0 {
				promise = g.promised[key].Credited
			}

			taken := storageAdd(promise, g.reserved[key])
			total := max(m.Total, 0)
			margin := storageMargin(total)
			free := max(total-max(m.Used, 0), 0)
			// A pool that is already over its budget takes nothing, also not a disk of 0 bytes. The subtractions are guarded,
			// so no sum can saturate into a fit.
			if margin <= free && taken <= free-margin && bytes <= free-margin-taken {
				continue
			}

			available := free - min(storageAdd(taken, margin), free)
			if m.Member != "" {
				return fmt.Sprintf("storage pool %q: member %q has %s available; the VM needs %s", pool, m.Member, storageSize(available), storageSize(bytes))
			}

			return fmt.Sprintf("storage pool %q has %s available (free %s, promised to unfinished migrations %s, safety margin %s); the VM needs %s",
				pool, storageSize(available), storageSize(free), storageSize(taken), storageSize(margin), storageSize(bytes))
		}
	}

	return ""
}

// Reserve books the full need of an admitted candidate on target in every pool, for every member of a local pool.
func (g *StorageGate) Reserve(target string, need map[string]PoolNeed) {
	for pool, n := range need {
		key := storageKey{target, pool}
		g.reserved[key] = storageAdd(g.reserved[key], fullNeed(n, g.spaces[key].Thick))
	}
}

// storageSize formats bytes for a wait reason; a negative amount is shown as 0 B.
func storageSize(bytes int64) string {
	return units.GetByteSizeStringIEC(max(bytes, 0), 1)
}
