package migration

import (
	"fmt"
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/shared/api"
)

const storageGiB int64 = 1 << 30

func TestStorageNeed(t *testing.T) {
	inst := Instance{Properties: api.InstanceProperties{Disks: []api.InstancePropertiesDisk{
		{Name: "root", Capacity: 10 * storageGiB, Supported: true},
		{Name: "data", Capacity: 20 * storageGiB, Supported: true},
		{Name: "more", Capacity: 5 * storageGiB, Supported: true},
		{Name: "raw", Capacity: 50 * storageGiB, Supported: false},
		{Name: "unplaced", Capacity: 7 * storageGiB, Supported: true},
	}}}

	entry := QueueEntry{Placement: api.Placement{StoragePools: map[string]string{"root": "p1", "data": "p2", "more": "p2", "raw": "p3"}}}
	need := StorageNeed(entry, inst)
	require.Equal(t, map[string]PoolNeed{"p1": {Bytes: 10 * storageGiB, Root: true}, "p2": {Bytes: 25 * storageGiB}}, need)
	require.Equal(t, 10*storageGiB+500<<20, fullNeed(need["p1"], true))
	require.Equal(t, 25*storageGiB, fullNeed(need["p2"], false))
	require.Equal(t, 10*storageGiB, fullNeed(need["p1"], false))
	require.Equal(t, 25*storageGiB, fullNeed(need["p2"], true))

	// The data disks share the thick root pool: the root pool keeps its mark, and one config volume is needed.
	entry.Placement.StoragePools["root"] = "p2"
	need = StorageNeed(entry, inst)
	require.Equal(t, map[string]PoolNeed{"p2": {Bytes: 35 * storageGiB, Root: true}}, need)
	require.Equal(t, 35*storageGiB+500<<20, fullNeed(need["p2"], true))

	delete(entry.Placement.StoragePools, "root")
	require.Equal(t, map[string]PoolNeed{"p2": {Bytes: 25 * storageGiB}}, StorageNeed(entry, inst))

	// A root disk that is not supported marks its pool but adds no bytes, also as the only disk there; one without a pool
	// marks nothing.
	inst.Properties.Disks[0].Supported = false
	entry.Placement.StoragePools["root"] = "p1"
	need = StorageNeed(entry, inst)
	require.Equal(t, map[string]PoolNeed{"p1": {Root: true}, "p2": {Bytes: 25 * storageGiB}}, need)
	require.Equal(t, int64(500<<20), fullNeed(need["p1"], true))
	entry.Placement.StoragePools["data"] = "p1"
	require.Equal(t, map[string]PoolNeed{"p1": {Bytes: 20 * storageGiB, Root: true}, "p2": {Bytes: 5 * storageGiB}}, StorageNeed(entry, inst))
	delete(entry.Placement.StoragePools, "root")
	require.Equal(t, map[string]PoolNeed{"p1": {Bytes: 20 * storageGiB}, "p2": {Bytes: 5 * storageGiB}}, StorageNeed(entry, inst))

	// No disks, no need; a negative capacity counts as 0.
	require.Empty(t, StorageNeed(entry, Instance{}))
	negative := Instance{Properties: api.InstanceProperties{Disks: []api.InstancePropertiesDisk{{Name: "root", Capacity: -5, Supported: true}}}}
	require.Equal(t, map[string]PoolNeed{"p": {Root: true}}, StorageNeed(QueueEntry{Placement: api.Placement{StoragePools: map[string]string{"root": "p"}}}, negative))
}

func TestFullNeed(t *testing.T) {
	require.Equal(t, 10*storageGiB+500<<20, fullNeed(PoolNeed{Bytes: 10 * storageGiB, Root: true}, true))
	require.Equal(t, 10*storageGiB, fullNeed(PoolNeed{Bytes: 10 * storageGiB, Root: true}, false))
	require.Equal(t, 10*storageGiB, fullNeed(PoolNeed{Bytes: 10 * storageGiB}, true))
	require.Equal(t, int64(math.MaxInt64), fullNeed(PoolNeed{Bytes: math.MaxInt64, Root: true}, true))
}

func TestStorageCharged(t *testing.T) {
	for _, tc := range []struct {
		status api.MigrationStatusType
		thin   bool
		thick  bool
	}{
		{api.MIGRATIONSTATUS_CREATING, true, true},
		{api.MIGRATIONSTATUS_BACKGROUND_IMPORT, true, false},
		{api.MIGRATIONSTATUS_IDLE, true, false},
		{api.MIGRATIONSTATUS_WAITING_IMPORT, true, false},
		{api.MIGRATIONSTATUS_FINAL_IMPORT, true, false},
		{api.MIGRATIONSTATUS_POST_IMPORT, true, false},
		{api.MIGRATIONSTATUS_WAITING, false, false},
		{api.MIGRATIONSTATUS_BLOCKED, false, false},
		{api.MIGRATIONSTATUS_WORKER_DONE, false, false},
		{api.MIGRATIONSTATUS_FINISHED, false, false},
		{api.MIGRATIONSTATUS_ERROR, false, false},
		{api.MIGRATIONSTATUS_CANCELED, false, false},
		{api.MIGRATIONSTATUS_CONFLICT, false, false},
		{"a status of a later version", true, true},
	} {
		require.Equal(t, tc.thin, storageCharged(tc.status, false), tc.status)
		require.Equal(t, tc.thick, storageCharged(tc.status, true), tc.status)
	}
}

// shared returns a read shared thin pool of target "tgt".
func shared(pool string, total int64, used int64) PoolSpace {
	return PoolSpace{Target: "tgt", Pool: pool, Driver: "ceph", Shared: true, Status: CapacityRead, Members: []PoolMemberSpace{{Total: total, Used: used}}}
}

// bytesNeed returns a need of disk bytes per pool, with no root disk.
func bytesNeed(bytes map[string]int64) map[string]PoolNeed {
	need := map[string]PoolNeed{}
	for pool, b := range bytes {
		need[pool] = PoolNeed{Bytes: b}
	}

	return need
}

func TestStorageGateAdmit(t *testing.T) {
	p := func(bytes int64) map[string]PoolNeed { return map[string]PoolNeed{"p": {Bytes: bytes}} }

	// 100 GiB, nothing used: the margin is the 10 GiB floor, 90 GiB are available.
	g := NewStorageGate([]PoolSpace{shared("p", 100*storageGiB, 0)}, nil, nil, nil)
	require.Empty(t, g.Admit("tgt", p(90*storageGiB)))
	require.Equal(t, `storage pool "p" has 90.0GiB available (free 100.0GiB, promised to unfinished migrations 0B, safety margin 10.0GiB); the VM needs 91.0GiB`, g.Admit("tgt", p(91*storageGiB)))

	// A large pool: the margin is 5 % of it.
	g = NewStorageGate([]PoolSpace{shared("p", 1000*storageGiB, 0)}, nil, nil, nil)
	require.Empty(t, g.Admit("tgt", p(950*storageGiB)))
	require.NotEmpty(t, g.Admit("tgt", p(951*storageGiB)))

	// More used than total (an answer of a pool that is over full): it does not fit, and nothing overflows.
	g = NewStorageGate([]PoolSpace{shared("p", 100*storageGiB, 120*storageGiB)}, nil, nil, nil)
	require.Contains(t, g.Admit("tgt", p(1)), "has 0B available")

	// An exempt target gets no storage check; a pool with no read is unavailable, also of a target that has no read at all.
	g = NewStorageGate([]PoolSpace{shared("p", 100*storageGiB, 0)}, map[string]bool{"mock": true}, nil, nil)
	require.Empty(t, g.Admit("mock", p(1000*storageGiB)))
	require.Equal(t, `storage pool "q": its free space cannot be read (unavailable)`, g.Admit("tgt", bytesNeed(map[string]int64{"q": 1})))
	require.Equal(t, `storage pool "p": its free space cannot be read (unavailable)`, g.Admit("other", p(1)))

	// The 5 % is rounded up: 200 GiB + 20 bytes plus 1 byte has a margin of 10 GiB + 2 bytes.
	g = NewStorageGate([]PoolSpace{shared("p", 200*storageGiB+21, 0)}, nil, nil, nil)
	require.Empty(t, g.Admit("tgt", p(190*storageGiB+19)))
	require.NotEmpty(t, g.Admit("tgt", p(190*storageGiB+20)))

	// Huge amounts do not wrap: a need or a promise at the int64 limit does not fit.
	g = NewStorageGate([]PoolSpace{shared("p", 100*storageGiB, 0)}, nil, nil, []StorageEntry{{ID: 1, Target: "tgt", Status: api.MIGRATIONSTATUS_CREATING, Need: p(math.MaxInt64)}})
	require.NotEmpty(t, g.Admit("tgt", p(1)))
	g = NewStorageGate([]PoolSpace{shared("p", 100*storageGiB, 0)}, nil, nil, nil)
	require.NotEmpty(t, g.Admit("tgt", p(math.MaxInt64)))
	require.Equal(t, int64(math.MaxInt64), StorageNeed(QueueEntry{Placement: api.Placement{StoragePools: map[string]string{"a": "p", "b": "p"}}},
		Instance{Properties: api.InstanceProperties{Disks: []api.InstancePropertiesDisk{{Name: "a", Capacity: math.MaxInt64, Supported: true}, {Name: "b", Capacity: 5, Supported: true}}}})["p"].Bytes)

	// A pool over its budget (9 GiB free, a 10 GiB margin) takes nothing, also not a disk of 0 bytes.
	require.Contains(t, NewStorageGate([]PoolSpace{shared("p", 9*storageGiB, 0)}, nil, nil, nil).Admit("tgt", p(0)), "has 0B available")

	// At the int64 limit a promise equal to the free space leaves nothing, also for a need of 0 bytes.
	limit := shared("p", math.MaxInt64, 0)
	require.NotEmpty(t, NewStorageGate([]PoolSpace{limit}, nil, nil, []StorageEntry{{ID: 1, Target: "tgt", Status: api.MIGRATIONSTATUS_CREATING, Need: p(math.MaxInt64)}}).Admit("tgt", p(0)))

	// A negative total from a broken answer does not wrap into free space.
	broken := PoolSpace{Target: "tgt", Pool: "p", Driver: "ceph", Shared: true, Status: CapacityRead, Members: []PoolMemberSpace{{Total: math.MinInt64, Used: 1}}}
	require.NotEmpty(t, NewStorageGate([]PoolSpace{broken}, nil, nil, nil).Admit("tgt", p(1)))

	// A standalone server's local pool has no member name: the message has no member either.
	standalone := PoolSpace{Target: "tgt", Pool: "p", Driver: "zfs", Status: CapacityRead, Members: []PoolMemberSpace{{Total: 20 * storageGiB}}}
	require.Contains(t, NewStorageGate([]PoolSpace{standalone}, nil, nil, nil).Admit("tgt", p(11*storageGiB)), `storage pool "p" has 10.0GiB available`)
}

func TestStorageGateReadStatus(t *testing.T) {
	need := map[string]PoolNeed{"p": {Bytes: 1}}
	unavailable := PoolSpace{Target: "tgt", Pool: "p", Status: CapacityUnavailable}
	denied := PoolSpace{Target: "tgt", Pool: "p", Status: CapacityDenied}
	empty := PoolSpace{Target: "tgt", Pool: "p", Status: CapacityRead}

	require.Equal(t, `storage pool "p": its free space cannot be read (unavailable)`, NewStorageGate([]PoolSpace{unavailable}, nil, nil, nil).Admit("tgt", need))
	require.Equal(t, `storage pool "p": its free space cannot be read (permission denied)`, NewStorageGate([]PoolSpace{denied}, nil, nil, nil).Admit("tgt", need))
	require.Equal(t, `storage pool "p": no cluster member is available to check its free space`, NewStorageGate([]PoolSpace{empty}, nil, nil, nil).Admit("tgt", need))
	noMember := PoolSpace{Target: "tgt", Pool: "p", Status: CapacityUnavailable, Err: fmt.Errorf("read: %w", ErrNoEligibleMember)}
	require.Equal(t, `storage pool "p": no cluster member is available to check its free space`, NewStorageGate([]PoolSpace{noMember}, nil, nil, nil).Admit("tgt", need))
}

func TestStorageGateLocalPool(t *testing.T) {
	local := PoolSpace{Target: "tgt", Pool: "p", Driver: "zfs", Status: CapacityRead, Members: []PoolMemberSpace{
		{Member: "m1", Total: 100 * storageGiB},
		{Member: "m2", Total: 100 * storageGiB, Used: 80 * storageGiB},
	}}

	// Incus chooses the member: every member must fit. m2 has 20 - 10 = 10 GiB available.
	g := NewStorageGate([]PoolSpace{local}, nil, nil, nil)
	require.Empty(t, g.Admit("tgt", bytesNeed(map[string]int64{"p": 10 * storageGiB})))
	require.Equal(t, `storage pool "p": member "m2" has 10.0GiB available; the VM needs 11.0GiB`, g.Admit("tgt", bytesNeed(map[string]int64{"p": 11 * storageGiB})))

	// A reservation counts on every member.
	g.Reserve("tgt", bytesNeed(map[string]int64{"p": 5 * storageGiB}))
	require.Contains(t, g.Admit("tgt", bytesNeed(map[string]int64{"p": 6 * storageGiB})), `member "m2" has 5.0GiB available`)
}

func TestStorageGateCommitments(t *testing.T) {
	need := bytesNeed(map[string]int64{"p": 40 * storageGiB})
	entry := func(id int64, status api.MigrationStatusType) StorageEntry {
		return StorageEntry{ID: id, Target: "tgt", Status: status, Need: need}
	}

	space := shared("p", 100*storageGiB, 0)

	// A created VM on a thin pool keeps its need; a finished one and an entry of another target hold nothing.
	other := StorageEntry{ID: 9, Target: "other", Status: api.MIGRATIONSTATUS_CREATING, Need: need}
	g := NewStorageGate([]PoolSpace{space}, nil, nil, []StorageEntry{entry(1, api.MIGRATIONSTATUS_BACKGROUND_IMPORT), entry(2, api.MIGRATIONSTATUS_FINISHED), other})
	require.Empty(t, g.Admit("tgt", bytesNeed(map[string]int64{"p": 50 * storageGiB})))
	require.Contains(t, g.Admit("tgt", bytesNeed(map[string]int64{"p": 51 * storageGiB})), "promised to unfinished migrations 40.0GiB")

	// An entry that finished after the pool read keeps the charge of the read before it.
	g = NewStorageGate([]PoolSpace{space}, nil, []StorageEntry{entry(1, api.MIGRATIONSTATUS_CREATING)}, []StorageEntry{entry(1, api.MIGRATIONSTATUS_FINISHED)})
	require.NotEmpty(t, g.Admit("tgt", bytesNeed(map[string]int64{"p": 51 * storageGiB})))

	// A charge that shrinks after the pool read keeps the larger one of the read before.
	small := entry(1, api.MIGRATIONSTATUS_CREATING)
	small.Need = bytesNeed(map[string]int64{"p": 10 * storageGiB})
	g = NewStorageGate([]PoolSpace{space}, nil, []StorageEntry{entry(1, api.MIGRATIONSTATUS_CREATING)}, []StorageEntry{small})
	require.Contains(t, g.Admit("tgt", bytesNeed(map[string]int64{"p": 51 * storageGiB})), "promised to unfinished migrations 40.0GiB")

	// An entry charged in both reads counts once.
	g = NewStorageGate([]PoolSpace{space}, nil, []StorageEntry{entry(1, api.MIGRATIONSTATUS_CREATING)}, []StorageEntry{entry(1, api.MIGRATIONSTATUS_CREATING)})
	require.Empty(t, g.Admit("tgt", bytesNeed(map[string]int64{"p": 50 * storageGiB})))

	// On a thick pool whose read shows used space, a created VM is already in it: only "Creating new VM" is promised.
	// Free 60 GiB, margin 10 GiB, promised 40 GiB: 10 GiB are available.
	thick := shared("p", 100*storageGiB, 40*storageGiB)
	thick.Thick = true
	g = NewStorageGate([]PoolSpace{thick}, nil, nil, []StorageEntry{entry(1, api.MIGRATIONSTATUS_BACKGROUND_IMPORT), entry(2, api.MIGRATIONSTATUS_CREATING)})
	require.Empty(t, g.Admit("tgt", bytesNeed(map[string]int64{"p": 10 * storageGiB})))
	require.Contains(t, g.Admit("tgt", bytesNeed(map[string]int64{"p": 11 * storageGiB})), "promised to unfinished migrations 40.0GiB")

	// The same pool with no used space in its read keeps the promise of the created VM too.
	empty := thick
	empty.Members = []PoolMemberSpace{{Total: 100 * storageGiB}}
	g = NewStorageGate([]PoolSpace{empty}, nil, nil, []StorageEntry{entry(1, api.MIGRATIONSTATUS_BACKGROUND_IMPORT), entry(2, api.MIGRATIONSTATUS_CREATING)})
	require.Contains(t, g.Admit("tgt", bytesNeed(map[string]int64{"p": 11 * storageGiB})), "promised to unfinished migrations 80.0GiB")

	// A VM with disks on a thick and a thin pool: only the thin pool keeps its charge once the VM exists.
	thin := shared("q", 100*storageGiB, 0)
	mixed := StorageEntry{ID: 3, Target: "tgt", Status: api.MIGRATIONSTATUS_BACKGROUND_IMPORT, Need: bytesNeed(map[string]int64{"p": 40 * storageGiB, "q": 40 * storageGiB})}
	g = NewStorageGate([]PoolSpace{thick, thin}, nil, nil, []StorageEntry{mixed})
	require.Empty(t, g.Admit("tgt", bytesNeed(map[string]int64{"p": 50 * storageGiB})))
	require.Contains(t, g.Admit("tgt", bytesNeed(map[string]int64{"p": 51 * storageGiB})), "promised to unfinished migrations 0B")
	require.Contains(t, g.Admit("tgt", bytesNeed(map[string]int64{"q": 51 * storageGiB})), "promised to unfinished migrations 40.0GiB")
}

// A local thick pool decides the credit per member: a member without used space keeps the promise.
func TestStorageGateThickMembers(t *testing.T) {
	created := StorageEntry{ID: 1, Target: "tgt", Status: api.MIGRATIONSTATUS_BACKGROUND_IMPORT, Need: bytesNeed(map[string]int64{"p": 40 * storageGiB})}
	m1 := PoolMemberSpace{Member: "m1", Total: 100 * storageGiB, Used: 40 * storageGiB}
	m2 := PoolMemberSpace{Member: "m2", Total: 90 * storageGiB}
	for _, members := range [][]PoolMemberSpace{{m1, m2}, {m2, m1}} {
		local := PoolSpace{Target: "tgt", Pool: "p", Driver: "lvm", Thick: true, Status: CapacityRead, Members: members}
		g := NewStorageGate([]PoolSpace{local}, nil, nil, []StorageEntry{created})

		// m1: 60 free - 10 margin = 50 available; m2: 90 free - 10 margin - 40 promised = 40 available. The member text
		// shows the full need, with the config volume of a thick root pool.
		require.Empty(t, g.Admit("tgt", bytesNeed(map[string]int64{"p": 40 * storageGiB})))
		root := map[string]PoolNeed{"p": {Bytes: 40*storageGiB + 524<<20, Root: true}}
		require.Equal(t, `storage pool "p": member "m2" has 40.0GiB available; the VM needs 41.0GiB`, g.Admit("tgt", root))
	}
}

// The full and the credited promise each take the larger charge of the two reads of an entry.
func TestStorageGateThickMaxima(t *testing.T) {
	at := func(id int64, status api.MigrationStatusType, bytes int64) StorageEntry {
		return StorageEntry{ID: id, Target: "tgt", Status: status, Need: bytesNeed(map[string]int64{"p": bytes})}
	}

	before := []StorageEntry{at(1, api.MIGRATIONSTATUS_CREATING, 10*storageGiB), at(2, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, 30*storageGiB), at(3, "a status of a later version", 2*storageGiB), at(7, api.MIGRATIONSTATUS_CREATING, 6*storageGiB)}
	now := []StorageEntry{at(1, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, 40*storageGiB), at(2, api.MIGRATIONSTATUS_CREATING, 5*storageGiB), at(4, api.MIGRATIONSTATUS_IDLE, 7*storageGiB), at(7, api.MIGRATIONSTATUS_CREATING, 3*storageGiB)}
	other := StorageEntry{ID: 5, Target: "other", Status: api.MIGRATIONSTATUS_CREATING, Need: bytesNeed(map[string]int64{"p": 100 * storageGiB})}
	moved := StorageEntry{ID: 6, Target: "tgt", Status: api.MIGRATIONSTATUS_CREATING, Need: bytesNeed(map[string]int64{"q": 100 * storageGiB})}

	thick := shared("p", 200*storageGiB, storageGiB)
	thick.Thick = true
	thin := shared("p", 200*storageGiB, storageGiB)
	for _, reads := range [][2][]StorageEntry{{before, now}, {now, before}} {
		// Full: max(10, 40) + max(30, 5) + 2 + 7 + max(6, 3) = 85 GiB. Credited: max(10, 0) + max(0, 5) + 2 + 0 + max(6, 3)
		// = 23 GiB: an entry that is "Creating new VM" in both reads keeps its larger need in the credited promise too.
		g := NewStorageGate([]PoolSpace{thick}, nil, append(reads[0], other, moved), reads[1])
		require.Contains(t, g.Admit("tgt", bytesNeed(map[string]int64{"p": 1000 * storageGiB})), "promised to unfinished migrations 23.0GiB")
		g = NewStorageGate([]PoolSpace{thin}, nil, append(reads[0], other, moved), reads[1])
		require.Contains(t, g.Admit("tgt", bytesNeed(map[string]int64{"p": 1000 * storageGiB})), "promised to unfinished migrations 85.0GiB")
	}
}

// The promises keep the full and the credited charge per target and pool: a root disk adds the config volume on its
// thick pool, and an entry is charged where each read placed it, also on another pool or target.
func TestStorageGatePromiseKeys(t *testing.T) {
	root := map[string]PoolNeed{"p": {Bytes: 524 << 20, Root: true}}
	before := []StorageEntry{
		{ID: 1, Target: "tgt", Status: "a status of a later version", Need: root},
		{ID: 2, Target: "tgt", Status: api.MIGRATIONSTATUS_CREATING, Need: bytesNeed(map[string]int64{"q": 2 * storageGiB})},
		{ID: 3, Target: "tgt", Status: api.MIGRATIONSTATUS_BACKGROUND_IMPORT, Need: bytesNeed(map[string]int64{"p": 3 * storageGiB})},
	}

	now := []StorageEntry{
		{ID: 1, Target: "tgt", Status: api.MIGRATIONSTATUS_BACKGROUND_IMPORT, Need: bytesNeed(map[string]int64{"q": 4 * storageGiB})},
		{ID: 2, Target: "other", Status: api.MIGRATIONSTATUS_CREATING, Need: bytesNeed(map[string]int64{"q": 5 * storageGiB})},
	}

	thick := shared("p", 100*storageGiB, storageGiB)
	thick.Thick = true
	other := shared("q", 100*storageGiB, 0)
	other.Target = "other"
	g := NewStorageGate([]PoolSpace{thick, shared("q", 100*storageGiB, 0), other}, nil, before, now)
	require.Equal(t, map[storageKey]storagePromise{
		{"tgt", "p"}:   {Full: 4 * storageGiB, Credited: storageGiB},
		{"tgt", "q"}:   {Full: 6 * storageGiB, Credited: 2 * storageGiB},
		{"other", "q"}: {Full: 5 * storageGiB, Credited: 5 * storageGiB},
	}, g.promised)
}

// A thick root pool also holds the config volume of 500 MiB: for the candidate, its reservation and the promises.
func TestStorageGateConfigVolume(t *testing.T) {
	root := func(bytes int64) map[string]PoolNeed { return map[string]PoolNeed{"p": {Bytes: bytes, Root: true}} }
	thick := shared("p", 11*storageGiB, 0)
	thick.Thick = true

	// 11 GiB free - 10 GiB margin = 1 GiB: a 524 MiB root disk needs exactly 1 GiB with its config volume.
	g := NewStorageGate([]PoolSpace{thick}, nil, nil, nil)
	require.Empty(t, g.Admit("tgt", root(524<<20)))
	require.Contains(t, g.Admit("tgt", root(524<<20+1)), "the VM needs 1.0GiB")

	// A data disk on the thick pool and a root disk on a thin pool get no config volume.
	require.Empty(t, g.Admit("tgt", bytesNeed(map[string]int64{"p": storageGiB})))
	thin := shared("p", 11*storageGiB, 0)
	require.Empty(t, NewStorageGate([]PoolSpace{thin}, nil, nil, nil).Admit("tgt", root(storageGiB)))

	// The reservation books the full need: after a 524 MiB root, nothing is left.
	g.Reserve("tgt", root(524<<20))
	require.Equal(t, storageGiB, g.reserved[storageKey{"tgt", "p"}])
	require.Contains(t, g.Admit("tgt", bytesNeed(map[string]int64{"p": 1})), "has 0B available")

	// A promise of "Creating new VM" on the thick root pool counts the config volume too.
	creating := StorageEntry{ID: 1, Target: "tgt", Status: api.MIGRATIONSTATUS_CREATING, Need: root(storageGiB)}
	big := shared("p", 100*storageGiB, 0)
	big.Thick = true
	require.Contains(t, NewStorageGate([]PoolSpace{big}, nil, nil, []StorageEntry{creating}).Admit("tgt", bytesNeed(map[string]int64{"p": 1000 * storageGiB})), "promised to unfinished migrations 1.5GiB")
}

func TestStorageGateReserve(t *testing.T) {
	g := NewStorageGate([]PoolSpace{shared("a", 100*storageGiB, 0), shared("b", 10*storageGiB, 0)}, nil, nil, nil)

	// Two VMs in one pass share the last space.
	require.Empty(t, g.Admit("tgt", bytesNeed(map[string]int64{"a": 50 * storageGiB})))
	g.Reserve("tgt", bytesNeed(map[string]int64{"a": 50 * storageGiB}))
	require.Contains(t, g.Admit("tgt", bytesNeed(map[string]int64{"a": 50 * storageGiB})), "has 40.0GiB available")

	// A VM that does not fit in one of its pools reserves nothing in the other: the caller reserves only after Admit.
	require.Contains(t, g.Admit("tgt", bytesNeed(map[string]int64{"a": 10 * storageGiB, "b": 1})), `storage pool "b"`)
	require.Empty(t, g.Admit("tgt", bytesNeed(map[string]int64{"a": 40 * storageGiB})))
}
