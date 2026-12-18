package migration

import (
	"math"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/shared/api"
)

// copyPlanT0 is the fixed clock of the planner tests.
var copyPlanT0 = time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)

// copyPlanInstance returns an instance with one supported disk per given capacity.
func copyPlanInstance(capacities ...int64) Instance {
	instance := Instance{}
	for _, capacity := range capacities {
		instance.Properties.Disks = append(instance.Properties.Disks, api.InstancePropertiesDisk{Capacity: capacity, Supported: true})
	}

	return instance
}

func TestFitCopyProfile(t *testing.T) {
	SetLightVMMaxDiskBytes(t, 1)
	const open = api.DISKLIBRARY_OPENVDDK
	const vmware = api.DISKLIBRARY_VMWARE
	const memoryNote = "NFC sessions per disk lowered from 4 to 3 to fit the 48 MiB host NFC memory limit"
	one := copyPlanInstance(2)
	two := copyPlanInstance(2, 2)
	three := copyPlanInstance(2, 2, 2)
	small := copyPlanInstance(1, 1)
	perf := api.VMwareProperties{NFCSessions: 4, NFCBufferSizeIn64KB: 32}

	tests := []struct {
		name     string
		library  api.DiskLibrary
		instance Instance
		props    api.VMwareProperties
		light    bool
		want     [3]int
		note     string
	}{
		{name: "empty OpenVDDK settings", library: open, instance: two, want: [3]int{4, 0, 0}},
		{name: "empty VMware settings", library: vmware, instance: two, want: [3]int{}},
		{name: "default lowered by DiskPolicy", library: open, instance: two, props: api.VMwareProperties{NFCBufferSizeIn64KB: 32}, want: [3]int{3, 32, 0}},
		{name: "light profile", library: open, instance: small, light: true, want: [3]int{1, 0, 0}},
		{name: "one disk", library: open, instance: one, props: perf, want: [3]int{4, 32, 0}},
		{name: "two disks", library: open, instance: two, props: perf, want: [3]int{3, 32, 0}, note: memoryNote},
		{name: "three disks", library: open, instance: three, props: perf, want: [3]int{3, 32, 0}, note: memoryNote},
		{name: "explicit sessions on a small VM", library: open, instance: small, props: perf, want: [3]int{3, 32, 0}, note: memoryNote},
		{name: "both boundaries", library: open, instance: two, props: api.VMwareProperties{NFCSessions: 3, NFCBufferSizeIn64KB: 32, HostSessionLimit: 6}, want: [3]int{3, 32, 0}},
		{name: "stored limit below the width", library: open, instance: two, props: api.VMwareProperties{NFCSessions: 4, NFCBufferSizeIn64KB: 32, HostSessionLimit: 1}, want: [3]int{4, 32, 0}},
		{name: "disabled memory budget", library: open, instance: two, props: api.VMwareProperties{NFCSessions: 4, NFCBufferSizeIn64KB: 32, HostNFCMemoryLimitMiB: -1}, want: [3]int{4, 32, 0}},
		{name: "disabled session limit", library: open, instance: two, props: api.VMwareProperties{NFCSessions: 16, HostSessionLimit: -1}, want: [3]int{16, 0, 0}},
		{name: "both disabled", library: open, instance: two, props: api.VMwareProperties{NFCSessions: 16, NFCBufferSizeIn64KB: 32, HostSessionLimit: -1, HostNFCMemoryLimitMiB: -1}, want: [3]int{16, 32, 0}},
		{
			name: "session limit only", library: open, instance: two,
			props: api.VMwareProperties{NFCSessions: 4, HostSessionLimit: 5, HostNFCMemoryLimitMiB: -1},
			want:  [3]int{2, 0, 0},
			note:  "NFC sessions per disk lowered from 4 to 2 to fit the host session limit of 5",
		},
		{
			name: "lower the default count on the light profile", library: open, instance: small, light: true,
			props: api.VMwareProperties{NFCBufferSizeIn64KB: 32, HostNFCMemoryLimitMiB: 12},
			want:  [3]int{1, 32, 3},
			note:  "NFC buffers lowered from 2048 KiB x 4 to 2048 KiB x 3 to fit the 12 MiB host NFC memory limit",
		},
		{
			name: "buffer count only", library: open, instance: two,
			props: api.VMwareProperties{NFCSessions: 1, NFCBufferSizeIn64KB: 32, NFCBufferCount: 8, HostNFCMemoryLimitMiB: 24},
			want:  [3]int{1, 32, 6},
			note:  "NFC buffers lowered from 2048 KiB x 8 to 2048 KiB x 6 to fit the 24 MiB host NFC memory limit",
		},
		{
			name: "both limits", library: open, instance: two,
			props: api.VMwareProperties{NFCSessions: 4, NFCBufferSizeIn64KB: 32, NFCBufferCount: 8, HostSessionLimit: 6, HostNFCMemoryLimitMiB: 24},
			want:  [3]int{1, 32, 6},
			note:  "NFC sessions per disk lowered from 4 to 1 and NFC buffers lowered from 2048 KiB x 8 to 2048 KiB x 6 to fit the host session limit of 6 and the 24 MiB host NFC memory limit",
		},
		{
			name: "VMware query sessions and raw size", library: vmware, instance: two,
			props: api.VMwareProperties{NFCBufferCount: 8, HostNFCMemoryLimitMiB: 1},
			want:  [3]int{0, 0, 4},
			note:  "NFC buffers lowered from 64 KiB x 8 to 64 KiB x 4 to fit the 1 MiB host NFC memory limit",
		},
		{
			name: "VMware count then size", library: vmware, instance: two,
			props: api.VMwareProperties{NFCBufferSizeIn64KB: 32, HostNFCMemoryLimitMiB: 7},
			want:  [3]int{0, 28, 1},
			note:  "NFC buffers lowered from 2048 KiB x 4 to 1792 KiB x 1 to fit the 7 MiB host NFC memory limit",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			base, err := SelectCopyProfile(tc.props, tc.library)
			require.NoError(t, err)
			if tc.light {
				base.Class = CopyProfileClassLight
				base.Policy.NFCSessions = 1
			}

			got, err := SelectVMCopyProfile(tc.props, tc.library, tc.instance)
			require.NoError(t, err)
			require.Equal(t, base.Class, got.Class)
			want := base.Policy
			want.NFCSessions, want.NFCBufferSizeIn64KB, want.NFCBufferCount = tc.want[0], tc.want[1], tc.want[2]
			require.Equal(t, want, got.Policy)
			resolved, err := got.Policy.Resolve(tc.library)
			require.NoError(t, err)
			require.Equal(t, got.Policy, resolved)
			require.Equal(t, got, fitCopyProfile(tc.props, tc.library, tc.instance, got))

			if tc.note == "" {
				require.Equal(t, base, got)
				return
			}

			require.NotNil(t, got.fit)
			require.Equal(t, base.Policy, got.fit.original)
			require.Equal(t, got.Policy, got.fit.effective)
			require.Equal(t, CopyCostOf(tc.instance, base, tc.library), got.fit.before)
			require.Equal(t, CopyCostOf(tc.instance, got, tc.library), got.fit.after)
			require.Equal(t, tc.note, got.fit.note())
		})
	}
}

func copyPlanFinal(id int64, end time.Time, capacity int64) RankKey {
	return RankKey{Class: RankFinal, WindowEnd: end, Capacity: capacity, QueueID: id}
}

func copyPlanFirst(id int64, capacity int64) RankKey {
	return RankKey{Class: RankFirstCopy, Capacity: capacity, QueueID: id}
}

func copyPlanRepeat(id int64, lastSync time.Time) RankKey {
	return RankKey{Class: RankRepeatedPass, LastBackgroundSync: lastSync, QueueID: id}
}

// copyPlanWaiter returns a waiter whose entry follows from the queue ID of its rank.
func copyPlanWaiter(rank RankKey, seenAt time.Time, need map[Bucket]int) Waiter {
	return Waiter{Entry: uuid.UUID{byte(rank.QueueID)}, Rank: rank, Need: need, SeenAt: seenAt}
}

func TestSelectCopyProfile(t *testing.T) {
	cases := []struct {
		name     string
		props    api.VMwareProperties
		library  api.DiskLibrary
		sessions int
	}{
		{name: "OpenVDDK with four sessions", props: api.VMwareProperties{NFCSessions: 4}, library: api.DISKLIBRARY_OPENVDDK, sessions: 4},
		{name: "OpenVDDK with eight sessions over NBD", props: api.VMwareProperties{NFCSessions: 8, Transports: []string{"nbd"}}, library: api.DISKLIBRARY_OPENVDDK, sessions: 8},
		{name: "VMware library", props: api.VMwareProperties{NFCBufferCount: 8}, library: api.DISKLIBRARY_VMWARE, sessions: 1},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			policy, err := tc.props.DiskPolicy(tc.library)
			require.NoError(t, err)

			profile, err := SelectCopyProfile(tc.props, tc.library)
			require.NoError(t, err)
			require.Equal(t, CopyProfile{Class: CopyProfileClassSource, Policy: policy}, profile)
			require.Equal(t, "source", profile.Class)
			require.Equal(t, tc.sessions, profile.Policy.SessionsPerDisk())
		})
	}

	invalid := []struct {
		name    string
		props   api.VMwareProperties
		library api.DiskLibrary
	}{
		{name: "too many sessions", props: api.VMwareProperties{NFCSessions: 17}, library: api.DISKLIBRARY_OPENVDDK},
		{name: "sessions with the VMware library", props: api.VMwareProperties{NFCSessions: 4}, library: api.DISKLIBRARY_VMWARE},
		{name: "unknown library", props: api.VMwareProperties{}, library: api.DiskLibrary("other")},
	}

	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			_, wantErr := tc.props.DiskPolicy(tc.library)
			require.Error(t, wantErr)

			profile, err := SelectCopyProfile(tc.props, tc.library)
			require.EqualError(t, err, wantErr.Error())
			require.Equal(t, CopyProfile{}, profile)
		})
	}
}

func TestCopyCostOf(t *testing.T) {
	// The index is the number of disks, the value the disks that a worker copies at the same time.
	for disks, parallel := range []int{0, 1, 2, 2, 2} {
		instance := copyPlanInstance(make([]int64, disks)...)
		for _, sessions := range []int{1, 4, 16} {
			profile, err := SelectCopyProfile(api.VMwareProperties{NFCSessions: sessions}, api.DISKLIBRARY_OPENVDDK)
			require.NoError(t, err)

			// OpenVDDK answers the allocation queries on the data sessions: the memory is the data sessions only, at the
			// buffer product of the host default (64 KiB x 4).
			cost := CopyCostOf(instance, profile, api.DISKLIBRARY_OPENVDDK)
			require.Equal(t, hostSessionCost(instance, sessions), cost.Sessions, "disks %d, sessions %d", disks, sessions)
			require.Equal(t, sessions*parallel, cost.Sessions, "disks %d, sessions %d", disks, sessions)
			require.Equal(t, int64(sessions*parallel)*(256<<10), cost.MemoryBytes, "disks %d, sessions %d", disks, sessions)
		}

		// The VMware library holds one session per disk and opens one more session per disk for its allocation queries.
		profile, err := SelectCopyProfile(api.VMwareProperties{NFCBufferSizeIn64KB: 32, NFCBufferCount: 2}, api.DISKLIBRARY_VMWARE)
		require.NoError(t, err)
		require.Equal(t, CopyCost{Sessions: parallel, MemoryBytes: int64(2*parallel) * (4 << 20)}, CopyCostOf(instance, profile, api.DISKLIBRARY_VMWARE), "disks %d", disks)
	}

	// The query sessions count the parallel disks, not the data sessions: a copy of two disks with 4 sessions each holds 8
	// data sessions and 2 query sessions with the VMware library. The profile is synthetic: the VMware library refuses
	// nfc_sessions, but the formula must not depend on that.
	instance := copyPlanInstance(1, 1)
	profile := CopyProfile{Class: CopyProfileClassSource, Policy: api.VMwareDiskPolicy{Transports: []string{"nbdssl"}, NFCSessions: 4}}
	require.Equal(t, CopyCost{Sessions: 8, MemoryBytes: 10 * (256 << 10)}, CopyCostOf(instance, profile, api.DISKLIBRARY_VMWARE))
	require.Equal(t, CopyCost{Sessions: 8, MemoryBytes: 8 * (256 << 10)}, CopyCostOf(instance, profile, api.DISKLIBRARY_OPENVDDK))
}

func TestMemoryKiB(t *testing.T) {
	require.Equal(t, 0, MemoryKiB(-1))
	require.Equal(t, 0, MemoryKiB(0))
	require.Equal(t, 1, MemoryKiB(1))
	require.Equal(t, 1, MemoryKiB(1024))
	require.Equal(t, 2, MemoryKiB(1025))
	require.Equal(t, 4096, MemoryKiB(4<<20))
	require.Equal(t, 4096<<10, MemoryKiB(4096<<20))
	require.Equal(t, int(math.MaxInt64/1024+1), MemoryKiB(math.MaxInt64))

	// The free memory is rounded down, and never negative.
	require.Equal(t, 0, FreeMemoryKiB(48<<20, 48<<20))
	require.Equal(t, 0, FreeMemoryKiB(48<<20, 49<<20))
	require.Equal(t, 0, FreeMemoryKiB(1024, 1))
	require.Equal(t, 1, FreeMemoryKiB(2048, 1))
	require.Equal(t, 48<<10, FreeMemoryKiB(48<<20, 0))
}

func TestHostNeed(t *testing.T) {
	cost := CopyCost{Sessions: 8, MemoryBytes: 2<<20 + 1}
	sessions := HostSessionsBucket("src", "h1")
	memory := HostMemoryBucket("src", "h1")

	require.Equal(t, map[Bucket]int{sessions: 8, memory: 2049}, HostNeed(api.VMwareProperties{}, "src", "h1", cost))
	require.Equal(t, map[Bucket]int{memory: 2049}, HostNeed(api.VMwareProperties{HostSessionLimit: -1}, "src", "h1", cost))
	require.Equal(t, map[Bucket]int{sessions: 8}, HostNeed(api.VMwareProperties{HostNFCMemoryLimitMiB: -1}, "src", "h1", cost))
	require.Empty(t, HostNeed(api.VMwareProperties{HostSessionLimit: -1, HostNFCMemoryLimitMiB: -1}, "src", "h1", cost))

	// A copy of no disk keeps its zero needs, which the waiter table skips.
	require.Equal(t, map[Bucket]int{sessions: 0, memory: 0}, HostNeed(api.VMwareProperties{}, "src", "h1", CopyCost{}))
}

func TestWaiterHostValidity(t *testing.T) {
	bucket := HostSessionsBucket("src", "h1")
	table := NewWaiterTable()
	table.Upsert(Waiter{Entry: uuid.UUID{1}, Rank: RankKey{Class: RankFinal}, Need: map[Bucket]int{bucket: 2}, SeenAt: copyPlanT0, HostValidUntil: copyPlanT0.Add(10 * time.Second)})
	candidate := Waiter{Entry: uuid.UUID{2}, Rank: RankKey{Class: RankRepeatedPass}, Need: map[Bucket]int{bucket: 1}}
	free := map[Bucket]int{bucket: 1}

	// While the host read of the final import is valid, it keeps the last session.
	at := copyPlanT0.Add(10 * time.Second)
	candidate.SeenAt = at
	require.False(t, table.Admit(candidate, free, at).Admitted)
	table.Expire(at)
	require.Equal(t, 1, table.Len())

	// After it, the waiter no longer counts, also before WaiterMaxAge, and Expire drops it.
	at = copyPlanT0.Add(11 * time.Second)
	candidate.SeenAt = at
	require.True(t, table.Admit(candidate, free, at).Admitted)
	table.Expire(at)
	require.Zero(t, table.Len())
}

func TestRankClassOf(t *testing.T) {
	require.Equal(t, RankFinal, RankClassOf(api.WORKERCOMMAND_FINALIZE_IMPORT, QueueEntry{BackgroundPasses: 3}))
	require.Equal(t, RankFinal, RankClassOf(api.WORKERCOMMAND_FINALIZE_IMPORT, QueueEntry{}))
	require.Equal(t, RankFirstCopy, RankClassOf(api.WORKERCOMMAND_IMPORT_DISKS, QueueEntry{}))
	require.Equal(t, RankRepeatedPass, RankClassOf(api.WORKERCOMMAND_IMPORT_DISKS, QueueEntry{BackgroundPasses: 1}))
}

func TestWaiterTableClearAndCreationHolds(t *testing.T) {
	table := NewWaiterTable()
	bucket := HostSessionsBucket("src", "host-1")
	table.Upsert(Waiter{Entry: uuid.UUID{1}, Need: map[Bucket]int{bucket: 2}, SeenAt: copyPlanT0})
	table.FinishCreationPass([]Waiter{{Entry: uuid.UUID{2}, Need: map[Bucket]int{bucket: 4}}})

	holds := table.CreationHolds()
	require.Len(t, holds, 1)
	require.Equal(t, uuid.UUID{2}, holds[0].Entry)
	require.True(t, holds[0].CreationHold)

	// The copy is independent of the table.
	holds[0].Need[bucket] = 99
	require.Equal(t, 4, table.CreationHolds()[0].Need[bucket])

	table.Clear()
	require.Zero(t, table.Len())
	require.Empty(t, table.CreationHolds())
}

// TestLightProfileShipsDisabled pins the shipped size limit of the light profile: 0, so that every VM uses the source
// policy until the lab sets the limit (#248 item 6).
func TestLightProfileShipsDisabled(t *testing.T) {
	require.Zero(t, lightVMMaxDiskBytes)
}

func TestSelectVMCopyProfile(t *testing.T) {
	const gib = int64(1) << 30

	unsupported := copyPlanInstance(10 * gib)
	unsupported.Properties.Disks = append(unsupported.Properties.Disks, api.InstancePropertiesDisk{Capacity: 500 * gib, Supported: false})

	// The source profile of an OpenVDDK source without nfc_sessions at the default limits: the default, at most 8 sessions
	// per disk (16 sessions for two disks).
	def := min(api.DefaultOpenVDDKNFCSessions, 8)

	tests := []struct {
		name      string
		threshold int64
		props     api.VMwareProperties
		library   api.DiskLibrary
		instance  Instance
		class     string
		sessions  int
	}{
		// Disabled: every VM keeps the source profile.
		{name: "threshold 0, small VM", threshold: 0, library: api.DISKLIBRARY_OPENVDDK, instance: copyPlanInstance(10*gib, 10*gib), class: CopyProfileClassSource, sessions: def},
		{name: "threshold 0, VMware library", threshold: 0, library: api.DISKLIBRARY_VMWARE, instance: copyPlanInstance(10 * gib), class: CopyProfileClassSource, sessions: 1},

		// The largest supported disk decides, not the sum.
		{name: "two disks below the limit, sum above", threshold: 100 * gib, library: api.DISKLIBRARY_OPENVDDK, instance: copyPlanInstance(60*gib, 60*gib), class: CopyProfileClassLight, sessions: 1},
		{name: "largest disk at the limit", threshold: 100 * gib, library: api.DISKLIBRARY_OPENVDDK, instance: copyPlanInstance(10*gib, 100*gib), class: CopyProfileClassLight, sessions: 1},
		{name: "largest disk one byte above the limit", threshold: 100 * gib, library: api.DISKLIBRARY_OPENVDDK, instance: copyPlanInstance(10*gib, 100*gib+1), class: CopyProfileClassSource, sessions: def},
		{name: "an unsupported big disk does not count", threshold: 100 * gib, library: api.DISKLIBRARY_OPENVDDK, instance: unsupported, class: CopyProfileClassLight, sessions: 1},
		{name: "no disk", threshold: 100 * gib, library: api.DISKLIBRARY_OPENVDDK, instance: copyPlanInstance(), class: CopyProfileClassSource, sessions: def},
		{name: "only disks without capacity", threshold: 100 * gib, library: api.DISKLIBRARY_OPENVDDK, instance: copyPlanInstance(0, 0), class: CopyProfileClassSource, sessions: def},

		// The operator setting and the VMware library are never changed.
		{name: "explicit nfc_sessions", threshold: 100 * gib, props: api.VMwareProperties{NFCSessions: 4}, library: api.DISKLIBRARY_OPENVDDK, instance: copyPlanInstance(10 * gib), class: CopyProfileClassSource, sessions: 4},
		{name: "explicit nfc_sessions 1", threshold: 100 * gib, props: api.VMwareProperties{NFCSessions: 1}, library: api.DISKLIBRARY_OPENVDDK, instance: copyPlanInstance(10 * gib), class: CopyProfileClassSource, sessions: 1},
		{name: "VMware library", threshold: 100 * gib, library: api.DISKLIBRARY_VMWARE, instance: copyPlanInstance(10 * gib), class: CopyProfileClassSource, sessions: 1},

		// With a host session limit of 2, the fitted default is 1 and the class still says light.
		{name: "fitted default of 1 on a small VM", threshold: 100 * gib, props: api.VMwareProperties{HostSessionLimit: 2}, library: api.DISKLIBRARY_OPENVDDK, instance: copyPlanInstance(10 * gib), class: CopyProfileClassLight, sessions: 1},
		{name: "fitted default of at most 2 on a big VM", threshold: 100 * gib, props: api.VMwareProperties{HostSessionLimit: 4}, library: api.DISKLIBRARY_OPENVDDK, instance: copyPlanInstance(200 * gib), class: CopyProfileClassSource, sessions: min(api.DefaultOpenVDDKNFCSessions, 2)},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			SetLightVMMaxDiskBytes(t, tc.threshold)

			profile, err := SelectVMCopyProfile(tc.props, tc.library, tc.instance)
			require.NoError(t, err)
			require.Equal(t, tc.class, profile.Class)
			require.Equal(t, tc.sessions, profile.Policy.SessionsPerDisk())

			// Only the sessions differ from the source profile.
			source, err := SelectCopyProfile(tc.props, tc.library)
			require.NoError(t, err)
			source.Policy.NFCSessions = profile.Policy.NFCSessions
			require.Equal(t, source.Policy, profile.Policy)
			require.NoError(t, validateCopyProfile(profile))
		})
	}

	// An invalid policy returns the error of SelectCopyProfile.
	SetLightVMMaxDiskBytes(t, 100*gib)
	_, wantErr := SelectCopyProfile(api.VMwareProperties{NFCSessions: 17}, api.DISKLIBRARY_OPENVDDK)
	_, err := SelectVMCopyProfile(api.VMwareProperties{NFCSessions: 17}, api.DISKLIBRARY_OPENVDDK, copyPlanInstance(10*gib))
	require.EqualError(t, err, wantErr.Error())
}

func TestMaxPolicySessionsPerDiskIsTheSourceMaximum(t *testing.T) {
	policy, err := api.VMwareProperties{NFCSessions: MaxPolicySessionsPerDisk}.DiskPolicy(api.DISKLIBRARY_OPENVDDK)
	require.NoError(t, err)
	require.Equal(t, MaxPolicySessionsPerDisk, policy.SessionsPerDisk())

	_, err = api.VMwareProperties{NFCSessions: MaxPolicySessionsPerDisk + 1}.DiskPolicy(api.DISKLIBRARY_OPENVDDK)
	require.ErrorContains(t, err, "nfc_sessions must be 0 or between 1 and 16")
}

func TestUnmarkedWorkerSessions(t *testing.T) {
	cases := []struct {
		name    string
		library api.DiskLibrary
		disks   int
		limit   int
		limited bool
		want    int
	}{
		{name: "OpenVDDK, one disk, limit 4", library: api.DISKLIBRARY_OPENVDDK, disks: 1, limit: 4, limited: true, want: 4},
		{name: "OpenVDDK, one disk, limit 15", library: api.DISKLIBRARY_OPENVDDK, disks: 1, limit: 15, limited: true, want: 15},
		{name: "OpenVDDK, one disk, limit 16", library: api.DISKLIBRARY_OPENVDDK, disks: 1, limit: 16, limited: true, want: 16},
		{name: "OpenVDDK, one disk, limit 17", library: api.DISKLIBRARY_OPENVDDK, disks: 1, limit: 17, limited: true, want: 16},
		{name: "OpenVDDK, one disk, limit 32", library: api.DISKLIBRARY_OPENVDDK, disks: 1, limit: 32, limited: true, want: 16},
		{name: "OpenVDDK, one disk, no limit", library: api.DISKLIBRARY_OPENVDDK, disks: 1, want: 16},
		{name: "OpenVDDK, two disks, no limit", library: api.DISKLIBRARY_OPENVDDK, disks: 2, want: 32},
		{name: "OpenVDDK, three disks, limit 4", library: api.DISKLIBRARY_OPENVDDK, disks: 3, limit: 4, limited: true, want: 4},
		{name: "OpenVDDK, three disks, limit 16", library: api.DISKLIBRARY_OPENVDDK, disks: 3, limit: 16, limited: true, want: 16},
		{name: "OpenVDDK, three disks, limit 31", library: api.DISKLIBRARY_OPENVDDK, disks: 3, limit: 31, limited: true, want: 31},
		{name: "OpenVDDK, three disks, limit 32", library: api.DISKLIBRARY_OPENVDDK, disks: 3, limit: 32, limited: true, want: 32},
		{name: "OpenVDDK, three disks, limit 33", library: api.DISKLIBRARY_OPENVDDK, disks: 3, limit: 33, limited: true, want: 32},
		{name: "OpenVDDK, three disks, no limit", library: api.DISKLIBRARY_OPENVDDK, disks: 3, want: 32},
		{name: "OpenVDDK, three disks, a limit value that is not active", library: api.DISKLIBRARY_OPENVDDK, disks: 3, limit: 4, want: 32},
		{name: "OpenVDDK, no disk", library: api.DISKLIBRARY_OPENVDDK, limit: 4, limited: true, want: 0},
		{name: "an unknown library is charged the worst case, limit 4", library: api.DiskLibrary("other"), disks: 1, limit: 4, limited: true, want: 4},
		{name: "an unknown library is charged the worst case, no limit", library: api.DiskLibrary("other"), disks: 2, want: 32},
		{name: "VMware, one disk, limit 4", library: api.DISKLIBRARY_VMWARE, disks: 1, limit: 4, limited: true, want: 1},
		{name: "VMware, three disks, limit 16", library: api.DISKLIBRARY_VMWARE, disks: 3, limit: 16, limited: true, want: 2},
		{name: "VMware, three disks, limit 1", library: api.DISKLIBRARY_VMWARE, disks: 3, limit: 1, limited: true, want: 2},
		{name: "VMware, three disks, no limit", library: api.DISKLIBRARY_VMWARE, disks: 3, want: 2},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			instance := copyPlanInstance(make([]int64, tc.disks)...)
			require.Equal(t, tc.want, UnmarkedWorkerSessions(instance, tc.library, tc.limit, tc.limited))
		})
	}
}

func TestCopyProfileStoredForm(t *testing.T) {
	cases := []struct {
		name    string
		props   api.VMwareProperties
		library api.DiskLibrary
		stored  string
	}{
		{
			name:    "OpenVDDK with four sessions",
			props:   api.VMwareProperties{NFCSessions: 4},
			library: api.DISKLIBRARY_OPENVDDK,
			stored:  `{"version":1,"class":"source","policy":{"transports":["nbdssl"],"nfc_sessions":4,"nfc_requests_in_flight":0,"nfc_buffer_size_64kb":0,"nfc_buffer_count":0,"nfc_read_ahead_kb":0,"nfc_read_ahead_depth":0}}`,
		},
		{
			name:    "OpenVDDK with every field set",
			props:   api.VMwareProperties{Transports: []string{"nbdssl", "nbd"}, NFCSessions: 16, NFCRequestsInFlight: 32, NFCBufferSizeIn64KB: 2, NFCBufferCount: 8, NFCReadAheadKB: -1, NFCReadAheadDepth: 3},
			library: api.DISKLIBRARY_OPENVDDK,
			stored:  `{"version":1,"class":"source","policy":{"transports":["nbdssl","nbd"],"nfc_sessions":16,"nfc_requests_in_flight":32,"nfc_buffer_size_64kb":2,"nfc_buffer_count":8,"nfc_read_ahead_kb":-1,"nfc_read_ahead_depth":3}}`,
		},
		{
			name:    "VMware library",
			props:   api.VMwareProperties{Transports: []string{"nbd"}, NFCBufferCount: 5},
			library: api.DISKLIBRARY_VMWARE,
			stored:  `{"version":1,"class":"source","policy":{"transports":["nbd"],"nfc_sessions":0,"nfc_requests_in_flight":0,"nfc_buffer_size_64kb":0,"nfc_buffer_count":5,"nfc_read_ahead_kb":0,"nfc_read_ahead_depth":0}}`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			profile, err := SelectCopyProfile(tc.props, tc.library)
			require.NoError(t, err)

			stored, err := EncodeCopyProfile(profile)
			require.NoError(t, err)
			require.JSONEq(t, tc.stored, stored)

			decoded, ok, err := DecodeCopyProfile(stored)
			require.NoError(t, err)
			require.True(t, ok)
			require.Equal(t, profile, decoded)

			decoded, ok, err = DecodeCopyProfile(tc.stored)
			require.NoError(t, err)
			require.True(t, ok)
			require.Equal(t, profile, decoded)
		})
	}
}

func TestDecodeCopyProfileLegacy(t *testing.T) {
	profile, ok, err := DecodeCopyProfile("")
	require.NoError(t, err)
	require.False(t, ok)
	require.Equal(t, CopyProfile{}, profile)
}

func TestDecodeCopyProfileRefuses(t *testing.T) {
	cases := []struct {
		name   string
		stored string
		errMsg string
	}{
		{name: "a blank string", stored: " ", errMsg: "Invalid stored copy profile"},
		{name: "cut JSON", stored: `{"version":1,"class":"source"`, errMsg: "Invalid stored copy profile"},
		{name: "not JSON", stored: `source`, errMsg: "Invalid stored copy profile"},
		{name: "a JSON list", stored: `[1]`, errMsg: "Invalid stored copy profile"},
		{name: "a wrong field type", stored: `{"version":1,"class":"source","policy":{"transports":["nbd"],"nfc_sessions":"4"}}`, errMsg: "Invalid stored copy profile"},
		{name: "data after the document", stored: `{"version":1,"class":"source","policy":{"transports":["nbd"]}} {}`, errMsg: "Invalid stored copy profile"},
		{name: "an unknown field", stored: `{"version":1,"class":"source","policy":{"transports":["nbd"]},"extra":1}`, errMsg: `unknown field "extra"`},
		{name: "version 2", stored: `{"version":2,"class":"source","policy":{"transports":["nbd"]}}`, errMsg: "Unsupported stored copy profile version 2"},
		{name: "version 2 with a new field", stored: `{"version":2,"class":"source","policy":{"transports":["nbd"]},"extra":1}`, errMsg: "Unsupported stored copy profile version 2"},
		{name: "version 0", stored: `{"version":0,"class":"source","policy":{"transports":["nbd"]}}`, errMsg: "Unsupported stored copy profile version 0"},
		{name: "no version", stored: `{"class":"source","policy":{"transports":["nbd"]}}`, errMsg: "Unsupported stored copy profile version 0"},
		{name: "JSON null", stored: `null`, errMsg: "Unsupported stored copy profile version 0"},
		{name: "an unknown class", stored: `{"version":1,"class":"measured","policy":{"transports":["nbd"]}}`, errMsg: `Unknown copy profile class "measured"`},
		{name: "no class", stored: `{"version":1,"policy":{"transports":["nbd"]}}`, errMsg: `Unknown copy profile class ""`},
		{name: "no policy", stored: `{"version":1,"class":"source"}`, errMsg: "Copy profile has no resolved disk policy"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			profile, ok, err := DecodeCopyProfile(tc.stored)
			require.ErrorContains(t, err, tc.errMsg)
			require.False(t, ok)
			require.Equal(t, CopyProfile{}, profile)
		})
	}

	// The control: the smallest valid document decodes.
	profile, ok, err := DecodeCopyProfile(`{"version":1,"class":"source","policy":{"transports":["nbd"]}}`)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, CopyProfile{Class: CopyProfileClassSource, Policy: api.VMwareDiskPolicy{Transports: []string{"nbd"}}}, profile)
}

func TestEncodeCopyProfileRefuses(t *testing.T) {
	policy := api.VMwareDiskPolicy{Transports: []string{"nbdssl"}}

	_, err := EncodeCopyProfile(CopyProfile{Class: "measured", Policy: policy})
	require.ErrorContains(t, err, `Unknown copy profile class "measured"`)

	_, err = EncodeCopyProfile(CopyProfile{Class: CopyProfileClassSource})
	require.ErrorContains(t, err, "Copy profile has no resolved disk policy")

	// An empty transport list that is not nil is refused too, in both directions.
	_, err = EncodeCopyProfile(CopyProfile{Class: CopyProfileClassSource, Policy: api.VMwareDiskPolicy{Transports: []string{}}})
	require.ErrorContains(t, err, "Copy profile has no resolved disk policy")

	_, ok, err := DecodeCopyProfile(`{"version":1,"class":"source","policy":{"transports":[]}}`)
	require.ErrorContains(t, err, "Copy profile has no resolved disk policy")
	require.False(t, ok)

	_, err = EncodeCopyProfile(CopyProfile{Class: CopyProfileClassSource, Policy: policy})
	require.NoError(t, err)
}

func TestSupportedCapacity(t *testing.T) {
	instance := Instance{}
	require.Zero(t, SupportedCapacity(instance))

	instance.Properties.Disks = []api.InstancePropertiesDisk{
		{Capacity: 10, Supported: true},
		{Capacity: 20},
		{Capacity: 30, Supported: true},
	}

	require.Equal(t, int64(40), SupportedCapacity(instance))

	instance.Properties.Disks = []api.InstancePropertiesDisk{
		{Capacity: 7},
		{Capacity: 5, Supported: true},
		{Capacity: -9, Supported: true},
	}

	require.Equal(t, int64(5), SupportedCapacity(instance))
	require.Equal(t, int64(300), SupportedCapacity(copyPlanInstance(100, 200)))

	// The sum stops at the largest int64, at both sides of the edge.
	require.Equal(t, int64(math.MaxInt64), SupportedCapacity(copyPlanInstance(math.MaxInt64-1, 1)))
	require.Equal(t, int64(math.MaxInt64), SupportedCapacity(copyPlanInstance(math.MaxInt64-1, 2)))
	require.Equal(t, int64(math.MaxInt64-1), SupportedCapacity(copyPlanInstance(math.MaxInt64-2, 1)))
}

func TestNewRankKey(t *testing.T) {
	cases := []struct {
		name   string
		class  RankClass
		entry  QueueEntry
		disks  []int64
		window Window
		want   RankKey
	}{
		{
			name:   "a final import with a window",
			class:  RankFinal,
			entry:  QueueEntry{ID: 7, LastBackgroundSync: copyPlanT0},
			disks:  []int64{100, 200},
			window: Window{End: copyPlanT0.Add(time.Hour)},
			want:   RankKey{Class: RankFinal, WindowEnd: copyPlanT0.Add(time.Hour), Capacity: 300, LastBackgroundSync: copyPlanT0, QueueID: 7},
		},
		{
			name:   "a first copy",
			class:  RankFirstCopy,
			entry:  QueueEntry{ID: 8},
			disks:  []int64{70, 30},
			window: Window{End: copyPlanT0.Add(2 * time.Hour)},
			want:   RankKey{Class: RankFirstCopy, WindowEnd: copyPlanT0.Add(2 * time.Hour), Capacity: 100, QueueID: 8},
		},
		{
			name:  "a repeated pass without a window",
			class: RankRepeatedPass,
			entry: QueueEntry{ID: 9, LastBackgroundSync: copyPlanT0.Add(time.Minute)},
			disks: []int64{50},
			want:  RankKey{Class: RankRepeatedPass, Capacity: 50, LastBackgroundSync: copyPlanT0.Add(time.Minute), QueueID: 9},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, NewRankKey(tc.class, tc.entry, copyPlanInstance(tc.disks...), tc.window))
		})
	}
}

func TestRankOrder(t *testing.T) {
	hour := copyPlanT0.Add(time.Hour)
	cases := []struct {
		name   string
		first  RankKey
		second RankKey
		reason RankReason
	}{
		{name: "a final import before a larger first copy", first: copyPlanFinal(5, time.Time{}, 10), second: copyPlanFirst(1, 900), reason: RankReasonFinalImport},
		{name: "a final import before a repeated pass that never synced", first: copyPlanFinal(5, hour, 10), second: copyPlanRepeat(1, time.Time{}), reason: RankReasonFinalImport},
		{name: "a first copy before a repeated pass that never synced", first: copyPlanFirst(5, 10), second: copyPlanRepeat(1, time.Time{}), reason: RankReasonFirstCopy},
		{name: "final: a deadline before no deadline", first: copyPlanFinal(5, hour, 10), second: copyPlanFinal(1, time.Time{}, 900), reason: RankReasonEarlierDeadline},
		{name: "final: a far deadline before no deadline", first: copyPlanFinal(5, copyPlanT0.Add(48*time.Hour), 10), second: copyPlanFinal(1, time.Time{}, 900), reason: RankReasonEarlierDeadline},
		{name: "final: the earlier deadline", first: copyPlanFinal(5, hour, 10), second: copyPlanFinal(1, copyPlanT0.Add(2*time.Hour), 900), reason: RankReasonEarlierDeadline},
		{name: "final: the earlier deadline by one nanosecond", first: copyPlanFinal(5, copyPlanT0.Add(3*time.Hour), 10), second: copyPlanFinal(1, copyPlanT0.Add(3*time.Hour+1), 900), reason: RankReasonEarlierDeadline},
		{name: "final: the same deadline in another zone, then the larger VM", first: copyPlanFinal(5, hour.In(time.FixedZone("east", 3600)), 20), second: copyPlanFinal(1, hour, 10), reason: RankReasonLargerVM},
		{name: "final: no deadline, then the larger VM", first: copyPlanFinal(5, time.Time{}, 901), second: copyPlanFinal(1, time.Time{}, 900), reason: RankReasonLargerVM},
		{name: "final: the lower queue ID", first: copyPlanFinal(1, hour, 20), second: copyPlanFinal(2, hour, 20), reason: RankReasonQueueOrder},
		{
			name:   "final: the last sync is not used",
			first:  RankKey{Class: RankFinal, WindowEnd: hour, Capacity: 20, LastBackgroundSync: copyPlanT0.Add(5 * time.Hour), QueueID: 3},
			second: RankKey{Class: RankFinal, WindowEnd: hour, Capacity: 20, QueueID: 4},
			reason: RankReasonQueueOrder,
		},
		{
			name:   "first copy: the larger VM, the window end is not used",
			first:  RankKey{Class: RankFirstCopy, Capacity: 200, QueueID: 5},
			second: RankKey{Class: RankFirstCopy, WindowEnd: hour, Capacity: 100, QueueID: 1},
			reason: RankReasonLargerVM,
		},
		{name: "first copy: the larger VM by one byte", first: copyPlanFirst(9, 1<<40), second: copyPlanFirst(2, 1<<40-1), reason: RankReasonLargerVM},
		{name: "first copy: the lower queue ID", first: copyPlanFirst(1, 100), second: copyPlanFirst(2, 100), reason: RankReasonQueueOrder},
		{
			name:   "first copy: the last sync is not used",
			first:  RankKey{Class: RankFirstCopy, Capacity: 100, LastBackgroundSync: copyPlanT0.Add(time.Hour), QueueID: 3},
			second: RankKey{Class: RankFirstCopy, Capacity: 100, QueueID: 4},
			reason: RankReasonQueueOrder,
		},
		{
			name:   "repeated pass: the older sync, the capacity is not used",
			first:  RankKey{Class: RankRepeatedPass, Capacity: 1, LastBackgroundSync: hour, QueueID: 5},
			second: RankKey{Class: RankRepeatedPass, Capacity: 900, LastBackgroundSync: copyPlanT0.Add(2 * time.Hour), QueueID: 1},
			reason: RankReasonOlderResync,
		},
		{name: "repeated pass: no sync is the oldest", first: copyPlanRepeat(5, time.Time{}), second: copyPlanRepeat(1, copyPlanT0.Add(-24*time.Hour)), reason: RankReasonOlderResync},
		{name: "repeated pass: no sync before a time before the zero time", first: copyPlanRepeat(5, time.Time{}), second: copyPlanRepeat(1, time.Time{}.Add(-time.Nanosecond)), reason: RankReasonOlderResync},
		{name: "repeated pass: the lower queue ID", first: copyPlanRepeat(3, hour), second: copyPlanRepeat(4, hour), reason: RankReasonQueueOrder},
		{
			name:   "repeated pass: the capacity and the window end are not used",
			first:  RankKey{Class: RankRepeatedPass, Capacity: 1, LastBackgroundSync: hour, QueueID: 3},
			second: RankKey{Class: RankRepeatedPass, WindowEnd: copyPlanT0, Capacity: 900, LastBackgroundSync: hour, QueueID: 4},
			reason: RankReasonQueueOrder,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.True(t, tc.first.Before(tc.second))
			require.False(t, tc.second.Before(tc.first))
			require.False(t, tc.first.Before(tc.first))
			require.False(t, tc.second.Before(tc.second))
			require.Equal(t, tc.reason, tc.first.DecidedBy(tc.second))
			require.Equal(t, tc.reason, tc.second.DecidedBy(tc.first))
			require.Equal(t, RankReasonNone, tc.first.DecidedBy(tc.first))
		})
	}
}

func TestRankOrderSorts(t *testing.T) {
	hour := copyPlanT0.Add(time.Hour)
	keys := []RankKey{
		copyPlanRepeat(10, copyPlanT0.Add(2*time.Hour)),
		copyPlanRepeat(9, hour),
		copyPlanRepeat(8, time.Time{}),
		copyPlanFirst(7, 100),
		copyPlanFirst(6, 300),
		copyPlanFirst(5, 300),
		copyPlanFinal(4, time.Time{}, 900),
		copyPlanFinal(3, copyPlanT0.Add(2*time.Hour), 50),
		copyPlanFinal(2, hour, 10),
		copyPlanFinal(1, hour, 20),
	}

	slices.SortFunc(keys, func(a RankKey, b RankKey) int {
		if a.Before(b) {
			return -1
		}

		if b.Before(a) {
			return 1
		}

		return 0
	})

	ids := make([]int64, 0, len(keys))
	for _, key := range keys {
		ids = append(ids, key.QueueID)
	}

	require.Equal(t, []int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, ids)
}

func TestWaiterTableUpsertAndRemove(t *testing.T) {
	bucket := SourceImportBucket("src")
	free := map[Bucket]int{bucket: 4}
	candidate := copyPlanWaiter(copyPlanRepeat(9, copyPlanT0), copyPlanT0, map[Bucket]int{bucket: 2})
	need := map[Bucket]int{bucket: 3}
	head := copyPlanWaiter(copyPlanFirst(1, 100), copyPlanT0, need)

	table := NewWaiterTable()
	require.Zero(t, table.Len())

	table.Upsert(head)
	require.Equal(t, 1, table.Len())
	require.False(t, table.Admit(candidate, free, copyPlanT0).Admitted)

	// The table keeps its own copy of the need.
	need[bucket] = 1
	require.False(t, table.Admit(candidate, free, copyPlanT0).Admitted)

	// A second waiter of the same entry replaces the first.
	head.Need = map[Bucket]int{bucket: 2}
	table.Upsert(head)
	require.Equal(t, 1, table.Len())
	require.True(t, table.Admit(candidate, free, copyPlanT0).Admitted)

	other := copyPlanWaiter(copyPlanFirst(2, 50), copyPlanT0, map[Bucket]int{bucket: 4})
	table.Upsert(other)
	require.Equal(t, 2, table.Len())

	// Only the removed entry leaves the table.
	table.Remove(head.Entry)
	require.Equal(t, 1, table.Len())
	require.Equal(t, other.Entry, table.Admit(candidate, free, copyPlanT0).Head)

	table.Remove(other.Entry)
	require.Zero(t, table.Len())
	require.True(t, table.Admit(candidate, free, copyPlanT0).Admitted)
}

func TestWaiterTableExpiry(t *testing.T) {
	bucket := HostSessionsBucket("src", "host-1")
	free := map[Bucket]int{bucket: 4}

	for _, seenAt := range []time.Time{copyPlanT0, copyPlanT0.Add(5 * time.Second)} {
		candidate := copyPlanWaiter(copyPlanRepeat(9, copyPlanT0), seenAt, map[Bucket]int{bucket: 2})
		head := copyPlanWaiter(copyPlanFirst(1, 100), seenAt, map[Bucket]int{bucket: 3})
		edge := seenAt.Add(30 * time.Second)

		// Admit does not count an expired waiter, also when nothing removed it.
		table := NewWaiterTable()
		table.Upsert(head)
		require.False(t, table.Admit(candidate, free, seenAt).Admitted)
		require.False(t, table.Admit(candidate, free, edge.Add(-1)).Admitted)
		require.True(t, table.Admit(candidate, free, edge).Admitted)
		require.True(t, table.Admit(candidate, free, edge.Add(1)).Admitted)
		require.Equal(t, 1, table.Len())

		table.Expire(edge.Add(-1))
		require.Equal(t, 1, table.Len())

		table.Expire(edge)
		require.Zero(t, table.Len())

		table.Upsert(head)
		table.Expire(edge.Add(1))
		require.Zero(t, table.Len())

		// A poll makes the waiter fresh again.
		head.SeenAt = edge
		table.Upsert(head)
		table.Expire(edge.Add(30*time.Second - 1))
		require.Equal(t, 1, table.Len())
		require.False(t, table.Admit(candidate, free, edge.Add(30*time.Second-1)).Admitted)
	}
}

func TestWaiterTableCreationHoldLife(t *testing.T) {
	bucket := HostSessionsBucket("src", "host-1")
	hold := copyPlanWaiter(copyPlanFirst(1, 100), time.Time{}, map[Bucket]int{bucket: 2})
	dispatch := copyPlanWaiter(copyPlanFirst(2, 50), copyPlanT0, map[Bucket]int{bucket: 2})

	table := NewWaiterTable()
	table.Upsert(dispatch)
	require.Equal(t, int64(1), table.FinishCreationPass([]Waiter{hold}))
	require.Equal(t, 2, table.Len())

	// Time does not expire a hold, and a creation pass does not drop a dispatch waiter.
	table.Expire(copyPlanT0.Add(29 * time.Second))
	require.Equal(t, 2, table.Len())

	table.Expire(copyPlanT0.Add(time.Hour))
	require.Equal(t, 1, table.Len())

	table.Upsert(dispatch)

	// One pass without a refresh keeps the hold, the second drops it.
	require.Equal(t, int64(2), table.FinishCreationPass(nil))
	require.Equal(t, 2, table.Len())
	require.Equal(t, int64(3), table.FinishCreationPass(nil))
	require.Equal(t, 1, table.Len())

	// A refresh starts the count again.
	require.Equal(t, int64(4), table.FinishCreationPass([]Waiter{hold}))
	require.Equal(t, int64(5), table.FinishCreationPass(nil))
	require.Equal(t, int64(6), table.FinishCreationPass([]Waiter{hold}))
	require.Equal(t, int64(7), table.FinishCreationPass(nil))
	require.Equal(t, 2, table.Len())
	require.Equal(t, int64(8), table.FinishCreationPass(nil))
	require.Equal(t, 1, table.Len())

	// A created VM removes its hold at once.
	table.FinishCreationPass([]Waiter{hold})
	require.Equal(t, 2, table.Len())

	table.Remove(hold.Entry)
	require.Equal(t, 1, table.Len())
}

func TestWaiterTableKeepsTheBestCreationHold(t *testing.T) {
	source := SourceImportBucket("src")
	host := HostSessionsBucket("src", "host-1")

	// A is the best in the source bucket; B needs the source and the host bucket and is the best only in the host
	// bucket; C is the best in no bucket.
	a := copyPlanWaiter(copyPlanFirst(1, 900), time.Time{}, map[Bucket]int{source: 1})
	b := copyPlanWaiter(copyPlanFirst(2, 500), time.Time{}, map[Bucket]int{source: 1, host: 2})
	c := copyPlanWaiter(copyPlanFirst(3, 100), time.Time{}, map[Bucket]int{source: 1, host: 1})
	// The dispatch waiter is a final import: it ranks before every hold, but it never competes for the best hold.
	dispatch := copyPlanWaiter(copyPlanFinal(4, copyPlanT0, 10), copyPlanT0, map[Bucket]int{source: 1, host: 1})

	for _, holds := range [][]Waiter{{a, b, c}, {c, b, a}} {
		table := NewWaiterTable()
		table.Upsert(dispatch)
		table.FinishCreationPass(holds)

		require.Equal(t, 3, table.Len())
		require.Equal(t, map[Bucket]int{source: 1}, table.waiters[a.Entry].Need)
		require.Equal(t, map[Bucket]int{host: 2}, table.waiters[b.Entry].Need)
		_, found := table.waiters[c.Entry]
		require.False(t, found)

		// A dispatch waiter keeps its need in every bucket.
		require.Equal(t, map[Bucket]int{source: 1, host: 1}, table.waiters[dispatch.Entry].Need)

		// When the best hold of a bucket is created, the next pass makes the next one the best.
		table.Remove(a.Entry)
		table.FinishCreationPass([]Waiter{b, c})
		require.Equal(t, map[Bucket]int{source: 1, host: 2}, table.waiters[b.Entry].Need)
		_, found = table.waiters[c.Entry]
		require.False(t, found)
	}
}

func TestWaiterTableBestHoldIgnoresZeroNeed(t *testing.T) {
	source := SourceImportBucket("src")
	host := HostSessionsBucket("src", "host-1")

	// A ranks first but needs nothing in the host bucket, so B is the best hold there.
	a := copyPlanWaiter(copyPlanFirst(1, 900), time.Time{}, map[Bucket]int{source: 1, host: 0})
	b := copyPlanWaiter(copyPlanFirst(2, 500), time.Time{}, map[Bucket]int{host: 2})

	table := NewWaiterTable()
	table.FinishCreationPass([]Waiter{a, b})
	require.Equal(t, map[Bucket]int{source: 1}, table.waiters[a.Entry].Need)
	require.Equal(t, map[Bucket]int{host: 2}, table.waiters[b.Entry].Need)
}

func TestBucketConstructors(t *testing.T) {
	// Two names per kind: every constructor keeps its argument and its kind.
	for _, name := range []string{"one", "two"} {
		require.Equal(t, Bucket{Kind: BucketSourceImports, Scope: name}, SourceImportBucket(name))
		require.Equal(t, Bucket{Kind: BucketTargetImports, Scope: name}, TargetImportBucket(name))
		require.Equal(t, Bucket{Kind: BucketBatchBackground, Scope: name}, BatchBackgroundBucket(name))
		require.Equal(t, Bucket{Kind: BucketHostSessions, Scope: name, Host: "host-" + name}, HostSessionsBucket(name, "host-"+name))
	}

	// One name in the four kinds gives four buckets.
	buckets := map[Bucket]bool{}
	for _, bucket := range []Bucket{SourceImportBucket("x"), TargetImportBucket("x"), BatchBackgroundBucket("x"), HostSessionsBucket("x", "")} {
		buckets[bucket] = true
	}

	require.Len(t, buckets, 4)

	// A reservation on one target, batch or source does not hold another one of the same kind.
	for _, kind := range []func(string) Bucket{SourceImportBucket, TargetImportBucket, BatchBackgroundBucket} {
		held := kind("one")
		other := kind("two")
		table := NewWaiterTable()
		table.Upsert(copyPlanWaiter(copyPlanFinal(1, copyPlanT0, 10), copyPlanT0, map[Bucket]int{held: 1}))

		candidate := copyPlanWaiter(copyPlanRepeat(9, copyPlanT0), copyPlanT0, map[Bucket]int{other: 1})
		require.Equal(t, Admission{Admitted: true}, table.Admit(candidate, map[Bucket]int{held: 1, other: 1}, copyPlanT0))

		candidate.Need = map[Bucket]int{held: 1}
		require.False(t, table.Admit(candidate, map[Bucket]int{held: 1, other: 1}, copyPlanT0).Admitted)
	}
}

func TestAdmitReportsTheFirstBucketInOrder(t *testing.T) {
	// The bucket order is by kind, then scope and host: batch, host, source, target.
	source := SourceImportBucket("src")
	target := TargetImportBucket("tgt")

	for range 20 {
		// Two shortages: the source bucket is reported.
		table := NewWaiterTable()
		candidate := copyPlanWaiter(copyPlanRepeat(9, copyPlanT0), copyPlanT0, map[Bucket]int{target: 1, source: 1})
		require.Equal(t, Admission{Bucket: source, Need: 1}, table.Admit(candidate, map[Bucket]int{}, copyPlanT0))

		// Two reservations: the source bucket is reported.
		table.Upsert(copyPlanWaiter(copyPlanFinal(1, copyPlanT0, 10), copyPlanT0, map[Bucket]int{target: 1, source: 1}))
		got := table.Admit(candidate, map[Bucket]int{target: 1, source: 1}, copyPlanT0)
		require.Equal(t, source, got.Bucket)
		require.Equal(t, uuid.UUID{1}, got.Head)
	}
}

func TestAdmitWithoutWaiters(t *testing.T) {
	buckets := []Bucket{SourceImportBucket("src"), TargetImportBucket("tgt"), BatchBackgroundBucket("b1"), HostSessionsBucket("src", "host-1")}
	table := NewWaiterTable()

	// Each bucket alone, at both sides of its free capacity.
	for _, bucket := range buckets {
		for _, free := range []int{2, 5} {
			candidate := copyPlanWaiter(copyPlanRepeat(9, copyPlanT0), copyPlanT0, map[Bucket]int{bucket: free})
			require.Equal(t, Admission{Admitted: true}, table.Admit(candidate, map[Bucket]int{bucket: free}, copyPlanT0))

			candidate.Need[bucket] = free + 1
			require.Equal(t, Admission{Bucket: bucket, Need: free + 1, Free: free}, table.Admit(candidate, map[Bucket]int{bucket: free}, copyPlanT0))
		}
	}

	// All buckets together: each one refuses on its own.
	need := map[Bucket]int{buckets[0]: 1, buckets[1]: 2, buckets[2]: 3, buckets[3]: 4}
	candidate := copyPlanWaiter(copyPlanFinal(9, copyPlanT0, 10), copyPlanT0, need)
	require.Equal(t, Admission{Admitted: true}, table.Admit(candidate, need, copyPlanT0))

	for _, bucket := range buckets {
		free := map[Bucket]int{buckets[0]: 1, buckets[1]: 2, buckets[2]: 3, buckets[3]: 4}
		free[bucket]--
		require.Equal(t, Admission{Bucket: bucket, Need: need[bucket], Free: need[bucket] - 1}, table.Admit(candidate, free, copyPlanT0))
	}

	// A bucket without a free value has no capacity, a negative value counts as 0, and a need of 0 needs no bucket.
	bucket := buckets[3]
	candidate = copyPlanWaiter(copyPlanFirst(9, 10), copyPlanT0, map[Bucket]int{bucket: 1})
	require.Equal(t, Admission{Bucket: bucket, Need: 1}, table.Admit(candidate, nil, copyPlanT0))
	require.Equal(t, Admission{Bucket: bucket, Need: 1}, table.Admit(candidate, map[Bucket]int{bucket: -3}, copyPlanT0))

	candidate.Need[bucket] = 0
	require.Equal(t, Admission{Admitted: true}, table.Admit(candidate, nil, copyPlanT0))

	// The same host ID on another source is another bucket.
	candidate.Need[bucket] = 1
	require.False(t, table.Admit(candidate, map[Bucket]int{HostSessionsBucket("other", "host-1"): 4}, copyPlanT0).Admitted)
	require.False(t, table.Admit(candidate, map[Bucket]int{HostSessionsBucket("src", "host-2"): 4}, copyPlanT0).Admitted)
	require.False(t, table.Admit(candidate, map[Bucket]int{SourceImportBucket("src"): 4}, copyPlanT0).Admitted)
}

func TestAdmitProtectsTheHead(t *testing.T) {
	hour := copyPlanT0.Add(time.Hour)
	cases := []struct {
		name      string
		head      RankKey
		candidate RankKey
		free      int
		headNeed  int
		need      int
		admitted  bool
		reason    RankReason
	}{
		{name: "the surplus fits", head: copyPlanFinal(1, hour, 10), candidate: copyPlanFirst(9, 900), free: 4, headNeed: 3, need: 1, admitted: true},
		{name: "one above the surplus", head: copyPlanFinal(1, hour, 10), candidate: copyPlanFirst(9, 900), free: 4, headNeed: 3, need: 2, reason: RankReasonFinalImport},
		{name: "the surplus fits, other values", head: copyPlanFirst(1, 900), candidate: copyPlanFirst(9, 100), free: 6, headNeed: 2, need: 4, admitted: true},
		{name: "one above the surplus, other values", head: copyPlanFirst(1, 900), candidate: copyPlanFirst(9, 100), free: 6, headNeed: 2, need: 5, reason: RankReasonLargerVM},
		{name: "a head that needs more than the free capacity keeps all of it", head: copyPlanFirst(1, 10), candidate: copyPlanRepeat(9, copyPlanT0), free: 2, headNeed: 5, need: 1, reason: RankReasonFirstCopy},
		{name: "a head that needs exactly the free capacity keeps all of it", head: copyPlanRepeat(1, copyPlanT0), candidate: copyPlanRepeat(9, hour), free: 5, headNeed: 5, need: 1, reason: RankReasonOlderResync},
		{name: "one place above the need of the head", head: copyPlanRepeat(1, copyPlanT0), candidate: copyPlanRepeat(9, hour), free: 6, headNeed: 5, need: 1, admitted: true},
		{name: "two above the need of the head", head: copyPlanRepeat(1, copyPlanT0), candidate: copyPlanRepeat(9, hour), free: 6, headNeed: 5, need: 2, reason: RankReasonOlderResync},
		{name: "final imports by deadline", head: copyPlanFinal(1, copyPlanT0, 10), candidate: copyPlanFinal(9, hour, 900), free: 3, headNeed: 3, need: 1, reason: RankReasonEarlierDeadline},
		{name: "final imports by queue order", head: copyPlanFinal(1, hour, 10), candidate: copyPlanFinal(9, hour, 10), free: 3, headNeed: 2, need: 2, reason: RankReasonQueueOrder},
		{name: "a worse waiter keeps nothing", head: copyPlanRepeat(1, time.Time{}), candidate: copyPlanFirst(9, 10), free: 4, headNeed: 4, need: 4, admitted: true},
		{name: "a worse final import keeps nothing", head: copyPlanFinal(1, time.Time{}, 900), candidate: copyPlanFinal(9, hour, 10), free: 4, headNeed: 4, need: 4, admitted: true},
		{name: "a waiter with an equal rank keeps nothing", head: copyPlanFirst(9, 10), candidate: copyPlanFirst(9, 10), free: 4, headNeed: 4, need: 4, admitted: true},
	}

	for _, bucket := range []Bucket{SourceImportBucket("src"), TargetImportBucket("tgt"), BatchBackgroundBucket("b1"), HostSessionsBucket("src", "host-1")} {
		for _, tc := range cases {
			t.Run(string(bucket.Kind)+": "+tc.name, func(t *testing.T) {
				head := copyPlanWaiter(tc.head, copyPlanT0, map[Bucket]int{bucket: tc.headNeed})
				head.Entry = uuid.UUID{0xaa}
				candidate := copyPlanWaiter(tc.candidate, copyPlanT0, map[Bucket]int{bucket: tc.need})

				table := NewWaiterTable()
				table.Upsert(head)

				want := Admission{Admitted: true}
				if !tc.admitted {
					want = Admission{Bucket: bucket, Need: tc.need, Free: tc.free, Head: head.Entry, HeadRank: tc.head, Reason: tc.reason}
				}

				require.Equal(t, want, table.Admit(candidate, map[Bucket]int{bucket: tc.free}, copyPlanT0))
			})
		}
	}
}

func TestAdmitHeadSelection(t *testing.T) {
	hour := copyPlanT0.Add(time.Hour)
	source := SourceImportBucket("src")
	target := TargetImportBucket("tgt")

	t.Run("the best of many heads keeps capacity, whatever its queue ID", func(t *testing.T) {
		// The best head has the highest queue ID and wins by its deadline; five worse heads need more.
		best := copyPlanWaiter(copyPlanFinal(9, copyPlanT0, 10), copyPlanT0, map[Bucket]int{source: 1})
		for range 20 {
			table := NewWaiterTable()
			for id := int64(1); id <= 5; id++ {
				table.Upsert(copyPlanWaiter(copyPlanFinal(id, hour, 10), copyPlanT0, map[Bucket]int{source: 4}))
			}

			table.Upsert(best)

			candidate := copyPlanWaiter(copyPlanRepeat(20, copyPlanT0), copyPlanT0, map[Bucket]int{source: 3})
			require.Equal(t, Admission{Admitted: true}, table.Admit(candidate, map[Bucket]int{source: 4}, copyPlanT0))
		}
	})

	t.Run("an expired best waiter gives way to the next fresh one", func(t *testing.T) {
		stale := copyPlanWaiter(copyPlanFinal(1, copyPlanT0, 10), copyPlanT0.Add(-WaiterMaxAge), map[Bucket]int{source: 4})
		fresh := copyPlanWaiter(copyPlanFinal(2, hour, 10), copyPlanT0, map[Bucket]int{source: 2})
		table := NewWaiterTable()
		table.Upsert(stale)
		table.Upsert(fresh)

		candidate := copyPlanWaiter(copyPlanRepeat(9, copyPlanT0), copyPlanT0, map[Bucket]int{source: 2})
		require.Equal(t, Admission{Admitted: true}, table.Admit(candidate, map[Bucket]int{source: 4}, copyPlanT0))

		candidate.Need[source] = 3
		require.Equal(t, fresh.Entry, table.Admit(candidate, map[Bucket]int{source: 4}, copyPlanT0).Head)
	})

	t.Run("only the best head keeps capacity", func(t *testing.T) {
		best := copyPlanWaiter(copyPlanFinal(1, hour, 10), copyPlanT0, map[Bucket]int{source: 1})
		second := copyPlanWaiter(copyPlanFinal(2, copyPlanT0.Add(2*time.Hour), 10), copyPlanT0, map[Bucket]int{source: 3})
		table := NewWaiterTable()
		table.Upsert(second)
		table.Upsert(best)

		candidate := copyPlanWaiter(copyPlanRepeat(9, copyPlanT0), copyPlanT0, map[Bucket]int{source: 3})
		free := map[Bucket]int{source: 4}
		require.Equal(t, Admission{Admitted: true}, table.Admit(candidate, free, copyPlanT0))

		candidate.Need[source] = 4
		require.Equal(t, Admission{Bucket: source, Need: 4, Free: 4, Head: best.Entry, HeadRank: best.Rank, Reason: RankReasonFinalImport}, table.Admit(candidate, free, copyPlanT0))

		// The second waiter is itself held by the best one.
		require.Equal(t, best.Entry, table.Admit(second, map[Bucket]int{source: 3}, copyPlanT0).Head)
		require.Equal(t, Admission{Admitted: true}, table.Admit(best, map[Bucket]int{source: 1}, copyPlanT0))
	})

	t.Run("a head in another bucket keeps nothing here", func(t *testing.T) {
		table := NewWaiterTable()
		table.Upsert(copyPlanWaiter(copyPlanFinal(1, hour, 10), copyPlanT0, map[Bucket]int{target: 5}))
		table.Upsert(copyPlanWaiter(copyPlanFinal(2, hour, 10), copyPlanT0, map[Bucket]int{SourceImportBucket("other"): 5}))

		candidate := copyPlanWaiter(copyPlanRepeat(9, copyPlanT0), copyPlanT0, map[Bucket]int{source: 4})
		require.Equal(t, Admission{Admitted: true}, table.Admit(candidate, map[Bucket]int{source: 4, target: 5}, copyPlanT0))
	})

	t.Run("each bucket has its own head", func(t *testing.T) {
		first := copyPlanWaiter(copyPlanFinal(1, hour, 10), copyPlanT0, map[Bucket]int{source: 1})
		later := copyPlanWaiter(copyPlanFirst(2, 100), copyPlanT0, map[Bucket]int{source: 1, target: 3})
		table := NewWaiterTable()
		table.Upsert(first)
		table.Upsert(later)

		// The source bucket has a surplus beside its head; the target bucket is kept for its own head.
		candidate := copyPlanWaiter(copyPlanRepeat(9, copyPlanT0), copyPlanT0, map[Bucket]int{source: 1, target: 1})
		free := map[Bucket]int{source: 2, target: 3}
		require.Equal(t, Admission{Bucket: target, Need: 1, Free: 3, Head: later.Entry, HeadRank: later.Rank, Reason: RankReasonFirstCopy}, table.Admit(candidate, free, copyPlanT0))

		free[target] = 4
		require.Equal(t, Admission{Admitted: true}, table.Admit(candidate, free, copyPlanT0))

		free[source] = 1
		require.Equal(t, Admission{Bucket: source, Need: 1, Free: 1, Head: first.Entry, HeadRank: first.Rank, Reason: RankReasonFinalImport}, table.Admit(candidate, free, copyPlanT0))
	})

	t.Run("the candidate is better than every waiter", func(t *testing.T) {
		table := NewWaiterTable()
		table.Upsert(copyPlanWaiter(copyPlanFirst(1, 900), copyPlanT0, map[Bucket]int{source: 4}))
		table.Upsert(copyPlanWaiter(copyPlanRepeat(2, time.Time{}), copyPlanT0, map[Bucket]int{source: 4}))
		table.Upsert(copyPlanWaiter(copyPlanFinal(3, time.Time{}, 900), copyPlanT0, map[Bucket]int{source: 4}))

		candidate := copyPlanWaiter(copyPlanFinal(9, hour, 10), copyPlanT0, map[Bucket]int{source: 4})
		require.Equal(t, Admission{Admitted: true}, table.Admit(candidate, map[Bucket]int{source: 4}, copyPlanT0))
	})

	t.Run("the waiter of the candidate itself keeps nothing", func(t *testing.T) {
		older := copyPlanWaiter(copyPlanFinal(9, hour, 10), copyPlanT0, map[Bucket]int{source: 4})
		table := NewWaiterTable()
		table.Upsert(older)

		// The entry now polls for a repeated pass: its earlier waiter is not a head against it.
		candidate := copyPlanWaiter(copyPlanRepeat(9, copyPlanT0), copyPlanT0, map[Bucket]int{source: 4})
		require.Equal(t, older.Entry, candidate.Entry)
		require.Equal(t, Admission{Admitted: true}, table.Admit(candidate, map[Bucket]int{source: 4}, copyPlanT0))
	})

	t.Run("a shortage in any bucket is reported before a reservation", func(t *testing.T) {
		table := NewWaiterTable()
		table.Upsert(copyPlanWaiter(copyPlanFinal(1, hour, 10), copyPlanT0, map[Bucket]int{source: 1}))

		// The source bucket comes first in the bucket order and is reserved, but the target bucket is full.
		candidate := copyPlanWaiter(copyPlanRepeat(9, copyPlanT0), copyPlanT0, map[Bucket]int{source: 1, target: 1})
		require.Equal(t, Admission{Bucket: target, Need: 1}, table.Admit(candidate, map[Bucket]int{source: 1, target: 0}, copyPlanT0))

		// The control: with a free target place the reservation is named.
		got := table.Admit(candidate, map[Bucket]int{source: 1, target: 1}, copyPlanT0)
		require.Equal(t, source, got.Bucket)
		require.Equal(t, uuid.UUID{1}, got.Head)
	})

	t.Run("a refusal for capacity alone names no head", func(t *testing.T) {
		table := NewWaiterTable()
		table.Upsert(copyPlanWaiter(copyPlanFinal(1, hour, 10), copyPlanT0, map[Bucket]int{source: 1}))

		candidate := copyPlanWaiter(copyPlanRepeat(9, copyPlanT0), copyPlanT0, map[Bucket]int{source: 5})
		require.Equal(t, Admission{Bucket: source, Need: 5, Free: 4}, table.Admit(candidate, map[Bucket]int{source: 4}, copyPlanT0))
	})
}

func TestAdmitCreationHold(t *testing.T) {
	hour := copyPlanT0.Add(time.Hour)
	bucket := HostSessionsBucket("src", "host-1")
	free := map[Bucket]int{bucket: 2}
	hold := copyPlanWaiter(copyPlanFirst(1, 500), time.Time{}, map[Bucket]int{bucket: 2})

	repeated := copyPlanWaiter(copyPlanRepeat(7, time.Time{}), copyPlanT0, map[Bucket]int{bucket: 1})
	smaller := copyPlanWaiter(copyPlanFirst(8, 100), copyPlanT0, map[Bucket]int{bucket: 1})
	final := copyPlanWaiter(copyPlanFinal(9, time.Time{}, 10), copyPlanT0, map[Bucket]int{bucket: 1})

	table := NewWaiterTable()
	table.FinishCreationPass([]Waiter{hold})

	// A hold keeps capacity only against repeated passes, at any time.
	blocked := Admission{Bucket: bucket, Need: 1, Free: 2, Head: hold.Entry, HeadRank: hold.Rank, Reason: RankReasonFirstCopy}
	require.Equal(t, blocked, table.Admit(repeated, free, copyPlanT0))
	require.Equal(t, blocked, table.Admit(repeated, free, hour))
	require.Equal(t, Admission{Admitted: true}, table.Admit(smaller, free, copyPlanT0))
	require.Equal(t, Admission{Admitted: true}, table.Admit(final, free, copyPlanT0))

	// A repeated pass fits beside the hold when there is a surplus.
	require.Equal(t, Admission{Admitted: true}, table.Admit(repeated, map[Bucket]int{bucket: 3}, copyPlanT0))

	// The control: the same waiter from a poll of an existing worker also holds the smaller first copy.
	dispatch := NewWaiterTable()
	hold.SeenAt = copyPlanT0
	dispatch.Upsert(hold)
	require.Equal(t, blocked, dispatch.Admit(repeated, free, copyPlanT0))
	require.Equal(t, Admission{Bucket: bucket, Need: 1, Free: 2, Head: hold.Entry, HeadRank: hold.Rank, Reason: RankReasonLargerVM}, dispatch.Admit(smaller, free, copyPlanT0))
	require.Equal(t, Admission{Admitted: true}, dispatch.Admit(final, free, copyPlanT0))

	// A dropped hold keeps nothing.
	table.FinishCreationPass(nil)
	require.Equal(t, blocked, table.Admit(repeated, free, copyPlanT0))

	table.FinishCreationPass(nil)
	require.Equal(t, Admission{Admitted: true}, table.Admit(repeated, free, copyPlanT0))
}

func TestLearnedHostLimits(t *testing.T) {
	limits := NewLearnedHostLimits()

	_, ok := limits.Limit("src", "host-1")
	require.False(t, ok)

	cases := []struct {
		source string
		host   string
		used   int
		want   int
	}{
		{source: "src", host: "host-1", used: 5, want: 4},
		{source: "src", host: "host-1", used: 8, want: 4},
		{source: "src", host: "host-1", used: 5, want: 4},
		{source: "src", host: "host-1", used: 4, want: 3},
		{source: "src", host: "host-2", used: 9, want: 8},
		{source: "other", host: "host-1", used: 12, want: 11},
		{source: "src", host: "host-1", used: 2, want: 1},
		{source: "src", host: "host-1", used: 1, want: 1},
		{source: "src", host: "host-3", used: 1, want: 1},
		{source: "src", host: "host-4", used: 0, want: 1},
		{source: "src", host: "host-6", used: math.MinInt, want: 1},
		{source: "src", host: "host-5", used: 2, want: 1},
		{source: "src", host: "host-5", used: 3, want: 1},
	}

	for _, tc := range cases {
		got, lowered := limits.Lower(tc.source, tc.host, api.DISKLIBRARY_OPENVDDK, true, tc.used)
		require.True(t, lowered)
		require.Equal(t, tc.want, got, "%s/%s at %d", tc.source, tc.host, tc.used)

		got, ok = limits.Limit(tc.source, tc.host)
		require.True(t, ok)
		require.Equal(t, tc.want, got, "%s/%s at %d", tc.source, tc.host, tc.used)
	}

	// An empty host, a source without a host limit and the VMware library teach nothing.
	for _, tc := range []struct {
		host    string
		library api.DiskLibrary
		limited bool
	}{
		{host: "", library: api.DISKLIBRARY_OPENVDDK, limited: true},
		{host: "host-9", library: api.DISKLIBRARY_OPENVDDK, limited: false},
		{host: "host-9", library: api.DISKLIBRARY_VMWARE, limited: true},
		{host: "host-9", library: api.DiskLibrary("other"), limited: true},
	} {
		_, lowered := limits.Lower("src", tc.host, tc.library, tc.limited, 5)
		require.False(t, lowered, "host %q library %q limited %v", tc.host, tc.library, tc.limited)

		_, ok = limits.Limit("src", tc.host)
		require.False(t, ok, "host %q library %q limited %v", tc.host, tc.library, tc.limited)
	}

	// The control for the cases above: the same host learns with OpenVDDK and a host limit.
	got, lowered := limits.Lower("src", "host-9", api.DISKLIBRARY_OPENVDDK, true, 5)
	require.True(t, lowered)
	require.Equal(t, 4, got)

	// A limit change of one source clears only the hosts of that source.
	limits.ClearSource("src")
	for _, host := range []string{"host-1", "host-2", "host-3", "host-4", "host-5", "host-9"} {
		_, ok = limits.Limit("src", host)
		require.False(t, ok, "host %s", host)
	}

	got, ok = limits.Limit("other", "host-1")
	require.True(t, ok)
	require.Equal(t, 11, got)

	// After a clear the host learns again from the next report.
	got, lowered = limits.Lower("src", "host-1", api.DISKLIBRARY_OPENVDDK, true, 7)
	require.True(t, lowered)
	require.Equal(t, 6, got)

	// A report that teaches nothing does not clear or change a learned limit.
	_, lowered = limits.Lower("src", "host-1", api.DISKLIBRARY_VMWARE, true, 2)
	require.False(t, lowered)
	_, lowered = limits.Lower("src", "host-1", api.DISKLIBRARY_OPENVDDK, false, 2)
	require.False(t, lowered)

	got, ok = limits.Limit("src", "host-1")
	require.True(t, ok)
	require.Equal(t, 6, got)

	limits.ClearSource("other")
	_, ok = limits.Limit("other", "host-1")
	require.False(t, ok)

	got, ok = limits.Limit("src", "host-1")
	require.True(t, ok)
	require.Equal(t, 6, got)
}

func TestHostSessionFit(t *testing.T) {
	cases := []struct {
		name       string
		cost       int
		used       int
		limit      int
		limited    bool
		learned    int
		hasLearned bool
		want       HostFit
	}{
		{name: "no host limit: every copy fits", cost: 64, used: 64, want: HostFits},
		{name: "no host limit: a learned limit is not used", cost: 2, used: 2, learned: 1, hasLearned: true, want: HostFits},
		{name: "no host limit: a limit value that is not active is not used", cost: 5, used: 5, limit: 4, want: HostFits},

		{name: "idle: cost at limit 4", cost: 4, limit: 4, limited: true, want: HostFits},
		{name: "idle: cost above limit 4", cost: 5, limit: 4, limited: true, want: HostOversized},
		{name: "idle: cost at limit 16", cost: 16, limit: 16, limited: true, want: HostFits},
		{name: "idle: cost above limit 16", cost: 17, limit: 16, limited: true, want: HostOversized},
		{name: "busy: cost above the limit is oversized, not busy", cost: 5, used: 3, limit: 4, limited: true, want: HostOversized},
		{name: "oversized is judged against the configured limit, not a higher learned one", cost: 5, limit: 4, limited: true, learned: 8, hasLearned: true, want: HostOversized},
		{name: "a cost above the learned limit is not oversized", cost: 4, used: 1, limit: 4, limited: true, learned: 2, hasLearned: true, want: HostBusy},

		{name: "idle: a copy above the learned limit runs alone", cost: 4, limit: 4, limited: true, learned: 2, hasLearned: true, want: HostFits},
		{name: "idle: a copy above the learned limit runs alone, other values", cost: 16, limit: 16, limited: true, learned: 1, hasLearned: true, want: HostFits},

		{name: "idle: a copy below the configured limit and above the learned limit runs alone", cost: 3, limit: 4, limited: true, learned: 2, hasLearned: true, want: HostFits},
		{name: "busy: below the configured limit", cost: 1, used: 1, limit: 4, limited: true, want: HostFits},
		{name: "busy: at the configured limit", cost: 2, used: 2, limit: 4, limited: true, want: HostFits},
		{name: "busy: above the configured limit", cost: 2, used: 3, limit: 4, limited: true, want: HostBusy},
		{name: "busy: at the configured limit 16", cost: 4, used: 12, limit: 16, limited: true, want: HostFits},
		{name: "busy: above the configured limit 16", cost: 4, used: 13, limit: 16, limited: true, want: HostBusy},
		{name: "busy: a learned value that is not set is not used", cost: 2, used: 2, limit: 4, limited: true, learned: 1, want: HostFits},

		{name: "busy: at the learned limit", cost: 1, used: 1, limit: 4, limited: true, learned: 2, hasLearned: true, want: HostFits},
		{name: "busy: above the learned limit", cost: 1, used: 2, limit: 4, limited: true, learned: 2, hasLearned: true, want: HostBusy},
		{name: "busy: at the learned limit 7", cost: 3, used: 4, limit: 16, limited: true, learned: 7, hasLearned: true, want: HostFits},
		{name: "busy: above the learned limit 7", cost: 4, used: 4, limit: 16, limited: true, learned: 7, hasLearned: true, want: HostBusy},
		{name: "busy: one learned session admits nothing beside another copy", cost: 1, used: 1, limit: 16, limited: true, learned: 1, hasLearned: true, want: HostBusy},

		{name: "busy: a learned limit above the configured one does not raise it", cost: 2, used: 3, limit: 4, limited: true, learned: 8, hasLearned: true, want: HostBusy},
		{name: "busy: a learned limit above the configured one keeps the configured edge", cost: 2, used: 2, limit: 4, limited: true, learned: 8, hasLearned: true, want: HostFits},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, HostSessionFit(tc.cost, tc.used, tc.limit, tc.limited, tc.learned, tc.hasLearned))
		})
	}

	// The sum of the used sessions and the cost does not overflow.
	require.Equal(t, HostBusy, HostSessionFit(1, math.MaxInt, 4, true, 0, false))
	require.Equal(t, HostBusy, HostSessionFit(1, math.MaxInt, 4, true, 2, true))
}

func TestHostSessionFitWithSourceSettings(t *testing.T) {
	cases := []struct {
		name    string
		setting int
		cost    int
		used    int
		want    HostFit
	}{
		{name: "0 is the default of 16: fits at 16", setting: 0, cost: 16, want: HostFits},
		{name: "0 is the default of 16: oversized at 17", setting: 0, cost: 17, want: HostOversized},
		{name: "0 is the default of 16: busy beside others", setting: 0, cost: 2, used: 15, want: HostBusy},
		{name: "-1 is no host limit", setting: -1, cost: 64, used: 64, want: HostFits},
		{name: "4: oversized at 5", setting: 4, cost: 5, want: HostOversized},
		{name: "4: fits at 4", setting: 4, cost: 4, want: HostFits},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			limit, limited := api.VMwareProperties{HostSessionLimit: tc.setting}.GetHostSessionLimit()
			require.Equal(t, tc.want, HostSessionFit(tc.cost, tc.used, limit, limited, 0, false))
		})
	}
}

// The tests below are the residual tests of P1 (issue #248, landed with P2).

func TestRankReasonLiterals(t *testing.T) {
	// The wait messages show these strings. Two reasons with one string do not compile as keys of one map.
	literals := map[RankReason]string{
		RankReasonNone:            "",
		RankReasonFinalImport:     "final import",
		RankReasonFirstCopy:       "first copy",
		RankReasonEarlierDeadline: "earlier deadline",
		RankReasonLargerVM:        "larger VM",
		RankReasonOlderResync:     "older resync",
		RankReasonQueueOrder:      "queue order",
	}

	require.Len(t, literals, 7)
	for reason, literal := range literals {
		require.Equal(t, literal, string(reason))
	}
}

func TestRankFirstCopiesWithEqualCapacityIgnoreTheWindowEnd(t *testing.T) {
	hour := copyPlanT0.Add(time.Hour)

	// The window ends of the copy with the lower and with the higher queue ID.
	ends := [][2]time.Time{
		{hour, copyPlanT0},
		{copyPlanT0, hour},
		{time.Time{}, hour},
		{hour, time.Time{}},
	}

	for _, capacity := range []int64{100, 1 << 40} {
		for _, end := range ends {
			first := RankKey{Class: RankFirstCopy, WindowEnd: end[0], Capacity: capacity, QueueID: 3}
			second := RankKey{Class: RankFirstCopy, WindowEnd: end[1], Capacity: capacity, QueueID: 4}

			require.True(t, first.Before(second), "capacity %d, ends %v", capacity, end)
			require.False(t, second.Before(first), "capacity %d, ends %v", capacity, end)
			require.Equal(t, RankReasonQueueOrder, first.DecidedBy(second), "capacity %d, ends %v", capacity, end)
			require.Equal(t, RankReasonQueueOrder, second.DecidedBy(first), "capacity %d, ends %v", capacity, end)

			// With one queue ID the two keys are equal: the window end alone decides nothing.
			second.QueueID = first.QueueID
			require.False(t, first.Before(second), "capacity %d, ends %v", capacity, end)
			require.False(t, second.Before(first), "capacity %d, ends %v", capacity, end)
			require.Equal(t, RankReasonNone, first.DecidedBy(second), "capacity %d, ends %v", capacity, end)

			// The control: one byte more capacity decides, against the queue ID and the window end.
			second.QueueID = 4
			second.Capacity = capacity + 1
			require.True(t, second.Before(first), "capacity %d, ends %v", capacity, end)
			require.Equal(t, RankReasonLargerVM, first.DecidedBy(second), "capacity %d, ends %v", capacity, end)
		}
	}
}

func TestLearnedHostLimitsFirstReport(t *testing.T) {
	// The first report of a host, at both sides of the lowest learned limit.
	cases := []struct {
		used int
		want int
	}{
		{used: 2, want: 1},
		{used: 3, want: 2},
		{used: 4, want: 3},
	}

	for _, tc := range cases {
		limits := NewLearnedHostLimits()

		got, lowered := limits.Lower("src", "host-1", api.DISKLIBRARY_OPENVDDK, true, tc.used)
		require.True(t, lowered, "used %d", tc.used)
		require.Equal(t, tc.want, got, "used %d", tc.used)

		got, ok := limits.Limit("src", "host-1")
		require.True(t, ok, "used %d", tc.used)
		require.Equal(t, tc.want, got, "used %d", tc.used)
	}
}

func TestWaiterTieBreakByEntry(t *testing.T) {
	source := SourceImportBucket("src")
	rank := copyPlanFirst(5, 100)

	// Two pairs with one rank key: the entries differ in their first byte, and only in their last byte.
	pairs := [][2]uuid.UUID{
		{{0x01, 0xff}, {0x02, 0x00}},
		{{15: 0x01}, {15: 0x02}},
	}

	for _, pair := range pairs {
		low := Waiter{Entry: pair[0], Rank: rank, Need: map[Bucket]int{source: 1}, SeenAt: copyPlanT0}
		high := Waiter{Entry: pair[1], Rank: rank, Need: map[Bucket]int{source: 3}, SeenAt: copyPlanT0}

		// The lower entry goes first.
		require.True(t, waiterBefore(low, high))
		require.False(t, waiterBefore(high, low))
		require.False(t, waiterBefore(low, low))

		for range 20 {
			// The lower entry is the head: it keeps one place of four.
			table := NewWaiterTable()
			table.Upsert(high)
			table.Upsert(low)

			candidate := copyPlanWaiter(copyPlanRepeat(9, copyPlanT0), copyPlanT0, map[Bucket]int{source: 3})
			free := map[Bucket]int{source: 4}
			require.Equal(t, Admission{Admitted: true}, table.Admit(candidate, free, copyPlanT0))

			candidate.Need[source] = 4
			require.Equal(t, Admission{Bucket: source, Need: 4, Free: 4, Head: low.Entry, HeadRank: rank, Reason: RankReasonFirstCopy}, table.Admit(candidate, free, copyPlanT0))
		}

		// The lower entry is the best creation hold, in both orders of the pass.
		for _, holds := range [][]Waiter{{low, high}, {high, low}} {
			table := NewWaiterTable()
			table.FinishCreationPass(holds)

			require.Equal(t, 1, table.Len())
			require.Equal(t, map[Bucket]int{source: 1}, table.waiters[low.Entry].Need)
		}
	}
}

func TestWaiterTableBestCreationHoldIsTheLargerVM(t *testing.T) {
	host := HostSessionsBucket("src", "host-1")

	// The larger first copy has the higher queue ID.
	small := copyPlanWaiter(copyPlanFirst(1, 100), time.Time{}, map[Bucket]int{host: 1})
	large := copyPlanWaiter(copyPlanFirst(9, 900), time.Time{}, map[Bucket]int{host: 4})
	repeated := copyPlanWaiter(copyPlanRepeat(2, time.Time{}), copyPlanT0, map[Bucket]int{host: 1})

	for _, holds := range [][]Waiter{{small, large}, {large, small}} {
		table := NewWaiterTable()
		table.FinishCreationPass(holds)

		require.Equal(t, 1, table.Len())
		require.True(t, table.waiters[large.Entry].CreationHold)
		require.Equal(t, map[Bucket]int{host: 4}, table.waiters[large.Entry].Need)

		// The hold of the larger VM keeps its four sessions against a repeated pass.
		blocked := Admission{Bucket: host, Need: 1, Free: 4, Head: large.Entry, HeadRank: large.Rank, Reason: RankReasonFirstCopy}
		require.Equal(t, blocked, table.Admit(repeated, map[Bucket]int{host: 4}, copyPlanT0))
		require.Equal(t, Admission{Admitted: true}, table.Admit(repeated, map[Bucket]int{host: 5}, copyPlanT0))
	}
}

func TestWaiterTableRefreshKeepsTheNewSeenAtAndRank(t *testing.T) {
	bucket := SourceImportBucket("src")
	free := map[Bucket]int{bucket: 2}
	entry := uuid.UUID{0x07}
	later := copyPlanT0.Add(20 * time.Second)
	candidate := copyPlanWaiter(copyPlanFirst(8, 100), copyPlanT0, map[Bucket]int{bucket: 1})

	// The entry waits for a repeated pass: it is no head against a first copy.
	table := NewWaiterTable()
	table.Upsert(Waiter{Entry: entry, Rank: copyPlanRepeat(7, copyPlanT0), Need: map[Bucket]int{bucket: 2}, SeenAt: copyPlanT0})
	require.Equal(t, Admission{Admitted: true}, table.Admit(candidate, free, later))

	// Its next poll is for its final import.
	refreshed := Waiter{Entry: entry, Rank: copyPlanFinal(7, copyPlanT0.Add(time.Hour), 10), Need: map[Bucket]int{bucket: 2}, SeenAt: later}
	table.Upsert(refreshed)
	require.Equal(t, 1, table.Len())
	require.Equal(t, refreshed, table.waiters[entry])

	// The new rank counts.
	blocked := Admission{Bucket: bucket, Need: 1, Free: 2, Head: entry, HeadRank: refreshed.Rank, Reason: RankReasonFinalImport}
	require.Equal(t, blocked, table.Admit(candidate, free, later))

	// The new time counts: the waiter is fresh for WaiterMaxAge after its last poll, not after its first.
	require.Equal(t, blocked, table.Admit(candidate, free, copyPlanT0.Add(WaiterMaxAge)))
	require.Equal(t, blocked, table.Admit(candidate, free, later.Add(WaiterMaxAge-1)))
	require.Equal(t, Admission{Admitted: true}, table.Admit(candidate, free, later.Add(WaiterMaxAge)))

	table.Expire(copyPlanT0.Add(WaiterMaxAge))
	require.Equal(t, 1, table.Len())

	table.Expire(later.Add(WaiterMaxAge - 1))
	require.Equal(t, 1, table.Len())

	table.Expire(later.Add(WaiterMaxAge))
	require.Zero(t, table.Len())

	// A creation pass that refreshes a hold keeps the new rank and counts the passes from the refresh.
	hold := Waiter{Entry: uuid.UUID{0x08}, Rank: copyPlanFirst(8, 100), Need: map[Bucket]int{bucket: 1}}
	holds := NewWaiterTable()
	require.Equal(t, int64(1), holds.FinishCreationPass([]Waiter{hold}))

	hold.Rank = copyPlanFirst(8, 300)
	require.Equal(t, int64(2), holds.FinishCreationPass([]Waiter{hold}))

	hold.CreationHold = true
	hold.CreationPass = 2
	require.Equal(t, hold, holds.waiters[hold.Entry])

	require.Equal(t, int64(3), holds.FinishCreationPass(nil))
	require.Equal(t, 1, holds.Len())
	require.Equal(t, int64(4), holds.FinishCreationPass(nil))
	require.Zero(t, holds.Len())
}

func TestAdmitCreationHoldInTheTargetAndBatchBuckets(t *testing.T) {
	for _, bucket := range []Bucket{TargetImportBucket("tgt"), BatchBackgroundBucket("b1")} {
		t.Run(string(bucket.Kind), func(t *testing.T) {
			other := Bucket{Kind: bucket.Kind, Scope: "other"}
			hold := copyPlanWaiter(copyPlanFirst(1, 500), time.Time{}, map[Bucket]int{bucket: 1})

			table := NewWaiterTable()
			table.FinishCreationPass([]Waiter{hold})
			require.Equal(t, map[Bucket]int{bucket: 1}, table.waiters[hold.Entry].Need)

			repeated := copyPlanWaiter(copyPlanRepeat(7, time.Time{}), copyPlanT0, map[Bucket]int{bucket: 1})
			smaller := copyPlanWaiter(copyPlanFirst(8, 100), copyPlanT0, map[Bucket]int{bucket: 1})
			final := copyPlanWaiter(copyPlanFinal(9, time.Time{}, 10), copyPlanT0, map[Bucket]int{bucket: 1})
			free := map[Bucket]int{bucket: 1}

			// The hold keeps its place only against a repeated pass.
			blocked := Admission{Bucket: bucket, Need: 1, Free: 1, Head: hold.Entry, HeadRank: hold.Rank, Reason: RankReasonFirstCopy}
			require.Equal(t, blocked, table.Admit(repeated, free, copyPlanT0))
			require.Equal(t, Admission{Admitted: true}, table.Admit(smaller, free, copyPlanT0))
			require.Equal(t, Admission{Admitted: true}, table.Admit(final, free, copyPlanT0))

			// A repeated pass fits beside the hold when there is a surplus.
			require.Equal(t, Admission{Admitted: true}, table.Admit(repeated, map[Bucket]int{bucket: 2}, copyPlanT0))

			// A hold on one target or batch keeps nothing on another one.
			repeated.Need = map[Bucket]int{other: 1}
			require.Equal(t, Admission{Admitted: true}, table.Admit(repeated, map[Bucket]int{bucket: 1, other: 1}, copyPlanT0))
		})
	}

	// One hold for each bucket: A is the best on the target; B needs the target and the batch and is the best only in
	// the batch.
	target := TargetImportBucket("tgt")
	batch := BatchBackgroundBucket("b1")
	a := copyPlanWaiter(copyPlanFirst(1, 900), time.Time{}, map[Bucket]int{target: 1})
	b := copyPlanWaiter(copyPlanFirst(2, 500), time.Time{}, map[Bucket]int{target: 1, batch: 1})
	repeated := copyPlanWaiter(copyPlanRepeat(7, time.Time{}), copyPlanT0, map[Bucket]int{target: 1, batch: 1})

	for _, holds := range [][]Waiter{{a, b}, {b, a}} {
		table := NewWaiterTable()
		table.FinishCreationPass(holds)

		require.Equal(t, map[Bucket]int{target: 1}, table.waiters[a.Entry].Need)
		require.Equal(t, map[Bucket]int{batch: 1}, table.waiters[b.Entry].Need)

		// Each bucket is kept for its own hold.
		require.Equal(t, Admission{Admitted: true}, table.Admit(repeated, map[Bucket]int{target: 2, batch: 2}, copyPlanT0))
		require.Equal(t, Admission{Bucket: batch, Need: 1, Free: 1, Head: b.Entry, HeadRank: b.Rank, Reason: RankReasonFirstCopy},
			table.Admit(repeated, map[Bucket]int{target: 2, batch: 1}, copyPlanT0))
		require.Equal(t, Admission{Bucket: target, Need: 1, Free: 1, Head: a.Entry, HeadRank: a.Rank, Reason: RankReasonFirstCopy},
			table.Admit(repeated, map[Bucket]int{target: 1, batch: 2}, copyPlanT0))
	}
}

func TestAdmitDispatchWaiterAgainstABetterCreationHold(t *testing.T) {
	bucket := HostSessionsBucket("src", "host-1")

	// The hold is the best first copy. Two workers that exist wait too: a smaller first copy and a repeated pass.
	hold := copyPlanWaiter(copyPlanFirst(1, 900), time.Time{}, map[Bucket]int{bucket: 3})
	first := copyPlanWaiter(copyPlanFirst(2, 500), copyPlanT0, map[Bucket]int{bucket: 2})
	repeated := copyPlanWaiter(copyPlanRepeat(3, time.Time{}), copyPlanT0, map[Bucket]int{bucket: 1})

	table := NewWaiterTable()
	table.Upsert(first)
	table.Upsert(repeated)
	table.FinishCreationPass([]Waiter{hold})

	// The creation pass does not change a dispatch waiter.
	require.Equal(t, 3, table.Len())
	require.Equal(t, first, table.waiters[first.Entry])
	require.Equal(t, repeated, table.waiters[repeated.Entry])

	// The first copy of a worker that exists is not held by the better hold, up to the whole free capacity.
	require.Equal(t, Admission{Admitted: true}, table.Admit(first, map[Bucket]int{bucket: 2}, copyPlanT0))

	whole := copyPlanWaiter(first.Rank, copyPlanT0, map[Bucket]int{bucket: 4})
	require.Equal(t, Admission{Admitted: true}, table.Admit(whole, map[Bucket]int{bucket: 4}, copyPlanT0))

	// The repeated pass is held by the hold, which is the best head, and not by the smaller first copy.
	blocked := Admission{Bucket: bucket, Need: 1, Free: 3, Head: hold.Entry, HeadRank: hold.Rank, Reason: RankReasonFirstCopy}
	require.Equal(t, blocked, table.Admit(repeated, map[Bucket]int{bucket: 3}, copyPlanT0))
	require.Equal(t, Admission{Admitted: true}, table.Admit(repeated, map[Bucket]int{bucket: 4}, copyPlanT0))

	// A worse first copy is held by the dispatch waiter only: the hold keeps nothing against it.
	worse := copyPlanWaiter(copyPlanFirst(8, 100), copyPlanT0, map[Bucket]int{bucket: 2})
	require.Equal(t, Admission{Bucket: bucket, Need: 2, Free: 3, Head: first.Entry, HeadRank: first.Rank, Reason: RankReasonLargerVM}, table.Admit(worse, map[Bucket]int{bucket: 3}, copyPlanT0))
	require.Equal(t, Admission{Admitted: true}, table.Admit(worse, map[Bucket]int{bucket: 4}, copyPlanT0))

	// A final import is held by none of them.
	final := copyPlanWaiter(copyPlanFinal(9, time.Time{}, 10), copyPlanT0, map[Bucket]int{bucket: 3})
	require.Equal(t, Admission{Admitted: true}, table.Admit(final, map[Bucket]int{bucket: 3}, copyPlanT0))

	// When the worker of the hold is created, the smaller first copy is the head of the repeated pass.
	table.Remove(hold.Entry)
	require.Equal(t, Admission{Admitted: true}, table.Admit(repeated, map[Bucket]int{bucket: 3}, copyPlanT0))
	require.Equal(t, Admission{Bucket: bucket, Need: 1, Free: 2, Head: first.Entry, HeadRank: first.Rank, Reason: RankReasonFirstCopy}, table.Admit(repeated, map[Bucket]int{bucket: 2}, copyPlanT0))
}

func TestAdmitNearTheIntLimit(t *testing.T) {
	bucket := HostSessionsBucket("src", "host-1")
	cases := []struct {
		name     string
		free     int
		headNeed int
		need     int
		admitted bool
	}{
		{name: "the head leaves one place", free: math.MaxInt, headNeed: math.MaxInt - 1, need: 1, admitted: true},
		{name: "one above the place that the head leaves", free: math.MaxInt, headNeed: math.MaxInt - 1, need: 2},
		{name: "the head keeps all of the free capacity", free: math.MaxInt, headNeed: math.MaxInt, need: 1},
		{name: "the head needs more than the free capacity", free: math.MaxInt - 1, headNeed: math.MaxInt, need: 1},
		{name: "the largest need beside a head of one", free: math.MaxInt, headNeed: 1, need: math.MaxInt - 1, admitted: true},
		{name: "one above the largest need beside a head of one", free: math.MaxInt, headNeed: 1, need: math.MaxInt},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			head := copyPlanWaiter(copyPlanFinal(1, copyPlanT0, 10), copyPlanT0, map[Bucket]int{bucket: tc.headNeed})
			candidate := copyPlanWaiter(copyPlanRepeat(9, copyPlanT0), copyPlanT0, map[Bucket]int{bucket: tc.need})

			table := NewWaiterTable()
			table.Upsert(head)

			want := Admission{Admitted: true}
			if !tc.admitted {
				want = Admission{Bucket: bucket, Need: tc.need, Free: tc.free, Head: head.Entry, HeadRank: head.Rank, Reason: RankReasonFinalImport}
			}

			require.Equal(t, want, table.Admit(candidate, map[Bucket]int{bucket: tc.free}, copyPlanT0))
		})
	}
}
