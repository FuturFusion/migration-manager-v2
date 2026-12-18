package migration

import (
	"encoding/json"
	"fmt"
	"math"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/zitadel/oidc/v3/pkg/oidc"

	"github.com/FuturFusion/migration-manager/shared/api"
)

func TestParseMemoryLimit(t *testing.T) {
	for limit, want := range map[string]int64{
		"4GiB":       4 * capacityGiB,
		"1073741824": capacityGiB,
		"512MiB":     512 * capacityMiB,
		"50%":        50 * capacityGiB,
		"0%":         0,
		"125%":       125 * capacityGiB,
		"42B":        42,
		"2MB":        2000000,
	} {
		got, err := parseMemoryLimit(limit, 100*capacityGiB)
		require.NoError(t, err, limit)
		require.Equal(t, want, got, limit)
	}

	for _, limit := range []string{"lots", "%", "-1GiB", "-5%", "1.5%", "", "9223372036854775808", "8EiB", "17179869184GiB", "18446744073709551616%"} {
		_, err := parseMemoryLimit(limit, 100*capacityGiB)
		require.Error(t, err, limit)
	}

	// A percentage whose result fits is accepted; one whose result does not fit is refused, not wrapped.
	got, err := parseMemoryLimit("100%", math.MaxInt64)
	require.NoError(t, err)
	require.Equal(t, int64(math.MaxInt64), got)

	got, err = parseMemoryLimit(fmt.Sprintf("%d%%", int64(math.MaxInt64)), 2)
	require.NoError(t, err)
	require.Equal(t, int64(math.MaxInt64/50), got)

	_, err = parseMemoryLimit("101%", math.MaxInt64)
	require.Error(t, err)

	_, err = parseMemoryLimit(fmt.Sprintf("%d%%", int64(math.MaxInt64)), math.MaxInt64)
	require.Error(t, err)
}

func TestInstanceCommitment(t *testing.T) {
	vm := func(limit string) MemoryInstance {
		return MemoryInstance{Type: MemoryInstanceVM, HasExpandedConfig: true, MemoryLimit: limit}
	}

	for _, tc := range []struct {
		instance MemoryInstance
		want     int64
	}{
		{vm("64GiB"), 64*capacityGiB + 2304*capacityMiB},
		{vm(""), 1024*capacityMiB + 2304*capacityMiB},
		{vm("25%"), 25*capacityGiB + 2304*capacityMiB},
		{vm("1073741825B"), 3584 * capacityMiB},
		{MemoryInstance{Type: MemoryInstanceVM, Stopped: true}, 0},
		{MemoryInstance{Type: MemoryInstanceContainer, HasExpandedConfig: true}, 0},
		{MemoryInstance{Type: MemoryInstanceContainer, HasExpandedConfig: true, MemoryLimit: "2GiB"}, 2 * capacityGiB},
	} {
		got, err := instanceCommitment(tc.instance, 100*capacityGiB)
		require.NoError(t, err, tc.instance)
		require.Equal(t, tc.want, got, tc.instance)
	}

	// A running instance whose limit is unknown, cannot be parsed or has an unknown type fails: the target is held.
	for _, instance := range []MemoryInstance{
		{Type: MemoryInstanceVM},
		vm("lots"),
		{Type: "other", HasExpandedConfig: true},
		{Type: MemoryInstanceContainer},
		{Type: MemoryInstanceContainer, HasExpandedConfig: true, MemoryLimit: "lots"},
	} {
		_, err := instanceCommitment(instance, 100*capacityGiB)
		require.Error(t, err, instance)
	}
}

func TestCommittedCapacity(t *testing.T) {
	snapshot := capacitySnapshot(capacityMember("a", 100, 10, capacityT0), capacityMember("b", 200, 0, capacityT0))
	instances := []MemoryInstance{
		{Type: MemoryInstanceVM, Location: "a", HasExpandedConfig: true, MemoryLimit: "8GiB", OwnerID: "o1"},
		{Type: MemoryInstanceVM, Location: "b", Stopped: true, OwnerID: "o2"},
		{Type: MemoryInstanceVM, Location: "x", HasExpandedConfig: true, MemoryLimit: "10%", OwnerID: "o4"},
		{Type: MemoryInstanceVM, Location: "s", HasExpandedConfig: true, MemoryLimit: "64GiB", OwnerID: "o5"},
		{Type: MemoryInstanceVM, Location: "a", HasExpandedConfig: true, MemoryLimit: "1GiB", OwnerID: "o3"},
		{Type: MemoryInstanceVM, Location: "b", HasExpandedConfig: true, MemoryLimit: "1GiB", OwnerID: "o3"},
		{Type: MemoryInstanceContainer, Location: "a", HasExpandedConfig: true},
	}

	committed, index, err := CommittedCapacity(snapshot, []string{"s"}, instances)
	require.NoError(t, err)

	// a: 8 GiB VM (10.25) + the VM on the unknown member x (10 % of a = 10 GiB, 12.25) + 1 GiB VM (3.25) = 25.75 GiB.
	// b: the VM on x (10 % of b = 20 GiB, 22.25) + 1 GiB VM (3.25) = 25.5 GiB. The VM on the skipped member s counts on none.
	require.Equal(t, 25*capacityGiB+768*capacityMiB, committed.Members[0].CommittedBytes)
	require.Equal(t, 25*capacityGiB+512*capacityMiB, committed.Members[1].CommittedBytes)
	require.Zero(t, snapshot.Members[0].CommittedBytes)

	// o1 runs as a converted guest; o2 is a stopped VM with no configuration (unknown: the largest worker counts); o3 has
	// two instances; o4 and o5 are rendered guests that are not joined.
	require.Equal(t, memoryOwner{member: "a", commitment: 10*capacityGiB + 256*capacityMiB, count: 1, converted: true}, index.owners["o1"])
	require.Equal(t, memoryOwner{member: "b", count: 1, workerMax: 10496 * capacityMiB}, index.owners["o2"])
	require.Equal(t, memoryOwner{count: 2}, index.owners["o3"])
	require.Equal(t, memoryOwner{count: 1}, index.owners["o4"])
	require.Equal(t, memoryOwner{count: 1}, index.owners["o5"])

	_, _, err = CommittedCapacity(snapshot, nil, []MemoryInstance{{Type: MemoryInstanceVM, Location: "a", HasExpandedConfig: true, MemoryLimit: "lots"}})
	require.Error(t, err)

	// A snapshot that already carries commitments gives the same result again.
	again, _, err := CommittedCapacity(committed, []string{"s"}, instances)
	require.NoError(t, err)
	require.Equal(t, committed, again)

	// The budget takes the larger one of the used and the committed memory: a (100 GiB, 10 used, 25.75 committed,
	// 10 reserve) has 64.25 GiB free; with 40 used and 20 committed it has 50 GiB free; negative figures count as 0.
	_, slack := NewTargetBudget(committed, nil).Tightest("a")
	require.Equal(t, 64*capacityGiB+256*capacityMiB, slack)

	used := capacityMember("a", 100, 40, capacityT0)
	used.CommittedBytes = 20 * capacityGiB
	_, slack = NewTargetBudget(capacitySnapshot(used), nil).Tightest("a")
	require.Equal(t, 50*capacityGiB, slack)

	used.UsedBytes = -1
	used.CommittedBytes = -1
	_, slack = NewTargetBudget(capacitySnapshot(used), nil).Tightest("a")
	require.Equal(t, 90*capacityGiB, slack)

	// The commitments saturate.
	huge := MemoryInstance{Type: MemoryInstanceContainer, Location: "a", HasExpandedConfig: true, MemoryLimit: "4611686018427387904B"}
	saturated, _, err := CommittedCapacity(snapshot, nil, []MemoryInstance{huge, huge})
	require.NoError(t, err)
	require.Equal(t, int64(math.MaxInt64), saturated.Members[0].CommittedBytes)

	// Only a VM gives a credit: a container with the owner of an entry gives none, and with a VM of the same owner it
	// makes the owner ambiguous.
	container := MemoryInstance{Type: MemoryInstanceContainer, Location: "a", HasExpandedConfig: true, MemoryLimit: "8GiB", OwnerID: "worker"}
	onlyContainer, owners, err := CommittedCapacity(snapshot, nil, []MemoryInstance{container})
	require.NoError(t, err)
	require.Equal(t, 8*capacityGiB, onlyContainer.Members[0].CommittedBytes)

	entry := []MemoryEntry{{ID: 1, OwnerID: "worker", GuestCharge: 20 * capacityGiB}}
	want := []CapacityObligation{{ChargeBytes: 20 * capacityGiB}}
	require.Equal(t, want, PendingCapacity(owners, entry))

	worker := MemoryInstance{Type: MemoryInstanceVM, Location: "b", Stopped: true, OwnerID: "worker"}
	_, owners, err = CommittedCapacity(snapshot, nil, []MemoryInstance{container, worker})
	require.NoError(t, err)
	require.Equal(t, want, PendingCapacity(owners, entry))
}

func TestPendingCapacity(t *testing.T) {
	index := MemoryIndex{owners: map[string]memoryOwner{
		"o1": {member: "a", commitment: 10 * capacityGiB, count: 1, workerMax: 10 * capacityGiB},
		"o2": {member: "b", count: 1, converted: true},
		"o3": {member: "a", count: 2},
		"o4": {count: 1},
	}}

	before := []MemoryEntry{
		{ID: 1, OwnerID: "o1", GuestCharge: 40 * capacityGiB},
		{ID: 7, OwnerID: "o9", GuestCharge: 20 * capacityGiB},
		{ID: 8, GuestCharge: 60 * capacityGiB},
		{ID: 9, OwnerID: "o1", GuestCharge: 30 * capacityGiB},
		{ID: 10, OwnerID: "o1", GuestCharge: 30 * capacityGiB},
		{ID: 11, GuestCharge: 3 * capacityGiB},
	}

	now := []MemoryEntry{
		{ID: 1, OwnerID: "o1", GuestCharge: 30 * capacityGiB},
		{ID: 2, OwnerID: "o2", GuestCharge: 10 * capacityGiB},
		{ID: 3, OwnerID: "o3", GuestCharge: 5 * capacityGiB},
		{ID: 4, OwnerID: "o4", GuestCharge: 6 * capacityGiB},
		{ID: 5, GuestCharge: 7 * capacityGiB},
		{ID: 6, OwnerID: "o1", GuestCharge: 5 * capacityGiB},
		{ID: 7, OwnerID: "o1", GuestCharge: 50 * capacityGiB},
		{ID: 8, GuestCharge: 5 * capacityGiB},
		{ID: 9, OwnerID: "o2", GuestCharge: 15 * capacityGiB},
		{ID: 10, OwnerID: "o4", GuestCharge: 40 * capacityGiB},
	}

	want := []CapacityObligation{
		// 1: the larger rest of its two reads on its member: 40 - 10.
		{Member: "a", ChargeBytes: 30 * capacityGiB},
		// 2: a stopped instance: the full charge on its member.
		{Member: "b", ChargeBytes: 10 * capacityGiB},
		// 3: two instances of one owner, 4: an instance on no readable member, 5: no owner: the full charge everywhere.
		{ChargeBytes: 5 * capacityGiB},
		{ChargeBytes: 6 * capacityGiB},
		{ChargeBytes: 7 * capacityGiB},
		// 6: the instance is allowed more than the entry needs: nothing.
		// 7: 20 everywhere in one read, 50 - 10 = 40 on a in the other: 20 everywhere and 20 more on a.
		{ChargeBytes: 20 * capacityGiB},
		{Member: "a", ChargeBytes: 20 * capacityGiB},
		// 8: no owner in both reads: the larger charge everywhere.
		{ChargeBytes: 60 * capacityGiB},
		// 9: on a member in each read: both members keep their rest.
		{Member: "a", ChargeBytes: 20 * capacityGiB},
		{Member: "b", ChargeBytes: 15 * capacityGiB},
		// 10: a charge everywhere larger than its rest on a member.
		{ChargeBytes: 40 * capacityGiB},
		// 11: an entry in one read only.
		{ChargeBytes: 3 * capacityGiB},
	}

	require.Equal(t, want, PendingCapacity(index, before, now))
	require.Equal(t, want, PendingCapacity(index, now, before))
}

func TestMemoryMayHold(t *testing.T) {
	for status, want := range map[api.MigrationStatusType]bool{
		api.MIGRATIONSTATUS_CREATING:          true,
		api.MIGRATIONSTATUS_BACKGROUND_IMPORT: true,
		api.MIGRATIONSTATUS_IDLE:              true,
		api.MIGRATIONSTATUS_WAITING_IMPORT:    true,
		api.MIGRATIONSTATUS_FINAL_IMPORT:      true,
		api.MIGRATIONSTATUS_POST_IMPORT:       true,
		api.MIGRATIONSTATUS_WORKER_DONE:       true,
		"a status of a later version":         true,
		api.MIGRATIONSTATUS_WAITING:           false,
		api.MIGRATIONSTATUS_BLOCKED:           false,
		api.MIGRATIONSTATUS_FINISHED:          false,
		api.MIGRATIONSTATUS_ERROR:             false,
		api.MIGRATIONSTATUS_CANCELED:          false,
	} {
		require.Equal(t, want, MemoryMayHold(QueueEntry{MigrationStatus: status}), status)
	}

	// A conflict holds only after its copy completed: the resolution goes on to the worker's end.
	require.False(t, MemoryMayHold(QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_CONFLICT, ImportStage: IMPORTSTAGE_FINAL}))
	require.True(t, MemoryMayHold(QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_CONFLICT, ImportStage: IMPORTSTAGE_COMPLETE}))
}

func TestMemoryNeedAndEntry(t *testing.T) {
	inst := Instance{Properties: api.InstanceProperties{InstancePropertiesConfigurable: api.InstancePropertiesConfigurable{Memory: 64 * capacityGiB}}}
	entry := QueueEntry{ID: 4, SecretToken: uuid.New(), InstanceUUID: uuid.New(), Placement: api.Placement{Running: true}}
	prepared := inst
	require.Equal(t, 67840*capacityMiB, MemoryNeed(entry, inst, prepared))

	// The override decides, as at the guest configuration.
	inst.Overrides.Memory = 16 * capacityGiB
	require.Equal(t, 18688*capacityMiB, MemoryNeed(entry, inst, prepared))

	// A guest that stays stopped needs the worker charge.
	entry.Placement.Running = false
	require.Equal(t, 6400*capacityMiB, MemoryNeed(entry, inst, prepared))

	owner, err := entry.OwnerID()
	require.NoError(t, err)
	require.Equal(t, MemoryEntry{ID: 4, OwnerID: owner, GuestCharge: 0, WorkerRule: 6400 * capacityMiB}, NewMemoryEntry(entry, inst))

	// An entry with no owner keeps its charge with no owner.
	require.Equal(t, MemoryEntry{ID: 5, WorkerRule: 6400 * capacityMiB}, NewMemoryEntry(QueueEntry{ID: 5}, inst))

	prepared.Properties.OS = "windows"
	require.Equal(t, 10496*capacityMiB, MemoryNeed(entry, inst, prepared))
	require.Equal(t, 10496*capacityMiB, MemoryNeed(entry, prepared, inst))
}

func TestTarget_ValidateMemoryCheck(t *testing.T) {
	validate := func(extra string) error {
		target := Target{Name: "one", TargetType: api.TARGETTYPE_INCUS, Properties: json.RawMessage(`{"endpoint": "endpoint.url", "connection_timeout": "10m"` + extra + `}`)}
		return target.Validate()
	}

	for _, extra := range []string{"", `, "capacity_check": ""`, `, "capacity_check": "enforce"`, `, "capacity_check": "off"`, `, "host_memory_reserve": 0`, `, "host_memory_reserve": 17179869184`, `, "host_memory_reserve": 9223372036854775807`} {
		require.NoError(t, validate(extra), extra)
	}

	for extra, want := range map[string]string{
		`, "capacity_check": "OFF"`:                    `capacity_check "OFF" must be "enforce" or "off"`,
		`, "capacity_check": "maybe"`:                  `capacity_check "maybe" must be "enforce" or "off"`,
		`, "host_memory_reserve": -1`:                  "host_memory_reserve -1 can not be negative",
		`, "host_memory_reserve": 1.5`:                 "Invalid properties for Incus type",
		`, "host_memory_reserve": "8"`:                 "Invalid properties for Incus type",
		`, "capacity_check": false`:                    "Invalid properties for Incus type",
		`, "host_memory_reserve": 1e30`:                "Invalid properties for Incus type",
		`, "host_memory_reserve": 9223372036854775808`: "Invalid properties for Incus type",
		`, "capacity_check": null`:                     "capacity_check must be a string",
		`, "host_memory_reserve": null`:                "host_memory_reserve must be an integer",
	} {
		err := validate(extra)
		var verr ErrValidation
		require.ErrorAs(t, err, &verr, extra)
		require.ErrorContains(t, err, want, extra)
	}
}

// The two settings survive the setters that rebuild the properties of a target.
func TestTargetMemorySettingsRoundTrip(t *testing.T) {
	tgt := Target{
		Name:       "one",
		TargetType: api.TARGETTYPE_INCUS,
		Properties: json.RawMessage(`{"endpoint":"endpoint.url","connection_timeout":"10m","capacity_check":"off","host_memory_reserve":17179869184}`),
	}

	require.NoError(t, tgt.Validate())

	check := func() api.IncusProperties {
		var props api.IncusProperties
		require.NoError(t, json.Unmarshal(tgt.Properties, &props))
		require.Equal(t, CapacityCheckOff, props.CapacityCheck)
		require.Equal(t, int64(16<<30), props.HostMemoryReserve)
		return props
	}

	tgt.SetExternalConnectivityStatus(api.EXTERNALCONNECTIVITYSTATUS_OK)
	require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_OK, check().ConnectivityStatus)

	tgt.SetOIDCTokens(&oidc.Tokens[*oidc.IDTokenClaims]{})
	props := check()
	require.NotNil(t, props.OIDCTokens)
	require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_OK, props.ConnectivityStatus)
}

func TestWorkerMemoryLimit(t *testing.T) {
	for _, tc := range []struct {
		name       string
		os         string
		override   api.OSType
		background bool
		unverified bool
		limitGiB   int64
		chargeMiB  int64
	}{
		{"cold", "linux", "", false, false, 4, 6400},
		{"verified", "linux", "", true, false, 8, 10496},
		{"partly verified", "linux", "", true, true, 4, 6400},
		{"Windows", "windows", "", false, false, 8, 10496},
		{"Windows override", "linux", api.OSTYPE_WINDOWS, false, false, 8, 10496},
		{"Linux override", "windows", api.OSTYPE_LINUX, false, false, 4, 6400},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var inst Instance
			inst.Properties.OS = tc.os
			inst.Overrides.OSType = tc.override
			inst.Properties.BackgroundImport = tc.background
			inst.Properties.Disks = []api.InstancePropertiesDisk{
				{Supported: true, BackgroundImportVerified: true},
				{Supported: true, BackgroundImportVerified: !tc.unverified},
			}

			require.Equal(t, tc.limitGiB*capacityGiB, WorkerMemoryLimit(inst))
			require.Equal(t, tc.chargeMiB*capacityMiB, NewMemoryEntry(QueueEntry{}, inst).WorkerRule)
		})
	}
}

// memoryWorker is a VM of the owner "w" that is still a migration worker.
func memoryWorker(location string, limit string, stopped bool) MemoryInstance {
	return MemoryInstance{Type: MemoryInstanceVM, Location: location, Stopped: stopped, HasExpandedConfig: true, MemoryLimit: limit, HasWorkerDevice: true, OwnerID: "w"}
}

// pendingOf derives the commitments of the instances and returns the committed memory of the first member and the
// obligations of the entries.
func pendingOf(t *testing.T, snapshot TargetCapacitySnapshot, skipped []string, instances []MemoryInstance, reads ...[]MemoryEntry) (int64, []CapacityObligation) {
	t.Helper()

	committed, index, err := CommittedCapacity(snapshot, skipped, instances)
	require.NoError(t, err)

	return committed.Members[0].CommittedBytes, PendingCapacity(index, reads...)
}

// A parked worker keeps the memory that it needs when it starts again, also when the rule of its instance gives less
// now: run, park, run, with an 8 GiB worker and a guest that stays stopped.
func TestWorkerRunParkRun(t *testing.T) {
	snapshot := capacitySnapshot(capacityMember("a", 100, 0, capacityT0))
	for _, rule := range []int64{10496 * capacityMiB, 6400 * capacityMiB} {
		entry := []MemoryEntry{{ID: 1, OwnerID: "w", WorkerRule: rule}}
		for _, stopped := range []bool{false, true, false} {
			committed, pending := pendingOf(t, snapshot, nil, []MemoryInstance{memoryWorker("a", "8GiB", stopped)}, entry)
			if stopped {
				require.Zero(t, committed)
				require.Equal(t, []CapacityObligation{{Member: "a", ChargeBytes: 10496 * capacityMiB}}, pending)
			} else {
				require.Equal(t, 10496*capacityMiB, committed)
				require.Empty(t, pending)
			}
		}
	}
}

// The larger one of the rule and the limit of the parked worker counts.
func TestWorkerRuleDrift(t *testing.T) {
	snapshot := capacitySnapshot(capacityMember("a", 100, 0, capacityT0))

	_, pending := pendingOf(t, snapshot, nil, []MemoryInstance{memoryWorker("a", "4GiB", true)}, []MemoryEntry{{ID: 1, OwnerID: "w", WorkerRule: 10496 * capacityMiB}})
	require.Equal(t, []CapacityObligation{{Member: "a", ChargeBytes: 10496 * capacityMiB}}, pending)

	_, pending = pendingOf(t, snapshot, nil, []MemoryInstance{memoryWorker("a", "12GiB", true)}, []MemoryEntry{{ID: 1, OwnerID: "w", WorkerRule: 6400 * capacityMiB}})
	require.Equal(t, []CapacityObligation{{Member: "a", ChargeBytes: 14592 * capacityMiB}}, pending)

	// A parked 4 GiB worker with a 4 GiB rule needs exactly its own charge.
	committed, pending := pendingOf(t, snapshot, nil, []MemoryInstance{memoryWorker("a", "4GiB", true)}, []MemoryEntry{{ID: 1, OwnerID: "w", WorkerRule: 6400 * capacityMiB}})
	require.Zero(t, committed)
	require.Equal(t, []CapacityObligation{{Member: "a", ChargeBytes: 6400 * capacityMiB}}, pending)
}

// The worker evidence of an instance whose limit or kind is unknown is the largest worker; a running instance with an
// unknown limit still holds the target.
func TestWorkerLimitEvidence(t *testing.T) {
	snapshot := capacitySnapshot(capacityMember("a", 100, 0, capacityT0))
	entry := []MemoryEntry{{ID: 1, OwnerID: "w", WorkerRule: 6400 * capacityMiB}}
	fallback := []CapacityObligation{{Member: "a", ChargeBytes: 10496 * capacityMiB}}

	for _, limit := range []string{"", "lots"} {
		_, pending := pendingOf(t, snapshot, nil, []MemoryInstance{memoryWorker("a", limit, true)}, entry)
		require.Equal(t, fallback, pending, limit)
	}

	unknown := MemoryInstance{Type: MemoryInstanceVM, Location: "a", Stopped: true, OwnerID: "w"}
	_, pending := pendingOf(t, snapshot, nil, []MemoryInstance{unknown}, entry)
	require.Equal(t, fallback, pending)

	// A running worker with no limit runs with the Incus default: 3328 MiB committed, the rest of the 8 GiB rule pending.
	committed, index, err := CommittedCapacity(snapshot, nil, []MemoryInstance{memoryWorker("a", "", false)})
	require.NoError(t, err)
	require.Equal(t, 3328*capacityMiB, committed.Members[0].CommittedBytes)
	require.Equal(t, 3328*capacityMiB, index.owners["w"].workerMax)

	pending = PendingCapacity(index, []MemoryEntry{{ID: 1, OwnerID: "w", WorkerRule: 10496 * capacityMiB}})
	require.Equal(t, []CapacityObligation{{Member: "a", ChargeBytes: 7 * capacityGiB}}, pending)

	for _, instance := range []MemoryInstance{memoryWorker("a", "lots", false), {Type: MemoryInstanceVM, Location: "a", HasWorkerDevice: true, OwnerID: "w"}} {
		_, _, err := CommittedCapacity(snapshot, nil, []MemoryInstance{instance})
		require.Error(t, err)
	}
}

// A converted guest needs only its own charge, also 0 for a guest that stays stopped.
func TestConvertedGuestCharge(t *testing.T) {
	snapshot := capacitySnapshot(capacityMember("a", 100, 0, capacityT0))
	guest := func(limit string, stopped bool) MemoryInstance {
		return MemoryInstance{Type: MemoryInstanceVM, Location: "a", Stopped: stopped, HasExpandedConfig: true, MemoryLimit: limit, OwnerID: "g"}
	}

	committed, pending := pendingOf(t, snapshot, nil, []MemoryInstance{guest("64GiB", true)}, []MemoryEntry{{ID: 1, OwnerID: "g", WorkerRule: 10496 * capacityMiB}})
	require.Zero(t, committed)
	require.Empty(t, pending)

	_, pending = pendingOf(t, snapshot, nil, []MemoryInstance{guest("64GiB", true)}, []MemoryEntry{{ID: 1, OwnerID: "g", GuestCharge: 67840 * capacityMiB, WorkerRule: 10496 * capacityMiB}})
	require.Equal(t, []CapacityObligation{{Member: "a", ChargeBytes: 67840 * capacityMiB}}, pending)

	committed, pending = pendingOf(t, snapshot, nil, []MemoryInstance{guest("1GiB", false)}, []MemoryEntry{{ID: 1, OwnerID: "g", GuestCharge: 3328 * capacityMiB, WorkerRule: 10496 * capacityMiB}})
	require.Equal(t, 3328*capacityMiB, committed)
	require.Empty(t, pending)

	// A rendered VM whose own devices the target did not return may still be a worker: it is not a converted guest.
	unknown := guest("64GiB", true)
	unknown.DevicesUnknown = true
	_, pending = pendingOf(t, snapshot, nil, []MemoryInstance{unknown}, []MemoryEntry{{ID: 1, OwnerID: "g", WorkerRule: 6400 * capacityMiB}})
	require.Equal(t, []CapacityObligation{{Member: "a", ChargeBytes: 10496 * capacityMiB}}, pending)
}

// An owner that is not joined keeps the largest worker memory of its instances on every member, with no credit.
func TestUnresolvedOwnerWorkerEvidence(t *testing.T) {
	snapshot := capacitySnapshot(capacityMember("a", 100, 0, capacityT0))
	parked := memoryWorker("a", "8GiB", true)
	container := MemoryInstance{Type: MemoryInstanceContainer, Location: "a", HasExpandedConfig: true, OwnerID: "w"}
	entry := []MemoryEntry{{ID: 1, OwnerID: "w", WorkerRule: 6400 * capacityMiB}}
	everywhere := []CapacityObligation{{ChargeBytes: 10496 * capacityMiB}}

	for _, instances := range [][]MemoryInstance{{parked, container}, {container, parked}} {
		_, pending := pendingOf(t, snapshot, nil, instances, entry)
		require.Equal(t, everywhere, pending)
	}

	unlocated := parked
	unlocated.Location = "x"
	_, pending := pendingOf(t, snapshot, nil, []MemoryInstance{unlocated}, entry)
	require.Equal(t, everywhere, pending)

	skipped := parked
	skipped.Location = "s"
	_, pending = pendingOf(t, snapshot, []string{"s"}, []MemoryInstance{skipped}, entry)
	require.Equal(t, everywhere, pending)

	skipped.MemoryLimit = "12GiB"
	_, pending = pendingOf(t, snapshot, []string{"s"}, []MemoryInstance{skipped}, entry)
	require.Equal(t, []CapacityObligation{{ChargeBytes: 14592 * capacityMiB}}, pending)

	// A skipped running worker without expanded configuration has no readable limit.
	skipped = MemoryInstance{Type: MemoryInstanceVM, Location: "s", HasWorkerDevice: true, OwnerID: "w"}
	_, pending = pendingOf(t, snapshot, []string{"s"}, []MemoryInstance{skipped}, entry)
	require.Equal(t, everywhere, pending)

	// A running worker at an unknown location commits its charge on every member and keeps it as evidence.
	committed, pending := pendingOf(t, snapshot, nil, []MemoryInstance{memoryWorker("x", "12GiB", false)}, entry)
	require.Equal(t, 14592*capacityMiB, committed)
	require.Equal(t, []CapacityObligation{{ChargeBytes: 14592 * capacityMiB}}, pending)

	// No worker evidence: the rule only.
	_, pending = pendingOf(t, snapshot, nil, []MemoryInstance{parked}, []MemoryEntry{{ID: 1, OwnerID: "none", WorkerRule: 6400 * capacityMiB}})
	require.Equal(t, []CapacityObligation{{ChargeBytes: 6400 * capacityMiB}}, pending)

	// Two workers of one owner: the larger one, in either order.
	small, large := memoryWorker("a", "4GiB", true), memoryWorker("a", "12GiB", true)
	for _, instances := range [][]MemoryInstance{{small, large}, {large, small}} {
		_, pending = pendingOf(t, snapshot, nil, instances, entry)
		require.Equal(t, []CapacityObligation{{ChargeBytes: 14592 * capacityMiB}}, pending)
	}
}

// A percentage limit uses the total of the member; at an unknown location the largest member decides, on a skipped
// member (no total) the largest worker.
func TestWorkerPercentageEvidence(t *testing.T) {
	snapshot := capacitySnapshot(capacityMember("a", 100, 0, capacityT0), capacityMember("b", 200, 0, capacityT0))
	entry := []MemoryEntry{{ID: 1, OwnerID: "w", WorkerRule: 6400 * capacityMiB}}

	_, pending := pendingOf(t, snapshot, nil, []MemoryInstance{memoryWorker("x", "10%", true)}, entry)
	require.Equal(t, []CapacityObligation{{ChargeBytes: 22784 * capacityMiB}}, pending)

	// The largest member still decides when it comes first.
	snapshot.Members[0], snapshot.Members[1] = snapshot.Members[1], snapshot.Members[0]
	_, pending = pendingOf(t, snapshot, nil, []MemoryInstance{memoryWorker("x", "10%", true)}, entry)
	require.Equal(t, []CapacityObligation{{ChargeBytes: 22784 * capacityMiB}}, pending)

	// A known location uses its own member's total.
	_, pending = pendingOf(t, snapshot, nil, []MemoryInstance{memoryWorker("a", "10%", true)}, entry)
	require.Equal(t, []CapacityObligation{{Member: "a", ChargeBytes: 12544 * capacityMiB}}, pending)

	_, pending = pendingOf(t, snapshot, []string{"s"}, []MemoryInstance{memoryWorker("s", "10%", true)}, entry)
	require.Equal(t, []CapacityObligation{{ChargeBytes: 10496 * capacityMiB}}, pending)
}

// A conflict after a complete copy holds, and its parked worker keeps its worker memory.
func TestCompletedConflictWorkerCharge(t *testing.T) {
	require.True(t, MemoryMayHold(QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_CONFLICT, ImportStage: IMPORTSTAGE_COMPLETE}))
	require.False(t, MemoryMayHold(QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_CONFLICT, ImportStage: IMPORTSTAGE_BACKGROUND}))

	snapshot := capacitySnapshot(capacityMember("a", 100, 0, capacityT0))
	_, pending := pendingOf(t, snapshot, nil, []MemoryInstance{memoryWorker("a", "8GiB", true)}, []MemoryEntry{{ID: 1, OwnerID: "w"}})
	require.Equal(t, []CapacityObligation{{Member: "a", ChargeBytes: 10496 * capacityMiB}}, pending)
}

// Each read is joined on its own, and the larger obligation of the two reads counts, in either order.
func TestPendingWorkerObservations(t *testing.T) {
	warm := []MemoryEntry{{ID: 1, OwnerID: "none", WorkerRule: 10496 * capacityMiB}}
	cold := []MemoryEntry{{ID: 1, OwnerID: "none", WorkerRule: 6400 * capacityMiB}}
	check := func(index MemoryIndex, wantMiB int64) {
		t.Helper()
		want := []CapacityObligation{{ChargeBytes: wantMiB * capacityMiB}}
		require.Equal(t, want, PendingCapacity(index, warm, cold))
		require.Equal(t, want, PendingCapacity(index, cold, warm))
	}

	check(MemoryIndex{}, 10496)

	// Only the read that joins the converted VM drops its worker charge.
	index := MemoryIndex{owners: map[string]memoryOwner{"converted": {member: "a", count: 1, converted: true}}}
	cold[0].OwnerID = "converted"
	check(index, 10496)
	cold[0].OwnerID = "owner"
	warm[0].OwnerID = "converted"
	check(index, 6400)
}
