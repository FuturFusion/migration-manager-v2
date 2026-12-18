package api

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"
	incusAPI "github.com/lxc/incus/v7/shared/api"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/queue"
	"github.com/FuturFusion/migration-manager/internal/transaction"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// refusingNetworks refuses the creation of the chosen networks and records every creation.
type refusingNetworks struct {
	migration.NetworkService
	refuse  map[string]bool
	creates []string
}

func (s *refusingNetworks) Create(ctx context.Context, n migration.Network) (migration.Network, error) {
	s.creates = append(s.creates, n.SourceSpecificID)
	if s.refuse[n.SourceSpecificID] {
		return migration.Network{}, errors.New("network write refused")
	}

	return s.NetworkService.Create(ctx, n)
}

// refusingInstances refuses the record writes of the chosen entries and records every write.
type refusingInstances struct {
	migration.InstanceService
	refuse  map[uuid.UUID]bool
	updates []uuid.UUID
}

func (s *refusingInstances) Update(ctx context.Context, inst *migration.Instance, allowWhileMigrating bool) error {
	s.updates = append(s.updates, inst.UUID)
	// A refusal of the service that has the type of a validation error is still not a refused record.
	if s.refuse[inst.UUID] {
		return migration.NewValidationErrf("instance write refused")
	}

	return s.InstanceService.Update(ctx, inst, allowWhileMigrating)
}

// refusingQueue refuses the status or placement writes of the chosen entries and records every status write.
// beforePlacement, when set, runs in a refused placement write before it fails.
type refusingQueue struct {
	migration.QueueService
	refuseStatus    map[uuid.UUID]bool
	refusePlacement map[uuid.UUID]bool
	statuses        []uuid.UUID
	beforePlacement func(ctx context.Context)
}

func (s *refusingQueue) UpdateStatusByUUID(ctx context.Context, id uuid.UUID, status api.MigrationStatusType, message string, stage migration.ImportStage, window *string) (*migration.QueueEntry, error) {
	s.statuses = append(s.statuses, id)
	if s.refuseStatus[id] {
		return nil, errors.New("status write refused")
	}

	return s.QueueService.UpdateStatusByUUID(ctx, id, status, message, stage, window)
}

func (s *refusingQueue) UpdatePlacementByUUID(ctx context.Context, id uuid.UUID, placement api.Placement) (*migration.QueueEntry, error) {
	if s.refusePlacement[id] {
		if s.beforePlacement != nil {
			s.beforePlacement(ctx)
		}

		return nil, errors.New("placement write refused")
	}

	return s.QueueService.UpdatePlacementByUUID(ctx, id, placement)
}

// placementNetworks records the network UUIDs that each placement computation gets.
type placementNetworks struct {
	migration.BatchService
	seen []uuid.UUID
}

func (s *placementNetworks) DeterminePlacement(ctx context.Context, inst migration.Instance, used migration.Networks, batch migration.Batch, windows migration.Windows) (*api.Placement, error) {
	for _, n := range used {
		s.seen = append(s.seen, n.UUID)
	}

	return s.BatchService.DeterminePlacement(ctx, inst, used, batch, windows)
}

type refusals struct {
	networks  *refusingNetworks
	instances *refusingInstances
	queue     *refusingQueue
}

// refuseWrites puts the refusing services in front of the services of the daemon.
func refuseWrites(f *watchdogFixture) refusals {
	r := refusals{
		networks:  &refusingNetworks{NetworkService: f.d.network, refuse: map[string]bool{}},
		instances: &refusingInstances{InstanceService: f.d.instance, refuse: map[uuid.UUID]bool{}},
		queue:     &refusingQueue{QueueService: f.d.queue, refuseStatus: map[uuid.UUID]bool{}, refusePlacement: map[uuid.UUID]bool{}},
	}

	f.d.network, f.d.instance, f.d.queue = r.networks, r.instances, r.queue
	return r
}

// nicVM returns the inventory record of the VM of id with the source VM off and one new NIC per network ID. Each NIC
// gets the hardware address 00:16:3e:00:<vm>:<index> and no network UUID yet.
func nicVM(state queue.BatchMigrationState, id uuid.UUID, vm int, networks ...string) migration.Instance {
	inst := stopped(state, id)
	inst.Properties.NICs = make([]api.InstancePropertiesNIC, 0, len(networks))
	for i, n := range networks {
		inst.Properties.NICs = append(inst.Properties.NICs, api.InstancePropertiesNIC{SourceSpecificID: n, HardwareAddress: fmt.Sprintf("00:16:3e:00:%02x:%02x", vm, i), Location: n})
	}

	return inst
}

// mapNICs stores a placement on the target network "stored-net" for every NIC of inst.
func mapNICs(t *testing.T, f *watchdogFixture, inst migration.Instance) {
	t.Helper()

	q := f.entry(t, inst.UUID)
	if q.Placement.Networks == nil {
		q.Placement.Networks = map[string]api.NetworkPlacement{}
	}

	for _, nic := range inst.Properties.NICs {
		q.Placement.Networks[nic.HardwareAddress] = api.NetworkPlacement{Network: "stored-net", NICType: api.INCUSNICTYPE_MANAGED}
	}

	require.NoError(t, f.d.queue.Update(t.Context(), q))
	f.details.NetworksByProject = map[string][]incusAPI.Network{"default": {{Name: "stored-net", Managed: true, Type: "bridge"}, {Name: "computed-net", Managed: true, Type: "bridge"}}}
}

// sourceNetwork1 is the inventory record of the source network "network-1" of source src.
func sourceNetwork1(src string) migration.Network {
	return migration.Network{Type: api.NETWORKTYPE_VMWARE_STANDARD, SourceSpecificID: "network-1", Location: "path/to/network-1", Source: src}
}

// runningState reads the state of the running batches again, after a test changed the stored entries.
func runningState(t *testing.T, f *watchdogFixture) queue.BatchMigrationState {
	t.Helper()

	state, err := f.d.queueHandler.GetMigrationState(t.Context(), api.BATCHSTATUS_RUNNING, api.MIGRATIONSTATUS_WORKER_DONE)
	require.NoError(t, err)
	return state
}

func storedRecord(t *testing.T, f *watchdogFixture, id uuid.UUID) migration.Instance {
	t.Helper()

	inst, err := f.d.instance.GetByUUID(t.Context(), id)
	require.NoError(t, err)
	return *inst
}

// storedNetwork1 returns the stored network records of the source network "network-1".
func storedNetwork1(t *testing.T, f *watchdogFixture) migration.Networks {
	t.Helper()

	all, err := f.d.network.GetAll(t.Context())
	require.NoError(t, err)
	return slices.DeleteFunc(all, func(n migration.Network) bool { return n.SourceSpecificID != "network-1" })
}

func inPass(state queue.BatchMigrationState, id uuid.UUID) bool {
	_, ok := state["b1"].QueueEntries[id]
	return ok
}

// sortedPair returns vm1 and vm2 in the order in which the final checks store them.
func sortedPair(f *watchdogFixture) (uuid.UUID, uuid.UUID) {
	if slices.Compare(f.vm1[:], f.vm2[:]) < 0 {
		return f.vm1, f.vm2
	}

	return f.vm2, f.vm1
}

// The first network of a source with no stored networks gets a record, once, also when two VMs use it; both NICs
// refer to it, and both entries finish their checks (#416).
func TestFinalChecksNewNetworkOfASourceWithoutNetworks(t *testing.T) {
	f, state := finishedEntries(t, false, 2)
	require.Empty(t, storedNetwork1(t, f))
	vm1 := nicVM(state, f.vm1, 1, "network-1")
	vm2 := nicVM(state, f.vm2, 2, "network-1")
	mapNICs(t, f, vm1)
	mapNICs(t, f, vm2)
	state = runningState(t, f)
	useFinalChecksSource(t, &finalChecksSource{vms: migration.Instances{vm1, vm2}, networks: migration.Networks{sourceNetwork1("src")}})
	placements := &placementNetworks{BatchService: f.d.batch}
	f.d.batch = placements

	require.NoError(t, f.d.finalSourceAndTargetChecks(t.Context(), state))
	networks := storedNetwork1(t, f)
	require.Len(t, networks, 1)

	// Both placement computations got the provisional UUID that the record was created with.
	require.Equal(t, []uuid.UUID{networks[0].UUID, networks[0].UUID}, placements.seen)
	for _, id := range []uuid.UUID{f.vm1, f.vm2} {
		require.Equal(t, api.MIGRATIONSTATUS_WORKER_DONE, storedEntry(t, f, id).MigrationStatus)
		require.Equal(t, networks[0].UUID, storedRecord(t, f, id).Properties.NICs[0].UUID)
		require.True(t, inPass(state, id))
		require.Equal(t, networks[0].UUID, state["b1"].Instances[id].Properties.NICs[0].UUID)
	}
}

// The same network ID on two sources is two networks: each gets its own record, and each NIC refers to the record of
// its own source.
func TestFinalChecksSameNetworkIDOnTwoSources(t *testing.T) {
	f, _ := finishedEntries(t, false, 2)
	ctx := t.Context()
	src, err := f.d.source.GetByName(ctx, "src")
	require.NoError(t, err)
	src.ID = 0
	src.Name = "src2"
	_, err = f.d.source.Create(ctx, *src)
	require.NoError(t, err)
	record := storedRecord(t, f, f.vm2)
	record.Source = "src2"
	require.NoError(t, f.d.instance.Update(ctx, &record, true))

	state := runningState(t, f)
	vm1 := nicVM(state, f.vm1, 1, "network-1")
	vm2 := nicVM(state, f.vm2, 2, "network-1")
	require.Equal(t, "src2", vm2.Source)
	mapNICs(t, f, vm1)
	mapNICs(t, f, vm2)
	state = runningState(t, f)
	useFinalChecksSource(t, &finalChecksSource{vms: migration.Instances{vm1, vm2}, networks: migration.Networks{sourceNetwork1("src"), sourceNetwork1("src2")}})

	require.NoError(t, f.d.finalSourceAndTargetChecks(ctx, state))
	networks := storedNetwork1(t, f)
	require.Len(t, networks, 2)
	require.NotEqual(t, networks[0].UUID, networks[1].UUID)
	for _, n := range networks {
		id := f.vm1
		if n.Source == "src2" {
			id = f.vm2
		}

		require.Equal(t, n.UUID, storedRecord(t, f, id).Properties.NICs[0].UUID, n.Source)
	}
}

// A network record that a failed entry created is rolled back with that entry: an entry that needs the same network
// later in the pass creates it, and an entry that needed it earlier keeps its record (#416).
func TestFinalChecksRolledBackNetworkIsCreatedAgain(t *testing.T) {
	for _, failFirst := range []bool{true, false} {
		t.Run(fmt.Sprintf("failing entry stored first: %v", failFirst), func(t *testing.T) {
			f, state := finishedEntries(t, false, 2)
			vm1 := nicVM(state, f.vm1, 1, "network-1")
			vm2 := nicVM(state, f.vm2, 2, "network-1")
			mapNICs(t, f, vm1)
			mapNICs(t, f, vm2)
			state = runningState(t, f)
			useFinalChecksSource(t, &finalChecksSource{vms: migration.Instances{vm1, vm2}, networks: migration.Networks{sourceNetwork1("src")}})

			failing, healthy := sortedPair(f)
			if !failFirst {
				failing, healthy = healthy, failing
			}

			r := refuseWrites(f)
			r.instances.refuse[failing] = true

			require.NoError(t, f.d.finalSourceAndTargetChecks(t.Context(), state))
			networks := storedNetwork1(t, f)
			require.Len(t, networks, 1)
			require.Equal(t, networks[0].UUID, storedRecord(t, f, healthy).Properties.NICs[0].UUID)
			require.True(t, inPass(state, healthy))
			require.Empty(t, storedRecord(t, f, failing).Properties.NICs)
			require.Equal(t, api.MIGRATIONSTATUS_WORKER_DONE, storedEntry(t, f, failing).MigrationStatus)
			require.False(t, inPass(state, failing))
		})
	}
}

// A failed write of one entry concerns that entry only: all its writes are rolled back, it waits for a later pass,
// and the other entry is stored and stays in the pass (#416).
func TestFinalChecksWriteFailureConcernsItsEntry(t *testing.T) {
	// sameDestination makes the stored destination of id the one that the batch computes, so that only the network
	// mappings can change.
	sameDestination := func(t *testing.T, f *watchdogFixture, id uuid.UUID) {
		t.Helper()

		q := f.entry(t, id)
		q.Placement.TargetName = "default"
		q.Placement.StoragePools = map[string]string{}
		require.NoError(t, f.d.queue.Update(t.Context(), q))
		f.details.Name = "default"
	}

	// storedNIC gives the stored record of id and its inventory record one NIC on the stored network "network-1", which
	// the batch now maps to "computed-net".
	storedNIC := func(t *testing.T, f *watchdogFixture, state queue.BatchMigrationState, id uuid.UUID, vm int) migration.Instance {
		t.Helper()

		networks := storedNetwork1(t, f)
		if len(networks) == 0 {
			network, err := f.d.network.Create(t.Context(), migration.Network{
				UUID:             uuid.New(),
				Type:             api.NETWORKTYPE_VMWARE_STANDARD,
				SourceSpecificID: "network-1",
				Location:         "path/to/network-1",
				Source:           "src",
				Overrides:        api.NetworkPlacement{Network: "computed-net", NICType: api.INCUSNICTYPE_MANAGED},
			})
			require.NoError(t, err)
			networks = migration.Networks{network}
		}

		inst := nicVM(state, id, vm, "network-1")
		inst.Properties.NICs[0].UUID = networks[0].UUID
		record := storedRecord(t, f, id)
		record.Properties.NICs = inst.Properties.NICs
		require.NoError(t, f.d.instance.Update(t.Context(), &record, true))
		mapNICs(t, f, inst)
		sameDestination(t, f, id)
		return inst
	}

	tests := []struct {
		name    string
		running bool
		// txStatus is the stored status of vm1 inside the transaction when its placement write is refused.
		txStatus api.MigrationStatusType
		prepare  func(t *testing.T, f *watchdogFixture, state queue.BatchMigrationState, r refusals) migration.Instances
	}{
		{
			name: "network record",
			prepare: func(t *testing.T, f *watchdogFixture, state queue.BatchMigrationState, r refusals) migration.Instances {
				t.Helper()

				vm1 := nicVM(state, f.vm1, 1, "network-1")
				mapNICs(t, f, vm1)
				r.networks.refuse["network-1"] = true
				return migration.Instances{vm1, stopped(state, f.vm2)}
			},
		},
		{
			name: "instance record",
			prepare: func(t *testing.T, f *watchdogFixture, state queue.BatchMigrationState, r refusals) migration.Instances {
				t.Helper()

				vm1 := nicVM(state, f.vm1, 1, "network-1")
				mapNICs(t, f, vm1)
				r.instances.refuse[f.vm1] = true
				return migration.Instances{vm1, stopped(state, f.vm2)}
			},
		},
		{
			name: "status after the network and the record",
			prepare: func(t *testing.T, f *watchdogFixture, state queue.BatchMigrationState, r refusals) migration.Instances {
				t.Helper()

				vm1 := nicVM(state, f.vm1, 1, "network-1")
				vm1.Properties.Name = "vm1-renamed"
				mapNICs(t, f, vm1)
				r.queue.refuseStatus[f.vm1] = true
				return migration.Instances{vm1, stopped(state, f.vm2)}
			},
		},
		{
			name:     "placement after the record",
			txStatus: api.MIGRATIONSTATUS_WORKER_DONE,
			prepare: func(t *testing.T, f *watchdogFixture, state queue.BatchMigrationState, r refusals) migration.Instances {
				t.Helper()

				// vm1 still has the old mapping, so its record and its placement change; vm2 has the new one, so only
				// its record changes.
				vm1 := storedNIC(t, f, state, f.vm1, 1)
				vm2 := storedNIC(t, f, state, f.vm2, 2)
				q := f.entry(t, f.vm2)
				q.Placement.Networks[vm2.Properties.NICs[0].HardwareAddress] = api.NetworkPlacement{Network: "computed-net", NICType: api.INCUSNICTYPE_MANAGED}
				require.NoError(t, f.d.queue.Update(t.Context(), q))
				r.queue.refusePlacement[f.vm1] = true
				return migration.Instances{vm1, vm2}
			},
		},
		{
			name:     "placement after the record and the status",
			txStatus: api.MIGRATIONSTATUS_CONFLICT,
			prepare: func(t *testing.T, f *watchdogFixture, state queue.BatchMigrationState, r refusals) migration.Instances {
				t.Helper()

				// The target has no network "computed-net": vm1 gets a CONFLICT with its new record and its new
				// placement, so all three writes run.
				vm1 := storedNIC(t, f, state, f.vm1, 1)
				sameDestination(t, f, f.vm2)
				f.details.NetworksByProject = map[string][]incusAPI.Network{"default": {{Name: "stored-net", Managed: true, Type: "bridge"}}}
				r.queue.refusePlacement[f.vm1] = true
				return migration.Instances{vm1, stopped(state, f.vm2)}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f, state := finishedEntries(t, tc.running, 2)
			r := refuseWrites(f)
			inventory := tc.prepare(t, f, state, r)
			state = runningState(t, f)
			beforeRecord := storedRecord(t, f, f.vm1)
			beforeEntry := storedEntry(t, f, f.vm1)

			// While the refused placement write runs, the earlier writes of its entry are in the open transaction, and
			// nothing is published into the shared state yet.
			inState := state["b1"].Instances[f.vm1]
			inStateEntry := state["b1"].QueueEntries[f.vm1]
			probed := false
			r.queue.beforePlacement = func(ctx context.Context) {
				probed = true
				require.True(t, transaction.InTransaction(ctx))
				record, err := f.d.instance.GetByUUID(ctx, f.vm1)
				require.NoError(t, err)
				require.False(t, record.Properties.Running)
				entry, err := f.d.queue.GetByInstanceUUID(ctx, f.vm1)
				require.NoError(t, err)
				require.Equal(t, tc.txStatus, entry.MigrationStatus)
				require.Equal(t, inState, state["b1"].Instances[f.vm1])
				require.Equal(t, inStateEntry, state["b1"].QueueEntries[f.vm1])
			}

			useFinalChecksSource(t, &finalChecksSource{vms: inventory, networks: migration.Networks{sourceNetwork1("src")}})
			before := len(storedNetwork1(t, f))

			require.NoError(t, f.d.finalSourceAndTargetChecks(t.Context(), state))
			require.Equal(t, len(r.queue.refusePlacement) > 0, probed)

			// vm1: nothing of its outcome is stored, and it waits for a later pass.
			require.Equal(t, beforeRecord.Properties, storedRecord(t, f, f.vm1).Properties)
			after := storedEntry(t, f, f.vm1)
			require.Equal(t, beforeEntry.MigrationStatus, after.MigrationStatus)
			require.Equal(t, beforeEntry.MigrationStatusMessage, after.MigrationStatusMessage)
			require.Equal(t, beforeEntry.Placement, after.Placement)
			require.Len(t, storedNetwork1(t, f), before)
			require.False(t, inPass(state, f.vm1))

			// vm2: its record is stored, and it stays in the pass.
			require.False(t, storedRecord(t, f, f.vm2).Properties.Running)
			require.Equal(t, api.MIGRATIONSTATUS_WORKER_DONE, storedEntry(t, f, f.vm2).MigrationStatus)
			require.True(t, inPass(state, f.vm2))
		})
	}
}

// A record that the instance validation refuses keeps the decided outcome of its entry, as a status only; a success
// becomes a CONFLICT with the reason. The entry is not configured in this pass, and a stored rename ERROR still asks
// for the guarded start of its source VM (#416).
func TestFinalChecksRefusedRecord(t *testing.T) {
	renamed := "Instance source name has changed (expected \"vm1\", found \"vm1-renamed\"). "
	tests := []struct {
		name         string
		running      bool
		change       func(inst *migration.Instance)
		unmapped     bool
		noWorker     bool
		refuseStatus bool
		wantStatus   api.MigrationStatusType
		wantPrefix   string
		wantSuffix   string
		wantStarts   int
	}{
		{name: "checks passed", wantStatus: api.MIGRATIONSTATUS_CONFLICT, wantPrefix: "The final checks could not store this VM: Instance NIC \"network-x\" has empty UUID. The source VM is off"},
		{name: "placement refused", unmapped: true, wantStatus: api.MIGRATIONSTATUS_CONFLICT, wantPrefix: "Instance can no longer be placed on the target: No network placement found"},
		{
			name: "disks changed",
			change: func(inst *migration.Instance) {
				inst.Properties.Disks = append(inst.Properties.Disks, api.InstancePropertiesDisk{Name: "extra"})
			},
			wantStatus: api.MIGRATIONSTATUS_ERROR,
			wantPrefix: "Instance source disks have changed",
		},
		{
			name:       "renamed, started again",
			running:    true,
			change:     func(inst *migration.Instance) { inst.Properties.Name = "vm1-renamed" },
			wantStatus: api.MIGRATIONSTATUS_ERROR,
			wantPrefix: renamed,
			wantSuffix: "The source VM was started again.",
			wantStarts: 1,
		},
		{
			name:       "renamed, target not confirmed",
			running:    true,
			change:     func(inst *migration.Instance) { inst.Properties.Name = "vm1-renamed" },
			noWorker:   true,
			wantStatus: api.MIGRATIONSTATUS_ERROR,
			wantPrefix: renamed,
			wantSuffix: finalUnconfirmedTarget,
		},
		{
			name:         "renamed, outcome not stored",
			running:      true,
			change:       func(inst *migration.Instance) { inst.Properties.Name = "vm1-renamed" },
			refuseStatus: true,
			wantStatus:   api.MIGRATIONSTATUS_WORKER_DONE,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f, state := finishedEntries(t, tc.running, 2)
			vm1 := nicVM(state, f.vm1, 1, "network-x")
			if !tc.unmapped {
				mapNICs(t, f, vm1)
			}

			if tc.change != nil {
				tc.change(&vm1)
			}

			target := &renameTarget{vms: map[string]*incusAPI.Instance{"vm1": workerTargetVM(t, f, f.vm1, state["b1"].Instances[f.vm1])}}
			if tc.noWorker {
				target.vms = map[string]*incusAPI.Instance{}
			}

			useRenameTarget(t, f, target)
			state = runningState(t, f)
			before := storedRecord(t, f, f.vm1)
			r := refuseWrites(f)
			r.queue.refuseStatus[f.vm1] = tc.refuseStatus

			// The source does not return network-x: the NIC of vm1 has no network record.
			src := &finalChecksSource{vms: migration.Instances{vm1, stopped(state, f.vm2)}}
			useFinalChecksSource(t, src)

			require.NoError(t, f.d.finalSourceAndTargetChecks(t.Context(), state))
			after := storedEntry(t, f, f.vm1)
			require.Equal(t, tc.wantStatus, after.MigrationStatus)
			require.True(t, strings.HasPrefix(after.MigrationStatusMessage, tc.wantPrefix), after.MigrationStatusMessage)
			require.True(t, strings.HasSuffix(after.MigrationStatusMessage, tc.wantSuffix), after.MigrationStatusMessage)
			require.Equal(t, before.Properties, storedRecord(t, f, f.vm1).Properties)
			require.Len(t, src.powerOns, tc.wantStarts)
			require.False(t, inPass(state, f.vm1))
			require.NotContains(t, r.instances.updates, f.vm1)

			// The other entry is stored and stays in the pass.
			require.False(t, storedRecord(t, f, f.vm2).Properties.Running)
			require.True(t, inPass(state, f.vm2))
		})
	}
}

// The fallback of a refused record does not write over an entry that changed during the pass.
func TestFinalChecksFallbackKeepsAChangedEntry(t *testing.T) {
	f, state := finishedEntries(t, false, 1)
	vm1 := nicVM(state, f.vm1, 1, "network-x")
	mapNICs(t, f, vm1)
	state = runningState(t, f)

	// The stored entry changes after the pass read it.
	q := storedEntry(t, f, f.vm1)
	_, err := f.d.queue.UpdateStatusByUUID(t.Context(), f.vm1, api.MIGRATIONSTATUS_ERROR, "changed meanwhile", q.ImportStage, q.GetWindowName())
	require.NoError(t, err)
	useFinalChecksSource(t, &finalChecksSource{vms: migration.Instances{vm1}})

	require.NoError(t, f.d.finalSourceAndTargetChecks(t.Context(), state))
	after := storedEntry(t, f, f.vm1)
	require.Equal(t, api.MIGRATIONSTATUS_ERROR, after.MigrationStatus)
	require.Equal(t, "changed meanwhile", after.MigrationStatusMessage)
	require.False(t, inPass(state, f.vm1))
}

// A renamed source VM whose outcome could not be stored is not started; another renamed source VM of the same pass
// whose outcome is stored is (#416).
func TestFinalChecksUnstoredRenameDoesNotStart(t *testing.T) {
	f, state := finishedEntries(t, true, 2)
	r := &renameTarget{vms: map[string]*incusAPI.Instance{}}
	inventory := make(migration.Instances, 0, 2)
	for _, id := range []uuid.UUID{f.vm1, f.vm2} {
		inst := state["b1"].Instances[id]
		r.vms[inst.GetName()] = workerTargetVM(t, f, id, inst)
		renamed := stopped(state, id)
		renamed.Properties.Name = inst.GetName() + "-renamed"
		inventory = append(inventory, renamed)
	}

	useRenameTarget(t, f, r)
	src := &finalChecksSource{vms: inventory}
	useFinalChecksSource(t, src)
	refuseWrites(f).queue.refuseStatus[f.vm1] = true

	require.NoError(t, f.d.finalSourceAndTargetChecks(t.Context(), state))
	require.Equal(t, []uuid.UUID{f.vm2}, src.powerOns)
	require.Equal(t, api.MIGRATIONSTATUS_WORKER_DONE, storedEntry(t, f, f.vm1).MigrationStatus)
	require.Equal(t, "vm1", storedRecord(t, f, f.vm1).GetName())
	require.True(t, strings.HasSuffix(storedEntry(t, f, f.vm2).MigrationStatusMessage, "The source VM was started again."))
}

// Only what changed is written: an unchanged entry writes nothing, and a status-only outcome writes no record.
func TestFinalChecksWriteOnlyWhatChanged(t *testing.T) {
	f, state := finishedEntries(t, false, 2)
	unchanged := stopped(state, f.vm1)
	unchanged.Properties.Architecture = "x86_64"
	_, updated := unchanged.ApplyUpdates(unchanged)
	require.False(t, updated)
	s := state["b1"]
	s.Instances[f.vm1] = unchanged
	state["b1"] = s
	running := state["b1"].Instances[f.vm2]
	running.Properties.Running = true

	r := refuseWrites(f)
	useFinalChecksSource(t, &finalChecksSource{vms: migration.Instances{unchanged, running}})

	require.NoError(t, f.d.finalSourceAndTargetChecks(t.Context(), state))
	require.Empty(t, r.instances.updates)
	require.Empty(t, r.networks.creates)
	require.Equal(t, []uuid.UUID{f.vm2}, r.queue.statuses)
	require.Equal(t, api.MIGRATIONSTATUS_ERROR, storedEntry(t, f, f.vm2).MigrationStatus)
}
