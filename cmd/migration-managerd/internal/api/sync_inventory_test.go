package api

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/migration/endpoint/mock"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/shared/api"
)

func createInventorySource(t *testing.T, d *Daemon, name string) migration.Source {
	t.Helper()

	src, err := d.source.Create(t.Context(), migration.Source{
		Name: name, SourceType: api.SOURCETYPE_VMWARE,
		Properties: json.RawMessage(`{"endpoint":"https://vcenter","username":"admin","password":"secret","connectivity_status":"OK"}`),
	})
	require.NoError(t, err)

	return src
}

func createInventoryInstance(t *testing.T, d *Daemon, srcName string, name string, moref string, networkIDs ...string) migration.Instance {
	t.Helper()

	return createInventoryInstanceWithUUID(t, d, uuid.New(), srcName, name, moref, networkIDs...)
}

func createInventoryInstanceWithUUID(t *testing.T, d *Daemon, instUUID uuid.UUID, srcName string, name string, moref string, networkIDs ...string) migration.Instance {
	t.Helper()

	u := uuidCache{}
	inst := u.newTestInstance(name, map[int]bool{0: true}, map[int]string{}, api.OSTYPE_LINUX, false)
	inst.UUID = instUUID
	inst.Properties.UUID = instUUID
	inst.Source = srcName
	inst.Properties.SourceSpecificID = moref
	for i, id := range networkIDs {
		inst.Properties.NICs = append(inst.Properties.NICs, api.InstancePropertiesNIC{
			UUID:             uuid.New(),
			SourceSpecificID: id,
			HardwareAddress:  fmt.Sprintf("00:00:00:00:00:%02d", i),
			Location:         "/net/" + id,
			IPv4Address:      "10.0.0.1",
		})
	}

	inst, err := d.instance.Create(t.Context(), inst)
	require.NoError(t, err)

	return inst
}

func createInventoryNetwork(t *testing.T, d *Daemon, srcName string, id string, overrides api.NetworkPlacement) migration.Network {
	t.Helper()

	net, err := d.network.Create(t.Context(), migration.Network{
		UUID:             uuid.New(),
		Type:             api.NETWORKTYPE_VMWARE_STANDARD,
		SourceSpecificID: id,
		Location:         "/net/" + id,
		Source:           srcName,
		Properties:       json.RawMessage(`{"vlan_id":1}`),
		Overrides:        overrides,
	})
	require.NoError(t, err)

	return net
}

func hasSyncWarning(t *testing.T, d *Daemon, srcName string, message string) bool {
	t.Helper()

	warnings, err := d.warning.GetAll(t.Context())
	require.NoError(t, err)
	for _, w := range warnings {
		if w.Type != api.InstanceImportFailed || w.Entity != srcName {
			continue
		}

		for _, msg := range w.Messages {
			if strings.Contains(msg, message) {
				return true
			}
		}
	}

	return false
}

func TestSyncKeepsRecordsOfFailedVMs(t *testing.T) {
	origSource := source.NewVMSource
	t.Cleanup(func() { source.NewVMSource = origSource })

	cases := []struct {
		name string
		sync func(d *Daemon, src migration.Source) error
	}{
		{name: "one source", sync: func(d *Daemon, src migration.Source) error { return d.syncOneSource(t.Context(), src) }},
		{name: "all sources", sync: func(d *Daemon, src migration.Source) error { return d.trySyncAllSources(t.Context()) }},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var getAllVMs func() (migration.Instances, migration.Networks, migration.Warnings, error)
			connect, disconnect := trackSourceConnections(t)
			source.NewVMSource = func(s api.Source) (source.Source, error) {
				return &source.SourceMock{
					TimeoutFunc:    func() time.Duration { return time.Minute },
					ConnectFunc:    connect,
					DisconnectFunc: disconnect,
					GetAllVMsFunc: func(ctx context.Context, sourceSpecificIDs ...string) (migration.Instances, migration.Networks, migration.Warnings, error) {
						return getAllVMs()
					},
				}, nil
			}

			d := daemonSetup(t)
			src := createInventorySource(t, d, "src")

			kept := createInventoryInstance(t, d, "src", "kept", "vm-1", "n1", "n2")
			kept.Overrides.Name = "kept-override"
			require.NoError(t, d.instance.UpdateOverride(t.Context(), kept.UUID, kept.Overrides))
			keptBefore, err := d.instance.GetByUUID(t.Context(), kept.UUID)
			require.NoError(t, err)
			removed := createInventoryInstance(t, d, "src", "removed", "vm-2")
			changed := createInventoryInstance(t, d, "src", "changed", "vm-3", "n2", "n3")

			n1 := createInventoryNetwork(t, d, "src", "n1", api.NetworkPlacement{Network: "target1", NICType: api.INCUSNICTYPE_BRIDGED})
			n2 := createInventoryNetwork(t, d, "src", "n2", api.NetworkPlacement{})
			createInventoryNetwork(t, d, "src", "n3", api.NetworkPlacement{})

			fetchedInst := changed
			fetchedInst.Properties.Description = "changed on the source"
			fetchedNet := n2
			fetchedNet.Location = "/net/n2-moved"

			getAllVMs = func() (migration.Instances, migration.Networks, migration.Warnings, error) {
				incompleteErr := &source.IncompleteInventoryError{SourceSpecificIDs: map[string]struct{}{"vm-1": {}}}
				return migration.Instances{fetchedInst}, migration.Networks{fetchedNet}, nil, fmt.Errorf("VMware: %w", incompleteErr)
			}

			require.NoError(t, tc.sync(d, src))

			// The record of the VM that failed to import is kept unchanged, with its override.
			got, err := d.instance.GetByUUID(t.Context(), kept.UUID)
			require.NoError(t, err)
			require.Equal(t, *keptBefore, *got)
			require.Equal(t, "kept-override", got.Overrides.Name)

			// A VM that is really gone is still deleted, and a fetched VM is still updated.
			ids, err := d.instance.GetAllUUIDsBySource(t.Context(), "src")
			require.NoError(t, err)
			require.ElementsMatch(t, []uuid.UUID{kept.UUID, changed.UUID}, ids)
			_, err = d.instance.GetByUUID(t.Context(), removed.UUID)
			require.Error(t, err)
			got, err = d.instance.GetByUUID(t.Context(), changed.UUID)
			require.NoError(t, err)
			require.Equal(t, "changed on the source", got.Properties.Description)

			// The network that only the kept record uses is kept, with its placement.
			gotNet, err := d.network.GetByNameAndSource(t.Context(), "n1", "src")
			require.NoError(t, err)
			require.Equal(t, n1.UUID, gotNet.UUID)
			require.Equal(t, "target1", gotNet.Overrides.Network)

			// A fetched network is still updated, also when the kept record uses it.
			gotNet, err = d.network.GetByNameAndSource(t.Context(), "n2", "src")
			require.NoError(t, err)
			require.Equal(t, n2.UUID, gotNet.UUID)
			require.Equal(t, "/net/n2-moved", gotNet.Location)

			// A network that a fetched VM uses, but that the source no longer lists, is still deleted.
			_, err = d.network.GetByNameAndSource(t.Context(), "n3", "src")
			require.Error(t, err)
			networks, err := d.network.GetAllBySource(t.Context(), "src")
			require.NoError(t, err)
			require.Len(t, networks, 2)

			require.True(t, hasSyncWarning(t, d, "src", "Kept 1 existing instance records because their VMs failed to import"))

			// When the next inventory is complete and the VM is gone, its record is deleted.
			getAllVMs = func() (migration.Instances, migration.Networks, migration.Warnings, error) {
				return migration.Instances{fetchedInst}, migration.Networks{fetchedNet}, nil, nil
			}

			require.NoError(t, tc.sync(d, src))
			_, err = d.instance.GetByUUID(t.Context(), kept.UUID)
			require.Error(t, err)
		})
	}
}

func TestSyncSourceDataFetchedUUIDWins(t *testing.T) {
	d := daemonSetup(t)
	createInventorySource(t, d, "src")
	inst := createInventoryInstance(t, d, "src", "vm", "vm-4")

	// The same VM is fetched, although an earlier observation of its reference failed.
	fetched := inst
	fetched.Properties.Description = "changed on the source"
	_, _, err := d.syncSourceData(t.Context(), inventoryReads(t, d, "src"),
		map[string]map[uuid.UUID]migration.Instance{"src": {inst.UUID: fetched}},
		map[string]map[string]migration.Network{"src": {}},
		map[string]map[string]struct{}{"src": {"vm-4": {}}},
		nil)
	require.NoError(t, err)

	got, err := d.instance.GetByUUID(t.Context(), inst.UUID)
	require.NoError(t, err)
	require.Equal(t, "changed on the source", got.Properties.Description)

	all, err := d.instance.GetAllBySource(t.Context(), "src")
	require.NoError(t, err)
	require.Len(t, all, 1)
}

func TestSyncSourceDataFailedIDsArePerSource(t *testing.T) {
	d := daemonSetup(t)
	createInventorySource(t, d, "srcx")
	createInventorySource(t, d, "srcy")

	keptX := createInventoryInstance(t, d, "srcx", "kept", "vm-1", "nk")
	goneY := createInventoryInstance(t, d, "srcy", "gone", "vm-1")
	fetchedY := createInventoryInstance(t, d, "srcy", "fetched", "vm-2", "nk")
	createInventoryNetwork(t, d, "srcx", "nk", api.NetworkPlacement{})
	createInventoryNetwork(t, d, "srcy", "nk", api.NetworkPlacement{})

	_, _, err := d.syncSourceData(t.Context(), inventoryReads(t, d, "srcx", "srcy"),
		map[string]map[uuid.UUID]migration.Instance{"srcx": {}, "srcy": {fetchedY.UUID: fetchedY}},
		map[string]map[string]migration.Network{"srcx": {}, "srcy": {}},
		map[string]map[string]struct{}{"srcx": {"vm-1": {}}},
		nil)
	require.NoError(t, err)

	// The failed reference of source X keeps only the record and the network of source X.
	_, err = d.instance.GetByUUID(t.Context(), keptX.UUID)
	require.NoError(t, err)
	_, err = d.network.GetByNameAndSource(t.Context(), "nk", "srcx")
	require.NoError(t, err)

	_, err = d.instance.GetByUUID(t.Context(), goneY.UUID)
	require.Error(t, err)
	_, err = d.network.GetByNameAndSource(t.Context(), "nk", "srcy")
	require.Error(t, err)
}

func TestSyncSourceDataKeepsNetworkOfFailedMigratingVM(t *testing.T) {
	low := uuid.MustParse("00000000-0000-4000-8000-000000000001")
	high := uuid.MustParse("00000000-0000-4000-8000-000000000002")

	// The running-batch query orders by UUID, and a network ID maps to one source only, so test both orders.
	for _, order := range []struct {
		name  string
		xUUID uuid.UUID
		yUUID uuid.UUID
	}{
		{name: "failed first", xUUID: low, yUUID: high},
		{name: "failed last", xUUID: high, yUUID: low},
	} {
		t.Run(order.name, func(t *testing.T) {
			d := daemonSetup(t)
			createInventorySource(t, d, "srcx")
			createInventorySource(t, d, "srcy")

			failedX := createInventoryInstanceWithUUID(t, d, order.xUUID, "srcx", "failed", "vm-1", "nk")
			migratingY := createInventoryInstanceWithUUID(t, d, order.yUUID, "srcy", "migrating", "vm-9", "nk")
			require.NoError(t, failedX.DisabledReason(api.InstanceRestrictionOverride{}))
			nkX := createInventoryNetwork(t, d, "srcx", "nk", api.NetworkPlacement{Network: "targetx", NICType: api.INCUSNICTYPE_BRIDGED})
			nkY := createInventoryNetwork(t, d, "srcy", "nk", api.NetworkPlacement{})

			batch := migration.Batch{
				Name:              "b1",
				Defaults:          api.BatchDefaults{Placement: api.BatchPlacement{Target: "default", TargetProject: "default", StoragePool: "default"}},
				Status:            api.BATCHSTATUS_DEFINED,
				IncludeExpression: "true",
				Config: api.BatchConfig{
					BackgroundSyncInterval:   api.AsDuration(10 * time.Minute),
					FinalBackgroundSyncLimit: api.AsDuration(10 * time.Minute),
					PostMigrationRetries:     3,
				},
			}

			_, err := d.batch.Create(t.Context(), batch)
			require.NoError(t, err)
			_, err = d.batch.UpdateStatusByName(t.Context(), batch.Name, api.BATCHSTATUS_RUNNING, "")
			require.NoError(t, err)
			migrating, err := d.instance.GetAllInRunningBatches(t.Context())
			require.NoError(t, err)
			require.Len(t, migrating, 2)

			_, _, err = d.syncSourceData(t.Context(), inventoryReads(t, d, "srcx", "srcy"),
				map[string]map[uuid.UUID]migration.Instance{"srcx": {}, "srcy": {migratingY.UUID: migratingY}},
				map[string]map[string]migration.Network{"srcx": {}, "srcy": {"nk": nkY}},
				map[string]map[string]struct{}{"srcx": {"vm-1": {}}},
				nil)
			require.NoError(t, err)

			_, err = d.instance.GetByUUID(t.Context(), failedX.UUID)
			require.NoError(t, err)
			gotNet, err := d.network.GetByNameAndSource(t.Context(), "nk", "srcx")
			require.NoError(t, err)
			require.Equal(t, nkX.UUID, gotNet.UUID)
			require.Equal(t, nkX.Overrides, gotNet.Overrides)
		})
	}
}

func TestSyncKeepsNetworksWhenInstanceDeleteIsRefused(t *testing.T) {
	origSource := source.NewVMSource
	t.Cleanup(func() { source.NewVMSource = origSource })

	cases := []struct {
		name string
		sync func(d *Daemon, src migration.Source) error
	}{
		{name: "one source", sync: func(d *Daemon, src migration.Source) error { return d.syncOneSource(t.Context(), src) }},
		{name: "all sources", sync: func(d *Daemon, _ migration.Source) error { return d.trySyncAllSources(t.Context()) }},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			connect, disconnect := trackSourceConnections(t)
			source.NewVMSource = func(s api.Source) (source.Source, error) {
				return &source.SourceMock{
					TimeoutFunc:    func() time.Duration { return time.Minute },
					ConnectFunc:    connect,
					DisconnectFunc: disconnect,
					GetAllVMsFunc: func(context.Context, ...string) (migration.Instances, migration.Networks, migration.Warnings, error) {
						// A complete inventory that lists none of the VMs any more.
						return migration.Instances{}, migration.Networks{}, nil, nil
					},
				}, nil
			}

			d := daemonSetup(t)
			src := createInventorySource(t, d, "src")

			inBatch := createInventoryInstance(t, d, "src", "vm-f", "vm-f", "n-f1", "n-f2")
			reserved := createInventoryInstance(t, d, "src", "vm-g", "vm-g", "n-g")
			gone := createInventoryInstance(t, d, "src", "vm-h", "vm-h", "n-h")

			// Each record uses its own networks, so a kept record cannot protect the network of another one.
			nets := map[string]migration.Network{}
			for i, id := range []string{"n-f1", "n-f2", "n-g", "n-h"} {
				nets[id] = createInventoryNetwork(t, d, "src", id, api.NetworkPlacement{Network: fmt.Sprintf("target%d", i), NICType: api.INCUSNICTYPE_BRIDGED})
			}

			batch := migration.Batch{
				Name:              "b1",
				Defaults:          api.BatchDefaults{Placement: api.BatchPlacement{Target: "default", TargetProject: "default", StoragePool: "default"}},
				Status:            api.BATCHSTATUS_DEFINED,
				IncludeExpression: `location matches "vm-f"`,
				Config: api.BatchConfig{
					BackgroundSyncInterval:   api.AsDuration(10 * time.Minute),
					FinalBackgroundSyncLimit: api.AsDuration(10 * time.Minute),
					PostMigrationRetries:     3,
				},
			}

			_, err := d.batch.Create(t.Context(), batch)
			require.NoError(t, err)

			// The batch does not run, so the running-batch protection does not apply.
			migrating, err := d.instance.GetAllInRunningBatches(t.Context())
			require.NoError(t, err)
			require.Empty(t, migrating)

			owner, err := d.queue.ReserveInstance(t.Context(), reserved.UUID, migration.OwnerAdmin)
			require.NoError(t, err)
			defer d.queue.ReleaseInstance(owner)

			// The delete of each kept record is refused, for a different reason.
			require.ErrorIs(t, d.instance.DeleteByUUID(t.Context(), inBatch.UUID), migration.ErrOperationNotPermitted)
			require.ErrorIs(t, d.instance.DeleteByUUID(t.Context(), reserved.UUID), migration.ErrEntryBusy)

			ids, err := d.instance.GetAllUUIDsBySource(t.Context(), "src")
			require.NoError(t, err)
			require.ElementsMatch(t, []uuid.UUID{inBatch.UUID, reserved.UUID, gone.UUID}, ids)

			require.NoError(t, tc.sync(d, src))

			// The record whose VM is gone is deleted; the two refused records stay with their NICs.
			ids, err = d.instance.GetAllUUIDsBySource(t.Context(), "src")
			require.NoError(t, err)
			require.ElementsMatch(t, []uuid.UUID{inBatch.UUID, reserved.UUID}, ids)
			_, err = d.instance.GetByUUID(t.Context(), gone.UUID)
			require.Error(t, err)

			for _, want := range []migration.Instance{inBatch, reserved} {
				got, err := d.instance.GetByUUID(t.Context(), want.UUID)
				require.NoError(t, err)
				require.Equal(t, want.Properties.NICs, got.Properties.NICs)
			}

			// The networks of the refused records are kept with their placement. The network of the deleted record is
			// no longer used, and the sync keeps unused networks.
			for id, want := range nets {
				got, err := d.network.GetByNameAndSource(t.Context(), id, "src")
				require.NoError(t, err, id)
				require.Equal(t, want.UUID, got.UUID, id)
				require.Equal(t, want.Overrides, got.Overrides, id)
			}
		})
	}
}

// nsxTestEndpoint does not parse as a URL, so the NSX source fails to connect before any network call.
const nsxTestEndpoint = "https://nsx.invalid/%zz"

func createNSXTestSource(t *testing.T, d *Daemon, name string, status api.ExternalConnectivityStatus) {
	t.Helper()

	props, err := json.Marshal(map[string]string{
		"endpoint":            nsxTestEndpoint,
		"username":            "admin",
		"password":            "secret",
		"connectivity_status": string(status),
	})
	require.NoError(t, err)

	_, err = d.source.Create(t.Context(), migration.Source{
		Name:       name,
		SourceType: api.SOURCETYPE_NSX_T,
		Properties: props,
		// A status other than OK comes from the basic connectivity check of the endpoint.
		EndpointFunc: func(api.Source) (migration.SourceEndpoint, error) {
			return &mock.SourceEndpointMock{
				DoBasicConnectivityCheckFunc: func() (api.ExternalConnectivityStatus, *x509.Certificate) { return status, nil },
			}, nil
		},
	})
	require.NoError(t, err)

	src, err := d.source.GetByName(t.Context(), name)
	require.NoError(t, err)
	require.Equal(t, status, src.GetExternalConnectivityStatus())
}

// syncWarningsMatching returns the stored warnings that match the filter.
func syncWarningsMatching(t *testing.T, d *Daemon, match func(w migration.Warning) bool) migration.Warnings {
	t.Helper()

	all, err := d.warning.GetAll(t.Context())
	require.NoError(t, err)

	found := migration.Warnings{}
	for _, w := range all {
		if match(w) {
			found = append(found, w)
		}
	}

	return found
}

func TestSyncAllSourcesWithNSXSources(t *testing.T) {
	origSource := source.NewVMSource
	t.Cleanup(func() { source.NewVMSource = origSource })

	cases := []struct {
		name    string
		authNSX bool
		okNSX   []string
	}{
		{name: "VMware sources only"},
		{name: "NSX source with an authentication error", authNSX: true},
		{name: "NSX source with connectivity OK", okNSX: []string{"nsx-ok"}},
		{name: "both NSX sources", authNSX: true, okNSX: []string{"nsx-ok"}},
		{name: "two NSX sources with connectivity OK", okNSX: []string{"nsx-ok", "nsx-ok2"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var fetched migration.Instance
			var fetchedNet migration.Network
			connect, disconnect := trackSourceConnections(t)
			source.NewVMSource = func(api.Source) (source.Source, error) {
				return &source.SourceMock{
					TimeoutFunc:    func() time.Duration { return time.Minute },
					ConnectFunc:    connect,
					DisconnectFunc: disconnect,
					GetAllVMsFunc: func(context.Context, ...string) (migration.Instances, migration.Networks, migration.Warnings, error) {
						return migration.Instances{fetched}, migration.Networks{fetchedNet}, nil, nil
					},
				}, nil
			}

			d := daemonSetup(t)
			createInventorySource(t, d, "src")
			vm := createInventoryInstance(t, d, "src", "vm1", "vm-1", "n1")
			fetchedNet = createInventoryNetwork(t, d, "src", "n1", api.NetworkPlacement{})
			fetched = vm
			fetched.Properties.Description = "changed on the source"

			if tc.authNSX {
				createNSXTestSource(t, d, "nsx-auth", api.EXTERNALCONNECTIVITYSTATUS_AUTH_ERROR)
			}

			for _, name := range tc.okNSX {
				createNSXTestSource(t, d, name, api.EXTERNALCONNECTIVITYSTATUS_OK)
			}

			require.NoError(t, d.trySyncAllSources(t.Context()))

			// The sync stored the VMware inventory.
			got, err := d.instance.GetByUUID(t.Context(), vm.UUID)
			require.NoError(t, err)
			require.Equal(t, "changed on the source", got.Properties.Description)

			// Every NSX source with connectivity OK is fetched; a failed fetch is a warning, and the sync continues.
			failed := syncWarningsMatching(t, d, func(w migration.Warning) bool { return w.Type == api.NetworkImportFailed })
			entities := make([]string, 0, len(failed))
			for _, w := range failed {
				entities = append(entities, w.Entity)
				require.Len(t, w.Messages, 1)
				require.Contains(t, w.Messages[0], "Failed to connect to source")
				// The endpoint failed to parse, so the fetch made no network call.
				require.Contains(t, w.Messages[0], `invalid URL escape "%zz"`)
			}

			require.ElementsMatch(t, tc.okNSX, entities)

			// An NSX source with an authentication error is still not fetched; it shows only its status.
			authWarnings := syncWarningsMatching(t, d, func(w migration.Warning) bool { return w.Entity == "nsx-auth" })
			if tc.authNSX {
				require.Len(t, authWarnings, 1)
				require.Equal(t, api.SourceUnavailable, authWarnings[0].Type)
				require.Equal(t, []string{`status: "Authentication error"`}, authWarnings[0].Messages)
			} else {
				require.Empty(t, authWarnings)
			}
		})
	}
}

// The snapshot rule counts at the sync omit check only for an entry whose worker does not run yet: the record of an entry
// in flight stays as it is, also when it has snapshots, while a waiting entry learns that its snapshot is gone.
func TestSyncSourceDataSnapshotRuleSparesInFlightRecords(t *testing.T) {
	tests := []struct {
		name   string
		batch  api.BatchStatusType
		waiver bool
		status api.MigrationStatusType
		frozen bool
	}{
		{name: "in flight", batch: api.BATCHSTATUS_RUNNING, status: api.MIGRATIONSTATUS_IDLE, frozen: true},
		{name: "in flight with the waiver", batch: api.BATCHSTATUS_RUNNING, waiver: true, status: api.MIGRATIONSTATUS_FINAL_IMPORT, frozen: true},
		{name: "in flight in a failed batch", batch: api.BATCHSTATUS_ERROR, status: api.MIGRATIONSTATUS_BACKGROUND_IMPORT, frozen: true},
		{name: "creating", batch: api.BATCHSTATUS_RUNNING, status: api.MIGRATIONSTATUS_CREATING, frozen: true},
		{name: "converting", batch: api.BATCHSTATUS_RUNNING, status: api.MIGRATIONSTATUS_POST_IMPORT, frozen: true},
		{name: "converted", batch: api.BATCHSTATUS_RUNNING, status: api.MIGRATIONSTATUS_WORKER_DONE, frozen: true},
		{name: "waiting", batch: api.BATCHSTATUS_RUNNING, status: api.MIGRATIONSTATUS_WAITING},
		{name: "blocked", batch: api.BATCHSTATUS_RUNNING, status: api.MIGRATIONSTATUS_BLOCKED},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			d := daemonSetup(t)
			createInventorySource(t, d, "src")
			inst := createInventoryInstance(t, d, "src", "vm", "vm-1")

			// The stored record is warm and has a snapshot of the customer, as for a migration that ran at the upgrade.
			inst.Properties.BackgroundImport = true
			for i := range inst.Properties.Disks {
				inst.Properties.Disks[i].BackgroundImportVerified = true
			}

			fetched := inst
			inst.Properties.Snapshots = []api.InstancePropertiesSnapshot{{Name: "nightly"}}
			require.NoError(t, d.instance.Update(ctx, &inst, true))
			var disabled migration.ErrDisabled
			require.ErrorAs(t, inst.DisabledReason(api.InstanceRestrictionOverride{}), &disabled)
			require.Equal(t, migration.DISABLEDREASON_EXISTING_SNAPSHOTS, disabled.Reason())

			batch := migration.Batch{
				Name:              "b1",
				Defaults:          api.BatchDefaults{Placement: api.BatchPlacement{Target: "default", TargetProject: "default", StoragePool: "default"}},
				Status:            api.BATCHSTATUS_DEFINED,
				IncludeExpression: "true",
				Config: api.BatchConfig{
					BackgroundSyncInterval:   api.AsDuration(10 * time.Minute),
					FinalBackgroundSyncLimit: api.AsDuration(10 * time.Minute),
					RestrictionOverrides:     api.InstanceRestrictionOverride{AllowExistingSnapshots: tc.waiver},
				},
			}

			_, err := d.batch.Create(ctx, batch)
			require.NoError(t, err)
			_, err = d.batch.UpdateStatusByName(ctx, batch.Name, tc.batch, "")
			require.NoError(t, err)
			_, err = d.queue.CreateEntry(ctx, migration.QueueEntry{
				InstanceUUID:    inst.UUID,
				BatchName:       batch.Name,
				MigrationStatus: tc.status,
				SecretToken:     uuid.New(),
				ImportStage:     migration.IMPORTSTAGE_BACKGROUND,
				Placement:       api.Placement{TargetName: "tgt", TargetProject: "default", StoragePools: map[string]string{"root": "default"}, Networks: map[string]api.NetworkPlacement{}},
			})
			require.NoError(t, err)

			// The source no longer reports the snapshot.
			var logs bytes.Buffer
			previous := slog.Default()
			slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
			t.Cleanup(func() { slog.SetDefault(previous) })
			_, _, err = d.syncSourceData(ctx, inventoryReads(t, d, "src"),
				map[string]map[uuid.UUID]migration.Instance{"src": {fetched.UUID: fetched}},
				map[string]map[string]migration.Network{"src": {}},
				nil,
				nil)
			require.NoError(t, err)

			got, err := d.instance.GetByUUID(ctx, inst.UUID)
			require.NoError(t, err)
			if tc.frozen {
				require.Equal(t, inst.Properties.Snapshots, got.Properties.Snapshots)

				// The sync omits the record: it does not even try the update that the update guard would refuse.
				require.NotContains(t, logs.String(), "Failed to update instance")
				return
			}

			require.Empty(t, got.Properties.Snapshots)
		})
	}
}
