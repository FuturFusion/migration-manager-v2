package api

import (
	"context"
	"fmt"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/transaction"
	"github.com/FuturFusion/migration-manager/shared/api"
)

func reportedUUID(src string, id uuid.UUID) migration.Instance {
	vm := orderVM(src, "from "+src)
	vm.UUID = id
	vm.Properties.UUID = id
	return vm
}

func requireUUIDSkips(t *testing.T, warnings migration.Warnings, owner migration.Instance, skipped ...string) {
	t.Helper()

	sources := make([]string, 0, len(warnings))
	for _, w := range warnings {
		require.Equal(t, api.InstanceImportFailed, w.Type)
		require.Len(t, w.Messages, 1)
		require.Contains(t, w.Messages[0], owner.UUID.String())
		require.Contains(t, w.Messages[0], fmt.Sprintf("keeping instance %q on source %q", owner.Properties.Location, owner.Source))
		sources = append(sources, w.Entity)
	}

	require.ElementsMatch(t, skipped, sources)
}

func TestSyncSourceDataKeepsRecordedUUID(t *testing.T) {
	for _, tc := range []struct {
		name    string
		sources []string
	}{
		{"owner sorts last", []string{"vc-a", "vc-b"}},
		{"owner absent", []string{"vc-a", "vc-c"}},
		{"single source", []string{"vc-a"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := daemonSetup(t)
			createInventorySource(t, d, "vc-a")
			createInventorySource(t, d, "vc-b")
			createInventorySource(t, d, "vc-c")
			id := uuid.New()
			owner := createInventoryInstanceWithUUID(t, d, id, "vc-b", "owner", "vm-2")
			require.NoError(t, d.instance.UpdateOverride(t.Context(), id, api.InstanceOverride{DisableMigration: true}))

			reads := inventoryReads(t, d, tc.sources...)
			inventory := map[string]map[uuid.UUID]migration.Instance{"vc-a": {id: reportedUUID("vc-a", id)}}
			want := owner.Properties.Description
			_, ownerSynced := reads["vc-b"]
			if ownerSynced {
				updated := owner
				updated.ID = 0
				updated.Properties.Description = "owner update"
				inventory["vc-b"] = map[uuid.UUID]migration.Instance{id: updated}
				want = updated.Properties.Description
			}

			other := orderVM("vc-c", "unrelated")
			_, otherSynced := reads["vc-c"]
			if otherSynced {
				inventory["vc-c"] = map[uuid.UUID]migration.Instance{other.UUID: other}
			}

			warnings, skipped, err := d.syncSourceData(t.Context(), reads, inventory, nil, nil, nil)
			require.NoError(t, err)
			require.Empty(t, skipped)
			requireUUIDSkips(t, warnings, owner, "vc-a")

			got, err := d.instance.GetByUUID(t.Context(), id)
			require.NoError(t, err)
			require.Equal(t, owner.ID, got.ID)
			require.Equal(t, owner.Source, got.Source)
			require.True(t, got.Overrides.DisableMigration)
			require.Equal(t, want, got.Properties.Description)
			if otherSynced {
				requireOrderVM(t, d, other)
			}
		})
	}
}

func TestSyncSourceDataSwapsUUIDOwners(t *testing.T) {
	d := daemonSetup(t)
	createInventorySource(t, d, "vc-a")
	createInventorySource(t, d, "vc-b")
	u := createInventoryInstance(t, d, "vc-a", "first", "vm-1")
	v := createInventoryInstance(t, d, "vc-b", "second", "vm-2")
	a := reportedUUID("vc-a", v.UUID)
	b := reportedUUID("vc-b", u.UUID)

	warnings, skipped, err := d.syncSourceData(t.Context(), inventoryReads(t, d, "vc-a", "vc-b"),
		map[string]map[uuid.UUID]migration.Instance{"vc-a": {v.UUID: a}, "vc-b": {u.UUID: b}}, nil, nil, nil)
	require.NoError(t, err)
	require.Empty(t, skipped)
	require.Empty(t, warnings)
	requireOrderVM(t, d, a)
	requireOrderVM(t, d, b)
}

func TestSyncSourceDataUnownedUUID(t *testing.T) {
	d := daemonSetup(t)
	createInventorySource(t, d, "vc-b")
	createInventorySource(t, d, "vc-a")
	id := uuid.New()
	a := reportedUUID("vc-a", id)
	b := reportedUUID("vc-b", id)

	var firstID int64
	for i := range 2 {
		reads := inventoryReads(t, d, "vc-b", "vc-a")
		inventory := map[string]map[uuid.UUID]migration.Instance{"vc-b": {id: b}, "vc-a": {id: a}}
		warnings, skipped, err := d.syncSourceData(t.Context(), reads, inventory, nil, nil, nil)
		require.NoError(t, err)
		require.Empty(t, skipped)
		requireUUIDSkips(t, warnings, a, "vc-b")
		got, err := d.instance.GetByUUID(t.Context(), id)
		require.NoError(t, err)
		require.Equal(t, a.Source, got.Source)
		require.Equal(t, a.Properties.Description, got.Properties.Description)
		if i == 0 {
			firstID = got.ID
		} else {
			require.Equal(t, firstID, got.ID)
		}
	}
}

func TestCreateMissingInstancesReverseOrder(t *testing.T) {
	d := daemonSetup(t)
	createInventorySource(t, d, "vc-b")
	createInventorySource(t, d, "vc-a")
	id := uuid.New()
	a := reportedUUID("vc-a", id)
	b := reportedUUID("vc-b", id)
	inventory := map[string]map[uuid.UUID]migration.Instance{"vc-b": {id: b}, "vc-a": {id: a}}
	pending := []instanceImports{{source: "vc-b", ids: []uuid.UUID{id}}, {source: "vc-a", ids: []uuid.UUID{id}}}

	var warnings migration.Warnings
	err := transaction.Do(t.Context(), func(ctx context.Context) error {
		var err error
		warnings, err = d.createMissingInstances(ctx, pending, inventory)
		return err
	})
	require.NoError(t, err)
	requireOrderVM(t, d, a)
	requireUUIDSkips(t, warnings, a, "vc-b")
}

func TestSyncSourceDataUUIDRollback(t *testing.T) {
	d := daemonSetup(t)
	createInventorySource(t, d, "vc-a")
	createInventorySource(t, d, "vc-b")
	id := uuid.New()
	a := reportedUUID("vc-a", id)
	b := reportedUUID("vc-b", id)
	reads := inventoryReads(t, d, "vc-a", "vc-b")
	inventory := map[string]map[uuid.UUID]migration.Instance{"vc-a": {id: a}, "vc-b": {id: b}}

	// Fail after vc-a has claimed the UUID and vc-b has been skipped.
	bad := migration.Network{Source: "vc-a", SourceSpecificID: "n1", Type: api.NETWORKTYPE_VMWARE_STANDARD}
	warnings, skipped, err := d.syncSourceData(t.Context(), reads, inventory,
		map[string]map[string]migration.Network{"vc-a": {"n1": bad}}, nil, nil)
	require.ErrorContains(t, err, "Failed to create network")
	require.Empty(t, skipped)
	require.Empty(t, warnings)
	requireOrderEmpty(t, d, "vc-a")
	requireOrderEmpty(t, d, "vc-b")

	// A genuine instance creation error must also abort the apply.
	a.Properties.Location = ""
	inventory["vc-a"][id] = a
	_, skipped, err = d.syncSourceData(t.Context(), reads, inventory, nil, nil, nil)
	require.ErrorContains(t, err, "Failed to create instance")
	require.ErrorContains(t, err, id.String())
	require.Empty(t, skipped)
	for _, read := range reads {
		require.Zero(t, appliedOrder(d, read.source.ID))
	}
}

func TestSyncAllSourcesUnavailableUUIDOwner(t *testing.T) {
	h := newOrderHarness(t)
	createStatusSource(t, h.d, "vc-a", api.SOURCETYPE_VMWARE, api.EXTERNALCONNECTIVITYSTATUS_CANNOT_CONNECT)
	createStatusSource(t, h.d, "vc-b", api.SOURCETYPE_VMWARE, api.EXTERNALCONNECTIVITYSTATUS_OK)
	createStatusSource(t, h.d, "vc-c", api.SOURCETYPE_VMWARE, api.EXTERNALCONNECTIVITYSTATUS_OK)
	owner := createInventoryInstance(t, h.d, "vc-a", "owner", "vm-1")

	full := h.full()
	for range 2 {
		req := h.fetch(full)
		req.reply <- orderReply{instances: migration.Instances{reportedUUID(req.name, owner.UUID)}}
	}

	h.wait(full)
	require.Equal(t, []string{`status: "Cannot connect"`}, sourceUnavailable(t, h.d)["vc-a"])
	got, err := h.d.instance.GetByUUID(t.Context(), owner.UUID)
	require.NoError(t, err)
	require.Equal(t, owner.ID, got.ID)
	require.Equal(t, owner.Source, got.Source)

	warnings := syncWarningsMatching(t, h.d, func(w migration.Warning) bool { return w.Type == api.InstanceImportFailed })
	requireUUIDSkips(t, warnings, owner, "vc-b", "vc-c")
}
