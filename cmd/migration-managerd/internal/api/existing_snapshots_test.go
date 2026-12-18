package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal"
	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/internal/util"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// createSnapshotInstance stores a warm instance of source "src" that passes every restriction but the snapshot check.
func createSnapshotInstance(t *testing.T, d *Daemon, name string, change func(inst *migration.Instance), snapshots ...string) migration.Instance {
	t.Helper()

	inst := uuidCache{}.newTestInstance(name, map[int]bool{0: true}, map[int]string{}, api.OSTYPE_LINUX, false)
	inst.Properties.SourceSpecificID = "moref-" + name
	for _, snapshot := range snapshots {
		inst.Properties.Snapshots = append(inst.Properties.Snapshots, api.InstancePropertiesSnapshot{Name: snapshot})
	}

	if change != nil {
		change(&inst)
	}

	inst, err := d.instance.Create(t.Context(), inst)
	require.NoError(t, err)

	return inst
}

// createSnapshotBatch stores a batch for the instances whose location has the given part.
func createSnapshotBatch(t *testing.T, d *Daemon, name string, locationPart string, overrides api.InstanceRestrictionOverride) {
	t.Helper()

	_, err := d.batch.Create(t.Context(), migration.Batch{
		Name:              name,
		Defaults:          api.BatchDefaults{Placement: api.BatchPlacement{Target: "default", TargetProject: "default", StoragePool: "default"}},
		Status:            api.BATCHSTATUS_DEFINED,
		IncludeExpression: fmt.Sprintf("location matches %q", locationPart),
		Config: api.BatchConfig{
			BackgroundSyncInterval:   api.AsDuration(10 * time.Minute),
			FinalBackgroundSyncLimit: api.AsDuration(10 * time.Minute),
			PostMigrationRetries:     3,
			RestrictionOverrides:     overrides,
		},
	})
	require.NoError(t, err)
}

func createSnapshotEntry(t *testing.T, d *Daemon, inst migration.Instance, batch string, status api.MigrationStatusType, message string) {
	t.Helper()

	_, err := d.queue.CreateEntry(t.Context(), migration.QueueEntry{
		InstanceUUID:           inst.UUID,
		BatchName:              batch,
		MigrationStatus:        status,
		MigrationStatusMessage: message,
		ImportStage:            migration.IMPORTSTAGE_BACKGROUND,
		SecretToken:            uuid.New(),
		Placement:              api.Placement{TargetName: "tgt", TargetProject: "default", StoragePools: map[string]string{"root": "default"}, Networks: map[string]api.NetworkPlacement{}},
	})
	require.NoError(t, err)
}

// A batch start blocks a warm VM that has snapshots, the Enable action cannot be used on the blocked entry, and the
// entry waits again after an inventory sync that reads the VM without its snapshots.
func TestExistingSnapshotsBlockAndUnblockAQueueEntry(t *testing.T) {
	d := daemonSetup(t)
	_, err := d.source.Create(t.Context(), migration.Source{
		Name:         "src",
		SourceType:   api.SOURCETYPE_VMWARE,
		Properties:   json.RawMessage(`{"endpoint":"bar","username":"u","password":"p"}`),
		EndpointFunc: okSourceEndpoint,
	})
	require.NoError(t, err)

	warm := createSnapshotInstance(t, d, "warm", nil, "nightly", internal.IncusSnapshotName)
	retry := createSnapshotInstance(t, d, "retry", nil, internal.IncusSnapshotName)
	cold := createSnapshotInstance(t, d, "cold", func(inst *migration.Instance) { inst.Properties.BackgroundImport = false }, "nightly")
	plain := createSnapshotInstance(t, d, "plain", nil)

	// The cold override admits the cold VM. It does not waive the snapshots of the warm VM.
	overrides := api.InstanceRestrictionOverride{AllowNoBackgroundImport: true}
	createSnapshotBatch(t, d, "b1", "/path/to/", overrides)
	_, err = d.batch.StartBatchByName(t.Context(), "b1", d.window, d.network, d.queue)
	require.NoError(t, err)

	blocked := warm.DisabledReason(overrides)
	var disabled migration.ErrDisabled
	require.ErrorAs(t, blocked, &disabled)
	require.Equal(t, migration.DISABLEDREASON_EXISTING_SNAPSHOTS, disabled.Reason())
	require.Contains(t, blocked.Error(), `the VM has snapshots ("nightly", including any snapshots beneath them)`)

	requireEntry := func(inst migration.Instance, status api.MigrationStatusType, message string) {
		t.Helper()

		q, err := d.queue.GetByInstanceUUID(t.Context(), inst.UUID)
		require.NoError(t, err)
		require.Equal(t, status, q.MigrationStatus, inst.Properties.Name)
		require.Equal(t, message, q.MigrationStatusMessage, inst.Properties.Name)
	}

	const checks = "Performing initial migration checks"
	requireEntry(warm, api.MIGRATIONSTATUS_BLOCKED, blocked.Error())
	requireEntry(retry, api.MIGRATIONSTATUS_WAITING, checks)
	requireEntry(cold, api.MIGRATIONSTATUS_WAITING, checks)
	requireEntry(plain, api.MIGRATIONSTATUS_WAITING, checks)

	// The message relies on this refusal: the Enable action reserves the instance, and a blocked entry is a queue entry.
	useSource(t, func(connect func(context.Context) error, disconnect func(context.Context) error) *source.SourceMock {
		return &source.SourceMock{
			TimeoutFunc:    func() time.Duration { return time.Minute },
			ConnectFunc:    connect,
			DisconnectFunc: disconnect,
		}
	})

	client, baseURL := startTestDaemon(t, d, []APIEndpoint{instanceEnableBackgroundImportCmd}, nil)
	a := waitAnswer(t, postAsync(client, fmt.Sprintf("%s/1.0/instances/%s/:enable-background-import", baseURL, warm.UUID)))
	require.NotEqual(t, http.StatusOK, a.code)
	require.Contains(t, a.body, "Cannot perform action on migrating instance")

	require.NoError(t, os.WriteFile(filepath.Join(d.os.UsrDir, "migration-manager-worker"), nil, 0o660))
	require.NoError(t, os.WriteFile(filepath.Join(d.os.CacheDir, util.RawWorkerImage("x86_64")), nil, 0o660))
	reassess := func() {
		t.Helper()

		var refused []loginKey
		_, err := d.reassessBlockedInstances(t.Context(), &refused)
		require.NoError(t, err)
	}

	// The re-check keeps the block while the stored record has the snapshot.
	reassess()
	requireEntry(warm, api.MIGRATIONSTATUS_BLOCKED, blocked.Error())
	requireEntry(retry, api.MIGRATIONSTATUS_WAITING, checks)
	requireEntry(cold, api.MIGRATIONSTATUS_WAITING, checks)

	// A snapshot that the sync stores for a waiting entry blocks it at the next re-check.
	fetchedPlain := plain
	fetchedPlain.Properties.Snapshots = []api.InstancePropertiesSnapshot{{Name: "weekly"}}

	// The operator removes the snapshot of the warm VM; the snapshot of our earlier attempt stays.
	fetchedWarm := warm
	fetchedWarm.Properties.Snapshots = []api.InstancePropertiesSnapshot{{Name: internal.IncusSnapshotName}}

	_, _, err = d.syncSourceData(t.Context(), inventoryReads(t, d, "src"),
		map[string]map[uuid.UUID]migration.Instance{"src": {warm.UUID: fetchedWarm, retry.UUID: retry, cold.UUID: cold, plain.UUID: fetchedPlain}},
		map[string]map[string]migration.Network{"src": {}},
		nil, nil)
	require.NoError(t, err)

	// The records of the blocked entry and of the waiting entries of a running batch: only the blocked one is read again.
	stored, err := d.instance.GetByUUID(t.Context(), warm.UUID)
	require.NoError(t, err)
	require.Equal(t, fetchedWarm.Properties.Snapshots, stored.Properties.Snapshots)
	stored, err = d.instance.GetByUUID(t.Context(), plain.UUID)
	require.NoError(t, err)
	require.Empty(t, stored.Properties.Snapshots)

	reassess()
	requireEntry(warm, api.MIGRATIONSTATUS_WAITING, "Instance has been unblocked")
	requireEntry(plain, api.MIGRATIONSTATUS_WAITING, checks)

	// A stored snapshot blocks a waiting entry at the re-check.
	plain.Properties.Snapshots = fetchedPlain.Properties.Snapshots
	require.NoError(t, d.instance.Update(t.Context(), &plain, true))
	reassess()
	requireEntry(plain, api.MIGRATIONSTATUS_BLOCKED, plain.DisabledReason(overrides).Error())
	require.Contains(t, plain.DisabledReason(overrides).Error(), `("weekly", including`)
}

// The inventory sync and the snapshot reason: a stored snapshot reopens the record of a queued instance only while no
// worker has started on it. The in-flight rows are the migrations that ran before the check existed, or that a batch
// override admitted.
func TestSyncSourceDataExistingSnapshots(t *testing.T) {
	cases := []struct {
		name        string
		entryStatus api.MigrationStatusType
		batchStatus api.BatchStatusType
		overrides   api.InstanceRestrictionOverride
		change      func(inst *migration.Instance)

		wantSynced bool
	}{
		{name: "in flight, running batch", entryStatus: api.MIGRATIONSTATUS_IDLE, batchStatus: api.BATCHSTATUS_RUNNING},
		{name: "in flight, failed batch", entryStatus: api.MIGRATIONSTATUS_BACKGROUND_IMPORT, batchStatus: api.BATCHSTATUS_ERROR},
		{name: "in flight, the batch waives the snapshots", entryStatus: api.MIGRATIONSTATUS_FINAL_IMPORT, batchStatus: api.BATCHSTATUS_RUNNING, overrides: api.InstanceRestrictionOverride{AllowExistingSnapshots: true}},
		{name: "in flight, creating", entryStatus: api.MIGRATIONSTATUS_CREATING, batchStatus: api.BATCHSTATUS_RUNNING},
		{name: "in flight, post import", entryStatus: api.MIGRATIONSTATUS_POST_IMPORT, batchStatus: api.BATCHSTATUS_RUNNING},
		{name: "in flight, worker done", entryStatus: api.MIGRATIONSTATUS_WORKER_DONE, batchStatus: api.BATCHSTATUS_RUNNING},
		{name: "waiting", entryStatus: api.MIGRATIONSTATUS_WAITING, batchStatus: api.BATCHSTATUS_RUNNING, wantSynced: true},
		{name: "blocked", entryStatus: api.MIGRATIONSTATUS_BLOCKED, batchStatus: api.BATCHSTATUS_RUNNING, wantSynced: true},
		{name: "blocked, failed batch", entryStatus: api.MIGRATIONSTATUS_BLOCKED, batchStatus: api.BATCHSTATUS_ERROR, wantSynced: true},
		{name: "failed entry", entryStatus: api.MIGRATIONSTATUS_ERROR, batchStatus: api.BATCHSTATUS_RUNNING, wantSynced: true},
		{name: "no queue entry", batchStatus: api.BATCHSTATUS_RUNNING, wantSynced: true},
		{
			name:        "in flight, manually disabled",
			entryStatus: api.MIGRATIONSTATUS_IDLE,
			batchStatus: api.BATCHSTATUS_RUNNING,
			change:      func(inst *migration.Instance) { inst.Overrides.DisableMigration = true },
			wantSynced:  true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d := daemonSetup(t)
			createInventorySource(t, d, "src")
			stored := createSnapshotInstance(t, d, "vm1", tc.change, "nightly")
			createSnapshotBatch(t, d, "b1", "vm1", tc.overrides)
			if tc.entryStatus != "" {
				createSnapshotEntry(t, d, stored, "b1", tc.entryStatus, "")
			}

			_, err := d.batch.UpdateStatusByName(t.Context(), "b1", tc.batchStatus, "")
			require.NoError(t, err)

			// The source reports the VM without the snapshot, and with a property that the queue reads. The VM is off,
			// as during a final import, so its description of the OS is empty.
			fetched := stored
			fetched.Properties.Snapshots = []api.InstancePropertiesSnapshot{}
			fetched.Properties.CPUs = stored.Properties.CPUs + 1
			fetched.Properties.OSDescription = ""
			warnings, _, err := d.syncSourceData(t.Context(), inventoryReads(t, d, "src"),
				map[string]map[uuid.UUID]migration.Instance{"src": {stored.UUID: fetched}},
				map[string]map[string]migration.Network{"src": {}},
				nil, nil)
			require.NoError(t, err)

			// The sync compares only a record that it reads again, and it warns about incomplete properties then.
			compared := slices.ContainsFunc(warnings, func(w migration.Warning) bool { return w.Type == api.InstanceIncomplete })
			require.Equal(t, tc.wantSynced, compared)

			got, err := d.instance.GetByUUID(t.Context(), stored.UUID)
			require.NoError(t, err)
			if tc.wantSynced {
				require.Empty(t, got.Properties.Snapshots)
				require.Equal(t, fetched.Properties.CPUs, got.Properties.CPUs)
			} else {
				require.Equal(t, stored.Properties.Snapshots, got.Properties.Snapshots)
				require.Equal(t, stored.Properties.CPUs, got.Properties.CPUs)
			}
		})
	}
}

// The statistics give the snapshot reason, and the batch that waives it.
func TestStatsAPIExistingSnapshots(t *testing.T) {
	d := daemonSetup(t)
	client, srvURL := startTestDaemon(t, d, []APIEndpoint{statsCmd}, nil)
	_, err := d.source.Create(t.Context(), migration.Source{
		Name:         "src",
		SourceType:   api.SOURCETYPE_VMWARE,
		Properties:   json.RawMessage(`{"endpoint":"bar","username":"u","password":"p"}`),
		EndpointFunc: okSourceEndpoint,
	})
	require.NoError(t, err)

	held := createSnapshotInstance(t, d, "vm-held", nil, "nightly")
	waived := createSnapshotInstance(t, d, "vm-waived", nil, "nightly")
	createSnapshotInstance(t, d, "vm-plain", nil)

	createSnapshotBatch(t, d, "b1", "vm-held", api.InstanceRestrictionOverride{})
	createSnapshotBatch(t, d, "b2", "vm-waived", api.InstanceRestrictionOverride{AllowExistingSnapshots: true})
	createSnapshotEntry(t, d, held, "b1", api.MIGRATIONSTATUS_BLOCKED, held.DisabledReason(api.InstanceRestrictionOverride{}).Error())
	createSnapshotEntry(t, d, waived, "b2", api.MIGRATIONSTATUS_IDLE, "")
	for _, name := range []string{"b1", "b2"} {
		_, err = d.batch.UpdateStatusByName(t.Context(), name, api.BATCHSTATUS_RUNNING, "")
		require.NoError(t, err)
	}

	statusCode, body := probeAPI(t, client, http.MethodGet, srvURL+"/1.0/stats", nil, nil)
	require.Equal(t, http.StatusOK, statusCode, "body: %s", body)

	var resp struct {
		Metadata api.StatsOverview `json:"metadata"`
	}

	require.NoError(t, json.Unmarshal([]byte(body), &resp))
	stats := resp.Metadata

	ref := func(inst migration.Instance) api.InstanceRef {
		return api.InstanceRef{UUID: inst.UUID, Location: inst.Properties.Location}
	}

	const reason = "Existing snapshots"
	require.Equal(t, reason, string(migration.DISABLEDREASON_EXISTING_SNAPSHOTS))

	require.Equal(t, 3, stats.Sources.TotalInstances)
	require.Equal(t, 2, stats.Sources.IneligibleInstances)
	require.Equal(t, []api.ReasonInstances{{Reason: reason, Instances: []api.InstanceRef{ref(held), ref(waived)}}}, stats.Sources.IneligibleReasons)
	require.Equal(t, []api.OverriddenInstance{{InstanceRef: ref(waived), Batch: "b2"}}, stats.Sources.OverriddenInstances)

	require.Equal(t, 1, stats.Batches.BlockedInstances)
	require.Equal(t, []api.ReasonInstances{{Reason: reason, Instances: []api.InstanceRef{ref(held)}}}, stats.Batches.BlockedReasons)
}
