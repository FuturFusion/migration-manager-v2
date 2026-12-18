package api

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	internalAPI "github.com/FuturFusion/migration-manager/internal/api"
	"github.com/FuturFusion/migration-manager/internal/migration"
	endpointMock "github.com/FuturFusion/migration-manager/internal/migration/endpoint/mock"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/shared/api"
)

func inventoryReads(t *testing.T, d *Daemon, names ...string) map[string]inventoryRead {
	t.Helper()

	reads := make(map[string]inventoryRead, len(names))
	for _, name := range names {
		src, err := d.source.GetByName(t.Context(), name)
		require.NoError(t, err)
		reads[name] = d.nextInventoryRead(*src)
	}

	return reads
}

func orderVM(src string, description string) migration.Instance {
	u := uuidCache{}
	vm := u.newTestInstance("vm-"+src, map[int]bool{0: true}, map[int]string{}, api.OSTYPE_LINUX, false)
	vm.UUID = uuid.New()
	vm.Properties.UUID = vm.UUID
	vm.Source = src
	vm.Properties.SourceSpecificID = "vm-1"
	vm.Properties.Description = description
	return vm
}

func orderNSXVM(t *testing.T, src string) (migration.Instance, migration.Network) {
	t.Helper()

	props, err := json.Marshal(internalAPI.VCenterNetworkProperties{SegmentPath: "/infra/segments/n1"})
	require.NoError(t, err)
	net := migration.Network{
		UUID:             uuid.New(),
		Type:             api.NETWORKTYPE_VMWARE_NSX,
		Source:           src,
		SourceSpecificID: "n1",
		Location:         "/net/n1",
		Properties:       props,
	}

	vm := orderVM(src, "on NSX")
	vm.Properties.NICs = []api.InstancePropertiesNIC{{
		UUID:             net.UUID,
		SourceSpecificID: net.SourceSpecificID,
		Location:         net.Location,
		HardwareAddress:  "00:00:00:00:00:01",
		IPv4Address:      "10.0.0.1",
	}}

	return vm, net
}

// applyOrderBatch supplies a fresh, possibly empty inventory for each read in the batch.
func applyOrderBatch(t *testing.T, d *Daemon, reads map[string]inventoryRead, vms migration.Instances, nets ...migration.Network) (map[string]bool, error) {
	t.Helper()

	instances := map[string]map[uuid.UUID]migration.Instance{}
	networks := map[string]map[string]migration.Network{}
	failed := map[string]map[string]struct{}{}
	for name := range reads {
		instances[name] = map[uuid.UUID]migration.Instance{}
		networks[name] = map[string]migration.Network{}
		failed[name] = map[string]struct{}{}
	}

	for _, vm := range vms {
		vm.Properties.NICs = slices.Clone(vm.Properties.NICs)
		instances[vm.Source][vm.UUID] = vm
	}

	for _, net := range nets {
		networks[net.Source][net.SourceSpecificID] = net
	}

	_, superseded, err := d.syncSourceData(t.Context(), reads, instances, networks, failed, nil)
	return superseded, err
}

func appliedOrder(d *Daemon, id int64) uint64 {
	syncLock.Lock()
	defer syncLock.Unlock()

	return d.inventoryApplied[id]
}

func requireOrderVM(t *testing.T, d *Daemon, want migration.Instance) {
	t.Helper()

	got, err := d.instance.GetByUUID(t.Context(), want.UUID)
	require.NoError(t, err)
	require.Equal(t, want.Source, got.Source)
	require.Equal(t, want.Properties.Description, got.Properties.Description)
}

func requireOrderEmpty(t *testing.T, d *Daemon, name string) {
	t.Helper()

	got, err := d.instance.GetAllBySource(t.Context(), name)
	require.NoError(t, err)
	require.Empty(t, got)
}

func TestInventoryNewerThenOlder(t *testing.T) {
	d := daemonSetup(t)
	createInventorySource(t, d, "src")
	older := inventoryReads(t, d, "src")
	newer := inventoryReads(t, d, "src")
	vm := orderVM("src", "newer")

	skipped, err := applyOrderBatch(t, d, newer, migration.Instances{vm})
	require.NoError(t, err)
	require.Empty(t, skipped)
	requireOrderVM(t, d, vm)

	skipped, err = applyOrderBatch(t, d, older, nil)
	require.NoError(t, err)
	require.Equal(t, map[string]bool{"src": true}, skipped)
	requireOrderVM(t, d, vm)
}

func TestInventoryOlderThenNewer(t *testing.T) {
	d := daemonSetup(t)
	createInventorySource(t, d, "src")
	older := inventoryReads(t, d, "src")
	newer := inventoryReads(t, d, "src")
	vm := orderVM("src", "older")

	skipped, err := applyOrderBatch(t, d, older, migration.Instances{vm})
	require.NoError(t, err)
	require.Empty(t, skipped)
	requireOrderVM(t, d, vm)

	skipped, err = applyOrderBatch(t, d, newer, nil)
	require.NoError(t, err)
	require.Empty(t, skipped)
	requireOrderEmpty(t, d, "src")
}

func TestInventoryMixedBatch(t *testing.T) {
	d := daemonSetup(t)
	createInventorySource(t, d, "srca")
	createInventorySource(t, d, "srcb")
	both := inventoryReads(t, d, "srca", "srcb")
	newer := inventoryReads(t, d, "srca")
	a, net := orderNSXVM(t, "srca")
	b := orderVM("srcb", "from mixed batch")

	skipped, err := applyOrderBatch(t, d, newer, migration.Instances{a}, net)
	require.NoError(t, err)
	require.Empty(t, skipped)

	skipped, err = applyOrderBatch(t, d, both, migration.Instances{b})
	require.NoError(t, err)
	require.Equal(t, map[string]bool{"srca": true}, skipped)
	requireOrderVM(t, d, a)
	requireOrderVM(t, d, b)
	_, err = d.network.GetByNameAndSource(t.Context(), net.SourceSpecificID, a.Source)
	require.NoError(t, err)
	require.Equal(t, both["srcb"].sequence, appliedOrder(d, both["srcb"].source.ID))
}

func TestInventoryFailedApplyDoesNotAdvance(t *testing.T) {
	d := daemonSetup(t)
	createInventorySource(t, d, "src")
	createInventorySource(t, d, "other")
	existing := createInventoryInstance(t, d, "other", "existing", "vm-2")
	older := inventoryReads(t, d, "src")
	newer := inventoryReads(t, d, "src")
	// An instance with no inventory path fails its create; a UUID recorded under another source no longer does (#71).
	invalid := orderVM("src", "invalid")
	invalid.Properties.Location = ""

	skipped, err := applyOrderBatch(t, d, newer, migration.Instances{invalid})
	require.ErrorContains(t, err, "Failed to create instance")
	require.ErrorContains(t, err, invalid.UUID.String())
	require.Empty(t, skipped)
	require.Zero(t, appliedOrder(d, newer["src"].source.ID))
	requireOrderVM(t, d, existing)

	vm := orderVM("src", "older valid read")
	skipped, err = applyOrderBatch(t, d, older, migration.Instances{vm})
	require.NoError(t, err)
	require.Empty(t, skipped)
	requireOrderVM(t, d, vm)
}

func TestInventoryRequiresCurrentDescriptor(t *testing.T) {
	d := daemonSetup(t)
	ctx := t.Context()
	createInventorySource(t, d, "src")
	// Keep a higher row ID in use across deletion.
	createInventorySource(t, d, "anchor")
	src, err := d.source.GetByName(ctx, "src")
	require.NoError(t, err)
	original := bytes.Clone(src.Properties)
	read := d.nextInventoryRead(*src)
	reads := map[string]inventoryRead{"src": read}
	vm := orderVM("src", "stale")

	requireStale := func() {
		t.Helper()
		skipped, err := applyOrderBatch(t, d, reads, migration.Instances{vm})
		require.NoError(t, err)
		require.Equal(t, map[string]bool{"src": true}, skipped)
		require.Zero(t, appliedOrder(d, read.source.ID))
		_, err = d.instance.GetByUUID(ctx, vm.UUID)
		require.ErrorIs(t, err, migration.ErrNotFound)
	}

	// Change the caller's buffer as well as the persisted configuration.
	index := bytes.Index(src.Properties, []byte(`"admin"`))
	require.NotEqual(t, -1, index)
	src.Properties[index+1] = 'A'
	require.True(t, bytes.Equal(original, read.source.Properties))
	src.EndpointFunc = func(api.Source) (migration.SourceEndpoint, error) {
		return &endpointMock.SourceEndpointMock{
			DoBasicConnectivityCheckFunc: func() (api.ExternalConnectivityStatus, *x509.Certificate) {
				return api.EXTERNALCONNECTIVITYSTATUS_CANNOT_CONNECT, nil
			},
		}, nil
	}

	require.NoError(t, d.source.PrepareUpdate(ctx, src))
	require.NoError(t, d.source.Update(ctx, "src", src, d.instance))
	changed, err := d.source.GetByName(ctx, "src")
	require.NoError(t, err)
	require.Equal(t, read.source.ID, changed.ID)
	require.False(t, bytes.Equal(original, changed.Properties))
	requireStale()

	require.NoError(t, d.source.DeleteByName(ctx, "src", d.instance))
	_, err = d.source.GetByName(ctx, "src")
	require.ErrorIs(t, err, migration.ErrNotFound)
	requireStale()

	createInventorySource(t, d, "src")
	replacement, err := d.source.GetByName(ctx, "src")
	require.NoError(t, err)
	require.NotEqual(t, read.source.ID, replacement.ID)
	require.True(t, bytes.Equal(original, replacement.Properties))
	requireStale()
}

func publishInventoryOrder(t *testing.T, d *Daemon, names ...string) map[string]inventoryRead {
	t.Helper()

	for _, name := range names {
		createInventorySource(t, d, name)
	}

	reads := inventoryReads(t, d, names...)
	skipped, err := applyOrderBatch(t, d, reads, nil)
	require.NoError(t, err)
	require.Empty(t, skipped)
	for _, read := range reads {
		require.Equal(t, read.sequence, appliedOrder(d, read.source.ID))
	}

	return reads
}

func requireInventoryEvicted(t *testing.T, d *Daemon, id int64) {
	t.Helper()

	syncLock.Lock()
	defer syncLock.Unlock()

	require.NotContains(t, d.inventoryApplied, id)
}

func inventoryDeleteRequest(t *testing.T, name string) *http.Request {
	t.Helper()

	req := httptest.NewRequestWithContext(t.Context(), http.MethodDelete, "/1.0/sources/"+name, nil)
	req.SetPathValue("name", name)
	return req
}

func TestSourceDeleteEvictsOnlyItsInventoryOrder(t *testing.T) {
	d := daemonSetup(t)
	reads := publishInventoryOrder(t, d, "srcb", "srca")
	a, b := reads["srca"], reads["srcb"]
	delayed := inventoryReads(t, d, "srca")
	vm := orderVM("srca", "delayed")

	secretRequest(t, d, http.MethodDelete, "sources/srca", "", "", http.StatusOK)
	requireInventoryEvicted(t, d, a.source.ID)
	require.Equal(t, b.sequence, appliedOrder(d, b.source.ID))

	skipped, err := applyOrderBatch(t, d, delayed, migration.Instances{vm})
	require.NoError(t, err)
	require.Equal(t, map[string]bool{"srca": true}, skipped)
	_, err = d.instance.GetByUUID(t.Context(), vm.UUID)
	require.ErrorIs(t, err, migration.ErrNotFound)
	requireInventoryEvicted(t, d, a.source.ID)
	require.Equal(t, b.sequence, appliedOrder(d, b.source.ID))
}

func TestSourceDeleteCommitsBeforeWaitingForSyncLock(t *testing.T) {
	d := daemonSetup(t)
	read := publishInventoryOrder(t, d, "src")["src"]
	req := inventoryDeleteRequest(t, read.source.Name)
	rec := httptest.NewRecorder()
	done := make(chan error, 1)

	func() {
		syncLock.Lock()
		defer syncLock.Unlock()

		go func() { done <- sourceDelete(d, req).Render(rec) }()

		// The delete must release the only database connection before it waits.
		const timeout = 5 * time.Second
		ctx, cancel := context.WithTimeout(t.Context(), timeout)
		defer cancel()
		if !assert.Eventually(t, func() bool {
			_, err := d.source.GetByName(ctx, read.source.Name)
			return errors.Is(err, migration.ErrNotFound)
		}, timeout, time.Millisecond, "DELETE did not commit while syncLock was held") {
			return
		}

		select {
		case err := <-done:
			require.NoError(t, err)
			t.Fatalf("DELETE returned HTTP %d while syncLock was held", rec.Code)
		case <-time.After(100 * time.Millisecond):
		}

		assert.Equal(t, read.sequence, d.inventoryApplied[read.source.ID])
	}()

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("DELETE did not finish after releasing syncLock")
	}

	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	requireInventoryEvicted(t, d, read.source.ID)
}

func TestSourceDeleteCommitFailureKeepsInventoryOrder(t *testing.T) {
	d := daemonSetup(t)
	read := publishInventoryOrder(t, d, "src")["src"]
	for _, statement := range []string{
		"PRAGMA foreign_keys = ON",
		"CREATE TABLE commit_probe (id INTEGER PRIMARY KEY, parent INTEGER REFERENCES commit_probe(id) DEFERRABLE INITIALLY DEFERRED)",
		"CREATE TRIGGER fail_commit AFTER DELETE ON sources BEGIN INSERT INTO commit_probe VALUES (1, 2); END",
	} {
		_, err := d.db.DB.ExecContext(t.Context(), statement)
		require.NoError(t, err)
	}

	req := inventoryDeleteRequest(t, read.source.Name)
	rec := httptest.NewRecorder()
	require.NoError(t, sourceDelete(d, req).Render(rec))
	require.GreaterOrEqual(t, rec.Code, http.StatusBadRequest, rec.Body.String())
	require.Contains(t, rec.Body.String(), "Failed commit transaction")

	stored, err := d.source.GetByName(t.Context(), read.source.Name)
	require.NoError(t, err)
	require.Equal(t, read.source, *stored)
	require.Equal(t, read.sequence, appliedOrder(d, read.source.ID))
}

func TestInventoryRollbackPublishesNothing(t *testing.T) {
	d := daemonSetup(t)
	createInventorySource(t, d, "srca")
	createInventorySource(t, d, "srcb")
	a, net := orderNSXVM(t, "srca")
	b := orderVM("srcb", "before")
	props, err := json.Marshal(internalAPI.NSXNetworkProperties{
		Source:  "nsx",
		Segment: internalAPI.NSXSegment{Name: "n1", Path: "/infra/segments/n1"},
	})
	require.NoError(t, err)
	net.Properties = props
	initial := inventoryReads(t, d, "srca", "srcb")
	skipped, err := applyOrderBatch(t, d, initial, migration.Instances{a, b}, net)
	require.NoError(t, err)
	require.Empty(t, skipped)

	stored, err := d.network.GetByNameAndSource(t.Context(), net.SourceSpecificID, a.Source)
	require.NoError(t, err)
	require.Equal(t, api.NETWORKTYPE_VMWARE_NSX, stored.Type)
	var nsx internalAPI.NSXNetworkProperties
	require.NoError(t, json.Unmarshal(stored.Properties, &nsx))
	require.Equal(t, "n1", nsx.Segment.Name)
	for _, read := range initial {
		require.Equal(t, read.sequence, appliedOrder(d, read.source.ID))
	}

	older := inventoryReads(t, d, "srca", "srcb")
	newer := inventoryReads(t, d, "srca", "srcb")
	changedA, changedB := a, b
	changedA.Properties.Description = "changed A"
	changedB.Properties.Description = "changed B"
	bad := net
	bad.Properties = json.RawMessage(`!`)
	skipped, err = applyOrderBatch(t, d, newer, migration.Instances{changedA, changedB}, bad)
	var syntax *json.SyntaxError
	require.ErrorAs(t, err, &syntax)
	require.ErrorContains(t, err, "invalid character '!'")
	require.Empty(t, skipped)
	requireOrderVM(t, d, a)
	requireOrderVM(t, d, b)
	for _, read := range initial {
		require.Equal(t, read.sequence, appliedOrder(d, read.source.ID))
	}

	skipped, err = applyOrderBatch(t, d, older, migration.Instances{changedA, changedB}, net)
	require.NoError(t, err)
	require.Empty(t, skipped)
	requireOrderVM(t, d, changedA)
	requireOrderVM(t, d, changedB)
	for _, read := range older {
		require.Equal(t, read.sequence, appliedOrder(d, read.source.ID))
	}
}

func TestEmptyInventoryAdvances(t *testing.T) {
	d := daemonSetup(t)
	createInventorySource(t, d, "src")
	older := inventoryReads(t, d, "src")
	newer := inventoryReads(t, d, "src")

	// Metadata alone supplies no inventory.
	_, skipped, err := d.syncSourceData(t.Context(), inventoryReads(t, d, "src"), nil, nil, nil, nil)
	require.NoError(t, err)
	require.Empty(t, skipped)
	require.Zero(t, appliedOrder(d, newer["src"].source.ID))

	skipped, err = applyOrderBatch(t, d, newer, nil)
	require.NoError(t, err)
	require.Empty(t, skipped)
	require.Equal(t, newer["src"].sequence, appliedOrder(d, newer["src"].source.ID))

	skipped, err = applyOrderBatch(t, d, older, migration.Instances{orderVM("src", "old")})
	require.NoError(t, err)
	require.Equal(t, map[string]bool{"src": true}, skipped)
	requireOrderEmpty(t, d, "src")
}

func TestAppliedInventoryCannotReplay(t *testing.T) {
	d := daemonSetup(t)
	createInventorySource(t, d, "src")
	reads := inventoryReads(t, d, "src")
	vm := orderVM("src", "original")
	skipped, err := applyOrderBatch(t, d, reads, migration.Instances{vm})
	require.NoError(t, err)
	require.Empty(t, skipped)

	replay := vm
	replay.Properties.Description = "conflicting replay"
	skipped, err = applyOrderBatch(t, d, reads, migration.Instances{replay})
	require.NoError(t, err)
	require.Equal(t, map[string]bool{"src": true}, skipped)
	requireOrderVM(t, d, vm)
}

type orderReply struct {
	instances migration.Instances
	networks  migration.Networks
	warnings  migration.Warnings
}

type orderRequest struct {
	name  string
	reply chan orderReply
}

type orderHarness struct {
	t        *testing.T
	d        *Daemon
	requests chan orderRequest
}

func newOrderHarness(t *testing.T) *orderHarness {
	t.Helper()

	h := &orderHarness{t: t, d: daemonSetup(t), requests: make(chan orderRequest)}
	original := source.NewVMSource
	t.Cleanup(func() { source.NewVMSource = original })
	source.NewVMSource = func(s api.Source) (source.Source, error) {
		// Two collections can be connected at once. Track each client separately.
		connect, disconnect := trackSourceConnections(t)
		return &source.SourceMock{
			TimeoutFunc:    func() time.Duration { return time.Minute },
			ConnectFunc:    connect,
			DisconnectFunc: disconnect,
			GetAllVMsFunc: func(ctx context.Context, ids ...string) (migration.Instances, migration.Networks, migration.Warnings, error) {
				request := orderRequest{name: s.Name, reply: make(chan orderReply, 1)}
				select {
				case h.requests <- request:
				case <-ctx.Done():
					return nil, nil, nil, ctx.Err()
				}

				select {
				case result := <-request.reply:
					return result.instances, result.networks, result.warnings, nil
				case <-ctx.Done():
					return nil, nil, nil, ctx.Err()
				}
			},
		}, nil
	}

	return h
}

func (h *orderHarness) start(run func() error) <-chan error {
	done := make(chan error, 1)
	stopped := make(chan struct{})
	go func() {
		done <- run()
		close(done)
		close(stopped)
	}()

	h.t.Cleanup(func() {
		select {
		case <-stopped:
		case <-time.After(time.Minute):
			h.t.Error("sync did not stop")
		}
	})

	return done
}

func (h *orderHarness) full() <-chan error {
	return h.start(func() error { return h.d.trySyncAllSources(h.t.Context()) })
}

func (h *orderHarness) single(src migration.Source) <-chan error {
	return h.start(func() error { return h.d.syncOneSource(h.t.Context(), src) })
}

func (h *orderHarness) fetch(done <-chan error) orderRequest {
	h.t.Helper()

	select {
	case request := <-h.requests:
		return request
	case err := <-done:
		h.t.Fatalf("sync ended before GetAllVMs: %v", err)
	case <-time.After(time.Minute):
		h.t.Fatal("sync did not reach GetAllVMs")
	}

	return orderRequest{}
}

func (h *orderHarness) wait(done <-chan error) {
	h.t.Helper()

	select {
	case err := <-done:
		require.NoError(h.t, err)
	case <-time.After(time.Minute):
		h.t.Fatal("sync did not finish")
	}
}

func TestFullSyncCannotDeleteNewerSingleSyncVM(t *testing.T) {
	h := newOrderHarness(t)
	src := createInventorySource(t, h.d, "src")
	vm := orderVM(src.Name, "from single sync")
	full := h.full()
	first := h.fetch(full)
	single := h.single(src)
	h.fetch(single).reply <- orderReply{
		instances: migration.Instances{vm},
		warnings:  migration.Warnings{migration.NewSyncWarning(api.InstanceImportFailed, src.Name, "current single")},
	}

	h.wait(single)
	requireOrderVM(t, h.d, vm)
	require.True(t, hasSyncWarning(t, h.d, src.Name, "current single"))
	first.reply <- orderReply{
		warnings: migration.Warnings{migration.NewSyncWarning(api.InstanceImportFailed, src.Name, "obsolete full")},
	}

	h.wait(full)
	requireOrderVM(t, h.d, vm)
	require.True(t, hasSyncWarning(t, h.d, src.Name, "current single"))
	require.False(t, hasSyncWarning(t, h.d, src.Name, "obsolete full"))
}

func TestSupersededFullSyncPreservesRenamedSourceWarning(t *testing.T) {
	h := newOrderHarness(t)
	ctx := t.Context()
	src := createInventorySource(t, h.d, "old")
	full := h.full()
	first := h.fetch(full)
	require.Equal(t, src.Name, first.name)
	vm := orderVM(first.name, "before rename")

	src.Name = "new"
	require.NoError(t, h.d.source.Update(ctx, first.name, &src, h.d.instance))
	current, err := h.d.source.GetByName(ctx, src.Name)
	require.NoError(t, err)
	require.Equal(t, src.ID, current.ID)

	single := h.single(*current)
	h.fetch(single).reply <- orderReply{
		warnings: migration.Warnings{migration.NewSyncWarning(api.InstanceImportFailed, current.Name, "current single")},
	}

	h.wait(single)
	require.True(t, hasSyncWarning(t, h.d, current.Name, "current single"))

	first.reply <- orderReply{instances: migration.Instances{vm}}
	h.wait(full)
	require.True(t, hasSyncWarning(t, h.d, current.Name, "current single"))
}

// A source renamed while the full sync collects another source is skipped at its login check; the full sync keeps the
// warnings that the single sync after the rename stored under the new name (#415).
func TestSkippedFullSyncPreservesRenamedSourceWarning(t *testing.T) {
	h := newOrderHarness(t)
	ctx := t.Context()
	createInventorySource(t, h.d, "srca")
	createInventorySource(t, h.d, "srcb")
	full := h.full()
	first := h.fetch(full)
	other := "srca"
	if first.name == other {
		other = "srcb"
	}

	src, err := h.d.source.GetByName(ctx, other)
	require.NoError(t, err)
	renamed := *src
	renamed.Name = "renamed"
	require.NoError(t, h.d.source.Update(ctx, other, &renamed, h.d.instance))
	current, err := h.d.source.GetByName(ctx, renamed.Name)
	require.NoError(t, err)
	require.Equal(t, src.ID, current.ID)

	single := h.single(*current)
	h.fetch(single).reply <- orderReply{
		warnings: migration.Warnings{migration.NewSyncWarning(api.InstanceImportFailed, current.Name, "renamed single")},
	}

	h.wait(single)
	require.True(t, hasSyncWarning(t, h.d, current.Name, "renamed single"))

	first.reply <- orderReply{}
	h.wait(full)
	require.True(t, hasSyncWarning(t, h.d, current.Name, "renamed single"))
}

func TestSingleSyncCannotDeleteNewerFullSyncVM(t *testing.T) {
	h := newOrderHarness(t)
	src := createInventorySource(t, h.d, "src")
	vm := orderVM(src.Name, "from full sync")
	single := h.single(src)
	first := h.fetch(single)
	full := h.full()
	h.fetch(full).reply <- orderReply{instances: migration.Instances{vm}}
	h.wait(full)
	requireOrderVM(t, h.d, vm)

	first.reply <- orderReply{}
	h.wait(single)
	requireOrderVM(t, h.d, vm)
}

func TestSupersededSingleSyncPreservesWarnings(t *testing.T) {
	h := newOrderHarness(t)
	src := createInventorySource(t, h.d, "src")
	single := h.single(src)
	first := h.fetch(single)
	full := h.full()
	shared := migration.NewSyncWarning(api.InstanceIncomplete, src.Name, "shared message")
	h.fetch(full).reply <- orderReply{warnings: migration.Warnings{
		shared,
		migration.NewSyncWarning(api.InstanceImportFailed, src.Name, "current full"),
	}}

	h.wait(full)
	require.True(t, hasSyncWarning(t, h.d, src.Name, "current full"))
	before, err := h.d.warning.GetAll(t.Context())
	require.NoError(t, err)
	require.True(t, slices.ContainsFunc(before, func(w migration.Warning) bool { return w.Entity == src.Name && w.Type == api.InstanceIncomplete }))

	first.reply <- orderReply{warnings: migration.Warnings{
		migration.NewSyncWarning(api.InstanceIncomplete, src.Name, "shared message"),
		migration.NewSyncWarning(api.InstanceImportFailed, src.Name, "obsolete single"),
	}}

	h.wait(single)
	require.False(t, hasSyncWarning(t, h.d, src.Name, "obsolete single"))
	after, err := h.d.warning.GetAll(t.Context())
	require.NoError(t, err)
	require.ElementsMatch(t, before, after)
}

func TestFullSyncSequencesEachCollection(t *testing.T) {
	h := newOrderHarness(t)
	a := createInventorySource(t, h.d, "srca")
	b := createInventorySource(t, h.d, "srcb")
	full := h.full()
	first := h.fetch(full)
	other := a
	if first.name == a.Name {
		other = b
	} else {
		require.Equal(t, b.Name, first.name)
	}

	manual := orderVM(other.Name, "manual")
	single := h.single(other)
	request := h.fetch(single)
	require.Equal(t, other.Name, request.name)
	request.reply <- orderReply{instances: migration.Instances{manual}}
	h.wait(single)
	requireOrderVM(t, h.d, manual)

	first.reply <- orderReply{}
	second := h.fetch(full)
	require.Equal(t, other.Name, second.name)
	latest := manual
	latest.Properties.Description = "collected after manual sync"
	second.reply <- orderReply{instances: migration.Instances{latest}}
	h.wait(full)
	requireOrderVM(t, h.d, latest)
}

type orderManager struct {
	calls int
}

func (m *orderManager) GetNSXManagerIP(context.Context) (string, error) {
	m.calls++
	return "https://nsx-order.example", nil
}

func TestSupersededInventoryCannotCreateNSXPlaceholder(t *testing.T) {
	h := newOrderHarness(t)
	src := createInventorySource(t, h.d, "src")
	manager := &orderManager{}
	original := asVMwareForLookup
	t.Cleanup(func() { asVMwareForLookup = original })
	asVMwareForLookup = func(source.Source) (nsxManagerReader, bool) {
		return manager, true
	}

	const name = "nsx-order.example"
	_, err := h.d.source.GetByName(t.Context(), name)
	require.ErrorIs(t, err, migration.ErrNotFound)
	single := h.single(src)
	first := h.fetch(single)
	full := h.full()
	h.fetch(full).reply <- orderReply{}
	h.wait(full)

	vm, net := orderNSXVM(t, src.Name)
	first.reply <- orderReply{instances: migration.Instances{vm}, networks: migration.Networks{net}}
	h.wait(single)
	require.Equal(t, 1, manager.calls)
	requireOrderEmpty(t, h.d, src.Name)
	_, err = h.d.source.GetByName(t.Context(), name)
	require.ErrorIs(t, err, migration.ErrNotFound)

	control := h.single(src)
	vm, net = orderNSXVM(t, src.Name)
	h.fetch(control).reply <- orderReply{instances: migration.Instances{vm}, networks: migration.Networks{net}}
	h.wait(control)
	require.Equal(t, 2, manager.calls)
	requireOrderVM(t, h.d, vm)
	placeholder, err := h.d.source.GetByName(t.Context(), name)
	require.NoError(t, err)
	require.Equal(t, api.SOURCETYPE_NSX_T, placeholder.SourceType)
	require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_AUTH_ERROR, placeholder.GetExternalConnectivityStatus())
}

// The duplicate filter runs only on current inventories. Which source the filter visits first depends on map order,
// so the scenario runs several times (#415).
func TestFullSyncSupersededSourceCannotHideMovedVM(t *testing.T) {
	for i := range 20 {
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			h := newOrderHarness(t)
			createInventorySource(t, h.d, "srca")
			createInventorySource(t, h.d, "srcb")
			full := h.full()
			first := h.fetch(full)
			src, err := h.d.source.GetByName(t.Context(), first.name)
			require.NoError(t, err)

			single := h.single(*src)
			h.fetch(single).reply <- orderReply{}
			h.wait(single)

			old := orderVM(first.name, "before move")
			first.reply <- orderReply{instances: migration.Instances{old}}
			second := h.fetch(full)
			require.NotEqual(t, first.name, second.name)
			current := orderVM(second.name, "after move")
			current.UUID = old.UUID
			current.Properties.UUID = old.UUID
			second.reply <- orderReply{instances: migration.Instances{current}}

			h.wait(full)
			requireOrderEmpty(t, h.d, first.name)
			requireOrderVM(t, h.d, current)
		})
	}
}
