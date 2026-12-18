package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	internalAPI "github.com/FuturFusion/migration-manager/internal/api"
	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/shared/api"
)

const nsxSharedPath = "/infra/segments/shared"

// fakeNSXClient is one NSX manager. Its expanded segments carry its name, so a network shows which manager enriched it.
type fakeNSXClient struct {
	name      string
	managers  []internalAPI.NSXComputeManager
	segments  []internalAPI.NSXSegment
	onGetVMs  func()
	zoneFail  int
	onZone    func(call int)
	expanded  []string
	zoneCalls []uuid.UUID
	connects  int
	closes    int
	ops       []string

	connectErr  error
	managersErr error
}

func (f *fakeNSXClient) Connect(context.Context) error {
	f.ops = append(f.ops, "Connect")
	f.connects++
	return f.connectErr
}

func (f *fakeNSXClient) Close() {
	f.ops = append(f.ops, "close")
	f.closes++
}

func (f *fakeNSXClient) GetComputeManagers(context.Context) ([]internalAPI.NSXComputeManager, error) {
	f.ops = append(f.ops, "GetComputeManagers")
	return f.managers, f.managersErr
}

func (f *fakeNSXClient) GetSegments(context.Context, bool) ([]internalAPI.NSXSegment, error) {
	f.ops = append(f.ops, "GetSegments")
	return f.segments, nil
}

func (f *fakeNSXClient) GetVMs(context.Context) ([]internalAPI.NSXVirtualMachine, error) {
	f.ops = append(f.ops, "GetVMs")
	if f.onGetVMs != nil {
		f.onGetVMs()
	}

	return nil, nil
}

func (f *fakeNSXClient) AddSegmentData(_ context.Context, segment *internalAPI.NSXSegment, _ []internalAPI.NSXVirtualMachine) (*internalAPI.NSXSegment, error) {
	f.ops = append(f.ops, "AddSegmentData")
	f.expanded = append(f.expanded, segment.Path)
	expanded := *segment
	expanded.Name = f.name + ":" + segment.Path
	return &expanded, nil
}

func (f *fakeNSXClient) GetTransportZone(_ context.Context, zoneUUID uuid.UUID) (*internalAPI.NSXTransportZone, error) {
	f.ops = append(f.ops, "GetTransportZone")
	f.zoneCalls = append(f.zoneCalls, zoneUUID)
	if f.onZone != nil {
		f.onZone(len(f.zoneCalls))
	}

	if f.zoneFail == len(f.zoneCalls) {
		return nil, errors.New("transport zone lookup failed")
	}

	return &internalAPI.NSXTransportZone{UUID: zoneUUID, Name: f.name}, nil
}

// useFakeNSXClients makes the enrichment use the fake NSX managers, by source name.
func useFakeNSXClients(t *testing.T, clients ...*fakeNSXClient) {
	t.Helper()

	orig := newNSXSyncClient
	t.Cleanup(func() { newNSXSyncClient = orig })
	byName := map[string]*fakeNSXClient{}
	for _, c := range clients {
		byName[c.name] = c
	}

	newNSXSyncClient = func(src api.Source) (nsxSyncClient, error) {
		c, ok := byName[src.Name]
		require.True(t, ok, src.Name)
		return c, nil
	}
}

func vCenterManager(host string) internalAPI.NSXComputeManager {
	return internalAPI.NSXComputeManager{Type: "vCenter", Server: host}
}

func nsxTestVCenter(t *testing.T, name string, host string) migration.Source {
	t.Helper()

	props, err := json.Marshal(map[string]string{"endpoint": "https://" + host})
	require.NoError(t, err)

	return migration.Source{Name: name, SourceType: api.SOURCETYPE_VMWARE, Properties: props}
}

func nsxTestSource(name string) migration.Source {
	return migration.Source{Name: name, SourceType: api.SOURCETYPE_NSX_T, Properties: json.RawMessage(`{"endpoint":"https://` + name + `"}`)}
}

func nsxTestNetwork(t *testing.T, srcName string, id string, segmentPath string, zone uuid.UUID) migration.Network {
	t.Helper()

	props, err := json.Marshal(internalAPI.VCenterNetworkProperties{SegmentPath: segmentPath, TransportZoneUUID: zone})
	require.NoError(t, err)

	return migration.Network{
		UUID:             uuid.New(),
		Type:             api.NETWORKTYPE_VMWARE_DISTRIBUTED_NSX,
		SourceSpecificID: id,
		Location:         "/net/" + id,
		Source:           srcName,
		Properties:       props,
	}
}

// enrichedBy returns the NSX manager that enriched the network ("" when none did) and the decoded NSX properties.
func enrichedBy(t *testing.T, network migration.Network) (string, internalAPI.NSXNetworkProperties) {
	t.Helper()

	var props internalAPI.NSXNetworkProperties
	require.NoError(t, json.Unmarshal(network.Properties, &props))
	if props.Segment.Name == "" {
		return "", props
	}

	return props.Source, props
}

// copyNetworks copies the networks with their properties, for a compare after a failed enrichment.
func copyNetworks(networksBySrc map[string]map[string]migration.Network) map[string]map[string]migration.Network {
	out := map[string]map[string]migration.Network{}
	for srcName, networks := range networksBySrc {
		out[srcName] = map[string]migration.Network{}
		for name, network := range networks {
			network.Properties = bytes.Clone(network.Properties)
			out[srcName][name] = network
		}
	}

	return out
}

func TestFetchNSXSourceDataClosesClient(t *testing.T) {
	failure := errors.New("injected NSX failure")
	for _, tc := range []struct {
		name      string
		last      string
		wantFound bool
		wantErr   error
		wantText  string
	}{
		{name: "factory_error", wantErr: failure, wantText: `Failed to create NSX source from source "nsx"`},
		{name: "connect_error", last: "Connect", wantErr: failure, wantText: `Failed to connect to source "nsx"`},
		{name: "managers_error", last: "GetComputeManagers", wantErr: failure, wantText: `Failed to fetch compute managers from source "nsx"`},
		{name: "no_match", last: "GetComputeManagers"},
		{name: "empty_segments", last: "GetVMs", wantFound: true},
		{name: "cancel_after_vms", last: "GetVMs", wantErr: context.Canceled},
		{name: "zone_error", last: "GetTransportZone", wantText: "transport zone lookup failed"},
		{name: "cancel_last_zone", last: "GetTransportZone", wantErr: context.Canceled},
		{name: "success", last: "GetTransportZone", wantFound: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			client := &fakeNSXClient{
				name:     "nsx",
				managers: []internalAPI.NSXComputeManager{vCenterManager("vc.example")},
				segments: []internalAPI.NSXSegment{{Path: nsxSharedPath}},
			}

			useFakeNSXClients(t, client)
			switch tc.name {
			case "factory_error":
				// Return a sentinel so premature cleanup is observable.
				newNSXSyncClient = func(api.Source) (nsxSyncClient, error) {
					return client, failure
				}

			case "connect_error":
				client.connectErr = failure
			case "managers_error":
				client.managersErr = failure
			case "no_match":
				client.managers = nil
			case "empty_segments":
				client.segments = nil
			case "cancel_after_vms":
				client.segments = nil
				client.onGetVMs = cancel
			case "zone_error":
				client.zoneFail = 2
			case "cancel_last_zone":
				client.onZone = func(call int) {
					if call == 2 {
						cancel()
					}
				}
			}

			vcenters := map[string]migration.Source{"vc": nsxTestVCenter(t, "vc", "vc.example")}
			zones := map[string]uuid.UUID{"a": {1}, "b": {2}}
			networks := map[string]map[string]migration.Network{"vc": {}}
			for id, zone := range zones {
				networks["vc"][id] = nsxTestNetwork(t, "vc", id, nsxSharedPath, zone)
			}

			before := copyNetworks(networks)
			found, err := fetchNSXSourceData(ctx, nsxTestSource(client.name), vcenters, networks)
			require.Equal(t, tc.wantFound, found)
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
			}

			if tc.wantText != "" {
				require.ErrorContains(t, err, tc.wantText)
			} else if tc.wantErr == nil {
				require.NoError(t, err)
			}

			if tc.last == "" {
				require.Zero(t, client.closes)
				require.Empty(t, client.ops)
				return
			}

			require.Equal(t, 1, client.closes)
			require.GreaterOrEqual(t, len(client.ops), 2)
			require.Equal(t, []string{tc.last, "close"}, client.ops[len(client.ops)-2:])
			if tc.last == "GetTransportZone" {
				require.Len(t, client.zoneCalls, 2)
			}

			if tc.name != "success" {
				require.Equal(t, before, networks)
				return
			}

			for id, zone := range zones {
				by, props := enrichedBy(t, networks["vc"][id])
				require.Equal(t, client.name, by, id)
				require.Equal(t, client.name+":"+nsxSharedPath, props.Segment.Name, id)
				require.Equal(t, zone, props.TransportZone.UUID, id)
			}
		})
	}
}

func TestFetchNSXSourceDataEnrichesEveryManagedVCenter(t *testing.T) {
	m1 := &fakeNSXClient{
		name:     "nsx-1",
		managers: []internalAPI.NSXComputeManager{vCenterManager("vc-a.example"), vCenterManager("vc-b.example")},
		segments: []internalAPI.NSXSegment{{Path: "/infra/segments/a"}, {Path: "/infra/segments/b"}},
	}

	useFakeNSXClients(t, m1)
	vcenters := map[string]migration.Source{"vc-a": nsxTestVCenter(t, "vc-a", "vc-a.example"), "vc-b": nsxTestVCenter(t, "vc-b", "vc-b.example")}
	networks := map[string]map[string]migration.Network{
		"vc-a": {"n-a": nsxTestNetwork(t, "vc-a", "n-a", "/infra/segments/a", uuid.Nil)},
		"vc-b": {"n-b": nsxTestNetwork(t, "vc-b", "n-b", "/infra/segments/b", uuid.Nil)},
	}

	found, err := fetchNSXSourceData(t.Context(), nsxTestSource("nsx-1"), vcenters, networks)
	require.NoError(t, err)
	require.True(t, found)
	for srcName, id := range map[string]string{"vc-a": "n-a", "vc-b": "n-b"} {
		by, _ := enrichedBy(t, networks[srcName][id])
		require.Equal(t, "nsx-1", by, id)
	}
}

func TestFetchNSXSourceDataLeavesAnUnmanagedVCenterAlone(t *testing.T) {
	m1 := &fakeNSXClient{
		name:     "nsx-1",
		managers: []internalAPI.NSXComputeManager{vCenterManager("vc-a.example")},
		segments: []internalAPI.NSXSegment{{Path: nsxSharedPath}},
	}

	useFakeNSXClients(t, m1)
	vcenters := map[string]migration.Source{"vc-a": nsxTestVCenter(t, "vc-a", "vc-a.example"), "vc-b": nsxTestVCenter(t, "vc-b", "vc-b.example")}
	networks := map[string]map[string]migration.Network{
		"vc-a": {"n-a": nsxTestNetwork(t, "vc-a", "n-a", nsxSharedPath, uuid.Nil)},
		"vc-b": {"n-b": nsxTestNetwork(t, "vc-b", "n-b", nsxSharedPath, uuid.Nil)},
	}

	before := bytes.Clone(networks["vc-b"]["n-b"].Properties)
	_, err := fetchNSXSourceData(t.Context(), nsxTestSource("nsx-1"), vcenters, networks)
	require.NoError(t, err)

	by, _ := enrichedBy(t, networks["vc-a"]["n-a"])
	require.Equal(t, "nsx-1", by)
	require.Equal(t, before, []byte(networks["vc-b"]["n-b"].Properties))
}

func TestFetchNSXSourceDataPublishesNothingWhenALookupFails(t *testing.T) {
	zone1, zone2 := uuid.New(), uuid.New()
	m1 := &fakeNSXClient{
		name:     "nsx-1",
		managers: []internalAPI.NSXComputeManager{vCenterManager("vc-a.example")},
		segments: []internalAPI.NSXSegment{{Path: "/infra/segments/a"}},
	}

	m2 := &fakeNSXClient{
		name:     "nsx-2",
		managers: []internalAPI.NSXComputeManager{vCenterManager("vc-b.example")},
		segments: []internalAPI.NSXSegment{{Path: "/infra/segments/b1"}, {Path: "/infra/segments/b2"}},
		zoneFail: 2,
	}

	useFakeNSXClients(t, m1, m2)
	vcenters := map[string]migration.Source{"vc-a": nsxTestVCenter(t, "vc-a", "vc-a.example"), "vc-b": nsxTestVCenter(t, "vc-b", "vc-b.example")}
	networks := map[string]map[string]migration.Network{
		"vc-a": {"n-a": nsxTestNetwork(t, "vc-a", "n-a", "/infra/segments/a", uuid.Nil)},
		"vc-b": {
			"n-b1": nsxTestNetwork(t, "vc-b", "n-b1", "/infra/segments/b1", zone1),
			"n-b2": nsxTestNetwork(t, "vc-b", "n-b2", "/infra/segments/b2", zone2),
		},
	}

	_, err := fetchNSXSourceData(t.Context(), nsxTestSource("nsx-1"), vcenters, networks)
	require.NoError(t, err)
	snapshot := copyNetworks(networks)

	// The second zone lookup of nsx-2 fails after its first network was enriched: nothing of nsx-2 is published, and the
	// network that nsx-1 enriched stays.
	_, err = fetchNSXSourceData(t.Context(), nsxTestSource("nsx-2"), vcenters, networks)
	require.Error(t, err)
	require.Len(t, m2.zoneCalls, 2)
	require.Equal(t, snapshot, networks)
	by, _ := enrichedBy(t, networks["vc-a"]["n-a"])
	require.Equal(t, "nsx-1", by)
}

func TestFetchNSXSourceDataExpandsASharedPathOnce(t *testing.T) {
	zone1, zone2 := uuid.New(), uuid.New()
	m1 := &fakeNSXClient{
		name:     "nsx-1",
		managers: []internalAPI.NSXComputeManager{vCenterManager("vc-a.example")},
		segments: []internalAPI.NSXSegment{{Path: nsxSharedPath}, {Path: nsxSharedPath}},
	}

	useFakeNSXClients(t, m1)
	vcenters := map[string]migration.Source{"vc-a": nsxTestVCenter(t, "vc-a", "vc-a.example")}

	// Opaque NSX networks: the only NSX network type of this vCenter.
	n1 := nsxTestNetwork(t, "vc-a", "n-1", nsxSharedPath, zone1)
	n2 := nsxTestNetwork(t, "vc-a", "n-2", nsxSharedPath, zone2)
	n1.Type = api.NETWORKTYPE_VMWARE_NSX
	n2.Type = api.NETWORKTYPE_VMWARE_NSX
	networks := map[string]map[string]migration.Network{"vc-a": {"n-1": n1, "n-2": n2}}

	_, err := fetchNSXSourceData(t.Context(), nsxTestSource("nsx-1"), vcenters, networks)
	require.NoError(t, err)
	require.Equal(t, []string{nsxSharedPath}, m1.expanded)
	require.ElementsMatch(t, []uuid.UUID{zone1, zone2}, m1.zoneCalls)
	for id, zone := range map[string]uuid.UUID{"n-1": zone1, "n-2": zone2} {
		by, props := enrichedBy(t, networks["vc-a"][id])
		require.Equal(t, "nsx-1", by, id)
		require.Equal(t, zone, props.TransportZone.UUID, id)
	}
}

func TestFetchNSXSourceDataStopsWhenTheContextEnds(t *testing.T) {
	t.Run("cancelled before the segments are matched", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		m1 := &fakeNSXClient{
			name:     "nsx-1",
			managers: []internalAPI.NSXComputeManager{vCenterManager("vc-a.example")},
			segments: []internalAPI.NSXSegment{{Path: nsxSharedPath}},
			onGetVMs: cancel,
		}

		useFakeNSXClients(t, m1)
		vcenters := map[string]migration.Source{"vc-a": nsxTestVCenter(t, "vc-a", "vc-a.example")}
		networks := map[string]map[string]migration.Network{"vc-a": {"n-a": nsxTestNetwork(t, "vc-a", "n-a", nsxSharedPath, uuid.Nil)}}
		snapshot := copyNetworks(networks)

		_, err := fetchNSXSourceData(ctx, nsxTestSource("nsx-1"), vcenters, networks)
		require.ErrorIs(t, err, context.Canceled)
		require.Empty(t, m1.expanded)
		require.Equal(t, snapshot, networks)
	})

	t.Run("cancelled while the manager has no segments", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		m1 := &fakeNSXClient{
			name:     "nsx-1",
			managers: []internalAPI.NSXComputeManager{vCenterManager("vc-a.example")},
			onGetVMs: cancel,
		}

		useFakeNSXClients(t, m1)
		vcenters := map[string]migration.Source{"vc-a": nsxTestVCenter(t, "vc-a", "vc-a.example")}
		networks := map[string]map[string]migration.Network{"vc-a": {"n-a": nsxTestNetwork(t, "vc-a", "n-a", nsxSharedPath, uuid.Nil)}}

		found, err := fetchNSXSourceData(ctx, nsxTestSource("nsx-1"), vcenters, networks)
		require.ErrorIs(t, err, context.Canceled)
		require.False(t, found)
	})

	t.Run("cancelled during the last lookup", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		zone := uuid.New()
		m1 := &fakeNSXClient{
			name:     "nsx-1",
			managers: []internalAPI.NSXComputeManager{vCenterManager("vc-a.example")},
			segments: []internalAPI.NSXSegment{{Path: nsxSharedPath}},
			onZone:   func(int) { cancel() },
		}

		useFakeNSXClients(t, m1)
		vcenters := map[string]migration.Source{"vc-a": nsxTestVCenter(t, "vc-a", "vc-a.example")}
		networks := map[string]map[string]migration.Network{"vc-a": {"n-a": nsxTestNetwork(t, "vc-a", "n-a", nsxSharedPath, zone)}}
		snapshot := copyNetworks(networks)

		_, err := fetchNSXSourceData(ctx, nsxTestSource("nsx-1"), vcenters, networks)
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, snapshot, networks)
	})

	t.Run("checked for every segment", func(t *testing.T) {
		segments := make([]internalAPI.NSXSegment, 0, 50)
		for i := range 50 {
			segments = append(segments, internalAPI.NSXSegment{Path: "/infra/segments/other-" + strconv.Itoa(i)})
		}

		m1 := &fakeNSXClient{name: "nsx-1", managers: []internalAPI.NSXComputeManager{vCenterManager("vc-a.example")}, segments: segments}
		useFakeNSXClients(t, m1)
		vcenters := map[string]migration.Source{"vc-a": nsxTestVCenter(t, "vc-a", "vc-a.example")}
		networks := map[string]map[string]migration.Network{"vc-a": {"n-a": nsxTestNetwork(t, "vc-a", "n-a", nsxSharedPath, uuid.Nil)}}
		ctx := &errCountingContext{Context: t.Context()}

		found, err := fetchNSXSourceData(ctx, nsxTestSource("nsx-1"), vcenters, networks)
		require.NoError(t, err)
		require.True(t, found)
		require.GreaterOrEqual(t, ctx.errCalls, len(segments))
	})
}

// errCountingContext counts the Err calls, to show that a loop checks the context on each pass.
type errCountingContext struct {
	context.Context
	errCalls int
}

func (c *errCountingContext) Err() error {
	c.errCalls++
	return c.Context.Err()
}

func TestSyncAllSourcesEnrichesEachVCenterFromItsOwnNSXManager(t *testing.T) {
	origSource := source.NewVMSource
	t.Cleanup(func() { source.NewVMSource = origSource })

	d := daemonSetup(t)
	vcs := map[string]string{"vc-a": "vc-a.example", "vc-b": "vc-b.example"}
	for name, host := range vcs {
		props, err := json.Marshal(map[string]string{"endpoint": "https://" + host, "username": "admin", "password": "secret", "connectivity_status": "OK"})
		require.NoError(t, err)
		_, err = d.source.Create(t.Context(), migration.Source{Name: name, SourceType: api.SOURCETYPE_VMWARE, Properties: props})
		require.NoError(t, err)
	}

	for _, name := range []string{"nsx-1", "nsx-2"} {
		_, err := d.source.Create(t.Context(), migration.Source{
			Name:       name,
			SourceType: api.SOURCETYPE_NSX_T,
			Properties: json.RawMessage(`{"endpoint":"https://` + name + `","username":"admin","password":"secret","connectivity_status":"OK"}`),
		})
		require.NoError(t, err)
	}

	// Both NSX managers have a segment with the same path. Each one manages one vCenter. vc-b also has an NSX network that
	// no segment matches.
	useFakeNSXClients(t,
		&fakeNSXClient{name: "nsx-1", managers: []internalAPI.NSXComputeManager{vCenterManager("vc-a.example")}, segments: []internalAPI.NSXSegment{{Path: nsxSharedPath}}},
		&fakeNSXClient{name: "nsx-2", managers: []internalAPI.NSXComputeManager{vCenterManager("vc-b.example")}, segments: []internalAPI.NSXSegment{{Path: nsxSharedPath}}},
	)

	inventory := map[string]struct {
		vm       migration.Instance
		networks migration.Networks
	}{
		"vc-a": {createInventoryInstance(t, d, "vc-a", "vm-a", "vm-a", "n-a"), migration.Networks{nsxTestNetwork(t, "vc-a", "n-a", nsxSharedPath, uuid.Nil)}},
		"vc-b": {createInventoryInstance(t, d, "vc-b", "vm-b", "vm-b", "n-b", "n-c"), migration.Networks{nsxTestNetwork(t, "vc-b", "n-b", nsxSharedPath, uuid.Nil), nsxTestNetwork(t, "vc-b", "n-c", "/infra/segments/none", uuid.Nil)}},
	}

	connect, disconnect := trackSourceConnections(t)
	source.NewVMSource = func(s api.Source) (source.Source, error) {
		inv, ok := inventory[s.Name]
		require.True(t, ok, s.Name)
		return &source.SourceMock{
			TimeoutFunc:    func() time.Duration { return time.Minute },
			ConnectFunc:    connect,
			DisconnectFunc: disconnect,
			GetAllVMsFunc: func(context.Context, ...string) (migration.Instances, migration.Networks, migration.Warnings, error) {
				return migration.Instances{inv.vm}, inv.networks, nil, nil
			},
		}, nil
	}

	require.NoError(t, d.trySyncAllSources(t.Context()))

	for srcName, want := range map[string]map[string]string{"vc-a": {"n-a": "nsx-1"}, "vc-b": {"n-b": "nsx-2", "n-c": ""}} {
		for id, manager := range want {
			network, err := d.network.GetByNameAndSource(t.Context(), id, srcName)
			require.NoError(t, err, id)
			by, props := enrichedBy(t, *network)
			require.Equal(t, manager, by, id)
			if manager != "" {
				require.Equal(t, manager+":"+nsxSharedPath, props.Segment.Name, id)
			}
		}
	}

	// The network that no NSX manager enriched keeps its warning, and only that network.
	missing := syncWarningsMatching(t, d, func(w migration.Warning) bool { return w.Type == api.InstanceMissingNetworkSource })
	require.Len(t, missing, 1)
	require.Equal(t, "vc-b", missing[0].Entity)
	require.Equal(t, []string{`No NSX source for network "/net/n-c"`}, missing[0].Messages)
}

func TestSyncOneSourceStopsAtAQualifyingNSXSourceWithoutMatches(t *testing.T) {
	origSource := source.NewVMSource
	origLookup := asVMwareForLookup
	t.Cleanup(func() {
		source.NewVMSource = origSource
		asVMwareForLookup = origLookup
	})

	d := daemonSetup(t)
	src := createInventorySource(t, d, "src")
	for _, name := range []string{"nsx-1", "nsx-2"} {
		_, err := d.source.Create(t.Context(), migration.Source{
			Name:       name,
			SourceType: api.SOURCETYPE_NSX_T,
			Properties: json.RawMessage(`{"endpoint":"https://` + name + `","username":"admin","password":"secret","connectivity_status":"OK"}`),
		})
		require.NoError(t, err)
	}

	// Both NSX managers manage the vCenter (createInventorySource uses https://vcenter); no segment matches its network.
	m1 := &fakeNSXClient{name: "nsx-1", managers: []internalAPI.NSXComputeManager{vCenterManager("vcenter")}, segments: []internalAPI.NSXSegment{{Path: "/infra/segments/none"}}}
	m2 := &fakeNSXClient{name: "nsx-2", managers: []internalAPI.NSXComputeManager{vCenterManager("vcenter")}, segments: []internalAPI.NSXSegment{{Path: "/infra/segments/none"}}}
	useFakeNSXClients(t, m1, m2)
	asVMwareForLookup = func(source.Source) (nsxManagerReader, bool) {
		t.Fatal("the NSX manager lookup must not run after a qualifying NSX source")
		return nil, false
	}

	vm := createInventoryInstance(t, d, "src", "vm1", "vm-1", "n-1")
	network := nsxTestNetwork(t, "src", "n-1", nsxSharedPath, uuid.Nil)
	connect, disconnect := trackSourceConnections(t)
	source.NewVMSource = func(api.Source) (source.Source, error) {
		return &source.SourceMock{
			TimeoutFunc:    func() time.Duration { return time.Minute },
			ConnectFunc:    connect,
			DisconnectFunc: disconnect,
			GetAllVMsFunc: func(context.Context, ...string) (migration.Instances, migration.Networks, migration.Warnings, error) {
				return migration.Instances{vm}, migration.Networks{network}, nil, nil
			},
		}, nil
	}

	require.NoError(t, d.syncOneSource(t.Context(), src))

	// The first NSX source qualified without a match, so the second one was not asked.
	require.Equal(t, 1, m1.connects+m2.connects)
}
