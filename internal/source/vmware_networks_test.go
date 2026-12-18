package source

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi/find"
	"github.com/vmware/govmomi/object"
	"github.com/vmware/govmomi/simulator"
	"github.com/vmware/govmomi/vim25"
	"github.com/vmware/govmomi/vim25/mo"
	"github.com/vmware/govmomi/vim25/types"

	internalAPI "github.com/FuturFusion/migration-manager/internal/api"
	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/shared/api"
)

const (
	testZone        = "5a4d6c1e-2b3f-4e5d-8a9b-0c1d2e3f4a5b"
	testSegmentPath = "com.vmware.opaquenetwork.segment.path"
)

func testPortgroup(backing string, zone string, vlan types.BaseVmwareDistributedVirtualSwitchVlanSpec) mo.DistributedVirtualPortgroup {
	const ref = "dvportgroup-1"

	var pg mo.DistributedVirtualPortgroup
	pg.Self = types.ManagedObjectReference{Type: "DistributedVirtualPortgroup", Value: ref}
	pg.Name = "web"
	pg.Key = ref
	pg.Config = types.DVPortgroupConfigInfo{
		Key:               ref,
		BackingType:       backing,
		SegmentId:         "/infra/segments/web",
		TransportZoneUuid: zone,
		DefaultPortConfig: &types.VMwareDVSPortSetting{Vlan: vlan},
	}

	return pg
}

func testNSXPortgroup(zone string) mo.DistributedVirtualPortgroup {
	return testPortgroup("nsx", zone, &types.VmwareDistributedVirtualSwitchVlanIdSpec{VlanId: 10})
}

func testOpaqueNetwork(summary types.BaseNetworkSummary, options ...types.BaseOptionValue) mo.OpaqueNetwork {
	var on mo.OpaqueNetwork
	on.Self = types.ManagedObjectReference{Type: "OpaqueNetwork", Value: "opaquenetwork-1"}
	on.Name = "seg"
	on.Summary = summary
	on.ExtraConfig = options

	return on
}

func testStandardNetwork(summary types.BaseNetworkSummary) mo.Network {
	var n mo.Network
	n.Self = types.ManagedObjectReference{Type: "Network", Value: "network-1"}
	n.Name = "lan"
	n.Summary = summary

	return n
}

func TestVCenterNetwork(t *testing.T) {
	s := &InternalVMwareSource{}
	s.Name = "src"

	ref := func(typ string, value string) networkRef {
		return newNetworkRef(types.ManagedObjectReference{Type: typ, Value: value})
	}

	pgRef := ref("DistributedVirtualPortgroup", "dvportgroup-1")
	opaqueRef := ref("OpaqueNetwork", "opaquenetwork-1")
	standardRef := ref("Network", "network-1")
	locations := map[string]string{
		"dvportgroup-1": "/DC0/network/web",
		"seg_1":         "/DC0/network/seg",
		"network-1":     "/DC0/network/lan",
		"network_7":     "/DC0/network/lan7",
	}

	segment := &types.OptionValue{Key: testSegmentPath, Value: "/infra/segments/seg"}
	badSegment := &types.OptionValue{Key: testSegmentPath, Value: int32(5)}
	opaqueSummary := &types.OpaqueNetworkSummary{OpaqueNetworkId: "seg 1"}
	standardSummary := &types.NetworkSummary{Network: &types.ManagedObjectReference{Type: "Network", Value: "network-1"}}
	var typedNilSummary *types.OpaqueNetworkSummary

	otherServer := testNSXPortgroup(testZone)
	otherServer.Self.ServerGUID = "another-server"

	nsxPG := &migration.Network{SourceSpecificID: "dvportgroup-1", Type: api.NETWORKTYPE_VMWARE_DISTRIBUTED_NSX, Location: "/DC0/network/web", Source: "src"}
	opaqueNet := &migration.Network{SourceSpecificID: "seg_1", Type: api.NETWORKTYPE_VMWARE_NSX, Location: "/DC0/network/seg", Source: "src"}
	badZoneWarning := `Network "/DC0/network/web" was kept without its NSX transport zone: the transport zone UUID "not-a-uuid" is not valid`

	cases := []struct {
		name      string
		obj       any
		refs      map[networkRef]bool
		locations map[string]string

		wantNetwork *migration.Network
		wantProps   internalAPI.VCenterNetworkProperties
		wantWarning string
		wantErr     string
	}{
		{
			name: "out-of-scope NSX port group with a bad zone UUID",
			obj:  testNSXPortgroup("not-a-uuid"),
			refs: map[networkRef]bool{opaqueRef: true},
		},
		{
			name: "out-of-scope opaque network without a summary",
			obj:  testOpaqueNetwork(nil, segment),
			refs: map[networkRef]bool{pgRef: true},
		},
		{
			name: "out-of-scope standard network without a summary",
			obj:  testStandardNetwork(nil),
			refs: map[networkRef]bool{pgRef: true},
		},
		{
			name:      "an object that is not a network",
			obj:       mo.Folder{},
			refs:      map[networkRef]bool{pgRef: true, ref("", ""): true},
			locations: map[string]string{"": "/DC0/network/unused"},
		},
		{
			name:        "in-scope NSX port group with a bad zone UUID is kept without its zone",
			obj:         testNSXPortgroup("not-a-uuid"),
			refs:        map[networkRef]bool{pgRef: true},
			wantNetwork: nsxPG,
			wantProps:   internalAPI.VCenterNetworkProperties{SegmentPath: "/infra/segments/web", VlanID: 10},
			wantWarning: badZoneWarning,
		},
		{
			name:        "in-scope NSX port group with a bad last hex digit in the zone UUID",
			obj:         testNSXPortgroup("5a4d6c1e-2b3f-4e5d-8a9b-0c1d2e3f4a5z"),
			refs:        map[networkRef]bool{pgRef: true},
			wantNetwork: nsxPG,
			wantProps:   internalAPI.VCenterNetworkProperties{SegmentPath: "/infra/segments/web", VlanID: 10},
			wantWarning: `Network "/DC0/network/web" was kept without its NSX transport zone: the transport zone UUID "5a4d6c1e-2b3f-4e5d-8a9b-0c1d2e3f4a5z" is not valid`,
		},
		{
			name:        "in-scope NSX port group without a zone UUID",
			obj:         testNSXPortgroup(""),
			refs:        map[networkRef]bool{pgRef: true},
			wantNetwork: nsxPG,
			wantProps:   internalAPI.VCenterNetworkProperties{SegmentPath: "/infra/segments/web", VlanID: 10},
		},
		{
			name:        "in-scope NSX port group with a valid zone UUID",
			obj:         testNSXPortgroup(testZone),
			refs:        map[networkRef]bool{pgRef: true},
			wantNetwork: nsxPG,
			wantProps:   internalAPI.VCenterNetworkProperties{SegmentPath: "/infra/segments/web", VlanID: 10, TransportZoneUUID: uuid.MustParse(testZone)},
		},
		{
			name: "in-scope NSX port group with a bad zone UUID and no segment",
			obj: func() mo.DistributedVirtualPortgroup {
				pg := testNSXPortgroup("not-a-uuid")
				pg.Config.SegmentId = ""
				return pg
			}(),
			refs:        map[networkRef]bool{pgRef: true},
			wantNetwork: nsxPG,
			wantProps:   internalAPI.VCenterNetworkProperties{VlanID: 10},
			wantWarning: badZoneWarning,
		},
		{
			name:        "ordinary port group with zone text is not NSX",
			obj:         testPortgroup("", "not-a-uuid", &types.VmwareDistributedVirtualSwitchVlanIdSpec{VlanId: 42}),
			refs:        map[networkRef]bool{pgRef: true},
			wantNetwork: &migration.Network{SourceSpecificID: "dvportgroup-1", Type: api.NETWORKTYPE_VMWARE_DISTRIBUTED, Location: "/DC0/network/web", Source: "src"},
			wantProps:   internalAPI.VCenterNetworkProperties{VlanID: 42},
		},
		{
			name: "ordinary port group with trunk ranges",
			obj: testPortgroup("", "", &types.VmwareDistributedVirtualSwitchTrunkVlanSpec{VlanId: []types.NumericRange{
				{Start: 10, End: 20},
				{Start: 40, End: 40},
			}}),
			refs:        map[networkRef]bool{pgRef: true},
			wantNetwork: &migration.Network{SourceSpecificID: "dvportgroup-1", Type: api.NETWORKTYPE_VMWARE_DISTRIBUTED, Location: "/DC0/network/web", Source: "src"},
			wantProps:   internalAPI.VCenterNetworkProperties{VlanRanges: []string{"10-20", "40-40"}},
		},
		{
			name:        "in-scope opaque network with a segment path",
			obj:         testOpaqueNetwork(opaqueSummary, segment),
			refs:        map[networkRef]bool{opaqueRef: true},
			wantNetwork: opaqueNet,
			wantProps:   internalAPI.VCenterNetworkProperties{SegmentPath: "/infra/segments/seg"},
		},
		{
			name:        "in-scope opaque network with a segment path of another type is kept without it",
			obj:         testOpaqueNetwork(opaqueSummary, badSegment),
			refs:        map[networkRef]bool{opaqueRef: true},
			wantNetwork: opaqueNet,
			wantWarning: `Network "/DC0/network/seg" was kept without its NSX segment path: Option "com.vmware.opaquenetwork.segment.path" has a value of type int32, expected a string`,
		},
		{
			name:        "in-scope opaque network without a segment option",
			obj:         testOpaqueNetwork(opaqueSummary),
			refs:        map[networkRef]bool{opaqueRef: true},
			wantNetwork: opaqueNet,
		},
		{
			name:    "in-scope opaque network without a summary stays an error",
			obj:     testOpaqueNetwork(nil, segment),
			refs:    map[networkRef]bool{opaqueRef: true},
			wantErr: `Opaque network "seg" has an unexpected summary type <nil>`,
		},
		{
			name:    "in-scope opaque network with a typed nil summary stays an error",
			obj:     testOpaqueNetwork(typedNilSummary, segment),
			refs:    map[networkRef]bool{opaqueRef: true},
			wantErr: `Opaque network "seg" has an unexpected summary type *types.OpaqueNetworkSummary`,
		},
		{
			name:    "in-scope opaque network with a standard summary stays an error",
			obj:     testOpaqueNetwork(standardSummary, segment),
			refs:    map[networkRef]bool{opaqueRef: true},
			wantErr: `Opaque network "seg" has an unexpected summary type *types.NetworkSummary`,
		},
		{
			name:        "in-scope standard network",
			obj:         testStandardNetwork(standardSummary),
			refs:        map[networkRef]bool{standardRef: true},
			wantNetwork: &migration.Network{SourceSpecificID: "network-1", Type: api.NETWORKTYPE_VMWARE_STANDARD, Location: "/DC0/network/lan", Source: "src"},
		},
		{
			name: "a listed reference of another type with the same value",
			obj:  testNSXPortgroup(testZone),
			refs: map[networkRef]bool{ref("Network", "dvportgroup-1"): true},
		},
		{
			name: "a listed reference of the same type with another value",
			obj:  testNSXPortgroup(testZone),
			refs: map[networkRef]bool{ref("DistributedVirtualPortgroup", "dvportgroup-2"): true},
		},
		{
			name: "a listed reference value is not normalised like a network ID",
			obj: func() mo.Network {
				n := testStandardNetwork(&types.NetworkSummary{Network: &types.ManagedObjectReference{Type: "Network", Value: "network_7"}})
				n.Self.Value = "network_7"
				return n
			}(),
			refs: map[networkRef]bool{ref("Network", "network 7"): true},
		},
		{
			name:        "a reference with another server GUID is still in scope",
			obj:         otherServer,
			refs:        map[networkRef]bool{pgRef: true},
			wantNetwork: nsxPG,
			wantProps:   internalAPI.VCenterNetworkProperties{SegmentPath: "/infra/segments/web", VlanID: 10, TransportZoneUUID: uuid.MustParse(testZone)},
		},
		{
			name:      "an in-scope network that the configured paths did not map",
			obj:       testNSXPortgroup(testZone),
			refs:      map[networkRef]bool{pgRef: true},
			locations: map[string]string{"network-1": "/DC0/network/lan"},
		},
		{
			name:      "an unmapped in-scope network with a bad zone UUID gives no warning",
			obj:       testNSXPortgroup("not-a-uuid"),
			refs:      map[networkRef]bool{pgRef: true},
			locations: map[string]string{"network-1": "/DC0/network/lan"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			networkLocations := locations
			if tc.locations != nil {
				networkLocations = tc.locations
			}

			network, warning, err := s.vcenterNetwork(tc.obj, networkLocations, tc.refs)
			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
				require.Nil(t, network)
				require.Nil(t, warning)
				return
			}

			require.NoError(t, err)
			if tc.wantWarning == "" {
				require.Nil(t, warning)
			} else {
				require.NotNil(t, warning)
				require.Equal(t, api.NetworkImportFailed, warning.Type)
				require.Equal(t, "src", warning.Entity)
				require.Equal(t, []string{tc.wantWarning}, warning.Messages)
			}

			if tc.wantNetwork == nil {
				require.Nil(t, network)
				return
			}

			require.NotNil(t, network)
			var props internalAPI.VCenterNetworkProperties
			require.NoError(t, json.Unmarshal(network.Properties, &props))
			require.Equal(t, tc.wantProps, props)

			got := *network
			got.Properties = nil
			require.Equal(t, *tc.wantNetwork, got)
		})
	}
}

// TestGetAllVMsNetworkScope runs the inventory against two datacenters with an NSX port group each. The simulator
// gives NSX port groups no transport zone UUID; the one in DC1 gets a malformed one.
func TestGetAllVMsNetworkScope(t *testing.T) {
	model := simulator.VPX()
	model.Datacenter = 2
	model.PortgroupNSX = 1
	require.NoError(t, model.Run(func(ctx context.Context, c *vim25.Client) error {
		prepareInventoryVMs(t, model)

		finder := find.NewFinder(c)
		badPG, err := finder.Network(ctx, "/DC1/network/DC1_NSXPG0")
		require.NoError(t, err)

		pg, ok := model.Map().Get(badPG.Reference()).(*simulator.DistributedVirtualPortgroup)
		require.True(t, ok)
		require.Equal(t, "nsx", pg.Config.BackingType)
		require.Empty(t, pg.Config.TransportZoneUuid)
		require.NotEmpty(t, pg.Config.SegmentId)
		pg.Config.TransportZoneUuid = "not-a-uuid"
		segmentID := pg.Config.SegmentId

		// The finder also lists the distributed switch, which is not a network object of the view. The expected IDs come
		// from the simulator objects, not from production code.
		expected := func(t *testing.T, path string) []string {
			t.Helper()

			refs, err := finder.NetworkList(ctx, path)
			require.NoError(t, err)

			want := make([]string, 0, len(refs))
			for _, n := range refs {
				switch n.Reference().Type {
				case "Network", "DistributedVirtualPortgroup", "OpaqueNetwork":
					want = append(want, simNetworkID(t, model, n.Reference())+"|"+n.GetInventoryPath())
				}
			}

			slices.Sort(want)
			return want
		}

		returned := func(t *testing.T, networks migration.Networks) []string {
			t.Helper()

			got := make([]string, 0, len(networks))
			for _, n := range networks {
				require.Equal(t, "src", n.Source)
				got = append(got, n.SourceSpecificID+"|"+n.Location)
			}

			slices.Sort(got)
			return got
		}

		networkWarnings := func(warnings migration.Warnings) migration.Warnings {
			matches := make(migration.Warnings, 0, len(warnings))
			for _, w := range warnings {
				if w.Type == api.NetworkImportFailed {
					matches = append(matches, w)
				}
			}

			return matches
		}

		vmCount := func(t *testing.T, path string) int {
			t.Helper()

			vms, err := finder.VirtualMachineList(ctx, path)
			require.NoError(t, err)
			return len(vms)
		}

		for _, dc := range []string{"/DC0/...", "/DC1/..."} {
			require.NotZero(t, vmCount(t, dc))
			require.NotEmpty(t, expected(t, dc))
		}

		t.Run("the bad port group is outside the configured datacenter", func(t *testing.T) {
			s := inventoryTestSource(t, c, "/DC0/...")
			vms, networks, warnings, err := s.GetAllVMs(ctx)
			require.NoError(t, err)
			require.Len(t, vms, vmCount(t, "/DC0/..."))
			require.Equal(t, expected(t, "/DC0/..."), returned(t, networks))
			require.Empty(t, networkWarnings(warnings))
		})

		t.Run("the bad port group is inside the configured datacenter", func(t *testing.T) {
			s := inventoryTestSource(t, c)
			vms, networks, warnings, err := s.GetAllVMs(ctx)
			require.NoError(t, err)
			require.Len(t, vms, vmCount(t, "/..."))
			require.Equal(t, expected(t, "/..."), returned(t, networks))
			importWarnings := networkWarnings(warnings)
			require.Len(t, importWarnings, 1)
			require.Equal(t, []string{`Network "/DC1/network/DC1_NSXPG0" was kept without its NSX transport zone: the transport zone UUID "not-a-uuid" is not valid`}, importWarnings[0].Messages)

			badID := strings.ReplaceAll(pg.Key, " ", "_")
			found := 0
			for _, n := range networks {
				if n.SourceSpecificID != badID {
					continue
				}

				found++
				require.Equal(t, api.NETWORKTYPE_VMWARE_DISTRIBUTED_NSX, n.Type)
				var props internalAPI.VCenterNetworkProperties
				require.NoError(t, json.Unmarshal(n.Properties, &props))
				require.Equal(t, uuid.Nil, props.TransportZoneUUID)
				require.Equal(t, segmentID, props.SegmentPath)
			}

			require.Equal(t, 1, found)
		})

		return nil
	}))
}

// simNetworkID reads the ID that VM NIC backings use from a simulator network object, without production code.
func simNetworkID(t *testing.T, model *simulator.Model, ref types.ManagedObjectReference) string {
	t.Helper()

	var id string
	switch obj := model.Map().Get(ref).(type) {
	case *mo.Network:
		id = obj.Summary.GetNetworkSummary().Network.Value
	case *simulator.DistributedVirtualPortgroup:
		id = obj.Key
	case *mo.OpaqueNetwork:
		summary, ok := obj.Summary.(*types.OpaqueNetworkSummary)
		require.True(t, ok)
		id = summary.OpaqueNetworkId
	default:
		require.Failf(t, "unexpected network object", "%T", obj)
	}

	return strings.ReplaceAll(id, " ", "_")
}

func testOpaqueAt(self string, id string, segment any) mo.OpaqueNetwork {
	on := testOpaqueNetwork(&types.OpaqueNetworkSummary{OpaqueNetworkId: id}, &types.OptionValue{Key: testSegmentPath, Value: segment})
	on.Self.Value = self

	return on
}

func TestNetworkObjectID(t *testing.T) {
	standard := testStandardNetwork(&types.NetworkSummary{Network: &types.ManagedObjectReference{Type: "Network", Value: "network-10"}})
	standard.Self.Value = "network-9"

	pg := testNSXPortgroup(testZone)
	pg.Self.Value = "dvportgroup-7"
	pg.Key = "pg-blue"

	var typedNilSummary *types.OpaqueNetworkSummary

	cases := []struct {
		name    string
		obj     any
		wantID  string
		wantErr string
	}{
		{name: "standard network uses its summary network value", obj: standard, wantID: "network-10"},
		{name: "port group uses its key", obj: pg, wantID: "pg-blue"},
		{name: "opaque network uses its opaque ID with spaces replaced", obj: testOpaqueAt("opaquenetwork-2", "segment east", "/seg"), wantID: "segment_east"},
		{name: "opaque network without a summary", obj: testOpaqueNetwork(nil), wantErr: `Opaque network "seg" has an unexpected summary type <nil>`},
		{name: "opaque network with a typed nil summary", obj: testOpaqueNetwork(typedNilSummary), wantErr: `Opaque network "seg" has an unexpected summary type *types.OpaqueNetworkSummary`},
		{name: "opaque network with a standard summary", obj: testOpaqueNetwork(&types.NetworkSummary{}), wantErr: `Opaque network "seg" has an unexpected summary type *types.NetworkSummary`},
		{name: "another object", obj: mo.Folder{}, wantID: ""},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			id, err := networkObjectID(tc.obj)
			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
				return
			}

			require.NoError(t, err)
			require.Equal(t, tc.wantID, id)
		})
	}
}

// viewNetwork is the part of a converted network that TestNetworksFromView compares.
type viewNetwork struct {
	id       string
	netType  api.NetworkType
	location string
	segment  string
}

func TestNetworksFromView(t *testing.T) {
	s := &InternalVMwareSource{}
	s.Name = "src"

	sel := func(typ string, value string, location string) selectedNetwork {
		return selectedNetwork{ref: newNetworkRef(types.ManagedObjectReference{Type: typ, Value: value}), location: location}
	}

	keyedPG := testNSXPortgroup(testZone)
	keyedPG.Self.Value = "dvportgroup-7"
	keyedPG.Key = "pg-blue"

	standard := testStandardNetwork(&types.NetworkSummary{Network: &types.ManagedObjectReference{Type: "Network", Value: "network-10"}})
	standard.Self.Value = "network-9"

	opaqueA := testOpaqueAt("opaquenetwork-a", "shared", "/seg/a")
	opaqueB := testOpaqueAt("opaquenetwork-b", "shared", "/seg/b")
	opaqueC := testOpaqueAt("opaquenetwork-c", "other", "/seg/c")
	brokenA := testOpaqueAt("opaquenetwork-a", "shared", int32(5))
	spaced := testOpaqueAt("opaquenetwork-s", "segment east", "/seg/east")

	badSummary := testOpaqueNetwork(nil)
	badSummary.Self.Value = "opaquenetwork-x"

	selA := sel("OpaqueNetwork", "opaquenetwork-a", "/DC0/network/a")
	selB := sel("OpaqueNetwork", "opaquenetwork-b", "/DC1/network/b")
	selC := sel("OpaqueNetwork", "opaquenetwork-c", "/DC0/network/c")

	cases := []struct {
		name     string
		results  []any
		selected []selectedNetwork

		wantNetworks []viewNetwork
		wantIndex    map[string]string
		wantWarnings []string
		wantErr      string
	}{
		{
			name:         "port group key differs from its reference",
			results:      []any{keyedPG},
			selected:     []selectedNetwork{sel("DistributedVirtualPortgroup", "dvportgroup-7", "/DC0/network/blue")},
			wantNetworks: []viewNetwork{{"pg-blue", api.NETWORKTYPE_VMWARE_DISTRIBUTED_NSX, "/DC0/network/blue", "/infra/segments/web"}},
			wantIndex:    map[string]string{"pg-blue": "/DC0/network/blue"},
		},
		{
			name:         "standard network uses its summary value",
			results:      []any{standard},
			selected:     []selectedNetwork{sel("Network", "network-9", "/DC0/network/lan")},
			wantNetworks: []viewNetwork{{"network-10", api.NETWORKTYPE_VMWARE_STANDARD, "/DC0/network/lan", ""}},
			wantIndex:    map[string]string{"network-10": "/DC0/network/lan"},
		},
		{
			name:         "opaque ID with a space is normalised in the index and the record",
			results:      []any{spaced},
			selected:     []selectedNetwork{sel("OpaqueNetwork", "opaquenetwork-s", "/DC0/network/east")},
			wantNetworks: []viewNetwork{{"segment_east", api.NETWORKTYPE_VMWARE_NSX, "/DC0/network/east", "/seg/east"}},
			wantIndex:    map[string]string{"segment_east": "/DC0/network/east"},
		},
		{
			name:    "finder-only switch and finder-only network add no index entry",
			results: []any{keyedPG},
			selected: []selectedNetwork{
				sel("VmwareDistributedVirtualSwitch", "dvs-1", "/DC0/network/DVS0"),
				sel("DistributedVirtualPortgroup", "dvportgroup-7", "/DC0/network/blue"),
				sel("OpaqueNetwork", "opaquenetwork-9", "/DC0/network/gone"),
			},
			wantNetworks: []viewNetwork{{"pg-blue", api.NETWORKTYPE_VMWARE_DISTRIBUTED_NSX, "/DC0/network/blue", "/infra/segments/web"}},
			wantIndex:    map[string]string{"pg-blue": "/DC0/network/blue"},
		},
		{
			name:     "a selected opaque network without a summary after a valid object is fatal",
			results:  []any{keyedPG, badSummary},
			selected: []selectedNetwork{sel("DistributedVirtualPortgroup", "dvportgroup-7", "/DC0/network/blue"), sel("OpaqueNetwork", "opaquenetwork-x", "/DC0/network/x")},
			wantErr:  `Opaque network "seg" has an unexpected summary type <nil>`,
		},
		{
			name:         "an out-of-scope opaque network without a summary is ignored",
			results:      []any{badSummary, keyedPG},
			selected:     []selectedNetwork{sel("DistributedVirtualPortgroup", "dvportgroup-7", "/DC0/network/blue")},
			wantNetworks: []viewNetwork{{"pg-blue", api.NETWORKTYPE_VMWARE_DISTRIBUTED_NSX, "/DC0/network/blue", "/infra/segments/web"}},
			wantIndex:    map[string]string{"pg-blue": "/DC0/network/blue"},
		},
		{
			name:     "D1 shared ID, finder A B, view A B: both at the later finder path",
			results:  []any{opaqueA, opaqueB},
			selected: []selectedNetwork{selA, selB},
			wantNetworks: []viewNetwork{
				{"shared", api.NETWORKTYPE_VMWARE_NSX, "/DC1/network/b", "/seg/a"},
				{"shared", api.NETWORKTYPE_VMWARE_NSX, "/DC1/network/b", "/seg/b"},
			},
			wantIndex: map[string]string{"shared": "/DC1/network/b"},
		},
		{
			name:     "D2 shared ID, finder A B, view B A: records in view order",
			results:  []any{opaqueB, opaqueA},
			selected: []selectedNetwork{selA, selB},
			wantNetworks: []viewNetwork{
				{"shared", api.NETWORKTYPE_VMWARE_NSX, "/DC1/network/b", "/seg/b"},
				{"shared", api.NETWORKTYPE_VMWARE_NSX, "/DC1/network/b", "/seg/a"},
			},
			wantIndex: map[string]string{"shared": "/DC1/network/b"},
		},
		{
			name:     "D3 shared ID, finder B A, view B A: both at A's path",
			results:  []any{opaqueB, opaqueA},
			selected: []selectedNetwork{selB, selA},
			wantNetworks: []viewNetwork{
				{"shared", api.NETWORKTYPE_VMWARE_NSX, "/DC0/network/a", "/seg/b"},
				{"shared", api.NETWORKTYPE_VMWARE_NSX, "/DC0/network/a", "/seg/a"},
			},
			wantIndex: map[string]string{"shared": "/DC0/network/a"},
		},
		{
			name:     "D4 the warning names the resolved path",
			results:  []any{brokenA, opaqueB},
			selected: []selectedNetwork{selA, selB},
			wantNetworks: []viewNetwork{
				{"shared", api.NETWORKTYPE_VMWARE_NSX, "/DC1/network/b", ""},
				{"shared", api.NETWORKTYPE_VMWARE_NSX, "/DC1/network/b", "/seg/b"},
			},
			wantIndex:    map[string]string{"shared": "/DC1/network/b"},
			wantWarnings: []string{`Network "/DC1/network/b" was kept without its NSX segment path: Option "com.vmware.opaquenetwork.segment.path" has a value of type int32, expected a string`},
		},
		{
			name:     "D5 three objects, two IDs, view B C A",
			results:  []any{opaqueB, opaqueC, opaqueA},
			selected: []selectedNetwork{selA, selB, selC},
			wantNetworks: []viewNetwork{
				{"shared", api.NETWORKTYPE_VMWARE_NSX, "/DC1/network/b", "/seg/b"},
				{"other", api.NETWORKTYPE_VMWARE_NSX, "/DC0/network/c", "/seg/c"},
				{"shared", api.NETWORKTYPE_VMWARE_NSX, "/DC1/network/b", "/seg/a"},
			},
			wantIndex: map[string]string{"shared": "/DC1/network/b", "other": "/DC0/network/c"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			networks, index, warnings, err := s.networksFromView(tc.results, tc.selected)
			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
				require.Nil(t, networks)
				require.Nil(t, index)
				require.Nil(t, warnings)
				return
			}

			require.NoError(t, err)
			require.Equal(t, tc.wantIndex, index)

			got := make([]viewNetwork, 0, len(networks))
			for _, n := range networks {
				require.Equal(t, "src", n.Source)
				var props internalAPI.VCenterNetworkProperties
				require.NoError(t, json.Unmarshal(n.Properties, &props))
				got = append(got, viewNetwork{n.SourceSpecificID, n.Type, n.Location, props.SegmentPath})
			}

			require.Equal(t, tc.wantNetworks, got)

			messages := []string{}
			for _, w := range warnings {
				require.Equal(t, api.NetworkImportFailed, w.Type)
				messages = append(messages, w.Messages...)
			}

			if tc.wantWarnings == nil {
				require.Empty(t, warnings)
			} else {
				require.Equal(t, tc.wantWarnings, messages)
			}
		})
	}

	t.Run("empty selection", func(t *testing.T) {
		networks, index, warnings, err := s.getAllNetworks(context.Background(), nil)
		require.NoError(t, err)
		require.Empty(t, networks)
		require.NotNil(t, index)
		require.Empty(t, index)
		require.Nil(t, warnings)
	})
}

// TestGetAllVMsOpaqueNIC gives a VM a NIC on an NSX opaque network, whose ID differs from its reference value.
func TestGetAllVMsOpaqueNIC(t *testing.T) {
	model := simulator.VPX()
	model.OpaqueNetwork = 1
	require.NoError(t, model.Run(func(ctx context.Context, c *vim25.Client) error {
		prepareInventoryVMs(t, model)

		finder := find.NewFinder(c)
		opaqueRef, err := finder.Network(ctx, "/DC0/network/DC0_NSX0")
		require.NoError(t, err)

		opaque, ok := model.Map().Get(opaqueRef.Reference()).(*mo.OpaqueNetwork)
		require.True(t, ok)
		summary, ok := opaque.Summary.(*types.OpaqueNetworkSummary)
		require.True(t, ok)
		require.NotNil(t, summary)
		ref := opaqueRef.Reference()
		if summary.OpaqueNetworkId == ref.Value {
			summary.OpaqueNetworkId += "-test"
		}

		var readOpaque mo.OpaqueNetwork
		require.NoError(t, object.NewOpaqueNetwork(c, ref).Properties(ctx, ref, []string{"summary"}, &readOpaque))
		summary, ok = readOpaque.Summary.(*types.OpaqueNetworkSummary)
		require.True(t, ok)
		require.NotNil(t, summary)
		opaqueID := summary.OpaqueNetworkId
		require.NotEqual(t, ref.Value, opaqueID)
		wantID := strings.ReplaceAll(opaqueID, " ", "_")

		vm, ok := model.Map().All("VirtualMachine")[0].(*simulator.VirtualMachine)
		require.True(t, ok)

		var mac string
		for _, dev := range vm.Config.Hardware.Device {
			eth, ok := dev.(types.BaseVirtualEthernetCard)
			if !ok {
				continue
			}

			card := eth.GetVirtualEthernetCard()
			card.Backing = &types.VirtualEthernetCardOpaqueNetworkBackingInfo{OpaqueNetworkId: opaqueID, OpaqueNetworkType: summary.OpaqueNetworkType}
			mac = card.MacAddress
			break
		}

		require.NotEmpty(t, mac)

		// The card change is visible through the property collector, as the inventory reads it.
		var readVM mo.VirtualMachine
		require.NoError(t, object.NewVirtualMachine(c, vm.Self).Properties(ctx, vm.Self, []string{"config.hardware.device"}, &readVM))
		found := false
		for _, dev := range readVM.Config.Hardware.Device {
			eth, ok := dev.(types.BaseVirtualEthernetCard)
			if !ok || eth.GetVirtualEthernetCard().MacAddress != mac {
				continue
			}

			backing, ok := eth.GetVirtualEthernetCard().Backing.(*types.VirtualEthernetCardOpaqueNetworkBackingInfo)
			require.True(t, ok)
			require.Equal(t, opaqueID, backing.OpaqueNetworkId)
			found = true
		}

		require.True(t, found)

		s := inventoryTestSource(t, c)
		vms, networks, warnings, err := s.GetAllVMs(ctx)
		require.NoError(t, err)

		for _, w := range warnings {
			require.NotEqual(t, api.InstanceImportFailed, w.Type, w.Messages)
		}

		locations := map[string]string{}
		for _, n := range networks {
			locations[n.SourceSpecificID] = n.Location
		}

		require.Equal(t, "/DC0/network/DC0_NSX0", locations[wantID])

		nics := 0
		for _, inst := range vms {
			for _, nic := range inst.Properties.NICs {
				if nic.HardwareAddress != mac {
					continue
				}

				nics++
				require.Equal(t, wantID, nic.SourceSpecificID)
				require.Equal(t, "/DC0/network/DC0_NSX0", nic.Location)
			}
		}

		require.Equal(t, 1, nics)

		return nil
	}))
}

// TestGetAllVMsPortgroupWithoutSwitchRead gives a VM a NIC on a port group whose switch reference cannot be read and
// whose key differs from its reference value. The removed backing lookup failed for such a port group and fell back
// to the reference value, so the VM did not import and the network record was dropped.
func TestGetAllVMsPortgroupWithoutSwitchRead(t *testing.T) {
	model := simulator.VPX()
	require.NoError(t, model.Run(func(ctx context.Context, c *vim25.Client) error {
		prepareInventoryVMs(t, model)

		finder := find.NewFinder(c)
		pgRef, err := finder.Network(ctx, "/DC0/network/DC0_DVPG0")
		require.NoError(t, err)

		pg, ok := model.Map().Get(pgRef.Reference()).(*simulator.DistributedVirtualPortgroup)
		require.True(t, ok)
		oldKey := pg.Key
		pg.Key = "pg-custom"
		pg.Config.Key = "pg-custom"
		pg.Config.DistributedVirtualSwitch = nil
		require.NotEqual(t, pgRef.Reference().Value, pg.Key)

		// Every NIC on the port group carries its key, as in vCenter; the first VM gets a NIC on it in any case.
		for _, entity := range model.Map().All("VirtualMachine") {
			vm, ok := entity.(*simulator.VirtualMachine)
			require.True(t, ok)

			for _, dev := range vm.Config.Hardware.Device {
				eth, ok := dev.(types.BaseVirtualEthernetCard)
				if !ok {
					continue
				}

				backing, ok := eth.GetVirtualEthernetCard().Backing.(*types.VirtualEthernetCardDistributedVirtualPortBackingInfo)
				if ok && backing.Port.PortgroupKey == oldKey {
					backing.Port.PortgroupKey = "pg-custom"
				}
			}
		}

		vm, ok := model.Map().All("VirtualMachine")[0].(*simulator.VirtualMachine)
		require.True(t, ok)

		var mac string
		for _, dev := range vm.Config.Hardware.Device {
			eth, ok := dev.(types.BaseVirtualEthernetCard)
			if !ok {
				continue
			}

			card := eth.GetVirtualEthernetCard()
			card.Backing = &types.VirtualEthernetCardDistributedVirtualPortBackingInfo{
				Port: types.DistributedVirtualSwitchPortConnection{PortgroupKey: "pg-custom", SwitchUuid: "switch-uuid"},
			}

			mac = card.MacAddress
			break
		}

		require.NotEmpty(t, mac)

		s := inventoryTestSource(t, c)
		vms, networks, warnings, err := s.GetAllVMs(ctx)
		require.NoError(t, err)

		for _, w := range warnings {
			require.NotEqual(t, api.InstanceImportFailed, w.Type, w.Messages)
		}

		locations := map[string]string{}
		for _, n := range networks {
			locations[n.SourceSpecificID] = n.Location
		}

		require.Equal(t, "/DC0/network/DC0_DVPG0", locations["pg-custom"])

		nics := 0
		for _, inst := range vms {
			for _, nic := range inst.Properties.NICs {
				if nic.HardwareAddress != mac {
					continue
				}

				nics++
				require.Equal(t, "pg-custom", nic.SourceSpecificID)
				require.Equal(t, "/DC0/network/DC0_DVPG0", nic.Location)
			}
		}

		require.Equal(t, 1, nics)

		return nil
	}))
}

func TestGetVMUnlistedNICNetworkIsImportFailure(t *testing.T) {
	runInventoryModel(t, func(ctx context.Context, c *vim25.Client, model *simulator.Model) {
		s := inventoryTestSource(t, c)
		finder := find.NewFinder(c)

		vmRefs, err := finder.VirtualMachineList(ctx, "/...")
		require.NoError(t, err)
		vm := vmRefs[0]

		simVM, ok := model.Map().Get(vm.Reference()).(*simulator.VirtualMachine)
		require.True(t, ok)
		require.NotNil(t, simVM.Config)

		// The network ID of the first NIC, read from the simulator backing, not from production code.
		var networkID string
		for _, dev := range simVM.Config.Hardware.Device {
			eth, ok := dev.(types.BaseVirtualEthernetCard)
			if !ok {
				continue
			}

			switch backing := eth.GetVirtualEthernetCard().Backing.(type) {
			case *types.VirtualEthernetCardNetworkBackingInfo:
				require.NotNil(t, backing.Network)
				networkID = simNetworkID(t, model, *backing.Network)
			case *types.VirtualEthernetCardDistributedVirtualPortBackingInfo:
				networkID = backing.Port.PortgroupKey
			case *types.VirtualEthernetCardOpaqueNetworkBackingInfo:
				networkID = strings.ReplaceAll(backing.OpaqueNetworkId, " ", "_")
			}

			if networkID != "" {
				break
			}
		}

		require.NotEmpty(t, networkID)

		// Every network of the model, with the ID that VM NIC backings use, read from the simulator objects.
		refs, err := finder.NetworkList(ctx, "/...")
		require.NoError(t, err)

		listed := map[string]string{}
		for _, n := range refs {
			switch n.Reference().Type {
			case "Network", "DistributedVirtualPortgroup", "OpaqueNetwork":
				listed[simNetworkID(t, model, n.Reference())] = n.GetInventoryPath()
			}
		}

		// Control: with its networks listed, the VM imports. The simulator VM reports no guest OS, so the import can warn
		// that the VM cannot migrate; the VM is still imported.
		inst, warningType, err := s.getVM(ctx, vm, nil, listed, map[string]string{})
		if err != nil {
			require.Equal(t, api.InstanceCannotMigrate, warningType)
		}

		require.NotNil(t, inst)
		require.NotEqual(t, api.InstanceImportFailed, warningType)
		require.True(t, slices.ContainsFunc(inst.Properties.NICs, func(nic api.InstancePropertiesNIC) bool { return nic.SourceSpecificID == networkID }))

		// Without the network of its first NIC, the VM fails to import, so the sync keeps its record and networks.
		unlisted := maps.Clone(listed)
		delete(unlisted, networkID)
		require.NotEmpty(t, unlisted)

		inst2, warningType, err := s.getVM(ctx, vm, nil, unlisted, map[string]string{})
		require.ErrorContains(t, err, fmt.Sprintf("Unable to find network for network ID %q", networkID))
		require.Nil(t, inst2)
		require.Equal(t, api.InstanceImportFailed, warningType)
	})
}
