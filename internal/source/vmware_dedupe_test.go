package source

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi/find"
	"github.com/vmware/govmomi/object"
	"github.com/vmware/govmomi/simulator"
	"github.com/vmware/govmomi/vim25"
	"github.com/vmware/govmomi/vim25/mo"
	"github.com/vmware/govmomi/vim25/types"

	"github.com/FuturFusion/migration-manager/internal/migration"
)

// testRef is a finder result with a marker, so the kept occurrence of a repeated object is visible.
type testRef struct {
	ref    types.ManagedObjectReference
	marker string
}

func (r testRef) Reference() types.ManagedObjectReference {
	return r.ref
}

func TestUniqueRefs(t *testing.T) {
	vm := func(value string, marker string) testRef {
		return testRef{ref: types.ManagedObjectReference{Type: "VirtualMachine", Value: value}, marker: marker}
	}

	otherType := testRef{ref: types.ManagedObjectReference{Type: "Network", Value: "a"}, marker: "net"}
	otherServer := testRef{ref: types.ManagedObjectReference{Type: "VirtualMachine", Value: "a", ServerGUID: "other"}, marker: "a2"}

	cases := []struct {
		name string
		in   []testRef
		want []testRef
	}{
		{name: "empty", in: []testRef{}, want: []testRef{}},
		{name: "first occurrence in order", in: []testRef{vm("a", "a1"), vm("b", "b1"), vm("a", "a2"), vm("c", "c1"), vm("b", "b2")}, want: []testRef{vm("a", "a1"), vm("b", "b1"), vm("c", "c1")}},
		{name: "order of first occurrences", in: []testRef{vm("b", "b1"), vm("a", "a1"), vm("b", "b2")}, want: []testRef{vm("b", "b1"), vm("a", "a1")}},
		{name: "same value, other type", in: []testRef{vm("a", "a1"), otherType}, want: []testRef{vm("a", "a1"), otherType}},
		{name: "same type, other value", in: []testRef{vm("a", "a1"), vm("b", "b1")}, want: []testRef{vm("a", "a1"), vm("b", "b1")}},
		{name: "another server GUID is the same object", in: []testRef{vm("a", "a1"), otherServer}, want: []testRef{vm("a", "a1")}},
		{name: "unique input", in: []testRef{vm("c", "c1"), vm("a", "a1"), vm("b", "b1")}, want: []testRef{vm("c", "c1"), vm("a", "a1"), vm("b", "b1")}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			before := slices.Clone(tc.in)
			got := uniqueRefs(tc.in)
			require.Equal(t, tc.want, got)
			require.Equal(t, before, tc.in)

			// The result does not share storage with the input.
			if len(got) > 0 {
				got[0].marker = "changed"
				require.Equal(t, before, tc.in)
			}
		})
	}
}

// vmIDs returns the sorted source-specific IDs of the instances.
func vmIDs(vms migration.Instances) []string {
	ids := make([]string, 0, len(vms))
	for _, vm := range vms {
		ids = append(ids, vm.Properties.SourceSpecificID)
	}

	slices.Sort(ids)
	return ids
}

// networkSet returns the sorted "id|location" pairs of the networks.
func networkSet(networks migration.Networks) []string {
	pairs := make([]string, 0, len(networks))
	for _, n := range networks {
		pairs = append(pairs, n.SourceSpecificID+"|"+n.Location)
	}

	slices.Sort(pairs)
	return pairs
}

func TestGetAllVMsOverlappingPaths(t *testing.T) {
	runInventoryModel(t, func(ctx context.Context, c *vim25.Client, model *simulator.Model) {
		finder := find.NewFinder(c)
		baseVMs, err := finder.VirtualMachineList(ctx, "/DC0/...")
		require.NoError(t, err)
		require.Greater(t, len(baseVMs), 1)

		folderVMs, err := finder.VirtualMachineList(ctx, "/DC0/vm/...")
		require.NoError(t, err)
		require.NotEmpty(t, folderVMs)

		wantIDs := make([]string, 0, len(baseVMs))
		for _, vm := range baseVMs {
			wantIDs = append(wantIDs, vm.Reference().String())
		}

		slices.Sort(wantIDs)
		wantIDs = slices.Compact(wantIDs)
		require.Len(t, wantIDs, len(baseVMs))
		require.Contains(t, wantIDs, folderVMs[0].Reference().String())

		_, baseNetworks, baseWarnings, err := inventoryTestSource(t, c, "/DC0/...").GetAllVMs(ctx)
		require.NoError(t, err)
		require.NotEmpty(t, baseNetworks)

		for _, paths := range [][]string{{"/DC0/...", "/DC0/..."}, {"/DC0/...", "/DC0/vm/..."}, {"/DC0/vm/...", "/DC0/..."}} {
			t.Run(fmt.Sprint(paths), func(t *testing.T) {
				vms, networks, warnings, err := inventoryTestSource(t, c, paths...).GetAllVMs(ctx)
				require.NoError(t, err)
				require.Equal(t, wantIDs, vmIDs(vms))
				require.Equal(t, networkSet(baseNetworks), networkSet(networks))
				require.Len(t, warnings, len(baseWarnings))
			})
		}

		s := inventoryTestSource(t, c, "/DC0/...", "/DC0/vm/...")
		target := folderVMs[0].Reference().String()

		t.Run("filtered", func(t *testing.T) {
			vms, networks, _, err := s.GetAllVMs(ctx, target)
			require.NoError(t, err)
			require.Equal(t, []string{target}, vmIDs(vms))
			require.Equal(t, networkSet(baseNetworks), networkSet(networks))
		})

		t.Run("filtered with a repeated ID", func(t *testing.T) {
			vms, _, _, err := s.GetAllVMs(ctx, target, target)
			require.NoError(t, err)
			require.Equal(t, []string{target}, vmIDs(vms))
		})

		t.Run("filtered with an unknown ID", func(t *testing.T) {
			vms, networks, _, err := s.GetAllVMs(ctx, "VirtualMachine:no-such-vm")
			require.NoError(t, err)
			require.Empty(t, vms)
			require.Equal(t, networkSet(baseNetworks), networkSet(networks))
		})
	})
}

func TestGetAllVMsOverlappingPathsIncompleteCounts(t *testing.T) {
	runInventoryModel(t, func(ctx context.Context, c *vim25.Client, model *simulator.Model) {
		finder := find.NewFinder(c)
		folderVMs, err := finder.VirtualMachineList(ctx, "/DC0/vm/...")
		require.NoError(t, err)
		require.NotEmpty(t, folderVMs)

		folderNetworks, err := finder.NetworkList(ctx, "/DC0/network/...")
		require.NoError(t, err)
		require.NotEmpty(t, folderNetworks)

		folderDatastores, err := finder.DatastoreList(ctx, "/DC0/datastore/...")
		require.NoError(t, err)
		require.NotEmpty(t, folderDatastores)

		cases := []struct {
			name    string
			paths   []string
			wantErr string
		}{
			{
				name:    "repeated VM and network folders, no datastores",
				paths:   []string{"/DC0/vm/...", "/DC0/vm/...", "/DC0/network/...", "/DC0/network/..."},
				wantErr: fmt.Sprintf("Source inventory is incomplete: found %d VMs, but 0 datastores and %d networks", len(folderVMs), len(folderNetworks)),
			},
			{
				name:    "repeated VM and datastore folders, no networks",
				paths:   []string{"/DC0/vm/...", "/DC0/vm/...", "/DC0/datastore/...", "/DC0/datastore/..."},
				wantErr: fmt.Sprintf("Source inventory is incomplete: found %d VMs, but %d datastores and 0 networks", len(folderVMs), len(folderDatastores)),
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				vms, networks, warnings, err := inventoryTestSource(t, c, tc.paths...).GetAllVMs(ctx)
				require.EqualError(t, err, tc.wantErr)
				require.Nil(t, vms)
				require.Nil(t, networks)
				require.Nil(t, warnings)
			})
		}
	})
}

// TestGetAllVMsOverlappingPathsNetworkPrecedence keeps the #42 rule for different networks with one ID: a later
// finder entry decides the location, also when a path repeats an earlier network.
func TestGetAllVMsOverlappingPathsNetworkPrecedence(t *testing.T) {
	model := simulator.VPX()
	model.Datacenter = 2
	model.OpaqueNetwork = 1
	require.NoError(t, model.Run(func(ctx context.Context, c *vim25.Client) error {
		prepareInventoryVMs(t, model)

		finder := find.NewFinder(c)
		refA, err := finder.Network(ctx, "/DC0/network/DC0_NSX0")
		require.NoError(t, err)

		refB, err := finder.Network(ctx, "/DC1/network/DC1_NSX0")
		require.NoError(t, err)
		require.NotEqual(t, refA.Reference(), refB.Reference())

		netA, ok := model.Map().Get(refA.Reference()).(*mo.OpaqueNetwork)
		require.True(t, ok)
		netB, ok := model.Map().Get(refB.Reference()).(*mo.OpaqueNetwork)
		require.True(t, ok)
		summaryA, ok := netA.Summary.(*types.OpaqueNetworkSummary)
		require.True(t, ok)
		summaryB, ok := netB.Summary.(*types.OpaqueNetworkSummary)
		require.True(t, ok)
		summaryB.OpaqueNetworkId = summaryA.OpaqueNetworkId
		sharedID := summaryA.OpaqueNetworkId

		var readB mo.OpaqueNetwork
		require.NoError(t, object.NewOpaqueNetwork(c, refB.Reference()).Properties(ctx, refB.Reference(), []string{"summary"}, &readB))
		readSummaryB, ok := readB.Summary.(*types.OpaqueNetworkSummary)
		require.True(t, ok)
		require.Equal(t, sharedID, readSummaryB.OpaqueNetworkId)

		dc0VMs, err := finder.VirtualMachineList(ctx, "/DC0/vm/...")
		require.NoError(t, err)
		require.NotEmpty(t, dc0VMs)

		vm, ok := model.Map().Get(dc0VMs[0].Reference()).(*simulator.VirtualMachine)
		require.True(t, ok)

		var mac string
		for _, dev := range vm.Config.Hardware.Device {
			eth, ok := dev.(types.BaseVirtualEthernetCard)
			if !ok {
				continue
			}

			card := eth.GetVirtualEthernetCard()
			card.Backing = &types.VirtualEthernetCardOpaqueNetworkBackingInfo{OpaqueNetworkId: sharedID, OpaqueNetworkType: summaryA.OpaqueNetworkType}
			mac = card.MacAddress
			break
		}

		require.NotEmpty(t, mac)

		// Verify that the inventory can read the changed backing through the property collector.
		var readVM mo.VirtualMachine
		err = dc0VMs[0].Properties(ctx, vm.Self, []string{"config.hardware.device"}, &readVM)
		require.NoError(t, err)
		require.NotNil(t, readVM.Config)

		found := false
		for _, dev := range readVM.Config.Hardware.Device {
			eth, ok := dev.(types.BaseVirtualEthernetCard)
			if !ok || eth.GetVirtualEthernetCard().MacAddress != mac {
				continue
			}

			backing, ok := eth.GetVirtualEthernetCard().Backing.(*types.VirtualEthernetCardOpaqueNetworkBackingInfo)
			require.True(t, ok)
			require.NotNil(t, backing)
			require.Equal(t, sharedID, backing.OpaqueNetworkId)
			found = true
			break
		}

		require.True(t, found)

		cases := []struct {
			name         string
			paths        []string
			wantLocation string
		}{
			{name: "A then B: B wins", paths: []string{"/DC0/...", "/DC1/..."}, wantLocation: "/DC1/network/DC1_NSX0"},
			{name: "A, B, then A again: A wins", paths: []string{"/DC0/...", "/DC1/...", "/DC0/network/..."}, wantLocation: "/DC0/network/DC0_NSX0"},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				vms, networks, _, err := inventoryTestSource(t, c, tc.paths...).GetAllVMs(ctx)
				require.NoError(t, err)

				// Both network records with the shared ID carry the winning location (#42).
				shared := 0
				for _, n := range networks {
					if n.SourceSpecificID != sharedID {
						continue
					}

					shared++
					require.Equal(t, tc.wantLocation, n.Location)
				}

				require.Equal(t, 2, shared)

				nics := 0
				for _, inst := range vms {
					for _, nic := range inst.Properties.NICs {
						if nic.HardwareAddress != mac {
							continue
						}

						nics++
						require.Equal(t, sharedID, nic.SourceSpecificID)
						require.Equal(t, tc.wantLocation, nic.Location)
					}
				}

				require.Equal(t, 1, nics)
			})
		}

		return nil
	}))
}
