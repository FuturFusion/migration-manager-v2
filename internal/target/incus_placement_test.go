package target

import (
	"fmt"
	"maps"
	"net/http"
	"testing"

	"github.com/google/uuid"
	incusAPI "github.com/lxc/incus/v7/shared/api"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/shared/api"
)

const (
	coverageNICA  = "00:00:00:00:00:0B"
	coverageNICB  = "00:00:00:00:00:0A"
	coverageDiskX = "vm1_disk_2"
	coverageDiskY = "vm1_disk_1"
)

// missingNICPlacement is the expected text for a NIC without a network placement.
func missingNICPlacement(nic string) string {
	return fmt.Sprintf(`No network placement found for NIC %q for instance "vm1" on target "tgt" in project "project1". Recompute the placement for the current instance inventory, for example by enabling rerun_scriptlets on the batch.`, nic)
}

// missingDiskPlacement is the expected text for a supported disk without a storage pool placement.
func missingDiskPlacement(disk string) string {
	return fmt.Sprintf(`No storage pool placement found for disk %q for instance "vm1" on target "tgt" in project "project1". Recompute the placement for the current instance inventory, for example by enabling rerun_scriptlets on the batch.`, disk)
}

func TestCanPlaceInstancePlacementCoverage(t *testing.T) {
	managed := api.NetworkPlacement{Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}
	ghost := api.NetworkPlacement{Network: "ghost", NICType: api.INCUSNICTYPE_MANAGED}

	var matching api.MigrationNetworkPlacement
	matching.Target = "tgt"
	matching.TargetProject = "project1"
	matching.Network = "mig0"
	matching.NICType = api.INCUSNICTYPE_MANAGED

	missingMigration := matching
	missingMigration.Network = "ghost"

	cases := []struct {
		name          string
		workerDone    bool
		networks      map[string]api.NetworkPlacement
		pools         map[string]string
		unsupportedX  bool
		noProfileNIC  bool
		noMaps        bool
		migrationNets []api.MigrationNetworkPlacement
		wantErr       string
	}{
		{name: "C1 complete placement"},
		{name: "C2 second NIC missing", networks: map[string]api.NetworkPlacement{coverageNICA: managed}, wantErr: missingNICPlacement(coverageNICB)},
		{name: "C3 NIC key in another letter case", networks: map[string]api.NetworkPlacement{coverageNICA: managed, "00:00:00:00:00:0a": managed}, wantErr: missingNICPlacement(coverageNICB)},
		{name: "C4 second disk missing", pools: map[string]string{coverageDiskX: "pool1"}, wantErr: missingDiskPlacement(coverageDiskY)},
		{name: "C5 disk key of another disk", pools: map[string]string{coverageDiskX: "pool1", "vm1_disk_9": "pool1"}, wantErr: missingDiskPlacement(coverageDiskY)},
		{name: "C6 empty pool", pools: map[string]string{coverageDiskX: "pool1", coverageDiskY: ""}, wantErr: missingDiskPlacement(coverageDiskY)},
		{name: "C7 no maps at all", noMaps: true, wantErr: missingNICPlacement(coverageNICA)},
		{name: "C8 no storage pools", pools: map[string]string{}, wantErr: missingDiskPlacement(coverageDiskX)},
		{name: "C9 unsupported disk without a pool", unsupportedX: true, pools: map[string]string{coverageDiskY: "pool1"}},
		{name: "C10 unsupported disk and missing supported disk", unsupportedX: true, pools: map[string]string{}, wantErr: missingDiskPlacement(coverageDiskY)},
		{name: "C11 extra mappings", networks: map[string]api.NetworkPlacement{coverageNICA: managed, coverageNICB: managed, "00:00:00:00:00:FF": managed}, pools: map[string]string{coverageDiskX: "pool1", coverageDiskY: "pool1", "extra": "pool1"}},
		{name: "C12 extra NIC mapping to a missing network", networks: map[string]api.NetworkPlacement{coverageNICA: managed, coverageNICB: managed, "00:00:00:00:00:FF": ghost}, wantErr: `No network found with name "ghost" on target "tgt" in project "project1"`},
		{name: "C13 extra disk mapping to a missing pool", pools: map[string]string{coverageDiskX: "pool1", coverageDiskY: "pool1", "extra": "ghost"}, wantErr: `No Storage pool found with name "ghost" on target "tgt" in project "project1"`},
		{name: "C14 worker done, NIC missing", workerDone: true, networks: map[string]api.NetworkPlacement{coverageNICA: managed}, wantErr: missingNICPlacement(coverageNICB)},
		{name: "C15 worker done, disk missing", workerDone: true, pools: map[string]string{coverageDiskX: "pool1"}, wantErr: missingDiskPlacement(coverageDiskY)},
		{name: "C16 worker done, kept placement misses a NIC", workerDone: true, networks: map[string]api.NetworkPlacement{coverageNICA: managed}, wantErr: missingNICPlacement(coverageNICB)},
		{name: "C17 matching migration network, NIC missing", noProfileNIC: true, migrationNets: []api.MigrationNetworkPlacement{matching}, networks: map[string]api.NetworkPlacement{coverageNICA: managed}, wantErr: missingNICPlacement(coverageNICB)},
		{name: "C18 missing migration network wins", migrationNets: []api.MigrationNetworkPlacement{missingMigration}, networks: map[string]api.NetworkPlacement{coverageNICA: managed}, wantErr: `Migration network "ghost" not found in project "project1" of target "tgt"`},
		{name: "C19 no profile NIC, disk missing", noProfileNIC: true, pools: map[string]string{coverageDiskX: "pool1"}, wantErr: missingDiskPlacement(coverageDiskY)},
		{name: "C20 no profile NIC, complete placement", noProfileNIC: true, wantErr: `The migration worker would have no network interface in project "project1" on target "tgt". Add a NIC to the effective default profile or configure a migration network for this target and project before starting a batch.`},
		{name: "C21 NIC mapped to a missing network, disk missing", networks: map[string]api.NetworkPlacement{coverageNICA: managed, coverageNICB: ghost}, pools: map[string]string{coverageDiskX: "pool1"}, wantErr: missingDiskPlacement(coverageDiskY)},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var inst api.Instance
			inst.Name = "vm1"
			inst.NICs = []api.InstancePropertiesNIC{{HardwareAddress: coverageNICA}, {HardwareAddress: coverageNICB}}
			inst.Disks = []api.InstancePropertiesDisk{{Name: coverageDiskX, Supported: !tc.unsupportedX}, {Name: coverageDiskY, Supported: true}}

			networks := map[string]api.NetworkPlacement{coverageNICA: managed, coverageNICB: managed}
			if tc.networks != nil || tc.noMaps {
				networks = maps.Clone(tc.networks)
			}

			pools := map[string]string{coverageDiskX: "pool1", coverageDiskY: "pool1"}
			if tc.pools != nil || tc.noMaps {
				pools = maps.Clone(tc.pools)
			}

			status := api.MIGRATIONSTATUS_WAITING
			instances := []string{}
			if tc.workerDone {
				status = api.MIGRATIONSTATUS_WORKER_DONE
				instances = []string{"vm1"}
			}

			q := migration.QueueEntry{
				MigrationStatus: status,
				Placement: api.Placement{
					TargetName:    "tgt",
					TargetProject: "project1",
					StoragePools:  pools,
					Networks:      networks,
				},
			}

			var batch api.Batch
			batch.Defaults.MigrationNetwork = tc.migrationNets

			net1 := incusAPI.Network{Name: "net1", Managed: true}
			net1.Type = "bridge"
			mig0 := incusAPI.Network{Name: "mig0", Managed: true}
			mig0.Type = "bridge"
			info := &IncusDetails{
				Name:                    "tgt",
				Projects:                []string{"project1"},
				StoragePools:            []string{"pool1"},
				NetworksByProject:       map[string][]incusAPI.Network{"project1": {net1, mig0}},
				InstancesByProject:      map[string][]string{"project1": instances},
				DefaultProfileByProject: map[string]DefaultProfileResult{"project1": {HasNIC: !tc.noProfileNIC}},
			}

			err := CanPlaceInstance(t.Context(), info, q, inst, batch)
			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}

			require.EqualError(t, err, tc.wantErr)
		})
	}
}

func vlanTestNetwork(name string, networkType string, managed bool) incusAPI.Network {
	network := incusAPI.Network{Name: name, Managed: managed}
	network.Type = networkType
	return network
}

func vlanTestDetails(placement api.Placement, hasProfileNIC bool, networks ...incusAPI.Network) *IncusDetails {
	project := placement.TargetProject
	return &IncusDetails{
		Name:                    placement.TargetName,
		Projects:                []string{project},
		StoragePools:            []string{"pool"},
		NetworksByProject:       map[string][]incusAPI.Network{project: networks},
		DefaultProfileByProject: map[string]DefaultProfileResult{project: {HasNIC: hasProfileNIC}},
	}
}

const (
	vlanTestInvalidErr       = `Invalid VLAN %q (expected "none" or a comma-separated list of IDs or start-end ranges within 0-4094 with start <= end)`
	vlanTestZeroErr          = `Cannot apply VLAN %q on network %q because it includes VLAN 0. Set a network placement override with a VLAN or VLAN list that does not contain 0, or place the NIC on a managed Open vSwitch bridge.`
	vlanTestMigrationZeroErr = `Cannot apply VLAN %q on network %q because it includes VLAN 0. Configure the batch migration network with a VLAN or VLAN list that does not contain 0, or use a managed Open vSwitch bridge.`
)

func TestDVPGDefaultVLANPlacementAndFinalization(t *testing.T) {
	const (
		singleVLAN  = `{"vlan_id":100}`
		vlanList    = `{"vlan_ranges":["100","200"]}`
		vlanRange   = `{"vlan_ranges":["100-110"]}`
		fullRange   = `{"vlan_ranges":["0-4094"]}`
		physicalErr = `Cannot apply VLAN "100" with nictype "physical" on target network "dvpg100" (type "physical")`
		listErr     = `Cannot apply VLAN "100,200" with nictype "physical" on target network "dvpg100" (type "physical")`
		ovsErr      = `Cannot use nictype "physical" with hwaddr on managed Open vSwitch bridge "dvpg100". Set a network placement override to use nictype "bridged".`
	)

	for _, tc := range []struct {
		name        string
		networkType string
		managed     bool
		properties  string
		vlan        string
		vlanKey     string
		config      map[string]string
		wantErr     string
	}{
		{"managed bridge", "bridge", true, singleVLAN, "100", "vlan", nil, ""},
		{"unmanaged bridge", "bridge", false, singleVLAN, "100", "vlan", nil, ""},
		{"unmanaged bridge list", "bridge", false, vlanList, "100,200", "vlan.tagged", nil, ""},
		{"managed bridge range", "bridge", true, vlanRange, "100-110", "vlan.tagged", nil, ""},
		{"unmanaged bridge equal endpoints", "bridge", false, `{"vlan_ranges":["100-100"]}`, "100-100", "vlan.tagged", nil, ""},
		{"managed bridge ranges", "bridge", true, `{"vlan_ranges":["100-110","200-210"]}`, "100-110,200-210", "vlan.tagged", nil, ""},
		{"managed bridge full range", "bridge", true, fullRange, "0-4094", "", nil, fmt.Sprintf(vlanTestZeroErr, "0-4094", "dvpg100")},
		{"managed OVS bridge", "bridge", true, singleVLAN, "100", "", map[string]string{"bridge.driver": "openvswitch"}, ovsErr},
		{"managed OVS bridge full range", "bridge", true, fullRange, "0-4094", "", map[string]string{"bridge.driver": "openvswitch"}, ovsErr},
		{"managed physical missing config", "physical", true, singleVLAN, "100", "", nil, physicalErr},
		{"managed physical empty config", "physical", true, singleVLAN, "100", "", map[string]string{}, physicalErr},
		{"managed physical matching VLAN", "physical", true, singleVLAN, "100", "", map[string]string{"vlan": "100"}, ""},
		{"managed physical matching range", "physical", true, vlanRange, "100-110", "", map[string]string{"vlan.tagged": "100-110"}, ""},
		{"managed physical different VLAN", "physical", true, singleVLAN, "100", "", map[string]string{"vlan": "200"}, physicalErr},
		{"managed physical tagged single VLAN", "physical", true, singleVLAN, "100", "", map[string]string{"vlan.tagged": "100"}, physicalErr},
		{"managed physical extra tags", "physical", true, singleVLAN, "100", "", map[string]string{"vlan": "100", "vlan.tagged": "200"}, physicalErr},
		{"managed physical matching list", "physical", true, vlanList, "100,200", "", map[string]string{"vlan.tagged": "100,200"}, ""},
		{"managed physical reordered list", "physical", true, vlanList, "100,200", "", map[string]string{"vlan.tagged": "200,100"}, listErr},
		{"managed physical list in vlan", "physical", true, vlanList, "100,200", "", map[string]string{"vlan": "100,200"}, listErr},
		{"managed physical extra native VLAN", "physical", true, vlanList, "100,200", "", map[string]string{"vlan": "300", "vlan.tagged": "100,200"}, listErr},
		{"unmanaged physical", "physical", false, singleVLAN, "100", "", nil, physicalErr},
		{"unmanaged physical matching config", "physical", false, singleVLAN, "100", "", map[string]string{"vlan": "100"}, physicalErr},
		{"bond", "bond", false, singleVLAN, "100", "", nil, `Cannot apply VLAN "100" with nictype "physical" on target network "dvpg100" (type "bond")`},
		{"vlan", "vlan", false, singleVLAN, "100", "", nil, `Cannot apply VLAN "100" with nictype "physical" on target network "dvpg100" (type "vlan")`},
		{"unknown", "unknown", false, singleVLAN, "100", "", nil, `Cannot apply VLAN "100" with nictype "physical" on target network "dvpg100" (type "unknown")`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tgt, c, q, _ := newOwnerTest(t)
			inst := ownerTestInstance(q)
			source := migration.Network{
				UUID:             uuid.New(),
				Type:             api.NETWORKTYPE_VMWARE_DISTRIBUTED,
				Source:           "vc",
				SourceSpecificID: "dvportgroup-42",
				Location:         "/dc/network/dvpg100",
				Properties:       []byte(tc.properties),
			}

			require.NoError(t, source.Validate())

			apiNet, err := source.ToAPI()
			require.NoError(t, err)
			require.Equal(t, api.INCUSNICTYPE_PHYSICAL, apiNet.Placement.NICType)
			require.Equal(t, "dvpg100", apiNet.Placement.Network)
			require.Equal(t, tc.vlan, apiNet.Placement.VlanID)
			require.NoError(t, apiNet.Placement.Validate())

			inst.Source = source.Source
			inst.Properties.Name = c.vm.Name
			inst.Properties.NICs = []api.InstancePropertiesNIC{{
				UUID:             source.UUID,
				SourceSpecificID: source.SourceSpecificID,
				Location:         source.Location,
				HardwareAddress:  coverageNICA,
			}}

			var batch migration.Batch
			batch.Defaults.Placement = api.BatchPlacement{
				Target:        q.Placement.TargetName,
				TargetProject: q.Placement.TargetProject,
				StoragePool:   "pool",
			}

			placement, err := batch.GetIncusPlacement(inst, migration.Networks{source}, api.Placement{})
			require.NoError(t, err)
			require.Equal(t, apiNet.Placement, placement.Networks[coverageNICA])
			q.Placement = *placement

			network := vlanTestNetwork("dvpg100", tc.networkType, tc.managed)
			network.Config = tc.config
			info := vlanTestDetails(q.Placement, true, network)
			err = CanPlaceInstance(t.Context(), info, q, inst.ToAPI(), batch.ToAPI(nil))
			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
				return
			}

			require.NoError(t, err)
			c.vm.Status = "Stopped"
			c.network = &network
			err = tgt.SetPostMigrationVMConfig(t.Context(), inst, q)
			require.NoError(t, err)
			require.Equal(t, []string{"network dvpg100", "update 1"}, c.calls)

			if tc.vlanKey == "" {
				require.Equal(t, map[string]string{
					"type":    "nic",
					"name":    "eth0",
					"network": "dvpg100",
					"hwaddr":  coverageNICA,
				}, c.vm.Devices["eth0"])
				return
			}

			require.Equal(t, map[string]string{
				"type":     "nic",
				"name":     "eth0",
				"nictype":  "physical",
				"parent":   "dvpg100",
				tc.vlanKey: tc.vlan,
				"hwaddr":   coverageNICA,
			}, c.vm.Devices["eth0"])
		})
	}
}

func TestCanPlaceInstancePhysicalVLANCompatibility(t *testing.T) {
	physical := vlanTestNetwork("net1", "physical", false)
	bond := vlanTestNetwork("net1", "bond", false)
	bridge := vlanTestNetwork("net1", "bridge", false)
	otherBridge := vlanTestNetwork("br0", "bridge", false)
	otherPhysical := vlanTestNetwork("eth1", "physical", false)
	managedBridge := vlanTestNetwork("net1", "bridge", true)

	withBridgeDriver := func(network incusAPI.Network, driver string) incusAPI.Network {
		network.Config = map[string]string{"bridge.driver": driver}
		return network
	}

	managedOVS := withBridgeDriver(managedBridge, "openvswitch")

	for _, tc := range []struct {
		name      string
		nicType   api.IncusNICType
		vlan      string
		networks  []incusAPI.Network
		secondNIC bool
		wantErr   string
	}{
		{
			name:     "managed physical without VLAN",
			nicType:  api.INCUSNICTYPE_PHYSICAL,
			networks: []incusAPI.Network{vlanTestNetwork("net1", "physical", true)},
		},
		{
			name:     "unmanaged physical without VLAN",
			nicType:  api.INCUSNICTYPE_PHYSICAL,
			networks: []incusAPI.Network{physical},
			wantErr:  `Cannot use nictype "physical" with hwaddr on unmanaged target network "net1" (type "physical"). Set a network placement override to use a native bridge.`,
		},
		{
			name:     "bond without VLAN",
			nicType:  api.INCUSNICTYPE_PHYSICAL,
			networks: []incusAPI.Network{bond},
			wantErr:  `Cannot use nictype "physical" with hwaddr on unmanaged target network "net1" (type "bond"). Set a network placement override to use a native bridge.`,
		},
		{
			name:     "unmanaged vlan without VLAN",
			nicType:  api.INCUSNICTYPE_PHYSICAL,
			networks: []incusAPI.Network{vlanTestNetwork("net1", "vlan", false)},
			wantErr:  `Cannot use nictype "physical" with hwaddr on unmanaged target network "net1" (type "vlan"). Set a network placement override to use a native bridge.`,
		},
		{
			name:     "managed OVS bridge without VLAN",
			nicType:  api.INCUSNICTYPE_PHYSICAL,
			networks: []incusAPI.Network{managedOVS},
			wantErr:  `Cannot use nictype "physical" with hwaddr on managed Open vSwitch bridge "net1". Set a network placement override to use nictype "bridged".`,
		},
		{
			name:     "managed bridge with native driver",
			nicType:  api.INCUSNICTYPE_PHYSICAL,
			networks: []incusAPI.Network{withBridgeDriver(managedBridge, "native")},
		},
		{
			name:     "managed bridge with unknown driver",
			nicType:  api.INCUSNICTYPE_PHYSICAL,
			networks: []incusAPI.Network{withBridgeDriver(managedBridge, "unknown")},
		},
		{
			name:     "managed bridge without config",
			nicType:  api.INCUSNICTYPE_PHYSICAL,
			networks: []incusAPI.Network{managedBridge},
		},
		{
			name:     "unmanaged bridge with openvswitch driver",
			nicType:  api.INCUSNICTYPE_PHYSICAL,
			networks: []incusAPI.Network{withBridgeDriver(bridge, "openvswitch")},
		},
		{
			name:     "managed physical with openvswitch driver",
			nicType:  api.INCUSNICTYPE_PHYSICAL,
			networks: []incusAPI.Network{withBridgeDriver(vlanTestNetwork("net1", "physical", true), "openvswitch")},
		},
		{
			name:     "bridged on managed OVS bridge",
			nicType:  api.INCUSNICTYPE_BRIDGED,
			networks: []incusAPI.Network{managedOVS},
		},
		{
			name:     "invalid VLAN on managed OVS bridge",
			nicType:  api.INCUSNICTYPE_PHYSICAL,
			vlan:     "bad",
			networks: []incusAPI.Network{managedOVS},
			wantErr:  fmt.Sprintf(vlanTestInvalidErr, "bad"),
		},
		{
			name:     "VLAN 0 on unmanaged bond",
			nicType:  api.INCUSNICTYPE_PHYSICAL,
			vlan:     "0",
			networks: []incusAPI.Network{bond},
			wantErr:  fmt.Sprintf(vlanTestZeroErr, "0", "net1"),
		},
		{
			name:     "VLAN list on bond",
			nicType:  api.INCUSNICTYPE_PHYSICAL,
			vlan:     "100,200",
			networks: []incusAPI.Network{bond},
			wantErr:  `Cannot apply VLAN "100,200" with nictype "physical" on target network "net1" (type "bond")`,
		},
		{
			name:     "managed OVN",
			nicType:  api.INCUSNICTYPE_PHYSICAL,
			vlan:     "100",
			networks: []incusAPI.Network{vlanTestNetwork("net1", "ovn", true)},
			wantErr:  `Target network "net1" expects nictype "managed", not "physical"`,
		},
		{
			name:     "bridged on bond",
			nicType:  api.INCUSNICTYPE_BRIDGED,
			vlan:     "100",
			networks: []incusAPI.Network{bond},
		},
		{
			name:     "unrelated physical before matching bridge",
			nicType:  api.INCUSNICTYPE_PHYSICAL,
			vlan:     "100",
			networks: []incusAPI.Network{otherPhysical, bridge},
		},
		{
			name:     "unrelated bridge before matching physical",
			nicType:  api.INCUSNICTYPE_PHYSICAL,
			vlan:     "100",
			networks: []incusAPI.Network{otherBridge, physical},
			wantErr:  `Cannot apply VLAN "100" with nictype "physical" on target network "net1" (type "physical")`,
		},
		{
			name:     "no matching network",
			nicType:  api.INCUSNICTYPE_PHYSICAL,
			vlan:     "100",
			networks: []incusAPI.Network{otherPhysical},
			wantErr:  `No network found with name "net1" on target "target" in project "project"`,
		},
		{
			name:      "valid bridge and invalid bond",
			nicType:   api.INCUSNICTYPE_PHYSICAL,
			vlan:      "100",
			networks:  []incusAPI.Network{bridge, vlanTestNetwork("bond0", "bond", false)},
			secondNIC: true,
			wantErr:   `Cannot apply VLAN "200" with nictype "physical" on target network "bond0" (type "bond")`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, q, _ := newOwnerTest(t)
			inst := ownerTestInstance(q)
			inst.Properties.Disks = nil
			inst.Properties.NICs = []api.InstancePropertiesNIC{{HardwareAddress: coverageNICA}}
			q.Placement.Networks = map[string]api.NetworkPlacement{
				coverageNICA: {Network: "net1", NICType: tc.nicType, VlanID: tc.vlan},
			}

			if tc.secondNIC {
				inst.Properties.NICs = append(inst.Properties.NICs, api.InstancePropertiesNIC{HardwareAddress: coverageNICB})
				q.Placement.Networks[coverageNICB] = api.NetworkPlacement{Network: "bond0", NICType: api.INCUSNICTYPE_PHYSICAL, VlanID: "200"}
			}

			info := vlanTestDetails(q.Placement, true, tc.networks...)
			err := CanPlaceInstance(t.Context(), info, q, inst.ToAPI(), api.Batch{})
			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
				return
			}

			require.NoError(t, err)
		})
	}
}

func TestCanPlaceInstanceMigrationNetworkPhysicalVLAN(t *testing.T) {
	const managedErr = `Target migration network "mig0" expects nictype "managed", not "physical"`

	for _, tc := range []struct {
		name        string
		networkType string
		managed     bool
		nicType     api.IncusNICType
		vlan        string
		wantErr     string
	}{
		{"physical", "physical", false, api.INCUSNICTYPE_PHYSICAL, "100", `Cannot apply VLAN "100" with nictype "physical" on target migration network "mig0" (type "physical")`},
		{"bond", "bond", false, api.INCUSNICTYPE_PHYSICAL, "100", `Cannot apply VLAN "100" with nictype "physical" on target migration network "mig0" (type "bond")`},
		{"unknown", "unknown", false, api.INCUSNICTYPE_PHYSICAL, "100", `Cannot apply VLAN "100" with nictype "physical" on target migration network "mig0" (type "unknown")`},
		{"unmanaged bridge list", "bridge", false, api.INCUSNICTYPE_PHYSICAL, "100,200", ""},
		{"managed bridge", "bridge", true, api.INCUSNICTYPE_PHYSICAL, "100", ""},
		{"bond without VLAN", "bond", false, api.INCUSNICTYPE_PHYSICAL, "", ""},
		{"bridged on bond", "bond", false, api.INCUSNICTYPE_BRIDGED, "100", ""},
		{"managed physical with VLAN", "physical", true, api.INCUSNICTYPE_PHYSICAL, "100", managedErr},
		{"managed physical without VLAN", "physical", true, api.INCUSNICTYPE_PHYSICAL, "", managedErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, q, _ := newOwnerTest(t)
			inst := ownerTestInstance(q)
			inst.Properties.Disks = nil

			var batch api.Batch
			batch.Defaults.MigrationNetwork = []api.MigrationNetworkPlacement{{
				Target:           q.Placement.TargetName,
				TargetProject:    q.Placement.TargetProject,
				NetworkPlacement: api.NetworkPlacement{Network: "mig0", NICType: tc.nicType, VlanID: tc.vlan},
			}}

			network := vlanTestNetwork("mig0", tc.networkType, tc.managed)
			info := vlanTestDetails(q.Placement, false, network)
			err := CanPlaceInstance(t.Context(), info, q, inst.ToAPI(), batch)
			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
				return
			}

			require.NoError(t, err)
		})
	}
}

func TestSetPostMigrationVMConfigPhysicalVLAN(t *testing.T) {
	const (
		physicalErr = `Cannot apply VLAN "100" with nictype "physical" on target network "dvpg100" (type "physical")`
		listErr     = `Cannot apply VLAN "100,200" with nictype "physical" on target network "dvpg100" (type "physical")`
	)

	networkDevice := map[string]string{"type": "nic", "name": "eth0", "network": "dvpg100", "hwaddr": coverageNICA}
	parentDevice := map[string]string{"type": "nic", "name": "eth0", "nictype": "physical", "parent": "dvpg100", "vlan": "100", "hwaddr": coverageNICA}

	for _, tc := range []struct {
		name        string
		networkType string
		managed     bool
		vlan        string
		config      map[string]string
		networkErr  error
		wantErr     string
		wantDevice  map[string]string
	}{
		{name: "managed physical", networkType: "physical", managed: true, vlan: "100", wantErr: physicalErr},
		{name: "matching VLAN", networkType: "physical", managed: true, vlan: "100", config: map[string]string{"vlan": "100"}, wantDevice: networkDevice},
		{name: "changed VLAN", networkType: "physical", managed: true, vlan: "100", config: map[string]string{"vlan": "200"}, wantErr: physicalErr},
		{name: "hidden config", networkType: "physical", managed: true, vlan: "100", config: map[string]string{}, wantErr: physicalErr},
		{name: "tagged single VLAN", networkType: "physical", managed: true, vlan: "100", config: map[string]string{"vlan.tagged": "100"}, wantErr: physicalErr},
		{name: "matching list", networkType: "physical", managed: true, vlan: "100,200", config: map[string]string{"vlan.tagged": "100,200"}, wantDevice: networkDevice},
		{name: "extra tags", networkType: "physical", managed: true, vlan: "100,200", config: map[string]string{"vlan.tagged": "100,200,300"}, wantErr: listErr},
		{name: "extra native VLAN", networkType: "physical", managed: true, vlan: "100,200", config: map[string]string{"vlan": "300", "vlan.tagged": "100,200"}, wantErr: listErr},
		{name: "unmanaged physical", networkType: "physical", vlan: "100", wantErr: physicalErr},
		{name: "unmanaged physical matching config", networkType: "physical", vlan: "100", config: map[string]string{"vlan": "100"}, wantErr: physicalErr},
		{name: "physical list", networkType: "physical", vlan: "100,200", wantErr: listErr},
		{name: "physical without VLAN", networkType: "physical", managed: true, wantDevice: networkDevice},
		{name: "404 fallback", vlan: "100", wantDevice: parentDevice},
		{name: "lookup error", vlan: "100", networkErr: incusAPI.StatusErrorf(http.StatusForbidden, "Network forbidden")},
		{name: "unmanaged bond", networkType: "bond", vlan: "100", wantDevice: parentDevice},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tgt, c, q, _ := newOwnerTest(t)
			inst := ownerTestInstance(q)
			inst.Properties.Name = c.vm.Name
			inst.Properties.NICs = []api.InstancePropertiesNIC{{HardwareAddress: coverageNICA}}
			q.Placement.Networks = map[string]api.NetworkPlacement{
				coverageNICA: {Network: "dvpg100", NICType: api.INCUSNICTYPE_PHYSICAL, VlanID: tc.vlan},
			}

			c.vm.Status = "Stopped"
			c.networkErr = tc.networkErr
			if tc.networkType != "" {
				network := vlanTestNetwork("dvpg100", tc.networkType, tc.managed)
				network.Config = tc.config
				c.network = &network
			}

			c.vm.Devices["eth0"] = map[string]string{"type": "nic", "network": "original"}
			before := maps.Clone(c.vm.Devices)
			for name, device := range before {
				before[name] = maps.Clone(device)
			}

			err := tgt.SetPostMigrationVMConfig(t.Context(), inst, q)
			if tc.wantErr != "" || tc.networkErr != nil {
				if tc.networkErr != nil {
					require.ErrorIs(t, err, tc.networkErr)
				} else {
					require.EqualError(t, err, tc.wantErr)
				}

				require.Equal(t, []string{"network dvpg100"}, c.calls)
				require.Equal(t, before, c.vm.Devices)
				return
			}

			require.NoError(t, err)
			require.Equal(t, []string{"network dvpg100", "update 1"}, c.calls)
			require.Equal(t, tc.wantDevice, c.vm.Devices["eth0"])
		})
	}
}

func TestParseNICVLAN(t *testing.T) {
	for _, tc := range []struct {
		vlan    string
		key     string
		hasZero bool
	}{
		{"", "", false},
		{"none", "vlan", false},
		{"100", "vlan", false},
		{"+1", "vlan", false},
		{"4094", "vlan", false},
		{"0", "vlan", true},
		{"00", "vlan", true},
		{"+0", "vlan", true},
		{"-0", "vlan", true},
		{"100-110", "vlan.tagged", false},
		{"100-100", "vlan.tagged", false},
		{" 100 , 200 ", "vlan.tagged", false},
		{" 100-110 , 200-210 ", "vlan.tagged", false},
		{"0-4094", "vlan.tagged", true},
		{"0,100", "vlan.tagged", true},
		{"100,0", "vlan.tagged", true},
		{"00-10,20-30", "vlan.tagged", true},
		{"100,+0-1", "vlan.tagged", true},
	} {
		t.Run(fmt.Sprintf("%q", tc.vlan), func(t *testing.T) {
			key, hasZero, err := parseNICVLAN(tc.vlan)
			require.NoError(t, err)
			require.Equal(t, tc.key, key)
			require.Equal(t, tc.hasZero, hasZero)
		})
	}

	for _, vlan := range []string{
		" 100", "100 ", "-1", "4095", "1-4095", "110-100", "1-", "1-2-3",
		"1,,2", ",1", "1,", "1, ,2", "none,1", "abc", "0,4095", "1- 2",
	} {
		t.Run(fmt.Sprintf("%q", vlan), func(t *testing.T) {
			key, hasZero, err := parseNICVLAN(vlan)
			require.EqualError(t, err, fmt.Sprintf(vlanTestInvalidErr, vlan))
			require.Empty(t, key)
			require.False(t, hasZero)
		})
	}
}

func TestCanPlaceInstanceVLANAdmission(t *testing.T) {
	bridge := vlanTestNetwork("net1", "bridge", true)
	ovs := bridge
	ovs.Config = map[string]string{"bridge.driver": "openvswitch"}
	unmanaged := ovs
	unmanaged.Managed = false
	physical := vlanTestNetwork("net1", "physical", true)
	physical.Config = map[string]string{"bridge.driver": "openvswitch", "vlan": "0", "vlan.tagged": ""}

	for _, tc := range []struct {
		name      string
		migration bool
		nicType   api.IncusNICType
		vlan      string
		network   incusAPI.Network
		wantErr   string
	}{
		{"instance bridged invalid list", false, api.INCUSNICTYPE_BRIDGED, "0,4095", bridge, fmt.Sprintf(vlanTestInvalidErr, "0,4095")},
		{"instance physical matching zero VLAN", false, api.INCUSNICTYPE_PHYSICAL, "0", physical, fmt.Sprintf(vlanTestZeroErr, "0", "net1")},
		{"instance bridged zero on OVS", false, api.INCUSNICTYPE_BRIDGED, "0-4094", ovs, ""},
		{"instance physical none", false, api.INCUSNICTYPE_PHYSICAL, "none", bridge, ""},
		{"migration physical invalid range", true, api.INCUSNICTYPE_PHYSICAL, "110-100", bridge, fmt.Sprintf(vlanTestInvalidErr, "110-100")},
		{"migration bridged zero on native bridge", true, api.INCUSNICTYPE_BRIDGED, "0,100", bridge, fmt.Sprintf(vlanTestMigrationZeroErr, "0,100", "net1")},
		{"migration physical zero on OVS", true, api.INCUSNICTYPE_PHYSICAL, "0-4094", ovs, ""},
		{"migration bridged unmanaged OVS marker", true, api.INCUSNICTYPE_BRIDGED, "0", unmanaged, fmt.Sprintf(vlanTestMigrationZeroErr, "0", "net1")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, q, _ := newOwnerTest(t)
			inst := ownerTestInstance(q)
			inst.Properties.Disks = nil

			netCfg := api.NetworkPlacement{Network: tc.network.Name, NICType: tc.nicType, VlanID: tc.vlan}
			var batch api.Batch
			if tc.migration {
				batch.Defaults.MigrationNetwork = []api.MigrationNetworkPlacement{{
					Target:           q.Placement.TargetName,
					TargetProject:    q.Placement.TargetProject,
					NetworkPlacement: netCfg,
				}}
			} else {
				inst.Properties.NICs = []api.InstancePropertiesNIC{{HardwareAddress: coverageNICA}}
				q.Placement.Networks = map[string]api.NetworkPlacement{coverageNICA: netCfg}
			}

			info := vlanTestDetails(q.Placement, !tc.migration, tc.network)
			err := CanPlaceInstance(t.Context(), info, q, inst.ToAPI(), batch)
			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
				return
			}

			require.NoError(t, err)
		})
	}
}

func TestCreateVMDefinitionVLAN(t *testing.T) {
	for _, tc := range []struct {
		vlan    string
		vlanKey string
		wantErr string
	}{
		{"100-110", "vlan.tagged", ""},
		{"100", "vlan", ""},
		{"4095", "", fmt.Sprintf(vlanTestInvalidErr, "4095")},
	} {
		t.Run(tc.vlan, func(t *testing.T) {
			tgt, _, q, _ := newOwnerTest(t)
			inst := ownerTestInstance(q)
			q.Placement.StoragePools = map[string]string{"root": "pool"}
			network := api.MigrationNetworkPlacement{
				Target:           q.Placement.TargetName,
				TargetProject:    q.Placement.TargetProject,
				NetworkPlacement: api.NetworkPlacement{Network: "mig0", NICType: api.INCUSNICTYPE_BRIDGED, VlanID: tc.vlan},
			}

			def, err := tgt.CreateVMDefinition(inst, nil, q, "", "", network)
			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
				return
			}

			require.NoError(t, err)
			require.Equal(t, map[string]string{
				"name":     "eth0",
				"type":     "nic",
				"nictype":  "bridged",
				"parent":   "mig0",
				tc.vlanKey: tc.vlan,
			}, def.Devices["eth0"])
		})
	}
}
