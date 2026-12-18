package source

import (
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi/object"
	"github.com/vmware/govmomi/vim25/mo"
	"github.com/vmware/govmomi/vim25/types"

	"github.com/FuturFusion/migration-manager/internal/properties"
	"github.com/FuturFusion/migration-manager/internal/ptr"
	"github.com/FuturFusion/migration-manager/shared/api"
)

const (
	guestNetMACA = "00:50:56:00:00:0a"
	guestNetMACB = "00:50:56:00:00:0b"
	guestNetMACC = "00:50:56:00:00:0c"
	guestNetMACD = "00:50:56:00:00:0d"

	// guestNetMACE does not parse as a MAC address.
	guestNetMACE = "00:50:56:00:0e"
)

// guestNetRecord is one VMware Tools guest NIC record with the given addresses.
func guestNetRecord(mac string, network string, deviceConfigID int32, addresses ...string) types.GuestNicInfo {
	ips := make([]types.NetIpConfigInfoIpAddress, 0, len(addresses))
	for _, address := range addresses {
		ips = append(ips, types.NetIpConfigInfoIpAddress{IpAddress: address})
	}

	return types.GuestNicInfo{
		MacAddress:     mac,
		Network:        network,
		DeviceConfigId: deviceConfigID,
		IpConfig:       &types.NetIpConfigInfo{IpAddress: ips},
	}
}

// guestNetAddresses is the imported IPv4 and IPv6 address of one NIC.
type guestNetAddresses struct {
	ipv4 string
	ipv6 string
}

func TestGetVMPropertiesNICAddresses(t *testing.T) {
	s := InternalVMwareSource{
		InternalSource: InternalSource{
			Source:  api.Source{SourceType: api.SOURCETYPE_VMWARE},
			version: "8.0",
		},
	}

	require.NoError(t, properties.InitDefinitions())

	// Cards A, B, D and E are on net-a, C is on net-b: another network with the same name.
	networkLocationsByID := map[string]string{
		"net-a": "/dc1/network/VLAN10",
		"net-b": "/dc2/network/VLAN10",
	}

	cards := []struct {
		key     int32
		mac     string
		network string
	}{
		{4000, guestNetMACA, "net-a"},
		{4001, guestNetMACB, "net-a"},
		{4002, guestNetMACC, "net-b"},
		{4003, guestNetMACD, "net-a"},
		{4004, guestNetMACE, "net-a"},
	}

	none := guestNetAddresses{}
	cases := []struct {
		name  string
		guest *types.GuestInfo
		want  map[string]guestNetAddresses
	}{
		{
			name: "every NIC gets the addresses of the adapter with its MAC",
			guest: &types.GuestInfo{Net: []types.GuestNicInfo{
				guestNetRecord(guestNetMACB, "VLAN10", 4001, "10.0.0.11", "fd42::11", "10.0.0.12", "fd42::12"),
				guestNetRecord("", "VLAN10", 4003, "10.0.0.99", "fd42::99"),
				guestNetRecord(strings.ToUpper(guestNetMACA), "VLAN10", -1, "bad-ip", "169.254.0.5", "169.254.200.5", "fe80::1", "10.0.0.10"),
				guestNetRecord(guestNetMACA, "", 4000, "fd42::10"),
				guestNetRecord("00-50-56-00-00-0C", "another name", 0, "10.0.1.30"),
				guestNetRecord(guestNetMACE, "VLAN10", 4004, "10.0.0.55"),
			}},
			want: map[string]guestNetAddresses{
				guestNetMACA: {ipv4: "10.0.0.10", ipv6: "fd42::10"},
				guestNetMACB: {ipv4: "10.0.0.11", ipv6: "fd42::11"},
				guestNetMACC: {ipv4: "10.0.1.30"},
				guestNetMACD: none,
				guestNetMACE: none,
			},
		},
		{
			name: "a record of another adapter on the same network is never used",
			guest: &types.GuestInfo{Net: []types.GuestNicInfo{
				guestNetRecord(guestNetMACB, "VLAN10", 4001, "10.0.0.11"),
			}},
			want: map[string]guestNetAddresses{
				guestNetMACA: none,
				guestNetMACB: {ipv4: "10.0.0.11"},
				guestNetMACC: none,
				guestNetMACD: none,
				guestNetMACE: none,
			},
		},
		{
			name: "records without addresses",
			guest: &types.GuestInfo{Net: []types.GuestNicInfo{
				{MacAddress: guestNetMACA, Network: "VLAN10"},
				guestNetRecord(guestNetMACB, "VLAN10", 4001),
			}},
			want: map[string]guestNetAddresses{
				guestNetMACA: none,
				guestNetMACB: none,
				guestNetMACC: none,
				guestNetMACD: none,
				guestNetMACE: none,
			},
		},
		{
			name:  "no guest data",
			guest: &types.GuestInfo{},
			want: map[string]guestNetAddresses{
				guestNetMACA: none,
				guestNetMACB: none,
				guestNetMACC: none,
				guestNetMACD: none,
				guestNetMACE: none,
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			devices := make([]types.BaseVirtualDevice, 0, len(cards))
			for _, card := range cards {
				// C uses a distributed port group, the others a standard network.
				var backing types.BaseVirtualDeviceBackingInfo = &types.VirtualEthernetCardNetworkBackingInfo{
					Network: &types.ManagedObjectReference{Value: card.network},
				}

				if card.network == "net-b" {
					backing = &types.VirtualEthernetCardDistributedVirtualPortBackingInfo{
						Port: types.DistributedVirtualSwitchPortConnection{PortgroupKey: card.network},
					}
				}

				devices = append(devices, &types.VirtualVmxnet3{
					VirtualVmxnet: types.VirtualVmxnet{
						VirtualEthernetCard: types.VirtualEthernetCard{
							VirtualDevice: types.VirtualDevice{Key: card.key, Backing: backing},
							MacAddress:    card.mac,
						},
					},
				})
			}

			vmProps := mo.VirtualMachine{
				Config: &types.VirtualMachineConfigInfo{
					Annotation:            "description",
					Name:                  "vm",
					Firmware:              string(types.GuestOsDescriptorFirmwareTypeBios),
					ChangeTrackingEnabled: ptr.To(false),
					ExtraConfig:           object.OptionValueListFromMap(map[string]string{"guestInfo.detailed.data": "architecture='Arm' bitness='64' distroName='os' prettyName='os version'"}),
					Hardware:              types.VirtualHardware{NumCPU: 1, Device: devices},
					BootOptions:           &types.VirtualMachineBootOptions{EfiSecureBootEnabled: ptr.To(false)},
					GuestFullName:         "os template",
				},
				Summary: types.VirtualMachineSummary{
					Config: types.VirtualMachineConfigSummary{
						MemorySizeMB: 1024,
						TpmPresent:   ptr.To(false),
						InstanceUuid: "1f0b0b3c-7b5e-4a8e-9d43-3a3b5f7a2c10",
					},
				},
				Capability: types.VirtualMachineCapability{SecureBootSupported: ptr.To(false)},
				Guest:      tc.guest,
			}

			vmInfo := &object.VirtualMachine{Common: object.Common{InventoryPath: "/dc1/vm/vm"}}
			props, err := s.getVMProperties(vmInfo, vmProps, networkLocationsByID)
			require.NoError(t, err)

			got := map[string]guestNetAddresses{}
			for _, nic := range props.NICs {
				got[nic.HardwareAddress] = guestNetAddresses{ipv4: nic.IPv4Address, ipv6: nic.IPv6Address}
			}

			require.Len(t, props.NICs, len(cards))
			require.Equal(t, tc.want, got)

			for i, nic := range props.NICs {
				require.Equal(t, cards[i].mac, nic.HardwareAddress)
				require.Equal(t, cards[i].network, nic.SourceSpecificID)
				require.Equal(t, networkLocationsByID[cards[i].network], nic.Location)
				require.Equal(t, uuid.Nil, nic.UUID)
			}
		})
	}
}
