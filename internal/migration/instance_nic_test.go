package migration_test

import (
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/shared/api"
)

func TestInstance_ApplyUpdatesNICAddresses(t *testing.T) {
	const (
		macA = "00:50:56:00:00:0a"
		macB = "00:50:56:00:00:0b"
		macC = "00:50:56:00:00:0c"
		macN = "00:50:56:00:00:0e"
	)

	netA := uuid.MustParse("5b0e4c1e-0f8e-4d5f-9b38-6a1f3c2d4e01")
	netB := uuid.MustParse("5b0e4c1e-0f8e-4d5f-9b38-6a1f3c2d4e02")
	netC := uuid.MustParse("5b0e4c1e-0f8e-4d5f-9b38-6a1f3c2d4e03")

	nic := func(mac string, network string, id uuid.UUID, ipv4 string, ipv6 string) api.InstancePropertiesNIC {
		return api.InstancePropertiesNIC{UUID: id, HardwareAddress: mac, SourceSpecificID: network, Location: "/dc/network/" + network, IPv4Address: ipv4, IPv6Address: ipv6}
	}

	renamed := func(n api.InstancePropertiesNIC) api.InstancePropertiesNIC {
		n.Location = "/dc/network/renamed"
		return n
	}

	instance := func(nics []api.InstancePropertiesNIC) migration.Instance {
		return migration.Instance{
			Properties: api.InstanceProperties{
				// Set to avoid the fallback architecture counting as an update.
				InstancePropertiesConfigurable: api.InstancePropertiesConfigurable{Architecture: "x86_64"},
				NICs:                           nics,
			},
		}
	}

	pairAB := []api.InstancePropertiesNIC{nic(macA, "net-a", netA, "10.0.0.10", "fd42::10"), nic(macB, "net-a", netA, "10.0.0.11", "fd42::11")}

	tests := []struct {
		name     string
		recorded []api.InstancePropertiesNIC
		synced   []api.InstancePropertiesNIC

		want        []api.InstancePropertiesNIC
		wantUpdated bool
	}{
		{
			name:     "M01 each NIC keeps its own addresses when the guest reports none",
			recorded: pairAB,
			synced:   []api.InstancePropertiesNIC{nic(macA, "net-a", uuid.Nil, "", ""), nic(macB, "net-a", uuid.Nil, "", "")},

			want:        []api.InstancePropertiesNIC{nic(macA, "net-a", netA, "10.0.0.10", "fd42::10"), nic(macB, "net-a", netA, "10.0.0.11", "fd42::11")},
			wantUpdated: false,
		},
		{
			name:     "M02 the synced order does not matter",
			recorded: pairAB,
			synced:   []api.InstancePropertiesNIC{nic(macB, "net-a", uuid.Nil, "", ""), nic(macA, "net-a", uuid.Nil, "", "")},

			want:        []api.InstancePropertiesNIC{nic(macB, "net-a", netA, "10.0.0.11", "fd42::11"), nic(macA, "net-a", netA, "10.0.0.10", "fd42::10")},
			wantUpdated: true,
		},
		{
			name:     "M03 a fresh address wins per family",
			recorded: pairAB,
			synced:   []api.InstancePropertiesNIC{nic(macA, "net-a", uuid.Nil, "10.0.0.20", ""), nic(macB, "net-a", uuid.Nil, "", "fd42::21")},

			want:        []api.InstancePropertiesNIC{nic(macA, "net-a", netA, "10.0.0.20", "fd42::10"), nic(macB, "net-a", netA, "10.0.0.11", "fd42::21")},
			wantUpdated: true,
		},
		{
			name:     "M04 a NIC that moved to the network of another NIC keeps no address",
			recorded: []api.InstancePropertiesNIC{nic(macA, "net-a", netA, "10.0.0.10", "fd42::10"), nic(macC, "net-b", netB, "10.0.1.30", "fd42:1::30")},
			synced:   []api.InstancePropertiesNIC{nic(macA, "net-b", uuid.Nil, "", ""), nic(macC, "net-b", uuid.Nil, "", "")},

			want:        []api.InstancePropertiesNIC{nic(macA, "net-b", netB, "", ""), nic(macC, "net-b", netB, "10.0.1.30", "fd42:1::30")},
			wantUpdated: true,
		},
		{
			name:     "M05 a NIC that moved to an unknown network keeps its incoming UUID and no address",
			recorded: []api.InstancePropertiesNIC{nic(macA, "net-a", netA, "10.0.0.10", "fd42::10")},
			synced:   []api.InstancePropertiesNIC{nic(macA, "net-c", netC, "", "")},

			want:        []api.InstancePropertiesNIC{nic(macA, "net-c", netC, "", "")},
			wantUpdated: true,
		},
		{
			name:     "M06 a new adapter on the network keeps no address",
			recorded: []api.InstancePropertiesNIC{nic(macA, "net-a", netA, "10.0.0.10", "fd42::10")},
			synced:   []api.InstancePropertiesNIC{nic(macN, "net-a", uuid.Nil, "", "")},

			want:        []api.InstancePropertiesNIC{nic(macN, "net-a", netA, "", "")},
			wantUpdated: true,
		},
		{
			name:     "M07 a changed network location keeps the addresses",
			recorded: []api.InstancePropertiesNIC{nic(macA, "net-a", netA, "10.0.0.10", "fd42::10")},
			synced:   []api.InstancePropertiesNIC{renamed(nic(macA, "net-a", uuid.Nil, "", ""))},

			want:        []api.InstancePropertiesNIC{renamed(nic(macA, "net-a", netA, "10.0.0.10", "fd42::10"))},
			wantUpdated: true,
		},
		{
			name:     "M08 NICs without a hardware address keep no address",
			recorded: []api.InstancePropertiesNIC{nic("", "net-a", netA, "10.0.0.10", "fd42::10"), nic("", "net-a", netA, "10.0.0.11", "fd42::11")},
			synced:   []api.InstancePropertiesNIC{nic("", "net-a", uuid.Nil, "", ""), nic("", "net-a", uuid.Nil, "", "")},

			want:        []api.InstancePropertiesNIC{nic("", "net-a", netA, "", ""), nic("", "net-a", netA, "", "")},
			wantUpdated: true,
		},
		{
			name:     "M09 a changed MAC text keeps no address",
			recorded: []api.InstancePropertiesNIC{nic(macA, "net-a", netA, "10.0.0.10", "fd42::10")},
			synced:   []api.InstancePropertiesNIC{nic(strings.ToUpper(macA), "net-a", uuid.Nil, "", "")},

			want:        []api.InstancePropertiesNIC{nic(strings.ToUpper(macA), "net-a", netA, "", "")},
			wantUpdated: true,
		},
		{
			name:     "M10 an old duplicate is replaced only for the family with a fresh address",
			recorded: []api.InstancePropertiesNIC{nic(macA, "net-a", netA, "10.0.0.10", "fd42::10"), nic(macB, "net-a", netA, "10.0.0.10", "fd42::10")},
			synced:   []api.InstancePropertiesNIC{nic(macA, "net-a", uuid.Nil, "10.0.0.10", "fd42::10"), nic(macB, "net-a", uuid.Nil, "10.0.0.11", "")},

			want:        []api.InstancePropertiesNIC{nic(macA, "net-a", netA, "10.0.0.10", "fd42::10"), nic(macB, "net-a", netA, "10.0.0.11", "fd42::10")},
			wantUpdated: true,
		},
		{
			name:     "M11 an identical sync is not an update",
			recorded: []api.InstancePropertiesNIC{nic(macA, "net-a", netA, "10.0.0.10", "fd42::10")},
			synced:   []api.InstancePropertiesNIC{nic(macA, "net-a", netA, "10.0.0.10", "fd42::10")},

			want:        []api.InstancePropertiesNIC{nic(macA, "net-a", netA, "10.0.0.10", "fd42::10")},
			wantUpdated: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, updated := instance(tc.recorded).ApplyUpdates(instance(tc.synced))

			require.Equal(t, tc.want, got.Properties.NICs)
			require.Equal(t, tc.wantUpdated, updated)
		})
	}
}
