package target

import (
	"errors"
	"testing"

	incus "github.com/lxc/incus/v7/client"
	incusAPI "github.com/lxc/incus/v7/shared/api"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/shared/api"
)

var errProfileRead = errors.New("profile access denied")

type profileDetailsClient struct {
	incus.InstanceServer
	project string
	calls   map[string][]string
}

func (c *profileDetailsClient) GetProjectNames() ([]string, error) {
	return []string{"disk", "denied", "nic"}, nil
}

func (c *profileDetailsClient) GetStoragePoolNames() ([]string, error) {
	return []string{"pool1"}, nil
}

func (c *profileDetailsClient) UseProject(project string) incus.InstanceServer {
	scoped := *c
	scoped.project = project
	return &scoped
}

func (c *profileDetailsClient) GetNetworks() ([]incusAPI.Network, error) {
	return nil, nil
}

func (c *profileDetailsClient) GetInstanceNames(incusAPI.InstanceType) ([]string, error) {
	return nil, nil
}

func (c *profileDetailsClient) GetProfile(name string) (*incusAPI.Profile, string, error) {
	c.calls[c.project] = append(c.calls[c.project], name)

	var profile incusAPI.Profile
	switch c.project {
	case "disk":
		profile.Devices = incusAPI.DevicesMap{"eth0": {"type": "disk"}}
	case "denied":
		return nil, "", errProfileRead
	case "nic":
		profile.Devices = incusAPI.DevicesMap{
			"root":    {"type": "disk"},
			"uplink0": {"type": "nic"},
		}

	default:
		return nil, "", errors.New("unexpected project")
	}

	return &profile, "", nil
}

func TestGetDetailsDefaultProfile(t *testing.T) {
	client := &profileDetailsClient{calls: map[string][]string{}}
	tgt := &InternalIncusTarget{
		InternalTarget: NewInternalTarget(api.Target{}, "6.0"),
		incusClient:    client,
	}

	tgt.isConnected = true

	details, err := tgt.GetDetails(t.Context())
	require.NoError(t, err)
	require.NotNil(t, details)
	require.Equal(t, map[string]DefaultProfileResult{
		"disk":   {},
		"denied": {Err: errProfileRead},
		"nic":    {HasNIC: true},
	}, details.DefaultProfileByProject)
	require.Same(t, errProfileRead, details.DefaultProfileByProject["denied"].Err)
	require.Equal(t, map[string][]string{
		"disk":   {"default"},
		"denied": {"default"},
		"nic":    {"default"},
	}, client.calls)
}

func TestCanPlaceInstanceWorkerNIC(t *testing.T) {
	const missingNIC = `The migration worker would have no network interface in project "project1" on target "tgt". Add a NIC to the effective default profile or configure a migration network for this target and project before starting a batch.`

	client := &profileDetailsClient{calls: map[string][]string{}}
	disk := readDefaultProfileNIC(client.UseProject("disk"))
	nic := readDefaultProfileNIC(client.UseProject("nic"))
	denied := readDefaultProfileNIC(client.UseProject("denied"))

	var matching api.MigrationNetworkPlacement
	matching.Target = "tgt"
	matching.TargetProject = "project1"
	matching.Network = "mig0"
	matching.NICType = api.INCUSNICTYPE_MANAGED

	otherProject := matching
	otherProject.TargetProject = "project2"
	otherTarget := matching
	otherTarget.Target = "other"

	type results map[string]DefaultProfileResult
	cases := []struct {
		name        string
		status      api.MigrationStatusType
		networks    []api.MigrationNetworkPlacement
		profiles    results
		checkNilMap bool
		wantErr     string
		wantCause   error
	}{
		{
			name:     "P1 disk only",
			status:   api.MIGRATIONSTATUS_WAITING,
			profiles: results{"project1": disk},
			wantErr:  missingNIC,
		},
		{
			name:     "P2 NIC named uplink0",
			status:   api.MIGRATIONSTATUS_WAITING,
			profiles: results{"project1": nic},
		},
		{
			name:     "P3 matching migration network without a profile NIC",
			status:   api.MIGRATIONSTATUS_WAITING,
			networks: []api.MigrationNetworkPlacement{matching},
			profiles: results{"project1": disk},
		},
		{
			name:     "P4 migration networks match only target or only project",
			status:   api.MIGRATIONSTATUS_WAITING,
			networks: []api.MigrationNetworkPlacement{otherProject, otherTarget},
			profiles: results{"project1": disk},
			wantErr:  missingNIC,
		},
		{
			name:      "P5 profile lookup failed",
			status:    api.MIGRATIONSTATUS_WAITING,
			profiles:  results{"project1": denied},
			wantErr:   `Cannot verify the migration worker's network interface in project "project1" on target "tgt". Check that Migration Manager can read the effective default profile. Profile lookup failed: profile access denied`,
			wantCause: errProfileRead,
		},
		{
			name:     "P6 matching migration network with unreadable profile",
			status:   api.MIGRATIONSTATUS_WAITING,
			networks: []api.MigrationNetworkPlacement{matching},
			profiles: results{"project1": denied},
		},
		{
			name:        "P7 missing profile result",
			status:      api.MIGRATIONSTATUS_WAITING,
			profiles:    results{"project2": nic},
			checkNilMap: true,
			wantErr:     `Cannot verify the migration worker's network interface in project "project1" on target "tgt". The target details contain no result for the effective default profile.`,
		},
		{
			name:     "P8 worker done without a profile NIC",
			status:   api.MIGRATIONSTATUS_WORKER_DONE,
			profiles: results{"project1": disk},
		},
		{
			name:     "P9 worker done with unreadable profile",
			status:   api.MIGRATIONSTATUS_WORKER_DONE,
			profiles: results{"project1": denied},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var inst api.Instance
			inst.Name = "vm1"

			var batch api.Batch
			batch.Defaults.MigrationNetwork = tc.networks

			q := migration.QueueEntry{
				MigrationStatus: tc.status,
				Placement: api.Placement{
					TargetName:    "tgt",
					TargetProject: "project1",
					StoragePools:  map[string]string{"vm1_disk_1": "pool1"},
					Networks:      map[string]api.NetworkPlacement{},
				},
			}

			bridge := incusAPI.Network{Name: "mig0", Managed: true}
			bridge.Type = "bridge"
			info := &IncusDetails{
				Name:                    "tgt",
				Projects:                []string{"project1"},
				StoragePools:            []string{"pool1"},
				NetworksByProject:       map[string][]incusAPI.Network{"project1": {bridge}},
				InstancesByProject:      map[string][]string{"project1": {}},
				DefaultProfileByProject: tc.profiles,
			}

			if tc.status == api.MIGRATIONSTATUS_WORKER_DONE {
				info.InstancesByProject["project1"] = []string{"vm1"}
			}

			err := CanPlaceInstance(t.Context(), info, q, inst, batch)
			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}

			require.EqualError(t, err, tc.wantErr)
			if tc.wantCause != nil {
				require.ErrorIs(t, err, tc.wantCause)
			}

			if tc.checkNilMap {
				info.DefaultProfileByProject = nil
				require.EqualError(t, CanPlaceInstance(t.Context(), info, q, inst, batch), tc.wantErr)
			}
		})
	}
}
