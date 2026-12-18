package target

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"
	incus "github.com/lxc/incus/v7/client"
	incusAPI "github.com/lxc/incus/v7/shared/api"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/properties"
	"github.com/FuturFusion/migration-manager/internal/util"
	"github.com/FuturFusion/migration-manager/shared/api"
)

type testOperation struct {
	incus.Operation
	err error
}

func (op testOperation) WaitContext(context.Context) error {
	return op.err
}

type testIncus struct {
	incus.InstanceServer
	vm           *incusAPI.Instance
	network      *incusAPI.Network
	networkErr   error
	volumes      map[string]map[string]string
	calls        []string
	reads        int
	replaceAt    int
	afterStop    func()
	afterDelete  func()
	beforeUpdate func()
	updateErr    error
	startErr     error
	project      string
	member       string
	volumeGetErr error
	volumeDelErr error
	onRecheck    func()
	afterList    func()
	vmVolumeErr  error
	deleteErr    error

	// Read-only state of the storage lists; created records the volumes that SetupVM creates, when set.
	created        map[string]incusAPI.StorageVolumesPost
	clustered      bool
	pools          []incusAPI.StoragePool
	drivers        []incusAPI.ServerStorageDriverInfo
	listedLocation *string
}

func (c *testIncus) UseProject(project string) incus.InstanceServer {
	c.project = project
	return c
}

func (c *testIncus) UseTarget(member string) incus.InstanceServer {
	c.member = member
	return c
}

func (c *testIncus) GetInstance(name string) (*incusAPI.Instance, string, error) {
	c.reads++
	if c.reads == 2 && c.onRecheck != nil {
		c.onRecheck()
	}

	if c.vm == nil || c.vm.Name != name {
		return nil, "", incusAPI.StatusErrorf(http.StatusNotFound, "Instance missing")
	}

	if c.reads == c.replaceAt {
		c.vm.Config[ownerKey] = "replacement"
	}

	vm := *c.vm
	vm.Config = maps.Clone(vm.Config)
	vm.Devices = maps.Clone(vm.Devices)
	for name, dev := range vm.Devices {
		vm.Devices[name] = maps.Clone(dev)
	}

	return &vm, fmt.Sprint(c.reads), nil
}

func (c *testIncus) GetNetwork(name string) (*incusAPI.Network, string, error) {
	c.calls = append(c.calls, "network "+name)
	if c.networkErr != nil {
		return nil, "", c.networkErr
	}

	if c.network == nil || c.network.Name != name {
		return nil, "", incusAPI.StatusErrorf(http.StatusNotFound, "Network missing")
	}

	network := *c.network
	return &network, "", nil
}

func (c *testIncus) CreateInstance(def incusAPI.InstancesPost) (incus.Operation, error) {
	c.calls = append(c.calls, "create")
	c.vm = &incusAPI.Instance{}
	c.vm.Name = def.Name
	c.vm.Config = maps.Clone(def.Config)
	c.vm.Devices = maps.Clone(def.Devices)
	c.vm.Architecture = def.Architecture
	c.vm.Location = "member"
	return testOperation{}, nil
}

func (c *testIncus) UpdateInstanceState(_ string, req incusAPI.InstanceStatePut, _ string) (incus.Operation, error) {
	action := req.Action
	c.calls = append(c.calls, action)
	if action == "start" {
		return testOperation{err: c.startErr}, nil
	}

	c.vm.Status = "Stopped"
	if c.afterStop != nil {
		c.afterStop()
	}

	return testOperation{}, nil
}

func (c *testIncus) UpdateInstance(_ string, def incusAPI.InstancePut, etag string) (incus.Operation, error) {
	c.calls = append(c.calls, "update "+etag)
	if c.beforeUpdate != nil {
		c.beforeUpdate()
	}

	if c.updateErr == nil {
		c.vm.InstancePut = def
	}

	return testOperation{err: c.updateErr}, nil
}

func (c *testIncus) DeleteInstance(string) (incus.Operation, error) {
	c.calls = append(c.calls, "delete")
	if c.deleteErr != nil {
		return testOperation{err: c.deleteErr}, nil
	}

	c.vm = nil
	if c.afterDelete != nil {
		c.afterDelete()
	}

	return testOperation{}, nil
}

func (c *testIncus) volumeKey(pool string, kind string, name string) string {
	return c.project + "/" + c.member + "/" + pool + "/" + kind + "/" + name
}

func (c *testIncus) CreateStoragePoolVolume(pool string, vol incusAPI.StorageVolumesPost) error {
	key := c.volumeKey(pool, vol.Type, vol.Name)
	c.calls = append(c.calls, "create "+key)
	_, ok := c.volumes[key]
	if ok {
		return errors.New("already exists")
	}

	c.volumes[key] = maps.Clone(vol.Config)
	if c.created != nil {
		c.created[key] = vol
	}

	return nil
}

func (c *testIncus) GetStoragePoolVolume(pool string, kind string, name string) (*incusAPI.StorageVolume, string, error) {
	key := c.volumeKey(pool, kind, name)
	c.calls = append(c.calls, "get "+key)
	if kind == "virtual-machine" && c.vmVolumeErr != nil {
		return nil, "", c.vmVolumeErr
	}

	if c.volumeGetErr != nil {
		return nil, "", c.volumeGetErr
	}

	config, ok := c.volumes[key]
	if !ok {
		return nil, "", incusAPI.StatusErrorf(http.StatusNotFound, "Volume missing")
	}

	vol := &incusAPI.StorageVolume{}
	vol.Config = maps.Clone(config)
	return vol, "", nil
}

func (c *testIncus) DeleteStoragePoolVolume(pool string, kind string, name string) error {
	key := c.volumeKey(pool, kind, name)
	c.calls = append(c.calls, "remove "+key)
	if c.volumeDelErr != nil {
		return c.volumeDelErr
	}

	delete(c.volumes, key)
	return nil
}

func (c *testIncus) IsClustered() bool {
	return c.clustered
}

func (c *testIncus) GetServer() (*incusAPI.Server, string, error) {
	server := &incusAPI.Server{}
	server.Environment.StorageSupportedDrivers = slices.Clone(c.drivers)
	return server, "", nil
}

func (c *testIncus) GetStoragePools() ([]incusAPI.StoragePool, error) {
	return slices.Clone(c.pools), nil
}

// GetStoragePoolVolumes lists the volumes of a pool in the current project from the keys project/member/pool/kind/name.
func (c *testIncus) GetStoragePoolVolumes(pool string) ([]incusAPI.StorageVolume, error) {
	volumes := []incusAPI.StorageVolume{}
	for key, config := range c.volumes {
		parts := strings.SplitN(key, "/", 5)
		if parts[0] != c.project || parts[2] != pool {
			continue
		}

		location := parts[1]
		if c.listedLocation != nil {
			location = *c.listedLocation
		}

		vol := incusAPI.StorageVolume{Name: parts[4], Type: parts[3], Location: location}
		vol.Config = maps.Clone(config)
		volumes = append(volumes, vol)
	}

	if c.afterList != nil {
		c.afterList()
	}

	return volumes, nil
}

func volumeKeyPart(key string, index int) string {
	return strings.SplitN(key, "/", 5)[index]
}

func newOwnerTest(t *testing.T) (*InternalIncusTarget, *testIncus, migration.QueueEntry, Owner) {
	t.Helper()
	require.NoError(t, properties.InitDefinitions())
	q := migration.QueueEntry{SecretToken: uuid.New(), InstanceUUID: uuid.New()}
	q.Placement.TargetName = "target"
	q.Placement.TargetProject = "project"
	owner, err := OwnerOf(q)
	require.NoError(t, err)

	c := &testIncus{vm: &incusAPI.Instance{}, volumes: map[string]map[string]string{}, calls: []string{}}
	c.vm.Name = "vm"
	c.vm.Location = "member"
	c.vm.Status = "Running"
	c.vm.Architecture = "x86_64"
	c.vm.Config = map[string]string{ownerKey: owner.ID, "user.migration_source": "source"}
	c.vm.Devices = map[string]map[string]string{
		"root":                               {"type": "disk", "pool": "pool", "path": "/"},
		util.WorkerDevice(c.vm.Architecture): {"type": "disk", "pool": "pool", "source": "worker"},
	}

	tgt := &InternalIncusTarget{incusClient: c}
	tgt.Name = q.Placement.TargetName
	tgt.TargetType = api.TARGETTYPE_INCUS
	tgt.version = "7.0.0"
	tgt.isConnected = true
	require.NoError(t, tgt.SetProject(q.Placement.TargetProject))
	return tgt, c, q, owner
}

func TestWorkerDeviceLifecycle(t *testing.T) {
	tgt, c, q, owner := newOwnerTest(t)
	inst := migration.Instance{UUID: q.InstanceUUID}
	inst.Properties.Architecture = "x86_64"
	require.NoError(t, json.Unmarshal([]byte(`[{"name":"root"}]`), &inst.Properties.Disks))
	q.Placement.StoragePools = map[string]string{"root": "pool"}

	arch := inst.GetArchitecture()
	key := util.WorkerDevice(arch)
	volume := util.WorkerVolume(arch, sha256.Sum256([]byte("worker")))
	def := incusAPI.InstancesPost{}
	def.Name = c.vm.Name
	def.Architecture = arch
	def.Config = c.vm.Config
	def.Devices = maps.Clone(c.vm.Devices)
	delete(def.Devices, key)

	// The device key stays the frozen name; the source is the volume of this worker.
	_, _, err := tgt.CreateNewVM(t.Context(), inst, def, q.Placement, volume)
	require.NoError(t, err)
	require.Contains(t, c.vm.Devices, key)
	require.Equal(t, volume, c.vm.Devices[key]["source"])
	require.NotContains(t, c.vm.Devices, volume)

	// Finalization removes the device by its key; a guarded cleanup then refuses: the VM stays, and nothing proves it
	// is a worker of this attempt.
	removeWorkerDevice(c.vm.Devices, arch)
	require.NotContains(t, c.vm.Devices, key)
	require.Contains(t, c.vm.Devices, "root")
	require.Equal(t, CleanupUncertain, CleanupOutcome(tgt.CleanupVM(t.Context(), "vm", owner, true)))
	require.NotNil(t, c.vm)
}

func TestCleanupVMOwnership(t *testing.T) {
	for _, requireWorker := range []bool{true, false} {
		tgt, c, q, owner := newOwnerTest(t)
		delete(c.vm.Devices, util.WorkerDevice(c.vm.Architecture))
		other := q
		other.SecretToken = uuid.New()
		otherOwner, err := OwnerOf(other)
		require.NoError(t, err)
		err = tgt.CleanupVM(t.Context(), "vm", otherOwner, requireWorker)
		require.ErrorIs(t, err, ErrOwnershipRefused)
		for _, secret := range []string{owner.Token, owner.ID, otherOwner.Token, otherOwner.ID} {
			require.NotContains(t, err.Error(), secret)
		}

		for _, info := range []string{"clean up", "vm", "project", "target"} {
			require.Contains(t, err.Error(), info)
		}

		require.Empty(t, c.calls)
	}

	tgt, c, _, owner := newOwnerTest(t)
	delete(c.vm.Devices, util.WorkerDevice(c.vm.Architecture))
	require.Equal(t, CleanupUncertain, CleanupOutcome(tgt.CleanupVM(t.Context(), "vm", owner, true)))
	require.Empty(t, c.calls)
	require.NoError(t, tgt.CleanupVM(t.Context(), "vm", owner, false))
	require.Equal(t, CleanupDone, CleanupOutcome(tgt.CleanupVM(t.Context(), "vm", owner, false)))
	require.Equal(t, []string{"stop", "delete"}, c.calls)

	// With the frozen worker device key present, the guarded cleanup deletes the VM.
	tgt, c, _, owner = newOwnerTest(t)
	require.Contains(t, c.vm.Devices, util.WorkerDevice(c.vm.Architecture))
	require.NoError(t, tgt.CleanupVM(t.Context(), "vm", owner, true))
	require.Equal(t, []string{"stop", "delete"}, c.calls)
}

func TestLegacyOwnership(t *testing.T) {
	tgt, c, _, owner := newOwnerTest(t)
	legacy := map[string]string{"user.migration.token": owner.Token, "user.migration.uuid": owner.InstanceUUID}
	for _, config := range []map[string]string{
		nil,
		{"user.migration_source": "source"},
		{"user.migration.token": owner.Token},
		{"user.migration.token": "wrong", "user.migration.uuid": owner.InstanceUUID},
		{"user.migration.token": owner.Token, "user.migration.uuid": "wrong"},
		{ownerKey: "", "user.migration.token": owner.Token, "user.migration.uuid": owner.InstanceUUID},
		{ownerKey: "malformed", "user.migration.token": owner.Token, "user.migration.uuid": owner.InstanceUUID},
	} {
		c.vm.Config = config
		err := tgt.CleanupVM(t.Context(), "vm", owner, true)
		require.ErrorIs(t, err, ErrOwnershipRefused)
		require.Empty(t, c.calls)
	}

	c.vm.Config = legacy
	require.NoError(t, tgt.CleanupVM(t.Context(), "vm", owner, true))
	require.Equal(t, []string{"stop", "delete"}, c.calls)
}

func TestCleanupVolumeOwnership(t *testing.T) {
	const key = "project/member/pool/custom/data"
	for _, tc := range []struct {
		name      string
		legacy    bool
		marked    bool
		dependent bool
		volume    string
		refuse    bool
	}{
		{"foreign", false, true, true, "foreign", true},
		{"explicit", false, true, false, "foreign", true},
		{"unmarked", false, false, true, "foreign", true},
		{"missing owner", false, true, true, "", true},
		{"legacy conflict", true, true, true, "foreign", true},
		{"legacy unmarked", true, false, true, "", true},
		{"legacy independent", true, true, false, "", true},
		{"legacy dependent", true, true, true, "", false},
		{"owned", false, true, false, "owned", false},
		{"unmarked owned", false, false, true, "owned", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tgt, c, _, owner := newOwnerTest(t)
			if tc.legacy {
				c.vm.Config = map[string]string{"user.migration.token": owner.Token, "user.migration.uuid": owner.InstanceUUID}
			}

			dev := map[string]string{"type": "disk", "pool": "pool", "source": "data", "dependent": fmt.Sprint(tc.dependent)}
			if tc.marked {
				dev["user.migration_source"] = "disk"
				c.vm.Devices["disk1"] = dev
			} else {
				c.vm.ExpandedDevices = map[string]map[string]string{"disk1": dev}
			}

			config := map[string]string{}
			if tc.volume == "owned" {
				config[ownerKey] = owner.ID
			} else if tc.volume != "" {
				config[ownerKey] = tc.volume
			}

			c.volumes[key] = config
			if tc.dependent {
				c.afterDelete = func() { delete(c.volumes, key) }
			}

			err := tgt.CleanupVM(t.Context(), "vm", owner, false)
			if tc.refuse {
				require.ErrorIs(t, err, ErrOwnershipRefused)
				require.Equal(t, []string{"get " + key}, c.calls)
				require.NotContains(t, err.Error(), owner.ID)
				require.NotContains(t, err.Error(), owner.Token)
				return
			}

			require.NoError(t, err)
			want := []string{"get " + key, "stop", "get " + key, "delete"}
			if tc.marked || tc.dependent {
				want = append(want, "get "+key)
			}

			if !tc.dependent {
				want = append(want, "remove "+key)
			}

			require.Equal(t, want, c.calls)
			require.Empty(t, c.volumes)
		})
	}
}

func TestCleanupReplacedVolume(t *testing.T) {
	tgt, c, _, owner := newOwnerTest(t)
	const key = "project/member/pool/custom/data"
	c.vm.Devices["disk1"] = map[string]string{"type": "disk", "pool": "pool", "source": "data", "user.migration_source": "disk"}
	c.volumes[key] = map[string]string{ownerKey: owner.ID}
	c.afterDelete = func() { c.volumes[key] = map[string]string{ownerKey: "replacement"} }
	err := tgt.CleanupVM(t.Context(), "vm", owner, false)
	require.ErrorIs(t, err, ErrOwnershipRefused)
	require.Equal(t, CleanupRetry, CleanupOutcome(err))
	require.Equal(t, []string{"get " + key, "stop", "get " + key, "delete", "get " + key}, c.calls)
	require.Equal(t, "replacement", c.volumes[key][ownerKey])
}

func TestCleanupVMRechecksAfterStop(t *testing.T) {
	tgt, c, _, owner := newOwnerTest(t)
	c.replaceAt = 2

	err := tgt.CleanupVM(t.Context(), "vm", owner, false)
	require.ErrorIs(t, err, ErrOwnershipRefused)
	require.Equal(t, []string{"stop"}, c.calls)
	require.NotNil(t, c.vm)
	require.Equal(t, "replacement", c.vm.Config[ownerKey])
}

func TestCleanupDependentVolumeAttachedDuringStop(t *testing.T) {
	const key = "project/other/pool/custom/data"
	for _, fromProfile := range []bool{false, true} {
		tgt, c, _, owner := newOwnerTest(t)
		c.volumes[key] = map[string]string{ownerKey: "foreign"}
		c.afterStop = func() {
			c.vm.Location = "other"
			dev := map[string]string{"type": "disk", "pool": "pool", "source": "data", "dependent": "true"}
			if fromProfile {
				c.vm.ExpandedDevices = map[string]map[string]string{"disk1": dev}
			} else {
				c.vm.Devices["disk1"] = dev
			}
		}

		err := tgt.CleanupVM(t.Context(), "vm", owner, false)
		require.ErrorIs(t, err, ErrOwnershipRefused)
		require.Equal(t, CleanupUncertain, CleanupOutcome(err))
		require.Equal(t, []string{"stop", "get " + key}, c.calls)
		require.NotNil(t, c.vm)
	}
}

func TestCleanupMissingVolume(t *testing.T) {
	tgt, c, _, owner := newOwnerTest(t)
	const key = "project/member/pool/custom/data"
	c.vm.Devices["disk1"] = map[string]string{"type": "disk", "pool": "pool", "source": "data", "user.migration_source": "disk"}

	require.NoError(t, tgt.CleanupVM(t.Context(), "vm", owner, false))
	require.Equal(t, []string{"get " + key, "stop", "get " + key, "delete"}, c.calls)
	require.Nil(t, c.vm)
}

func TestCleanupMissingDependentVolumeRefused(t *testing.T) {
	tgt, c, _, owner := newOwnerTest(t)
	c.vm.Devices["disk1"] = map[string]string{"type": "disk", "pool": "pool", "source": "data", "dependent": "true", "user.migration_source": "disk"}

	err := tgt.CleanupVM(t.Context(), "vm", owner, false)
	require.ErrorIs(t, err, ErrOwnershipRefused)
	require.NotContains(t, c.calls, "stop")
	require.NotContains(t, c.calls, "delete")
	require.NotNil(t, c.vm)
}

const (
	partialA  = "project/member/data/custom/vm-disk1"
	partialB  = "project/member/data/custom/vm-disk2"
	partialVM = "project/member/os/virtual-machine/vm"
)

func newPartialDeleteTest(t *testing.T) (*InternalIncusTarget, *testIncus, Owner) {
	t.Helper()
	tgt, c, _, owner := newOwnerTest(t)
	c.vm.Status = "Stopped"
	c.vm.Devices["disk1"] = map[string]string{"type": "disk", "pool": "data", "source": "vm-disk1", "dependent": "true", "user.migration_source": "a"}
	c.vm.ExpandedDevices = map[string]map[string]string{
		"root":  {"type": "disk", "path": "/", "pool": "os"},
		"disk2": {"type": "disk", "pool": "data", "source": "custom/vm-disk2", "dependent": "true", "user.migration_source": "b"},
	}

	c.volumes[partialB] = map[string]string{ownerKey: owner.ID}
	c.clustered = true
	c.pools = []incusAPI.StoragePool{{Name: "data", Driver: "zfs"}}
	c.drivers = clusterDrivers()
	return tgt, c, owner
}

func (c *testIncus) mutations() []string {
	return slices.DeleteFunc(slices.Clone(c.calls), func(call string) bool { return strings.HasPrefix(call, "get ") })
}

func TestCleanupPartialDelete(t *testing.T) {
	for _, marked := range []bool{true, false} {
		t.Run(fmt.Sprintf("marked=%t", marked), func(t *testing.T) {
			tgt, c, owner := newPartialDeleteTest(t)
			if !marked {
				delete(c.vm.ExpandedDevices["disk2"], "user.migration_source")
			}

			require.NoError(t, tgt.CleanupVM(t.Context(), "vm", owner, true))
			require.Nil(t, c.vm)
			require.Empty(t, c.volumes)
			require.Len(t, c.calls, 9)
			reads := []string{"get " + partialA, "get " + partialB, "get " + partialVM}
			require.ElementsMatch(t, reads, c.calls[:3])
			require.ElementsMatch(t, reads, c.calls[3:6])
			require.Equal(t, []string{"delete", "get " + partialB, "remove " + partialB}, c.calls[6:])
		})
	}
}

func TestCleanupFirstDependentFailure(t *testing.T) {
	tgt, c, owner := newPartialDeleteTest(t)
	c.volumes[partialA] = map[string]string{ownerKey: owner.ID}
	delete(c.vm.ExpandedDevices["disk2"], "user.migration_source")

	require.NoError(t, tgt.CleanupVM(t.Context(), "vm", owner, false))
	changes := c.mutations()
	require.Len(t, changes, 3)
	require.Equal(t, "delete", changes[0])
	require.ElementsMatch(t, []string{"remove " + partialA, "remove " + partialB}, changes[1:])
	require.Empty(t, c.volumes)
}

func TestCleanupPartialDeleteRefused(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*testIncus, Owner)
	}{
		{"VM volume present", func(c *testIncus, _ Owner) { c.volumes[partialVM] = map[string]string{} }},
		{"A replaced", func(c *testIncus, _ Owner) { c.volumes[partialA] = map[string]string{ownerKey: "other"} }},
		{"foreign B", func(c *testIncus, _ Owner) { c.volumes[partialB][ownerKey] = "other" }},
		{"legacy B", func(c *testIncus, _ Owner) { delete(c.volumes[partialB], ownerKey) }},
		{"foreign marked disk", func(c *testIncus, _ Owner) {
			delete(c.vm.ExpandedDevices["disk2"], "dependent")
			c.volumes[partialB][ownerKey] = "other"
		}},
		{"legacy VM", func(c *testIncus, owner Owner) {
			c.vm.Config = map[string]string{"user.migration.token": owner.Token, "user.migration.uuid": owner.InstanceUUID}
		}},
		{"running", func(c *testIncus, _ Owner) { c.vm.Status = "Running" }},
		{"frozen", func(c *testIncus, _ Owner) { c.vm.Status = "Frozen" }},
		{"no worker", func(c *testIncus, _ Owner) { delete(c.vm.Devices, util.WorkerDevice(c.vm.Architecture)) }},
		{"no root", func(c *testIncus, _ Owner) {
			delete(c.vm.Devices, "root")
			delete(c.vm.ExpandedDevices, "root")
		}},
		{"no pool", func(c *testIncus, _ Owner) { delete(c.vm.ExpandedDevices["root"], "pool") }},
		{"two roots", func(c *testIncus, _ Owner) { c.vm.Devices["second"] = c.vm.ExpandedDevices["root"] }},
	} {
		for _, read := range []int{1, 2} {
			t.Run(fmt.Sprintf("%s/read%d", tc.name, read), func(t *testing.T) {
				tgt, c, owner := newPartialDeleteTest(t)
				if read == 1 {
					tc.change(c, owner)
				} else {
					c.onRecheck = func() { tc.change(c, owner) }
				}

				err := tgt.CleanupVM(t.Context(), "vm", owner, true)
				require.ErrorIs(t, err, ErrOwnershipRefused)
				require.Equal(t, CleanupUncertain, CleanupOutcome(err))
				require.Equal(t, read, c.reads)
				require.Empty(t, c.mutations())
				require.NotNil(t, c.vm)
			})
		}
	}
}

func TestCleanupPartialDeleteErrors(t *testing.T) {
	tgt, c, owner := newPartialDeleteTest(t)
	c.vmVolumeErr = incusAPI.StatusErrorf(http.StatusInternalServerError, "read failed")
	err := tgt.CleanupVM(t.Context(), "vm", owner, true)
	require.True(t, incusAPI.StatusErrorCheck(err, http.StatusInternalServerError))
	require.Equal(t, CleanupRetry, CleanupOutcome(err))
	require.Empty(t, c.mutations())

	c.vmVolumeErr = nil
	c.deleteErr = errors.New("instance delete failed")
	err = tgt.CleanupVM(t.Context(), "vm", owner, true)
	require.ErrorIs(t, err, c.deleteErr)
	require.Equal(t, CleanupRetry, CleanupOutcome(err))
	require.Equal(t, []string{"delete"}, c.mutations())
	require.NotNil(t, c.vm)
	require.Contains(t, c.volumes, partialB)
}

func TestCleanupBusyDependent(t *testing.T) {
	tgt, c, owner := newPartialDeleteTest(t)
	c.volumeDelErr = errors.New("busy")
	err := tgt.CleanupVM(t.Context(), "vm", owner, true)
	var cleanupErr *VolumeCleanupError
	require.ErrorAs(t, err, &cleanupErr)
	require.ErrorIs(t, err, c.volumeDelErr)
	require.Equal(t, CleanupRetry, CleanupOutcome(err))
	require.Nil(t, c.vm)
	require.Equal(t, []string{"delete", "remove " + partialB}, c.mutations())
	require.Contains(t, c.volumes, partialB)

	c.calls = nil
	c.member = ""
	c.volumeDelErr = nil
	require.NoError(t, tgt.CleanupVM(t.Context(), "vm", owner, true))
	require.Empty(t, c.volumes)
	require.NoError(t, tgt.CleanupVM(t.Context(), "vm", owner, true))
	require.Equal(t, []string{"get " + partialB, "remove " + partialB}, c.calls)
}

func TestCleanupAbsentVM(t *testing.T) {
	t.Run("gone at recheck", func(t *testing.T) {
		tgt, c, owner := newPartialDeleteTest(t)
		const extra = "project/other/data/custom/unattached"
		c.volumes[extra] = map[string]string{ownerKey: owner.ID}
		c.onRecheck = func() {
			c.vm = nil
			c.member = ""
		}

		require.NoError(t, tgt.CleanupVM(t.Context(), "vm", owner, true))
		require.ElementsMatch(t, []string{"remove " + partialB, "remove " + extra}, c.mutations())
		require.Empty(t, c.volumes)
	})

	t.Run("incomplete inventory", func(t *testing.T) {
		tgt, c, owner := newPartialDeleteTest(t)
		c.vm = nil
		c.drivers = nil
		err := tgt.CleanupVM(t.Context(), "vm", owner, false)
		require.ErrorIs(t, err, ErrInspectionIncomplete)
		require.Equal(t, CleanupRetry, CleanupOutcome(err))
		require.Empty(t, c.mutations())
	})

	t.Run("owner changed after listing", func(t *testing.T) {
		// The changed volume is no longer this owner's duty: it stays, the other owned volume is still deleted, and
		// the pass succeeds.
		tgt, c, owner := newPartialDeleteTest(t)
		const other = "project/member/data/custom/vm-disk3"
		c.vm = nil
		c.volumes[other] = map[string]string{ownerKey: owner.ID}
		c.afterList = func() { c.volumes[partialB][ownerKey] = "other" }
		require.NoError(t, tgt.CleanupVM(t.Context(), "vm", owner, false))
		require.Equal(t, []string{"remove " + other}, c.mutations())
		require.Equal(t, "other", c.volumes[partialB][ownerKey])
	})

	t.Run("failed delete does not stop the others", func(t *testing.T) {
		tgt, c, owner := newPartialDeleteTest(t)
		const other = "project/member/data/custom/vm-disk3"
		c.vm = nil
		c.volumes[other] = map[string]string{ownerKey: owner.ID}
		c.volumeDelErr = errors.New("dataset is busy")
		err := tgt.CleanupVM(t.Context(), "vm", owner, false)
		var cleanupErr *VolumeCleanupError
		require.ErrorAs(t, err, &cleanupErr)
		require.ErrorIs(t, err, c.volumeDelErr)
		require.Equal(t, CleanupRetry, CleanupOutcome(err))
		require.ElementsMatch(t, []string{"remove " + partialB, "remove " + other}, c.mutations())
	})

	t.Run("owner without identity", func(t *testing.T) {
		tgt, c, _ := newPartialDeleteTest(t)
		c.vm = nil
		require.NoError(t, tgt.CleanupVM(t.Context(), "vm", Owner{}, false))
		require.Empty(t, c.calls)
		require.Contains(t, c.volumes, partialB)
	})
}

func TestCleanupCreationVolumes(t *testing.T) {
	tgt, c, q, owner := newOwnerTest(t)
	ctx := t.Context()
	inst := migration.Instance{UUID: q.InstanceUUID}
	inst.Properties.Name = "source"
	inst.Overrides.Name = "renamed"
	q.Placement.StoragePools = map[string]string{"root": "root", "skip": "unused", "data": "fast"}
	require.NoError(t, tgt.CleanupCreationVolumes(ctx, inst, q.Placement, owner, "member"))

	inst.Properties.Disks = []api.InstancePropertiesDisk{
		{Name: "root", Supported: true},
		{Name: "skip"},
		{Name: "data", Supported: true},
	}

	const key = "project/member/fast/custom/renamed-disk2"
	c.volumes[key] = map[string]string{ownerKey: owner.ID}
	require.NoError(t, tgt.CleanupCreationVolumes(ctx, inst, q.Placement, owner, "member"))
	require.Empty(t, c.volumes)
	require.NoError(t, tgt.CleanupCreationVolumes(ctx, inst, q.Placement, owner, "member"))
	require.Equal(t, []string{"get " + key, "remove " + key, "get " + key}, c.calls)
}

func TestCleanupCreationVolumesRefusal(t *testing.T) {
	for _, config := range []map[string]string{{ownerKey: "foreign"}, {ownerKey: ""}, {}} {
		tgt, c, q, owner := newOwnerTest(t)
		c.vm.Config = map[string]string{"user.migration.token": owner.Token, "user.migration.uuid": owner.InstanceUUID}
		require.NoError(t, tgt.CleanupVM(t.Context(), "vm", owner, false))
		require.Nil(t, c.vm)
		c.calls = nil

		inst := migration.Instance{UUID: q.InstanceUUID}
		inst.Properties.Name = "vm"
		inst.Properties.Disks = []api.InstancePropertiesDisk{
			{Name: "root", Supported: true},
			{Name: "first", Supported: true},
			{Name: "second", Supported: true},
			{Name: "last", Supported: true},
		}

		q.Placement.StoragePools = map[string]string{"first": "a", "second": "b", "last": "c"}
		const (
			first  = "project/member/a/custom/vm-disk1"
			second = "project/member/b/custom/vm-disk2"
		)
		c.volumes[first] = map[string]string{ownerKey: owner.ID}
		c.volumes[second] = config
		err := tgt.CleanupCreationVolumes(t.Context(), inst, q.Placement, owner, "member")
		require.ErrorIs(t, err, ErrOwnershipRefused)
		require.Equal(t, []string{"get " + first, "remove " + first, "get " + second}, c.calls)
		require.NotContains(t, c.volumes, first)
		require.Contains(t, c.volumes, second)
	}
}

func TestCleanupCreationVolumesErrors(t *testing.T) {
	tgt, c, q, owner := newOwnerTest(t)
	inst := migration.Instance{UUID: q.InstanceUUID}
	inst.Properties.Name = "vm"
	inst.Properties.Disks = []api.InstancePropertiesDisk{{Name: "root"}, {Name: "data", Supported: true}}
	q.Placement.StoragePools = map[string]string{"data": "pool"}
	const key = "project//pool/custom/vm-disk1"
	c.volumes[key] = map[string]string{ownerKey: owner.ID}
	sweep := func(ctx context.Context) error {
		return tgt.CleanupCreationVolumes(ctx, inst, q.Placement, owner, "")
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, sweep(ctx), context.Canceled)
	require.Empty(t, c.calls)

	c.volumeGetErr = errors.New("read failed")
	require.ErrorIs(t, sweep(t.Context()), c.volumeGetErr)
	require.Equal(t, []string{"get " + key}, c.calls)
	c.volumeGetErr = nil
	c.volumeDelErr = errors.New("delete failed")
	require.ErrorIs(t, sweep(t.Context()), c.volumeDelErr)
	require.Contains(t, c.volumes, key)
	c.volumeDelErr = incusAPI.StatusErrorf(http.StatusNotFound, "Already deleted")
	require.NoError(t, sweep(t.Context()))
	require.Equal(t, []string{"get " + key, "get " + key, "remove " + key, "get " + key, "remove " + key}, c.calls)
}

func TestCheckVMEmptyOwnerIdentity(t *testing.T) {
	// An empty expected owner never matches an empty owner key.
	_, err := Owner{}.CheckVM(map[string]string{ownerKey: ""}, "clean up", "vm", "project", "target")
	require.ErrorIs(t, err, ErrOwnershipRefused)

	_, err = Owner{}.CheckVM(map[string]string{}, "clean up", "vm", "project", "target")
	require.ErrorIs(t, err, ErrOwnershipRefused)
}
