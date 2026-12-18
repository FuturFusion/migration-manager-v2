package target

import (
	"context"
	"errors"
	"maps"
	"net/http"
	"slices"
	"testing"

	"github.com/google/uuid"
	incus "github.com/lxc/incus/v7/client"
	incusAPI "github.com/lxc/incus/v7/shared/api"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// errMemberDown is the error of a read or a delete on a cluster member that is down.
var errMemberDown = errors.New("member unreachable")

// volumeRecord is one stored volume of the fake target. member is where the volume lives ("" on a shared pool or a
// single server); location is what the volume list reports for it.
type volumeRecord struct {
	project  string
	member   string
	pool     string
	kind     string
	name     string
	location string
	config   map[string]string
}

// volumeState is the state that every client view of one fake target shares.
type volumeState struct {
	clustered bool
	drivers   []incusAPI.ServerStorageDriverInfo
	pools     []incusAPI.StoragePool
	records   []*volumeRecord
	down      map[string]bool
	poolsErr  error
	serverErr error
	listErr   map[string]error
	getErr    error
	deleteErr error
	afterRead func(op string)
	calls     []string
}

// volumeIncus is a client view of the fake target. UseProject and UseTarget return copies, so a targeted view never
// changes another view.
type volumeIncus struct {
	incus.InstanceServer
	state   *volumeState
	project string
	member  string
}

func (c *volumeIncus) UseProject(project string) incus.InstanceServer {
	view := *c
	view.project = project
	return &view
}

func (c *volumeIncus) UseTarget(member string) incus.InstanceServer {
	view := *c
	view.member = member
	return &view
}

func (c *volumeIncus) route() string {
	if c.member == "" {
		return "-"
	}

	return c.member
}

// read records a read; the returned function runs the read hook, after the read has its result.
func (c *volumeIncus) read(op string) func() {
	c.state.calls = append(c.state.calls, op)
	return func() {
		if c.state.afterRead != nil {
			c.state.afterRead(op)
		}
	}
}

func (c *volumeIncus) IsClustered() bool {
	return c.state.clustered
}

func (c *volumeIncus) GetServer() (*incusAPI.Server, string, error) {
	done := c.read("server " + c.route())
	defer done()
	if c.state.serverErr != nil {
		return nil, "", c.state.serverErr
	}

	server := &incusAPI.Server{}
	server.Environment.StorageSupportedDrivers = slices.Clone(c.state.drivers)
	return server, "", nil
}

func (c *volumeIncus) GetStoragePools() ([]incusAPI.StoragePool, error) {
	done := c.read("pools " + c.route())
	defer done()
	if c.state.poolsErr != nil {
		return nil, c.state.poolsErr
	}

	return slices.Clone(c.state.pools), nil
}

func (c *volumeIncus) GetStoragePoolVolumes(pool string) ([]incusAPI.StorageVolume, error) {
	done := c.read("list " + c.route() + "/" + pool)
	defer done()
	err := c.state.listErr[pool]
	if err != nil {
		return nil, err
	}

	volumes := []incusAPI.StorageVolume{}
	for _, record := range c.state.records {
		if record.project != c.project || record.pool != pool {
			continue
		}

		vol := incusAPI.StorageVolume{Name: record.name, Type: record.kind, Location: record.location}
		vol.Config = maps.Clone(record.config)
		volumes = append(volumes, vol)
	}

	return volumes, nil
}

func (c *volumeIncus) find(pool string, kind string, name string) *volumeRecord {
	for _, record := range c.state.records {
		if record.project == c.project && record.member == c.member && record.pool == pool && record.kind == kind && record.name == name {
			return record
		}
	}

	return nil
}

func (c *volumeIncus) GetStoragePoolVolume(pool string, kind string, name string) (*incusAPI.StorageVolume, string, error) {
	done := c.read("get " + c.route() + "/" + pool + "/" + name)
	defer done()
	if c.state.down[c.member] {
		return nil, "", errMemberDown
	}

	if c.state.getErr != nil {
		return nil, "", c.state.getErr
	}

	record := c.find(pool, kind, name)
	if record == nil {
		return nil, "", incusAPI.StatusErrorf(http.StatusNotFound, "Storage volume not found")
	}

	vol := &incusAPI.StorageVolume{Name: record.name, Type: record.kind}
	vol.Config = maps.Clone(record.config)
	return vol, "", nil
}

func (c *volumeIncus) DeleteStoragePoolVolume(pool string, kind string, name string) error {
	c.state.calls = append(c.state.calls, "delete "+c.route()+"/"+pool+"/"+name)
	if c.state.down[c.member] {
		return errMemberDown
	}

	if c.state.deleteErr != nil {
		return c.state.deleteErr
	}

	record := c.find(pool, kind, name)
	if record == nil {
		return incusAPI.StatusErrorf(http.StatusNotFound, "Storage volume not found")
	}

	c.state.records = slices.DeleteFunc(c.state.records, func(r *volumeRecord) bool { return r == record })
	return nil
}

func newVolumeTest(t *testing.T, state *volumeState) (*InternalIncusTarget, Owner) {
	t.Helper()
	q := migration.QueueEntry{SecretToken: uuid.New(), InstanceUUID: uuid.New()}
	owner, err := OwnerOf(q)
	require.NoError(t, err)

	tgt := &InternalIncusTarget{incusClient: &volumeIncus{state: state}}
	tgt.Name = "target"
	tgt.TargetType = api.TARGETTYPE_INCUS
	tgt.version = "7.0.0"
	tgt.isConnected = true
	require.NoError(t, tgt.SetProject("project"))
	state.calls = []string{}
	return tgt, owner
}

func clusterDrivers() []incusAPI.ServerStorageDriverInfo {
	return []incusAPI.ServerStorageDriverInfo{
		{Name: "zfs", Remote: false},
		{Name: "lvmcluster", Remote: true},
		{Name: "ceph", Remote: true},
	}
}

func ownedRecord(owner Owner, member string, pool string, name string) *volumeRecord {
	return &volumeRecord{project: "project", member: member, pool: pool, kind: "custom", name: name, location: member, config: map[string]string{ownerKey: owner.ID}}
}

func TestFindOwnedVolumes(t *testing.T) {
	// The first entry of a driver decides; a later conflicting entry is ignored.
	drivers := append(clusterDrivers(), incusAPI.ServerStorageDriverInfo{Name: "zfs", Remote: true})
	state := &volumeState{clustered: true, drivers: drivers}
	state.pools = []incusAPI.StoragePool{
		{Name: "zz", Driver: "lvmcluster", Status: "Created"},
		{Name: "local", Driver: "zfs", Status: "Errored"},
		{Name: "aa", Driver: "zfs", Status: "Pending"},
	}

	tgt, owner := newVolumeTest(t, state)
	shared := ownedRecord(owner, "", "zz", "x-disk2")
	shared.location = "m9"
	nonBlock := ownedRecord(owner, "m1", "aa", "other")
	nonBlock.config["block.filesystem"] = "ext4"
	state.records = []*volumeRecord{
		ownedRecord(owner, "m2", "local", "vm-disk1"),
		ownedRecord(owner, "m1", "local", "vm-disk1"),
		shared,
		nonBlock,
		ownedRecord(owner, "m1", "local", "a-first"),
		{project: "project", member: "m1", pool: "local", kind: "custom", name: "nil-config", location: "m1"},
		{project: "project", member: "m1", pool: "local", kind: "custom", name: "unmarked", config: map[string]string{}},
	}

	found, err := tgt.FindOwnedVolumes(t.Context(), owner)
	require.NoError(t, err)
	require.Equal(t, []OwnedVolume{
		{Pool: "aa", Location: "m1", Name: "other"},
		{Pool: "local", Location: "m1", Name: "a-first"},
		{Pool: "local", Location: "m1", Name: "vm-disk1"},
		{Pool: "local", Location: "m2", Name: "vm-disk1"},
		{Pool: "zz", Location: "", Name: "x-disk2"},
	}, found)

	// Every list read is untargeted: the cluster-wide list holds the volumes of every member.
	require.Equal(t, []string{"pools -", "server -", "list -/zz", "list -/local", "list -/aa"}, state.calls)
}

func TestFindOwnedVolumesStandalone(t *testing.T) {
	// On a single server Incus reports the local member name ("none"); it must not become a target.
	state := &volumeState{pools: []incusAPI.StoragePool{{Name: "pool", Driver: "zfs"}}}
	tgt, owner := newVolumeTest(t, state)
	record := ownedRecord(owner, "", "pool", "vm-disk1")
	record.location = "none"
	state.records = []*volumeRecord{record}

	found, err := tgt.FindOwnedVolumes(t.Context(), owner)
	require.NoError(t, err)
	require.Equal(t, []OwnedVolume{{Pool: "pool", Name: "vm-disk1"}}, found)
	require.Equal(t, []string{"pools -", "list -/pool"}, state.calls)

	require.NoError(t, tgt.DeleteOwnedVolume(t.Context(), owner, found[0]))
	require.Empty(t, state.records)
}

func TestFindOwnedVolumesEmpty(t *testing.T) {
	state := &volumeState{clustered: true, drivers: clusterDrivers()}
	tgt, owner := newVolumeTest(t, state)

	found, err := tgt.FindOwnedVolumes(t.Context(), owner)
	require.NoError(t, err)
	require.Empty(t, found)
	require.Equal(t, []string{"pools -"}, state.calls)
}

func TestFindOwnedVolumesScope(t *testing.T) {
	state := &volumeState{clustered: true, drivers: clusterDrivers(), pools: []incusAPI.StoragePool{{Name: "local", Driver: "zfs"}}}
	tgt, owner := newVolumeTest(t, state)

	mine := ownedRecord(owner, "m1", "local", "mine")
	foreign := ownedRecord(owner, "m1", "local", "foreign")
	foreign.config[ownerKey] = "v1:foreign"
	empty := ownedRecord(owner, "m1", "local", "empty")
	empty.config[ownerKey] = ""
	legacy := ownedRecord(owner, "m1", "local", "legacy")
	legacy.config = map[string]string{"user.migration.token": owner.Token, "user.migration.uuid": owner.InstanceUUID}
	otherProject := ownedRecord(owner, "m1", "local", "elsewhere")
	otherProject.project = "other"
	vmVolume := ownedRecord(owner, "m1", "local", "vm-root")
	vmVolume.kind = "virtual-machine"
	snapshot := ownedRecord(owner, "m1", "local", "mine/snap0")
	state.records = []*volumeRecord{mine, foreign, empty, legacy, otherProject, vmVolume, snapshot}

	found, err := tgt.FindOwnedVolumes(t.Context(), owner)
	require.NoError(t, err)
	require.Equal(t, []OwnedVolume{{Pool: "local", Location: "m1", Name: "mine"}}, found)
}

func TestFindOwnedVolumesIncomplete(t *testing.T) {
	boom := errors.New("boom")
	notFound := incusAPI.StatusErrorf(http.StatusNotFound, "Storage pool not found")
	tests := []struct {
		name  string
		cause error
		last  string
		setup func(state *volumeState, owner Owner)
	}{
		{name: "pool list error", cause: boom, last: "pools -", setup: func(state *volumeState, _ Owner) { state.poolsErr = boom }},
		{name: "server error", cause: boom, last: "server -", setup: func(state *volumeState, _ Owner) { state.serverErr = boom }},
		{name: "unknown driver", last: "list -/first", setup: func(state *volumeState, _ Owner) { state.pools[1].Driver = "mystery" }},
		{name: "second pool list error after a match", cause: boom, last: "list -/second", setup: func(state *volumeState, _ Owner) { state.listErr = map[string]error{"second": boom} }},
		{name: "volume list not found", cause: notFound, last: "list -/first", setup: func(state *volumeState, _ Owner) {
			state.listErr = map[string]error{"first": notFound}
		}},
		{name: "local volume without a member", last: "list -/second", setup: func(state *volumeState, owner Owner) {
			record := ownedRecord(owner, "m1", "second", "lost")
			record.location = ""
			state.records = append(state.records, record)
		}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			state := &volumeState{clustered: true, drivers: clusterDrivers()}
			state.pools = []incusAPI.StoragePool{{Name: "first", Driver: "zfs"}, {Name: "second", Driver: "zfs"}}
			tgt, owner := newVolumeTest(t, state)
			state.records = []*volumeRecord{ownedRecord(owner, "m1", "first", "vm-disk1")}
			tc.setup(state, owner)

			found, err := tgt.FindOwnedVolumes(t.Context(), owner)
			require.ErrorIs(t, err, ErrInspectionIncomplete)
			require.Nil(t, found)
			if tc.cause != nil {
				require.ErrorIs(t, err, tc.cause)
			}

			require.Equal(t, tc.last, state.calls[len(state.calls)-1])
		})
	}
}

func TestOwnedVolumesGuards(t *testing.T) {
	newState := func() *volumeState {
		return &volumeState{clustered: true, drivers: clusterDrivers(), pools: []incusAPI.StoragePool{{Name: "first", Driver: "zfs"}, {Name: "last", Driver: "zfs"}}}
	}

	t.Run("owner without identity", func(t *testing.T) {
		state := newState()
		tgt, owner := newVolumeTest(t, state)
		record := ownedRecord(owner, "m1", "first", "vm-disk1")
		state.records = []*volumeRecord{record}

		found, err := tgt.FindOwnedVolumes(t.Context(), Owner{})
		require.ErrorIs(t, err, errOwnerWithoutIdentity)
		require.NotErrorIs(t, err, ErrInspectionIncomplete)
		require.Nil(t, found)

		err = tgt.DeleteOwnedVolume(t.Context(), Owner{Token: owner.Token, InstanceUUID: owner.InstanceUUID}, OwnedVolume{Pool: "first", Location: "m1", Name: "vm-disk1"})
		require.ErrorIs(t, err, errOwnerWithoutIdentity)
		require.NotErrorIs(t, err, ErrOwnershipRefused)
		require.Empty(t, state.calls)
		require.Len(t, state.records, 1)
	})

	t.Run("cancelled before", func(t *testing.T) {
		state := newState()
		tgt, owner := newVolumeTest(t, state)
		state.records = []*volumeRecord{ownedRecord(owner, "m1", "first", "vm-disk1")}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		found, err := tgt.FindOwnedVolumes(ctx, owner)
		require.Same(t, context.Canceled, err)
		require.NotErrorIs(t, err, ErrInspectionIncomplete)
		require.Nil(t, found)

		err = tgt.DeleteOwnedVolume(ctx, owner, OwnedVolume{Pool: "first", Location: "m1", Name: "vm-disk1"})
		require.Same(t, context.Canceled, err)
		require.Empty(t, state.calls)
		require.Len(t, state.records, 1)
	})

	for _, at := range []string{"pools -", "server -", "list -/first", "list -/last"} {
		t.Run("cancelled during "+at, func(t *testing.T) {
			state := newState()
			tgt, owner := newVolumeTest(t, state)
			state.records = []*volumeRecord{ownedRecord(owner, "m1", "first", "vm-disk1")}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			state.afterRead = func(op string) {
				if op == at {
					cancel()
				}
			}

			found, err := tgt.FindOwnedVolumes(ctx, owner)
			require.Same(t, context.Canceled, err)
			require.NotErrorIs(t, err, ErrInspectionIncomplete)
			require.Nil(t, found)
			require.Equal(t, at, state.calls[len(state.calls)-1])
		})
	}

	t.Run("cancelled during a failed read", func(t *testing.T) {
		state := newState()
		tgt, owner := newVolumeTest(t, state)
		state.listErr = map[string]error{"first": errors.New("boom")}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		state.afterRead = func(op string) {
			if op == "list -/first" {
				cancel()
			}
		}

		// The cancel takes precedence over the failed read: it is not an incomplete inspection.
		found, err := tgt.FindOwnedVolumes(ctx, owner)
		require.Same(t, context.Canceled, err)
		require.Nil(t, found)
	})

	t.Run("cancelled during the recheck", func(t *testing.T) {
		state := newState()
		tgt, owner := newVolumeTest(t, state)
		state.records = []*volumeRecord{ownedRecord(owner, "m1", "first", "vm-disk1")}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		state.afterRead = func(op string) {
			if op == "get m1/first/vm-disk1" {
				cancel()
			}
		}

		err := tgt.DeleteOwnedVolume(ctx, owner, OwnedVolume{Pool: "first", Location: "m1", Name: "vm-disk1"})
		require.Same(t, context.Canceled, err)
		require.Equal(t, []string{"get m1/first/vm-disk1"}, state.calls)
		require.Len(t, state.records, 1)
	})
}

func TestDeleteOwnedVolumeRouting(t *testing.T) {
	state := &volumeState{clustered: true, drivers: clusterDrivers()}
	state.pools = []incusAPI.StoragePool{{Name: "local", Driver: "zfs"}, {Name: "shared", Driver: "ceph"}}
	tgt, owner := newVolumeTest(t, state)
	state.records = []*volumeRecord{
		ownedRecord(owner, "m1", "local", "vm-disk1"),
		ownedRecord(owner, "m2", "local", "vm-disk1"),
		ownedRecord(owner, "", "shared", "vm-disk2"),
	}

	state.records[2].location = "m9"

	found, err := tgt.FindOwnedVolumes(t.Context(), owner)
	require.NoError(t, err)
	require.Len(t, found, 3)

	state.calls = []string{}
	require.NoError(t, tgt.DeleteOwnedVolume(t.Context(), owner, found[1]))
	require.Equal(t, []string{"get m2/local/vm-disk1", "delete m2/local/vm-disk1"}, state.calls)
	require.Len(t, state.records, 2)
	require.Equal(t, "m1", state.records[0].member)

	state.calls = []string{}
	require.NoError(t, tgt.DeleteOwnedVolume(t.Context(), owner, found[0]))
	require.Equal(t, []string{"get m1/local/vm-disk1", "delete m1/local/vm-disk1"}, state.calls)

	state.calls = []string{}
	require.NoError(t, tgt.DeleteOwnedVolume(t.Context(), owner, found[2]))
	require.Equal(t, []string{"get -/shared/vm-disk2", "delete -/shared/vm-disk2"}, state.calls)
	require.Empty(t, state.records)

	// The base client stays untargeted after a targeted delete.
	state.calls = []string{}
	_, err = tgt.FindOwnedVolumes(t.Context(), owner)
	require.NoError(t, err)
	require.Equal(t, []string{"pools -", "server -", "list -/local", "list -/shared"}, state.calls)
}

func TestDeleteOwnedVolumeRecheck(t *testing.T) {
	tests := []struct {
		name   string
		change func(config map[string]string, owner Owner)
	}{
		{name: "replaced", change: func(config map[string]string, owner Owner) { config[ownerKey] = "v1:other" }},
		{name: "removed", change: func(config map[string]string, owner Owner) { delete(config, ownerKey) }},
		{name: "emptied", change: func(config map[string]string, owner Owner) { config[ownerKey] = "" }},
		{name: "legacy", change: func(config map[string]string, owner Owner) {
			delete(config, ownerKey)
			config["user.migration.token"] = owner.Token
			config["user.migration.uuid"] = owner.InstanceUUID
		}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			state := &volumeState{clustered: true, drivers: clusterDrivers(), pools: []incusAPI.StoragePool{{Name: "local", Driver: "zfs"}}}
			tgt, owner := newVolumeTest(t, state)
			record := ownedRecord(owner, "m1", "local", "vm-disk1")
			state.records = []*volumeRecord{record}

			found, err := tgt.FindOwnedVolumes(t.Context(), owner)
			require.NoError(t, err)
			require.Len(t, found, 1)

			tc.change(record.config, owner)
			before := maps.Clone(record.config)
			state.calls = []string{}
			err = tgt.DeleteOwnedVolume(t.Context(), owner, found[0])
			require.ErrorIs(t, err, ErrOwnershipRefused)
			require.NotErrorIs(t, err, ErrInspectionIncomplete)
			require.Equal(t, before, record.config)
			require.Equal(t, []string{"get m1/local/vm-disk1"}, state.calls)
			require.Len(t, state.records, 1)
		})
	}
}

func TestDeleteOwnedVolumeErrors(t *testing.T) {
	vol := OwnedVolume{Pool: "local", Location: "m1", Name: "vm-disk1"}
	newCase := func(t *testing.T) (*InternalIncusTarget, Owner, *volumeState) {
		t.Helper()
		state := &volumeState{clustered: true, drivers: clusterDrivers()}
		tgt, owner := newVolumeTest(t, state)
		state.records = []*volumeRecord{ownedRecord(owner, "m1", "local", "vm-disk1")}
		return tgt, owner, state
	}

	t.Run("gone at the recheck", func(t *testing.T) {
		tgt, owner, state := newCase(t)
		state.records = nil
		require.NoError(t, tgt.DeleteOwnedVolume(t.Context(), owner, vol))
		require.Equal(t, []string{"get m1/local/vm-disk1"}, state.calls)
	})

	t.Run("gone at the delete", func(t *testing.T) {
		tgt, owner, state := newCase(t)
		state.afterRead = func(string) { state.records = nil }
		require.NoError(t, tgt.DeleteOwnedVolume(t.Context(), owner, vol))
		require.Equal(t, []string{"get m1/local/vm-disk1", "delete m1/local/vm-disk1"}, state.calls)
	})

	t.Run("read failure", func(t *testing.T) {
		tgt, owner, state := newCase(t)
		state.getErr = errors.New("read failed")
		err := tgt.DeleteOwnedVolume(t.Context(), owner, vol)
		require.ErrorIs(t, err, state.getErr)
		require.NotErrorIs(t, err, ErrOwnershipRefused)
		require.NotErrorIs(t, err, ErrInspectionIncomplete)
		require.Equal(t, []string{"get m1/local/vm-disk1"}, state.calls)
		require.Len(t, state.records, 1)
	})

	t.Run("in use", func(t *testing.T) {
		tgt, owner, state := newCase(t)
		state.deleteErr = incusAPI.StatusErrorf(http.StatusBadRequest, "Storage volume is still in use")
		err := tgt.DeleteOwnedVolume(t.Context(), owner, vol)
		require.ErrorIs(t, err, state.deleteErr)
		require.NotErrorIs(t, err, ErrOwnershipRefused)
		require.NotErrorIs(t, err, ErrInspectionIncomplete)
		require.Len(t, state.records, 1)
	})

	t.Run("conflict", func(t *testing.T) {
		tgt, owner, state := newCase(t)
		state.deleteErr = incusAPI.StatusErrorf(http.StatusConflict, "Storage volume is busy")
		err := tgt.DeleteOwnedVolume(t.Context(), owner, vol)
		require.ErrorIs(t, err, state.deleteErr)
		require.NotErrorIs(t, err, ErrOwnershipRefused)
		require.NotErrorIs(t, err, ErrInspectionIncomplete)
		require.Equal(t, []string{"get m1/local/vm-disk1", "delete m1/local/vm-disk1"}, state.calls)
		require.Len(t, state.records, 1)
	})
}

func TestOwnedVolumesDownMember(t *testing.T) {
	state := &volumeState{clustered: true, drivers: clusterDrivers(), pools: []incusAPI.StoragePool{{Name: "local", Driver: "zfs"}}}
	tgt, owner := newVolumeTest(t, state)
	state.records = []*volumeRecord{ownedRecord(owner, "m3", "local", "vm-disk1")}
	state.down = map[string]bool{"m3": true}

	// The list comes from the cluster database, so the volume of a down member is still found.
	found, err := tgt.FindOwnedVolumes(t.Context(), owner)
	require.NoError(t, err)
	require.Equal(t, []OwnedVolume{{Pool: "local", Location: "m3", Name: "vm-disk1"}}, found)

	state.calls = []string{}
	err = tgt.DeleteOwnedVolume(t.Context(), owner, found[0])
	require.ErrorIs(t, err, errMemberDown)
	require.NotErrorIs(t, err, ErrOwnershipRefused)
	require.NotErrorIs(t, err, ErrInspectionIncomplete)
	require.Equal(t, []string{"get m3/local/vm-disk1"}, state.calls)
	require.Len(t, state.records, 1)
}

func TestOwnedVolumesSetupVM(t *testing.T) {
	tests := []struct {
		name      string
		clustered bool
		driver    string
		remote    bool
		location  string
	}{
		{name: "local pool of a cluster", clustered: true, driver: "zfs", location: "member"},
		{name: "shared pool of a cluster", clustered: true, driver: "lvmcluster", remote: true},
		{name: "single server", driver: "zfs"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tgt, c, q, owner := newOwnerTest(t)
			inst := ownerTestInstance(q)
			inst.Properties.Disks = slices.Insert(inst.Properties.Disks, 2, api.InstancePropertiesDisk{Name: "gap", Capacity: 1024})
			q.Placement.StoragePools = map[string]string{"root": "pool", "one": "p1", "gap": "p1", "two": "p2"}
			def, err := tgt.CreateVMDefinition(inst, nil, q, "", "", api.MigrationNetworkPlacement{})
			require.NoError(t, err)
			c.vm.Name = def.Name
			c.vm.Config = maps.Clone(def.Config)
			c.created = map[string]incusAPI.StorageVolumesPost{}

			require.NoError(t, tgt.SetupVM(t.Context(), inst, def, q.Placement))

			// The producer: one owned custom block volume per supported extra disk, on the VM's member.
			first := "project/member/p1/custom/" + def.Name + "-disk1"
			third := "project/member/p2/custom/" + def.Name + "-disk3"
			require.ElementsMatch(t, []string{first, third}, slices.Collect(maps.Keys(c.volumes)))
			for _, key := range []string{first, third} {
				require.Equal(t, owner.ID, c.volumes[key][ownerKey])
				require.Equal(t, "custom", c.created[key].Type)
				require.Equal(t, "block", c.created[key].ContentType)
			}

			// The VM is gone; only its volumes stay. A shared or single-server volume belongs to no member.
			c.vm = nil
			c.member = ""
			c.clustered = tc.clustered
			c.pools = []incusAPI.StoragePool{{Name: "p1", Driver: tc.driver}, {Name: "p2", Driver: tc.driver}}
			c.drivers = []incusAPI.ServerStorageDriverInfo{{Name: tc.driver, Remote: tc.remote}}
			if tc.location == "" {
				rekeyed := map[string]map[string]string{}
				for key, config := range c.volumes {
					rekeyed[c.volumeKey(volumeKeyPart(key, 2), "custom", volumeKeyPart(key, 4))] = config
				}

				c.volumes = rekeyed

				// Incus reports no member for a shared pool, and the local member name on a single server.
				listed := ""
				if !tc.clustered {
					listed = "none"
				}

				c.listedLocation = &listed
			}

			found, err := tgt.FindOwnedVolumes(t.Context(), owner)
			require.NoError(t, err)
			require.Equal(t, []OwnedVolume{
				{Pool: "p1", Location: tc.location, Name: def.Name + "-disk1"},
				{Pool: "p2", Location: tc.location, Name: def.Name + "-disk3"},
			}, found)

			for _, vol := range found {
				require.NoError(t, tgt.DeleteOwnedVolume(t.Context(), owner, vol))
			}

			require.Empty(t, c.volumes)
			found, err = tgt.FindOwnedVolumes(t.Context(), owner)
			require.NoError(t, err)
			require.Empty(t, found)
		})
	}
}
