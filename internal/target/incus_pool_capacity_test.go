package target

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"
	"time"

	incus "github.com/lxc/incus/v7/client"
	incusAPI "github.com/lxc/incus/v7/shared/api"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// poolIncus is a fake Incus server for the pool reader. Every method that it does not override panics.
type poolIncus struct {
	incus.InstanceServer
	clustered  bool
	members    []incusAPI.ClusterMember
	membersErr error
	drivers    []incusAPI.ServerStorageDriverInfo
	pools      map[string]string
	poolConfig map[string]map[string]string
	poolErr    error
	space      map[string]incusAPI.ResourcesStoragePoolSpace
	spaceErr   map[string]error
	member     string
	reads      *[]string
}

func (c *poolIncus) GetServer() (*incusAPI.Server, string, error) {
	return &incusAPI.Server{Environment: incusAPI.ServerEnvironment{ServerClustered: c.clustered, StorageSupportedDrivers: c.drivers}}, "", nil
}

func (c *poolIncus) GetClusterMembers() ([]incusAPI.ClusterMember, error) {
	return c.members, c.membersErr
}

func (c *poolIncus) UseTarget(member string) incus.InstanceServer {
	other := *c
	other.member = member
	return &other
}

func (c *poolIncus) GetStoragePool(name string) (*incusAPI.StoragePool, string, error) {
	if c.poolErr != nil {
		return nil, "", c.poolErr
	}

	return &incusAPI.StoragePool{Name: name, Driver: c.pools[name], StoragePoolPut: incusAPI.StoragePoolPut{Config: c.poolConfig[name]}}, "", nil
}

func (c *poolIncus) GetStoragePoolResources(name string) (*incusAPI.ResourcesStoragePool, error) {
	key := name + "@" + c.member
	*c.reads = append(*c.reads, key)
	err := c.spaceErr[key]
	if err != nil {
		return nil, err
	}

	return &incusAPI.ResourcesStoragePool{Space: c.space[key]}, nil
}

func newPoolIncus() *poolIncus {
	return &poolIncus{
		clustered: true,
		members: []incusAPI.ClusterMember{
			{ServerName: "m2", Status: "Online"},
			{ServerName: "m1", Status: "Online"},
			{ServerName: "m3", Status: "Evacuated"},
		},
		drivers:  []incusAPI.ServerStorageDriverInfo{{Name: "lvmcluster", Remote: true}, {Name: "zfs", Remote: false}},
		pools:    map[string]string{"shared": "lvmcluster", "local": "zfs", "odd": "unknown-driver"},
		space:    map[string]incusAPI.ResourcesStoragePoolSpace{},
		spaceErr: map[string]error{},
		reads:    &[]string{},
	}
}

func TestReadPoolCapacityCluster(t *testing.T) {
	c := newPoolIncus()
	c.space["shared@"] = incusAPI.ResourcesStoragePoolSpace{Total: 1000, Used: 100}
	c.space["local@m1"] = incusAPI.ResourcesStoragePoolSpace{Total: 500, Used: 50}
	c.space["local@m2"] = incusAPI.ResourcesStoragePoolSpace{Total: 400, Used: 40}
	c.space["odd@m1"] = incusAPI.ResourcesStoragePoolSpace{Total: 10}
	c.space["odd@m2"] = incusAPI.ResourcesStoragePoolSpace{Total: 20}

	got := capacityTarget(c).ReadPoolCapacity(t.Context(), []string{"shared", "local", "shared", "odd"})
	require.Equal(t, []migration.PoolSpace{
		{Target: "tgt", Pool: "shared", Driver: "lvmcluster", Shared: true, Thick: true, Status: migration.CapacityRead, Members: []migration.PoolMemberSpace{{Total: 1000, Used: 100}}},
		{Target: "tgt", Pool: "local", Driver: "zfs", Status: migration.CapacityRead, Members: []migration.PoolMemberSpace{{Member: "m1", Total: 500, Used: 50}, {Member: "m2", Total: 400, Used: 40}}},
		{Target: "tgt", Pool: "odd", Driver: "unknown-driver", Status: migration.CapacityRead, Members: []migration.PoolMemberSpace{{Member: "m1", Total: 10}, {Member: "m2", Total: 20}}},
	}, got)

	// The shared pool is read once on the cluster; the evacuated member is not read.
	require.Equal(t, []string{"shared@", "local@m1", "local@m2", "odd@m1", "odd@m2"}, *c.reads)
}

func TestReadPoolCapacityStandalone(t *testing.T) {
	c := newPoolIncus()
	c.clustered = false
	c.space["local@"] = incusAPI.ResourcesStoragePoolSpace{Total: 300, Used: 30}

	got := capacityTarget(c).ReadPoolCapacity(t.Context(), []string{"local"})
	require.Equal(t, []migration.PoolSpace{{Target: "tgt", Pool: "local", Driver: "zfs", Status: migration.CapacityRead, Members: []migration.PoolMemberSpace{{Total: 300, Used: 30}}}}, got)
}

func TestReadPoolCapacityNoMember(t *testing.T) {
	c := newPoolIncus()
	c.members = []incusAPI.ClusterMember{{ServerName: "m1", Status: "Offline"}}

	// A local pool with no member that can take an instance is unavailable with its own error: the gate holds it.
	got := capacityTarget(c).ReadPoolCapacity(t.Context(), []string{"local"})
	require.Len(t, got, 1)
	require.Equal(t, migration.CapacityUnavailable, got[0].Status)
	require.ErrorIs(t, got[0].Err, migration.ErrNoEligibleMember)
	require.Empty(t, got[0].Members)
}

func TestReadPoolCapacityErrors(t *testing.T) {
	c := newPoolIncus()
	c.space["shared@"] = incusAPI.ResourcesStoragePoolSpace{Total: 1000}
	c.space["local@m1"] = incusAPI.ResourcesStoragePoolSpace{Total: 500}
	c.spaceErr["local@m2"] = incusAPI.StatusErrorf(http.StatusForbidden, "not allowed")

	// One pool that fails holds only itself; a 403 is denied.
	got := capacityTarget(c).ReadPoolCapacity(t.Context(), []string{"shared", "local"})
	require.Equal(t, migration.CapacityRead, got[0].Status)
	require.Equal(t, migration.CapacityDenied, got[1].Status)
	require.Empty(t, got[1].Members)
	require.Error(t, got[1].Err)

	// Any other error is unavailable.
	c.poolErr = errors.New("boom")
	got = capacityTarget(c).ReadPoolCapacity(t.Context(), []string{"shared"})
	require.Equal(t, migration.CapacityUnavailable, got[0].Status)
	require.ErrorContains(t, got[0].Err, "boom")

	// A target that is not connected reads nothing.
	got = capacityTarget(nil).ReadPoolCapacity(t.Context(), []string{"shared"})
	require.Equal(t, migration.CapacityUnavailable, got[0].Status)
	require.Error(t, got[0].Err)

	// A context that ends stops the read.
	c.poolErr = nil
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	got = capacityTarget(c).ReadPoolCapacity(ctx, []string{"shared"})
	require.Equal(t, migration.CapacityUnavailable, got[0].Status)
}

// A failed member list holds only the local pools: a shared pool needs no member list.
func TestReadPoolCapacityMembersFail(t *testing.T) {
	c := newPoolIncus()
	c.membersErr = errors.New("members down")
	c.space["shared@"] = incusAPI.ResourcesStoragePoolSpace{Total: 1000}

	got := capacityTarget(c).ReadPoolCapacity(t.Context(), []string{"shared", "local"})
	require.Equal(t, migration.CapacityRead, got[0].Status)
	require.Equal(t, migration.CapacityUnavailable, got[1].Status)
	require.ErrorContains(t, got[1].Err, "members down")
	require.Equal(t, []string{"shared@"}, *c.reads)
}

// poolContextIncus is a fake that can take a context, as the real Incus client can. Only the client that WithContext
// returns can read, so a reader that keeps the original client fails.
type poolContextIncus struct {
	*poolIncus
	ctx     context.Context
	derived bool

	// started, when set, makes the resources read signal its start and wait until its context ends.
	started chan struct{}
}

func (c *poolContextIncus) WithContext(ctx context.Context) incus.InstanceServer {
	c.ctx = ctx
	return &poolContextIncus{poolIncus: c.poolIncus, ctx: ctx, derived: true, started: c.started}
}

func (c *poolContextIncus) GetServer() (*incusAPI.Server, string, error) {
	if !c.derived {
		return nil, "", errors.New("not bound to the context")
	}

	return c.poolIncus.GetServer()
}

func (c *poolContextIncus) GetStoragePool(name string) (*incusAPI.StoragePool, string, error) {
	if !c.derived {
		return nil, "", errors.New("not bound to the context")
	}

	return c.poolIncus.GetStoragePool(name)
}

func (c *poolContextIncus) GetStoragePoolResources(name string) (*incusAPI.ResourcesStoragePool, error) {
	if !c.derived {
		return nil, errors.New("not bound to the context")
	}

	if c.started != nil {
		c.started <- struct{}{}
		<-c.ctx.Done()
		return nil, c.ctx.Err()
	}

	return c.poolIncus.GetStoragePoolResources(name)
}

// The reader reads through the client that is bound to its context, so a read that hangs ends at the deadline.
func TestReadPoolCapacityContext(t *testing.T) {
	c := newPoolIncus()
	c.space["shared@"] = incusAPI.ResourcesStoragePoolSpace{Total: 1000}
	fake := &poolContextIncus{poolIncus: c}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()

	got := capacityTarget(fake).ReadPoolCapacity(ctx, []string{"shared"})
	require.Equal(t, migration.CapacityRead, got[0].Status)
	require.Equal(t, ctx, fake.ctx)
}

// A read that hangs ends when its context ends: the pool is unavailable with the context error.
func TestReadPoolCapacityCanceledRead(t *testing.T) {
	fake := &poolContextIncus{poolIncus: newPoolIncus(), started: make(chan struct{}, 1)}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	done := make(chan []migration.PoolSpace, 1)
	go func() { done <- capacityTarget(fake).ReadPoolCapacity(ctx, []string{"shared"}) }()

	select {
	case <-fake.started:
	case <-time.After(5 * time.Second):
		t.Fatal("The resources read did not start")
	}

	cancel()
	var got []migration.PoolSpace
	select {
	case got = <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("The read did not end after the cancel")
	}

	require.Len(t, got, 1)
	require.Equal(t, migration.CapacityUnavailable, got[0].Status)
	require.ErrorIs(t, got[0].Err, context.Canceled)
	require.Empty(t, got[0].Members)
}

// A repeated member name is a malformed answer in both orders: the local pool is unavailable, the shared pool is read.
func TestReadPoolCapacityRepeatedMember(t *testing.T) {
	for _, members := range [][]incusAPI.ClusterMember{
		{{ServerName: "m1", Status: "Offline"}, {ServerName: "m1", Status: "Online"}, {ServerName: "m2", Status: "Online"}},
		{{ServerName: "m1", Status: "Online"}, {ServerName: "m1", Status: "Offline"}, {ServerName: "m2", Status: "Online"}},
	} {
		c := newPoolIncus()
		c.members = members
		c.space["shared@"] = incusAPI.ResourcesStoragePoolSpace{Total: 1000}

		got := capacityTarget(c).ReadPoolCapacity(t.Context(), []string{"shared", "local"})
		require.Equal(t, migration.CapacityRead, got[0].Status)
		require.Equal(t, migration.CapacityUnavailable, got[1].Status)
		require.ErrorContains(t, got[1].Err, `Cluster member "m1" appears twice`)
	}
}

// Incus places no instance with no target on a member with scheduler.instance "manual" or "group": the local pool is
// checked only on the other members.
func TestReadPoolCapacitySchedulerMembers(t *testing.T) {
	c := newPoolIncus()
	c.members = []incusAPI.ClusterMember{
		{ServerName: "m1", Status: "Online", ClusterMemberPut: incusAPI.ClusterMemberPut{Config: map[string]string{"scheduler.instance": "all"}}},
		{ServerName: "m2", Status: "Online", ClusterMemberPut: incusAPI.ClusterMemberPut{Config: map[string]string{"scheduler.instance": "manual"}}},
		{ServerName: "m3", Status: "Online", ClusterMemberPut: incusAPI.ClusterMemberPut{Config: map[string]string{"scheduler.instance": "group"}}},
		{ServerName: "m4", Status: "Online"},
	}

	c.space["local@m1"] = incusAPI.ResourcesStoragePoolSpace{Total: 500}
	c.space["local@m4"] = incusAPI.ResourcesStoragePoolSpace{Total: 400}

	got := capacityTarget(c).ReadPoolCapacity(t.Context(), []string{"local"})
	require.Equal(t, migration.CapacityRead, got[0].Status)
	require.Equal(t, []migration.PoolMemberSpace{{Member: "m1", Total: 500}, {Member: "m4", Total: 400}}, got[0].Members)
	require.Equal(t, []string{"local@m1", "local@m4"}, *c.reads)
}

// A pool is thick when its driver is lvmcluster, or lvm with lvm.use_thinpool false as Incus reads that key; every other
// driver and value is thin. The flag does not change Shared.
func TestReadPoolCapacityThick(t *testing.T) {
	c := newPoolIncus()
	c.clustered = false
	c.drivers = append(c.drivers, incusAPI.ServerStorageDriverInfo{Name: "lvm"}, incusAPI.ServerStorageDriverInfo{Name: "dir"}, incusAPI.ServerStorageDriverInfo{Name: "ceph", Remote: true})
	c.poolConfig = map[string]map[string]string{"zfs": {"lvm.use_thinpool": "false"}, "lvmcluster": {"lvm.use_thinpool": "true"}}
	want := map[string]bool{"lvmcluster": true, "zfs": false, "dir": false, "ceph": false, "unknown": false, "lvm-absent": false}
	c.pools = map[string]string{"lvmcluster": "lvmcluster", "zfs": "zfs", "dir": "dir", "ceph": "ceph", "unknown": "unknown-driver", "lvm-absent": "lvm"}
	for value, thick := range map[string]bool{"false": true, "FALSE": true, "0": true, "off": true, "no": true, "true": false, "": false, "garbage": false} {
		name := "lvm-" + value
		c.pools[name] = "lvm"
		c.poolConfig[name] = map[string]string{"lvm.use_thinpool": value}
		want[name] = thick
	}

	names := make([]string, 0, len(want))
	for name := range want {
		names = append(names, name)
		c.space[name+"@"] = incusAPI.ResourcesStoragePoolSpace{Total: 100}
	}

	spaces := capacityTarget(c).ReadPoolCapacity(t.Context(), names)
	require.Len(t, spaces, len(names))
	for i, got := range spaces {
		require.Equal(t, names[i], got.Pool)
		require.Equal(t, migration.CapacityRead, got.Status, got.Pool)
		require.Equal(t, want[got.Pool], got.Thick, got.Pool)
		require.Equal(t, got.Pool == "ceph" || got.Pool == "lvmcluster", got.Shared, got.Pool)
	}
}

// Only a used value above zero lets the gate leave a created VM out of the promise of a thick pool: an omitted, null or
// zero used keeps it, as Incus omits used when it is 0.
func TestReadPoolCapacityUsedPresence(t *testing.T) {
	const gib = int64(1) << 30
	for _, tc := range []struct {
		answer string
		credit bool
	}{
		{`{"space":{"total":107374182400,"used":10737418240}}`, true},
		{`{"space":{"total":107374182400}}`, false},
		{`{"space":{"total":107374182400,"used":null}}`, false},
		{`{"space":{"total":107374182400,"used":0}}`, false},
	} {
		var res incusAPI.ResourcesStoragePool
		require.NoError(t, json.Unmarshal([]byte(tc.answer), &res), tc.answer)

		c := newPoolIncus()
		c.space["shared@"] = res.Space
		spaces := capacityTarget(c).ReadPoolCapacity(t.Context(), []string{"shared"})
		require.True(t, spaces[0].Thick)

		// A created VM of 40 GiB on the thick pool: its promise is left out only with a used value above zero.
		created := migration.StorageEntry{ID: 1, Target: "tgt", Status: api.MIGRATIONSTATUS_BACKGROUND_IMPORT, Need: map[string]migration.PoolNeed{"shared": {Bytes: 40 * gib}}}
		gate := migration.NewStorageGate(spaces, nil, nil, []migration.StorageEntry{created})
		promised := "promised to unfinished migrations 40.0GiB"
		if tc.credit {
			promised = "promised to unfinished migrations 0B"
		}

		require.Contains(t, gate.Admit("tgt", map[string]migration.PoolNeed{"shared": {Bytes: 1000 * gib}}), promised, tc.answer)
	}
}
