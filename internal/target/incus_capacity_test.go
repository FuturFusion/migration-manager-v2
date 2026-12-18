package target

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	incus "github.com/lxc/incus/v7/client"
	incusAPI "github.com/lxc/incus/v7/shared/api"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/util"
	"github.com/FuturFusion/migration-manager/shared/api"
)

const capacityGiB int64 = 1 << 30

// capacityIncus is a fake Incus server for the capacity reader. Every method that it does not override panics, so a
// test fails when the reader uses another call.
type capacityIncus struct {
	incus.InstanceServer
	clustered    bool
	serverErr    error
	members      []incusAPI.ClusterMember
	membersErr   error
	memory       map[string]incusAPI.ResourcesMemory
	memoryErr    map[string]error
	instances    []incusAPI.Instance
	instancesErr error

	// calls holds every read in order, firstCall is the time of the first one, and onCall runs in every read.
	calls     []string
	firstCall time.Time
	onCall    func(call string)
}

func (c *capacityIncus) record(call string) {
	if len(c.calls) == 0 {
		c.firstCall = time.Now()
	}

	c.calls = append(c.calls, call)
	if c.onCall != nil {
		c.onCall(call)
	}
}

// GetServer reports the cluster mode. The reader must not use the cached IsClustered, which this fake does not have.
func (c *capacityIncus) GetServer() (*incusAPI.Server, string, error) {
	c.record("server")
	if c.serverErr != nil {
		return nil, "", c.serverErr
	}

	return &incusAPI.Server{Environment: incusAPI.ServerEnvironment{ServerClustered: c.clustered}}, "", nil
}

func (c *capacityIncus) GetClusterMembers() ([]incusAPI.ClusterMember, error) {
	c.record("members")
	if c.membersErr != nil {
		return nil, c.membersErr
	}

	return c.members, nil
}

func (c *capacityIncus) UseTarget(member string) incus.InstanceServer {
	return &capacityMemberIncus{server: c, member: member}
}

// GetServerResources is the read of a server that is not clustered: the client has no cluster target.
func (c *capacityIncus) GetServerResources() (*incusAPI.Resources, error) {
	return c.readMemory("")
}

func (c *capacityIncus) readMemory(member string) (*incusAPI.Resources, error) {
	c.record("resources:" + member)
	err := c.memoryErr[member]
	if err != nil {
		return nil, err
	}

	return &incusAPI.Resources{Memory: c.memory[member]}, nil
}

func (c *capacityIncus) GetInstancesAllProjects(instanceType incusAPI.InstanceType) ([]incusAPI.Instance, error) {
	c.record("instances:" + string(instanceType))
	if c.instancesErr != nil {
		return nil, c.instancesErr
	}

	return c.instances, nil
}

// capacityMemberIncus is the client of one cluster member. It can only read the resources.
type capacityMemberIncus struct {
	incus.InstanceServer
	server *capacityIncus
	member string
}

func (m *capacityMemberIncus) GetServerResources() (*incusAPI.Resources, error) {
	return m.server.readMemory(m.member)
}

// capacityContextIncus is a fake that can take a context, as the real Incus client can. Only the client that
// WithContext returns can read the server, so a reader that keeps the original client fails.
type capacityContextIncus struct {
	*capacityIncus
	ctx     context.Context
	derived bool
}

func (c *capacityContextIncus) WithContext(ctx context.Context) incus.InstanceServer {
	c.ctx = ctx

	return &capacityContextIncus{capacityIncus: c.capacityIncus, ctx: ctx, derived: true}
}

func (c *capacityContextIncus) GetServer() (*incusAPI.Server, string, error) {
	if !c.derived {
		return nil, "", errors.New("The reader used the client without the context of the read")
	}

	return c.capacityIncus.GetServer()
}

func capacityMemory(totalGiB int64, usedGiB int64) incusAPI.ResourcesMemory {
	return incusAPI.ResourcesMemory{Total: uint64(totalGiB * capacityGiB), Used: uint64(usedGiB * capacityGiB)}
}

func capacityOnline(names ...string) []incusAPI.ClusterMember {
	members := make([]incusAPI.ClusterMember, 0, len(names))
	for _, name := range names {
		members = append(members, incusAPI.ClusterMember{ServerName: name, Status: "Online"})
	}

	return members
}

// capacityCluster returns a cluster of three online members, in an order that is not the order of their names.
func capacityCluster() *capacityIncus {
	return &capacityIncus{
		clustered: true,
		members:   capacityOnline("b", "a", "c"),
		memory: map[string]incusAPI.ResourcesMemory{
			"a": capacityMemory(64, 8),
			"b": capacityMemory(128, 100),
			"c": capacityMemory(32, 0),
		},
		memoryErr: map[string]error{},
	}
}

func capacityTarget(client incus.InstanceServer) *InternalIncusTarget {
	return &InternalIncusTarget{
		InternalTarget: NewInternalTarget(api.Target{TargetPut: api.TargetPut{Name: "tgt"}}, "7.0"),
		incusClient:    client,
	}
}

// requireCapacityFailure checks a result that holds its target: no member and no instance.
func requireCapacityFailure(t *testing.T, got TargetCapacity, status migration.CapacityStatus) {
	t.Helper()

	require.Error(t, got.Err)
	require.Equal(t, migration.TargetCapacitySnapshot{Target: "tgt", Status: status}, got.Snapshot)
	require.Empty(t, got.Instances)
	require.Empty(t, got.SkippedMembers)
	require.False(t, got.ObservedAt.IsZero())
}

func TestReadCapacityCluster(t *testing.T) {
	c := capacityCluster()
	c.instances = []incusAPI.Instance{
		{
			Name: "vm2", Project: "tenant", Location: "b", Type: "virtual-machine", Status: "Stopped", StatusCode: incusAPI.Stopped,
			InstancePut: incusAPI.InstancePut{Config: map[string]string{ownerKey: "owner-2"}},
		},
		{
			Name: "vm1", Project: "default", Location: "a", Type: "virtual-machine", Status: "Running", StatusCode: incusAPI.Running,
			InstancePut:    incusAPI.InstancePut{Config: map[string]string{ownerKey: "owner-1", "user.migration.uuid": "uuid-1", "user.migration.token": "secret"}},
			ExpandedConfig: map[string]string{"limits.memory": "8GiB"},
		},
		{Name: "other", Project: "default", Location: "c", Type: "container", Status: "Running", StatusCode: incusAPI.Running},
	}

	// The project of the target does not limit the inventory.
	tgt := capacityTarget(c)
	tgt.project = "default"

	before := time.Now()
	got := tgt.ReadCapacity(t.Context())

	require.NoError(t, got.Err)
	require.Equal(t, migration.TargetCapacitySnapshot{
		Target: "tgt",
		Status: migration.CapacityRead,
		Members: []migration.MemberCapacity{
			{Name: "a", TotalBytes: 64 * capacityGiB, UsedBytes: 8 * capacityGiB, ObservedAt: got.ObservedAt},
			{Name: "b", TotalBytes: 128 * capacityGiB, UsedBytes: 100 * capacityGiB, ObservedAt: got.ObservedAt},
			{Name: "c", TotalBytes: 32 * capacityGiB, UsedBytes: 0, ObservedAt: got.ObservedAt},
		},
	}, got.Snapshot)

	require.Equal(t, []CapacityInstance{
		{Project: "default", Name: "other", Type: "container", Location: "c", Status: "Running", StatusCode: incusAPI.Running, DevicesUnknown: true},
		{Project: "default", Name: "vm1", Type: "virtual-machine", Location: "a", Status: "Running", StatusCode: incusAPI.Running, OwnerID: "owner-1", MigrationUUID: "uuid-1", HasOwnerKey: true, HasExpandedConfig: true, MemoryLimit: "8GiB", DevicesUnknown: true},
		{Project: "tenant", Name: "vm2", Type: "virtual-machine", Location: "b", Status: "Stopped", StatusCode: incusAPI.Stopped, OwnerID: "owner-2", HasOwnerKey: true, DevicesUnknown: true},
	}, got.Instances)

	require.Empty(t, got.SkippedMembers)

	// One read of the members, one read of the resources of each member, and one read of the instances of all
	// projects and of every type.
	require.Equal(t, []string{"server", "members", "resources:b", "resources:a", "resources:c", "instances:"}, c.calls)

	require.False(t, got.ObservedAt.Before(before))
	require.False(t, got.ObservedAt.After(c.firstCall))
}

func TestReadCapacityEmptyInventory(t *testing.T) {
	c := capacityCluster()

	got := capacityTarget(c).ReadCapacity(t.Context())

	require.NoError(t, got.Err)
	require.Equal(t, migration.CapacityRead, got.Snapshot.Status)
	require.Len(t, got.Snapshot.Members, 3)
	require.Empty(t, got.Instances)
}

func TestReadCapacityReadErrors(t *testing.T) {
	forbidden := incusAPI.StatusErrorf(http.StatusForbidden, "Forbidden")
	allCalls := []string{"server", "members", "resources:b", "resources:a", "resources:c", "instances:"}

	failures := []struct {
		name       string
		err        error
		wantStatus migration.CapacityStatus
	}{
		{name: "403", err: forbidden, wantStatus: migration.CapacityDenied},
		{name: "wrapped 403", err: errors.Join(errors.New("context"), forbidden), wantStatus: migration.CapacityDenied},
		{name: "401", err: incusAPI.StatusErrorf(http.StatusUnauthorized, "Unauthorized"), wantStatus: migration.CapacityUnavailable},
		{name: "404", err: incusAPI.StatusErrorf(http.StatusNotFound, "Not Found"), wantStatus: migration.CapacityUnavailable},
		{name: "500", err: incusAPI.StatusErrorf(http.StatusInternalServerError, "boom"), wantStatus: migration.CapacityUnavailable},
		{name: "no status", err: errors.New("connection refused"), wantStatus: migration.CapacityUnavailable},
	}

	reads := []struct {
		name       string
		standalone bool
		fail       func(c *capacityIncus, err error)
		wantText   string
		wantCalls  []string
	}{
		{
			name:      "server",
			fail:      func(c *capacityIncus, err error) { c.serverErr = err },
			wantText:  "Failed to read the server",
			wantCalls: allCalls[:1],
		},
		{
			name:      "members",
			fail:      func(c *capacityIncus, err error) { c.membersErr = err },
			wantText:  "Failed to read the cluster members",
			wantCalls: allCalls[:2],
		},
		{
			name:      "resources of the first member",
			fail:      func(c *capacityIncus, err error) { c.memoryErr["b"] = err },
			wantText:  `Failed to read the resources of member "b"`,
			wantCalls: allCalls[:3],
		},
		{
			name:      "resources of the last member",
			fail:      func(c *capacityIncus, err error) { c.memoryErr["c"] = err },
			wantText:  `Failed to read the resources of member "c"`,
			wantCalls: allCalls[:5],
		},
		{
			name:      "instances",
			fail:      func(c *capacityIncus, err error) { c.instancesErr = err },
			wantText:  "Failed to read the instances of the visible projects",
			wantCalls: allCalls,
		},
		{
			name:       "resources of a standalone server",
			standalone: true,
			fail:       func(c *capacityIncus, err error) { c.memoryErr[""] = err },
			wantText:   `Failed to read the resources of member "none"`,
			wantCalls:  []string{"server", "resources:"},
		},
		{
			name:       "instances of a standalone server",
			standalone: true,
			fail:       func(c *capacityIncus, err error) { c.instancesErr = err },
			wantText:   "Failed to read the instances of the visible projects",
			wantCalls:  []string{"server", "resources:", "instances:"},
		},
	}

	for _, read := range reads {
		for _, failure := range failures {
			t.Run(read.name+"/"+failure.name, func(t *testing.T) {
				c := capacityCluster()
				c.instances = []incusAPI.Instance{{Name: "vm1", Project: "default", Location: "a"}}
				if read.standalone {
					c.clustered = false
					c.memory[""] = capacityMemory(64, 8)
				}

				read.fail(c, failure.err)

				got := capacityTarget(c).ReadCapacity(t.Context())

				requireCapacityFailure(t, got, failure.wantStatus)
				require.ErrorIs(t, got.Err, failure.err)
				require.ErrorContains(t, got.Err, read.wantText)
				require.Equal(t, read.wantCalls, c.calls)
			})
		}
	}
}

func TestReadCapacityMemberStatus(t *testing.T) {
	newCluster := func() *capacityIncus {
		c := capacityCluster()
		c.members = []incusAPI.ClusterMember{
			{ServerName: "j", Status: "Online", ClusterMemberPut: incusAPI.ClusterMemberPut{Config: map[string]string{"scheduler.instance": "all"}}},
			{ServerName: "i", Status: "Online", ClusterMemberPut: incusAPI.ClusterMemberPut{Config: map[string]string{"scheduler.instance": "group"}}},
			{ServerName: "h", Status: "Online", ClusterMemberPut: incusAPI.ClusterMemberPut{Config: map[string]string{"scheduler.instance": "manual"}}},
			{ServerName: "g", Status: "A new status"},
			{ServerName: "f", Status: "Blocked"},
			{ServerName: "e", Status: "Restoring"},
			{ServerName: "d", Status: "Evacuating"},
			{ServerName: "c", Status: "Evacuated"},
			{ServerName: "b", Status: "Offline"},
			{ServerName: "a", Status: "Online"},
		}

		c.memory["f"] = capacityMemory(16, 1)
		c.memory["g"] = capacityMemory(16, 2)
		c.memory["j"] = capacityMemory(16, 3)

		// A read of a member that takes no new instance would fail.
		for _, name := range []string{"b", "c", "d", "e", "h", "i"} {
			c.memoryErr[name] = errors.New("member is not reachable")
		}

		return c
	}

	t.Run("a member that takes no new instance is left out", func(t *testing.T) {
		c := newCluster()

		got := capacityTarget(c).ReadCapacity(t.Context())

		require.NoError(t, got.Err)
		require.Equal(t, migration.CapacityRead, got.Snapshot.Status)
		require.Equal(t, []migration.MemberCapacity{
			{Name: "a", TotalBytes: 64 * capacityGiB, UsedBytes: 8 * capacityGiB, ObservedAt: got.ObservedAt},
			{Name: "f", TotalBytes: 16 * capacityGiB, UsedBytes: 1 * capacityGiB, ObservedAt: got.ObservedAt},
			{Name: "g", TotalBytes: 16 * capacityGiB, UsedBytes: 2 * capacityGiB, ObservedAt: got.ObservedAt},
			{Name: "j", TotalBytes: 16 * capacityGiB, UsedBytes: 3 * capacityGiB, ObservedAt: got.ObservedAt},
		}, got.Snapshot.Members)

		require.Equal(t, []CapacitySkippedMember{
			{Name: "b", Status: "Offline"},
			{Name: "c", Status: "Evacuated"},
			{Name: "d", Status: "Evacuating"},
			{Name: "e", Status: "Restoring"},
			{Name: "h", Status: "Online", Scheduler: "manual"},
			{Name: "i", Status: "Online", Scheduler: "group"},
		}, got.SkippedMembers)

		require.Equal(t, []string{"server", "members", "resources:j", "resources:g", "resources:f", "resources:a", "instances:"}, c.calls)
	})

	for _, name := range []string{"f", "g"} {
		t.Run("a failed read of member "+name+" holds the target", func(t *testing.T) {
			c := newCluster()
			c.memoryErr[name] = errors.New("boom")

			got := capacityTarget(c).ReadCapacity(t.Context())

			requireCapacityFailure(t, got, migration.CapacityUnavailable)
			require.ErrorContains(t, got.Err, fmt.Sprintf("Failed to read the resources of member %q", name))
		})
	}
}

func TestReadCapacityNoUsableMember(t *testing.T) {
	for _, tc := range []struct {
		name      string
		members   []incusAPI.ClusterMember
		wantText  string
		wantCalls []string
	}{
		{name: "no member", wantText: "No cluster member can take a new instance (0 members)", wantCalls: []string{"server", "members"}},
		{
			name:      "no member that takes a new instance",
			members:   []incusAPI.ClusterMember{{ServerName: "a", Status: "Offline"}, {ServerName: "b", Status: "Evacuated"}},
			wantText:  "No cluster member can take a new instance (2 members)",
			wantCalls: []string{"server", "members"},
		},
		{
			name:      "a member with no name",
			members:   []incusAPI.ClusterMember{{ServerName: "a", Status: "Online"}, {Status: "Online"}},
			wantText:  "A cluster member has no name",
			wantCalls: []string{"server", "members", "resources:a"},
		},
		{
			name:      "a repeated member",
			members:   []incusAPI.ClusterMember{{ServerName: "a", Status: "Online"}, {ServerName: "a", Status: "Online"}},
			wantText:  `Cluster member "a" appears twice`,
			wantCalls: []string{"server", "members", "resources:a"},
		},
		{
			name:      "a repeated member that is offline once",
			members:   []incusAPI.ClusterMember{{ServerName: "a", Status: "Offline"}, {ServerName: "a", Status: "Online"}},
			wantText:  `Cluster member "a" appears twice`,
			wantCalls: []string{"server", "members"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := capacityCluster()
			c.members = tc.members

			got := capacityTarget(c).ReadCapacity(t.Context())

			requireCapacityFailure(t, got, migration.CapacityUnavailable)
			require.ErrorContains(t, got.Err, tc.wantText)
			require.Equal(t, tc.wantCalls, c.calls)
		})
	}
}

func TestReadCapacityStandalone(t *testing.T) {
	c := &capacityIncus{
		// A server that is not clustered refuses the read of the cluster members.
		membersErr: errors.New("This server is not clustered"),
		memory:     map[string]incusAPI.ResourcesMemory{"": {Total: math.MaxUint64, Used: uint64(math.MaxInt64) + 1}},
		instances:  []incusAPI.Instance{{Name: "vm1", Project: "default", Location: "none", Status: "Running", StatusCode: incusAPI.Running}},
	}

	got := capacityTarget(c).ReadCapacity(t.Context())

	require.NoError(t, got.Err)
	require.Equal(t, migration.CapacityRead, got.Snapshot.Status)

	// An amount that does not fit in an int64 is the largest int64.
	require.Equal(t, []migration.MemberCapacity{
		{Name: "none", TotalBytes: math.MaxInt64, UsedBytes: math.MaxInt64, ObservedAt: got.ObservedAt},
	}, got.Snapshot.Members)

	require.Equal(t, []CapacityInstance{{Project: "default", Name: "vm1", Location: "none", Status: "Running", StatusCode: incusAPI.Running, DevicesUnknown: true}}, got.Instances)
	require.Empty(t, got.SkippedMembers)
	require.Equal(t, []string{"server", "resources:", "instances:"}, c.calls)
}

// TestReadCapacityObservedAt checks that the staleness rule of the budget covers every read: the time of every
// member is a time before the first read, so no read is older than the age that the budget sees.
func TestReadCapacityObservedAt(t *testing.T) {
	c := capacityCluster()
	c.onCall = func(string) { time.Sleep(2 * time.Millisecond) }

	before := time.Now()
	got := capacityTarget(c).ReadCapacity(t.Context())

	require.NoError(t, got.Err)
	require.Len(t, c.calls, 6)
	require.False(t, got.ObservedAt.Before(before))
	require.False(t, got.ObservedAt.After(c.firstCall))
	require.Len(t, got.Snapshot.Members, 3)
	for _, member := range got.Snapshot.Members {
		require.Equal(t, got.ObservedAt, member.ObservedAt)
	}

	// The budget of the snapshot is stale 60 seconds after that time, whatever the time that the reads took.
	snapshot := got.Snapshot
	snapshot.Check = migration.CapacityCheckEnforce
	budget := migration.NewTargetBudget(snapshot, nil)
	require.Empty(t, budget.Admit(got.ObservedAt.Add(migration.CapacitySnapshotMaxAge), "", migration.GuestMemoryCharge(4<<30, true)))
	require.Contains(t, budget.Admit(got.ObservedAt.Add(migration.CapacitySnapshotMaxAge+time.Nanosecond), "", migration.GuestMemoryCharge(4<<30, true)), "is stale")
}

func TestReadCapacityContext(t *testing.T) {
	t.Run("a client that can take a context gets the context of the read", func(t *testing.T) {
		c := &capacityContextIncus{capacityIncus: capacityCluster()}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		got := capacityTarget(c).ReadCapacity(ctx)

		require.NoError(t, got.Err)
		require.Equal(t, migration.CapacityRead, got.Snapshot.Status)
		require.Same(t, ctx, c.ctx)
		require.Len(t, c.calls, 6)
	})

	for _, clustered := range []bool{true, false} {
		t.Run(fmt.Sprintf("a deadline that is over stops before the first read (clustered %t)", clustered), func(t *testing.T) {
			c := capacityCluster()
			c.clustered = clustered
			ctx, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
			defer cancel()

			got := capacityTarget(c).ReadCapacity(ctx)

			requireCapacityFailure(t, got, migration.CapacityUnavailable)
			require.ErrorIs(t, got.Err, context.DeadlineExceeded)
			require.Empty(t, c.calls)
		})
	}

	allCalls := []string{"server", "members", "resources:b", "resources:a", "resources:c", "instances:"}
	for _, tc := range []struct {
		name      string
		cancelAt  string
		wantText  string
		wantCalls []string
	}{
		{name: "the server", cancelAt: "server", wantText: "Failed to read the cluster members", wantCalls: allCalls[:1]},
		{name: "the members", cancelAt: "members", wantText: `Failed to read the resources of member "b"`, wantCalls: allCalls[:2]},
		{name: "the resources of a member", cancelAt: "resources:b", wantText: `Failed to read the resources of member "a"`, wantCalls: allCalls[:3]},
		{name: "the resources of the last member", cancelAt: "resources:c", wantText: "Failed to read the instances of the visible projects", wantCalls: allCalls[:5]},
		{name: "the instances", cancelAt: "instances:", wantText: "The capacity read did not end in time", wantCalls: allCalls},
	} {
		t.Run("a context that ends in the read of "+tc.name+" holds the target", func(t *testing.T) {
			c := capacityCluster()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			c.onCall = func(call string) {
				if call == tc.cancelAt {
					cancel()
				}
			}

			got := capacityTarget(c).ReadCapacity(ctx)

			requireCapacityFailure(t, got, migration.CapacityUnavailable)
			require.ErrorIs(t, got.Err, context.Canceled)
			require.ErrorContains(t, got.Err, tc.wantText)
			require.Equal(t, tc.wantCalls, c.calls)
		})
	}
}

func TestReadCapacityNotConnected(t *testing.T) {
	got := capacityTarget(nil).ReadCapacity(t.Context())

	requireCapacityFailure(t, got, migration.CapacityUnavailable)
	require.ErrorContains(t, got.Err, "Not connected")
}

// The memory fields of the inventory: the memory limit from the expanded configuration, and the owner of an instance
// of an older version derived from its token and UUID as the queue entry derives it. The token is not kept.
func TestReadCapacityMemoryFields(t *testing.T) {
	token, instanceUUID := uuid.New(), uuid.New()
	token[0] = 0xab
	instanceUUID[0] = 0xcd
	want, err := (migration.QueueEntry{SecretToken: token, InstanceUUID: instanceUUID}).OwnerID()
	require.NoError(t, err)

	legacy := map[string]string{"user.migration.token": token.String(), "user.migration.uuid": instanceUUID.String()}
	withKey := map[string]string{ownerKey: "", "user.migration.token": token.String(), "user.migration.uuid": instanceUUID.String()}
	upper := map[string]string{"user.migration.token": strings.ToUpper(token.String()), "user.migration.uuid": instanceUUID.String()}
	zero := map[string]string{"user.migration.token": uuid.Nil.String(), "user.migration.uuid": instanceUUID.String()}

	c := capacityCluster()
	c.instances = []incusAPI.Instance{
		{Name: "legacy", Project: "p", Location: "a", Type: "virtual-machine", StatusCode: incusAPI.Running, InstancePut: incusAPI.InstancePut{Config: legacy}, ExpandedConfig: map[string]string{}},
		{Name: "empty-key", Project: "p", Location: "a", Type: "virtual-machine", StatusCode: incusAPI.Running, InstancePut: incusAPI.InstancePut{Config: withKey}},
		{Name: "upper", Project: "p", Location: "a", Type: "virtual-machine", StatusCode: incusAPI.Running, InstancePut: incusAPI.InstancePut{Config: upper}},
		{Name: "zero", Project: "p", Location: "a", Type: "virtual-machine", StatusCode: incusAPI.Stopped, InstancePut: incusAPI.InstancePut{Config: zero}},
	}

	got := capacityTarget(c).ReadCapacity(t.Context())
	require.NoError(t, got.Err)
	byName := map[string]CapacityInstance{}
	for _, instance := range got.Instances {
		byName[instance.Name] = instance
	}

	require.Equal(t, want, byName["legacy"].LegacyOwnerID)
	require.False(t, byName["legacy"].HasOwnerKey)
	require.True(t, byName["legacy"].HasExpandedConfig)
	require.Empty(t, byName["legacy"].MemoryLimit)
	require.Equal(t, migration.MemoryInstance{Type: migration.MemoryInstanceVM, Location: "a", HasExpandedConfig: true, DevicesUnknown: true, OwnerID: want}, byName["legacy"].MemoryInstance())

	// A present owner key, also an empty one, wins over the token: no legacy owner.
	require.True(t, byName["empty-key"].HasOwnerKey)
	require.Empty(t, byName["empty-key"].LegacyOwnerID)
	require.Empty(t, byName["empty-key"].MemoryInstance().OwnerID)
	require.False(t, byName["empty-key"].HasExpandedConfig)

	// A token that is not canonical or not set gives no owner; a stopped instance is stopped.
	require.Empty(t, byName["upper"].LegacyOwnerID)
	require.Empty(t, byName["zero"].LegacyOwnerID)
	require.True(t, byName["zero"].MemoryInstance().Stopped)

	for _, value := range []string{"bad", uuid.Nil.String(), strings.ToUpper(instanceUUID.String())} {
		config := map[string]string{migrationTokenKey: token.String(), migrationUUIDKey: value}
		require.Empty(t, legacyOwnerID(config), value)
	}

	require.Empty(t, legacyOwnerID(map[string]string{migrationTokenKey: "bad", migrationUUIDKey: instanceUUID.String()}))

	current := CapacityInstance{HasOwnerKey: true, OwnerID: "current", LegacyOwnerID: want, StatusCode: incusAPI.Frozen}
	require.Equal(t, "current", current.MemoryInstance().OwnerID)
	require.False(t, current.MemoryInstance().Stopped)
	require.False(t, (CapacityInstance{}).MemoryInstance().Stopped)

	// The token is in no field of the inventory.
	require.NotContains(t, fmt.Sprintf("%#v", got.Instances), token.String())
}

func TestReadCapacityWorkerDevice(t *testing.T) {
	q := migration.QueueEntry{SecretToken: uuid.New(), InstanceUUID: uuid.New()}
	owner, err := q.OwnerID()
	require.NoError(t, err)

	key := util.WorkerDevice("x86_64")
	volume := util.WorkerVolume("x86_64", [32]byte{})
	for _, tc := range []struct {
		name     string
		local    string
		devices  bool
		profile  bool
		legacy   bool
		rendered bool
		worker   bool
		limit    string
	}{
		{name: "local", local: key, rendered: true, worker: true, limit: "8GiB"},
		{name: "converted", devices: true, rendered: true},
		{name: "alias", local: util.WorkerDevice("amd64"), rendered: true, worker: true},
		{name: "worker without expanded config", local: key, worker: true},
		{name: "profile only", profile: true, rendered: true},
		{name: "empty expanded config", rendered: true},
		{name: "unknown"},
		{name: "legacy", local: key, legacy: true, rendered: true, worker: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			vm := incusAPI.Instance{Name: "vm", Location: "a", Type: migration.MemoryInstanceVM, StatusCode: incusAPI.Running}
			vm.Architecture = "x86_64"
			vm.Config = map[string]string{ownerKey: owner}
			if tc.legacy {
				vm.Config = map[string]string{migrationTokenKey: q.SecretToken.String(), migrationUUIDKey: q.InstanceUUID.String()}
			}

			if tc.local != "" {
				vm.Devices = map[string]map[string]string{tc.local: {"type": "disk", "source": volume}}
			}

			if tc.devices {
				vm.Devices = map[string]map[string]string{"root": {"type": "disk", "pool": "default"}}
			}

			if tc.profile {
				vm.ExpandedDevices = map[string]map[string]string{key: {"type": "disk", "source": volume}}
			}

			if tc.rendered {
				vm.ExpandedConfig = map[string]string{}
				if tc.limit != "" {
					vm.ExpandedConfig["limits.memory"] = tc.limit
				}
			}

			c := capacityCluster()
			c.instances = []incusAPI.Instance{vm}
			got := capacityTarget(c).ReadCapacity(t.Context())
			require.NoError(t, got.Err)
			require.Len(t, got.Instances, 1)
			row := got.Instances[0]
			require.Equal(t, tc.worker, row.HasWorkerDevice)
			require.Equal(t, vm.Devices == nil, row.DevicesUnknown)
			require.Equal(t, tc.rendered, row.HasExpandedConfig)
			require.Equal(t, tc.limit, row.MemoryLimit)
			if tc.legacy {
				require.Equal(t, owner, row.LegacyOwnerID)
			}

			require.Equal(t, migration.MemoryInstance{
				Type:              migration.MemoryInstanceVM,
				Location:          "a",
				OwnerID:           owner,
				HasWorkerDevice:   tc.worker,
				DevicesUnknown:    vm.Devices == nil,
				HasExpandedConfig: tc.rendered,
				MemoryLimit:       tc.limit,
			}, row.MemoryInstance())

			if !tc.rendered {
				_, _, err := migration.CommittedCapacity(got.Snapshot, nil, []migration.MemoryInstance{row.MemoryInstance()})
				require.Error(t, err)
			}
		})
	}
}
