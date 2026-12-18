package api

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"
	incusAPI "github.com/lxc/incus/v7/shared/api"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/queue"
	"github.com/FuturFusion/migration-manager/internal/target"
	"github.com/FuturFusion/migration-manager/shared/api"
)

const gateGiB int64 = 1 << 30

// placeDisk puts the one disk of the fixture VM id (1 GiB) in the pool "pool1".
func (f *admissionFixture) placeDisk(t *testing.T, id uuid.UUID, name string) {
	t.Helper()

	q := f.entry(t, id)
	q.Placement.StoragePools = map[string]string{name + "_disk": "pool1"}
	require.NoError(t, f.d.queue.Update(t.Context(), q))
}

// storageFixture is an admission fixture with a source with no import or host limit, so every candidate is outside the
// forecast limits, and one running batch.
func storageFixture(t *testing.T, targetProperties string) *admissionFixture {
	t.Helper()

	f := newAdmissionFixture(t, targetProperties)
	f.source(t, "src", admissionNoLimitSource)
	f.batch(t, "b1", time.Time{})
	return f
}

// A VM whose disk does not fit in its pool waits with the reason and takes no creation slot; a later pass admits it when
// the pool has room. The VM is outside the forecast limits: the storage check holds every candidate.
func TestStorageGate_WaitsAndAdmitsLater(t *testing.T) {
	f := storageFixture(t, "")
	a := f.vm(t, "a", "src", "b1", true)
	f.placeDisk(t, a, "a")
	forecast, err := f.d.queue.NewCreationForecast(t.Context())
	require.NoError(t, err)
	inst, err := f.d.instance.GetByUUID(t.Context(), a)
	require.NoError(t, err)
	require.False(t, forecast.Limited(*f.entry(t, a), *inst))

	// 10.5 GiB: the 10 GiB margin leaves 0.5 GiB for a 1 GiB disk.
	f.poolSpace(t, 21*gateGiB/2)
	_, err = f.admit(t)
	require.NoError(t, err)
	f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, a)
	require.Equal(t, `Waiting to create the migration worker: storage pool "pool1" has 512.0MiB available (free 10.5GiB, promised to unfinished migrations 0B, safety margin 10.0GiB); the VM needs 1.0GiB`, f.entry(t, a).MigrationStatusMessage)
	require.Zero(t, f.d.target.GetCachedCreations("tgt"))

	f.poolSpace(t, 12*gateGiB)
	_, err = f.admit(t)
	require.NoError(t, err)
	f.requireStatus(t, api.MIGRATIONSTATUS_CREATING, a)
}

// On a thick pool whose read shows used space, a created VM is in that used space and is not promised again; its root
// pool also holds the config volume of 500 MiB. On a thin pool the created VM stays promised (#431).
func TestStorageGate_ThickPool(t *testing.T) {
	for _, thick := range []bool{true, false} {
		f := storageFixture(t, "")
		a := f.vm(t, "a", "src", "b1", true)
		b := f.vm(t, "b", "src", "b1", true)
		f.placeDisk(t, a, "a")
		f.placeDisk(t, b, "b")
		_, err := f.d.queue.UpdateStatusByUUID(t.Context(), a, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, "importing", migration.IMPORTSTAGE_BACKGROUND, nil)
		require.NoError(t, err)

		// a uses its 1 GiB disk and its config volume; after the 10 GiB margin, exactly the need of one thick root is left.
		const need = gateGiB + 500<<20
		total := 10*gateGiB + 2*need
		f.poolRead(t, func(tgtName string, pool string) migration.PoolSpace {
			return migration.PoolSpace{Target: tgtName, Pool: pool, Driver: "lvm", Thick: thick, Status: migration.CapacityRead, Members: []migration.PoolMemberSpace{{Total: total, Used: need}}}
		})

		if thick {
			// One byte less: b waits, because it also needs the config volume.
			total--
			_, err = f.admit(t)
			require.NoError(t, err)
			f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, b)
			total++
		}

		_, err = f.admit(t)
		require.NoError(t, err)
		if thick {
			// The 1 GiB disk and the 500 MiB config volume now fit exactly.
			f.requireStatus(t, api.MIGRATIONSTATUS_CREATING, b)
			continue
		}

		// Thin: a stays promised with 1 GiB, which leaves only 500 MiB for the 1 GiB of b.
		f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, b)
		require.Contains(t, f.entry(t, b).MigrationStatusMessage, "promised to unfinished migrations 1.0GiB")
	}
}

// Two VMs in one pass share the last space: the third waits.
func TestStorageGate_SharesTheLastSpace(t *testing.T) {
	f := storageFixture(t, "")
	ids := make([]uuid.UUID, 0, 3)
	for _, name := range []string{"a", "b", "c"} {
		id := f.vm(t, name, "src", "b1", true)
		f.placeDisk(t, id, name)
		ids = append(ids, id)
	}

	f.poolSpace(t, 12*gateGiB)
	_, err := f.admit(t)
	require.NoError(t, err)
	f.requireStatus(t, api.MIGRATIONSTATUS_CREATING, ids[0], ids[1])
	f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, ids[2])
	require.Contains(t, f.entry(t, ids[2]).MigrationStatusMessage, `storage pool "pool1" has 0B available`)

	// The next pass counts the two created VMs as promised: 12.5 GiB leaves 0.5 GiB after them and the margin.
	f.poolSpace(t, 25*gateGiB/2)
	_, err = f.admit(t)
	require.NoError(t, err)
	f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, ids[2])
	require.Contains(t, f.entry(t, ids[2]).MigrationStatusMessage, "has 512.0MiB available (free 12.5GiB, promised to unfinished migrations 2.0GiB")
}

// The storage check comes before the creation slot: with every slot taken, a VM that does not fit shows its storage
// reason, not the create_limit text.
func TestStorageGate_BeforeTheSlot(t *testing.T) {
	f := storageFixture(t, `, "create_limit": 1`)
	a := f.vm(t, "a", "src", "b1", true)
	b := f.vm(t, "b", "src", "b1", true)
	f.placeDisk(t, a, "a")
	f.placeDisk(t, b, "b")

	f.poolSpace(t, 11*gateGiB)
	_, err := f.admit(t)
	require.NoError(t, err)
	f.requireStatus(t, api.MIGRATIONSTATUS_CREATING, a)
	f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, b)
	require.Contains(t, f.entry(t, b).MigrationStatusMessage, `storage pool "pool1"`)
	require.Equal(t, 1, f.d.target.GetCachedCreations("tgt"))
}

// An entry that holds space keeps it: a VM created earlier counts against the next one, also when it finished after
// the pool read of the pass.
func TestStorageGate_Commitments(t *testing.T) {
	f := storageFixture(t, "")
	a := f.vm(t, "a", "src", "b1", true)
	b := f.vm(t, "b", "src", "b1", true)
	f.placeDisk(t, a, "a")
	f.placeDisk(t, b, "b")
	_, err := f.d.queue.UpdateStatusByUUID(t.Context(), a, api.MIGRATIONSTATUS_CREATING, "creating", migration.IMPORTSTAGE_BACKGROUND, nil)
	require.NoError(t, err)

	// 11.5 GiB: 1.5 GiB after the margin, 1 GiB of it promised to a.
	f.poolSpace(t, 23*gateGiB/2)
	_, err = f.admit(t)
	require.NoError(t, err)
	f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, b)

	// a finishes while the pool is read: the pass still counts it, because the read may not show its disk yet. The read
	// runs in its own goroutine, so the hook keeps its error for the test.
	var hookErr error
	f.poolRead(t, func(tgtName string, pool string) migration.PoolSpace {
		_, hookErr = f.d.queue.UpdateStatusByUUID(context.Background(), a, api.MIGRATIONSTATUS_FINISHED, "done", migration.IMPORTSTAGE_COMPLETE, nil)
		return migration.PoolSpace{Target: tgtName, Pool: pool, Driver: "lvmcluster", Shared: true, Status: migration.CapacityRead, Members: []migration.PoolMemberSpace{{Total: 23 * gateGiB / 2}}}
	})

	_, err = f.admit(t)
	require.NoError(t, err)
	require.NoError(t, hookErr)
	f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, b)

	// The next pass sees a finished in both reads.
	f.poolSpace(t, 23*gateGiB/2)
	_, err = f.admit(t)
	require.NoError(t, err)
	f.requireStatus(t, api.MIGRATIONSTATUS_CREATING, b)
}

// An entry that starts to hold space after the first read of the pass counts too: the admission reads the entries again
// in its transaction.
func TestStorageGate_EntryChargedDuringTheRead(t *testing.T) {
	f := storageFixture(t, "")
	a := f.vm(t, "a", "src", "b1", true)
	b := f.vm(t, "b", "src", "b1", true)
	f.placeDisk(t, a, "a")
	f.placeDisk(t, b, "b")
	_, err := f.d.queue.UpdateStatusByUUID(t.Context(), a, api.MIGRATIONSTATUS_FINISHED, "done", migration.IMPORTSTAGE_COMPLETE, nil)
	require.NoError(t, err)

	// 11.5 GiB: 1.5 GiB after the margin. a is charged again while the pool is read.
	var hookErr error
	f.poolRead(t, func(tgtName string, pool string) migration.PoolSpace {
		_, hookErr = f.d.queue.UpdateStatusByUUID(context.Background(), a, api.MIGRATIONSTATUS_CREATING, "creating", migration.IMPORTSTAGE_BACKGROUND, nil)
		return migration.PoolSpace{Target: tgtName, Pool: pool, Driver: "lvmcluster", Shared: true, Status: migration.CapacityRead, Members: []migration.PoolMemberSpace{{Total: 23 * gateGiB / 2}}}
	})

	_, err = f.admit(t)
	require.NoError(t, err)
	require.NoError(t, hookErr)
	f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, b)
	require.Contains(t, f.entry(t, b).MigrationStatusMessage, "promised to unfinished migrations 1.0GiB")
}

// A VM with disks in two pools is admitted only when both fit; a VM that fails on one pool reserves nothing on the other,
// so the next VM can still take that space.
func TestStorageGate_TwoPools(t *testing.T) {
	f := storageFixture(t, "")
	x := f.vm(t, "x", "src", "b1", true)
	y := f.vm(t, "y", "src", "b1", true)
	inst, err := f.d.instance.GetByUUID(t.Context(), x)
	require.NoError(t, err)
	inst.Properties.Disks = append(inst.Properties.Disks, api.InstancePropertiesDisk{Name: "x_data", Capacity: gateGiB, Supported: true})
	require.NoError(t, f.d.instance.Update(t.Context(), inst, true))
	q := f.entry(t, x)
	q.Placement.StoragePools = map[string]string{"x_disk": "pool1", "x_data": "pool2"}
	require.NoError(t, f.d.queue.Update(t.Context(), q))
	f.placeDisk(t, y, "y")

	// pool1 has room for one 1 GiB disk, pool2 for none.
	f.poolRead(t, func(tgtName string, pool string) migration.PoolSpace {
		total := 11 * gateGiB
		if pool == "pool2" {
			total = 10 * gateGiB
		}

		return migration.PoolSpace{Target: tgtName, Pool: pool, Driver: "lvmcluster", Shared: true, Status: migration.CapacityRead, Members: []migration.PoolMemberSpace{{Total: total}}}
	})

	_, err = f.admit(t)
	require.NoError(t, err)
	f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, x)
	require.Contains(t, f.entry(t, x).MigrationStatusMessage, `storage pool "pool2"`)
	f.requireStatus(t, api.MIGRATIONSTATUS_CREATING, y)
}

// A VM of another batch on the same target and pool holds its space too.
func TestStorageGate_OtherBatch(t *testing.T) {
	f := storageFixture(t, "")
	f.batch(t, "b2", time.Time{})
	a := f.vm(t, "a", "src", "b2", true)
	b := f.vm(t, "b", "src", "b1", true)
	f.placeDisk(t, a, "a")
	f.placeDisk(t, b, "b")
	_, err := f.d.queue.UpdateStatusByUUID(t.Context(), a, api.MIGRATIONSTATUS_FINAL_IMPORT, "final", migration.IMPORTSTAGE_FINAL, nil)
	require.NoError(t, err)

	f.poolSpace(t, 23*gateGiB/2)
	_, err = f.admit(t)
	require.NoError(t, err)
	f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, b)
	require.Contains(t, f.entry(t, b).MigrationStatusMessage, "promised to unfinished migrations 1.0GiB")
}

func TestStorageGate_ResetBatch(t *testing.T) {
	for _, tc := range []struct {
		name   string
		marked bool
		status api.MigrationStatusType
		stage  migration.ImportStage
		want   api.MigrationStatusType
	}{
		{"unmarked idle", false, api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_BACKGROUND, api.MIGRATIONSTATUS_WAITING},
		{"unmarked waiting import", false, api.MIGRATIONSTATUS_WAITING_IMPORT, migration.IMPORTSTAGE_BACKGROUND, api.MIGRATIONSTATUS_WAITING},
		{"marked idle", true, api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_BACKGROUND, api.MIGRATIONSTATUS_CREATING},
		{"marked waiting import", true, api.MIGRATIONSTATUS_WAITING_IMPORT, migration.IMPORTSTAGE_BACKGROUND, api.MIGRATIONSTATUS_CREATING},
		{"marked background import", true, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, api.MIGRATIONSTATUS_WAITING},
		{"marked final import", true, api.MIGRATIONSTATUS_FINAL_IMPORT, migration.IMPORTSTAGE_FINAL, api.MIGRATIONSTATUS_WAITING},
		{"marked post import", true, api.MIGRATIONSTATUS_POST_IMPORT, migration.IMPORTSTAGE_COMPLETE, api.MIGRATIONSTATUS_WAITING},
		{"marked creating", true, api.MIGRATIONSTATUS_CREATING, migration.IMPORTSTAGE_BACKGROUND, api.MIGRATIONSTATUS_WAITING},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := storageFixture(t, "")
			f.batch(t, "b2", time.Time{})
			existing := f.vm(t, "a", "src", "b1", true)
			candidate := f.vm(t, "b", "src", "b2", true)
			f.placeDisk(t, existing, "a")
			f.placeDisk(t, candidate, "b")

			_, err := f.d.queue.UpdateStatusByUUID(t.Context(), existing, tc.status, string(tc.status), tc.stage, nil)
			require.NoError(t, err)

			if tc.marked {
				reserveReset(t, f.d, true).Release()
			}

			// After the 10 GiB margin, 1.5 GiB fits only one of the two disks.
			f.poolSpace(t, 23*gateGiB/2)
			_, err = f.admit(t)
			require.NoError(t, err)

			got := f.entry(t, candidate)
			require.Equal(t, tc.want, got.MigrationStatus)

			if tc.want == api.MIGRATIONSTATUS_WAITING {
				require.Contains(t, got.MigrationStatusMessage, "promised to unfinished migrations 1.0GiB")
			}
		})
	}
}

// failingStatusQueue lets the first status write to "Creating new VM" succeed and fails the second one.
type failingStatusQueue struct {
	migration.QueueService
	writes int
	failed bool
}

func (q *failingStatusQueue) UpdateStatusByUUID(ctx context.Context, id uuid.UUID, status api.MigrationStatusType, message string, stage migration.ImportStage, window *string) (*migration.QueueEntry, error) {
	if status == api.MIGRATIONSTATUS_CREATING && !q.failed {
		if q.writes == 1 {
			q.failed = true
			return nil, errors.New("status write failed")
		}

		q.writes++
	}

	return q.QueueService.UpdateStatusByUUID(ctx, id, status, message, stage, window)
}

// A failed admission keeps no reservation: the entry stays waiting, its slot is free, and the next pass admits it with
// exactly the space that it needs.
func TestStorageGate_Rollback(t *testing.T) {
	f := storageFixture(t, "")
	a := f.vm(t, "a", "src", "b1", true)
	b := f.vm(t, "b", "src", "b1", true)
	f.placeDisk(t, a, "a")
	f.placeDisk(t, b, "b")
	f.poolSpace(t, 12*gateGiB)

	// The first write succeeds, the second fails: the transaction rolls both back.
	service := f.d.queue
	failing := &failingStatusQueue{QueueService: service}
	f.d.queue = failing
	_, err := f.admit(t)
	require.ErrorContains(t, err, "status write failed")
	require.Equal(t, 1, failing.writes)
	require.True(t, failing.failed)
	f.d.queue = service
	f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, a, b)
	require.Zero(t, f.d.target.GetCachedCreations("tgt"))

	// 12 GiB is exactly enough for both after the margin: no reservation of the failed pass is left.
	_, err = f.admit(t)
	require.NoError(t, err)
	f.requireStatus(t, api.MIGRATIONSTATUS_CREATING, a, b)
}

// A pool that cannot be read holds its creations with the reason.
func TestStorageGate_ReadFailure(t *testing.T) {
	for _, tc := range []struct {
		status migration.CapacityStatus
		reason string
	}{
		{migration.CapacityUnavailable, `storage pool "pool1": its free space cannot be read (unavailable)`},
		{migration.CapacityDenied, `storage pool "pool1": its free space cannot be read (permission denied)`},
	} {
		t.Run(string(tc.status), func(t *testing.T) {
			f := storageFixture(t, "")
			a := f.vm(t, "a", "src", "b1", true)
			f.placeDisk(t, a, "a")
			f.poolRead(t, func(tgtName string, pool string) migration.PoolSpace {
				return migration.PoolSpace{Target: tgtName, Pool: pool, Status: tc.status}
			})

			_, err := f.admit(t)
			require.NoError(t, err)
			f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, a)
			require.Equal(t, migration.CreationWaitMessage(tc.reason), f.entry(t, a).MigrationStatusMessage)
			require.Zero(t, f.d.target.GetCachedCreations("tgt"))
		})
	}
}

// poolReaderTarget is a target mock that can read pool space. deadline is the deadline of the read's context.
type poolReaderTarget struct {
	*target.TargetMock
	spaces   []migration.PoolSpace
	deadline *time.Time
}

func (p *poolReaderTarget) ReadPoolCapacity(ctx context.Context, pools []string) []migration.PoolSpace {
	deadline, ok := ctx.Deadline()
	if ok && p.deadline != nil {
		*p.deadline = deadline
	}

	return p.spaces
}

// The pool read of a target: no reader is exempt; a failed construction or login holds the pools, a 403 as denied.
func TestReadTargetPoolSpaces(t *testing.T) {
	orig := target.NewTarget
	t.Cleanup(func() { target.NewTarget = orig })
	tgt := migration.Target{Name: "tgt"}
	read := func(next func(api.Target) (target.Target, error)) ([]migration.PoolSpace, error) {
		target.NewTarget = next
		return readTargetPoolSpaces(t.Context(), tgt, []string{"p"})
	}

	_, err := read(func(api.Target) (target.Target, error) { return &target.TargetMock{}, nil })
	require.ErrorIs(t, err, errNoPoolReader)

	var loginDeadline, readDeadline time.Time
	login := func(loginErr error) func(api.Target) (target.Target, error) {
		return func(api.Target) (target.Target, error) {
			mock := &target.TargetMock{
				ConnectFunc: func(ctx context.Context) error {
					loginDeadline, _ = ctx.Deadline()
					return loginErr
				},
				DisconnectFunc: func(context.Context) error {
					require.NoError(t, loginErr)
					return nil
				},
			}

			return &poolReaderTarget{TargetMock: mock, spaces: []migration.PoolSpace{{Target: "tgt", Pool: "p", Status: migration.CapacityRead}}, deadline: &readDeadline}, nil
		}
	}

	for _, tc := range []struct {
		name   string
		next   func(api.Target) (target.Target, error)
		status migration.CapacityStatus
	}{
		{"denied login", login(incusAPI.StatusErrorf(http.StatusForbidden, "not allowed")), migration.CapacityDenied},
		{"failed login", login(errors.New("no route")), migration.CapacityUnavailable},
		{"no target", func(api.Target) (target.Target, error) { return nil, errors.New("bad target") }, migration.CapacityUnavailable},
		{"read", login(nil), migration.CapacityRead},
	} {
		got, err := read(tc.next)
		require.NoError(t, err, tc.name)
		require.Len(t, got, 1, tc.name)
		require.Equal(t, tc.status, got[0].Status, tc.name)
		require.Equal(t, "p", got[0].Pool, tc.name)
	}

	// The login and the read run under the one deadline of the pool read.
	limit := time.Now().Add(storageReadTimeout)
	require.False(t, readDeadline.IsZero())
	require.Equal(t, loginDeadline, readDeadline)
	require.False(t, readDeadline.After(limit))
}

// The targets are read at the same time: a target whose read waits does not hold the read of another target.
func TestReadStorageTargetsInParallel(t *testing.T) {
	f := storageFixture(t, "")
	fastRead := make(chan struct{})
	var slowSawFast bool
	orig := readPoolSpaces
	t.Cleanup(func() { readPoolSpaces = orig })
	readPoolSpaces = func(ctx context.Context, tgt migration.Target, pools []string) ([]migration.PoolSpace, error) {
		if tgt.Name == "a-slow" {
			select {
			case <-fastRead:
				slowSawFast = true
			case <-time.After(5 * time.Second):
			}
		} else {
			close(fastRead)
		}

		return []migration.PoolSpace{{Target: tgt.Name, Pool: pools[0], Status: migration.CapacityRead}}, nil
	}

	slowID, fastID := uuid.New(), uuid.New()
	disk := []api.InstancePropertiesDisk{{Name: "d", Capacity: gateGiB, Supported: true}}
	state := queue.MigrationState{
		Targets:      map[uuid.UUID]migration.Target{slowID: {Name: "a-slow"}, fastID: {Name: "b-fast"}},
		Instances:    map[uuid.UUID]migration.Instance{slowID: {UUID: slowID, Properties: api.InstanceProperties{Disks: disk}}, fastID: {UUID: fastID, Properties: api.InstanceProperties{Disks: disk}}},
		QueueEntries: map[uuid.UUID]migration.QueueEntry{slowID: {Placement: api.Placement{StoragePools: map[string]string{"d": "p"}}}, fastID: {Placement: api.Placement{StoragePools: map[string]string{"d": "p"}}}},
	}

	states := map[string]queue.MigrationState{"b1": state}
	spaces, exempt, _, err := f.d.readStorage(t.Context(), states, storageRequests(states))
	require.NoError(t, err)
	require.Empty(t, exempt)
	require.Len(t, spaces, 2)
	require.True(t, slowSawFast)
}
