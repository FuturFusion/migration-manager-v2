package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	incusAPI "github.com/lxc/incus/v7/shared/api"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/target"
	"github.com/FuturFusion/migration-manager/shared/api"
)

const (
	memoryGiB int64 = 1 << 30
	memoryMiB int64 = 1 << 20
)

// memoryEscapeText is the escape that ends every memory wait.
const memoryEscapeText = " (set the target property capacity_check=off to disable this memory check)"

// bigVM adds a running Windows VM of the given memory whose guest starts after the migration, with a WAITING entry in
// batch.
func (f *admissionFixture) bigVM(t *testing.T, name string, batch string, memoryBytes int64) uuid.UUID {
	t.Helper()

	id := f.vm(t, name, "src", batch, true)
	inst, err := f.d.instance.GetByUUID(t.Context(), id)
	require.NoError(t, err)
	inst.Properties.Memory = memoryBytes
	inst.Properties.OS = "windows"
	inst.Properties.OSDescription = "Windows Server 2025"
	require.NoError(t, f.d.instance.Update(t.Context(), inst, true))

	q := f.entry(t, id)
	q.Placement.Running = true
	q.Placement.StoragePools = map[string]string{name + "_disk": "pool1"}
	require.NoError(t, f.d.queue.Update(t.Context(), q))

	return id
}

// ownerOf returns the owner ID of the entry of an instance.
func (f *admissionFixture) ownerOf(t *testing.T, id uuid.UUID) string {
	t.Helper()

	owner, err := f.entry(t, id).OwnerID()
	require.NoError(t, err)

	return owner
}

// memoryMember returns a member that was read now.
func memoryMember(name string, totalGiB int64, usedBytes int64) migration.MemberCapacity {
	return migration.MemberCapacity{Name: name, TotalBytes: totalGiB * memoryGiB, UsedBytes: usedBytes, ObservedAt: time.Now()}
}

// runningVM returns a running VM of the inventory with its memory limit.
func runningVM(location string, limit string, owner string) target.CapacityInstance {
	return target.CapacityInstance{Type: migration.MemoryInstanceVM, Location: location, Status: "Running", StatusCode: incusAPI.Running, HasOwnerKey: owner != "", OwnerID: owner, HasExpandedConfig: true, MemoryLimit: limit}
}

// runningWorker returns a running VM of the inventory that is still a migration worker.
func runningWorker(location string, limit string, owner string) target.CapacityInstance {
	vm := runningVM(location, limit, owner)
	vm.HasWorkerDevice = true
	return vm
}

// memoryTarget returns a read of the target with the given members, instances and skipped members.
func memoryTarget(members []migration.MemberCapacity, instances []target.CapacityInstance, skipped ...target.CapacitySkippedMember) target.TargetCapacity {
	return target.TargetCapacity{
		Snapshot:       migration.TargetCapacitySnapshot{Target: "tgt", Status: migration.CapacityRead, Members: members},
		Instances:      instances,
		SkippedMembers: skipped,
	}
}

// The large-Windows shape with the default settings, with both pool kinds of the target site, and with a source with no host limit and with
// the default source (16 sessions per ESXi host). Two 512 GiB members have 144 GiB used each.
// Four 64 GiB guests are admitted and finish, two per member. A worker of the next batch runs on a member that the read
// does not know (it counts on every member), and a VM runs on a skipped member (it counts on none). Three more 64 GiB
// guests fit; the fourth waits.
func TestMemoryGate_LargeWindowsShapeIsAdmitted(t *testing.T) {
	for _, source := range []struct{ name, properties string }{{"no host limit", admissionNoLimitSource}, {"default source", admissionDefaultSource}} {
		for _, pool := range []migration.PoolSpace{
			{Pool: "pool1", Driver: "lvmcluster", Shared: true, Thick: true, Status: migration.CapacityRead, Members: []migration.PoolMemberSpace{{Total: 1 << 50, Used: 1 << 30}}},
			{Pool: "pool1", Driver: "zfs", Status: migration.CapacityRead, Members: []migration.PoolMemberSpace{{Member: "m1", Total: 1 << 50}, {Member: "m2", Total: 1 << 50}}},
		} {
			t.Run(pool.Driver+"/"+source.name, func(t *testing.T) {
				f := newAdmissionFixture(t, "")
				f.source(t, "src", source.properties)
				f.batch(t, "b1", time.Time{})
				f.poolRead(t, func(tgtName string, name string) migration.PoolSpace {
					space := pool
					space.Target = tgtName
					return space
				})

				used := 144 * memoryGiB
				inventory := make([]target.CapacityInstance, 0, 6)
				reads := 0
				f.memoryRead(t, func(string) target.TargetCapacity {
					reads++
					return memoryTarget(
						[]migration.MemberCapacity{memoryMember("m1", 512, used), memoryMember("m2", 512, used)},
						inventory,
						target.CapacitySkippedMember{Name: "m4", Status: "Evacuated"},
					)
				})

				first := []uuid.UUID{
					f.bigVM(t, "a1", "b1", 64*memoryGiB),
					f.bigVM(t, "a2", "b1", 64*memoryGiB),
					f.bigVM(t, "a3", "b1", 64*memoryGiB),
					f.bigVM(t, "a4", "b1", 64*memoryGiB),
				}

				_, err := f.admit(t)
				require.NoError(t, err)
				f.requireStatus(t, api.MIGRATIONSTATUS_CREATING, first...)

				for i, id := range first {
					f.finish(t, id)
					member := []string{"m1", "m2"}[i%2]
					inventory = append(inventory, runningVM(member, "64GiB", f.ownerOf(t, id)))
				}

				inventory = append(inventory, runningVM("m4", "256GiB", ""))
				f.batch(t, "b2", time.Time{})
				worker := f.bigVM(t, "worker", "b2", 64*memoryGiB)
				_, err = f.admit(t)
				require.NoError(t, err)
				f.requireStatus(t, api.MIGRATIONSTATUS_CREATING, worker)

				// 512 - 51.2 (reserve) - max(144 used, 142.75 committed) - 66.25 (the worker's guest) = 250.55 GiB on each
				// member: three guests of 66.25 GiB fit, the fourth does not.
				inventory = append(inventory, runningWorker("m9", "8GiB", f.ownerOf(t, worker)))
				next := []uuid.UUID{
					f.bigVM(t, "c1", "b2", 64*memoryGiB),
					f.bigVM(t, "c2", "b2", 64*memoryGiB),
					f.bigVM(t, "c3", "b2", 64*memoryGiB),
					f.bigVM(t, "c4", "b2", 64*memoryGiB),
				}

				_, err = f.admit(t)
				require.NoError(t, err)
				f.requireStatus(t, api.MIGRATIONSTATUS_CREATING, next[:3]...)
				f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, next[3])
				require.Equal(t, migration.CreationWaitMessage(`target "tgt" has insufficient memory (needed 67840 MiB)`)+memoryEscapeText, f.entry(t, next[3]).MigrationStatusMessage)
				require.Equal(t, 4, f.d.target.GetCachedCreations("tgt"))
				require.Equal(t, 3, reads)
			})
		}
	}
}

// The issue's case: a 64 GiB guest does not fit on an empty 48 GiB host. It waits with the reason and the escape, and
// takes no creation slot.
func TestMemoryGate_SmallHostWaits(t *testing.T) {
	f := storageFixture(t, "")
	f.memoryRead(t, func(string) target.TargetCapacity {
		return memoryTarget([]migration.MemberCapacity{memoryMember("none", 48, 4370000000)}, nil)
	})

	a := f.bigVM(t, "a", "b1", 64*memoryGiB)
	_, err := f.admit(t)
	require.NoError(t, err)
	f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, a)
	require.Equal(t, `Waiting to create the migration worker: target "tgt" has insufficient memory (needed 67840 MiB)`+memoryEscapeText, f.entry(t, a).MigrationStatusMessage)
	require.Zero(t, f.d.target.GetCachedCreations("tgt"))
}

// A member whose running instances are allowed more memory than it has holds every new creation, also when they use
// little of it now. capacity_check=off admits and reads nothing.
func TestMemoryGate_OvercommittedTarget(t *testing.T) {
	read := func(string) target.TargetCapacity {
		vms := []target.CapacityInstance{runningVM("none", "16GiB", ""), runningVM("none", "16GiB", ""), runningVM("none", "16GiB", ""), runningVM("none", "16GiB", "")}
		return memoryTarget([]migration.MemberCapacity{memoryMember("none", 64, 8*memoryGiB)}, vms)
	}

	f := storageFixture(t, "")
	f.memoryRead(t, read)
	a := f.vm(t, "a", "src", "b1", true)
	_, err := f.admit(t)
	require.NoError(t, err)
	f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, a)
	require.Contains(t, f.entry(t, a).MigrationStatusMessage, `target "tgt" has insufficient memory (needed 10496 MiB)`+memoryEscapeText)

	off := storageFixture(t, `, "capacity_check": "off"`)
	off.memoryRead(t, func(string) target.TargetCapacity {
		t.Error("A target with capacity_check=off must not be read")
		return read("")
	})

	b := off.vm(t, "b", "src", "b1", true)
	_, err = off.admit(t)
	require.NoError(t, err)
	off.requireStatus(t, api.MIGRATIONSTATUS_CREATING, b)
}

// A read that fails, is refused, is stale or holds a memory limit that cannot be parsed holds the creations of its
// target with the reason and the escape.
func TestMemoryGate_ReadFailures(t *testing.T) {
	for _, tc := range []struct {
		name string
		read target.TargetCapacity
		want string
	}{
		{"unavailable", target.TargetCapacity{Snapshot: migration.TargetCapacitySnapshot{Status: migration.CapacityUnavailable}, Err: errors.New("no route")}, `the memory capacity of target "tgt" is unavailable`},
		{"denied", target.TargetCapacity{Snapshot: migration.TargetCapacitySnapshot{Status: migration.CapacityDenied}}, `target "tgt" denies the read of its memory capacity (permission denied)`},
		{"stale", target.TargetCapacity{Snapshot: migration.TargetCapacitySnapshot{Status: migration.CapacityRead, Members: []migration.MemberCapacity{{Name: "none", TotalBytes: 1 << 50, ObservedAt: time.Now().Add(-2 * time.Minute)}}}}, `the memory capacity of target "tgt" is stale`},
		{"limit", memoryTarget([]migration.MemberCapacity{memoryMember("none", 1<<20, 0)}, []target.CapacityInstance{runningVM("none", "lots", "")}), `the memory capacity of target "tgt" is unavailable`},
		{"no expanded config", memoryTarget([]migration.MemberCapacity{memoryMember("none", 1<<20, 0)}, []target.CapacityInstance{{Type: migration.MemoryInstanceVM, Location: "none", StatusCode: incusAPI.Running}}), `the memory capacity of target "tgt" is unavailable`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := storageFixture(t, "")
			f.memoryRead(t, func(string) target.TargetCapacity { return tc.read })
			a := f.vm(t, "a", "src", "b1", true)
			_, err := f.admit(t)
			require.NoError(t, err)
			f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, a)
			require.Equal(t, migration.CreationWaitMessage(tc.want)+memoryEscapeText, f.entry(t, a).MigrationStatusMessage)
			require.Zero(t, f.d.target.GetCachedCreations("tgt"))
		})
	}
}

// A created worker runs with its own limit on its member; its entry adds the rest of its guest charge there only. Its
// guest needs 32.25 GiB: 10.25 GiB in the commitment of the 8 GiB worker and 22 GiB on top. On a 64 GiB host
// (6.4 reserve) b does not fit: 64 - 6.4 - 10.25 - 22 = 25.35. On a 78 GiB host (7.8 reserve) it fits: 37.95; charged
// twice (10.25 + 32.25) it would leave 27.7.
func TestMemoryGate_RunningWorkerChargedOnce(t *testing.T) {
	f := storageFixture(t, "")
	a := f.bigVM(t, "a", "b1", 30*memoryGiB)
	_, err := f.admit(t)
	require.NoError(t, err)
	f.requireStatus(t, api.MIGRATIONSTATUS_CREATING, a)

	owner := f.ownerOf(t, a)
	total := int64(64)
	f.memoryRead(t, func(string) target.TargetCapacity {
		return memoryTarget([]migration.MemberCapacity{memoryMember("none", total, 2*memoryGiB)}, []target.CapacityInstance{runningWorker("none", "8GiB", owner)})
	})

	b := f.bigVM(t, "b", "b1", 30*memoryGiB)
	_, err = f.admit(t)
	require.NoError(t, err)
	f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, b)
	require.Contains(t, f.entry(t, b).MigrationStatusMessage, "(needed 33024 MiB)"+memoryEscapeText)

	total = 78
	_, err = f.admit(t)
	require.NoError(t, err)
	f.requireStatus(t, api.MIGRATIONSTATUS_CREATING, b)
}

// Two VMs in one pass share the last memory: on a 60 GiB host (6 GiB reserve, 2 GiB used) one 30 GiB guest
// (32.25 GiB) fits, the second waits for the reservation of the first.
func TestMemoryGate_SamePassReservation(t *testing.T) {
	f := storageFixture(t, "")
	f.memoryRead(t, func(string) target.TargetCapacity {
		return memoryTarget([]migration.MemberCapacity{memoryMember("none", 60, 2*memoryGiB)}, nil)
	})

	a := f.bigVM(t, "a", "b1", 30*memoryGiB)
	b := f.bigVM(t, "b", "b1", 30*memoryGiB)
	_, err := f.admit(t)
	require.NoError(t, err)
	f.requireStatus(t, api.MIGRATIONSTATUS_CREATING, a)
	f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, b)
	require.Contains(t, f.entry(t, b).MigrationStatusMessage, `target "tgt" has insufficient memory (needed 33024 MiB)`)
}

// An entry that finishes while the memory is read keeps the charge of the read before it: the read may not show its
// guest yet. a (30 GiB, Creating new VM, no instance yet) holds 32.25 GiB of the 52 GiB of a 60 GiB host, so b waits.
func TestMemoryGate_EntryChargedDuringTheRead(t *testing.T) {
	f := storageFixture(t, "")
	a := f.bigVM(t, "a", "b1", 30*memoryGiB)
	_, err := f.admit(t)
	require.NoError(t, err)
	f.requireStatus(t, api.MIGRATIONSTATUS_CREATING, a)

	// The read runs in its own goroutine: the hook keeps its error for the test.
	var hookErr error
	f.memoryRead(t, func(string) target.TargetCapacity {
		_, hookErr = f.d.queue.UpdateStatusByUUID(context.Background(), a, api.MIGRATIONSTATUS_FINISHED, "done", migration.IMPORTSTAGE_COMPLETE, nil)
		return memoryTarget([]migration.MemberCapacity{memoryMember("none", 60, 2*memoryGiB)}, nil)
	})

	b := f.bigVM(t, "b", "b1", 30*memoryGiB)
	_, err = f.admit(t)
	require.NoError(t, err)
	require.NoError(t, hookErr)
	f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, b)
}

// The settings of the target decide, and a rolled back admission keeps no memory: with a 32 GiB host reserve the small
// member has 68 GiB for 64.5 GiB of two 30 GiB guests, not for the 10.25 GiB of the third. The first pass fails its
// second status write and is rolled back; the next pass admits the same two.
func TestMemoryGate_ReserveSettingsAndRollback(t *testing.T) {
	f := storageFixture(t, `, "capacity_check": "enforce", "host_memory_reserve": 34359738368`)
	a := f.bigVM(t, "a", "b1", 30*memoryGiB)
	b := f.bigVM(t, "b", "b1", 30*memoryGiB)
	c := f.bigVM(t, "c", "b1", 8*memoryGiB)

	f.memoryRead(t, func(string) target.TargetCapacity {
		return memoryTarget([]migration.MemberCapacity{
			memoryMember("large", 200, 0),
			memoryMember("small", 100, 0),
		}, nil)
	})

	service := f.d.queue
	failing := &failingStatusQueue{QueueService: service}
	f.d.queue = failing
	_, err := f.admit(t)
	require.ErrorContains(t, err, "status write failed")
	require.True(t, failing.failed)
	require.Equal(t, 1, failing.writes)
	f.d.queue = service

	f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, a, b, c)
	require.Zero(t, f.d.target.GetCachedCreations("tgt"))
	require.Zero(t, f.d.owners.Len())

	_, err = f.admit(t)
	require.NoError(t, err)
	f.requireStatus(t, api.MIGRATIONSTATUS_CREATING, a, b)
	f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, c)
	require.Contains(t, f.entry(t, c).MigrationStatusMessage, "(needed 10496 MiB)"+memoryEscapeText)
	require.Equal(t, 2, f.d.target.GetCachedCreations("tgt"))
}

// An entry keeps the larger charge of its two reads: a guest that will start (66.25 GiB) in either read holds the
// 81 GiB of a 90 GiB host; a worker of a stopped guest (10.25 GiB) in both reads leaves room.
func TestMemoryGate_TwoObservations(t *testing.T) {
	for _, tc := range []struct {
		name   string
		before bool
		after  bool
	}{
		{"charge rose", false, true},
		{"charge fell", true, false},
		{"unchanged small charge", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := storageFixture(t, "")
			f.batch(t, "b2", time.Time{})
			existing := f.bigVM(t, "existing", "b2", 64*memoryGiB)
			candidate := f.bigVM(t, "candidate", "b1", 64*memoryGiB)
			q := f.entry(t, existing)
			q.MigrationStatus = api.MIGRATIONSTATUS_CREATING
			q.Placement.StoragePools = map[string]string{"existing_disk": "unrelated"}
			q.Placement.Running = tc.before
			require.NoError(t, f.d.queue.Update(t.Context(), q))

			var hookErr error
			f.memoryRead(t, func(string) target.TargetCapacity {
				q.Placement.Running = tc.after
				hookErr = f.d.queue.Update(context.Background(), q)
				return memoryTarget([]migration.MemberCapacity{memoryMember("none", 90, 0)}, nil)
			})

			_, err := f.admit(t)
			require.NoError(t, err)
			require.NoError(t, hookErr)
			if tc.before || tc.after {
				f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, candidate)
				require.Contains(t, f.entry(t, candidate).MigrationStatusMessage, "(needed 67840 MiB)"+memoryEscapeText)
			} else {
				f.requireStatus(t, api.MIGRATIONSTATUS_CREATING, candidate)
			}
		})
	}
}

// The memory of a candidate is read in the admission: an override that raises it after the preparation counts.
func TestMemoryGate_CurrentCandidate(t *testing.T) {
	f := storageFixture(t, "")
	id := f.bigVM(t, "candidate", "b1", 8*memoryGiB)
	inst, err := f.d.instance.GetByUUID(t.Context(), id)
	require.NoError(t, err)

	var hookErr error
	f.memoryRead(t, func(string) target.TargetCapacity {
		inst.Overrides.Memory = 64 * memoryGiB
		hookErr = f.d.instance.Update(context.Background(), inst, true)
		return memoryTarget([]migration.MemberCapacity{memoryMember("none", 48, 0)}, nil)
	})

	_, err = f.admit(t)
	require.NoError(t, err)
	require.NoError(t, hookErr)
	f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, id)
	require.Contains(t, f.entry(t, id).MigrationStatusMessage, "(needed 67840 MiB)"+memoryEscapeText)
	require.Zero(t, f.d.target.GetCachedCreations("tgt"))
}

// The reservation of an admitted candidate uses its memory as it is in the admission: the first guest grows from 8 to
// 64 GiB during the read and is admitted with 66.25 GiB of the 81 GiB of a 90 GiB host, so the 16 GiB guest after it
// (18.25 GiB) waits.
func TestMemoryGate_CurrentCandidateReservation(t *testing.T) {
	f := storageFixture(t, "")
	first := f.bigVM(t, "first", "b1", 8*memoryGiB)
	second := f.bigVM(t, "second", "b1", 16*memoryGiB)
	inst, err := f.d.instance.GetByUUID(t.Context(), first)
	require.NoError(t, err)

	var hookErr error
	f.memoryRead(t, func(string) target.TargetCapacity {
		inst.Overrides.Memory = 64 * memoryGiB
		hookErr = f.d.instance.Update(context.Background(), inst, true)
		return memoryTarget([]migration.MemberCapacity{memoryMember("none", 90, 0)}, nil)
	})

	_, err = f.admit(t)
	require.NoError(t, err)
	require.NoError(t, hookErr)
	f.requireStatus(t, api.MIGRATIONSTATUS_CREATING, first)
	f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, second)
	require.Contains(t, f.entry(t, second).MigrationStatusMessage, "(needed 18688 MiB)"+memoryEscapeText)
}

// A target that changed since the preparation is not admitted in this pass: the prepared copy says
// capacity_check=off while the current target enforces, or the prepared copy is of a target with the same name that
// was replaced.
func TestMemoryGate_ChangedTarget(t *testing.T) {
	for name, change := range map[string]func(*migration.Target){
		"settings": func(prepared *migration.Target) {
			prepared.Properties = []byte(`{"endpoint":"bar","connection_timeout":"10m","capacity_check":"off"}`)
		},
		"replaced": func(prepared *migration.Target) { prepared.ID += 100 },
	} {
		t.Run(name, func(t *testing.T) {
			f := storageFixture(t, "")
			id := f.bigVM(t, "candidate", "b1", 8*memoryGiB)
			state, err := f.d.queueHandler.GetMigrationState(t.Context(), api.BATCHSTATUS_RUNNING, api.MIGRATIONSTATUS_WAITING)
			require.NoError(t, err)

			prepared := state["b1"].Targets[id]
			change(&prepared)
			state["b1"].Targets[id] = prepared

			require.NoError(t, f.admitState(t, state))
			f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, id)
			require.Zero(t, f.d.target.GetCachedCreations("tgt"))
			require.Empty(t, state["b1"].Instances)

			// The next pass prepares the current target and admits the VM.
			_, err = f.admit(t)
			require.NoError(t, err)
			f.requireStatus(t, api.MIGRATIONSTATUS_CREATING, id)
		})
	}
}

// The order of the checks: storage, then memory, then the creation slot. A refused VM takes no storage and no slot.
func TestMemoryGate_Order(t *testing.T) {
	f := storageFixture(t, `, "create_limit": 1`)
	a := f.bigVM(t, "a", "b1", 64*memoryGiB)
	b := f.bigVM(t, "b", "b1", 8*memoryGiB)
	f.memoryRead(t, func(string) target.TargetCapacity {
		return memoryTarget([]migration.MemberCapacity{memoryMember("none", 48, 0)}, nil)
	})

	f.poolSpace(t, 10*memoryGiB)
	_, err := f.admit(t)
	require.NoError(t, err)
	require.Contains(t, f.entry(t, a).MigrationStatusMessage, `storage pool "pool1"`)
	require.Zero(t, f.d.target.GetCachedCreations("tgt"))

	f.poolSpace(t, 11*memoryGiB)
	_, err = f.admit(t)
	require.NoError(t, err)
	f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, a)
	require.Contains(t, f.entry(t, a).MigrationStatusMessage, "(needed 67840 MiB)"+memoryEscapeText)
	f.requireStatus(t, api.MIGRATIONSTATUS_CREATING, b)

	f.poolSpace(t, 1<<50)
	c := f.bigVM(t, "c", "b1", 64*memoryGiB)
	_, err = f.admit(t)
	require.NoError(t, err)
	f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, c)
	require.Contains(t, f.entry(t, c).MigrationStatusMessage, "(needed 67840 MiB)"+memoryEscapeText)
	require.Equal(t, 1, f.d.target.GetCachedCreations("tgt"))
}

// The pool and memory reads overlap, and a read or commitment failure holds only its own target.
func TestMemoryGate_ParallelAndIsolated(t *testing.T) {
	t.Run("denied", func(t *testing.T) {
		failed := target.TargetCapacity{Snapshot: migration.TargetCapacitySnapshot{Target: "tgt", Status: migration.CapacityDenied}}
		testMemoryGateIsolation(t, failed, `target "tgt" denies the read of its memory capacity (permission denied)`)
	})

	t.Run("invalid commitment", func(t *testing.T) {
		failed := memoryTarget([]migration.MemberCapacity{memoryMember("none", 128, 0)}, []target.CapacityInstance{runningVM("none", "lots", "")})
		testMemoryGateIsolation(t, failed, `the memory capacity of target "tgt" is unavailable`)
	})
}

func testMemoryGateIsolation(t *testing.T, failed target.TargetCapacity, reason string) {
	t.Helper()

	f := storageFixture(t, "")
	tgt, err := f.d.target.GetByName(t.Context(), "tgt")
	require.NoError(t, err)
	tgt.ID = 0
	tgt.Name = "other"
	_, err = f.d.target.Create(t.Context(), *tgt)
	require.NoError(t, err)

	a := f.bigVM(t, "a", "b1", 8*memoryGiB)
	b := f.bigVM(t, "b", "b1", 8*memoryGiB)
	other := f.bigVM(t, "other", "b1", 8*memoryGiB)
	q := f.entry(t, other)
	q.Placement.TargetName = "other"
	require.NoError(t, f.d.queue.Update(t.Context(), q))

	var mu sync.Mutex
	var calls []string
	ready := make(chan struct{})
	start := func(name string) {
		mu.Lock()
		calls = append(calls, name)
		if len(calls) == 4 {
			close(ready)
		}

		mu.Unlock()
		select {
		case <-ready:
		case <-time.After(5 * time.Second):
			t.Errorf("Capacity reads did not overlap at %s", name)
		}
	}

	f.poolRead(t, func(name string, pool string) migration.PoolSpace {
		start("pool " + name)
		return migration.PoolSpace{
			Target:  name,
			Pool:    pool,
			Driver:  "lvmcluster",
			Shared:  true,
			Status:  migration.CapacityRead,
			Members: []migration.PoolMemberSpace{{Total: 1 << 50}},
		}
	})

	f.memoryRead(t, func(name string) target.TargetCapacity {
		start("memory " + name)
		if name == "tgt" {
			return failed
		}

		result := memoryTarget([]migration.MemberCapacity{memoryMember("none", 128, 0)}, nil)
		result.Snapshot.Target = name
		return result
	})

	_, err = f.admit(t)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"pool tgt", "pool other", "memory tgt", "memory other"}, calls)
	f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, a, b)
	f.requireStatus(t, api.MIGRATIONSTATUS_CREATING, other)
	want := migration.CreationWaitMessage(reason) + memoryEscapeText
	require.Equal(t, want, f.entry(t, a).MigrationStatusMessage)
	require.Equal(t, want, f.entry(t, b).MigrationStatusMessage)
	require.Zero(t, f.d.target.GetCachedCreations("tgt"))
	require.Equal(t, 1, f.d.target.GetCachedCreations("other"))
}

// capacityReaderTarget is a target mock that can read its memory. deadline is the deadline of the read's context;
// connected says whether the client was connected at the read.
type capacityReaderTarget struct {
	*target.TargetMock
	read      target.TargetCapacity
	deadline  *time.Time
	connected bool
}

func (c *capacityReaderTarget) ReadCapacity(ctx context.Context) target.TargetCapacity {
	deadline, ok := ctx.Deadline()
	if ok && c.deadline != nil {
		*c.deadline = deadline
	}

	c.connected = c.IsConnectedFunc != nil && c.IsConnected()
	return c.read
}

// The memory read releases its target client after the read (#412).
func TestReadTargetMemoryReleasesTarget(t *testing.T) {
	client := &capacityReaderTarget{TargetMock: newTrackedTarget(t), read: memoryTarget([]migration.MemberCapacity{memoryMember("none", 1, 0)}, nil)}
	useReleaseTargets(t, client)

	got, err := readTargetMemory(t.Context(), migration.Target{Name: "tgt"})
	require.NoError(t, err)
	require.Equal(t, migration.CapacityRead, got.Snapshot.Status)
	require.True(t, client.connected)
}

// The memory read of a target: no reader is exempt; a failed construction or login holds the target, a 403 as denied;
// a read that ends after its context is done is not complete.
func TestReadTargetMemory(t *testing.T) {
	orig := target.NewTarget
	t.Cleanup(func() { target.NewTarget = orig })
	tgt := migration.Target{Name: "tgt"}
	read := func(ctx context.Context, next func(api.Target) (target.Target, error)) (target.TargetCapacity, error) {
		target.NewTarget = next
		return readTargetMemory(ctx, tgt)
	}

	_, err := read(t.Context(), func(api.Target) (target.Target, error) { return &target.TargetMock{}, nil })
	require.ErrorIs(t, err, errNoCapacityReader)

	var loginDeadline, readDeadline time.Time
	login := func(loginErr error) func(api.Target) (target.Target, error) {
		return func(api.Target) (target.Target, error) {
			mock := &target.TargetMock{
				ConnectFunc: func(ctx context.Context) error {
					loginDeadline, _ = ctx.Deadline()
					return loginErr
				},
				DisconnectFunc: func(context.Context) error { return nil },
			}

			return &capacityReaderTarget{TargetMock: mock, read: memoryTarget([]migration.MemberCapacity{memoryMember("none", 1, 0)}, nil), deadline: &readDeadline}, nil
		}
	}

	started := time.Now()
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
		got, err := read(t.Context(), tc.next)
		require.NoError(t, err, tc.name)
		require.Equal(t, tc.status, got.Snapshot.Status, tc.name)
		require.Equal(t, "tgt", got.Snapshot.Target, tc.name)
	}

	// The login and the read run under the one deadline of the read: 30 s.
	require.False(t, readDeadline.IsZero())
	require.Equal(t, loginDeadline, readDeadline)
	require.Equal(t, 30*time.Second, storageReadTimeout)
	require.False(t, readDeadline.Before(started.Add(30*time.Second)))
	require.False(t, readDeadline.After(time.Now().Add(30*time.Second)))

	// A read that returns after its context is done is unavailable.
	done, cancel := context.WithCancel(t.Context())
	cancel()
	got, err := read(done, login(nil))
	require.NoError(t, err)
	require.Equal(t, migration.CapacityUnavailable, got.Snapshot.Status)

	// The deadline has passed, but cancellation has not reached the reader yet.
	got, err = read(pastMemoryDeadline{t.Context()}, login(nil))
	require.NoError(t, err)
	require.Equal(t, migration.CapacityUnavailable, got.Snapshot.Status)
	require.ErrorIs(t, got.Err, context.DeadlineExceeded)
}

// pastMemoryDeadline is a context whose deadline has passed and which is not canceled yet.
type pastMemoryDeadline struct{ context.Context }

func (pastMemoryDeadline) Deadline() (time.Time, bool) {
	return time.Unix(1, 0), true
}

// Settings that decode only in part are discarded: the target enforces with the automatic reserve.
func TestMemoryGate_DiscardPartialProperties(t *testing.T) {
	props := []byte(`{"capacity_check":"off","host_memory_reserve":34359738368,"create_limit":"bad"}`)
	targets := map[string]migration.Target{"tgt": {Name: "tgt", Properties: props}}
	read := memoryRead{capacities: map[string]committedMemory{
		"tgt": prepareMemory(memoryTarget([]migration.MemberCapacity{memoryMember("none", 100, 0)}, nil)),
	}}

	budget := memoryBudgets(targets, read, nil)["tgt"]
	require.NotNil(t, budget)
	require.True(t, budget.Enforced())
	_, slack := budget.Tightest("")
	require.Equal(t, 90*memoryGiB, slack)
}

// W-BIG: Windows VMs with 4 GiB guests on one 48 GiB member with 4,370,000,000 bytes used (39.13 GiB free after the
// 4.8 GiB reserve). Each needs the 10.25 GiB of its 8 GiB worker, more than its guest (6.25 GiB), also when the guest
// stays stopped: three fit, the fourth waits.
func TestMemoryGate_WorkerPeak(t *testing.T) {
	for _, source := range []struct{ name, properties string }{{"no host limit", admissionNoLimitSource}, {"default source", admissionDefaultSource}} {
		for _, running := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/guest running %v", source.name, running), func(t *testing.T) {
				f := newAdmissionFixture(t, "")
				f.source(t, "src", source.properties)
				f.batch(t, "b1", time.Time{})
				f.memoryRead(t, func(string) target.TargetCapacity {
					return memoryTarget([]migration.MemberCapacity{memoryMember("none", 48, 4370000000)}, nil)
				})

				ids := make([]uuid.UUID, 0, 4)
				for _, name := range []string{"large1", "large2", "large3", "large4"} {
					id := f.bigVM(t, name, "b1", 4*memoryGiB)
					q := f.entry(t, id)
					q.Placement.Running = running
					require.NoError(t, f.d.queue.Update(t.Context(), q))
					ids = append(ids, id)
				}

				_, err := f.admit(t)
				require.NoError(t, err)
				f.requireStatus(t, api.MIGRATIONSTATUS_CREATING, ids[:3]...)
				f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, ids[3])
				require.Equal(t, migration.CreationWaitMessage(`target "tgt" has insufficient memory (needed 10496 MiB)`)+memoryEscapeText, f.entry(t, ids[3]).MigrationStatusMessage)
				require.Equal(t, 3, f.d.target.GetCachedCreations("tgt"))
			})
		}
	}
}

// The creation uses the prepared instance: its worker counts when the instance changed during the read. The first VM
// was prepared with background import (an 8 GiB worker, 10.25 GiB) and loses it during the read; the second is cold
// (6.25 GiB). Both guests stay stopped. On 12 GiB (10 GiB free) the first waits and the second fits; on 16 GiB (14 GiB
// free) the first fits and reserves 10.25 GiB, so the second waits.
func TestMemoryGate_PreparedWorker(t *testing.T) {
	for _, tc := range []struct {
		total       int64
		firstWaits  bool
		waitMessage string
	}{
		{total: 12, firstWaits: true, waitMessage: "(needed 10496 MiB)"},
		{total: 16, firstWaits: false, waitMessage: "(needed 6400 MiB)"},
	} {
		t.Run(fmt.Sprintf("%d GiB", tc.total), func(t *testing.T) {
			f := storageFixture(t, "")
			first := f.vm(t, "first", "src", "b1", true)
			second := f.vm(t, "second", "src", "b1", false)
			inst, err := f.d.instance.GetByUUID(t.Context(), first)
			require.NoError(t, err)

			var hookErr error
			f.memoryRead(t, func(string) target.TargetCapacity {
				inst.Properties.BackgroundImport = false
				hookErr = f.d.instance.Update(context.Background(), inst, true)
				return memoryTarget([]migration.MemberCapacity{memoryMember("none", tc.total, 0)}, nil)
			})

			_, err = f.admit(t)
			require.NoError(t, err)
			require.NoError(t, hookErr)
			waiting, created := second, first
			if tc.firstWaits {
				waiting, created = first, second
			}

			f.requireStatus(t, api.MIGRATIONSTATUS_CREATING, created)
			f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, waiting)
			require.Contains(t, f.entry(t, waiting).MigrationStatusMessage, tc.waitMessage+memoryEscapeText)
		})
	}
}

// The commitments are derived in the read, before the admission transaction: the read returns them with the owners,
// keeps the observation time, and a commitment that cannot be derived holds only that target, with no error of the
// pass.
func TestReadMemoryPrecomputesCapacity(t *testing.T) {
	f := storageFixture(t, "")
	a := f.bigVM(t, "a", "b1", 30*memoryGiB)
	_, err := f.admit(t)
	require.NoError(t, err)
	f.requireStatus(t, api.MIGRATIONSTATUS_CREATING, a)

	tgt, err := f.d.target.GetByName(t.Context(), "tgt")
	require.NoError(t, err)
	targets := map[string]migration.Target{"tgt": *tgt}
	member := memoryMember("none", 100, 0)
	owner := f.ownerOf(t, a)
	f.memoryRead(t, func(string) target.TargetCapacity {
		return memoryTarget([]migration.MemberCapacity{member}, []target.CapacityInstance{runningWorker("none", "8GiB", owner)})
	})

	read, err := f.d.readMemory(t.Context(), targets)
	require.NoError(t, err)
	c := read.capacities["tgt"]
	require.NoError(t, c.err)
	require.Equal(t, migration.CapacityRead, c.snapshot.Status)
	require.Equal(t, 10496*memoryMiB, c.snapshot.Members[0].CommittedBytes)
	require.Equal(t, member.ObservedAt, c.snapshot.Members[0].ObservedAt)

	// The 30 GiB guest needs 32.25 GiB: 22 GiB on top of its running worker.
	require.Equal(t, []migration.CapacityObligation{{Member: "none", ChargeBytes: 22 * memoryGiB}}, migration.PendingCapacity(c.index, read.before["tgt"]))

	f.memoryRead(t, func(string) target.TargetCapacity {
		return memoryTarget([]migration.MemberCapacity{member}, []target.CapacityInstance{
			runningWorker("none", "12GiB", owner),
			runningVM("none", "lots", ""),
		})
	})

	read, err = f.d.readMemory(t.Context(), targets)
	require.NoError(t, err)
	c = read.capacities["tgt"]
	require.Error(t, c.err)
	require.Equal(t, migration.CapacityUnavailable, c.snapshot.Status)
	require.Empty(t, c.snapshot.Members)
	require.Equal(t, "tgt", c.snapshot.Target)
	require.Equal(t, migration.MemoryIndex{}, c.index)
	require.False(t, read.exempt["tgt"])
}
