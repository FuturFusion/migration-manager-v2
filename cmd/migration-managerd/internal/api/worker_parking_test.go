package api

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"testing"
	"time"

	"github.com/google/uuid"
	incusAPI "github.com/lxc/incus/v7/shared/api"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/migration/repo/sqlite"
	"github.com/FuturFusion/migration-manager/internal/server/sys"
	"github.com/FuturFusion/migration-manager/internal/transaction"
	"github.com/FuturFusion/migration-manager/internal/util"
	"github.com/FuturFusion/migration-manager/shared/api"
)

type parkFixture struct {
	*watchdogFixture
	p   *workerParking
	now time.Time
}

func newParkFixture(t *testing.T) *parkFixture {
	t.Helper()

	f := &parkFixture{watchdogFixture: newWatchdogFixture(t), now: time.Now().UTC()}
	useClock(t, &f.now)
	f.p = newWorkerParking(f.d)
	ctx := t.Context()
	f.setEntry(t, f.vm1, api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_FINAL, false)
	q := f.entry(t, f.vm1)
	q.BackgroundPasses = 1
	q.SourceHost = "h"
	q.SourceHostReadAt = f.now
	q.DiskLibrary = api.DISKLIBRARY_VMWARE
	require.NoError(t, f.d.queue.Update(ctx, q))
	_, err := f.d.db.DB.ExecContext(ctx, "UPDATE sources SET properties = ? WHERE name = 'src'", []byte(`{"host_session_limit":4}`))
	require.NoError(t, err)
	inst, err := f.d.instance.GetByUUID(ctx, f.vm1)
	require.NoError(t, err)
	inst.Properties.Disks = []api.InstancePropertiesDisk{{Name: "root", Supported: true}}
	tx := transaction.Enable(f.d.db.DB)
	require.NoError(t, sqlite.NewInstance(tx).Update(ctx, *inst))
	cursors := sqlite.NewQueueCursors(tx)
	require.NoError(t, cursors.Invalidate(ctx, q.ID, "gen"))
	require.NoError(t, cursors.Publish(ctx, migration.DiskCursor{
		QueueID: q.ID, SourceDisk: "root", State: migration.CursorComplete, Generation: "gen", ChangeID: "uuid/1", PublishSeq: 1,
	}))

	f.vm.devices = workerBootDevices(util.WorkerDevice("x86_64"))
	f.vm.config = map[string]string{"migration.stateful": "false", "user.migration.generation": "gen"}
	f.load(t, 4)
	f.contact(t)
	require.True(t, f.facts(t).Eligible())
	return f
}

func (f *parkFixture) contact(t *testing.T) {
	t.Helper()
	require.NoError(t, f.d.queueHandler.InitWorkerCache(map[uuid.UUID]time.Time{f.vm1: f.now}))
}

func (f *parkFixture) load(t *testing.T, sessions int) {
	t.Helper()
	q := f.entry(t, f.vm2)
	q.ChargedHost = "h"
	q.ChargedSessions = sessions
	require.NoError(t, f.d.queue.Update(t.Context(), q))
}

func (f *parkFixture) facts(t *testing.T) migration.ParkFacts {
	t.Helper()
	facts, err := f.d.queue.Parking().Read(t.Context(), f.vm1)
	require.NoError(t, err)
	return facts
}

func (f *parkFixture) scan(t *testing.T) []parkJob {
	t.Helper()
	require.NoError(t, f.p.refresh(t.Context()))
	return <-f.p.jobs
}

func (f *parkFixture) turn(t *testing.T) {
	t.Helper()
	jobs := f.scan(t)
	require.Len(t, jobs, 1)
	require.NoError(t, f.p.execute(t.Context(), jobs[0]))
	require.Zero(t, f.d.owners.Len())
}

func (f *parkFixture) due(t *testing.T) parkJob {
	t.Helper()
	key := keyForPark(f.facts(t))
	require.Empty(t, f.scan(t))
	r := f.p.refused[key]
	require.False(t, r.since.IsZero())
	r.since = f.now.Add(-10*time.Minute + time.Nanosecond)
	f.p.refused[key] = r
	require.Empty(t, f.scan(t))
	f.now = f.now.Add(time.Nanosecond)
	jobs := f.scan(t)
	require.Len(t, jobs, 1)
	return jobs[0]
}

func (f *parkFixture) stop(t *testing.T) {
	t.Helper()
	require.NoError(t, f.p.execute(t.Context(), f.due(t)))
	require.Equal(t, 1, f.vm.stops)
	require.True(t, f.facts(t).Cursor.Parked())
	require.Zero(t, f.d.owners.Len())
}

func TestWorkerParking(t *testing.T) {
	f := newParkFixture(t)
	ctx, id := t.Context(), f.vm1
	before := f.facts(t)
	watch := f.d.queue.Watchdog(before.Entry)
	defer watch.Release()

	f.d.checkWorkerSilence(ctx, before.Entry)
	f.pause = func(step string) {
		if step == "force" {
			require.ErrorIs(t, f.d.owners.Busy(id), migration.ErrEntryBusy)
			require.NoError(t, f.d.owners.BusyExcept(id, migration.OwnerPark))
			require.True(t, f.facts(t).Cursor.Parked())
			require.Empty(t, f.scan(t))
		}
	}

	f.stop(t)
	require.Equal(t, incusAPI.Stopped, f.vm.status)
	require.Contains(t, f.entry(t, id).MigrationStatusMessage, "stopped")
	ok, err := watch.Reserve(ctx, func(migration.QueueEntry) bool {
		t.Fatal("The watchdog evaluated a parked worker")
		return true
	})
	require.NoError(t, err)
	require.False(t, ok)

	f.d.queueHandler.RemoveFromCache(id)
	for range 60 {
		f.now = f.now.Add(time.Minute)
		f.d.checkWorkerSilence(ctx, before.Entry)
	}

	require.True(t, f.d.queueHandler.LastWorkerUpdate(id).IsZero())
	require.Empty(t, f.vm.execs)
	require.Zero(t, f.vm.starts)
	require.Equal(t, api.MIGRATIONSTATUS_IDLE, f.entry(t, id).MigrationStatus)

	f.load(t, 0)
	cmd, err := issueTestCommand(ctx, f.d.queue, id)
	require.NoError(t, err)
	require.Equal(t, api.WORKERCOMMAND_IDLE, cmd.Command)
	require.Empty(t, cmd.ExecutionID)
	require.Equal(t, before.Cursor.Seq, f.facts(t).Cursor.Seq)
	f.now = time.Now().UTC()
	f.p = newWorkerParking(f.d)
	f.now = f.now.Add(5*time.Minute - time.Nanosecond)
	f.turn(t)
	require.Zero(t, f.vm.starts)
	f.now = f.now.Add(time.Nanosecond)
	_, err = f.d.batch.UpdateStatusByName(ctx, "b1", api.BATCHSTATUS_STOPPED, "")
	require.NoError(t, err)
	f.turn(t)
	require.Zero(t, f.vm.starts)
	_, err = f.d.batch.UpdateStatusByName(ctx, "b1", api.BATCHSTATUS_RUNNING, "")
	require.NoError(t, err)
	f.pause = func(step string) {
		if step == "inspect" && f.vm.status == incusAPI.Running {
			require.True(t, f.facts(t).Cursor.Parked())
			require.ErrorIs(t, f.d.owners.Busy(id), migration.ErrEntryBusy)
		}
	}

	f.turn(t)
	require.Equal(t, 1, f.vm.starts)
	require.False(t, f.facts(t).Cursor.ParkSeq.Valid)
	require.Contains(t, f.entry(t, id).MigrationStatusMessage, "has started")
	host := migration.HostSessionsBucket("src", "h")
	f.now = f.d.queueHandler.LastWorkerUpdate(id)
	require.False(t, f.now.IsZero())
	require.True(t, f.p.hostBusy(host))
	require.False(t, f.p.hostBusy(migration.HostSessionsBucket("other", "h")))
	require.Empty(t, f.scan(t))
	f.now = f.now.Add(time.Second)
	f.contact(t)
	require.False(t, f.p.hostBusy(host))
	require.Empty(t, f.scan(t))
	require.Empty(t, f.p.states)
	cmd, err = issueTestCommand(ctx, f.d.queue, id)
	require.NoError(t, err)
	require.Equal(t, api.WORKERCOMMAND_FINALIZE_IMPORT, cmd.Command)
	require.Empty(t, f.sourceVMs)
	require.Equal(t, f.targetConnects, f.targetDisconnects)
}

func TestParkingRecoveryOrder(t *testing.T) {
	f := newParkFixture(t)
	ctx := t.Context()
	old := f.facts(t)
	w := f.d.queue.Watchdog(old.Entry)
	defer w.Release()

	ok, err := w.Reserve(ctx, func(migration.QueueEntry) bool { return true })
	require.NoError(t, err)
	require.True(t, ok)
	claimed, err := w.Claim(ctx, func(ctx context.Context, q *migration.QueueEntry) error {
		q.WorkerRecoverySince = sql.NullTime{Time: f.now, Valid: true}
		return f.d.queue.Update(ctx, q)
	})
	require.NoError(t, err)
	require.NotNil(t, claimed)
	owner, err := f.d.owners.TryAcquire(f.vm1, migration.OwnerPark)
	require.NoError(t, err)
	defer f.d.owners.Release(owner)

	err = f.d.queue.Parking().SetPark(ctx, owner, old, migration.HostSessionsBucket("src", "h"), nil)
	require.ErrorIs(t, err, migration.ErrOperationNotPermitted)
	require.False(t, f.facts(t).Cursor.Parked())
	f.d.owners.Release(owner)

	// Even an inconsistent marker must not strand a recovery already claimed.
	cursors := sqlite.NewQueueCursors(transaction.Enable(f.d.db.DB))
	require.NoError(t, cursors.SetPark(ctx, old.Entry.ID, old.Cursor.Seq))
	read := false
	err = f.d.queue.Watchdog(*claimed).Read(ctx, func(migration.QueueEntry) { read = true })
	require.NoError(t, err)
	require.True(t, read)
}

func TestParkingRefusal(t *testing.T) {
	f := newParkFixture(t)
	ctx := t.Context()
	base := f.facts(t)
	for i, change := range []func(*migration.ParkFacts){
		func(v *migration.ParkFacts) { v.Entry.ImportStage = migration.IMPORTSTAGE_BACKGROUND },
		func(v *migration.ParkFacts) { v.Entry.ImportStage = migration.IMPORTSTAGE_COMPLETE },
		func(v *migration.ParkFacts) { v.Entry.MigrationStatus = api.MIGRATIONSTATUS_FINAL_IMPORT },
		func(v *migration.ParkFacts) { v.Entry.BackgroundPasses = 0 },
		func(v *migration.ParkFacts) { v.Entry.Obligations = migration.CleanupOwed },
		func(v *migration.ParkFacts) { v.Entry.WorkerRecoverySince.Valid = true },
		func(v *migration.ParkFacts) { v.Entry.FinalGuardDiverted = true },
		func(v *migration.ParkFacts) { v.Entry.MigrationWindowName.Valid = true },
		func(v *migration.ParkFacts) { v.Window = true },
		func(v *migration.ParkFacts) { v.Running = false },
		func(v *migration.ParkFacts) { v.Cursor.Generation = "" },
		func(v *migration.ParkFacts) { v.Cursor.Preview = true },
		func(v *migration.ParkFacts) { v.Complete = false },
	} {
		v := base
		change(&v)
		require.False(t, v.Eligible(), "case %d", i)
	}

	busy := migration.HostDecision{Command: api.WORKERCOMMAND_FINALIZE_IMPORT, Kind: migration.HostDecisionBusy, Bucket: migration.HostSessionsBucket("src", "h")}
	r := refusal{}.observe(f.now, f.now, busy)
	next := f.now.Add(10 * time.Second)
	require.Equal(t, next, r.observe(next, next, busy).since)
	require.Equal(t, f.now, r.observe(next, f.now, busy).since)
	require.Equal(t, f.now.Add(30*time.Second), r.observe(f.now.Add(30*time.Second), f.now, busy).since)
	busy.Bucket = migration.HostMemoryBucket("src", "h")
	busy.Kind = migration.HostDecisionReserved
	require.Equal(t, next, r.observe(next, f.now, busy).since)
	require.False(t, wakeWorker(base, busy))
	base.Window = true
	require.True(t, wakeWorker(base, busy))
	busy.Bucket = migration.SourceImportBucket("src")
	require.Zero(t, r.observe(next, f.now, busy))
	busy.Bucket = r.bucket
	busy.Command = api.WORKERCOMMAND_IMPORT_DISKS
	require.Zero(t, r.observe(next, f.now, busy))
	for _, kind := range []migration.HostDecisionKind{migration.HostDecisionUnknownHost, migration.HostDecisionInvalidPolicy, migration.HostDecisionOversized, migration.HostDecisionFits, migration.HostDecisionNoCopy} {
		busy.Command = api.WORKERCOMMAND_FINALIZE_IMPORT
		busy.Kind = kind
		require.False(t, busy.ParkRefusal())
		base.Window = false
		require.True(t, wakeWorker(base, busy))
	}

	f.now = f.now.Add(time.Minute)
	require.Empty(t, f.scan(t))
	require.Empty(t, f.p.refused)
	f.contact(t)
	owner, err := f.d.owners.TryAcquire(f.vm1, migration.OwnerCancel)
	require.NoError(t, err)
	require.Empty(t, f.scan(t))
	require.Empty(t, f.p.refused)
	f.d.owners.Release(owner)
	f.d.queue.SetRankedDispatch(false)
	job := f.due(t)
	f.load(t, 0)
	cmd, err := issueTestCommand(ctx, f.d.queue, f.vm1)
	require.NoError(t, err)
	require.Equal(t, api.WORKERCOMMAND_FINALIZE_IMPORT, cmd.Command)
	require.NoError(t, f.p.execute(ctx, job))
	require.Zero(t, f.vm.stops)
	require.Zero(t, f.targetConnects)
}

func TestParkingUnconfirmedStop(t *testing.T) {
	for _, crash := range []string{"after intent", "stop leaves VM running", "after start before clear"} {
		t.Run(crash, func(t *testing.T) {
			f := newParkFixture(t)
			ctx := t.Context()
			before := f.facts(t)
			switch crash {
			case "after intent":
				owner, err := f.d.owners.TryAcquire(f.vm1, migration.OwnerPark)
				require.NoError(t, err)
				err = f.d.queue.Parking().SetPark(ctx, owner, before, migration.HostSessionsBucket("src", "h"), nil)
				f.d.owners.Release(owner)
				require.NoError(t, err)
			case "stop leaves VM running":
				f.vm.stopLeavesRunning = true
				f.stop(t)
			case "after start before clear":
				f.stop(t)
				f.vm.status = incusAPI.Running
			}

			if crash != "stop leaves VM running" {
				f.p = newWorkerParking(f.d)
			}

			f.load(t, 0)
			stops := f.vm.stops
			f.turn(t)
			s, _ := f.p.state(keyForPark(before))
			require.True(t, s.renew(f.now.Add(2*time.Minute-time.Nanosecond)))
			require.False(t, s.renew(f.now.Add(2*time.Minute)))
			f.now = f.now.Add(time.Hour)
			f.turn(t)
			f.d.checkWorkerSilence(ctx, before.Entry)
			require.True(t, f.facts(t).Cursor.Parked())
			require.Contains(t, f.entry(t, f.vm1).MigrationStatusMessage, "cannot confirm")
			require.Equal(t, stops, f.vm.stops)
			require.Zero(t, f.vm.starts)
			require.Empty(t, f.vm.execs)
			f.vm.status = incusAPI.Stopped
			f.turn(t)
			require.Equal(t, 1, f.vm.starts)
			require.False(t, f.facts(t).Cursor.Parked())
		})
	}
}

func TestParkingInspection(t *testing.T) {
	f := newParkFixture(t)
	f.stop(t)
	f.load(t, 0)
	f.now = f.now.Add(5 * time.Minute)
	oldDigest := workerDigest
	t.Cleanup(func() { workerDigest = oldDigest })
	workerDigest = func(*sys.OS, string) ([sha256.Size]byte, error) { return [sha256.Size]byte{1}, nil }
	valid := *f.vm
	for _, tc := range []struct {
		change func()
		text   string
	}{
		{func() { f.vm.status = 0 }, "cannot find"},
		{func() { f.vm.owner = "foreign" }, "ownership"},
		{func() {
			f.vm.config = map[string]string{"migration.stateful": "false", "user.migration.generation": "other"}
		}, "generation"},
		{func() { f.vm.devices = nil }, "boot configuration could not be verified"},
		{func() {
			f.vm.devices = workerBootDevices(util.WorkerVolume("x86_64", [sha256.Size]byte{2}))
		}, "different migration worker image"},
	} {
		tc.change()
		f.turn(t)
		facts := f.facts(t)
		require.True(t, facts.Cursor.Parked())
		require.Contains(t, facts.Entry.MigrationStatusMessage, tc.text)
		s, _ := f.p.state(keyForPark(facts))
		require.False(t, s.renew(f.now))
		require.Zero(t, f.vm.starts)
		require.Equal(t, 1, f.vm.stops)
		*f.vm = valid
	}

	// The target accepted the start but the first verification still shows a stopped VM.
	f.pause = func(step string) {
		if step == "inspect" && f.vm.starts > 0 {
			f.vm.status = incusAPI.Stopped
		}
	}

	f.turn(t)
	require.True(t, f.facts(t).Cursor.Parked())
	require.Equal(t, 1, f.vm.starts)
	f.pause = func(string) {}
	f.vm.status = incusAPI.Running
	f.turn(t)
	require.False(t, f.facts(t).Cursor.Parked())
	require.Equal(t, 1, f.vm.starts)
	seed := f.d.queueHandler.LastWorkerUpdate(f.vm1)
	f.now = seed
	f.d.checkWorkerSilence(t.Context(), f.facts(t).Entry)
	f.now = seed.Add(2 * time.Minute)
	require.Empty(t, f.scan(t))
	require.Empty(t, f.p.states)
	require.Equal(t, seed, f.d.queueHandler.LastWorkerUpdate(f.vm1))
	f.now = seed.Add(5 * time.Minute)
	f.d.checkWorkerSilence(t.Context(), f.facts(t).Entry)
	require.Equal(t, 1, restarts(f.watchdogFixture))
}

func TestParkingRecheck(t *testing.T) {
	f := newParkFixture(t)
	job := f.due(t)
	f.pause = func(step string) {
		if step == "inspect" {
			f.load(t, 0)
		}
	}

	err := f.p.execute(t.Context(), job)
	require.ErrorIs(t, err, migration.ErrOperationNotPermitted)
	require.Zero(t, f.vm.stops)
	require.False(t, f.facts(t).Cursor.Parked())
	f.pause = func(string) {}
	f.load(t, 4)
	f.stop(t)
	key := keyForPark(f.facts(t))
	f.now = f.now.Add(6 * time.Minute)
	f.load(t, 0)
	jobs := f.scan(t)
	require.Len(t, jobs, 1)
	require.True(t, jobs[0].wake)
	other := parkKey{id: f.vm3}
	f.p.save(other, parkState{seed: f.now, host: migration.HostSessionsBucket("src", "h")})
	require.NoError(t, f.p.execute(t.Context(), jobs[0]))
	require.Zero(t, f.vm.starts)
	cursors := sqlite.NewQueueCursors(transaction.Enable(f.d.db.DB))
	require.NoError(t, cursors.Invalidate(t.Context(), key.visit.EntryID, "replacement"))
	require.Empty(t, f.scan(t))
	require.Empty(t, f.p.states)
	require.False(t, f.facts(t).Cursor.Parked())
	require.Zero(t, f.vm.starts)
}

// Kills a target read of a confirmed parked worker in every pass, a newer contact that asks for no inspection, and a
// batch state change that leaves the message unchanged.
func TestParkingConfirmedQuiet(t *testing.T) {
	f := newParkFixture(t)
	ctx := t.Context()
	f.stop(t)
	connects := f.targetConnects
	for range 40 {
		f.now = f.now.Add(10 * time.Second)
		require.Empty(t, f.scan(t))
	}

	require.Equal(t, connects, f.targetConnects)

	// A newer contact asks for one inspection; the worker is still stopped, so nothing changes.
	f.contact(t)
	f.turn(t)
	require.True(t, f.facts(t).Cursor.Parked())
	require.Zero(t, f.vm.starts)
	require.Empty(t, f.scan(t))

	_, err := f.d.batch.UpdateStatusByName(ctx, "b1", api.BATCHSTATUS_STOPPED, "")
	require.NoError(t, err)
	f.turn(t)
	require.Equal(t, "The migration worker is stopped until the batch runs again.", f.entry(t, f.vm1).MigrationStatusMessage)
	require.Empty(t, f.scan(t))

	_, err = f.d.batch.UpdateStatusByName(ctx, "b1", api.BATCHSTATUS_RUNNING, "")
	require.NoError(t, err)
	f.turn(t)
	require.Contains(t, f.entry(t, f.vm1).MigrationStatusMessage, "waits for capacity on ESXi host")
	require.Empty(t, f.scan(t))
	require.Zero(t, f.vm.starts)
	require.True(t, f.facts(t).Cursor.Parked())
}

// Kills a manual start of a confirmed parked worker that stays fenced for ever, that ends the park inside the quiet
// period, or that ends it although its boot configuration can not be verified.
func TestParkingManualStart(t *testing.T) {
	for _, verified := range []bool{true, false} {
		t.Run(map[bool]string{true: "verified boot", false: "unverified boot"}[verified], func(t *testing.T) {
			f := newParkFixture(t)
			f.stop(t)
			f.vm.status = incusAPI.Running
			if !verified {
				f.vm.devices = map[string]map[string]string{"root": {"type": "disk", "pool": "default", "path": "/", "boot.priority": "1"}}
			}

			f.now = f.now.Add(parkQuiet - time.Second)
			f.contact(t)
			f.turn(t)
			require.True(t, f.facts(t).Cursor.Parked())

			f.now = f.now.Add(time.Second)
			f.contact(t)
			f.turn(t)
			require.Zero(t, f.vm.starts)
			if !verified {
				require.True(t, f.facts(t).Cursor.Parked())
				require.Equal(t, "The migration worker cannot be started safely because its boot configuration could not be verified.", f.entry(t, f.vm1).MigrationStatusMessage)
				return
			}

			require.False(t, f.facts(t).Cursor.ParkSeq.Valid)
			require.Contains(t, f.entry(t, f.vm1).MigrationStatusMessage, "has started")
		})
	}
}

// Kills a manual start that publishes its hand-off without its host, so that another worker of the host starts too.
func TestParkingManualStartHost(t *testing.T) {
	f := newParkFixture(t)
	f.stop(t)
	f.vm.status = incusAPI.Running
	f.now = f.now.Add(parkQuiet)
	f.contact(t)
	f.turn(t)
	require.False(t, f.facts(t).Cursor.ParkSeq.Valid)

	host := migration.HostSessionsBucket("src", "h")
	f.now = f.d.queueHandler.LastWorkerUpdate(f.vm1)
	require.True(t, f.p.hostBusy(host))
	f.now = f.now.Add(time.Second)
	f.contact(t)
	require.False(t, f.p.hostBusy(host))
}

// Kills an intermediate VM status after a confirmed stop that drops the evidence of the stop, so that a later manual
// start stays fenced for ever.
func TestParkingFrozenAfterStop(t *testing.T) {
	f := newParkFixture(t)
	f.stop(t)
	f.vm.status = incusAPI.Frozen
	f.now = f.now.Add(time.Minute)
	f.contact(t)
	f.turn(t)
	require.True(t, f.facts(t).Cursor.Parked())
	s, _ := f.p.state(keyForPark(f.facts(t)))
	require.True(t, s.stopped)
	require.True(t, s.suspended)
	require.Contains(t, f.entry(t, f.vm1).MigrationStatusMessage, "Frozen")

	f.vm.status = incusAPI.Running
	f.now = f.now.Add(parkQuiet)
	f.contact(t)
	f.turn(t)
	require.False(t, f.facts(t).Cursor.ParkSeq.Valid)
	require.Zero(t, f.vm.starts)
}

// Kills a stop after a refresh during the inspection saw the copy fit: the streak ended, a new refusal must wait its own
// ten minutes.
func TestParkingStreakEndsDuringInspection(t *testing.T) {
	f := newParkFixture(t)
	job := f.due(t)
	f.pause = func(step string) {
		if step != "inspect" {
			return
		}

		f.pause = func(string) {}
		f.load(t, 0)
		f.contact(t)
		require.NoError(t, f.p.refresh(t.Context()))
		<-f.p.jobs
		f.load(t, 4)
	}

	require.NoError(t, f.p.execute(t.Context(), job))
	require.Zero(t, f.vm.stops)
	require.False(t, f.facts(t).Cursor.Parked())
}

// Kills a failed start that takes the host again at once, so that another worker of the host never gets its turn.
func TestParkingFailedStartBackoff(t *testing.T) {
	f := newParkFixture(t)
	f.stop(t)
	f.load(t, 0)
	f.now = f.now.Add(parkQuiet)
	f.pause = func(step string) {
		if step == "inspect" && f.vm.starts > 0 {
			f.vm.status = incusAPI.Stopped
		}
	}

	f.turn(t)
	require.Equal(t, 1, f.vm.starts)
	require.True(t, f.facts(t).Cursor.Parked())

	// After the hand-off time the stop is seen again: a failed start, and the next start waits.
	f.now = f.now.Add(parkHandoff)
	f.turn(t)
	key := keyForPark(f.facts(t))
	s, _ := f.p.state(key)
	require.Equal(t, 1, s.failures)
	require.Equal(t, f.now.Add(2*parkHandoff), s.retryAfter)
	require.Equal(t, migration.Bucket{}, s.host)
	require.False(t, s.renew(f.now))
	require.True(t, s.renew(s.retryAfter))
	require.False(t, f.p.hostBusy(migration.HostSessionsBucket("src", "h")))
	f.now = f.now.Add(2*parkHandoff - time.Second)
	require.Empty(t, f.scan(t))
	require.Equal(t, 1, f.vm.starts)

	f.now = f.now.Add(time.Second)
	f.pause = func(string) {}
	f.turn(t)
	require.Equal(t, 2, f.vm.starts)
	require.False(t, f.facts(t).Cursor.ParkSeq.Valid)
}

// Kills a message that could not be written but counts as written, so that a stopped batch keeps the capacity text.
func TestParkingMessageRetry(t *testing.T) {
	f := newParkFixture(t)
	ctx := t.Context()
	f.stop(t)
	_, err := f.d.batch.UpdateStatusByName(ctx, "b1", api.BATCHSTATUS_STOPPED, "")
	require.NoError(t, err)

	// The placement changes during the inspection, so that the message write refuses the changed entry.
	f.pause = func(step string) {
		if step != "inspect" {
			return
		}

		f.pause = func(string) {}
		q := f.entry(t, f.vm1)
		q.Placement.TargetProject = "other"
		require.NoError(t, f.d.queue.Update(ctx, q))
	}

	jobs := f.scan(t)
	require.Len(t, jobs, 1)
	require.Error(t, f.p.execute(ctx, jobs[0]))
	require.Contains(t, f.entry(t, f.vm1).MigrationStatusMessage, "waits for capacity")

	q := f.entry(t, f.vm1)
	q.Placement.TargetProject = "default"
	require.NoError(t, f.d.queue.Update(ctx, q))
	f.turn(t)
	require.Equal(t, "The migration worker is stopped until the batch runs again.", f.entry(t, f.vm1).MigrationStatusMessage)
	require.Empty(t, f.scan(t))
}

// Kills a refresh during the inspection that drops the streak while the host still refuses: the stop must go on.
func TestParkingStreakKeptDuringInspection(t *testing.T) {
	f := newParkFixture(t)
	job := f.due(t)
	f.pause = func(step string) {
		if step != "inspect" {
			return
		}

		f.pause = func(string) {}
		f.contact(t)
		require.NoError(t, f.p.refresh(t.Context()))
		<-f.p.jobs
	}

	require.NoError(t, f.p.execute(t.Context(), job))
	require.Equal(t, 1, f.vm.stops)
	require.True(t, f.facts(t).Cursor.Parked())
}

// Kills a capacity message whose write failed after the stop, and that no later turn repairs when the batch stops.
func TestParkingMessageAfterFailedWrite(t *testing.T) {
	f := newParkFixture(t)
	ctx := t.Context()
	job := f.due(t)
	f.pause = func(step string) {
		if step != "force" {
			return
		}

		f.pause = func(string) {}
		q := f.entry(t, f.vm1)
		q.Placement.TargetProject = "other"
		require.NoError(t, f.d.queue.Update(ctx, q))
	}

	require.Error(t, f.p.execute(ctx, job))
	require.True(t, f.facts(t).Cursor.Parked())
	q := f.entry(t, f.vm1)
	require.Equal(t, "The migration manager is waiting for the migration worker to stop.", q.MigrationStatusMessage)
	q.Placement.TargetProject = "default"
	require.NoError(t, f.d.queue.Update(ctx, q))

	_, err := f.d.batch.UpdateStatusByName(ctx, "b1", api.BATCHSTATUS_STOPPED, "")
	require.NoError(t, err)
	f.turn(t)
	require.Equal(t, parkBatchStopped, f.entry(t, f.vm1).MigrationStatusMessage)
	require.Empty(t, f.scan(t))
}

// Kills a wake text that stays after the first poll that starts no copy (a window added while the worker was parked).
func TestParkingWakeMessageRepaired(t *testing.T) {
	f := newParkFixture(t)
	ctx := t.Context()
	f.stop(t)
	f.now = f.now.Add(parkQuiet)
	start := time.Now().UTC().Add(2 * time.Hour)
	_, err := f.d.window.Create(ctx, migration.Window{Name: "later", Batch: "b1", Start: start, End: start.Add(time.Hour)})
	require.NoError(t, err)

	f.turn(t)
	require.Equal(t, 1, f.vm.starts)
	require.Equal(t, migration.ParkWakeMessage, f.entry(t, f.vm1).MigrationStatusMessage)

	cmd, err := issueTestCommand(ctx, f.d.queue, f.vm1)
	require.NoError(t, err)
	require.Equal(t, api.WORKERCOMMAND_IDLE, cmd.Command)
	require.Equal(t, "Waiting for migration window", f.entry(t, f.vm1).MigrationStatusMessage)
}

// previewHook runs a step of the test right before one host preview of the parking scan.
type previewHook struct {
	migration.QueueService
	before func()
}

func (q *previewHook) PreviewHostAdmission(ctx context.Context, id uuid.UUID) (migration.HostDecision, error) {
	if q.before != nil {
		before := q.before
		q.before = nil
		before()
	}

	return q.QueueService.PreviewHostAdmission(ctx, id)
}

// Kills a scan that republishes a streak from its own snapshot after the runner ended the streak: the refusal starts again.
func TestParkingStreakNotRestoredFromSnapshot(t *testing.T) {
	f := newParkFixture(t)
	ctx := t.Context()
	job := f.due(t)
	hook := &previewHook{QueueService: f.d.queue}
	f.d.queue = hook
	f.now = f.now.Add(10 * time.Second)
	f.contact(t)
	hook.before = func() {
		// The queued stop runs while the copy fits: no marker, and the runner ends the streak.
		f.load(t, 0)
		require.ErrorIs(t, f.p.execute(ctx, job), migration.ErrOperationNotPermitted)
		require.Zero(t, f.vm.stops)
		f.load(t, 4)
	}

	require.Empty(t, f.scan(t))
	require.Equal(t, f.now, f.p.refused[keyForPark(f.facts(t))].since)
	require.Zero(t, f.vm.stops)
	require.False(t, f.facts(t).Cursor.Parked())
}
