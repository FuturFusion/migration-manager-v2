package api

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/internal/target"
	"github.com/FuturFusion/migration-manager/shared/api"
)

const (
	h1 = "VMware source refused the login. Worker commands are on hold. If the password was restored in vCenter, re-save the source unchanged. Otherwise update the source credentials and save. Both actions are allowed while batches run."
	h2 = "VMware source refused the login. Worker commands are on hold. The source VM may be off. Re-save the restored credentials or update the source credentials and save now. Cancel the migration to request source recovery. Recovery may require working credentials."
	h3 = "VMware source refused the login. Post-import is on hold. The source VM may be off and this entry will not reset when its migration window ends. Keep the source VM off to preserve the completed copy. Save working source credentials now to continue in an eligible window, or cancel to request source recovery."
	hw = "Waiting for an eligible migration window to begin post-import. The source VM may be off. Cancel to request source recovery."
)

func exec466(t *testing.T, d *Daemon, query string, args ...any) {
	t.Helper()
	_, err := d.db.DB.ExecContext(t.Context(), query, args...)
	require.NoError(t, err)
}

func refuse466(t *testing.T, d *Daemon, mode string) {
	t.Helper()
	f := &loginFixture{d: d}
	if mode == "failed" {
		p := credentialPUT{loginFixture: f}
		p.failRefusal(t)
		return
	}

	row := f.stored(t)
	key, fresh := d.publishLoginRefusal(row)
	require.True(t, fresh)
	if mode == "stored" {
		d.storeRefusal(t.Context(), key, "")
		require.False(t, d.loginPending(row))
		require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_AUTH_ERROR, f.stored(t).GetExternalConnectivityStatus())
	}
}

func held466(t *testing.T, f *watchdogFixture, message string) {
	t.Helper()
	d, id := f.d, f.vm2
	before := f.entry(t, id)
	heartbeat := d.queueHandler.HeartbeatSeen(id)
	contact := f.silent(t, id, time.Minute, false)
	connects := f.sourceConnects
	code, cmd := f.postCommand(t, id)
	require.Equal(t, http.StatusOK, code)
	require.Equal(t, api.WorkerCommand{Command: api.WORKERCOMMAND_IDLE, Source: json.RawMessage("null")}, cmd)
	before.MigrationStatusMessage = message
	require.Equal(t, before, f.entry(t, id))
	require.Equal(t, connects, f.sourceConnects)
	require.Equal(t, heartbeat, d.queueHandler.HeartbeatSeen(id))
	require.True(t, d.queueHandler.LastWorkerUpdate(id).After(contact))
	require.Zero(t, d.owners.Len())
}

func phase466(t *testing.T, phase string, library api.DiskLibrary) *watchdogFixture {
	t.Helper()
	f := newCutover(t, migration.IMPORTSTAGE_FINAL)
	id, d, ctx := f.vm2, f.d, t.Context()
	inst, err := d.instance.GetByUUID(ctx, id)
	require.NoError(t, err)
	inst.Properties.BackgroundImport = phase != "cold"
	inst.Properties.Disks = []api.InstancePropertiesDisk{{Name: "root", Capacity: 1 << 30, Supported: true, BackgroundImportVerified: true}}
	require.NoError(t, d.instance.Update(ctx, inst, true))
	q := f.entry(t, id)
	q.DiskLibrary = library
	switch phase {
	case "background", "cold":
		q.ImportStage = migration.IMPORTSTAGE_BACKGROUND
	case "override":
		require.NoError(t, d.instance.UpdateOverride(ctx, id, api.InstanceOverride{StartedAfterMigration: true}))
	case "warm", "guard", "topup":
		q.BackgroundPasses = 1
		if phase == "topup" {
			exec466(t, d, `UPDATE batches SET config = json_set(config, '$.precutover_topup', 'bounded') WHERE name = 'b1'`)
		}

		if phase == "guard" {
			exec466(t, d, "UPDATE queue SET cursor_generation = ? WHERE id = ?", uuid.NewString(), q.ID)
		}

	case "conversion":
		q.ImportStage = migration.IMPORTSTAGE_COMPLETE
	case "copy":
		q.MigrationStatus, q.ImportStage = api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND
	case "pending", "prepared":
		q.MigrationStatus = api.MIGRATIONSTATUS_FINAL_IMPORT
		q.FinalPowerCheckPending = phase == "pending"
		q.BackgroundPasses = 1
	case "resend":
		q.MigrationStatus, q.ImportStage = api.MIGRATIONSTATUS_POST_IMPORT, migration.IMPORTSTAGE_COMPLETE
		q.LastWorkerStatus = api.WORKERRESPONSE_SUCCESS
	default:
		t.Fatal(phase)
	}

	if q.MigrationStatus != api.MIGRATIONSTATUS_IDLE {
		q.ChargedHost, q.ChargedSessions = "original", 2
	}

	require.NoError(t, d.queue.Update(ctx, q))
	return f
}

func loginMessage466(phase string) string {
	switch phase {
	case "conversion":
		return h3
	case "prepared", "resend":
		return h2
	default:
		return h1
	}
}

func Test466A1A2(t *testing.T) {
	for _, lib := range []api.DiskLibrary{api.DISKLIBRARY_VMWARE, api.DISKLIBRARY_OPENVDDK} {
		for _, mode := range []string{"stored", "writing", "failed"} {
			for _, phase := range []string{"background", "cold", "warm", "override", "topup", "guard", "conversion", "copy", "pending", "prepared", "resend"} {
				t.Run(fmt.Sprintf("%s/%s/%s", lib, mode, phase), func(t *testing.T) {
					f := phase466(t, phase, lib)
					d, id := f.d, f.vm2
					want, count := loginMessage466(phase), 0
					var old migration.WorkerCommand
					if f.entry(t, id).MigrationStatus != api.MIGRATIONSTATUS_IDLE {
						p, err := d.queue.BeginWorkerPoll(t.Context(), id)
						require.NoError(t, err)
						defer p.Abort()
						old = p.Command()
						if phase == "pending" {
							p.Abort()
						} else {
							require.NoError(t, p.Complete(t.Context()))
							if phase != "resend" {
								count = 1
							}
						}
					}

					refuse466(t, d, mode)
					events := lifecycleEvents(f)
					held466(t, f, want)
					exec466(t, d, "CREATE TEMP TRIGGER forbid_write BEFORE UPDATE ON queue BEGIN SELECT RAISE(ABORT, 'duplicate'); END")
					held466(t, f, want)
					require.Empty(t, events.String())
					f.checkDispatches(t, id, count, false)
					exec466(t, d, "DROP TRIGGER forbid_write")
					if old.ExecutionID != "" {
						_, err := d.queue.ProcessWorkerUpdate(t.Context(), id, api.WorkerResponse{Command: old.Command, ExecutionID: old.ExecutionID, Status: api.WORKERRESPONSE_HEARTBEAT})
						require.NoError(t, err)
					}
				})
			}
		}
	}
}

func Test466A3(t *testing.T) {
	for phase, limit := range map[string]int{"copy": 6, "prepared": 3} {
		t.Run(phase, func(t *testing.T) {
			f := phase466(t, phase, api.DISKLIBRARY_VMWARE)
			for range limit {
				f.dispatch(t, f.vm2)
			}

			refuse466(t, f.d, "writing")
			for range 3 {
				held466(t, f, loginMessage466(phase))
				f.checkDispatches(t, f.vm2, limit, false)
			}

			(&loginFixture{d: f.d}).save(t)
			code, _ := f.postCommand(t, f.vm2)
			require.Equal(t, http.StatusBadRequest, code)
			f.checkDispatches(t, f.vm2, limit, true)
			require.Equal(t, string(f.entry(t, f.vm2).MigrationStatus), f.entry(t, f.vm2).MigrationStatusMessage)
		})
	}
}

func Test466A4(t *testing.T) {
	for _, open := range []bool{false, true} {
		t.Run(fmt.Sprint(open), func(t *testing.T) {
			f := phase466(t, "copy", api.DISKLIBRARY_VMWARE)
			d, id := f.d, f.entry(t, f.vm2).ID
			gen := uuid.NewString()
			exec466(t, d, "UPDATE queue SET cursor_seq=7, cursor_deliveries=2, cursor_preview=?, cursor_generation=? WHERE id=?", open, gen, id)
			exec466(t, d, `INSERT INTO queue_cursors (queue_id, source_disk, version, state, change_id, generation, revision, publish_seq)
VALUES (?, 'root', 1, 'COMPLETE', '52 54 00 12 34 56 78 9a-bc de f0 12 34 56 78 9a/1', ?, 1, 7)`, id, gen)
			refuse466(t, d, "writing")
			for range 2 {
				held466(t, f, h1)
				var seq, deliveries, preview, rows int
				err := d.db.DB.QueryRowContext(t.Context(), `SELECT cursor_seq, cursor_deliveries, cursor_preview,
(SELECT count(*) FROM queue_cursors WHERE queue_id=queue.id AND generation=?) FROM queue WHERE id=?`, gen, id).Scan(&seq, &deliveries, &preview, &rows)
				require.NoError(t, err)
				require.Zero(t, preview)
				require.Equal(t, 2, deliveries)
				if open {
					require.Equal(t, 8, seq)
					require.Zero(t, rows)
				} else {
					require.Equal(t, 7, seq)
					require.Equal(t, 1, rows)
				}
			}
		})
	}
}

func fence466(t *testing.T, f *watchdogFixture, change func()) {
	t.Helper()
	d, id := f.d, f.vm2
	contact := d.queueHandler.LastWorkerUpdate(id)
	events := lifecycleEvents(f)
	queue := d.queue
	called := false
	d.queue = fenceQueue{queue, func() {
		called = true
		require.ErrorIs(t, d.queue.EntryBusy(id), migration.ErrEntryBusy)
		change()
	}}
	rec := httptest.NewRecorder()
	require.NoError(t, workerCommandPost(d, newWorkerCommandRequest(t.Context(), id)).Render(rec))
	d.queue = queue
	require.True(t, called)
	require.Equal(t, http.StatusBadRequest, rec.Code)
	require.Contains(t, rec.Body.String(), "changed during worker command preparation")
	require.NotContains(t, rec.Body.String(), "execution_id")
	require.NotContains(t, rec.Body.String(), "password")
	require.Empty(t, events.String())
	require.Equal(t, contact, d.queueHandler.LastWorkerUpdate(id))
	require.Zero(t, d.owners.Len())
}

func Test466A5(t *testing.T) {
	for _, mode := range []string{"writing", "stored"} {
		for _, phase := range []string{"background", "guard", "warm", "prepared", "copy", "conversion", "resend"} {
			t.Run(mode+"/"+phase, func(t *testing.T) {
				f := phase466(t, phase, api.DISKLIBRARY_VMWARE)
				d, id := f.d, f.vm2
				var admitted *migration.QueueEntry
				fence466(t, f, func() {
					admitted = f.entry(t, id)
					refuse466(t, d, mode)
				})
				require.Equal(t, admitted, f.entry(t, id))
				f.checkDispatches(t, id, 0, false)
				want := api.WORKERCOMMAND_IMPORT_DISKS
				switch phase {
				case "warm", "prepared":
					want = api.WORKERCOMMAND_FINALIZE_IMPORT
					require.Equal(t, api.MIGRATIONSTATUS_FINAL_IMPORT, admitted.MigrationStatus)
				case "conversion", "resend":
					want = api.WORKERCOMMAND_POST_IMPORT
				default:
					require.Equal(t, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, admitted.MigrationStatus)
					require.Equal(t, phase == "guard", admitted.FinalGuardDiverted)
				}

				// A fresh conversion is committed with its poll, so after the late refusal it waits as a conversion resend.
				message := loginMessage466(phase)
				if phase == "conversion" {
					message = h2
				}

				held466(t, f, message)
				(&loginFixture{d: d}).save(t)
				f.hostRead(t, id, time.Hour)
				require.Equal(t, want, f.pollWorkerCommand(t).Command)
				q := f.entry(t, id)
				require.Equal(t, admitted.ChargedHost, q.ChargedHost)
				require.Equal(t, admitted.ChargedSessions, q.ChargedSessions)
				require.NotContains(t, q.MigrationStatusMessage, blockedReasonLogin)
				if want != api.WORKERCOMMAND_POST_IMPORT {
					f.checkDispatches(t, id, 1, false)
				}
			})
		}
	}
}

func Test466A6(t *testing.T) {
	t.Run("connect", func(t *testing.T) {
		f := newCutover(t, migration.IMPORTSTAGE_FINAL)
		f.sourceErr = refusedLogin()
		code, cmd := f.postCommand(t, f.vm2)
		require.GreaterOrEqual(t, code, http.StatusBadRequest)
		require.Empty(t, cmd.ExecutionID)
		require.Zero(t, f.d.queueHandler.LastWorkerUpdate(f.vm2))
		require.True(t, f.entry(t, f.vm2).FinalPowerCheckPending)
		require.Equal(t, string(api.MIGRATIONSTATUS_FINAL_IMPORT), f.entry(t, f.vm2).MigrationStatusMessage)
		f.checkDispatches(t, f.vm2, 0, false)
		held466(t, f, h1)
		require.Equal(t, 1, f.sourceConnects)
	})

	t.Run("before connect", func(t *testing.T) {
		f := newCutover(t, migration.IMPORTSTAGE_FINAL)
		factory := source.NewVMSource
		installPrivilegeSource(t, func(src api.Source) (source.Source, error) {
			refuse466(t, f.d, "stored")
			return factory(src)
		})
		code, _ := f.postCommand(t, f.vm2)
		require.GreaterOrEqual(t, code, http.StatusBadRequest)
		require.Zero(t, f.sourceConnects)
		held466(t, f, h1)
	})

	t.Run("during connect", func(t *testing.T) {
		f := newCutover(t, migration.IMPORTSTAGE_FINAL)
		h := hangingLogin(t, false)
		done, _ := f.postCommandAsync(t, f.vm2, h)
		h.waitLogin(t)
		whileLoginHangs(t, h, func(ctx context.Context) error {
			q, err := f.d.queue.GetByInstanceUUID(ctx, f.vm1)
			if err != nil {
				return err
			}

			return f.d.queue.Update(ctx, q)
		})
		refuse466(t, f.d, "writing")
		h.release()
		require.Equal(t, http.StatusBadRequest, result(t, done).code)
		require.Zero(t, f.d.queueHandler.LastWorkerUpdate(f.vm2))
		held466(t, f, h1)
	})

	t.Run("after merge", func(t *testing.T) {
		f := newCutover(t, migration.IMPORTSTAGE_FINAL)
		fence466(t, f, func() {
			require.True(t, f.entry(t, f.vm2).FinalPowerCheckPending)
			refuse466(t, f.d, "writing")
		})
		held466(t, f, h1)
		require.True(t, f.entry(t, f.vm2).Placement.Running)
		(&loginFixture{d: f.d}).save(t)
		f.sourceOn = true
		cmd := f.pollWorkerCommand(t)
		require.Equal(t, 2, f.sourceConnects)
		q := f.entry(t, f.vm2)
		require.True(t, q.ShouldRestoreSource())
		f.sourceErr = errors.New("offline")
		require.Equal(t, http.StatusInternalServerError, f.postFailure(t, q.SecretToken, cmd.ExecutionID, cmd.Command))
		require.Equal(t, migration.RestoreOwed, f.entry(t, f.vm2).Obligations)
	})
}

func Test466A7(t *testing.T) {
	f := phase466(t, "copy", api.DISKLIBRARY_VMWARE)
	fence466(t, f, func() {
		refuse466(t, f.d, "writing")
		(&loginFixture{d: f.d}).save(t)
	})
	f.checkDispatches(t, f.vm2, 0, false)
	var src api.Source
	require.NoError(t, json.Unmarshal(f.pollWorkerCommand(t).Source, &src))
	require.Equal(t, "replacement", putProperties(t, src.Properties).Password)
}

func Test466A8(t *testing.T) {
	f := newSplitFixture(t)
	ctx := t.Context()
	f.source(t, "healthy")
	good := f.instance(t, "good", "healthy")
	bad := make([]migration.Instance, 0, 8)
	for i := range 8 {
		inst := f.instance(t, fmt.Sprintf("bad%d", i), "src")
		inst.Overrides.IgnoreRestrictions = i&1 != 0
		inst.Properties.Disks[0].BackgroundImportVerified = i&2 == 0
		if i&1 != 0 {
			// A Windows VM with no driver artifact keeps a local block reason next to the login refusal.
			inst.Properties.OS = "windows"
			inst.Properties.OSDescription = "Windows Server 2025"
		}

		require.NoError(t, f.d.instance.Update(ctx, &inst, true))
		bad = append(bad, inst)
	}

	// The batch of the split fixture's entries, created here like splitFixture.batch does.
	_, err := f.d.batch.Create(ctx, migration.Batch{
		Name:              "b1",
		Defaults:          api.BatchDefaults{Placement: api.BatchPlacement{Target: "default", TargetProject: "default", StoragePool: "default"}},
		Status:            api.BATCHSTATUS_DEFINED,
		IncludeExpression: "true",
		Config: api.BatchConfig{
			BackgroundSyncInterval:   api.AsDuration(10 * time.Minute),
			FinalBackgroundSyncLimit: api.AsDuration(10 * time.Minute),
		},
	})
	require.NoError(t, err)
	_, err = f.d.batch.UpdateStatusByName(ctx, "b1", api.BATCHSTATUS_RUNNING, string(api.BATCHSTATUS_RUNNING))
	require.NoError(t, err)
	f.queue(t, good, api.MIGRATIONSTATUS_BLOCKED, "waiting")
	for i, inst := range bad {
		status := api.MIGRATIONSTATUS_WAITING
		if i&1 != 0 {
			status = api.MIGRATIONSTATUS_BLOCKED
		}

		f.queue(t, inst, status, "waiting")
		if i >= 4 {
			q := f.entry(t, inst.UUID)
			q.DiskLibrary = api.DISKLIBRARY_OPENVDDK
			require.NoError(t, f.d.queue.Update(ctx, q))
		}
	}

	refuse466(t, f.d, "writing")
	noVCenter(t)
	state, err := f.d.queueHandler.GetMigrationState(ctx, api.BATCHSTATUS_RUNNING, api.MIGRATIONSTATUS_WAITING, api.MIGRATIONSTATUS_BLOCKED)
	require.NoError(t, err)
	f.d.dropUncheckedEntries(state)
	require.Len(t, state.Queue(), 1)
	require.Contains(t, state.Queue(), good.UUID)
	ready, err := f.d.reassessBlockedInstances(ctx, new([]loginKey))
	require.NoError(t, err)
	require.Len(t, ready.Queue(), 1)
	require.Contains(t, ready.Queue(), good.UUID)
	for i, inst := range bad {
		q := f.entry(t, inst.UUID)
		require.Equal(t, api.MIGRATIONSTATUS_BLOCKED, q.MigrationStatus)
		first, local, _ := strings.Cut(q.MigrationStatusMessage, "\n")
		require.Equal(t, blockedLoginRefused, first)
		require.NotContains(t, local, blockedReasonLogin)
		if i&1 != 0 {
			require.Contains(t, local, blockedReasonArtifact)
		}
	}
}

func Test466A9(t *testing.T) {
	for _, stored := range []bool{false, true} {
		t.Run(fmt.Sprint(stored), func(t *testing.T) {
			f := newAdmissionFixture(t, `, "create_limit": 1, "worker_lookahead": 0`)
			f.source(t, "src", admissionOneImport)
			f.source(t, "free", admissionNoLimitSource)
			f.source(t, "good", admissionNoLimitSource)
			f.batch(t, "b1", time.Time{})
			a := f.vm(t, "a", "src", "b1", true)
			b := f.vm(t, "b", "free", "b1", true)
			c := f.vm(t, "c", "good", "b1", true)
			ctx, d := t.Context(), f.d
			q := f.entry(t, b)
			q.DiskLibrary = api.DISKLIBRARY_OPENVDDK
			require.NoError(t, d.queue.Update(ctx, q))
			// Entry a copies with VDDK: the admission holds both libraries.
			q = f.entry(t, a)
			q.DiskLibrary = api.DISKLIBRARY_VMWARE
			require.NoError(t, d.queue.Update(ctx, q))
			left, err := d.source.GetByName(ctx, "src")
			require.NoError(t, err)
			right, err := d.source.GetByName(ctx, "free")
			require.NoError(t, err)
			publish := func() {
				for _, src := range []migration.Source{*left, *right} {
					key, fresh := d.publishLoginRefusal(src)
					if fresh && stored {
						d.storeRefusal(ctx, key, "")
					}
				}
			}

			// The refusal comes while the target memory is read, before the admission transaction.
			f.memoryRead(t, func(name string) target.TargetCapacity {
				publish()
				return target.TargetCapacity{Snapshot: migration.TargetCapacitySnapshot{Target: name, Status: migration.CapacityRead, Members: []migration.MemberCapacity{{Name: "none", TotalBytes: 1 << 50, ObservedAt: time.Now()}}}}
			})

			state, err := f.admit(t)
			require.NoError(t, err)
			f.requireStatus(t, api.MIGRATIONSTATUS_BLOCKED, a, b)
			f.requireStatus(t, api.MIGRATIONSTATUS_CREATING, c)
			require.Len(t, state.Queue(), 1)
			require.Equal(t, 1, d.target.GetCachedCreations("tgt"))
			for _, id := range []uuid.UUID{a, b} {
				q := f.entry(t, id)
				require.Equal(t, blockedLoginRefused, q.MigrationStatusMessage)
				var generation string
				require.NoError(t, d.db.DB.QueryRowContext(ctx, "SELECT cursor_generation FROM queue WHERE id=?", q.ID).Scan(&generation))
				require.Empty(t, generation)
			}

			if stored {
				require.False(t, d.loginPending(*left))
				require.False(t, d.loginPending(*right))
			}
		})
	}
}

func Test466A10(t *testing.T) {
	f := phase466(t, "copy", api.DISKLIBRARY_VMWARE)
	id, d := f.vm2, f.d
	c := newStallClock(t)
	exec := f.dispatch(t, id)
	reg, ok := d.queue.(workerProgressRegistry)
	require.True(t, ok)
	visit := migration.VisitOf(*f.entry(t, id))
	reg.ConsumeStallRestart(id, visit)
	beat := func() { f.heartbeat(t, c, id, exec, api.WorkerStageCopy, 7) }
	beat()
	c.now = c.now.Add(30 * time.Minute)
	beat()
	refuse466(t, d, "writing")
	for range 3 {
		held466(t, f, h1)
		_, ok = reg.WorkerProgress(id)
		require.False(t, ok)
		require.NoError(t, d.queueHandler.InitWorkerCache(map[uuid.UUID]time.Time{id: c.now}))
		f.pass(t)
		require.Empty(t, f.vm.execs)
		require.Equal(t, 1, reg.StallRestarts(id, visit))
		c.now = c.now.Add(time.Hour)
	}

	beat()
	p, err := d.queue.BeginWorkerPoll(t.Context(), id)
	require.NoError(t, err)
	defer p.Abort()
	c.now = c.now.Add(time.Minute)
	beat()
	require.NoError(t, p.Complete(t.Context()))
	last, ok := reg.WorkerProgress(id)
	require.True(t, ok)
	require.Equal(t, c.now, last.LastSample)
	require.Equal(t, exec, last.ExecutionID)
	f.checkDispatches(t, id, 1, false)
	f.stallAt(t, c, id, exec, api.WorkerStageCopy, 7, 29*time.Minute)
	require.Equal(t, 1, restarts(f))
	require.Equal(t, 2, reg.StallRestarts(id, visit))
}

func Test466A11(t *testing.T) {
	for _, phase := range []string{"background", "warm", "conversion", "copy", "pending", "prepared", "resend"} {
		for _, heartbeat := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/%t", phase, heartbeat), func(t *testing.T) {
				f := phase466(t, phase, api.DISKLIBRARY_VMWARE)
				id, d := f.vm2, f.d
				refuse466(t, d, "writing")
				now := f.silent(t, id, 0, heartbeat)
				useClock(t, &now)
				for range 3 {
					held466(t, f, loginMessage466(phase))
					now = d.queueHandler.LastWorkerUpdate(id)
					f.pass(t)
					require.Empty(t, f.vm.execs)
				}

				restart, stop := 5*time.Minute, 15*time.Minute
				if !heartbeat && f.entry(t, id).MigrationStatus != api.MIGRATIONSTATUS_IDLE {
					restart, stop = time.Hour, 2*time.Hour
				}

				last := now
				now = last.Add(restart)
				f.pass(t)
				if phase == "resend" {
					require.Empty(t, f.vm.execs)
				} else {
					require.Equal(t, 1, restarts(f))
				}

				now = last.Add(stop)
				f.pass(t)
				require.Equal(t, api.MIGRATIONSTATUS_ERROR, f.entry(t, id).MigrationStatus)
				require.Zero(t, f.sourceConnects)
			})
		}
	}

	t.Run("exhausted", func(t *testing.T) {
		f := newCutover(t, migration.IMPORTSTAGE_FINAL)
		f.finalAtLimit(t, false)
		f.refuseImport(t, f.vm2, 3)
		refuse466(t, f.d, "writing")
		held466(t, f, h2)
		f.pass(t)
		require.Equal(t, api.MIGRATIONSTATUS_ERROR, f.entry(t, f.vm2).MigrationStatus)
	})
}

func Test466A12(t *testing.T) {
	for _, status := range []api.BatchStatusType{api.BATCHSTATUS_RUNNING, api.BATCHSTATUS_STOPPED, api.BATCHSTATUS_ERROR} {
		// A refusal between the preparation and the publication of a fresh conversion leaves a POST_IMPORT that its next
		// poll holds as a resend (H2); only a finished final import keeps the no-reset guarantee (H3).
		for _, late := range []bool{false} {
			t.Run(fmt.Sprintf("%s/%t", status, late), func(t *testing.T) {
				f := newCutover(t, migration.IMPORTSTAGE_FINAL)
				d, id, ctx := f.d, f.vm2, t.Context()
				f.expiredFinalImport(t, true)
				now := time.Now().UTC()
				exec466(t, d, "UPDATE migration_windows SET start=?, end=? WHERE name='night'", now.Add(-time.Hour), now.Add(time.Hour))
				cmd := f.pollWorkerCommand(t)
				_, err := d.queue.ProcessWorkerUpdate(ctx, id, api.WorkerResponse{Command: cmd.Command, ExecutionID: cmd.ExecutionID, Status: api.WORKERRESPONSE_SUCCESS})
				require.NoError(t, err)
				_, err = d.batch.UpdateStatusByName(ctx, "b1", status, "")
				require.NoError(t, err)
				if late {
					fence466(t, f, func() {
						require.Equal(t, api.MIGRATIONSTATUS_IDLE, f.entry(t, id).MigrationStatus)
						refuse466(t, d, "writing")
					})
				} else {
					refuse466(t, d, "writing")
				}

				held466(t, f, h3)
				exec466(t, d, "UPDATE migration_windows SET end=? WHERE name='night'", now.Add(-time.Minute))
				for range 2 {
					require.NoError(t, d.finalizeCompleteInstances(ctx))
					held466(t, f, h3)
					q := f.entry(t, id)
					require.Equal(t, api.MIGRATIONSTATUS_IDLE, q.MigrationStatus)
					require.Equal(t, migration.IMPORTSTAGE_COMPLETE, q.ImportStage)
					require.True(t, q.IsCommitted())
					require.Equal(t, sql.NullString{String: "night", Valid: true}, q.MigrationWindowName)
					require.Zero(t, f.sourceConnects)
					require.Zero(t, f.targetConnects)
				}

				(&loginFixture{d: d}).save(t)
				code, idle := f.postCommand(t, id)
				require.Equal(t, http.StatusOK, code)
				require.Equal(t, api.WORKERCOMMAND_IDLE, idle.Command)
				require.Equal(t, hw, f.entry(t, id).MigrationStatusMessage)
			})
		}
	}
}

func Test466A13(t *testing.T) {
	for _, initial := range []string{"failed", "stored"} {
		for _, action := range []string{"same", "replace", "renew", "invalid", "commit"} {
			if initial == "stored" && action == "renew" {
				continue
			}

			t.Run(initial+"/"+action, func(t *testing.T) {
				p := newCredentialPUT(t)
				d, ctx := p.d, t.Context()
				close(d.migrationCh)
				entries, err := d.queue.GetAllByState(ctx, api.MIGRATIONSTATUS_BACKGROUND_IMPORT)
				require.NoError(t, err)
				require.Len(t, entries, 1)
				id := entries[0].InstanceUUID
				f := &watchdogFixture{sourceHostFixture: &sourceHostFixture{d: d, vm2: id}}
				refuse466(t, d, initial)
				held466(t, f, h1)
				row := p.stored(t)
				var change func(*api.SourcePut)
				switch action {
				case "replace":
					change = changedLogin(t, "user", "new")
				case "renew":
					p.during = func() {
						_, fresh := d.publishLoginRefusal(row)
						require.False(t, fresh)
					}

				case "invalid":
					change = changedLogin(t, "user", "")
				case "commit":
					exec466(t, d, "PRAGMA foreign_keys = ON")
					exec466(t, d, "CREATE TABLE probe (id INTEGER PRIMARY KEY, parent INTEGER REFERENCES probe(id) DEFERRABLE INITIALLY DEFERRED)")
					exec466(t, d, "CREATE TRIGGER fail_commit AFTER UPDATE OF properties ON sources BEGIN INSERT INTO probe VALUES (1, 2); END")
				}

				rec := p.request(t, row, change)
				released := action == "same" || action == "replace"
				if released {
					require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
					require.Equal(t, api.WORKERCOMMAND_IMPORT_DISKS, f.pollWorkerCommand(t).Command)
					require.Equal(t, string(api.MIGRATIONSTATUS_BACKGROUND_IMPORT), f.entry(t, id).MigrationStatusMessage)
				} else {
					require.GreaterOrEqual(t, rec.Code, http.StatusBadRequest)
					if action == "commit" {
						require.Contains(t, rec.Body.String(), "Failed commit transaction")
					}

					held466(t, f, h1)
				}

				_, err = d.target.Create(ctx, migration.Target{Name: "tgt", TargetType: api.TARGETTYPE_INCUS, Properties: json.RawMessage(`{"endpoint":"bar","connection_timeout":"10m","connectivity_status":"OK"}`)})
				require.NoError(t, err)
				a := &admissionFixture{d: d}
				a.poolSpace(t, 1<<50)
				a.memoryRead(t, func(name string) target.TargetCapacity {
					return target.TargetCapacity{Snapshot: migration.TargetCapacitySnapshot{Target: name, Status: migration.CapacityRead, Members: []migration.MemberCapacity{{Name: "none", TotalBytes: 1 << 50, ObservedAt: time.Now()}}}}
				})
				vm := a.vm(t, "next", "src", "b1", true)
				_, err = a.admit(t)
				require.NoError(t, err)
				if released {
					a.requireStatus(t, api.MIGRATIONSTATUS_CREATING, vm)
					_, err = d.batch.UpdateStatusByName(ctx, "b1", api.BATCHSTATUS_STOPPED, "")
					require.NoError(t, err)
					_, err = d.queue.UpdateStatusByUUID(ctx, id, api.MIGRATIONSTATUS_IDLE, h1, migration.IMPORTSTAGE_FINAL, nil)
					require.NoError(t, err)
					code, cmd := f.postCommand(t, id)
					require.Equal(t, http.StatusOK, code)
					require.Equal(t, api.WORKERCOMMAND_IDLE, cmd.Command)
					require.Equal(t, "Waiting for the batch to run", f.entry(t, id).MigrationStatusMessage)
				} else {
					a.requireStatus(t, api.MIGRATIONSTATUS_BLOCKED, vm)
				}
			})
		}
	}
}

func Test466A14(t *testing.T) {
	for _, phase := range []string{"background", "warm", "conversion", "copy", "pending", "prepared", "resend"} {
		for _, power := range []string{"on", "off", "suppressed"} {
			t.Run(phase+"/"+power, func(t *testing.T) {
				f := phase466(t, phase, api.DISKLIBRARY_VMWARE)
				now := time.Now().UTC()
				useClock(t, &now)
				id := f.vm2
				q := f.entry(t, id)
				q.Placement.Running = power != "off"
				q.FinalRestoreSuppressed = power == "suppressed"
				require.NoError(t, f.d.queue.Update(t.Context(), q))
				refuse466(t, f.d, "stored")
				held466(t, f, loginMessage466(phase))
				code := f.cancelMember(t, "0")
				q = f.entry(t, id)
				require.Equal(t, api.MIGRATIONSTATUS_CANCELED, q.MigrationStatus)
				require.Empty(t, q.MigrationStatusMessage)
				require.Zero(t, f.sourceConnects)
				if phase == "copy" || phase == "pending" || phase == "prepared" {
					require.Len(t, f.vm.execs, 1)
					require.True(t, stopCommand(f.vm.execs[0]))
				} else {
					require.Empty(t, f.vm.execs)
				}

				if power != "on" || (phase != "conversion" && phase != "prepared" && phase != "resend") {
					require.Equal(t, http.StatusOK, code)
					require.Zero(t, q.Obligations)
					return
				}

				require.Equal(t, http.StatusInternalServerError, code)
				require.Equal(t, migration.RestoreOwed, q.Obligations)
				save := func() { (&loginFixture{d: f.d}).save(t) }
				save()
				f.sourceErr = refusedLogin()
				now = now.Add(sourceRestoreSettle)
				f.pass(t)
				require.Equal(t, 1, f.sourceConnects)
				require.Equal(t, migration.RestoreOwed, f.entry(t, id).Obligations)
				f.reopenFailureDB(t)
				f.pass(t)
				require.Equal(t, 1, f.sourceConnects)
				f.sourceErr = nil
				save()
				for range 3 {
					now = now.Add(sourceRestoreSettle)
					f.pass(t)
				}

				require.Equal(t, 1, f.powerOns)
				require.Zero(t, f.entry(t, id).Obligations)
			})
		}
	}
}

// The start event of a final import shows the power state that the final power check observed, which the publication
// stores (#466, step-6 review).
func Test466FinalStartEventShowsTheObservedPower(t *testing.T) {
	for _, running := range []bool{false, true} {
		t.Run(fmt.Sprint(running), func(t *testing.T) {
			f := newWatchdogFixture(t)
			close(f.d.migrationCh)
			f.pendingFinal(t, !running)
			f.sourceOn = running
			var events []api.EventLifecycle
			var mu sync.Mutex
			f.d.logHandler.AddHandler(lifecycleRecorder{mu: &mu, events: &events})
			code, _ := f.postCommand(t, f.vm2)
			require.Equal(t, http.StatusOK, code)
			require.Equal(t, running, f.entry(t, f.vm2).Placement.Running)
			mu.Lock()
			defer mu.Unlock()
			require.Len(t, events, 1)
			var details struct {
				Placement api.Placement `json:"placement"`
			}

			require.NoError(t, json.Unmarshal(events[0].Metadata, &details))
			require.Equal(t, running, details.Placement.Running)
		})
	}
}

// A cancel removes the post-import wait message, which tells the operator to cancel (#466, step-6 review).
func Test466CancelClearsThePostImportWait(t *testing.T) {
	f := newWatchdogFixture(t)
	ctx := t.Context()
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_COMPLETE, false)
	q := f.entry(t, f.vm2)
	q.MigrationStatusMessage = hw
	require.NoError(t, f.d.queue.Update(ctx, q))
	_, _, err := f.d.queue.CancelByUUID(ctx, f.vm2)
	require.NoError(t, err)
	q = f.entry(t, f.vm2)
	require.Equal(t, api.MIGRATIONSTATUS_CANCELED, q.MigrationStatus)
	require.Empty(t, q.MigrationStatusMessage)
}

// lifecycleRecorder keeps the lifecycle events that the log handler sends to it.
type lifecycleRecorder struct {
	mu     *sync.Mutex
	events *[]api.EventLifecycle
}

func (r lifecycleRecorder) Enabled(context.Context, slog.Level) bool {
	return true
}

func (r lifecycleRecorder) Handle(_ context.Context, record slog.Record) error {
	record.Attrs(func(attr slog.Attr) bool {
		event, ok := attr.Value.Any().(api.EventLifecycle)
		if ok {
			r.mu.Lock()
			*r.events = append(*r.events, event)
			r.mu.Unlock()
		}

		return true
	})

	return nil
}

func (r lifecycleRecorder) WithAttrs([]slog.Attr) slog.Handler {
	return r
}

func (r lifecycleRecorder) WithGroup(string) slog.Handler {
	return r
}

// A worker of a refused source waits for no copy, so it holds no import place in the creation forecast: a healthy entry
// of another source on the same target gets its worker (#466, step-6 review).
func Test466ForecastSkipsARefusedSource(t *testing.T) {
	f := newAdmissionFixture(t, `, "import_limit": 1, "worker_lookahead": 0`)
	f.source(t, "src", admissionNoLimitSource)
	f.source(t, "good", admissionNoLimitSource)
	f.batch(t, "b1", time.Time{})
	a := f.vm(t, "a", "src", "b1", true)
	b := f.vm(t, "b", "good", "b1", true)
	ctx, d := t.Context(), f.d
	_, err := d.queue.UpdateStatusByUUID(ctx, a, api.MIGRATIONSTATUS_IDLE, "Waiting for migration window", migration.IMPORTSTAGE_FINAL, nil)
	require.NoError(t, err)

	// A healthy warm worker holds the only import place of the target.
	_, err = f.admit(t)
	require.NoError(t, err)
	entry := f.entry(t, b)
	require.Equal(t, api.MIGRATIONSTATUS_WAITING, entry.MigrationStatus)
	require.Contains(t, entry.MigrationStatusMessage, `target "tgt" has no free import place`)

	// With its source refused, the worker waits for no copy and the healthy entry gets its worker.
	src, err := d.source.GetByName(ctx, "src")
	require.NoError(t, err)
	d.publishLoginRefusal(*src)
	_, err = f.admit(t)
	require.NoError(t, err)
	f.requireStatus(t, api.MIGRATIONSTATUS_CREATING, b)
}

// After the source works again, an entry that waits for its background import verification shows that wait, not the
// login refusal (#466, step-8 review).
func Test466RestoredSourceReplacesTheRefusalBlock(t *testing.T) {
	f := newSplitFixture(t)
	ctx := t.Context()
	inst := f.instance(t, "vm", "src")
	inst.Overrides.IgnoreRestrictions = true
	inst.Properties.Disks[0].BackgroundImportVerified = false
	require.NoError(t, f.d.instance.Update(ctx, &inst, true))
	require.True(t, inst.NeedsBackgroundImportVerification())
	_, err := f.d.batch.Create(ctx, migration.Batch{
		Name:              "b1",
		Defaults:          api.BatchDefaults{Placement: api.BatchPlacement{Target: "default", TargetProject: "default", StoragePool: "default"}},
		Status:            api.BATCHSTATUS_DEFINED,
		IncludeExpression: "true",
		Config: api.BatchConfig{
			BackgroundSyncInterval:   api.AsDuration(10 * time.Minute),
			FinalBackgroundSyncLimit: api.AsDuration(10 * time.Minute),
		},
	})
	require.NoError(t, err)
	_, err = f.d.batch.UpdateStatusByName(ctx, "b1", api.BATCHSTATUS_RUNNING, string(api.BATCHSTATUS_RUNNING))
	require.NoError(t, err)
	f.queue(t, inst, api.MIGRATIONSTATUS_WAITING, "waiting")
	noVCenter(t)

	src, err := f.d.source.GetByName(ctx, "src")
	require.NoError(t, err)
	key, fresh := f.d.publishLoginRefusal(*src)
	require.True(t, fresh)
	_, err = f.d.reassessBlockedInstances(ctx, new([]loginKey))
	require.NoError(t, err)
	q := f.entry(t, inst.UUID)
	require.Equal(t, api.MIGRATIONSTATUS_BLOCKED, q.MigrationStatus)
	require.Equal(t, blockedLoginRefused, q.MigrationStatusMessage)

	// The credentials work again; the verification logs in but can not finish (the VM stays unverified).
	f.d.clearLoginRefusal(*src, map[loginKey]uint64{key: f.d.pendingRefusals()[key]})
	require.False(t, f.d.loginPending(*src))
	installPrivilegeSource(t, func(api.Source) (source.Source, error) {
		return &source.SourceMock{
			TimeoutFunc:    func() time.Duration { return time.Minute },
			ConnectFunc:    func(context.Context) error { return nil },
			DisconnectFunc: func(context.Context) error { return nil },
			// The VM is not among the verified VMs, as when its datastore can not be resolved.
			VerifyBackgroundImportFunc: func(context.Context, migration.Instances) (migration.Instances, error) {
				return migration.Instances{}, nil
			},
		}, nil
	})

	_, err = f.d.reassessBlockedInstances(ctx, new([]loginKey))
	require.NoError(t, err)
	q = f.entry(t, inst.UUID)
	require.Equal(t, api.MIGRATIONSTATUS_BLOCKED, q.MigrationStatus)
	require.Equal(t, migration.VerificationWaitMessage, q.MigrationStatusMessage)
}

// A cancel clears the refusal advice and the verification wait of a blocked entry (#466, step-8 review).
func Test466CancelClearsTheBlockMessages(t *testing.T) {
	for i, message := range []string{blockedLoginRefused, migration.VerificationWaitMessage, api.WorkerLoginRefusedText, api.WorkerLoginDeniedText + api.WorkerLoginSourceOffText} {
		t.Run(fmt.Sprintf("%d %s", i, message[:12]), func(t *testing.T) {
			f := newWatchdogFixture(t)
			ctx := t.Context()
			f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_BLOCKED, migration.IMPORTSTAGE_BACKGROUND, false)
			q := f.entry(t, f.vm2)
			q.MigrationStatusMessage = message
			require.NoError(t, f.d.queue.Update(ctx, q))
			_, _, err := f.d.queue.CancelByUUID(ctx, f.vm2)
			require.NoError(t, err)
			q = f.entry(t, f.vm2)
			require.Equal(t, api.MIGRATIONSTATUS_CANCELED, q.MigrationStatus)
			require.Empty(t, q.MigrationStatusMessage)
		})
	}
}
