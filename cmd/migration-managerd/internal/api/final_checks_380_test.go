package api

import (
	"bytes"
	"context"
	"crypto/x509"
	"errors"
	"net/http"
	"strings"
	"sync/atomic"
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
	private380 = "private-380"
	refused380 = "VMware source refused the login: automatic logins are suspended. If the password was restored in vCenter, re-save the source unchanged. If the username or password changed, update the source credentials and save. Both actions are allowed while batches run."
	stale380   = "The source changed, is missing or is no longer a VMware source. No login was attempted."
	read380    = "The manager could not read the current source from the database. No login was attempted."
	check380   = " Target cutover is on hold. The manager checks again automatically. Verify both VMs before canceling. Cancellation or a migration-window reset may restart the source VM."
	reset380   = " The migration window ended. The source VM restart and migration-window reset are pending. The manager checks again automatically."
	revert380  = " The manager did not restart the source VM after the final migration step failed. Check both VMs before starting either."
	fresh380   = "VMware login refused, automatic logins suspended until the source is updated"
)

type finalLoginProbe struct {
	migration.SourceService
	put       credentialPUT
	log       *bytes.Buffer
	inventory holdSource
	made      []string
	attempts  []api.Source
	logouts   int
	writes    int
	timeout   time.Duration
	connect   func(context.Context, string) error
	read      func(*migration.Source) error
	mark      func(context.Context, string, []byte) (bool, error)
}

func (p *finalLoginProbe) GetByName(ctx context.Context, name string) (*migration.Source, error) {
	src, err := p.SourceService.GetByName(ctx, name)
	if err == nil && name == "src" && p.read != nil {
		err = p.read(src)
	}

	return src, err
}

func (p *finalLoginProbe) MarkLoginRefused(ctx context.Context, name string, original []byte) (bool, error) {
	p.writes++
	if p.mark != nil {
		return p.mark(ctx, name, original)
	}

	return p.SourceService.MarkLoginRefused(ctx, name, original)
}

func probeFinalLogins(t *testing.T, d *Daemon) *finalLoginProbe {
	t.Helper()
	p := &finalLoginProbe{
		SourceService: d.source,
		put:           credentialPUT{loginFixture: &loginFixture{d: d}},
		timeout:       time.Second,
		log:           captureLog(t),
	}

	row := p.put.stored(t)
	row.Properties = []byte(`{"endpoint":"VC.example","username":"user","password":"private-380","connectivity_status":"OK"}`)
	require.NoError(t, row.SetDefaults())
	_, err := d.db.DB.ExecContext(t.Context(), "UPDATE sources SET properties = ? WHERE name = ?", row.Properties, row.Name)
	require.NoError(t, err)
	d.source = p
	useHoldSource(t, &p.inventory)
	makeClient := source.NewVMSource
	installPrivilegeSource(t, func(src api.Source) (source.Source, error) {
		p.made = append(p.made, src.Name)
		client, err := makeClient(src)
		if err != nil {
			return nil, err
		}

		mock, ok := client.(*source.SourceMock)
		if !ok {
			return nil, errors.New("unexpected source client")
		}

		mock.DoBasicConnectivityCheckFunc = func() (api.ExternalConnectivityStatus, *x509.Certificate) {
			return api.EXTERNALCONNECTIVITYSTATUS_OK, nil
		}

		mock.TimeoutFunc = func() time.Duration { return p.timeout }
		mock.ConnectFunc = func(ctx context.Context) error {
			p.attempts = append(p.attempts, src)
			if p.connect != nil {
				return p.connect(ctx, src.Name)
			}

			return nil
		}

		powerOn := mock.PowerOnVMFunc
		mock.PowerOnVMFunc = func(ctx context.Context, id uuid.UUID) error {
			calls := mock.ConnectCalls()
			if len(calls) != 1 || errors.Is(calls[0].Ctx.Err(), context.Canceled) {
				t.Error("source restart needs a live login context for SOAP keepalive")
			}

			return powerOn(ctx, id)
		}

		mock.DisconnectFunc = func(context.Context) error {
			p.logouts++
			return nil
		}

		return mock, nil
	})

	t.Cleanup(func() { require.NotContains(t, p.log.String(), private380) })
	return p
}

// Count the PUT connectivity check and the resulting sync separately from finalizer logins.
func (p *finalLoginProbe) save(t *testing.T, replace bool) {
	t.Helper()
	before := p.put.stored(t)
	all, err := p.put.d.instance.GetAllBySource(t.Context(), before.Name)
	require.NoError(t, err)
	p.connect = nil
	p.inventory.vms = all
	password := private380
	var change func(*api.SourcePut)
	if replace {
		password = "replacement"
		change = changedLogin(t, "user", password)
	}

	n := len(p.attempts)
	rec := p.put.request(t, before, change)
	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
	require.Len(t, p.attempts, n+2)
	saved := p.put.stored(t)
	require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_OK, saved.GetExternalConnectivityStatus())
	require.Equal(t, password, putProperties(t, saved.Properties).Password)
	require.True(t, p.put.d.allowLogin(t.Context(), saved))
	p.attempts = nil
	p.logouts = 0
	p.inventory.vms = nil
	p.inventory.requested = nil
}

func (p *finalLoginProbe) diagnostic(t *testing.T, level string, message string, count int) {
	t.Helper()
	match := "level=" + level + " msg=\"" + message + "\""
	require.Equal(t, count, strings.Count(p.log.String(), match), p.log.String())
	for line := range strings.SplitSeq(p.log.String(), "\n") {
		if strings.Contains(line, match) {
			require.Contains(t, line, "source=src")
			require.Contains(t, line, "batch=b1")
			require.Contains(t, line, "instance=/dc/vm/vm2")
		}
	}
}

func TestFinalLoginRecovery(t *testing.T) {
	for _, tc := range []struct {
		name    string
		replace bool
		status  api.MigrationStatusType
		message string
	}{
		{"unchanged", false, api.MIGRATIONSTATUS_FINISHED, string(api.MIGRATIONSTATUS_FINISHED)},
		{"replacement", true, api.MIGRATIONSTATUS_FINISHED, string(api.MIGRATIONSTATUS_FINISHED)},
		{"omitted", false, api.MIGRATIONSTATUS_WORKER_DONE, finalCheckHoldMessage},
		{"ambiguous", true, api.MIGRATIONSTATUS_WORKER_DONE, finalCheckHoldMessage},
		{"unreachable", true, api.MIGRATIONSTATUS_WORKER_DONE, "Final migration checks pending."},
		{"running", false, api.MIGRATIONSTATUS_ERROR, finalRunningMessage},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, h, id1, id2 := holdFixture(t, true)
			d, ctx := f.d, t.Context()
			p := probeFinalLogins(t, d)
			p.connect = func(context.Context, string) error { return refusedLogin() }
			writes := &countingQueue{QueueService: d.queue, updates: map[uuid.UUID]int{}}
			d.queue = writes
			for range 2 {
				require.NoError(t, d.finalizeCompleteInstances(ctx))
				d.wakeState().notify(f.vm1)
				d.wakeState().notify(f.vm2)
				require.NoError(t, d.finalizeInstances(ctx, d.wakeState().take()))
				require.Zero(t, d.owners.Len())
			}

			for _, id := range []uuid.UUID{f.vm1, f.vm2} {
				q := storedEntry(t, f, id)
				require.Equal(t, api.MIGRATIONSTATUS_WORKER_DONE, q.MigrationStatus)
				require.Equal(t, refused380+check380, q.MigrationStatusMessage)
				require.Equal(t, 1, writes.updates[id])
			}

			require.Len(t, p.attempts, 1)
			require.Empty(t, p.inventory.requested)
			require.Empty(t, h.calls)
			require.Zero(t, p.logouts)
			require.Equal(t, 1, p.writes)
			require.Equal(t, 1, strings.Count(p.log.String(), fresh380))
			require.Contains(t, p.log.String(), "task=final-checks")
			require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_AUTH_ERROR, p.put.stored(t).GetExternalConnectivityStatus())

			p.save(t, tc.replace)
			state := runningState(t, f)
			one, two := stopped(state, f.vm1), stopped(state, f.vm2)
			require.Equal(t, refused380+check380, state["b1"].QueueEntries[f.vm1].MigrationStatusMessage)
			one.Properties.Running = tc.name == "running"
			p.inventory.vms = migration.Instances{one, two}
			switch tc.name {
			case "omitted":
				p.inventory.vms = migration.Instances{two}
			case "ambiguous":
				p.inventory.vms = append(p.inventory.vms, one)
			case "unreachable":
				h.detailsErr = errors.New("target down")
			}

			require.NoError(t, d.finalizeCompleteInstances(ctx))
			require.Len(t, p.attempts, 1)
			require.Equal(t, p.put.stored(t).Properties, p.attempts[0].Properties)
			require.Len(t, p.inventory.requested, 1)
			require.ElementsMatch(t, []string{id1, id2}, p.inventory.requested[0])
			require.Equal(t, 1, p.logouts)
			require.Empty(t, p.inventory.powerOns)
			got := storedEntry(t, f, f.vm1)
			require.Equal(t, tc.status, got.MigrationStatus)
			require.Equal(t, tc.message, got.MigrationStatusMessage)
			if tc.status != api.MIGRATIONSTATUS_FINISHED {
				require.NotContains(t, h.calls, "inspect vm1")
			}
		})
	}
}

func TestFinalLoginExactRecovery(t *testing.T) {
	f, h, _, _ := holdFixture(t, true)
	p := probeFinalLogins(t, f.d)
	h.detailsErr = errors.New("target down")
	p.inventory.vms = migration.Instances{stopped(runningState(t, f), f.vm1)}
	unrelated := refused380 + check380 + " Different message."
	for _, previous := range []string{finalCheckHoldMessage, refused380 + check380, stale380 + check380, read380 + check380, unrelated} {
		q := f.entry(t, f.vm1)
		q.MigrationStatusMessage = previous
		require.NoError(t, f.d.queue.Update(t.Context(), q))
		require.NoError(t, f.d.finalizeInstances(t.Context(), map[uuid.UUID]bool{f.vm1: true}))
		want := "Final migration checks pending."
		if previous == unrelated {
			want = previous
		}

		require.Equal(t, want, f.entry(t, f.vm1).MigrationStatusMessage)
	}
}

func TestFinalLoginIsolation(t *testing.T) {
	for _, tc := range []struct {
		name    string
		other   string
		running bool
	}{
		{"healthy first", "a", true},
		{"refused first", "z", false},
		{"read failure", "z", true},
		{"write failure", "a", false},
		{"changed entry", "z", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, h, id, _ := holdFixture(t, tc.running)
			d, ctx := f.d, t.Context()
			other := storedRecord(t, f, f.vm2)
			other.Source = createInventorySource(t, d, tc.other).Name
			other.Properties.SourceSpecificID = id
			require.NoError(t, d.instance.Update(ctx, &other, true))
			p := probeFinalLogins(t, d)
			p.inventory.vms = migration.Instances{stopped(runningState(t, f), f.vm2)}
			before := storedEntry(t, f, f.vm1)
			writes := &countingQueue{QueueService: d.queue, updates: map[uuid.UUID]int{}}
			d.queue = writes
			p.connect = func(_ context.Context, name string) error {
				if name != "src" {
					return nil
				}

				if tc.name == "changed entry" {
					before.MigrationStatusMessage = "worker update"
					require.NoError(t, d.queue.Update(ctx, &before))
				}

				return refusedLogin()
			}

			want := refused380 + check380
			switch tc.name {
			case "read failure":
				p.read = func(*migration.Source) error { return errors.New(private380) }
				want = read380 + check380
			case "write failure":
				writes.refuse = map[uuid.UUID]bool{f.vm1: true}
			}

			require.NoError(t, d.finalizeCompleteInstances(ctx))
			if tc.other == "a" {
				require.Equal(t, []string{"a", "src"}, p.made)
			} else {
				require.Equal(t, []string{"src", "z"}, p.made)
			}

			require.Equal(t, api.MIGRATIONSTATUS_FINISHED, storedEntry(t, f, f.vm2).MigrationStatus)
			require.Equal(t, [][]string{{id}}, p.inventory.requested)
			require.Equal(t, 1, p.logouts)
			if tc.name == "read failure" {
				require.Len(t, p.attempts, 1)
				require.Equal(t, tc.other, p.attempts[0].Name)
				require.Zero(t, p.writes)
				require.Contains(t, p.log.String(), read380)
			} else {
				require.Len(t, p.attempts, 2)
				require.Equal(t, 1, p.writes)
			}

			if tc.name == "write failure" || tc.name == "changed entry" {
				require.Equal(t, before, storedEntry(t, f, f.vm1))
				require.Equal(t, 1, writes.updates[f.vm1])
				require.Contains(t, p.log.String(), "Could not store the message")
				writes.refuse = nil
				require.NoError(t, d.finalizeCompleteInstances(ctx))
				require.Equal(t, 2, writes.updates[f.vm1])
				require.Len(t, p.attempts, 2)
			}

			before.MigrationStatusMessage = want
			require.Equal(t, before, storedEntry(t, f, f.vm1))
			require.Equal(t, []string{"inspect vm2", "set vm2", "start vm2"}, h.calls)
			require.Zero(t, d.owners.Len())
		})
	}
}

// Keep a worker target in place when its configuration fails.
func failFinalConfig(t *testing.T, f *watchdogFixture, set func() error) {
	t.Helper()
	f.vm.devices = workerTargetVM(t, f, f.vm2, storedRecord(t, f, f.vm2)).Devices
	makeTarget := target.NewTarget
	t.Cleanup(func() { target.NewTarget = makeTarget })
	target.NewTarget = func(tgt api.Target) (target.Target, error) {
		client, err := makeTarget(tgt)
		if err != nil {
			return nil, err
		}

		client.(*target.TargetMock).SetPostMigrationVMConfigFunc = func(context.Context, migration.Instance, migration.QueueEntry) error {
			return set()
		}

		return client, nil
	}
}

func TestFinalLoginDecisions(t *testing.T) {
	for _, site := range []string{"final-checks", "deadline-reset", "post-migration-revert"} {
		for _, tc := range []struct {
			name   string
			reason string
		}{
			{"persisted", refused380},
			{"pending", refused380},
			{"refused since snapshot", refused380},
			{"pending during read", refused380},
			{"replacement", stale380},
			{"removed", stale380},
			{"renamed", stale380},
			{"type changed", stale380},
			{"missing snapshot", stale380},
			{"wrong name", stale380},
			{"wrong type", stale380},
			{"database", read380},
			{"failed write", refused380},
		} {
			t.Run(site+"/"+tc.name, func(t *testing.T) {
				f := newWatchdogFixture(t)
				d, id, ctx := f.d, f.vm2, t.Context()
				f.expiredFinalImport(t, true)
				f.setEntry(t, id, api.MIGRATIONSTATUS_WORKER_DONE, migration.IMPORTSTAGE_COMPLETE, true)
				p := probeFinalLogins(t, d)
				states := runningState(t, f)
				state := states["b1"]
				q, src := state.QueueEntries[id], state.Sources[id]
				original := src
				var write deadlineCall
				var refusedAt time.Time
				switch tc.name {
				case "persisted", "refused since snapshot":
					changed, err := p.SourceService.MarkLoginRefused(ctx, src.Name, src.Properties)
					require.NoError(t, err)
					require.True(t, changed)
					if tc.name == "persisted" {
						src = p.put.stored(t)
					}

				case "pending":
					d.publishLoginRefusal(src)
					p.read = func(*migration.Source) error { return errors.New("unexpected read") }
				case "pending during read":
					p.read = func(*migration.Source) error {
						d.publishLoginRefusal(src)
						return nil
					}

				case "replacement":
					p.save(t, true)
				case "removed":
					p.read = func(*migration.Source) error { return migration.ErrNotFound }
				case "renamed":
					p.read = func(row *migration.Source) error {
						row.Name = "other"
						return nil
					}

				case "type changed":
					p.read = func(row *migration.Source) error {
						row.SourceType = api.SOURCETYPE_NSX_T
						return nil
					}

				case "missing snapshot":
					src = migration.Source{}
				case "wrong name":
					src.Name = "other"
				case "wrong type":
					src.SourceType = api.SOURCETYPE_NSX_T
				case "database":
					p.read = func(*migration.Source) error { return errors.New(private380) }
				case "failed write":
					p.timeout = 100 * time.Millisecond
					p.connect = func(attempt context.Context, _ string) error {
						_, bounded := attempt.Deadline()
						require.True(t, bounded)
						<-attempt.Done()
						require.ErrorIs(t, attempt.Err(), context.DeadlineExceeded)
						// A fresh lookup after the attempt would see replacement credentials.
						p.read = func(row *migration.Source) error {
							row.Properties = bytes.Replace(row.Properties, []byte(private380), []byte("replacement"), 1)
							return nil
						}

						refusedAt = time.Now()
						return refusedLogin()
					}

					p.mark = func(writeCtx context.Context, name string, raw []byte) (bool, error) {
						if p.writes > 1 {
							return false, errors.New(private380)
						}

						write = recordDeadline(writeCtx, name)
						require.Equal(t, original.Name, name)
						require.Equal(t, []byte(original.Properties), raw)
						return false, errors.New(private380)
					}
				}

				state.Sources[id] = src
				generation := d.privileges.refusals
				switch site {
				case "final-checks":
					require.NoError(t, d.finalSourceAndTargetChecks(ctx, states))
					require.False(t, inPass(states, id))
					q.MigrationStatusMessage = tc.reason + check380
					require.Equal(t, q, storedEntry(t, f, id))
				case "deadline-reset":
					owner, err := d.owners.TryAcquire(id, migration.OwnerFinalize)
					require.NoError(t, err)
					err = d.resetQueueEntry(ctx, id, state, owner)
					d.owners.Release(owner)
					require.ErrorIs(t, err, errResetLoginDeferred)
					p.diagnostic(t, "WARN", tc.reason+reset380, 1)
					require.Equal(t, q, storedEntry(t, f, id))
				case "post-migration-revert":
					failure := errors.New("setter failed")
					failFinalConfig(t, f, func() error { return failure })
					state.Batch.Config.PostMigrationRetries = 0
					err := d.configureMigratedInstances(ctx, q, migration.Window{}, state.Instances[id], src, state.Targets[id], state.Batch)
					require.ErrorIs(t, err, failure)
					p.diagnostic(t, "ERROR", tc.reason+revert380, 1)
					got := storedEntry(t, f, id)
					require.Equal(t, api.MIGRATIONSTATUS_ERROR, got.MigrationStatus)
					require.Equal(t, err.Error(), got.MigrationStatusMessage)
					require.Zero(t, got.Obligations)
				}

				if site != "post-migration-revert" {
					require.Zero(t, f.targetConnects)
				}

				p.read = nil
				require.Empty(t, p.inventory.powerOns)
				require.Empty(t, p.inventory.requested)
				require.Zero(t, p.logouts)
				if tc.name != "failed write" {
					if tc.name == "pending during read" {
						generation++
					}

					require.Equal(t, generation, d.privileges.refusals)
					require.Empty(t, p.attempts)
					require.Zero(t, p.writes)
					require.NotContains(t, p.log.String(), fresh380)
					if tc.name == "missing snapshot" || tc.name == "wrong name" || tc.name == "wrong type" {
						require.Empty(t, p.made)
					}

					if tc.name == "replacement" {
						require.Equal(t, "replacement", putProperties(t, p.put.stored(t).Properties).Password)
					}

					return
				}

				requireOwnDeadline(t, write, refusedAt, 30*time.Second)
				require.ErrorIs(t, write.ctxErr(), context.Canceled)
				require.Equal(t, 1, p.writes)
				require.True(t, d.loginPending(original))
				require.Equal(t, original.Properties, p.put.stored(t).Properties)
				require.Contains(t, p.log.String(), "task="+site)
				require.Contains(t, p.log.String(), "persisted=false")
				f.setEntry(t, f.vm1, api.MIGRATIONSTATUS_WORKER_DONE, migration.IMPORTSTAGE_COMPLETE, true)
				for range 2 {
					require.NoError(t, d.finalizeCompleteInstances(ctx))
					require.ErrorIs(t, d.syncOneSource(ctx, original), errLoginSkipped)
				}

				require.Equal(t, 3, p.writes)
				require.Equal(t, 1, strings.Count(p.log.String(), fresh380))
				p.mark = nil
				d.retryRefusals(ctx)
				require.False(t, d.loginPending(original))
				p.put.restart()
				stored := p.put.stored(t)
				require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_AUTH_ERROR, stored.GetExternalConnectivityStatus())
				require.ErrorIs(t, p.put.d.syncOneSource(ctx, stored), errLoginSkipped)
				require.Len(t, p.attempts, 1)
			})
		}
	}
}

func TestFinalLoginDeadline(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status api.MigrationStatusType
	}{
		{"done", api.MIGRATIONSTATUS_WORKER_DONE},
		{"off", api.MIGRATIONSTATUS_WORKER_DONE},
		{"suppressed", api.MIGRATIONSTATUS_WORKER_DONE},
		{"pending", api.MIGRATIONSTATUS_FINAL_IMPORT},
		{"final", api.MIGRATIONSTATUS_FINAL_IMPORT},
		{"post", api.MIGRATIONSTATUS_POST_IMPORT},
		{"read failure", api.MIGRATIONSTATUS_POST_IMPORT},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newWatchdogFixture(t)
			d, id, ctx := f.d, f.vm2, t.Context()
			q := f.expiredFinalImport(t, tc.name != "off")
			q.MigrationStatus = tc.status
			if tc.status != api.MIGRATIONSTATUS_FINAL_IMPORT {
				q.ImportStage = migration.IMPORTSTAGE_COMPLETE
			}

			q.FinalPowerCheckPending = tc.name == "pending"
			q.FinalRestoreSuppressed = tc.name == "suppressed"
			q.MigrationStatusMessage = "worker status"
			require.NoError(t, d.queue.Update(ctx, q))
			before := storedEntry(t, f, id)
			p := probeFinalLogins(t, d)
			var cleanups int
			f.pause = func(step string) {
				if step == "cleanup" {
					cleanups++
				}
			}

			if tc.name == "off" || tc.name == "suppressed" || tc.name == "pending" {
				d.recordLoginRefusal(ctx, p.put.stored(t), "sync")
				require.NoError(t, d.finalizeCompleteInstances(ctx))
				require.Empty(t, p.attempts)
				require.Empty(t, p.inventory.powerOns)
				if tc.name == "pending" {
					require.Empty(t, p.made)
					require.True(t, f.entry(t, id).FinalRestoreSuppressed)
				} else {
					require.Equal(t, []string{"src"}, p.made)
				}
			} else {
				reason := refused380
				p.connect = func(context.Context, string) error { return refusedLogin() }
				if tc.name == "read failure" {
					p.read = func(*migration.Source) error { return errors.New(private380) }
					reason = read380
				}

				if tc.status == api.MIGRATIONSTATUS_WORKER_DONE {
					before.MigrationStatusMessage = refused380 + check380
				}

				for range 2 {
					require.NoError(t, d.finalizeCompleteInstances(ctx))
					require.Equal(t, before, storedEntry(t, f, id))
					require.Zero(t, f.targetConnects)
					require.Zero(t, d.owners.Len())
					require.Empty(t, p.inventory.powerOns)
				}

				p.diagnostic(t, "WARN", reason+reset380, 2)
				require.NotContains(t, p.log.String(), "Failed concurrent action")
				if tc.name == "read failure" {
					require.Empty(t, p.attempts)
					require.Zero(t, p.writes)
					p.read = nil
					p.connect = nil
				} else {
					require.Len(t, p.attempts, 1)
					require.Equal(t, 1, p.writes)
					require.Equal(t, 1, strings.Count(p.log.String(), fresh380))
					require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_AUTH_ERROR, p.put.stored(t).GetExternalConnectivityStatus())
					p.save(t, true)
				}

				attempts := 1
				if tc.status == api.MIGRATIONSTATUS_WORKER_DONE {
					p.inventory.vms = migration.Instances{stopped(runningState(t, f), id)}
					attempts++
				}

				require.NoError(t, d.finalizeCompleteInstances(ctx))
				require.Len(t, p.attempts, attempts)
				require.Equal(t, attempts, p.logouts)
				require.Equal(t, []uuid.UUID{id}, p.inventory.powerOns)
			}

			got := storedEntry(t, f, id)
			require.Nil(t, got.GetWindowName())
			require.Zero(t, d.owners.Len())
			if tc.status == api.MIGRATIONSTATUS_FINAL_IMPORT {
				require.Equal(t, api.MIGRATIONSTATUS_IDLE, got.MigrationStatus)
				require.Equal(t, migration.IMPORTSTAGE_FINAL, got.ImportStage)
				require.Len(t, f.vm.execs, 2)
				require.True(t, stopCommand(f.vm.execs[0]))
				require.Equal(t, []string{"systemctl", "restart", "migration-manager-worker.service"}, f.vm.execs[1])
				require.Zero(t, cleanups)
			} else {
				require.Equal(t, api.MIGRATIONSTATUS_WAITING, got.MigrationStatus)
				require.Equal(t, migration.IMPORTSTAGE_BACKGROUND, got.ImportStage)
				require.Equal(t, 1, cleanups)
				require.Empty(t, f.vm.execs)
			}
		})
	}
}

func TestFinalLoginReverter(t *testing.T) {
	for _, mode := range []string{"refused", "already pending", "window ends"} {
		t.Run(mode, func(t *testing.T) {
			f := newWatchdogFixture(t)
			d, id, ctx := f.d, f.vm2, t.Context()
			f.expiredFinalImport(t, true)
			f.setEntry(t, id, api.MIGRATIONSTATUS_WORKER_DONE, migration.IMPORTSTAGE_COMPLETE, true)
			p := probeFinalLogins(t, d)
			states := runningState(t, f)
			p.inventory.vms = migration.Instances{stopped(states, id)}
			require.NoError(t, d.finalSourceAndTargetChecks(ctx, states))
			require.True(t, inPass(states, id))
			require.Len(t, p.inventory.requested, 1)
			require.Equal(t, 1, p.logouts)
			state := states["b1"]
			state.Batch.Config.PostMigrationRetries = 1
			d.instance.RecordPostMigrationRetry(id)
			q, src := state.QueueEntries[id], state.Sources[id]
			failure := errors.New("configuration failed")
			var steps []string
			f.pause = func(step string) { steps = append(steps, step) }
			var w migration.Window
			failFinalConfig(t, f, func() error {
				steps = append(steps, "set")
				if mode == "already pending" {
					d.publishLoginRefusal(src)
				}

				if mode == "window ends" {
					require.False(t, w.Ended())
					time.Sleep(time.Until(w.End) + time.Millisecond)
					require.True(t, w.Ended())
				}

				return failure
			})

			p.connect = func(context.Context, string) error { return refusedLogin() }
			if mode == "window ends" {
				w = state.Windows["night"]
				w.End = time.Now().Add(2 * time.Second)
			}

			err := d.configureMigratedInstances(ctx, q, w, state.Instances[id], src, state.Targets[id], state.Batch)
			require.ErrorIs(t, err, failure)
			require.Equal(t, []string{"inspect", "set", "inspect", "disconnect"}, steps)
			require.Equal(t, 1, d.instance.GetPostMigrationRetries(id))
			p.diagnostic(t, "ERROR", refused380+revert380, 1)
			require.Empty(t, p.inventory.powerOns)
			require.ErrorIs(t, d.syncOneSource(ctx, src), errLoginSkipped)
			if mode == "already pending" {
				require.Len(t, p.attempts, 1)
				require.Zero(t, p.writes)
				require.Equal(t, uint64(1), d.privileges.refusals)
			} else {
				require.Len(t, p.attempts, 2)
				require.Equal(t, 1, p.writes)
				require.Contains(t, p.log.String(), "task=post-migration-revert")
				require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_AUTH_ERROR, p.put.stored(t).GetExternalConnectivityStatus())
			}

			got := storedEntry(t, f, id)
			require.Zero(t, got.Obligations)
			if mode != "window ends" {
				require.Equal(t, api.MIGRATIONSTATUS_ERROR, got.MigrationStatus)
				require.Equal(t, err.Error(), got.MigrationStatusMessage)
				return
			}

			require.Equal(t, q, got)
			require.NoError(t, d.finalizeCompleteInstances(ctx))
			require.Equal(t, refused380+check380, f.entry(t, id).MigrationStatusMessage)
			require.Len(t, p.attempts, 2)
			require.Empty(t, p.inventory.powerOns)
			require.NotContains(t, steps, "cleanup")
			p.save(t, false)
			p.inventory.vms = migration.Instances{stopped(runningState(t, f), id)}
			require.NoError(t, d.finalizeCompleteInstances(ctx))
			require.Equal(t, []uuid.UUID{id}, p.inventory.powerOns)
			require.Contains(t, steps, "cleanup")
			require.Equal(t, api.MIGRATIONSTATUS_WAITING, f.entry(t, id).MigrationStatus)
		})
	}
}

func TestFinalLoginReverterControls(t *testing.T) {
	for _, mode := range []string{"retry", "off", "finalized", "foreign", "recheck failed", "power failed"} {
		t.Run(mode, func(t *testing.T) {
			f := newPostMigrationFixture(t, mode != "off", 1)
			p := probeFinalLogins(t, f.d)
			p.inventory.vms = migration.Instances{f.inst}
			p.inventory.powerOnErr = refusedLogin()
			if mode != "retry" {
				f.d.instance.RecordPostMigrationRetry(f.inst.UUID)
			}

			f.set = func() error {
				switch mode {
				case "finalized":
					f.vm.Devices = nil
				case "foreign":
					f.vm.Config["user.migration_owner"] = "foreign"
				case "recheck failed":
					f.readErr = errors.New("recheck failed")
				}

				return errors.New("setter failed")
			}

			require.NoError(t, f.d.finalizeCompleteInstances(t.Context()))
			require.Contains(t, f.calls, "set")
			require.Zero(t, f.d.privileges.refusals)
			require.Zero(t, p.writes)
			if mode == "power failed" {
				require.Len(t, p.attempts, 2)
				require.Equal(t, []uuid.UUID{f.inst.UUID}, p.inventory.powerOns)
				require.Contains(t, p.log.String(), "Failed to restart VM after migration failure")
			} else {
				require.Len(t, p.attempts, 1)
				require.Empty(t, p.inventory.powerOns)
			}
		})
	}
}

type loginObserver380 struct{ enter, leave func(string) }

func (o loginObserver380) Lock(k string)   { o.enter(k) }
func (o loginObserver380) Unlock(k string) { o.leave(k) }

func TestFinalLoginSerialization(t *testing.T) {
	t.Run("deadline before cancellation", func(t *testing.T) {
		d := &Daemon{source: privilegeSources{}}
		src := migration.Source{Name: "src", SourceType: api.SOURCETYPE_VMWARE}
		hold, err := d.lockFinalLogin(pastMemoryDeadline{t.Context()}, src)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Empty(t, hold)
	})

	for _, mode := range []string{"refusal", "transport timeout"} {
		t.Run(mode, func(t *testing.T) {
			f := newWatchdogFixture(t)
			ctx, d := t.Context(), f.d
			logs := captureLog(t)
			expired := f.expiredFinalImport(t, true)
			f.setEntry(t, f.vm1, api.MIGRATIONSTATUS_FINAL_IMPORT, migration.IMPORTSTAGE_FINAL, true)
			q := f.entry(t, f.vm1)
			q.MigrationWindowName = expired.MigrationWindowName
			require.NoError(t, d.queue.Update(ctx, q))
			other := storedRecord(t, f, f.vm3)
			other.Source = createInventorySource(t, d, "other").Name
			require.NoError(t, d.instance.Update(ctx, &other, true))
			_, err := d.batch.UpdateStatusByName(ctx, "b2", api.BATCHSTATUS_RUNNING, "")
			require.NoError(t, err)
			f.setEntry(t, f.vm3, api.MIGRATIONSTATUS_WORKER_DONE, migration.IMPORTSTAGE_COMPLETE, true)

			first, independent := newS5Gate(), newS5Gate()
			var enters, exits, attempts atomic.Int32
			waiter := make(chan struct{})
			const budget = 200 * time.Millisecond
			shared, err := d.source.GetByName(ctx, "src")
			require.NoError(t, err)
			_, err = d.lockFinalLogin(pastMemoryDeadline{ctx}, *shared)
			require.ErrorIs(t, err, context.DeadlineExceeded)
			locks := d.privileges.finalLogins
			d.privileges.finalLogins = loginObserver380{
				enter: func(k string) {
					if k == "src" && enters.Add(1) == 2 {
						time.AfterFunc(budget, func() { close(waiter) })
					}

					locks.Lock(k)
				},
				leave: func(k string) {
					if k == "src" && exits.Add(1) == 1 && mode == "refusal" && !d.loginPending(*shared) {
						t.Error("source unlocked before refusal publication")
					}

					locks.Unlock(k)
				},
			}

			installPrivilegeSource(t, func(src api.Source) (source.Source, error) {
				return &source.SourceMock{
					TimeoutFunc: func() time.Duration {
						if mode == "transport timeout" && src.Name == "src" {
							return budget
						}

						return 10 * time.Second
					},
					ConnectFunc: func(attempt context.Context) error {
						if src.Name == "other" {
							independent.block()
							return refusedLogin()
						}

						attempts.Add(1)
						first.block()
						if mode == "transport timeout" {
							<-attempt.Done()
							return attempt.Err()
						}

						return refusedLogin()
					},
				}, nil
			})

			finish := first.run(t, func() error {
				return d.finalizeInstances(ctx, map[uuid.UUID]bool{f.vm1: true, f.vm2: true})
			})
			defer first.open()
			first.wait(t)
			select {
			case <-waiter:
			case <-time.After(5 * time.Second):
				t.Fatal("second reset did not start its timeout")
			}

			finishOther := independent.run(t, func() error {
				return d.finalizeInstances(ctx, map[uuid.UUID]bool{f.vm3: true})
			})
			independent.wait(t)
			finishOther()
			finish()
			require.Equal(t, int32(1), attempts.Load())
			require.Zero(t, d.owners.Len())
			require.Zero(t, f.targetConnects)
			row, err := d.source.GetByName(ctx, "src")
			require.NoError(t, err)
			if mode == "refusal" {
				require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_AUTH_ERROR, row.GetExternalConnectivityStatus())
				require.Equal(t, 2, strings.Count(logs.String(), refused380+reset380))
				require.Equal(t, 1, strings.Count(logs.String(), "task=deadline-reset"))
			} else {
				require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_OK, row.GetExternalConnectivityStatus())
				require.Contains(t, logs.String(), context.DeadlineExceeded.Error())
				require.NotContains(t, logs.String(), reset380)
			}

			done := make(chan error, 1)
			go func() {
				for _, name := range []string{"src", "other"} {
					d.privileges.finalLogins.Lock(name)
					d.privileges.finalLogins.Unlock(name)
				}

				done <- nil
			}()

			require.NoError(t, waitDone(t, done))
		})
	}
}

func TestFinalLoginOrdinaryErrors(t *testing.T) {
	for _, step := range []string{"connect", "inventory", "power"} {
		t.Run(step, func(t *testing.T) {
			f := newWatchdogFixture(t)
			ctx, d := t.Context(), f.d
			p := probeFinalLogins(t, d)
			failure := refusedLogin()
			if step == "power" {
				f.expiredFinalImport(t, true)
				p.inventory.powerOnErr = failure
				require.NoError(t, d.finalizeCompleteInstances(ctx))
				require.Equal(t, []uuid.UUID{f.vm2}, p.inventory.powerOns)
				require.Contains(t, p.log.String(), "Failed to restart VM on source")
			} else {
				f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_WORKER_DONE, migration.IMPORTSTAGE_COMPLETE, true)
				if step == "connect" {
					failure = errors.New(failure.Error())
					p.connect = func(context.Context, string) error { return failure }
				} else {
					p.inventory.err = failure
				}

				require.ErrorIs(t, d.finalizeCompleteInstances(ctx), failure)
			}

			require.Len(t, p.attempts, 1)
			require.Zero(t, p.writes)
			require.Zero(t, f.targetConnects)
			require.False(t, d.loginRefused(p.put.stored(t)))
			if step == "connect" {
				require.Zero(t, p.logouts)
			} else {
				require.Equal(t, 1, p.logouts)
			}
		})
	}
}
