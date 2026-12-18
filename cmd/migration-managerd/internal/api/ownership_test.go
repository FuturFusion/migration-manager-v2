package api

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	incusAPI "github.com/lxc/incus/v7/shared/api"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/migration/endpoint/mock"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/internal/target"
	"github.com/FuturFusion/migration-manager/internal/util"
	"github.com/FuturFusion/migration-manager/shared/api"
)

func TestCleanupTargetVMRefusal(t *testing.T) {
	var buf bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(old) })

	q := migration.QueueEntry{SecretToken: uuid.New(), InstanceUUID: uuid.New()}
	q.Placement.TargetName = "target"
	q.Placement.TargetProject = "project"
	a, err := target.OwnerOf(q)
	require.NoError(t, err)
	q.SecretToken = uuid.New()
	b, err := target.OwnerOf(q)
	require.NoError(t, err)

	for _, requireWorker := range []bool{true, false} {
		buf.Reset()
		var deleted []string
		targetMock := &target.TargetMock{
			CleanupVMFunc: func(_ context.Context, name string, owner target.Owner, worker bool) error {
				require.Equal(t, requireWorker, worker)
				if name == "absent" {
					// CleanupVM itself returns nil for an absent instance.
					return nil
				}

				if name == "lookup-failed" {
					return fmt.Errorf("Failed to verify volume %q on pool %q for instance %q: %w", "v", "p", name, incusAPI.StatusErrorf(404, "Storage volume not found"))
				}

				config := map[string]string{"user.migration_owner": a.ID}
				_, err := owner.CheckVM(config, "clean up", name, "project", "target")
				if err != nil {
					return fmt.Errorf("Cleanup failed: %w", err)
				}

				deleted = append(deleted, name)
				return nil
			},
		}

		require.ErrorIs(t, cleanupTargetVM(t.Context(), targetMock, "same", q.Placement, b, requireWorker), target.ErrOwnershipRefused)
		require.NoError(t, cleanupTargetVM(t.Context(), targetMock, "absent", q.Placement, b, requireWorker))
		require.NoError(t, cleanupTargetVM(t.Context(), targetMock, "owned", q.Placement, a, requireWorker))

		// A failed volume lookup is an error, never a silent success, also when it is a 404.
		err = cleanupTargetVM(t.Context(), targetMock, "lookup-failed", q.Placement, a, requireWorker)
		require.Error(t, err)
		require.True(t, incusAPI.StatusErrorCheck(err, 404))
		require.Equal(t, []string{"owned"}, deleted)
		require.Equal(t, 1, strings.Count(buf.String(), `"level":"WARN"`))
		require.Contains(t, buf.String(), `"msg":"Cleanup refused: ownership does not match this queue entry. Verify the target manually.","instance":"same","project":"project","target":"target"`)
		require.NotContains(t, buf.String(), b.Token)
		require.NotContains(t, buf.String(), b.ID)
	}
}

func TestResetDeadlineTargetOwnership(t *testing.T) {
	type call struct {
		action string
		status api.MigrationStatusType
		stage  migration.ImportStage
		window *string
	}

	entry := migration.QueueEntry{SecretToken: uuid.New(), InstanceUUID: uuid.New()}
	entry.Placement.TargetProject = "project"
	entry.Placement.TargetName = "target"
	entry.MigrationStatus = api.MIGRATIONSTATUS_POST_IMPORT

	cleanup := call{action: "cleanup"}
	stop := call{action: "stop"}
	restart := call{action: "restart"}
	waiting := call{action: "update", status: api.MIGRATIONSTATUS_WAITING, stage: migration.IMPORTSTAGE_BACKGROUND}
	idle := call{action: "update", status: api.MIGRATIONSTATUS_IDLE, stage: migration.IMPORTSTAGE_FINAL}
	refused := call{action: "update", status: api.MIGRATIONSTATUS_ERROR, stage: entry.ImportStage, window: entry.GetWindowName()}
	workerCalls := []call{stop, idle, restart}

	stopStatusErr := target.CommandStatusError(`Command "systemctl stop migration-manager-worker.service" in instance "vm" exited with status 1`)
	restartStatusErr := target.CommandStatusError(`Command "systemctl restart migration-manager-worker.service" in instance "vm" exited with status 5`)
	wrappedStopErr := fmt.Errorf("wrapped: %w", stopStatusErr)
	execErr := errors.New("failed to execute stop")
	sameTextErr := errors.New(stopStatusErr.Error())
	updateErr := errors.New("database is down")

	for _, tc := range []struct {
		name         string
		final        bool
		replaceAt    int
		refuseVolume bool
		afterDelete  bool
		stopErr      error
		restartErr   error
		updateErr    error
		wantCalls    []call
		wantErr      error
		wantWarning  bool
	}{
		{name: "owned cleanup", wantCalls: []call{cleanup, waiting}},
		{name: "foreign cleanup", replaceAt: 1, wantCalls: []call{refused}, wantErr: target.ErrOwnershipRefused},
		{name: "foreign volume", refuseVolume: true, wantCalls: []call{cleanup, refused}, wantErr: target.ErrOwnershipRefused},
		{name: "foreign volume after VM deletion", refuseVolume: true, afterDelete: true, wantCalls: []call{cleanup}, wantErr: target.ErrOwnershipRefused},
		{name: "owned worker", final: true, wantCalls: workerCalls},
		{name: "foreign worker", final: true, replaceAt: 1, wantCalls: []call{refused}, wantErr: target.ErrOwnershipRefused},
		{name: "replaced worker", final: true, replaceAt: 2, wantCalls: []call{stop, idle, refused}, wantErr: target.ErrOwnershipRefused},
		{name: "stop status error", final: true, stopErr: stopStatusErr, wantCalls: workerCalls, wantWarning: true},
		{name: "wrapped stop status error", final: true, stopErr: wrappedStopErr, wantCalls: workerCalls, wantWarning: true},
		{name: "restart status error", final: true, restartErr: restartStatusErr, wantCalls: workerCalls, wantErr: restartStatusErr},
		{name: "both status errors", final: true, stopErr: stopStatusErr, restartErr: restartStatusErr, wantCalls: workerCalls, wantErr: restartStatusErr, wantWarning: true},
		{name: "stop execution error", final: true, stopErr: execErr, wantCalls: []call{stop}, wantErr: execErr},
		{name: "ordinary stop error with status text", final: true, stopErr: sameTextErr, wantCalls: []call{stop}, wantErr: sameTextErr},
		{name: "update failure", final: true, updateErr: updateErr, wantCalls: []call{stop, idle}, wantErr: updateErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := entry
			if tc.final {
				q.MigrationStatus = api.MIGRATIONSTATUS_FINAL_IMPORT
			}

			owner, err := target.OwnerOf(q)
			require.NoError(t, err)
			reads := 0
			var calls []call
			targetMock := &target.TargetMock{
				GetInstanceFunc: func(name string) (*incusAPI.Instance, string, error) {
					reads++
					vm := &incusAPI.Instance{}
					vm.Config = map[string]string{"user.migration_owner": owner.ID}
					if tc.replaceAt > 0 && reads >= tc.replaceAt {
						vm.Config["user.migration_owner"] = "foreign"
					}

					return vm, "", nil
				},
				CleanupVMFunc: func(_ context.Context, _ string, got target.Owner, worker bool) error {
					require.Equal(t, owner, got)
					require.False(t, worker)
					calls = append(calls, cleanup)
					if tc.refuseVolume {
						err := fmt.Errorf("Volume mismatch: %w", target.ErrOwnershipRefused)
						if tc.afterDelete {
							return &target.VolumeCleanupError{Err: err}
						}

						return err
					}

					return nil
				},
				ExecFunc: func(context.Context, string, []string) error {
					t.Fatal("unexpected unchecked worker command")
					return nil
				},
				ExecCheckedFunc: func(_ context.Context, _ string, cmd []string) error {
					require.Len(t, cmd, 3)
					require.Equal(t, []string{"systemctl", cmd[1], "migration-manager-worker.service"}, cmd)
					calls = append(calls, call{action: cmd[1]})
					if cmd[1] == "stop" {
						return tc.stopErr
					}

					require.Equal(t, "restart", cmd[1])
					return tc.restartErr
				},
			}

			update := func(s api.MigrationStatusType, reason string, stage migration.ImportStage, window *string) error {
				calls = append(calls, call{action: "update", status: s, stage: stage, window: window})
				if s == api.MIGRATIONSTATUS_ERROR {
					require.Equal(t, "Deadline reset refused. Target ownership mismatch.", reason)
				}

				return tc.updateErr
			}

			var buf bytes.Buffer
			log := slog.New(slog.NewJSONHandler(&buf, nil))
			err = resetDeadlineTarget(t.Context(), targetMock, migration.Instance{}, q, log, func() error { return nil }, func() {}, update)
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}

			require.Equal(t, tc.wantCalls, calls)

			var stopWarnings []string
			for line := range strings.Lines(buf.String()) {
				var record struct {
					Level string `json:"level"`
					Msg   string `json:"msg"`
					Error string `json:"error"`
				}

				err := json.Unmarshal([]byte(line), &record)
				require.NoError(t, err)
				if record.Msg == "Continuing deadline reset without confirmation that the migration worker stopped" {
					require.Equal(t, "WARN", record.Level)
					stopWarnings = append(stopWarnings, record.Error)
				}
			}

			if tc.wantWarning {
				require.Equal(t, []string{tc.stopErr.Error()}, stopWarnings)
			} else {
				require.Empty(t, stopWarnings)
			}
		})
	}
}

func TestPostMigrationRefusalBypassesRetries(t *testing.T) {
	err := fmt.Errorf("Failed to finalize: %w", target.ErrOwnershipRefused)
	require.False(t, shouldRetryPostMigration(err, 0, 3))
	require.True(t, shouldRetryPostMigration(fmt.Errorf("Start failed"), 0, 3))
	require.False(t, shouldRetryPostMigration(fmt.Errorf("Start failed"), 3, 3))
}

func TestResetDeadlineTargetRefusalKeepsBothErrors(t *testing.T) {
	q := migration.QueueEntry{SecretToken: uuid.New(), InstanceUUID: uuid.New(), MigrationStatus: api.MIGRATIONSTATUS_POST_IMPORT}
	q.Placement.TargetProject = "project"
	q.Placement.TargetName = "target"
	targetMock := &target.TargetMock{
		GetInstanceFunc: func(name string) (*incusAPI.Instance, string, error) {
			vm := &incusAPI.Instance{}
			vm.Config = map[string]string{"user.migration_owner": "foreign"}
			return vm, "", nil
		},
		CleanupVMFunc: func(_ context.Context, _ string, _ target.Owner, _ bool) error {
			t.Fatal("cleanup must not run for a foreign instance")
			return nil
		},
	}

	dbErr := errors.New("database is down")
	err := resetDeadlineTarget(t.Context(), targetMock, migration.Instance{}, q, slog.Default(), func() error { return nil }, func() {}, func(api.MigrationStatusType, string, migration.ImportStage, *string) error {
		return dbErr
	})

	require.ErrorIs(t, err, target.ErrOwnershipRefused)
	require.ErrorIs(t, err, dbErr)
}

type postMigrationFixture struct {
	d    *Daemon
	inst migration.Instance
	q    migration.QueueEntry

	vm      *incusAPI.Instance
	readErr error
	set     func() error
	calls   []string
}

func newPostMigrationFixture(t *testing.T, running bool, retries int) *postMigrationFixture {
	t.Helper()

	d := daemonSetup(t)
	targetEndpoint := func(api.Target) (migration.TargetEndpoint, error) {
		return &mock.TargetEndpointMock{
			DisconnectFunc:             func(context.Context) error { return nil },
			ConnectFunc:                func(ctx context.Context) error { return nil },
			IsWaitingForOIDCTokensFunc: func() bool { return false },
			DoBasicConnectivityCheckFunc: func() (api.ExternalConnectivityStatus, *x509.Certificate) {
				return api.EXTERNALCONNECTIVITYSTATUS_OK, nil
			},
		}, nil
	}

	sourceEndpoint := func(api.Source) (migration.SourceEndpoint, error) {
		return &mock.SourceEndpointMock{
			ConnectFunc: func(ctx context.Context) error { return nil },
			DoBasicConnectivityCheckFunc: func() (api.ExternalConnectivityStatus, *x509.Certificate) {
				return api.EXTERNALCONNECTIVITYSTATUS_OK, nil
			},
		}, nil
	}

	batch := migration.Batch{
		Name:              "b1",
		Defaults:          api.BatchDefaults{Placement: api.BatchPlacement{Target: "default", TargetProject: "default", StoragePool: "default"}},
		Status:            api.BATCHSTATUS_DEFINED,
		IncludeExpression: "true",
		Config: api.BatchConfig{
			BackgroundSyncInterval:   api.AsDuration(10 * time.Minute),
			FinalBackgroundSyncLimit: api.AsDuration(10 * time.Minute),
			PostMigrationRetries:     retries,
		},
	}

	_, err := d.batch.Create(d.ShutdownCtx, batch)
	require.NoError(t, err)
	_, err = d.batch.UpdateStatusByName(d.ShutdownCtx, batch.Name, api.BATCHSTATUS_RUNNING, "")
	require.NoError(t, err)

	src := migration.Source{Name: "src", SourceType: api.SOURCETYPE_VMWARE, Properties: json.RawMessage(`{"endpoint": "bar", "username":"u", "password":"p"}`), EndpointFunc: sourceEndpoint}
	_, err = d.source.Create(d.ShutdownCtx, src)
	require.NoError(t, err)

	tgt := migration.Target{Name: "tgt", TargetType: api.TARGETTYPE_INCUS, Properties: json.RawMessage(`{"endpoint": "bar", "create_limit": 5, "connection_timeout": "30s"}`), EndpointFunc: targetEndpoint}
	_, err = d.target.Create(d.ShutdownCtx, tgt)
	require.NoError(t, err)

	inst := migration.Instance{
		UUID:                 uuid.New(),
		Source:               src.Name,
		SourceType:           src.SourceType,
		LastUpdateFromSource: time.Now(),
		Properties: api.InstanceProperties{
			InstancePropertiesConfigurable: api.InstancePropertiesConfigurable{Name: "vm1", Architecture: "aarch64"},
			SourceSpecificID:               "vm-1",
			Location:                       "vm1",
		},
	}

	_, err = d.instance.Create(t.Context(), inst)
	require.NoError(t, err)

	q, err := d.queue.CreateEntry(t.Context(), migration.QueueEntry{
		InstanceUUID:    inst.UUID,
		BatchName:       batch.Name,
		MigrationStatus: api.MIGRATIONSTATUS_WORKER_DONE,
		ImportStage:     migration.IMPORTSTAGE_COMPLETE,
		SecretToken:     uuid.New(),
		Placement:       api.Placement{Running: running, TargetName: "tgt", TargetProject: "default", StoragePools: map[string]string{"root": "default"}, Networks: map[string]api.NetworkPlacement{}},
	})
	require.NoError(t, err)

	owner, err := q.OwnerID()
	require.NoError(t, err)
	vm := &incusAPI.Instance{Name: inst.GetName(), StatusCode: incusAPI.Running}
	vm.Architecture = inst.GetArchitecture()
	vm.Config = map[string]string{"user.migration_owner": owner}
	vm.Devices = map[string]map[string]string{util.WorkerDevice(vm.Architecture): {"type": "disk"}}
	f := &postMigrationFixture{d: d, inst: inst, q: q, vm: vm}

	origSource, origTarget := source.NewVMSource, target.NewTarget
	t.Cleanup(func() { source.NewVMSource, target.NewTarget = origSource, origTarget })
	connect, disconnect := trackSourceConnections(t)
	source.NewVMSource = func(api.Source) (source.Source, error) {
		return &source.SourceMock{
			TimeoutFunc:    func() time.Duration { return time.Minute },
			ConnectFunc:    connect,
			DisconnectFunc: disconnect,
			GetAllVMsFunc: func(context.Context, ...string) (migration.Instances, migration.Networks, migration.Warnings, error) {
				return migration.Instances{inst}, nil, nil, nil
			},
			PowerOnVMFunc: func(_ context.Context, instUUID uuid.UUID) error {
				require.Equal(t, inst.UUID, instUUID)
				f.calls = append(f.calls, "power")
				return nil
			},
		}, nil
	}

	target.NewTarget = func(apiTgt api.Target) (target.Target, error) {
		var connected context.Context
		return &target.TargetMock{
			TimeoutFunc: func() time.Duration { return time.Minute },
			GetNameFunc: func() string { return apiTgt.Name },
			ConnectFunc: func(ctx context.Context) error {
				connected = ctx
				return nil
			},
			DisconnectFunc: func(ctx context.Context) error { return nil },
			SetProjectFunc: func(string) error { return nil },
			// The final checks validate the placement of every finished entry.
			GetDetailsFunc: func(context.Context) (*target.IncusDetails, error) {
				return &target.IncusDetails{Name: apiTgt.Name, Projects: []string{"default"}, StoragePools: []string{"default"}, InstancesByProject: map[string][]string{"default": {inst.GetName()}}}, nil
			},
			GetInstanceFunc: func(string) (*incusAPI.Instance, string, error) {
				f.calls = append(f.calls, "inspect")
				err := connected.Err()
				if err != nil {
					return nil, "", err
				}

				return f.vm, "", f.readErr
			},
			SetPostMigrationVMConfigFunc: func(context.Context, migration.Instance, migration.QueueEntry) error {
				f.calls = append(f.calls, "set")
				return f.set()
			},
		}, nil
	}

	return f
}

// finalizeQueue records every attempted status change and can fail only the FINISHED write.
type finalizeQueue struct {
	migration.QueueService
	failFinish bool
	writes     []api.MigrationStatusType
}

func (q *finalizeQueue) UpdateStatusByUUID(ctx context.Context, id uuid.UUID, status api.MigrationStatusType, message string, stage migration.ImportStage, window *string) (*migration.QueueEntry, error) {
	q.writes = append(q.writes, status)
	if q.failFinish && status == api.MIGRATIONSTATUS_FINISHED {
		return nil, errors.New("finish write failed")
	}

	return q.QueueService.UpdateStatusByUUID(ctx, id, status, message, stage, window)
}

func TestFinalizeCompleteInstances(t *testing.T) {
	running := func(f *postMigrationFixture) {
		vm := *f.vm
		vm.Devices = nil
		f.vm = &vm
	}

	stopped := func(f *postMigrationFixture) {
		running(f)
		f.vm.StatusCode = incusAPI.Stopped
	}

	unknown := func(f *postMigrationFixture) {
		f.vm = nil
		f.readErr = errors.New("read failed")
	}

	missing := func(f *postMigrationFixture) {
		f.vm = nil
		f.readErr = incusAPI.StatusErrorf(404, "missing")
	}

	foreign := func(f *postMigrationFixture) {
		vm := *f.vm
		vm.Config = map[string]string{"user.migration_owner": "foreign"}
		f.vm = &vm
	}

	foreignFinalized := func(f *postMigrationFixture) {
		running(f)
		foreign(f)
	}

	failed := errors.New("setter failed")
	refused := fmt.Errorf("setter refused: %w", target.ErrOwnershipRefused)

	for _, tc := range []struct {
		name       string
		before     func(*postMigrationFixture)
		after      func(*postMigrationFixture)
		sourceOff  bool
		exhausted  bool
		setErr     error
		failFinish bool
		status     api.MigrationStatusType
		calls      string
		message    string
	}{
		{name: "retry setter", setErr: failed, status: api.MIGRATIONSTATUS_WORKER_DONE, calls: "inspect set"},
		{name: "configured", status: api.MIGRATIONSTATUS_FINISHED, calls: "inspect set"},
		{name: "finish write failed", failFinish: true, status: api.MIGRATIONSTATUS_ERROR, calls: "inspect set", message: "target configured; verify manually"},
		{name: "already running", before: running, status: api.MIGRATIONSTATUS_FINISHED, calls: "inspect"},
		{name: "intentionally stopped", sourceOff: true, before: stopped, status: api.MIGRATIONSTATUS_FINISHED, calls: "inspect"},
		{name: "unsure", before: stopped, status: api.MIGRATIONSTATUS_ERROR, calls: "inspect", message: "verify manually"},
		{name: "unknown", before: unknown, status: api.MIGRATIONSTATUS_WORKER_DONE, calls: "inspect"},
		{name: "missing VM", before: missing, status: api.MIGRATIONSTATUS_WORKER_DONE, calls: "inspect"},
		{name: "unknown exhausted", before: unknown, exhausted: true, status: api.MIGRATIONSTATUS_ERROR, calls: "inspect", message: "read failed"},
		{name: "foreign worker", before: foreign, status: api.MIGRATIONSTATUS_ERROR, calls: "inspect", message: target.ErrOwnershipRefused.Error()},
		{name: "foreign finalized", before: foreignFinalized, status: api.MIGRATIONSTATUS_ERROR, calls: "inspect", message: target.ErrOwnershipRefused.Error()},
		{name: "setter refused", setErr: refused, status: api.MIGRATIONSTATUS_ERROR, calls: "inspect set", message: target.ErrOwnershipRefused.Error()},
		{name: "still worker", exhausted: true, setErr: failed, status: api.MIGRATIONSTATUS_ERROR, calls: "inspect set inspect power"},
		{name: "source originally off", exhausted: true, sourceOff: true, setErr: failed, status: api.MIGRATIONSTATUS_ERROR, calls: "inspect set"},
		{name: "started despite error", exhausted: true, setErr: failed, after: running, status: api.MIGRATIONSTATUS_ERROR, calls: "inspect set inspect"},
		{name: "no longer worker", exhausted: true, setErr: failed, after: stopped, status: api.MIGRATIONSTATUS_ERROR, calls: "inspect set inspect", message: "verify manually"},
		{name: "recheck failed", exhausted: true, setErr: failed, after: unknown, status: api.MIGRATIONSTATUS_ERROR, calls: "inspect set inspect"},
		{name: "owner changed", exhausted: true, setErr: failed, after: foreign, status: api.MIGRATIONSTATUS_ERROR, calls: "inspect set inspect", message: target.ErrOwnershipRefused.Error()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newPostMigrationFixture(t, !tc.sourceOff, 1)
			d, id := f.d, f.inst.UUID
			w, err := d.window.Create(t.Context(), migration.Window{Name: "night", Batch: f.q.BatchName})
			require.NoError(t, err)
			_, err = d.queue.UpdateStatusByUUID(t.Context(), id, api.MIGRATIONSTATUS_WORKER_DONE, "", migration.IMPORTSTAGE_COMPLETE, &w.Name)
			require.NoError(t, err)

			q := &finalizeQueue{QueueService: d.queue, failFinish: tc.failFinish}
			d.queue = q
			d.queueHandler.RecordWorkerHeartbeat(id)
			if tc.exhausted {
				d.instance.RecordPostMigrationRetry(id)
			}

			retries := d.instance.GetPostMigrationRetries(id)
			worker := f.vm
			if tc.before != nil {
				tc.before(f)
			}

			f.set = func() error {
				if tc.after != nil {
					tc.after(f)
				}

				return tc.setErr
			}

			require.NoError(t, d.finalizeCompleteInstances(t.Context()))
			got, err := q.GetByInstanceUUID(t.Context(), id)
			require.NoError(t, err)
			require.Equal(t, tc.status, got.MigrationStatus)
			require.Equal(t, tc.calls, strings.Join(f.calls, " "))
			if tc.message != "" {
				require.Contains(t, got.MigrationStatusMessage, tc.message)
			}

			batch, err := d.batch.GetByName(t.Context(), f.q.BatchName)
			require.NoError(t, err)
			switch tc.status {
			case api.MIGRATIONSTATUS_FINISHED:
				require.Equal(t, api.BATCHSTATUS_FINISHED, batch.Status)
				require.False(t, d.queueHandler.HeartbeatSeen(id))
				require.Nil(t, got.GetWindowName())
			case api.MIGRATIONSTATUS_ERROR:
				// The only entry ended in ERROR and the finalizer owes it nothing: its batch is over (#367).
				require.Equal(t, api.BATCHSTATUS_FINISHED, batch.Status)
				require.Equal(t, "Finished: 0 of 1 migrated, 1 failed, 0 canceled", batch.StatusMessage)
				require.True(t, d.queueHandler.HeartbeatSeen(id))
				require.Equal(t, &w.Name, got.GetWindowName())
			default:
				require.Equal(t, api.BATCHSTATUS_RUNNING, batch.Status)
				require.True(t, d.queueHandler.HeartbeatSeen(id))
				require.Equal(t, &w.Name, got.GetWindowName())
			}

			switch {
			case tc.status == api.MIGRATIONSTATUS_WORKER_DONE:
				retries++
				require.Empty(t, q.writes)
				require.Equal(t, migration.IMPORTSTAGE_COMPLETE, got.ImportStage)
			case tc.failFinish:
				require.Equal(t, []api.MigrationStatusType{api.MIGRATIONSTATUS_FINISHED, api.MIGRATIONSTATUS_ERROR}, q.writes)
				require.Contains(t, got.MigrationStatusMessage, "finish write failed")
			default:
				require.Equal(t, []api.MigrationStatusType{tc.status}, q.writes)
			}

			require.Equal(t, retries, d.instance.GetPostMigrationRetries(id))

			// On the next scheduled pass the same entry can finish.
			if tc.status == api.MIGRATIONSTATUS_WORKER_DONE {
				f.vm, f.readErr, f.calls = worker, nil, nil
				f.set = func() error { return nil }
				require.NoError(t, d.finalizeCompleteInstances(t.Context()))
				require.Equal(t, []string{"inspect", "set"}, f.calls)
				require.Equal(t, []api.MigrationStatusType{api.MIGRATIONSTATUS_FINISHED}, q.writes)
			}
		})
	}
}

func TestConfigureMigratedInstancesOwnershipRefusal(t *testing.T) {
	f := newPostMigrationFixture(t, true, 3)
	f.set = func() error {
		return fmt.Errorf("%w: cannot finalize instance %q", target.ErrOwnershipRefused, f.inst.GetName())
	}

	d, inst, q := f.d, f.inst, f.q
	b, err := d.batch.GetByName(t.Context(), q.BatchName)
	require.NoError(t, err)
	s, err := d.source.GetByName(t.Context(), inst.Source)
	require.NoError(t, err)
	tg, err := d.target.GetByName(t.Context(), q.Placement.TargetName)
	require.NoError(t, err)

	err = d.configureMigratedInstances(t.Context(), q, migration.Window{}, inst, *s, *tg, *b)
	require.ErrorIs(t, err, target.ErrOwnershipRefused)
	require.Equal(t, []string{"inspect", "set"}, f.calls)

	// Terminal: ERROR, no retry recorded, never FINISHED.
	got, err := d.queue.GetByInstanceUUID(t.Context(), inst.UUID)
	require.NoError(t, err)
	require.Equal(t, api.MIGRATIONSTATUS_ERROR, got.MigrationStatus)
	require.Equal(t, 0, d.instance.GetPostMigrationRetries(inst.UUID))
}
