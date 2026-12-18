package api

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/x509"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	incusAPI "github.com/lxc/incus/v7/shared/api"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/migration/repo/sqlite"
	"github.com/FuturFusion/migration-manager/internal/server/response"
	"github.com/FuturFusion/migration-manager/internal/server/sys"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/internal/target"
	"github.com/FuturFusion/migration-manager/internal/transaction"
	"github.com/FuturFusion/migration-manager/internal/util"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// watchdogTarget is the worker VM that the target mock of the watchdog tests shows.
type watchdogTarget struct {
	// status of the worker VM; 0 means that the VM does not exist.
	status incusAPI.StatusCode
	owner  string

	execErr           error
	stopLeavesRunning bool

	// devices and config of the VM, for the check of its boot configuration.
	devices map[string]map[string]string
	config  map[string]string

	execs  [][]string
	stops  int
	starts int
	onStop func()
}

// watchdogFixture is a source host fixture with a target and a source whose calls the test controls.
type watchdogFixture struct {
	*sourceHostFixture
	pause func(string)
	peers map[uuid.UUID]time.Time

	vm        *watchdogTarget
	sourceOn  bool
	powerOns  int
	sourceVMs []uuid.UUID
	sourceErr error

	sourceConnects    int
	sourceDisconnects int
	targetConnects    int
	targetDisconnects int

	// details answers GetDetails of the target: by default the target holds every VM of the fixture.
	details *target.IncusDetails
}

func newWatchdogFixture(t *testing.T) *watchdogFixture {
	t.Helper()

	f := &watchdogFixture{sourceHostFixture: newSourceHostFixture(t, api.EXTERNALCONNECTIVITYSTATUS_OK)}
	f.peers = map[uuid.UUID]time.Time{f.vm1: {}, f.vm3: {}}
	seedDBWithTargets(t, f.d, []target.Target{&target.TargetMock{
		ConnectFunc:    func(ctx context.Context) error { return nil },
		DisconnectFunc: func(ctx context.Context) error { return nil },
		DoBasicConnectivityCheckFunc: func() (api.ExternalConnectivityStatus, *x509.Certificate) {
			return api.EXTERNALCONNECTIVITYSTATUS_OK, nil
		},
		IsWaitingForOIDCTokensFunc: func() bool { return false },
		GetNameFunc:                func() string { return "tgt" },
		TimeoutFunc:                func() time.Duration { return time.Second },
	}})
	f.mockWorkers(t)
	return f
}

func (f *watchdogFixture) mockWorkers(t *testing.T) {
	t.Helper()

	f.vm = &watchdogTarget{status: incusAPI.Running}
	f.pause = func(string) {}
	f.details = &target.IncusDetails{Name: "tgt", Projects: []string{"default"}, StoragePools: []string{"default"}, InstancesByProject: map[string][]string{"default": {"vm1", "vm2", "vm3"}}}

	origTarget := target.NewTarget
	t.Cleanup(func() { target.NewTarget = origTarget })
	target.NewTarget = func(api.Target) (target.Target, error) {
		return &target.TargetMock{
			TimeoutFunc: func() time.Duration { return time.Second },
			ConnectFunc: func(ctx context.Context) error {
				f.targetConnects++
				return nil
			},
			DisconnectFunc: func(ctx context.Context) error {
				f.pause("disconnect")
				f.targetDisconnects++
				return nil
			},
			SetProjectFunc: func(project string) error { return nil },
			GetNameFunc:    func() string { return "tgt" },
			// The final checks validate the placement of every finished entry; details answers them.
			GetDetailsFunc: func(context.Context) (*target.IncusDetails, error) {
				return f.details, nil
			},
			GetInstanceFunc: func(name string) (*incusAPI.Instance, string, error) {
				f.pause("inspect")
				if f.vm.status == 0 {
					return nil, "", incusAPI.StatusErrorf(http.StatusNotFound, "Instance not found")
				}

				vm := &incusAPI.Instance{Name: name, StatusCode: f.vm.status, Status: f.vm.status.String()}
				vm.Architecture = "x86_64"
				vm.Config = map[string]string{"user.migration_owner": f.vm.owner}
				for k, v := range f.vm.config {
					vm.Config[k] = v
				}

				vm.ExpandedConfig = vm.Config
				vm.Devices = f.vm.devices
				vm.ExpandedDevices = f.vm.devices
				return vm, "", nil
			},
			ExecCheckedFunc: func(ctx context.Context, instanceName string, cmd []string) error {
				f.vm.execs = append(f.vm.execs, cmd)
				if stopCommand(cmd) && f.vm.onStop != nil {
					f.vm.onStop()
				}

				return f.vm.execErr
			},
			StartVMFunc: func(ctx context.Context, name string) error {
				f.vm.starts++
				f.vm.status = incusAPI.Running
				return nil
			},
			CleanupVMFunc: func(ctx context.Context, name string, owner target.Owner, requireWorkerVolume bool) error {
				f.pause("cleanup")
				return nil
			},
			CleanupCreationVolumesFunc: func(context.Context, migration.Instance, api.Placement, target.Owner, string) error {
				return nil
			},
			FindOwnedVolumesFunc: func(context.Context, target.Owner) ([]target.OwnedVolume, error) {
				return nil, nil
			},
			StopVMFunc: func(ctx context.Context, name string, force bool) error {
				f.pause("force")
				f.vm.stops++
				if !f.vm.stopLeavesRunning {
					f.vm.status = incusAPI.Stopped
				}

				return nil
			},
		}, nil
	}

	origSource := source.NewVMSource
	t.Cleanup(func() { source.NewVMSource = origSource })
	source.NewVMSource = func(api.Source) (source.Source, error) {
		return &source.SourceMock{
			TimeoutFunc: func() time.Duration { return time.Second },
			ConnectFunc: func(ctx context.Context) error {
				f.sourceConnects++
				return f.sourceErr
			},
			DisconnectFunc: func(ctx context.Context) error {
				f.sourceDisconnects++
				return nil
			},
			IsRunningFunc: func(ctx context.Context, instUUID uuid.UUID) (bool, error) {
				require.Contains(t, []uuid.UUID{f.vm1, f.vm2, f.vm3}, instUUID)
				f.sourceVMs = append(f.sourceVMs, instUUID)
				return f.sourceOn, nil
			},
			PowerOnVMFunc: func(ctx context.Context, instUUID uuid.UUID) error {
				f.pause("restore")
				require.Contains(t, []uuid.UUID{f.vm1, f.vm2, f.vm3}, instUUID)
				f.sourceVMs = append(f.sourceVMs, instUUID)
				f.powerOns++
				f.sourceOn = true
				return nil
			},
		}, nil
	}
}

// setEntry moves the entry of id to status and stage, with the recorded power state of its source VM.
func (f *watchdogFixture) setEntry(t *testing.T, id uuid.UUID, status api.MigrationStatusType, stage migration.ImportStage, running bool) {
	t.Helper()

	delete(f.peers, id)
	q := f.entry(t, id)
	q.MigrationStatus = status
	q.ImportStage = stage
	q.Placement.Running = running
	require.NoError(t, f.d.queue.Update(t.Context(), q))

	owner, err := q.OwnerID()
	require.NoError(t, err)
	f.vm.owner = owner
}

// silent sets the last contact of id to silence ago; heartbeat marks a worker that sends heartbeats.
func (f *watchdogFixture) silent(t *testing.T, id uuid.UUID, silence time.Duration, heartbeat bool) time.Time {
	t.Helper()

	delete(f.peers, id)
	if heartbeat {
		f.d.queueHandler.RecordWorkerHeartbeat(id)
	}

	contact := time.Now().UTC().Add(-silence)
	require.NoError(t, f.d.queueHandler.InitWorkerCache(map[uuid.UUID]time.Time{id: contact}))
	return contact
}

func (f *watchdogFixture) pass(t *testing.T) {
	t.Helper()

	// A clock jump must not age the contact we initialized for an unused peer.
	for id, seed := range f.peers {
		contact := f.d.queueHandler.LastWorkerUpdate(id)
		if f.d.queueHandler.HeartbeatSeen(id) || (!contact.IsZero() && contact != seed) {
			delete(f.peers, id)
			continue
		}

		if !contact.IsZero() && watchdogNow().Sub(contact) >= workerRestartSilence {
			f.d.queueHandler.RemoveFromCache(id)
		}
	}

	require.NoError(t, f.d.checkSilentWorkers(t.Context()))
	for id := range f.peers {
		f.peers[id] = f.d.queueHandler.LastWorkerUpdate(id)
	}
}

func restartCommand(cmd []string) bool {
	return len(cmd) == 3 && cmd[0] == "sh" && cmd[2] == "systemctl reset-failed migration-manager-worker.service; systemctl restart migration-manager-worker.service"
}

func stopCommand(cmd []string) bool {
	return slices.Equal(cmd, []string{"systemctl", "stop", "migration-manager-worker.service"})
}

// s5Gate holds a fake or a handler until the competing requests finish.
type s5Gate struct {
	entered chan struct{}
	block   func()
	open    func()
}

func newS5Gate() *s5Gate {
	in, out := make(chan struct{}), make(chan struct{})
	return &s5Gate{
		entered: in,
		block: sync.OnceFunc(func() {
			close(in)
			<-out
		}),
		open: sync.OnceFunc(func() { close(out) }),
	}
}

func (g *s5Gate) wait(t *testing.T) {
	t.Helper()
	select {
	case <-g.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("operation did not reach the gate")
	}
}

func (g *s5Gate) at(step string) func(string) {
	return func(current string) {
		if current == step {
			g.block()
		}
	}
}

// Join even on a failed assertion, before restoring the factories or clock.
func (g *s5Gate) run(t *testing.T, call func() error) func() {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- call() }()
	finish := sync.OnceFunc(func() {
		g.open()
		require.NoError(t, waitDone(t, done))
	})
	t.Cleanup(finish)
	return finish
}

type s5Worker struct {
	d      *Daemon
	id     uuid.UUID
	admin  *http.Client
	client *http.Client
	base   string
	secret string
	cmd    api.WorkerCommand
}

func newS5Worker(t *testing.T, d *Daemon, id uuid.UUID, update APIEndpoint) *s5Worker {
	t.Helper()
	close(d.migrationCh)
	admin, base := startTestDaemon(t, d, []APIEndpoint{queueCancelCmd, queueRetryCmd, batchResetCmd}, []APIEndpoint{workerCommandCmd, update})
	tr, ok := admin.Transport.(*http.Transport)
	require.True(t, ok)
	worker := tr.Clone()
	worker.TLSClientConfig.Certificates = nil
	t.Cleanup(worker.CloseIdleConnections)
	admin.Timeout = 30 * time.Second
	w := &s5Worker{d: d, admin: admin, client: &http.Client{Transport: worker}, base: base}
	return w.forInstance(t, id)
}

func (w *s5Worker) forInstance(t *testing.T, id uuid.UUID) *s5Worker {
	t.Helper()
	d := w.d
	q, err := d.queue.GetByInstanceUUID(t.Context(), id)
	require.NoError(t, err)
	cursors := sqlite.NewQueueCursors(transaction.Enable(d.db.DB))
	require.NoError(t, cursors.Invalidate(t.Context(), q.ID, uuid.NewString()))

	next := *w
	next.id = id
	next.secret = q.SecretToken.String()
	next.cmd = next.poll(t)
	require.Equal(t, api.WORKERCOMMAND_IMPORT_DISKS, next.cmd.Command)
	require.NotEmpty(t, next.cmd.ExecutionID)
	require.NotNil(t, next.cmd.Cursor)
	return &next
}

func (w *s5Worker) url(action string) string {
	return w.base + "/internal/worker/" + w.id.String() + "/:" + action + "?secret=" + w.secret
}

func (w *s5Worker) poll(t *testing.T) api.WorkerCommand {
	t.Helper()
	client := &http.Client{Transport: w.client.Transport, Timeout: 30 * time.Second}
	code, body := probeAPI(t, client, http.MethodPost, w.url("command"), nil, nil)
	require.Equal(t, http.StatusOK, code, body)
	var reply struct {
		Metadata api.WorkerCommand
	}

	require.NoError(t, json.Unmarshal([]byte(body), &reply))
	return reply.Metadata
}

func s5Post(client *http.Client, url string, body []byte, want int) error {
	resp, err := client.Post(url, "application/json", bytes.NewReader(body))
	if err != nil {
		return err
	}

	err = resp.Body.Close()
	if resp.StatusCode != want {
		return fmt.Errorf("Expected HTTP %d, got %d", want, resp.StatusCode)
	}

	return err
}

func (w *s5Worker) action(path string, want int) error {
	return s5Post(w.admin, w.base+"/1.0/"+path, nil, want)
}

func (w *s5Worker) send(status api.WorkerResponseType, want int) error {
	timeout := 5 * time.Second
	r := api.WorkerResponse{Status: status, Command: w.cmd.Command, ExecutionID: w.cmd.ExecutionID}
	switch status {
	case api.WORKERRESPONSE_HEARTBEAT:
		seq := uint64(2)
		r.Progress = &api.WorkerProgress{Version: api.WorkerProgressVersion, Stage: api.WorkerStageCopy, Sequence: &seq}
	case api.WORKERRESPONSE_RUNNING:
		r.StatusMessage = "copying"
	case api.WORKERRESPONSE_CURSOR:
		r.Cursor = &api.CursorReport{Operation: api.CursorPreviewBegin, Generation: w.cmd.Cursor.Generation, Seq: w.cmd.Cursor.Seq}
	case api.WORKERRESPONSE_SUCCESS, api.WORKERRESPONSE_FAILED:
		timeout = 30 * time.Second
	}

	body, err := json.Marshal(r)
	if err != nil {
		return err
	}

	client := &http.Client{Transport: w.client.Transport, Timeout: timeout}
	return s5Post(client, w.url("update"), body, want)
}

func (w *s5Worker) contact() time.Time {
	return w.d.queueHandler.LastWorkerUpdate(w.id)
}

func (w *s5Worker) accepted(t *testing.T, status api.WorkerResponseType) {
	t.Helper()
	before := w.contact()
	require.NoError(t, w.send(status, http.StatusOK))
	require.True(t, w.contact().After(before), "missing contact for %v", status)
}

func (w *s5Worker) probe(t *testing.T) {
	t.Helper()
	d, id := w.d, w.id
	w.accepted(t, api.WORKERRESPONSE_HEARTBEAT)
	require.True(t, d.queueHandler.HeartbeatSeen(id))
	w.accepted(t, api.WORKERRESPONSE_RUNNING)
	w.accepted(t, api.WORKERRESPONSE_CURSOR)
	q, err := d.queue.GetByInstanceUUID(t.Context(), id)
	require.NoError(t, err)
	require.Equal(t, "copying", q.MigrationStatusMessage)
	require.False(t, q.WorkerRecoverySince.Valid)
	d.checkWorkerSilence(t.Context(), *q)
	require.False(t, d.watchdogState().restartedAfter(id, w.contact()))
	before := w.contact()
	next := w.poll(t)
	require.True(t, w.contact().After(before))
	require.Equal(t, api.WORKERCOMMAND_IMPORT_DISKS, next.Command)
	require.NotEmpty(t, next.ExecutionID)
	require.NotEqual(t, w.cmd.ExecutionID, next.ExecutionID)
	w.cmd = next
	w.accepted(t, api.WORKERRESPONSE_SUCCESS)
	q, err = d.queue.GetByInstanceUUID(t.Context(), id)
	require.NoError(t, err)
	require.Equal(t, api.MIGRATIONSTATUS_IDLE, q.MigrationStatus)
	require.Equal(t, migration.IMPORTSTAGE_FINAL, q.ImportStage)
	require.False(t, q.WorkerRecoverySince.Valid)
}

func s5Unrelated(t *testing.T, f *watchdogFixture) *s5Worker {
	t.Helper()
	now := time.Now().UTC()
	useClock(t, &now)
	f.setEntry(t, f.vm3, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, false)
	return newS5Worker(t, f.d, f.vm3, workerUpdateCmd)
}

func requireS5Unlocked(t *testing.T) {
	t.Helper()
	require.True(t, workerLock.TryLock(), "remote call holds the global lock")
	workerLock.Unlock()
}

func TestWorkerWatchdogStages(t *testing.T) {
	tests := []struct {
		name      string
		status    api.MigrationStatusType
		stage     migration.ImportStage
		running   bool
		silence   time.Duration
		heartbeat bool
		vmStatus  incusAPI.StatusCode
		execErr   error

		wantRestart bool
		wantStop    bool
		wantStatus  api.MigrationStatusType
		wantRestore bool
	}{
		{name: "background import below the restart limit", status: api.MIGRATIONSTATUS_BACKGROUND_IMPORT, silence: 4 * time.Minute, heartbeat: true, wantStatus: api.MIGRATIONSTATUS_BACKGROUND_IMPORT},
		{name: "background import: restart", status: api.MIGRATIONSTATUS_BACKGROUND_IMPORT, silence: 6 * time.Minute, heartbeat: true, wantRestart: true, wantStatus: api.MIGRATIONSTATUS_BACKGROUND_IMPORT},
		{name: "background import: stop, no restore", status: api.MIGRATIONSTATUS_BACKGROUND_IMPORT, running: true, silence: 16 * time.Minute, heartbeat: true, wantStop: true, wantStatus: api.MIGRATIONSTATUS_ERROR},
		{name: "final import: stop and restore", status: api.MIGRATIONSTATUS_FINAL_IMPORT, running: true, silence: 16 * time.Minute, heartbeat: true, wantStop: true, wantStatus: api.MIGRATIONSTATUS_ERROR, wantRestore: true},
		{name: "final import of a source that was off: no restore", status: api.MIGRATIONSTATUS_FINAL_IMPORT, silence: 16 * time.Minute, heartbeat: true, wantStop: true, wantStatus: api.MIGRATIONSTATUS_ERROR},
		{name: "older worker: long restart limit", status: api.MIGRATIONSTATUS_BACKGROUND_IMPORT, silence: 59 * time.Minute, wantStatus: api.MIGRATIONSTATUS_BACKGROUND_IMPORT},
		{name: "older worker: restart", status: api.MIGRATIONSTATUS_BACKGROUND_IMPORT, silence: 61 * time.Minute, wantRestart: true, wantStatus: api.MIGRATIONSTATUS_BACKGROUND_IMPORT},
		{name: "older worker: long stop limit", status: api.MIGRATIONSTATUS_FINAL_IMPORT, running: true, silence: 121 * time.Minute, wantStop: true, wantStatus: api.MIGRATIONSTATUS_ERROR, wantRestore: true},
		{name: "post-import is never restarted", status: api.MIGRATIONSTATUS_POST_IMPORT, running: true, silence: 6 * time.Minute, heartbeat: true, wantStatus: api.MIGRATIONSTATUS_POST_IMPORT},
		{name: "post-import: stop and restore", status: api.MIGRATIONSTATUS_POST_IMPORT, running: true, silence: 16 * time.Minute, heartbeat: true, wantStop: true, wantStatus: api.MIGRATIONSTATUS_ERROR, wantRestore: true},
		{name: "complete and polling: short limits without heartbeats", status: api.MIGRATIONSTATUS_IDLE, stage: migration.IMPORTSTAGE_COMPLETE, silence: 6 * time.Minute, wantRestart: true, wantStatus: api.MIGRATIONSTATUS_IDLE},
		{name: "complete: stop and restore", status: api.MIGRATIONSTATUS_IDLE, stage: migration.IMPORTSTAGE_COMPLETE, running: true, silence: 16 * time.Minute, wantStop: true, wantStatus: api.MIGRATIONSTATUS_ERROR, wantRestore: true},
		{name: "waiting for the window: stop without restore", status: api.MIGRATIONSTATUS_IDLE, stage: migration.IMPORTSTAGE_FINAL, running: true, silence: 16 * time.Minute, wantStop: true, wantStatus: api.MIGRATIONSTATUS_ERROR},
		{name: "a stopped VM that does not boot only the worker is not started: stop confirmed", status: api.MIGRATIONSTATUS_BACKGROUND_IMPORT, silence: 6 * time.Minute, heartbeat: true, vmStatus: incusAPI.Stopped, wantStatus: api.MIGRATIONSTATUS_ERROR},
		{name: "a failed restart stops the worker", status: api.MIGRATIONSTATUS_BACKGROUND_IMPORT, silence: 6 * time.Minute, heartbeat: true, execErr: errors.New("exec failed"), wantRestart: true, wantStatus: api.MIGRATIONSTATUS_ERROR},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newWatchdogFixture(t)
			stage := tc.stage
			if stage == "" {
				stage = migration.IMPORTSTAGE_BACKGROUND
			}

			f.setEntry(t, f.vm2, tc.status, stage, tc.running)
			if tc.vmStatus != 0 {
				f.vm.status = tc.vmStatus
			}

			f.vm.execErr = tc.execErr
			now := f.silent(t, f.vm2, tc.silence, tc.heartbeat)
			if tc.status == api.MIGRATIONSTATUS_IDLE && stage == migration.IMPORTSTAGE_FINAL {
				useClock(t, &now)
				f.pass(t)
				now = now.Add(tc.silence)
			}

			f.pass(t)

			q := f.entry(t, f.vm2)
			require.Equal(t, tc.wantStatus, q.MigrationStatus)
			require.Equal(t, tc.wantRestore, q.WorkerRecoverySince.Valid)
			require.Equal(t, tc.wantRestart, slices.ContainsFunc(f.vm.execs, restartCommand))
			if tc.wantStop {
				require.True(t, slices.ContainsFunc(f.vm.execs, stopCommand))
			}

			// Every target and source connection is closed again.
			require.Equal(t, f.targetConnects, f.targetDisconnects)
			require.Equal(t, f.sourceConnects, f.sourceDisconnects)
			require.Zero(t, f.d.owners.Len())
		})
	}
}

func TestWorkerWatchdogNoVM(t *testing.T) {
	f := newWatchdogFixture(t)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, false)
	f.vm.status = 0
	f.silent(t, f.vm2, 16*time.Minute, true)
	f.pass(t)

	require.Equal(t, api.MIGRATIONSTATUS_ERROR, f.entry(t, f.vm2).MigrationStatus)
}

// Start one worker in the large-Windows setup of #470. The other VM stays in CREATING during the watchdog passes.
func newIdleLargeWindowsWorker(t *testing.T, stage migration.ImportStage) *watchdogFixture {
	t.Helper()
	ctx := t.Context()
	a := newAdmissionFixture(t, `, "create_limit": 10`)
	a.source(t, "src", admissionDefaultSource)
	ids := make([]uuid.UUID, 0, 2)
	for _, batch := range []string{"b1", "b2"} {
		a.batch(t, batch, time.Time{})
		name := "win-" + batch
		id := a.vm(t, name, "src", batch, true)
		inst, err := a.d.instance.GetByUUID(ctx, id)
		require.NoError(t, err)
		inst.Properties.OS = "windows"
		inst.Properties.OSDescription = "Microsoft Windows Server 2022 (64-bit)"
		inst.Properties.Disks = []api.InstancePropertiesDisk{
			{Name: name + "_disk", Capacity: 100 << 30, Supported: true, BackgroundImportVerified: true},
			{Name: name + "_data1", Capacity: 5_000_000_000_000, Supported: true, BackgroundImportVerified: true},
			{Name: name + "_data2", Capacity: 4_000_000_000_000, Supported: true, BackgroundImportVerified: true},
		}

		require.NoError(t, a.d.instance.Update(ctx, inst, true))
		ids = append(ids, id)
	}

	a.pass(t, ids...)
	f := &watchdogFixture{sourceHostFixture: &sourceHostFixture{d: a.d, vm2: ids[0]}}
	f.mockWorkers(t)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_IDLE, stage, false)
	return f
}

func newLargeWindowsWatchdog(t *testing.T, stage migration.ImportStage) (*watchdogFixture, migration.WorkerCommand) {
	t.Helper()
	f := newIdleLargeWindowsWorker(t, stage)
	cmd, err := issueTestCommand(t.Context(), f.d.queue, f.vm2)
	require.NoError(t, err)
	return f, cmd
}

func (f *watchdogFixture) reopenForWatchdog(t *testing.T, status api.MigrationStatusType, capable bool) time.Time {
	t.Helper()
	f.reopenFailureDB(t)
	require.NoError(t, f.d.syncActiveBatches(t.Context()))
	q := f.entry(t, f.vm2)
	require.Equal(t, status, q.MigrationStatus)
	require.Equal(t, capable, q.HeartbeatCapable)
	require.False(t, f.d.queueHandler.HeartbeatSeen(f.vm2))
	start := f.d.queueHandler.LastWorkerUpdate(f.vm2)
	require.NotZero(t, start)
	return start
}

// One heartbeat before the first cursor report keeps the short limits across a daemon restart (#470).
func TestWorkerHeartbeatAfterDaemonRestart(t *testing.T) {
	for _, tc := range []struct {
		status  api.MigrationStatusType
		stage   migration.ImportStage
		command api.WorkerCommandType
	}{
		{api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, api.WORKERCOMMAND_IMPORT_DISKS},
		{api.MIGRATIONSTATUS_FINAL_IMPORT, migration.IMPORTSTAGE_FINAL, api.WORKERCOMMAND_FINALIZE_IMPORT},
	} {
		t.Run(string(tc.status), func(t *testing.T) {
			f, cmd := newLargeWindowsWatchdog(t, tc.stage)
			id := f.vm2
			require.Equal(t, tc.command, cmd.Command)
			require.NotNil(t, cmd.Cursor)
			require.Equal(t, int64(1), cmd.Cursor.Deliveries)
			require.Empty(t, cmd.Cursor.Disks)
			require.False(t, f.entry(t, id).HeartbeatCapable)
			_, err := f.d.queue.ProcessWorkerUpdate(t.Context(), id, api.WorkerResponse{
				Command: cmd.Command, ExecutionID: cmd.ExecutionID, Status: api.WORKERRESPONSE_HEARTBEAT,
			})
			require.NoError(t, err)
			require.True(t, f.d.queueHandler.HeartbeatSeen(id))

			start := f.reopenForWatchdog(t, tc.status, true)
			now := start.Add(5*time.Minute - time.Nanosecond)
			useClock(t, &now)
			f.pass(t)
			require.Zero(t, f.targetConnects)
			require.Equal(t, tc.status, f.entry(t, id).MigrationStatus)

			now = start.Add(5 * time.Minute)
			f.pass(t)
			require.Len(t, f.vm.execs, 1)
			require.True(t, restartCommand(f.vm.execs[0]))
			require.True(t, f.entry(t, id).HeartbeatCapable)
			now = start.Add(15*time.Minute - time.Nanosecond)
			f.pass(t)
			require.Len(t, f.vm.execs, 1)
			require.Equal(t, tc.status, f.entry(t, id).MigrationStatus)

			now = start.Add(15 * time.Minute)
			f.pass(t)
			require.Len(t, f.vm.execs, 2)
			require.True(t, stopCommand(f.vm.execs[1]))
			require.Equal(t, api.MIGRATIONSTATUS_ERROR, f.entry(t, id).MigrationStatus)
		})
	}
}

// A poll and a RUNNING report alone leave the worker on the legacy limits after a daemon restart (#470).
func TestWorkerLegacyLimitsAfterDaemonRestart(t *testing.T) {
	for _, tc := range []struct {
		status    api.MigrationStatusType
		stage     migration.ImportStage
		restarts  int
		stopAfter time.Duration
	}{
		{api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, 1, 121 * time.Minute},
		{api.MIGRATIONSTATUS_POST_IMPORT, migration.IMPORTSTAGE_COMPLETE, 0, 120 * time.Minute},
	} {
		t.Run(string(tc.status), func(t *testing.T) {
			f, cmd := newLargeWindowsWatchdog(t, tc.stage)
			id := f.vm2
			if tc.status == api.MIGRATIONSTATUS_POST_IMPORT {
				_, err := f.d.queue.ProcessWorkerUpdate(t.Context(), id, api.WorkerResponse{
					Command: cmd.Command, ExecutionID: cmd.ExecutionID, Status: api.WORKERRESPONSE_RUNNING,
				})
				require.NoError(t, err)
			} else {
				require.NoError(t, legacyUpdate(t, f, id))
			}

			start := f.reopenForWatchdog(t, tc.status, false)
			restart, stop := f.d.workerLimits(*f.entry(t, id))
			require.Equal(t, 60*time.Minute, restart)
			require.Equal(t, 120*time.Minute, stop)
			now := start.Add(59 * time.Minute)
			useClock(t, &now)
			f.pass(t)
			require.Zero(t, f.targetConnects)
			now = start.Add(61 * time.Minute)
			f.pass(t)
			require.Len(t, f.vm.execs, tc.restarts)
			require.Equal(t, tc.restarts, restarts(f))

			now = start.Add(120*time.Minute - time.Nanosecond)
			f.pass(t)
			require.Len(t, f.vm.execs, tc.restarts)
			require.Equal(t, tc.status, f.entry(t, id).MigrationStatus)
			now = start.Add(tc.stopAfter)
			f.pass(t)
			require.Len(t, f.vm.execs, tc.restarts+1)
			require.True(t, stopCommand(f.vm.execs[tc.restarts]))
			require.Equal(t, api.MIGRATIONSTATUS_ERROR, f.entry(t, id).MigrationStatus)
		})
	}
}

func TestWorkerHeartbeatUpdate(t *testing.T) {
	f := newWatchdogFixture(t)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, false)
	before := f.entry(t, f.vm2)

	require.False(t, before.HeartbeatCapable)

	ctx, id := t.Context(), f.vm2
	heartbeat := api.WorkerResponse{Command: api.WORKERCOMMAND_IMPORT_DISKS, Status: api.WORKERRESPONSE_HEARTBEAT, ExecutionID: "ignored"}

	// A capability write that affects no row must fail the report without publishing contact or adopting its execution.
	_, err := f.d.db.DB.ExecContext(ctx, `CREATE TEMP TRIGGER ignore_capability BEFORE UPDATE OF heartbeat_capable ON queue
BEGIN SELECT RAISE(IGNORE); END`)
	require.NoError(t, err)
	_, err = f.d.queue.ProcessWorkerUpdate(ctx, id, heartbeat)
	require.ErrorIs(t, err, sql.ErrNoRows)
	require.Equal(t, before, f.entry(t, id))
	require.Zero(t, f.d.queueHandler.LastWorkerUpdate(id))
	require.False(t, f.d.queueHandler.HeartbeatSeen(id))
	_, err = f.d.db.DB.ExecContext(ctx, "DROP TRIGGER ignore_capability")
	require.NoError(t, err)

	// The first accepted heartbeat changes only the capability of the worker VM.
	heartbeat.ExecutionID = "e1"
	got, err := f.d.queue.ProcessWorkerUpdate(ctx, id, heartbeat)
	require.NoError(t, err)
	before.HeartbeatCapable = true
	require.Equal(t, *before, got)
	require.Equal(t, before, f.entry(t, f.vm2))

	// The first identifier after a daemon restart is adopted; another one is refused.
	_, err = f.d.queue.ProcessWorkerUpdate(t.Context(), f.vm2, api.WorkerResponse{Command: api.WORKERCOMMAND_IMPORT_DISKS, Status: api.WORKERRESPONSE_HEARTBEAT, ExecutionID: "e2"})
	require.ErrorIs(t, err, migration.ErrOperationNotPermitted)

	// A heartbeat of another command is refused.
	_, err = f.d.queue.ProcessWorkerUpdate(t.Context(), f.vm2, api.WorkerResponse{Command: api.WORKERCOMMAND_FINALIZE_IMPORT, Status: api.WORKERRESPONSE_HEARTBEAT, ExecutionID: "e1"})
	require.ErrorIs(t, err, migration.ErrOperationNotPermitted)

	// No heartbeat without an active command.
	_, err = f.d.queue.ProcessWorkerUpdate(t.Context(), f.vm1, api.WorkerResponse{Command: api.WORKERCOMMAND_IMPORT_DISKS, Status: api.WORKERRESPONSE_HEARTBEAT})
	require.Error(t, err)
}

func TestWorkerHeartbeatCapabilityClears(t *testing.T) {
	f := newWatchdogFixture(t)
	ctx, id := t.Context(), f.vm2
	svc := f.d.queue

	// A replacement VM starts with no evidence from the previous generation.
	q := f.entry(t, id)
	q.MigrationStatus = api.MIGRATIONSTATUS_WAITING
	q.HeartbeatCapable = true
	require.NoError(t, svc.Update(ctx, q))
	require.True(t, f.entry(t, id).HeartbeatCapable)
	created, err := svc.UpdateStatusByUUID(ctx, id, api.MIGRATIONSTATUS_CREATING, "creating", migration.IMPORTSTAGE_BACKGROUND, nil)
	require.NoError(t, err)
	require.NotEmpty(t, created.CursorGeneration)
	require.False(t, created.HeartbeatCapable)
	require.False(t, f.entry(t, id).HeartbeatCapable)

	// Cancellation keeps the evidence until ApplyRetry rotates the attempt.
	f.setEntry(t, id, api.MIGRATIONSTATUS_POST_IMPORT, migration.IMPORTSTAGE_COMPLETE, false)
	_, err = svc.ProcessWorkerUpdate(ctx, id, api.WorkerResponse{
		Command: api.WORKERCOMMAND_POST_IMPORT, ExecutionID: "conversion", Status: api.WORKERRESPONSE_HEARTBEAT,
	})
	require.NoError(t, err)
	_, _, err = svc.CancelByUUID(ctx, id)
	require.NoError(t, err)
	require.True(t, f.entry(t, id).HeartbeatCapable)
	plan, err := svc.PrepareRetry(ctx, id, f.d.network)
	require.NoError(t, err)
	retried, err := svc.ApplyRetry(ctx, plan, f.d.network)
	require.NoError(t, err)
	require.NotEqual(t, created.SecretToken, retried.SecretToken)
	require.False(t, retried.HeartbeatCapable)
	require.False(t, f.entry(t, id).HeartbeatCapable)
}

// workerBootDevices returns the devices of a worker VM as SetupVM defines them, with the given worker volume.
func workerBootDevices(volume string) map[string]map[string]string {
	key := util.WorkerDevice("x86_64")
	return map[string]map[string]string{
		"root": {"type": "disk", "pool": "default", "path": "/"},
		key:    {"type": "disk", "pool": "default", "source": volume, "boot.priority": "10", "readonly": "true", "io.bus": "virtio-blk"},
	}
}

func TestWorkerWatchdogStartsAStoppedWorkerVM(t *testing.T) {
	digest := [sha256.Size]byte{1, 2, 3}
	origDigest := workerDigest
	t.Cleanup(func() { workerDigest = origDigest })
	workerDigest = func(*sys.OS, string) ([sha256.Size]byte, error) { return digest, nil }

	key := util.WorkerDevice("x86_64")
	tests := []struct {
		name    string
		devices func() map[string]map[string]string
		config  map[string]string

		wantStart bool
	}{
		{name: "legacy worker volume", devices: func() map[string]map[string]string { return workerBootDevices(key) }, config: map[string]string{"migration.stateful": "false"}, wantStart: true},
		{name: "current worker volume", devices: func() map[string]map[string]string { return workerBootDevices(util.WorkerVolume("x86_64", digest)) }, config: map[string]string{"migration.stateful": "false"}, wantStart: true},
		{name: "another worker volume", devices: func() map[string]map[string]string {
			return workerBootDevices(util.WorkerVolume("x86_64", [sha256.Size]byte{9}))
		}, config: map[string]string{"migration.stateful": "false"}},
		{name: "a finalized VM", devices: func() map[string]map[string]string { return workerBootDevices(key) }},
		{name: "another boot device", devices: func() map[string]map[string]string {
			d := workerBootDevices(key)
			d["disk1"] = map[string]string{"type": "disk", "pool": "default", "boot.priority": "1"}
			return d
		}, config: map[string]string{"migration.stateful": "false"}},
		{name: "worker volume on another pool than the root disk", devices: func() map[string]map[string]string {
			d := workerBootDevices(key)
			d[key]["pool"] = "other"
			return d
		}, config: map[string]string{"migration.stateful": "false"}},
		{name: "raw QEMU options", devices: func() map[string]map[string]string { return workerBootDevices(key) }, config: map[string]string{"migration.stateful": "false", "raw.qemu": "-S"}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newWatchdogFixture(t)
			f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, false)
			f.vm.status = incusAPI.Stopped
			f.vm.devices = tc.devices()
			f.vm.config = tc.config
			f.silent(t, f.vm2, 6*time.Minute, true)
			f.pass(t)

			q := f.entry(t, f.vm2)
			if tc.wantStart {
				require.Equal(t, 1, f.vm.starts)
				require.Equal(t, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, q.MigrationStatus)
				require.Contains(t, q.MigrationStatusMessage, "Restarted")
				_, err := f.d.queue.ProcessWorkerUpdate(t.Context(), f.vm2, api.WorkerResponse{Command: api.WORKERCOMMAND_IMPORT_DISKS, Status: api.WORKERRESPONSE_RUNNING, ExecutionID: "old"})
				require.ErrorIs(t, err, migration.ErrOperationNotPermitted)
			} else {
				require.Zero(t, f.vm.starts)
				require.Equal(t, api.MIGRATIONSTATUS_ERROR, q.MigrationStatus)
			}
		})
	}
}

func TestBatchResetRefusesAClaimedEntry(t *testing.T) {
	f := newWatchdogFixture(t)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_FINAL_IMPORT, migration.IMPORTSTAGE_BACKGROUND, true)
	q := f.entry(t, f.vm2)
	q.WorkerRecoverySince = sql.NullTime{Time: time.Now().UTC(), Valid: true}
	require.NoError(t, f.d.queue.Update(t.Context(), q))

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/1.0/batches/b1/:reset?force=1", nil)
	req.SetPathValue("name", "b1")
	rec := httptest.NewRecorder()
	require.NoError(t, batchResetPost(f.d, req).Render(rec))
	require.Equal(t, http.StatusBadRequest, rec.Code)

	// Nothing of the batch changed.
	q = f.entry(t, f.vm2)
	require.Equal(t, api.MIGRATIONSTATUS_FINAL_IMPORT, q.MigrationStatus)
	require.True(t, q.WorkerRecoveryClaimed())
}

// --- round 2 helpers ---

// useClock makes the watchdog clock and the restore settle clock return the value of *now.
func useClock(t *testing.T, now *time.Time) {
	t.Helper()

	origWatchdog, origRestore := watchdogNow, restoreNow
	t.Cleanup(func() { watchdogNow, restoreNow = origWatchdog, origRestore })
	watchdogNow = func() time.Time { return *now }
	restoreNow = func() time.Time { return *now }
}

// legacyUpdate sends a RUNNING update without a command or an identifier, as an older worker does.
func legacyUpdate(t *testing.T, f *watchdogFixture, id uuid.UUID) error {
	t.Helper()

	_, err := f.d.queue.ProcessWorkerUpdate(t.Context(), id, api.WorkerResponse{Status: api.WORKERRESPONSE_RUNNING})
	return err
}

func TestS5CancelAndResetIsolation(t *testing.T) {
	for _, step := range []string{"stop", "cleanup", "restore", "reset"} {
		t.Run(step, func(t *testing.T) {
			f := newWatchdogFixture(t)
			w := s5Unrelated(t, f)
			f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, false)
			g := newS5Gate()
			path := "queue/" + f.vm2.String() + "/:cancel"
			switch step {
			case "stop":
				f.vm.onStop = g.block
			case "cleanup":
				path += "?cleanup=1"
				f.pause = g.at("cleanup")
			case "restore":
				f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_FINAL_IMPORT, migration.IMPORTSTAGE_FINAL, true)
				f.pause = g.at("restore")
			case "reset":
				path = "batches/b1/:reset?force=1"
				f.pause = g.at("cleanup")
			}

			require.Zero(t, f.d.owners.Len())
			finish := g.run(t, func() error { return w.action(path, http.StatusOK) })
			g.wait(t)
			requireS5Unlocked(t)
			require.ErrorIs(t, f.d.owners.Busy(f.vm2), migration.ErrEntryBusy)
			w.probe(t)
			finish()
			require.Zero(t, f.d.owners.Len())
		})
	}
}

func TestS5WatchdogIsolation(t *testing.T) {
	for _, step := range []string{"inspect", "stop", "force", "resume"} {
		t.Run(step, func(t *testing.T) {
			f := newWatchdogFixture(t)
			w := s5Unrelated(t, f)
			d, id := f.d, f.vm2
			f.setEntry(t, id, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, false)
			q := f.entry(t, id)
			g := newS5Gate()
			age := workerRecoverySilence + time.Minute
			switch step {
			case "inspect":
				age = workerRestartSilence + time.Minute
				f.pause = g.at("inspect")
			case "force":
				f.vm.execErr = errors.New("agent unavailable")
				f.pause = g.at("force")
			case "resume", "stop":
				f.vm.onStop = g.block
			}

			if step == "resume" {
				q.WorkerRecoverySince = sql.NullTime{Time: watchdogNow(), Valid: true}
				require.NoError(t, d.queue.Update(t.Context(), q))
				q = f.entry(t, id)
			}

			contact := f.silent(t, id, age, true)
			finish := g.run(t, func() error {
				if step == "resume" {
					return d.resumeClaimedWorker(t.Context(), *q)
				}

				return d.handleSilentWorker(t.Context(), *q, contact)
			})
			g.wait(t)
			requireS5Unlocked(t)
			w.probe(t)
			code := http.StatusBadRequest
			if step == "inspect" {
				require.ErrorContains(t, d.owners.Busy(id), string(migration.OwnerWatchdog))
				code = http.StatusServiceUnavailable
			} else {
				require.NoError(t, d.owners.Busy(id))
				require.True(t, f.entry(t, id).WorkerRecoveryClaimed())
			}

			require.NoError(t, w.action("queue/"+id.String()+"/:cancel", code))
			finish()
			require.Len(t, f.vm.execs, 1)
			require.Equal(t, step == "inspect", restartCommand(f.vm.execs[0]))
		})
	}
}

// Hold a real beginImports reader in discovery. The failed lookup ends the
// pass without creating a VM once released.
func s5Discovery(t *testing.T, verify, writer bool) {
	t.Helper()
	now := time.Now().UTC()
	useClock(t, &now)
	f := newSplitFixture(t)
	d := f.d
	waiting := f.instance(t, "waiting", "src")
	active := f.instance(t, "active", "src")
	if verify {
		waiting.Properties.Disks[0].BackgroundImportVerified = false
		require.NoError(t, d.instance.Update(t.Context(), &waiting, true))
	}

	_, err := d.batch.Create(t.Context(), migration.Batch{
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
	_, err = d.batch.UpdateStatusByName(t.Context(), "b1", api.BATCHSTATUS_RUNNING, string(api.BATCHSTATUS_RUNNING))
	require.NoError(t, err)
	f.queue(t, waiting, api.MIGRATIONSTATUS_WAITING, "queued")
	f.queue(t, active, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, "copy")
	w := newS5Worker(t, d, active.UUID, workerUpdateCmd)
	g := newS5Gate()
	if verify {
		makeSource := source.NewVMSource
		t.Cleanup(func() { source.NewVMSource = makeSource })
		source.NewVMSource = func(api.Source) (source.Source, error) {
			return &source.SourceMock{
				TimeoutFunc:    func() time.Duration { return time.Minute },
				ConnectFunc:    func(context.Context) error { return nil },
				DisconnectFunc: func(context.Context) error { return nil },
				VerifyBackgroundImportFunc: func(context.Context, migration.Instances) (migration.Instances, error) {
					g.block()
					return nil, errors.New("verification unavailable")
				},
			}, nil
		}
	} else {
		noVCenter(t)
		makeTarget := target.NewTarget
		t.Cleanup(func() { target.NewTarget = makeTarget })
		target.NewTarget = func(api.Target) (target.Target, error) {
			return &target.TargetMock{
				GetNameFunc:    func() string { return "tgt" },
				TimeoutFunc:    func() time.Duration { return time.Minute },
				ConnectFunc:    func(context.Context) error { return nil },
				DisconnectFunc: func(context.Context) error { return nil },
				GetDetailsFunc: func(context.Context) (*target.IncusDetails, error) {
					g.block()
					return nil, errors.New("discovery unavailable")
				},
			}, nil
		}
	}

	finish := g.run(t, func() error { return d.beginImports(t.Context(), true) })
	g.wait(t)
	if writer {
		if workerLock.TryLock() {
			workerLock.Unlock()
			t.Fatal("missing reader")
		}

		require.True(t, workerLock.TryRLock())
		workerLock.RUnlock()
		join := g.run(t, func() error { return w.action("queue/"+waiting.UUID.String()+"/:cancel", http.StatusOK) })
		require.Eventually(t, func() bool {
			if !workerLock.TryRLock() {
				return true
			}

			workerLock.RUnlock()
			return false
		}, 5*time.Second, time.Millisecond)
		w.probe(t)
		join()
		require.Equal(t, api.MIGRATIONSTATUS_CANCELED, f.entry(t, waiting.UUID).MigrationStatus)
	} else {
		w.probe(t)
	}

	finish()
}

func TestS5QueuedWriter(t *testing.T) {
	s5Discovery(t, false, true)
}

func TestS5AuthenticationDuringDiscovery(t *testing.T) {
	t.Run("source", func(t *testing.T) { s5Discovery(t, true, false) })
	t.Run("target", func(t *testing.T) { s5Discovery(t, false, false) })
}

func TestWorkerWatchdogRestartRevokesTheOldExecution(t *testing.T) {
	tests := []struct {
		status  api.MigrationStatusType
		stage   migration.ImportStage
		command api.WorkerCommandType
	}{
		{status: api.MIGRATIONSTATUS_BACKGROUND_IMPORT, stage: migration.IMPORTSTAGE_BACKGROUND, command: api.WORKERCOMMAND_IMPORT_DISKS},
		{status: api.MIGRATIONSTATUS_FINAL_IMPORT, stage: migration.IMPORTSTAGE_FINAL, command: api.WORKERCOMMAND_FINALIZE_IMPORT},
	}

	for _, tc := range tests {
		t.Run(string(tc.status), func(t *testing.T) {
			f := newWatchdogFixture(t)
			f.setEntry(t, f.vm2, tc.status, tc.stage, false)

			// Before the restart, the current execution of the command is accepted.
			cmd, err := issueTestCommand(t.Context(), f.d.queue, f.vm2)
			require.NoError(t, err)
			require.Equal(t, tc.command, cmd.Command)
			_, err = f.d.queue.ProcessWorkerUpdate(t.Context(), f.vm2, api.WorkerResponse{Command: tc.command, Status: api.WORKERRESPONSE_HEARTBEAT, ExecutionID: cmd.ExecutionID})
			require.NoError(t, err)
			require.NoError(t, legacyUpdate(t, f, f.vm2))

			f.silent(t, f.vm2, 6*time.Minute, true)
			f.pass(t)
			require.True(t, slices.ContainsFunc(f.vm.execs, restartCommand))

			// After it, neither the old execution nor an older worker without an identifier counts.
			_, err = f.d.queue.ProcessWorkerUpdate(t.Context(), f.vm2, api.WorkerResponse{Command: tc.command, Status: api.WORKERRESPONSE_HEARTBEAT, ExecutionID: cmd.ExecutionID})
			require.ErrorIs(t, err, migration.ErrOperationNotPermitted)
			require.ErrorIs(t, legacyUpdate(t, f, f.vm2), migration.ErrOperationNotPermitted)

			// The restarted worker gets a new execution.
			next, err := issueTestCommand(t.Context(), f.d.queue, f.vm2)
			require.NoError(t, err)
			require.NotEqual(t, cmd.ExecutionID, next.ExecutionID)
			_, err = f.d.queue.ProcessWorkerUpdate(t.Context(), f.vm2, api.WorkerResponse{Command: tc.command, Status: api.WORKERRESPONSE_HEARTBEAT, ExecutionID: next.ExecutionID})
			require.NoError(t, err)
		})
	}
}

func TestWorkerWatchdogStoppedBatchIsWatched(t *testing.T) {
	f := newWatchdogFixture(t)

	// vm3 belongs to the batch that does not run; its worker can still run a command.
	f.setEntry(t, f.vm3, api.MIGRATIONSTATUS_FINAL_IMPORT, migration.IMPORTSTAGE_FINAL, true)
	f.silent(t, f.vm3, 16*time.Minute, true)
	f.pass(t)

	q := f.entry(t, f.vm3)
	require.Equal(t, api.MIGRATIONSTATUS_ERROR, q.MigrationStatus)
	require.True(t, q.SourceRestorePending())
	require.Equal(t, 1, f.powerOns)
	require.NotEmpty(t, f.sourceVMs)
	for _, id := range f.sourceVMs {
		require.Equal(t, f.vm3, id)
	}
}

func TestWorkerWatchdogRestartIsNoContact(t *testing.T) {
	now := time.Now().UTC()
	useClock(t, &now)

	f := newWatchdogFixture(t)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, false)
	f.d.queueHandler.RecordWorkerHeartbeat(f.vm2)
	contact := now.Add(-6 * time.Minute)
	require.NoError(t, f.d.queueHandler.InitWorkerCache(map[uuid.UUID]time.Time{f.vm2: contact}))

	f.pass(t)
	now = now.Add(time.Minute)
	f.pass(t)
	require.Len(t, f.vm.execs, 1)
	require.Equal(t, contact, f.d.queueHandler.LastWorkerUpdate(f.vm2))

	// The stop limit counts from the last contact, not from the restart.
	now = contact.Add(workerRecoverySilence)
	f.pass(t)
	require.Equal(t, api.MIGRATIONSTATUS_ERROR, f.entry(t, f.vm2).MigrationStatus)
}

func TestS5TerminalAcrossRestartLimit(t *testing.T) {
	for _, when := range []string{"before", "across"} {
		t.Run(when, func(t *testing.T) {
			f := newWatchdogFixture(t)
			d, id := f.d, f.vm2
			f.setEntry(t, f.vm3, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, false)
			f.setEntry(t, id, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, false)
			report, inspect := newS5Gate(), newS5Gate()
			route := workerUpdateCmd
			handle := route.Post.Handler
			route.Post.Handler = func(d *Daemon, r *http.Request) response.Response {
				if r.PathValue("uuid") == id.String() {
					report.block()
				}

				return handle(d, r)
			}

			w := newS5Worker(t, d, id, route)
			other := w.forInstance(t, f.vm3)
			q := *f.entry(t, id)
			old := f.silent(t, id, workerRestartSilence, true)
			now := old.Add(workerRestartSilence - time.Second)
			useClock(t, &now)
			send := report.run(t, func() error { return w.send(api.WORKERRESPONSE_SUCCESS, http.StatusOK) })
			report.wait(t)
			other.probe(t)
			require.NoError(t, d.handleSilentWorker(t.Context(), q, old))
			require.Zero(t, f.targetConnects)
			if when == "before" {
				send()
			}

			f.pause = inspect.at("inspect")
			now = now.Add(time.Second)
			check := inspect.run(t, func() error { return d.handleSilentWorker(t.Context(), q, old) })
			if when == "across" {
				inspect.wait(t)
				send()
			}

			check()
			require.True(t, w.contact().After(old))
			require.Equal(t, api.MIGRATIONSTATUS_IDLE, f.entry(t, id).MigrationStatus)
			require.Empty(t, f.vm.execs)
			require.Zero(t, f.vm.stops)
		})
	}
}

type s5Contact struct {
	migration.WorkerContact
	gate *s5Gate
}

func (c s5Contact) RecordWorkerHeartbeat(id uuid.UUID) {
	c.gate.block()
	c.WorkerContact.RecordWorkerHeartbeat(id)
}

func TestS5ContactCommitFence(t *testing.T) {
	t.Run("initialize", func(t *testing.T) { s5CommitFence(t, true) })
	t.Run("recover", func(t *testing.T) { s5CommitFence(t, false) })
}

func s5CommitFence(t *testing.T, initialize bool) {
	t.Helper()
	f := newWatchdogFixture(t)
	d, id := f.d, f.vm2
	now := time.Now().UTC()
	useClock(t, &now)
	g := newS5Gate()
	tx := transaction.Enable(d.db.DB)
	d.queue = migration.NewQueueService(sqlite.NewQueue(tx), sqlite.NewQueueCursors(tx), d.batch, d.instance, d.source, d.target, d.window,
		migration.WithQueueEntryOwners(d.owners), migration.WithWorkerClock(watchdogNow),
		migration.WithWorkerContact(func() migration.WorkerContact { return s5Contact{d.queueHandler, g} }))
	f.setEntry(t, id, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, false)
	w := newS5Worker(t, d, id, workerUpdateCmd)
	old := f.silent(t, id, workerRecoverySilence+time.Minute, true)
	if initialize {
		d.queueHandler.RemoveFromCache(id)
		old = time.Time{}
	}

	q := *f.entry(t, id)
	send := g.run(t, func() error { return w.send(api.WORKERRESPONSE_HEARTBEAT, http.StatusOK) })
	g.wait(t)
	require.True(t, w.contact().Equal(old))
	requireDatabaseAnswers(t, d)
	started, done := make(chan struct{}), make(chan error, 1)
	go func() {
		close(started)
		if initialize {
			d.checkWorkerSilence(t.Context(), q)
			done <- nil
			return
		}

		done <- d.handleSilentWorker(t.Context(), q, old)
	}()
	<-started
	select {
	case err := <-done:
		t.Fatalf("watchdog passed an unpublished heartbeat: %v", err)
	case <-time.After(200 * time.Millisecond):
	}

	require.True(t, w.contact().Equal(old))
	send()
	require.NoError(t, waitDone(t, done))
	require.True(t, w.contact().After(old))
	require.Zero(t, f.targetConnects)
	require.False(t, f.entry(t, id).WorkerRecoverySince.Valid)
}

func TestS5RestartRevokeFence(t *testing.T) {
	f := newWatchdogFixture(t)
	d, id := f.d, f.vm2
	now := time.Now().UTC().Add(time.Minute)
	useClock(t, &now)
	f.setEntry(t, id, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, false)
	w := newS5Worker(t, d, id, workerUpdateCmd)
	old := f.silent(t, id, workerRestartSilence, true)
	q := *f.entry(t, id)
	g := newS5Gate()
	f.pause = g.at("disconnect")
	finish := g.run(t, func() error { return d.handleSilentWorker(t.Context(), q, old) })
	g.wait(t)
	require.Equal(t, 1, restarts(f))
	idle := w.poll(t)
	require.Equal(t, api.WORKERCOMMAND_IDLE, idle.Command)
	require.Empty(t, idle.ExecutionID)
	require.Nil(t, idle.Cursor)
	require.True(t, w.contact().After(old))
	w.accepted(t, api.WORKERRESPONSE_HEARTBEAT)
	w.accepted(t, api.WORKERRESPONSE_RUNNING)
	w.accepted(t, api.WORKERRESPONSE_CURSOR)
	last := w.contact()
	require.NoError(t, w.send(api.WORKERRESPONSE_FAILED, http.StatusServiceUnavailable))
	require.NoError(t, w.send(api.WORKERRESPONSE_SUCCESS, http.StatusServiceUnavailable))
	_, err := d.db.DB.ExecContext(t.Context(), "CREATE TRIGGER reject_note BEFORE UPDATE ON queue BEGIN SELECT RAISE(ABORT, 'diagnostic'); END")
	require.NoError(t, err)
	finish()
	_, err = d.db.DB.ExecContext(t.Context(), "DROP TRIGGER reject_note")
	require.NoError(t, err)
	require.Zero(t, d.owners.Len())
	require.True(t, d.watchdogState().restartedAfter(id, last))
	require.NoError(t, w.send(api.WORKERRESPONSE_HEARTBEAT, http.StatusBadRequest))
	require.NoError(t, w.send(api.WORKERRESPONSE_SUCCESS, http.StatusBadRequest))
	require.True(t, last.Equal(w.contact()))
	next := w.poll(t)
	require.NotEmpty(t, next.ExecutionID)
	require.NotEqual(t, w.cmd.ExecutionID, next.ExecutionID)
}

// The restart keeps its owner until the restart is recorded: an acquirer that bypasses the service lock, as the finalizer
// does for an expired window, cannot take the entry in between (C11).
func TestS5RestartHoldsOwnerThroughRecord(t *testing.T) {
	f := newWatchdogFixture(t)
	q := f.expiredFinalImport(t, false)
	w := f.d.queue.Watchdog(*q)
	defer w.Release()

	due := func(migration.QueueEntry) bool { return true }
	ok, err := w.Reserve(t.Context(), due)
	require.NoError(t, err)
	require.True(t, ok)
	ok, err = w.Fence(t.Context(), due, func() {})
	require.NoError(t, err)
	require.True(t, ok)

	var finalizer *migration.Owner
	var acquireErr error
	w.Restarted(func() {
		finalizer, acquireErr = f.d.owners.TryAcquire(q.InstanceUUID, migration.OwnerFinalize)
	})

	f.d.owners.Release(finalizer)
	require.ErrorIs(t, acquireErr, migration.ErrEntryBusy)
	require.Zero(t, f.d.owners.Len())
}

func TestS5FailedCancelTerminal(t *testing.T) {
	for _, step := range []string{"before", "retry", "watchdog"} {
		t.Run(step, func(t *testing.T) {
			f := newWatchdogFixture(t)
			d, id := f.d, f.vm2
			now := time.Now().UTC()
			useClock(t, &now)
			f.setEntry(t, id, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, step == "before")
			g, restore := newS5Gate(), newS5Gate()
			want := http.StatusInternalServerError
			if step == "before" {
				want = http.StatusOK
				f.pause = func(at string) {
					switch at {
					case "inspect":
						g.block()
					case "restore":
						restore.block()
					}
				}
			} else {
				f.vm.execErr = errors.New("stop failed")
				f.vm.onStop = g.block
			}

			w := newS5Worker(t, d, id, workerUpdateCmd)
			path := "queue/" + id.String()
			finish := g.run(t, func() error { return w.action(path+"/:cancel", want) })
			defer restore.open()
			g.wait(t)
			if step == "before" {
				w.accepted(t, api.WORKERRESPONSE_FAILED)
				require.Equal(t, api.MIGRATIONSTATUS_ERROR, f.entry(t, id).MigrationStatus)
				g.open()
				restore.wait(t)
				require.ErrorIs(t, d.owners.Busy(id), migration.ErrEntryBusy)
				require.NoError(t, w.action(path+"/:retry", http.StatusServiceUnavailable))
				restore.open()
				finish()
				require.Zero(t, d.owners.Len())
				require.Empty(t, f.vm.execs)
				require.Equal(t, 1, f.powerOns)
				require.Equal(t, api.MIGRATIONSTATUS_CANCELED, f.entry(t, id).MigrationStatus)
				return
			}

			last := w.contact()
			require.NoError(t, w.send(api.WORKERRESPONSE_FAILED, http.StatusServiceUnavailable))
			require.True(t, last.Equal(w.contact()))
			finish()
			require.Zero(t, d.owners.Len())
			require.Equal(t, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, f.entry(t, id).MigrationStatus)
			if step == "retry" {
				w.accepted(t, api.WORKERRESPONSE_FAILED)
			} else {
				f.vm.execErr = nil
				f.silent(t, id, workerRecoverySilence+time.Minute, true)
				f.pass(t)
				require.Len(t, f.vm.execs, 2)
			}

			require.Equal(t, api.MIGRATIONSTATUS_ERROR, f.entry(t, id).MigrationStatus)
		})
	}
}

func TestWorkerWatchdogOwnershipBeforeTheClaim(t *testing.T) {
	f := newWatchdogFixture(t)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, false)
	f.vm.owner = "someone-else"
	f.silent(t, f.vm2, 16*time.Minute, true)
	f.pass(t)

	// No claim, no action on the VM; the reason is visible.
	q := f.entry(t, f.vm2)
	require.Equal(t, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, q.MigrationStatus)
	require.False(t, q.WorkerRecoverySince.Valid)
	require.Contains(t, q.MigrationStatusMessage, "not confirmed")
	require.Empty(t, f.vm.execs)
	require.Zero(t, f.vm.stops)

	// A recovery that is already claimed keeps its claim while the owner does not match.
	q.WorkerRecoverySince = sql.NullTime{Time: time.Now().UTC(), Valid: true}
	require.NoError(t, f.d.queue.Update(t.Context(), q))
	f.pass(t)
	q = f.entry(t, f.vm2)
	require.True(t, q.WorkerRecoveryClaimed())
	require.Zero(t, f.vm.stops)
}

func TestWorkerWatchdogContactCancelsTheRecovery(t *testing.T) {
	f := newWatchdogFixture(t)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, false)
	contact := f.silent(t, f.vm2, 16*time.Minute, true)
	observed := f.entry(t, f.vm2)

	// A contact between the check and the locked step stops the recovery.
	f.d.queueHandler.RecordWorkerUpdate(f.vm2)
	require.NoError(t, f.d.handleSilentWorker(t.Context(), *observed, contact))

	q := f.entry(t, f.vm2)
	require.Equal(t, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, q.MigrationStatus)
	require.False(t, q.WorkerRecoverySince.Valid)
	require.Empty(t, f.vm.execs)
}

func TestWorkerWatchdogUnconfirmedStopKeepsTheClaim(t *testing.T) {
	f := newWatchdogFixture(t)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_FINAL_IMPORT, migration.IMPORTSTAGE_FINAL, true)
	q := f.entry(t, f.vm2)
	q.ChargedHost, q.ChargedSessions = "original", 3
	require.NoError(t, f.d.queue.Update(t.Context(), q))

	f.vm.execErr = errors.New("agent gone")
	f.vm.stopLeavesRunning = true
	f.silent(t, f.vm2, 16*time.Minute, true)
	f.pass(t)

	// The claim stays, with the phase and the charge; nothing else may act on the entry.
	q = f.entry(t, f.vm2)
	marker := q.WorkerRecoverySince
	require.Equal(t, api.MIGRATIONSTATUS_FINAL_IMPORT, q.MigrationStatus)
	require.True(t, q.WorkerRecoveryClaimed())
	require.Equal(t, "original", q.ChargedHost)
	require.Equal(t, 3, q.ChargedSessions)
	require.Contains(t, q.MigrationStatusMessage, "not confirmed")
	require.Equal(t, 1, f.vm.stops)
	require.Zero(t, f.powerOns)

	_, err := issueTestCommand(t.Context(), f.d.queue, f.vm2)
	require.ErrorIs(t, err, migration.ErrOperationNotPermitted)
	_, err = f.d.queue.ProcessWorkerUpdate(t.Context(), f.vm2, api.WorkerResponse{Command: api.WORKERCOMMAND_FINALIZE_IMPORT, Status: api.WORKERRESPONSE_SUCCESS})
	require.ErrorIs(t, err, migration.ErrOperationNotPermitted)
	_, _, err = f.d.queue.CancelByUUID(t.Context(), f.vm2)
	require.ErrorIs(t, err, migration.ErrOperationNotPermitted)

	// A daemon restart: the claim and the charge survive, and the next pass resumes the stop without a new silence.
	require.NoError(t, f.d.syncActiveBatches(t.Context()))
	f.d.workerWatchdog = nil
	f.d.workerWatchdogOnce = sync.Once{}
	q = f.entry(t, f.vm2)
	require.Equal(t, marker, q.WorkerRecoverySince)
	require.Equal(t, api.MIGRATIONSTATUS_FINAL_IMPORT, q.MigrationStatus)
	require.Equal(t, "original", q.ChargedHost)
	require.Equal(t, 3, q.ChargedSessions)

	f.vm.stopLeavesRunning = false
	f.pass(t)
	q = f.entry(t, f.vm2)
	require.Equal(t, api.MIGRATIONSTATUS_ERROR, q.MigrationStatus)
	require.True(t, q.SourceRestorePending())

	// The source restore starts at once after the stop.
	require.Equal(t, 1, f.powerOns)
}

func (f *watchdogFixture) expiredFinalImport(t *testing.T, running bool) *migration.QueueEntry {
	t.Helper()
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_FINAL_IMPORT, migration.IMPORTSTAGE_FINAL, running)

	// A valid window that ended. The service refuses a window in the past, so the window moves into the past afterwards.
	start := time.Now().UTC().Add(time.Hour)
	_, err := f.d.window.Create(t.Context(), migration.Window{Name: "night", Batch: "b1", Start: start, End: start.Add(time.Hour)})
	require.NoError(t, err)
	_, err = f.d.db.DB.ExecContext(t.Context(), "UPDATE migration_windows SET start = ?, end = ? WHERE name = ?", start.Add(-3*time.Hour), start.Add(-2*time.Hour), "night")
	require.NoError(t, err)
	q := f.entry(t, f.vm2)
	q.MigrationWindowName = sql.NullString{String: "night", Valid: true}
	require.NoError(t, f.d.queue.Update(t.Context(), q))
	window, err := f.d.window.GetByNameAndBatch(t.Context(), "night", "b1")
	require.NoError(t, err)
	require.True(t, window.Ended())
	return q
}

// A worker report during the worker stop does not stop the deadline reset: the stopped worker makes the reset final, so
// it rewinds the entry and restarts the worker. Without the restart the stopped worker would leave the entry stranded.
func TestDeadlineRechecksAfterStop(t *testing.T) {
	f := newWatchdogFixture(t)
	f.expiredFinalImport(t, false)
	d, id, ctx := f.d, f.vm2, t.Context()
	var busy, reportErr error
	f.vm.onStop = func() {
		busy = d.owners.Busy(id)
		_, reportErr = d.queue.ProcessWorkerUpdate(ctx, id, api.WorkerResponse{
			Command: api.WORKERCOMMAND_FINALIZE_IMPORT,
			Status:  api.WORKERRESPONSE_SUCCESS,
		})
	}

	require.NoError(t, d.finalizeCompleteInstances(ctx))
	require.ErrorIs(t, busy, migration.ErrEntryBusy)
	require.NoError(t, reportErr)
	require.Len(t, f.vm.execs, 2)
	require.True(t, stopCommand(f.vm.execs[0]))
	require.Equal(t, []string{"systemctl", "restart", "migration-manager-worker.service"}, f.vm.execs[1])
	q := f.entry(t, id)
	require.Equal(t, api.MIGRATIONSTATUS_IDLE, q.MigrationStatus)
	require.Equal(t, migration.IMPORTSTAGE_FINAL, q.ImportStage)
	require.False(t, q.MigrationWindowName.Valid)
	require.Zero(t, d.owners.Len())
}

func TestDeadlineRestartsAfterRewind(t *testing.T) {
	f := newWatchdogFixture(t)
	f.expiredFinalImport(t, false)
	require.NoError(t, f.d.finalizeCompleteInstances(t.Context()))
	require.Len(t, f.vm.execs, 2)
	require.True(t, stopCommand(f.vm.execs[0]))
	require.Equal(t, []string{"systemctl", "restart", "migration-manager-worker.service"}, f.vm.execs[1])
	q := f.entry(t, f.vm2)
	require.Equal(t, api.MIGRATIONSTATUS_IDLE, q.MigrationStatus)
	require.Equal(t, migration.IMPORTSTAGE_FINAL, q.ImportStage)
	require.False(t, q.MigrationWindowName.Valid)
	require.Zero(t, f.d.owners.Len())
}

func TestDeadlinePreservesFinalCheckError(t *testing.T) {
	f := newWatchdogFixture(t)
	q := f.expiredFinalImport(t, false)
	d, id, ctx := f.d, f.vm2, t.Context()
	f.setEntry(t, id, api.MIGRATIONSTATUS_WORKER_DONE, migration.IMPORTSTAGE_COMPLETE, false)
	_, err := d.batch.UpdateStatusByName(ctx, q.BatchName, api.BATCHSTATUS_STOPPED, "")
	require.NoError(t, err)
	inst, err := d.instance.GetByUUID(ctx, id)
	require.NoError(t, err)
	inst.Properties.Running = true
	source.NewVMSource = func(api.Source) (source.Source, error) {
		return &source.SourceMock{
			TimeoutFunc:    func() time.Duration { return time.Second },
			ConnectFunc:    func(context.Context) error { return nil },
			DisconnectFunc: func(context.Context) error { return nil },
			GetAllVMsFunc: func(context.Context, ...string) (migration.Instances, migration.Networks, migration.Warnings, error) {
				return migration.Instances{*inst}, nil, nil, nil
			},
		}, nil
	}

	require.NoError(t, d.finalizeCompleteInstances(ctx))
	require.Equal(t, api.MIGRATIONSTATUS_ERROR, f.entry(t, id).MigrationStatus)
	require.Zero(t, f.targetConnects)
	require.Zero(t, d.owners.Len())
}

func TestWorkerWatchdogClaimSurvivesTheWindowReset(t *testing.T) {
	f := newWatchdogFixture(t)
	q := f.expiredFinalImport(t, true)

	// A crash at the ERROR write: the stop is confirmed while the claim is in the database, then the write fails.
	_, err := f.d.db.DB.ExecContext(t.Context(), `CREATE TRIGGER block_completion BEFORE UPDATE ON queue
		WHEN NEW.migration_status <> OLD.migration_status
		BEGIN SELECT RAISE(ABORT, 'blocked recovery completion'); END`)
	require.NoError(t, err)
	f.vm.onStop = func() {
		require.True(t, f.entry(t, f.vm2).WorkerRecoveryClaimed())
	}

	contact := f.silent(t, f.vm2, 16*time.Minute, true)
	err = f.d.handleSilentWorker(t.Context(), *f.entry(t, f.vm2), contact)
	require.ErrorContains(t, err, "blocked recovery completion")
	require.Len(t, f.vm.execs, 1)
	require.True(t, stopCommand(f.vm.execs[0]))
	_, err = f.d.db.DB.ExecContext(t.Context(), "DROP TRIGGER block_completion")
	require.NoError(t, err)

	// Before the upgrade the failed ERROR write left a legacy claim.
	legacy := f.entry(t, f.vm2)
	legacy.MigrationStatusMessage = "Stopping the migration worker: no contact from its worker for 16m0s"
	require.NoError(t, f.d.queue.Update(t.Context(), legacy))

	// A daemon restart: the claim stays and blocks the dispatch.
	f.d.workerWatchdog = nil
	f.d.workerWatchdogOnce = sync.Once{}
	require.NoError(t, f.d.syncActiveBatches(t.Context()))
	_, err = issueTestCommand(t.Context(), f.d.queue, f.vm2)
	require.ErrorIs(t, err, migration.ErrOperationNotPermitted)
	targetConnects := f.targetConnects
	before := f.entry(t, f.vm2)
	require.True(t, before.WorkerRecoveryClaimed())
	require.Equal(t, api.MIGRATIONSTATUS_FINAL_IMPORT, before.MigrationStatus)
	require.Equal(t, q.MigrationWindowName, before.MigrationWindowName)

	// The window path leaves the claimed entry alone: no reset, no target call, no source power-on.
	require.NoError(t, f.d.finalizeCompleteInstances(t.Context()))
	require.Equal(t, before, f.entry(t, f.vm2))
	require.Zero(t, f.powerOns)
	require.Equal(t, targetConnects, f.targetConnects)

	// The watchdog finishes the claimed recovery.
	f.pass(t)
	require.Equal(t, api.MIGRATIONSTATUS_ERROR, f.entry(t, f.vm2).MigrationStatus)
	require.Equal(t, "No contact from the migration worker for 16m0s. Check worker startup and network connectivity. Stopped the migration worker; powering on the source VM", f.entry(t, f.vm2).MigrationStatusMessage)
	require.Zero(t, f.d.owners.Len())
}

func TestRestoreIdentity(t *testing.T) {
	f := newWatchdogFixture(t)
	now := time.Now().UTC()
	useClock(t, &now)
	f.sourceOn = true
	q := *f.entry(t, f.vm2)
	q.MigrationStatus = api.MIGRATIONSTATUS_CANCELED
	q.Obligations = migration.RestoreOwed
	observe := func(entry migration.QueueEntry, want restoreState) {
		state, err := f.d.observeRestore(t.Context(), entry, workerStageTimeout)
		require.NoError(t, err)
		require.Equal(t, want, state)
	}

	observe(q, restoreSettling)
	now = now.Add(sourceRestoreSettle)
	other := q
	other.ID++
	observe(other, restoreSettling)
	other = q
	other.SecretToken = uuid.New()
	observe(other, restoreSettling)
	other = q
	other.InstanceUUID = f.vm1
	observe(other, restoreSettling)

	q.MigrationStatus = api.MIGRATIONSTATUS_ERROR
	q.Obligations = 0
	q.WorkerRecoverySince = sql.NullTime{Time: now, Valid: true}
	observe(q, restoreSettling)
	now = now.Add(sourceRestoreSettle)
	q.WorkerRecoverySince.Time = now
	observe(q, restoreSettling)
	now = now.Add(sourceRestoreSettle)
	observe(q, restoreComplete)

	// None of these synthetic episodes is in the queue.
	f.pass(t)
	require.Empty(t, f.d.watchdogState().sourceOnSince)
}

func TestWorkerWatchdogRestoreSettles(t *testing.T) {
	now := time.Now().UTC()
	useClock(t, &now)

	f := newWatchdogFixture(t)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_ERROR, migration.IMPORTSTAGE_COMPLETE, true)
	q := f.entry(t, f.vm2)
	q.WorkerRecoverySince = sql.NullTime{Time: now, Valid: true}
	require.NoError(t, f.d.queue.Update(t.Context(), q))

	// Off: powered on.
	f.pass(t)
	require.Equal(t, 1, f.powerOns)

	// First ON at +1 min; off again at +5 min (a late guest shutdown): powered on again, the time starts again.
	now = now.Add(time.Minute)
	f.pass(t)
	now = now.Add(4 * time.Minute)
	f.sourceOn = false
	f.pass(t)
	require.Equal(t, 2, f.powerOns)
	now = now.Add(time.Minute)
	f.pass(t)

	// 9 minutes after the new first ON: not done.
	now = now.Add(9 * time.Minute)
	f.pass(t)
	require.True(t, f.entry(t, f.vm2).SourceRestorePending())

	// A daemon restart starts the observation again.
	f.d.workerWatchdog = nil
	f.d.workerWatchdogOnce = sync.Once{}
	now = now.Add(2 * time.Minute)
	f.pass(t)
	require.True(t, f.entry(t, f.vm2).SourceRestorePending())

	// 10 minutes of ON after the restart: done.
	now = now.Add(sourceRestoreSettle)
	f.pass(t)
	q = f.entry(t, f.vm2)
	require.False(t, q.WorkerRecoverySince.Valid)
	require.Equal(t, api.MIGRATIONSTATUS_ERROR, q.MigrationStatus)
	require.Contains(t, q.MigrationStatusMessage, "powered on again")
	require.Equal(t, f.sourceConnects, f.sourceDisconnects)
}

func TestWorkerWatchdogProtectsPendingRestore(t *testing.T) {
	f := newWatchdogFixture(t)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_ERROR, migration.IMPORTSTAGE_COMPLETE, true)
	q := f.entry(t, f.vm2)
	q.WorkerRecoverySince = sql.NullTime{Time: time.Now().UTC(), Valid: true}
	require.NoError(t, f.d.queue.Update(t.Context(), q))

	_, _, err := f.d.queue.CancelByUUID(t.Context(), f.vm2)
	require.ErrorIs(t, err, migration.ErrOperationNotPermitted)
	require.ErrorIs(t, f.d.queue.DeleteByUUID(t.Context(), f.vm2), migration.ErrOperationNotPermitted)
	_, err = f.d.queue.UpdatePlacementByUUID(t.Context(), f.vm2, q.Placement)
	require.ErrorIs(t, err, migration.ErrOperationNotPermitted)
	_, err = f.d.queue.UpdateStatusByUUID(t.Context(), f.vm2, api.MIGRATIONSTATUS_IDLE, "", migration.IMPORTSTAGE_BACKGROUND, nil)
	require.ErrorIs(t, err, migration.ErrOperationNotPermitted)

	require.True(t, f.entry(t, f.vm2).SourceRestorePending())
	f.pass(t)
	require.Equal(t, 1, f.powerOns)
	require.True(t, f.entry(t, f.vm2).SourceRestorePending())
}

func TestRejectedUpdateCannotAdoptExecution(t *testing.T) {
	f := newWatchdogFixture(t)
	ctx := t.Context()

	// Without an active command, an identified update is refused and writes nothing.
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_COMPLETE, true)
	before := f.entry(t, f.vm2)
	_, err := f.d.queue.ProcessWorkerUpdate(ctx, f.vm2, api.WorkerResponse{Status: api.WORKERRESPONSE_RUNNING, ExecutionID: "stale"})
	require.ErrorIs(t, err, migration.ErrOperationNotPermitted)
	require.Equal(t, before, f.entry(t, f.vm2))

	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_FINAL_IMPORT, migration.IMPORTSTAGE_FINAL, true)

	// After a daemon start no identifier is known; a refused update does not set one.
	_, err = f.d.queue.ProcessWorkerUpdate(ctx, f.vm2, api.WorkerResponse{Command: api.WORKERCOMMAND_IMPORT_DISKS, Status: api.WORKERRESPONSE_HEARTBEAT, ExecutionID: "obsolete"})
	require.ErrorIs(t, err, migration.ErrOperationNotPermitted)

	_, err = f.d.queue.ProcessWorkerUpdate(ctx, f.vm2, api.WorkerResponse{Command: api.WORKERCOMMAND_FINALIZE_IMPORT, Status: api.WORKERRESPONSE_HEARTBEAT, ExecutionID: "current"})
	require.NoError(t, err)

	// The accepted one is adopted: another identifier is refused now.
	_, err = f.d.queue.ProcessWorkerUpdate(ctx, f.vm2, api.WorkerResponse{Command: api.WORKERCOMMAND_FINALIZE_IMPORT, Status: api.WORKERRESPONSE_HEARTBEAT, ExecutionID: "obsolete"})
	require.ErrorIs(t, err, migration.ErrOperationNotPermitted)

	// A heartbeat needs an identifier, and an unknown status is refused.
	_, err = f.d.queue.ProcessWorkerUpdate(ctx, f.vm2, api.WorkerResponse{Command: api.WORKERCOMMAND_FINALIZE_IMPORT, Status: api.WORKERRESPONSE_HEARTBEAT})
	require.ErrorIs(t, err, migration.ErrOperationNotPermitted)
	_, err = f.d.queue.ProcessWorkerUpdate(ctx, f.vm2, api.WorkerResponse{Command: api.WORKERCOMMAND_FINALIZE_IMPORT, Status: api.WorkerResponseType(99), ExecutionID: "current"})
	require.ErrorIs(t, err, migration.ErrOperationNotPermitted)
}

func TestWorkerReissueExecutionAndHeartbeat(t *testing.T) {
	f := newWatchdogFixture(t)
	ctx, id := t.Context(), f.vm2
	f.setEntry(t, id, api.MIGRATIONSTATUS_FINAL_IMPORT, migration.IMPORTSTAGE_FINAL, true)
	q := f.entry(t, id)
	q.ChargedHost, q.ChargedSessions = "original", 3
	require.NoError(t, f.d.queue.Update(ctx, q))

	// A re-send of the same command is a new execution, with the same admission and charge.
	first, err := issueTestCommand(ctx, f.d.queue, id)
	require.NoError(t, err)
	second, err := issueTestCommand(ctx, f.d.queue, id)
	require.NoError(t, err)
	require.NotEmpty(t, first.ExecutionID)
	require.NotEqual(t, first.ExecutionID, second.ExecutionID)
	require.Equal(t, api.WORKERCOMMAND_FINALIZE_IMPORT, second.Command)

	_, err = f.d.queue.ProcessWorkerUpdate(ctx, id, api.WorkerResponse{Command: first.Command, ExecutionID: first.ExecutionID, Status: api.WORKERRESPONSE_SUCCESS})
	require.ErrorIs(t, err, migration.ErrOperationNotPermitted)

	before := f.entry(t, id)
	require.Equal(t, "original", before.ChargedHost)
	require.Equal(t, 3, before.ChargedSessions)
	require.True(t, before.Placement.Running)

	require.False(t, before.HeartbeatCapable)
	contact := f.d.queueHandler.LastWorkerUpdate(id)
	heartbeat := api.WorkerResponse{Command: second.Command, ExecutionID: first.ExecutionID, Status: api.WORKERRESPONSE_HEARTBEAT}
	_, err = f.d.queue.ProcessWorkerUpdate(ctx, id, heartbeat)
	require.ErrorIs(t, err, migration.ErrOperationNotPermitted)
	require.Equal(t, before, f.entry(t, id))

	heartbeat.ExecutionID = second.ExecutionID
	_, err = f.d.queue.ProcessWorkerUpdate(migration.WithWorkerAttempt(ctx, uuid.New()), id, heartbeat)
	require.True(t, incusAPI.StatusErrorCheck(err, http.StatusUnauthorized))
	require.Equal(t, before, f.entry(t, id))
	require.Equal(t, contact, f.d.queueHandler.LastWorkerUpdate(id))
	require.False(t, f.d.queueHandler.HeartbeatSeen(id))

	_, err = f.d.queue.ProcessWorkerUpdate(ctx, id, heartbeat)
	require.NoError(t, err)
	before.HeartbeatCapable = true
	require.Equal(t, before, f.entry(t, id))

	// Once the capability is recorded, another heartbeat must not write the queue entry.
	_, err = f.d.db.DB.ExecContext(ctx, `CREATE TEMP TRIGGER no_worker_write BEFORE UPDATE ON queue BEGIN SELECT RAISE(ABORT, 'unexpected queue update'); END`)
	require.NoError(t, err)
	_, err = f.d.queue.ProcessWorkerUpdate(ctx, id, heartbeat)
	require.NoError(t, err)
	require.Equal(t, before, f.entry(t, id))
	_, err = f.d.db.DB.ExecContext(ctx, "DROP TRIGGER no_worker_write")
	require.NoError(t, err)
}

func TestWorkerCommandReissueKeepsTheSourcePowerState(t *testing.T) {
	f := newWatchdogFixture(t)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_FINAL_IMPORT, migration.IMPORTSTAGE_FINAL, true)

	// The first final import already powered the source off; the re-send must keep "was running".
	close(f.d.migrationCh)
	f.sourceOn = false
	ids := make([]string, 0, 2)
	for range 2 {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/internal/worker/"+f.vm2.String()+"/:command", nil)
		req.SetPathValue("uuid", f.vm2.String())
		rec := httptest.NewRecorder()
		require.NoError(t, workerCommandPost(f.d, req).Render(rec))
		require.Equal(t, http.StatusOK, rec.Code)

		var resp struct {
			Metadata api.WorkerCommand `json:"metadata"`
		}

		require.NoError(t, json.NewDecoder(rec.Body).Decode(&resp))
		require.Equal(t, api.WORKERCOMMAND_FINALIZE_IMPORT, resp.Metadata.Command)
		require.NotEmpty(t, resp.Metadata.ExecutionID)
		ids = append(ids, resp.Metadata.ExecutionID)
	}

	require.NotEqual(t, ids[0], ids[1])
	require.True(t, f.entry(t, f.vm2).Placement.Running)
}

func TestInstanceDeleteKeepsTheRecoveryClaim(t *testing.T) {
	f := newWatchdogFixture(t)
	f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_FINAL_IMPORT, migration.IMPORTSTAGE_FINAL, true)
	q := f.entry(t, f.vm2)

	// The instance is no longer eligible in its batch: only the active migration and the recovery keep it.
	inst, err := f.d.instance.GetByUUID(t.Context(), f.vm2)
	require.NoError(t, err)
	inst.Overrides.DisableMigration = true
	require.NoError(t, f.d.instance.Update(t.Context(), inst, true))

	require.ErrorIs(t, f.d.instance.DeleteByUUID(t.Context(), f.vm2), migration.ErrOperationNotPermitted)

	q.WorkerRecoverySince = sql.NullTime{Time: time.Now().UTC(), Valid: true}
	require.NoError(t, f.d.queue.Update(t.Context(), q))
	require.ErrorIs(t, f.d.instance.DeleteByUUID(t.Context(), f.vm2), migration.ErrOperationNotPermitted)
	require.True(t, f.entry(t, f.vm2).WorkerRecoveryClaimed())

	q.MigrationStatus = api.MIGRATIONSTATUS_ERROR
	require.NoError(t, f.d.queue.Update(t.Context(), q))
	require.ErrorIs(t, f.d.instance.DeleteByUUID(t.Context(), f.vm2), migration.ErrOperationNotPermitted)
	require.True(t, f.entry(t, f.vm2).SourceRestorePending())
}

func TestWatchdogDecisionMatrix(t *testing.T) {
	for _, step := range []string{"silence", "stage2", "failed restart", "progress", "failed stall", "revoke", "target"} {
		t.Run(step, func(t *testing.T) {
			f := newWatchdogFixture(t)
			d, id := f.d, f.vm2
			c := newStallClock(t)
			c.now = time.Now().UTC()
			f.setEntry(t, id, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, false)
			w := newS5Worker(t, d, id, workerUpdateCmd)
			g := newS5Gate()
			f.pause = g.at("inspect")
			failed := step == "failed restart" || step == "failed stall"
			if failed {
				f.vm.execErr = errors.New("restart failed")
				f.pause = g.at("disconnect")
			}

			stall := step == "progress" || step == "failed stall"
			if stall {
				c.now = c.now.Add(-31 * time.Minute)
				f.heartbeat(t, c, id, w.cmd.ExecutionID, api.WorkerStageCopy, 1)
				c.now = c.now.Add(31 * time.Minute)
				f.heartbeat(t, c, id, w.cmd.ExecutionID, api.WorkerStageCopy, 1)
			} else {
				age := workerRestartSilence + time.Minute
				if step == "stage2" {
					age = workerRecoverySilence + time.Minute
				}

				f.silent(t, id, age, true)
			}

			finish := g.run(t, func() error { return d.checkSilentWorkers(t.Context()) })
			g.wait(t)
			switch step {
			case "revoke":
				d.queue.RevokeWorkerExecution(id)
			case "target":
				// The inspected target is no longer the entry's target.
				q := f.entry(t, id)
				q.Placement.TargetProject = "moved"
				_, err := d.queue.UpdatePlacementByUUID(t.Context(), id, q.Placement)
				require.NoError(t, err)
			default:
				w.accepted(t, api.WORKERRESPONSE_HEARTBEAT)
			}

			finish()
			q := f.entry(t, id)
			require.Equal(t, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, q.MigrationStatus)
			require.False(t, q.WorkerRecoverySince.Valid)
			attempts := 0
			if failed {
				attempts = 1
			}

			require.Equal(t, attempts, restarts(f))
			require.False(t, slices.ContainsFunc(f.vm.execs, stopCommand))
			require.Zero(t, f.vm.stops)
			registry, ok := d.queue.(workerProgressRegistry)
			require.True(t, ok)
			want := 0
			if step == "failed stall" {
				want = 1
			}

			require.Equal(t, want, registry.StallRestarts(id, migration.VisitOf(*q)))
		})
	}

	t.Run("replacement", func(t *testing.T) {
		f := newWatchdogFixture(t)
		c := newStallClock(t)
		f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, false)
		w := newS5Worker(t, f.d, f.vm2, workerUpdateCmd)
		f.heartbeat(t, c, f.vm2, w.cmd.ExecutionID, api.WorkerStageCopy, 1)
		c.now = c.now.Add(31 * time.Minute)
		f.heartbeat(t, c, f.vm2, w.cmd.ExecutionID, api.WorkerStageCopy, 1)
		q := *f.entry(t, f.vm2)
		old, limit, ok := f.d.stallCandidate(q)
		require.True(t, ok)
		require.True(t, stalled(old, limit))
		next := w.poll(t)
		require.NotEqual(t, w.cmd.ExecutionID, next.ExecutionID)
		f.heartbeat(t, c, f.vm2, next.ExecutionID, api.WorkerStageCopy, 1)
		c.now = c.now.Add(31 * time.Minute)
		f.heartbeat(t, c, f.vm2, next.ExecutionID, api.WorkerStageCopy, 1)
		require.NoError(t, f.d.handleStalledWorker(t.Context(), q, old))
		require.Zero(t, f.targetConnects)
	})

	t.Run("exhaustion survives contact", func(t *testing.T) {
		f := newWatchdogFixture(t)
		d, id := f.d, f.vm2
		now := time.Now().UTC()
		useClock(t, &now)
		f.setEntry(t, id, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, false)
		w := newS5Worker(t, d, id, workerUpdateCmd)
		for range 5 {
			w.cmd = w.poll(t)
		}

		f.refuseImport(t, id, 6)
		g := newS5Gate()
		f.pause = g.at("inspect")
		finish := g.run(t, func() error { return d.checkSilentWorkers(t.Context()) })
		g.wait(t)
		w.accepted(t, api.WORKERRESPONSE_HEARTBEAT)
		finish()
		q := f.entry(t, id)
		require.Equal(t, api.MIGRATIONSTATUS_ERROR, q.MigrationStatus)
		require.Equal(t, fmt.Sprintf(dispatchClaimFormat, 6)+" Stopped the migration worker", q.MigrationStatusMessage)
		require.Len(t, f.vm.execs, 1)
		require.True(t, stopCommand(f.vm.execs[0]))
	})

	t.Run("claim failure and unconfirmed stop", func(t *testing.T) {
		f := newWatchdogFixture(t)
		d, id := f.d, f.vm2
		now := time.Now().UTC()
		useClock(t, &now)
		f.setEntry(t, id, api.MIGRATIONSTATUS_FINAL_IMPORT, migration.IMPORTSTAGE_FINAL, true)
		q := f.entry(t, id)
		q.ChargedHost, q.ChargedSessions = "host", 3
		q.FinalPowerCheckPending = true
		require.NoError(t, d.queue.Update(t.Context(), q))
		f.silent(t, id, workerRecoverySilence+time.Minute, true)
		_, err := d.db.DB.ExecContext(t.Context(), "CREATE TRIGGER no_claim BEFORE UPDATE ON queue BEGIN SELECT RAISE(ABORT, 'claim'); END")
		require.NoError(t, err)
		f.pass(t)
		require.Empty(t, f.vm.execs)
		require.Zero(t, f.vm.stops)
		require.Zero(t, d.owners.Len())
		require.False(t, f.entry(t, id).WorkerRecoverySince.Valid)
		_, err = d.db.DB.ExecContext(t.Context(), "DROP TRIGGER no_claim")
		require.NoError(t, err)
		f.vm.execErr = errors.New("agent unavailable")
		f.vm.stopLeavesRunning = true
		f.pass(t)
		q = f.entry(t, id)
		require.True(t, q.WorkerRecoveryClaimed())
		require.True(t, q.FinalPowerCheckPending)
		require.Equal(t, api.MIGRATIONSTATUS_FINAL_IMPORT, q.MigrationStatus)
		require.Equal(t, "host", q.ChargedHost)
		require.Equal(t, 3, q.ChargedSessions)
		require.Equal(t, 1, f.vm.stops)
		f.vm.stopLeavesRunning = false
		f.pass(t)
		q = f.entry(t, id)
		require.Equal(t, api.MIGRATIONSTATUS_ERROR, q.MigrationStatus)
		require.False(t, q.FinalPowerCheckPending)
		require.True(t, q.FinalRestoreSuppressed)
		require.False(t, q.WorkerRecoverySince.Valid)
		require.Zero(t, f.sourceConnects)

		// Isolate revocation from the phase and claim refusals.
		f.setEntry(t, id, api.MIGRATIONSTATUS_FINAL_IMPORT, migration.IMPORTSTAGE_FINAL, false)
		require.ErrorIs(t, legacyUpdate(t, f, id), migration.ErrOperationNotPermitted)
	})
}
