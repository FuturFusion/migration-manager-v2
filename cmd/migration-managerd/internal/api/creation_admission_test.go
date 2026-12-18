package api

import (
	"context"
	"crypto/x509"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/migration/endpoint/mock"
	"github.com/FuturFusion/migration-manager/internal/migration/repo/sqlite"
	"github.com/FuturFusion/migration-manager/internal/properties"
	"github.com/FuturFusion/migration-manager/internal/queue"
	"github.com/FuturFusion/migration-manager/internal/target"
	"github.com/FuturFusion/migration-manager/internal/testing/boom"
	"github.com/FuturFusion/migration-manager/internal/transaction"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// admissionFixture is a daemon with the target "tgt" and sources, running batches and WAITING VMs that a test adds.
type admissionFixture struct {
	d *Daemon
}

// Source properties of the admission tests.
const (
	admissionDefaultSource = `{"endpoint": "bar", "username":"u", "password":"p"}`
	admissionNoLimitSource = `{"endpoint": "bar", "username":"u", "password":"p", "host_session_limit": -1, "host_nfc_memory_limit_mib": -1}`
	admissionOneImport     = `{"endpoint": "bar", "username":"u", "password":"p", "host_session_limit": -1, "host_nfc_memory_limit_mib": -1, "import_limit": 1}`
)

func newAdmissionFixture(t *testing.T, targetProperties string) *admissionFixture {
	t.Helper()

	require.NoError(t, properties.InitDefinitions())
	f := &admissionFixture{d: daemonSetup(t)}
	props := `{"endpoint": "bar", "connection_timeout": "10m", "connectivity_status": "OK"` + targetProperties + `}`
	_, err := f.d.target.Create(t.Context(), migration.Target{Name: "tgt", TargetType: api.TARGETTYPE_INCUS, Properties: json.RawMessage(props)})
	require.NoError(t, err)

	// The endpoint "bar" of the target cannot be reached: its pools have ample space unless a test says otherwise (#420),
	// and so has its memory (#228).
	f.poolSpace(t, 1<<50)
	f.memoryRead(t, func(name string) target.TargetCapacity {
		return target.TargetCapacity{Snapshot: migration.TargetCapacitySnapshot{Target: name, Status: migration.CapacityRead, Members: []migration.MemberCapacity{{Name: "none", TotalBytes: 1 << 50, ObservedAt: time.Now()}}}}
	})

	return f
}

// memoryRead replaces the memory read of the targets for the test (#228).
func (f *admissionFixture) memoryRead(t *testing.T, read func(name string) target.TargetCapacity) {
	t.Helper()

	orig := readTargetCapacity
	t.Cleanup(func() { readTargetCapacity = orig })
	readTargetCapacity = func(ctx context.Context, tgt migration.Target) (target.TargetCapacity, error) {
		return read(tgt.Name), nil
	}
}

// poolSpace makes every pool of every target an empty shared pool of total bytes (#420).
func (f *admissionFixture) poolSpace(t *testing.T, total int64) {
	t.Helper()

	f.poolRead(t, func(tgtName string, pool string) migration.PoolSpace {
		return migration.PoolSpace{Target: tgtName, Pool: pool, Driver: "lvmcluster", Shared: true, Status: migration.CapacityRead, Members: []migration.PoolMemberSpace{{Total: total}}}
	})
}

// poolRead replaces the pool read of the storage gate for the test (#420).
func (f *admissionFixture) poolRead(t *testing.T, read func(tgtName string, pool string) migration.PoolSpace) {
	t.Helper()

	orig := readPoolSpaces
	t.Cleanup(func() { readPoolSpaces = orig })
	readPoolSpaces = func(ctx context.Context, tgt migration.Target, pools []string) ([]migration.PoolSpace, error) {
		spaces := make([]migration.PoolSpace, 0, len(pools))
		for _, pool := range pools {
			spaces = append(spaces, read(tgt.Name, pool))
		}

		return spaces, nil
	}
}

func (f *admissionFixture) source(t *testing.T, name string, sourceProperties string) {
	t.Helper()

	endpoint := func(api.Source) (migration.SourceEndpoint, error) {
		return &mock.SourceEndpointMock{
			ConnectFunc: func(ctx context.Context) error { return nil },
			DoBasicConnectivityCheckFunc: func() (api.ExternalConnectivityStatus, *x509.Certificate) {
				return api.EXTERNALCONNECTIVITYSTATUS_OK, nil
			},
		}, nil
	}

	_, err := f.d.source.Create(t.Context(), migration.Source{Name: name, SourceType: api.SOURCETYPE_VMWARE, Properties: json.RawMessage(sourceProperties), EndpointFunc: endpoint})
	require.NoError(t, err)
}

// batch adds a running batch. A non-zero start gives it one migration window that starts then.
func (f *admissionFixture) batch(t *testing.T, name string, windowStart time.Time) {
	t.Helper()

	var windows migration.Windows
	if !windowStart.IsZero() {
		windows = migration.Windows{{Name: name + "-window", Start: windowStart, End: windowStart.Add(24 * time.Hour)}}
	}

	f.windowBatch(t, name, nil, windows, 0)
}

func (f *admissionFixture) windowBatch(t *testing.T, name string, rules []api.BatchConstraint, windows migration.Windows, syncLimit int) {
	t.Helper()

	batch := migration.Batch{
		Name:              name,
		Defaults:          api.BatchDefaults{Placement: api.BatchPlacement{Target: "default", TargetProject: "default", StoragePool: "default"}},
		Status:            api.BATCHSTATUS_DEFINED,
		IncludeExpression: "true",
		Config: api.BatchConfig{
			BackgroundSyncInterval:   api.AsDuration(10 * time.Minute),
			FinalBackgroundSyncLimit: api.AsDuration(10 * time.Minute),
		},
	}

	batch.Constraints = rules
	batch.Defaults.SyncLimit = syncLimit

	_, err := f.d.batch.Create(t.Context(), batch)
	require.NoError(t, err)
	_, err = f.d.batch.UpdateStatusByName(t.Context(), name, api.BATCHSTATUS_RUNNING, "")
	require.NoError(t, err)
	for _, w := range windows {
		w.Batch = name
		_, err = f.d.window.Create(t.Context(), w)
		require.NoError(t, err)
	}
}

// vm adds a one-disk VM of the source with a WAITING queue entry in the batch. Queue IDs follow the order of the calls.
func (f *admissionFixture) vm(t *testing.T, name string, source string, batch string, background bool) uuid.UUID {
	t.Helper()
	return f.vmAt(t, name, source, batch, background, uuid.New(), time.Now().UTC())
}

func (f *admissionFixture) vmAt(t *testing.T, name string, source string, batch string, background bool, id uuid.UUID, now time.Time) uuid.UUID {
	t.Helper()

	inst := migration.Instance{
		UUID:                 id,
		Source:               source,
		SourceType:           api.SOURCETYPE_VMWARE,
		LastUpdateFromSource: now,
		Properties: api.InstanceProperties{
			InstancePropertiesConfigurable: api.InstancePropertiesConfigurable{Name: name},
			Location:                       "/dc/vm/" + name,
			SourceSpecificID:               "VirtualMachine:" + name,
			Running:                        true,
			BackgroundImport:               background,
			Disks:                          []api.InstancePropertiesDisk{{Name: name + "_disk", Capacity: 1024 * 1024 * 1024, Supported: true, BackgroundImportVerified: true}},
		},
	}

	_, err := f.d.instance.Create(t.Context(), inst)
	require.NoError(t, err)
	_, err = f.d.queue.CreateEntry(t.Context(), migration.QueueEntry{
		InstanceUUID:           inst.UUID,
		BatchName:              batch,
		MigrationStatus:        api.MIGRATIONSTATUS_WAITING,
		MigrationStatusMessage: "queued",
		SecretToken:            uuid.New(),
		ImportStage:            migration.IMPORTSTAGE_BACKGROUND,
		Placement:              api.Placement{TargetName: "tgt", TargetProject: "default", StoragePools: map[string]string{"root": "default"}, Networks: map[string]api.NetworkPlacement{}},
	})
	require.NoError(t, err)

	// The host reader gives a waiting VM a recently read ESXi host: a worker of a host-limited source is created only
	// then. Each VM has a host of its own.
	require.NoError(t, f.d.queue.UpdateSourceHosts(t.Context(), map[uuid.UUID]string{inst.UUID: "host-" + name}, now))

	return inst.UUID
}

// admit runs the admission of one pass and returns the migration state that it leaves.
func (f *admissionFixture) admit(t *testing.T) (queue.BatchMigrationState, error) {
	t.Helper()

	state, err := f.d.queueHandler.GetMigrationState(t.Context(), api.BATCHSTATUS_RUNNING, api.MIGRATIONSTATUS_WAITING)
	require.NoError(t, err)

	return state, f.admitState(t, state)
}

// admitState runs the admission for state. The admitted entries are owned by their creation until it ends; the tests
// run no creation, so the owners are released at once.
func (f *admissionFixture) admitState(t *testing.T, state queue.BatchMigrationState) error {
	t.Helper()

	creators, err := f.d.admitCreations(t.Context(), state)

	// A rolled back admission owns nothing. A successful one leaves only the admitted entries in state, and each of them
	// is owned by its creation.
	if err != nil {
		require.Empty(t, creators)
	} else {
		admitted := 0
		for _, s := range state {
			for id := range s.Instances {
				admitted++
				require.Contains(t, creators, id)
				require.ErrorIs(t, f.d.owners.Busy(id), migration.ErrEntryBusy)
			}
		}

		require.Len(t, creators, admitted)
	}

	for _, owner := range creators {
		f.d.owners.Release(owner)
	}

	return err
}

func (f *admissionFixture) entry(t *testing.T, id uuid.UUID) *migration.QueueEntry {
	t.Helper()

	q, err := f.d.queue.GetByInstanceUUID(t.Context(), id)
	require.NoError(t, err)

	return q
}

func (f *admissionFixture) requireStatus(t *testing.T, want api.MigrationStatusType, ids ...uuid.UUID) {
	t.Helper()

	for i, id := range ids {
		require.Equal(t, want, f.entry(t, id).MigrationStatus, "entry %d", i)
	}
}

// finish models the end of a creation: the slot is free, and the entry leaves the queue of waiting work.
func (f *admissionFixture) finish(t *testing.T, id uuid.UUID) {
	t.Helper()

	f.d.target.RemoveCreation("tgt")
	_, err := f.d.queue.UpdateStatusByUUID(t.Context(), id, api.MIGRATIONSTATUS_FINISHED, "done", migration.IMPORTSTAGE_COMPLETE, nil)
	require.NoError(t, err)
}

// failCreation runs the creation of an admitted entry against a target that can not be constructed.
func (f *admissionFixture) failCreation(t *testing.T, state queue.BatchMigrationState, batch string, id uuid.UUID) {
	t.Helper()

	orig := target.NewTarget
	defer func() { target.NewTarget = orig }()
	target.NewTarget = func(api.Target) (target.Target, error) { return nil, errors.New("no target") }

	s := state[batch]
	require.Contains(t, s.QueueEntries, id)
	err := f.d.createTargetVM(t.Context(), s.Batch, s.Instances[id], s.Targets[id], s.Sources[id], s.QueueEntries[id], nil, s.Windows, true, "worker")
	require.ErrorContains(t, err, "no target")
}

const (
	admissionConstraintWait = "Waiting to create the migration worker: a batch constraint has reached its maximum number of concurrent instances"
	admissionWindowWait     = "Waiting to create the migration worker: no migration window is available"
)

func admissionRules(n int) []api.BatchConstraint {
	return []api.BatchConstraint{{Name: "all", IncludeExpression: "true", MaxConcurrentInstances: n}}
}

func admissionSlot(name string, start time.Time, capacity int) migration.Window {
	return migration.Window{Name: name, Start: start, End: start.Add(8 * time.Minute), Config: api.MigrationWindowConfig{Capacity: capacity}}
}

func (f *admissionFixture) status(t *testing.T, id uuid.UUID, status api.MigrationStatusType, stage migration.ImportStage, window *string) {
	t.Helper()

	_, err := f.d.queue.UpdateStatusByUUID(t.Context(), id, status, "queued", stage, window)
	require.NoError(t, err)
}

func (f *admissionFixture) pass(t *testing.T, created ...uuid.UUID) {
	t.Helper()

	state, err := f.admit(t)
	require.NoError(t, err)
	var ids []uuid.UUID
	for _, s := range state {
		for id := range s.Instances {
			ids = append(ids, id)
		}
	}

	require.ElementsMatch(t, created, ids)
	f.requireStatus(t, api.MIGRATIONSTATUS_CREATING, created...)
}

func TestAdmitCreations_ConstraintWithoutWindows(t *testing.T) {
	f := newAdmissionFixture(t, "")
	f.source(t, "src", admissionDefaultSource)
	f.windowBatch(t, "x", admissionRules(1), nil, 0)
	a := f.vm(t, "a", "src", "x", false)
	b := f.vm(t, "b", "src", "x", false)
	f.status(t, a, api.MIGRATIONSTATUS_WORKER_DONE, migration.IMPORTSTAGE_COMPLETE, nil)
	q := &recoveryQueue{QueueService: f.d.queue}
	f.d.queue = q
	for range 2 {
		f.pass(t)
		require.Equal(t, 1, q.writes)
		require.Equal(t, admissionConstraintWait, f.entry(t, b).MigrationStatusMessage)
		require.Zero(t, f.d.target.GetCachedCreations("tgt"))
		require.Zero(t, f.d.owners.Len())
	}

	f.status(t, a, api.MIGRATIONSTATUS_FINISHED, migration.IMPORTSTAGE_COMPLETE, nil)
	f.pass(t, b)
}

func TestAdmitCreations_ProjectionAcrossPasses(t *testing.T) {
	for _, constraint := range []bool{true, false} {
		t.Run(fmt.Sprint(constraint), func(t *testing.T) {
			f := newAdmissionFixture(t, "")
			f.source(t, "src", admissionDefaultSource)
			wait := admissionConstraintWait
			if constraint {
				f.windowBatch(t, "x", admissionRules(1), nil, 0)
			} else {
				f.windowBatch(t, "x", nil, migration.Windows{admissionSlot("w", time.Now().Add(-time.Minute), 1)}, 0)
				wait = admissionWindowWait
			}

			a := f.vm(t, "a", "src", "x", false)
			b := f.vm(t, "b", "src", "x", false)
			f.pass(t, a)
			require.Equal(t, wait, f.entry(t, b).MigrationStatusMessage)
			f.pass(t)
			for _, stage := range []migration.ImportStage{migration.IMPORTSTAGE_BACKGROUND, migration.IMPORTSTAGE_FINAL, migration.IMPORTSTAGE_COMPLETE} {
				f.status(t, a, api.MIGRATIONSTATUS_IDLE, stage, nil)
				f.pass(t)
				require.Equal(t, wait, f.entry(t, b).MigrationStatusMessage)
				require.Nil(t, f.entry(t, a).GetWindowName())
				require.Nil(t, f.entry(t, b).GetWindowName())
			}

			f.finish(t, a)
			f.pass(t, b)
			require.Nil(t, f.entry(t, b).GetWindowName())
		})
	}

	t.Run("interrupted far creation frees the import place", func(t *testing.T) {
		f := newAdmissionFixture(t, "")
		f.source(t, "src", admissionOneImport)
		f.batch(t, "x", time.Now().Add(time.Hour))
		a := f.vm(t, "a", "src", "x", false)
		b := f.vm(t, "b", "src", "x", true)
		f.status(t, a, api.MIGRATIONSTATUS_CREATING, migration.IMPORTSTAGE_FINAL, nil)
		f.pass(t, b)
	})
}

func TestAdmitCreations_AlternativeOrder(t *testing.T) {
	for _, name := range []string{"near", "near again", "far", "none", "failed", "failed full"} {
		t.Run(name, func(t *testing.T) {
			limit := 2
			if name == "failed" || name == "near again" {
				limit = 3
			}

			f := newAdmissionFixture(t, fmt.Sprintf(`, "create_limit":%d`, limit))
			f.source(t, "src", admissionDefaultSource)
			now := time.Now().UTC()
			start := now.Add(-time.Minute)
			next := now.Add(15 * time.Minute)
			switch name {
			case "near again":
				start = now.Add(time.Minute)
			case "far":
				next = now.Add(time.Hour)
			}

			windows := migration.Windows{admissionSlot("open", start, 1)}
			if name != "none" && name != "failed full" {
				windows = append(windows, admissionSlot("next", next, 1))
			}

			f.windowBatch(t, "x", nil, windows, 0)
			f.batch(t, "y", time.Time{})
			a := f.vm(t, "a", "src", "x", false)
			b := f.vm(t, "b", "src", "x", false)
			c := f.vm(t, "c", "src", "y", false)
			wait := "queued"
			switch name {
			case "failed", "failed full":
				z := f.vm(t, "z", "src", "x", false)
				f.d.creationFailures = map[uuid.UUID]time.Time{b: now, z: now.Add(-time.Hour)}
				if name == "failed" {
					f.pass(t, a, c, z)
					require.Equal(t, admissionWindowWait, f.entry(t, b).MigrationStatusMessage)
					return
				}

				f.pass(t, a, c)
				require.Equal(t, admissionWindowWait, f.entry(t, z).MigrationStatusMessage)
				require.Equal(t, admissionWindowWait, f.entry(t, b).MigrationStatusMessage)
				return
			case "near again":
				z := f.vm(t, "z", "src", "x", false)
				f.pass(t, a, b, c)
				require.Equal(t, admissionWindowWait, f.entry(t, z).MigrationStatusMessage)
				return
			case "far":
				wait = migration.CreationWaitMessage("the migration window starts at " + next.Format(time.RFC3339))
			case "none":
				wait = admissionWindowWait
			}

			f.pass(t, a, c)
			require.Equal(t, 2, f.d.target.GetCachedCreations("tgt"))
			require.Equal(t, wait, f.entry(t, b).MigrationStatusMessage)
			require.Nil(t, f.entry(t, a).GetWindowName())
		})
	}
}

func (f *admissionFixture) secondDisk(t *testing.T, id uuid.UUID, capacity int64) {
	t.Helper()
	inst, err := f.d.instance.GetByUUID(t.Context(), id)
	require.NoError(t, err)
	inst.Properties.Disks = append(inst.Properties.Disks, api.InstancePropertiesDisk{
		Name: "extra", Supported: true, BackgroundImportVerified: true, Capacity: capacity,
	})

	require.NoError(t, f.d.instance.Update(t.Context(), inst, true))
}

func TestAdmitCreations_Rank(t *testing.T) {
	for _, ranked := range []bool{true, false} {
		t.Run(fmt.Sprint(ranked), func(t *testing.T) {
			f := newAdmissionFixture(t, `, "create_limit":1`)
			f.d.queue.SetRankedDispatch(ranked)
			f.source(t, "src", admissionDefaultSource)
			f.source(t, "free", admissionNoLimitSource)
			now := time.Now().UTC()
			f.batch(t, "x", time.Time{})
			f.batch(t, "far", now.Add(time.Hour))
			f.batch(t, "open", now.Add(-time.Hour))
			f.batch(t, "near", now.Add(time.Minute))
			small := f.vm(t, "small", "src", "x", true)
			big := f.vm(t, "big", "src", "x", true)
			f.secondDisk(t, big, 5<<40)
			cold := f.vm(t, "cold", "free", "far", false)
			open := f.vm(t, "open", "src", "open", false)
			near := f.vm(t, "near", "src", "near", false)
			retry := f.vm(t, "retry", "src", "open", false)
			old := f.vm(t, "old", "src", "x", true)
			f.d.creationFailures = map[uuid.UUID]time.Time{retry: now, old: now.Add(-time.Hour)}
			order := []uuid.UUID{small, big, cold, open, near, old, retry}
			if ranked {
				order = []uuid.UUID{open, cold, big, small, near, old, retry}
			}

			for _, id := range order {
				f.pass(t, id)
				f.finish(t, id)
			}
		})
	}

	t.Run("new deadline in the same group", func(t *testing.T) {
		f := newAdmissionFixture(t, `, "create_limit":2`)
		f.source(t, "src", admissionDefaultSource)
		now := time.Now().UTC()
		f.windowBatch(t, "x", nil, migration.Windows{
			admissionSlot("first", now.Add(time.Minute), 1),
			admissionSlot("last", now.Add(20*time.Minute), 1),
		}, 0)
		f.windowBatch(t, "y", nil, migration.Windows{admissionSlot("middle", now.Add(10*time.Minute), 1)}, 0)
		a := f.vm(t, "a", "src", "x", false)
		b := f.vm(t, "b", "src", "x", false)
		c := f.vm(t, "c", "src", "y", false)
		f.pass(t, a, c)
		f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, b)
	})
}

func (f *admissionFixture) pollCopy(t *testing.T, id uuid.UUID, want api.WorkerCommandType) migration.WorkerCommand {
	t.Helper()
	ctx := t.Context()
	p, err := f.d.queue.BeginWorkerPoll(ctx, id)
	require.NoError(t, err)
	defer p.Abort()

	cmd := p.Command()
	require.Equal(t, want, cmd.Command, "%s", f.entry(t, id).MigrationStatusMessage)
	if p.PowerCheckPending() {
		require.NoError(t, p.MergePower(ctx, true))
	}

	require.NoError(t, p.Complete(ctx))
	return cmd
}

func (f *admissionFixture) finishCopy(t *testing.T, id uuid.UUID, cmd migration.WorkerCommand) {
	t.Helper()
	_, err := f.d.queue.ProcessWorkerUpdate(t.Context(), id, api.WorkerResponse{
		Command: cmd.Command, ExecutionID: cmd.ExecutionID, Status: api.WORKERRESPONSE_SUCCESS,
	})
	require.NoError(t, err)
}

func TestAdmitCreations_StaggeredRepeats(t *testing.T) {
	f := newAdmissionFixture(t, "")
	f.source(t, "src", `{"endpoint":"bar","username":"u","password":"p","host_session_limit":2}`)
	f.batch(t, "x", time.Time{})
	a := f.vm(t, "a", "src", "x", true)
	b := f.vm(t, "b", "src", "x", true)
	head := f.vm(t, "head", "src", "x", true)
	f.secondDisk(t, head, 1<<40)
	require.NoError(t, f.d.queue.UpdateSourceHosts(t.Context(), map[uuid.UUID]string{a: "h", b: "h", head: "h"}, time.Now().UTC()))
	for _, id := range []uuid.UUID{a, b} {
		f.status(t, id, api.MIGRATIONSTATUS_CREATING, migration.IMPORTSTAGE_BACKGROUND, nil)
		f.status(t, id, api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_BACKGROUND, nil)
	}

	first := f.pollCopy(t, a, api.WORKERCOMMAND_IMPORT_DISKS)
	second := f.pollCopy(t, b, api.WORKERCOMMAND_IMPORT_DISKS)
	f.pass(t)
	f.finishCopy(t, a, first)

	// No cursor was published. The final guard keeps offering a repeat until it starts.
	for range 3 {
		f.pass(t)
		f.pollCopy(t, a, api.WORKERCOMMAND_IDLE)
		require.Contains(t, f.entry(t, a).MigrationStatusMessage, `reserved for VM "head"`)
		require.Zero(t, f.d.target.GetCachedCreations("tgt"))
	}

	f.finishCopy(t, b, second)
	f.pass(t, head)
	f.pollCopy(t, b, api.WORKERCOMMAND_IDLE)
	f.d.target.RemoveCreation("tgt")
	f.status(t, head, api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_BACKGROUND, nil)
	cmd := f.pollCopy(t, head, api.WORKERCOMMAND_IMPORT_DISKS)
	f.finishCopy(t, head, cmd)
	f.pollCopy(t, a, api.WORKERCOMMAND_IMPORT_DISKS)
	f.pollCopy(t, b, api.WORKERCOMMAND_IMPORT_DISKS)
}

func TestAdmitCreations_IdleHoldAges(t *testing.T) {
	f := newAdmissionFixture(t, "")
	f.source(t, "src", `{"endpoint":"bar","username":"u","password":"p","host_session_limit":2,"host_nfc_memory_limit_mib":-1}`)
	f.batch(t, "x", time.Time{})
	f.batch(t, "later", time.Now().UTC().Add(20*time.Minute))
	head := f.vm(t, "head", "src", "x", true)
	r := f.vm(t, "r", "src", "x", true)
	f.secondDisk(t, r, 1<<30)
	final := f.vm(t, "final", "src", "later", false)
	require.NoError(t, f.d.queue.UpdateSourceHosts(t.Context(),
		map[uuid.UUID]string{head: "h", r: "h", final: "h"}, time.Now().UTC()))
	f.warm(t, r, "r_disk", "INVALID", "", false)
	f.status(t, final, api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_BACKGROUND, nil)

	f.pass(t)
	require.Len(t, f.d.queue.CreationHoldSnapshot().Holds, 1)
	f.pollCopy(t, r, api.WORKERCOMMAND_IDLE)
	f.pass(t)
	f.pass(t)
	require.Empty(t, f.d.queue.CreationHoldSnapshot().Holds)
	f.pollCopy(t, r, api.WORKERCOMMAND_IMPORT_DISKS)
}

func TestAdmitCreations_UnpredictedResyncHoldAges(t *testing.T) {
	f := newAdmissionFixture(t, "")
	f.source(t, "src", `{"endpoint":"bar","username":"u","password":"p","host_session_limit":1,"host_nfc_memory_limit_mib":-1}`)
	f.batch(t, "x", time.Time{})
	f.batch(t, "later", time.Now().UTC().Add(20*time.Minute))
	head := f.vm(t, "head", "src", "x", true)
	r := f.vm(t, "r", "src", "later", true)
	final := f.vm(t, "final", "src", "later", false)
	require.NoError(t, f.d.queue.UpdateSourceHosts(t.Context(),
		map[uuid.UUID]string{head: "h", r: "h", final: "h"}, time.Now().UTC()))
	f.warm(t, r, "r_disk", "INVALID", "", false)
	q := f.entry(t, r)
	q.LastBackgroundSync = time.Now().UTC().Add(-time.Hour)
	require.NoError(t, f.d.queue.Update(t.Context(), q))
	f.status(t, final, api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_BACKGROUND, nil)

	f.pass(t)
	require.Len(t, f.d.queue.CreationHoldSnapshot().Holds, 1)
	f.pollCopy(t, r, api.WORKERCOMMAND_IDLE)
	f.pass(t)
	f.pass(t)
	require.Empty(t, f.d.queue.CreationHoldSnapshot().Holds)
	f.pollCopy(t, r, api.WORKERCOMMAND_IMPORT_DISKS)
}

// TestAdmitCreations_HoldNeedsHostContention checks that a better-ranked VM that the forecast refuses for another reason
// (here the background places of its batch) does not take the hold of its host: the hold goes to the first VM that only
// the host keeps waiting (#248).
func TestAdmitCreations_HoldNeedsHostContention(t *testing.T) {
	f, _, head := blockedCreation(t)
	f.windowBatch(t, "y", nil, nil, 1)
	busy := f.vm(t, "busy", "src", "y", true)
	big := f.vm(t, "big", "src", "y", true)
	f.secondDisk(t, big, 1<<40)
	require.NoError(t, f.d.queue.UpdateSourceHosts(t.Context(), map[uuid.UUID]string{busy: "o", big: "h"}, time.Now().UTC()))
	f.status(t, busy, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, nil)

	f.pass(t)
	require.Contains(t, f.entry(t, big).MigrationStatusMessage, `batch "y" has no free background import place`)
	holds := f.d.queue.CreationHoldSnapshot().Holds
	require.Len(t, holds, 1)
	require.Equal(t, head, holds[0].Entry)
	require.Equal(t, 1, holds[0].Need[migration.HostSessionsBucket("src", "h")])
}

// TestAdmitCreations_NoHoldUnderRecovery checks that a VM whose worker is under a recovery claim does not refresh its
// creation hold (#248). The entry refuses every status write during the claim, so only a pass that finds its wait message
// already stored reaches the hold.
func TestAdmitCreations_NoHoldUnderRecovery(t *testing.T) {
	f, _, head := blockedCreation(t)
	f.pass(t)
	require.Len(t, f.d.queue.CreationHoldSnapshot().Holds, 1)

	q := f.entry(t, head)
	q.WorkerRecoverySince = sql.NullTime{Valid: true, Time: time.Now().UTC()}
	require.NoError(t, f.d.queue.Update(t.Context(), q))
	f.pass(t)
	f.pass(t)
	f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, head)
	require.Empty(t, f.d.queue.CreationHoldSnapshot().Holds)
}

// TestAdmitCreations_RefusedInsideTransaction checks that the admission refuses to run inside a transaction: it publishes
// its holds after its own commit, and an outer transaction would commit later (#248).
func TestAdmitCreations_RefusedInsideTransaction(t *testing.T) {
	f, _, _ := blockedCreation(t)
	state, err := f.d.queueHandler.GetMigrationState(t.Context(), api.BATCHSTATUS_RUNNING, api.MIGRATIONSTATUS_WAITING)
	require.NoError(t, err)
	err = transaction.Do(t.Context(), func(ctx context.Context) error {
		creators, err := f.d.admitCreations(ctx, state)
		require.Empty(t, creators)
		return err
	})

	require.ErrorContains(t, err, "Cannot admit creations inside a transaction")
	require.Empty(t, f.d.queue.CreationHoldSnapshot().Holds)
}

func TestAdmitCreations_HoldSurplus(t *testing.T) {
	f := newAdmissionFixture(t, "")
	f.source(t, "src", `{"endpoint":"bar","username":"u","password":"p","host_session_limit":3}`)
	f.batch(t, "x", time.Time{})
	head := f.vm(t, "head", "src", "x", true)
	f.secondDisk(t, head, 1<<40)
	a := f.vm(t, "a", "src", "x", true)
	b := f.vm(t, "b", "src", "x", true)
	first := f.vm(t, "first", "src", "x", true)
	final := f.vm(t, "final", "src", "x", false)
	require.NoError(t, f.d.queue.UpdateSourceHosts(t.Context(), map[uuid.UUID]string{head: "h", a: "h", b: "h", first: "h", final: "h"}, time.Now().UTC()))
	f.warm(t, a, "a_disk", "INVALID", "", false)
	f.warm(t, b, "b_disk", "INVALID", "", false)
	f.status(t, first, api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_BACKGROUND, nil)
	f.status(t, final, api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_BACKGROUND, nil)
	f.pass(t)
	holds := f.d.queue.CreationHoldSnapshot().Holds
	require.Len(t, holds, 1)
	require.Equal(t, head, holds[0].Entry)
	require.Equal(t, 2, holds[0].Need[migration.HostSessionsBucket("src", "h")])
	require.Equal(t, 512, holds[0].Need[migration.HostMemoryBucket("src", "h")])

	f.pollCopy(t, a, api.WORKERCOMMAND_IMPORT_DISKS)
	f.pollCopy(t, b, api.WORKERCOMMAND_IDLE)
	require.Contains(t, f.entry(t, b).MigrationStatusMessage, "first copy")
	f.pollCopy(t, first, api.WORKERCOMMAND_IMPORT_DISKS)
	f.pollCopy(t, final, api.WORKERCOMMAND_FINALIZE_IMPORT)
}

func blockedCreation(t *testing.T) (*admissionFixture, uuid.UUID, uuid.UUID) {
	t.Helper()
	f := newAdmissionFixture(t, `, "create_limit":1`)
	f.source(t, "src", `{"endpoint":"bar","username":"u","password":"p","host_session_limit":1}`)
	f.batch(t, "x", time.Time{})
	runner := f.vm(t, "runner", "src", "x", true)
	head := f.vm(t, "head", "src", "x", true)
	require.NoError(t, f.d.queue.UpdateSourceHosts(t.Context(), map[uuid.UUID]string{runner: "h", head: "h"}, time.Now().UTC()))
	f.status(t, runner, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, nil)
	return f, runner, head
}

func TestAdmitCreations_HoldGates(t *testing.T) {
	for _, gate := range []string{"storage", "memory", "slot", "owner", "failed", "repeat", "final", "off", "clear"} {
		t.Run(gate, func(t *testing.T) {
			f, _, head := blockedCreation(t)
			d := f.d
			slots := 0
			switch gate {
			case "storage":
				f.placeDisk(t, head, "head")
				f.poolSpace(t, 10*gateGiB)
			case "memory":
				f.memoryRead(t, func(string) target.TargetCapacity {
					return memoryTarget([]migration.MemberCapacity{memoryMember("m", 2, 0)}, nil)
				})
			case "slot":
				d.target.RecordCreation("tgt")
				slots++
			case "owner":
				var owner *migration.Owner
				d.target = &admissionTarget{TargetService: d.target, beforeSlot: func() {
					owner, _ = d.owners.TryAcquire(head, migration.OwnerCancel)
				}}
				defer func() {
					require.NotNil(t, owner)
					d.owners.Release(owner)
				}()
			case "failed":
				d.recordCreationFailure(head)
			case "repeat":
				q := f.entry(t, head)
				q.BackgroundPasses = 1
				require.NoError(t, d.queue.Update(t.Context(), q))
			case "final":
				inst, err := d.instance.GetByUUID(t.Context(), head)
				require.NoError(t, err)
				inst.Properties.BackgroundImport = false
				require.NoError(t, d.instance.Update(t.Context(), inst, true))
			case "off":
				d.queue.SetRankedDispatch(false)
			case "clear":
				next := f.vm(t, "next", "src", "x", true)
				require.NoError(t, d.queue.UpdateSourceHosts(t.Context(), map[uuid.UUID]string{next: "h"}, time.Now().UTC()))
				backfill := f.vm(t, "backfill", "src", "x", true)
				f.placeDisk(t, head, "head")
				f.placeDisk(t, backfill, "backfill")
				f.poolSpace(t, 11*gateGiB)
				f.memoryRead(t, func(string) target.TargetCapacity {
					return memoryTarget([]migration.MemberCapacity{memoryMember("m", 30, 0)}, nil)
				})
				probe := &creationPassProbe{QueueService: d.queue, d: d}
				d.queue = probe
				f.pass(t, backfill)
				require.Equal(t, 1, probe.staged)
				holds := d.queue.CreationHoldSnapshot().Holds
				require.Len(t, holds, 1)
				require.Equal(t, head, holds[0].Entry)
				require.Equal(t, 1, d.target.GetCachedCreations("tgt"))
				return
			}

			f.pass(t)
			require.Empty(t, d.queue.CreationHoldSnapshot().Holds)
			require.Equal(t, slots, d.target.GetCachedCreations("tgt"))
			require.Contains(t, f.entry(t, head).MigrationStatusMessage, "no free NFC sessions")
		})
	}
}

func TestAdmitCreations_HoldRollbackAndAge(t *testing.T) {
	f, runner, head := blockedCreation(t)
	d := f.d
	original := d.queue
	fail := f.vm(t, "fail", "src", "x", true)
	d.queue = &recoveryQueue{QueueService: original, failWrite: fail}
	_, err := f.admit(t)
	require.ErrorIs(t, err, boom.Error)
	require.Empty(t, original.CreationHoldSnapshot().Holds)
	require.Equal(t, "queued", f.entry(t, head).MigrationStatusMessage)

	d.queue = original
	f.status(t, fail, api.MIGRATIONSTATUS_FINISHED, migration.IMPORTSTAGE_COMPLETE, nil)
	f.pass(t)
	require.Len(t, original.CreationHoldSnapshot().Holds, 1)
	f.status(t, head, api.MIGRATIONSTATUS_FINISHED, migration.IMPORTSTAGE_COMPLETE, nil)
	f.status(t, runner, api.MIGRATIONSTATUS_FINISHED, migration.IMPORTSTAGE_COMPLETE, nil)
	require.NoError(t, d.beginImports(t.Context(), true))
	require.Len(t, original.CreationHoldSnapshot().Holds, 1)

	f.status(t, fail, api.MIGRATIONSTATUS_WAITING, migration.IMPORTSTAGE_BACKGROUND, nil)
	d.queue = &recoveryQueue{QueueService: original, failWrite: fail}
	_, err = f.admit(t)
	require.ErrorIs(t, err, boom.Error)
	require.Len(t, original.CreationHoldSnapshot().Holds, 1)
	d.queue = original
	f.status(t, fail, api.MIGRATIONSTATUS_FINISHED, migration.IMPORTSTAGE_COMPLETE, nil)
	require.NoError(t, d.beginImports(t.Context(), true))
	require.Empty(t, original.CreationHoldSnapshot().Holds)
}

// TestBeginImports_FailedPassAgesHolds checks that a pass that fails before its admission also ages the creation holds
// (#248): while beginImports fails, no pass refreshes a hold, and the hold ends after two such passes instead of keeping
// its host from the repeated passes.
func TestBeginImports_FailedPassAgesHolds(t *testing.T) {
	f, _, head := blockedCreation(t)
	original := f.d.queue
	f.pass(t)
	require.Len(t, original.CreationHoldSnapshot().Holds, 1)

	// The pass fails at its first step: the read of a stranded creation.
	f.d.queue = &recoveryQueue{QueueService: original, readErr: boom.Error}
	f.d.strandedCreationsMu.Lock()
	f.d.strandedCreations = map[uuid.UUID]struct{}{head: {}}
	f.d.strandedCreationsMu.Unlock()
	require.ErrorIs(t, f.d.beginImports(t.Context(), true), boom.Error)
	require.Len(t, original.CreationHoldSnapshot().Holds, 1)
	require.ErrorIs(t, f.d.beginImports(t.Context(), true), boom.Error)
	require.Empty(t, original.CreationHoldSnapshot().Holds)
}

type creationPassProbe struct {
	migration.QueueService
	d      *Daemon
	flip   bool
	inside bool
	passes int
	staged int
}

func (p *creationPassProbe) CreationHoldSnapshot() migration.CreationHoldSnapshot {
	p.inside = p.inside || p.d.db.DB.Stats().InUse != 0
	snapshot := p.QueueService.CreationHoldSnapshot()
	if p.flip {
		p.flip = false
		p.SetRankedDispatch(false)
		p.SetRankedDispatch(true)
	}

	return snapshot
}

func (p *creationPassProbe) FinishCreationPass(generation int64, holds []migration.Waiter) {
	p.inside = p.inside || p.d.db.DB.Stats().InUse != 0
	p.passes++
	p.staged = len(holds)
	p.QueueService.FinishCreationPass(generation, holds)
}

func TestAdmitCreations_HoldGeneration(t *testing.T) {
	f, _, _ := blockedCreation(t)
	p := &creationPassProbe{QueueService: f.d.queue, d: f.d, flip: true}
	f.d.queue = p
	f.pass(t)
	require.False(t, p.inside)
	require.Equal(t, 1, p.passes)
	require.Equal(t, 1, p.staged)
	require.Empty(t, p.QueueService.CreationHoldSnapshot().Holds)
	f.pass(t)
	require.Len(t, p.QueueService.CreationHoldSnapshot().Holds, 1)
	p.SetRankedDispatch(false)
	f.pass(t)
	require.Zero(t, p.staged)
	require.False(t, p.inside)
}

func TestAdmitCreations_PollLockOrder(t *testing.T) {
	f, _, _ := blockedCreation(t)
	d := f.d
	id := f.vm(t, "poll", "src", "x", true)
	f.status(t, id, api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_BACKGROUND, nil)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	done := make(chan error, 1)
	d.target = &admissionTarget{TargetService: d.target, beforeSlot: func() {
		// Creation owns the connection. Wait until the poll holds the lock and wants the connection.
		before := d.db.DB.Stats().WaitCount
		go func() {
			poll, err := d.queue.BeginWorkerPoll(ctx, id)
			if err == nil {
				poll.Abort()
			}

			done <- err
		}()

		require.Eventually(t, func() bool { return d.db.DB.Stats().WaitCount > before }, 5*time.Second, time.Millisecond)
	}}

	f.pass(t)
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	require.Len(t, d.queue.CreationHoldSnapshot().Holds, 1)
}

func TestAdmitCreations_Order(t *testing.T) {
	f := newAdmissionFixture(t, `, "create_limit": 1`)
	d := f.d
	f.source(t, "src", admissionDefaultSource)
	f.batch(t, "b1", time.Time{})
	f.batch(t, "b2", time.Time{})

	// The queue order goes across the batches.
	a := f.vm(t, "a", "src", "b2", true)
	b := f.vm(t, "b", "src", "b1", true)
	c := f.vm(t, "c", "src", "b2", true)
	e := f.vm(t, "e", "src", "b1", true)

	// Pass 1: the head of the queue takes the only creation slot. The create_limit writes no message.
	state, err := f.admit(t)
	require.NoError(t, err)
	f.requireStatus(t, api.MIGRATIONSTATUS_CREATING, a)
	f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, b, c, e)
	require.Equal(t, "queued", f.entry(t, b).MigrationStatusMessage)
	require.Equal(t, 1, d.target.GetCachedCreations("tgt"))
	require.Len(t, state["b2"].Instances, 1)
	require.Contains(t, state["b2"].Instances, a)
	require.Empty(t, state["b1"].Instances)

	// The creation of the head fails: it goes back to WAITING with a failure on record, and its slot is free.
	_, failed := d.creationFailure(a)
	require.False(t, failed)
	f.failCreation(t, state, "b2", a)
	f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, a)
	require.Zero(t, d.target.GetCachedCreations("tgt"))
	_, failed = d.creationFailure(a)
	require.True(t, failed)

	// Pass 2: the failed head no longer holds the other entries up.
	state, err = f.admit(t)
	require.NoError(t, err)
	f.requireStatus(t, api.MIGRATIONSTATUS_CREATING, b)
	f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, a, c, e)

	// The second entry fails later than the first.
	f.failCreation(t, state, "b1", b)
	d.creationFailuresMu.Lock()
	d.creationFailures[a] = time.Now().UTC().Add(-time.Minute)
	d.creationFailures[b] = time.Now().UTC()
	d.creationFailuresMu.Unlock()

	// Passes 3 and 4: the entries without a failed attempt, by queue ID.
	for _, id := range []uuid.UUID{c, e} {
		_, err = f.admit(t)
		require.NoError(t, err)
		f.requireStatus(t, api.MIGRATIONSTATUS_CREATING, id)
		f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, a, b)
		f.finish(t, id)
	}

	// Pass 5: the failed entries, the oldest failure first.
	_, err = f.admit(t)
	require.NoError(t, err)
	f.requireStatus(t, api.MIGRATIONSTATUS_CREATING, a)
	f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, b)

	// A success clears the record.
	d.clearCreationFailure(a)
	_, failed = d.creationFailure(a)
	require.False(t, failed)
	_, failed = d.creationFailure(b)
	require.True(t, failed)
}

func TestAdmitCreations_FailureOrderIsByTime(t *testing.T) {
	f := newAdmissionFixture(t, `, "create_limit": 1`)
	d := f.d
	f.source(t, "src", admissionDefaultSource)
	f.batch(t, "b1", time.Time{})
	a := f.vm(t, "a", "src", "b1", true)
	b := f.vm(t, "b", "src", "b1", true)

	// The entry with the higher queue ID failed first.
	d.recordCreationFailure(a)
	d.recordCreationFailure(b)
	d.creationFailuresMu.Lock()
	d.creationFailures[b] = time.Now().UTC().Add(-time.Hour)
	d.creationFailuresMu.Unlock()

	_, err := f.admit(t)
	require.NoError(t, err)
	f.requireStatus(t, api.MIGRATIONSTATUS_CREATING, b)
	f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, a)
}

func TestAdmitCreations_CurrentConstraintInstance(t *testing.T) {
	for _, name := range []string{"match", "leave", "projected", "missing"} {
		t.Run(name, func(t *testing.T) {
			f := newAdmissionFixture(t, "")
			f.source(t, "src", admissionDefaultSource)
			rules := admissionRules(1)
			rules[0].IncludeExpression = "cpus == 2"
			f.windowBatch(t, "x", rules, nil, 0)
			a := f.vm(t, "a", "src", "x", false)
			b := f.vm(t, "b", "src", "x", false)
			cpus := func(id uuid.UUID, n int64) {
				inst, err := f.d.instance.GetByUUID(t.Context(), id)
				require.NoError(t, err)
				inst.Properties.CPUs = n
				require.NoError(t, f.d.instance.Update(t.Context(), inst, true))
			}

			cpus(a, 1)
			cpus(b, 2)
			if name == "match" || name == "leave" {
				f.status(t, b, api.MIGRATIONSTATUS_WORKER_DONE, migration.IMPORTSTAGE_COMPLETE, nil)
			}

			if name == "leave" {
				cpus(a, 2)
			}

			state, err := f.d.queueHandler.GetMigrationState(t.Context(), api.BATCHSTATUS_RUNNING, api.MIGRATIONSTATUS_WAITING)
			require.NoError(t, err)
			switch name {
			case "leave":
				cpus(a, 1)
			case "missing":
				f.observeForecast(a)
			default:
				cpus(a, 2)
			}

			writes := &recoveryQueue{QueueService: f.d.queue}
			f.d.queue = writes
			require.NoError(t, f.admitState(t, state))
			switch name {
			case "match":
				require.Equal(t, admissionConstraintWait, f.entry(t, a).MigrationStatusMessage)
			case "leave":
				f.requireStatus(t, api.MIGRATIONSTATUS_CREATING, a)
			case "projected":
				f.requireStatus(t, api.MIGRATIONSTATUS_CREATING, a)
				require.Equal(t, admissionConstraintWait, f.entry(t, b).MigrationStatusMessage)
			case "missing":
				require.Equal(t, 1, writes.writes)
				f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, a)
				f.requireStatus(t, api.MIGRATIONSTATUS_CREATING, b)
				require.Equal(t, "queued", f.entry(t, a).MigrationStatusMessage)
				require.NotContains(t, state["x"].Instances, a)
				require.Equal(t, 1, f.d.target.GetCachedCreations("tgt"))
			}
		})
	}
}

func TestAdmitCreations_UnlimitedPolicy(t *testing.T) {
	t.Run("queued library", func(t *testing.T) {
		f := newAdmissionFixture(t, "")
		f.source(t, "src", `{"endpoint":"bar","username":"u","password":"p","host_session_limit":-1,"host_nfc_memory_limit_mib":-1,"disk_library":"openvddk","nfc_sessions":1}`)
		f.batch(t, "x", time.Now().Add(time.Hour))
		a := f.vm(t, "a", "src", "x", true)
		b := f.vm(t, "b", "src", "x", false)
		c := f.vm(t, "c", "src", "x", false)
		d := f.vm(t, "d", "src", "x", false)
		for _, id := range []uuid.UUID{a, b, c} {
			q := f.entry(t, id)
			q.DiskLibrary = api.DISKLIBRARY_VMWARE
			if id == c {
				q.ImportStage = migration.IMPORTSTAGE_COMPLETE
			}

			require.NoError(t, f.d.queue.Update(t.Context(), q))
		}

		f.pass(t, c, d)
		for _, id := range []uuid.UUID{a, b} {
			require.Equal(t, migration.CreationWaitMessage(`the disk policy of source "src" for queued library "vmware" is invalid because nfc_sessions requires disk library "openvddk" (got "vmware"). The source can be changed only when none of its instances is in a batch that is Running, Stopped or in Error.`), f.entry(t, id).MigrationStatusMessage)
		}
	})

	for _, name := range []string{"due", "blocked", "far"} {
		t.Run(name, func(t *testing.T) {
			f := newAdmissionFixture(t, `, "create_limit":2`)
			f.source(t, "free", admissionNoLimitSource)
			f.source(t, "src", admissionDefaultSource)
			rules := admissionRules(1)
			var windows migration.Windows
			if name != "due" {
				rules[0].IncludeExpression = `source == "free"`
				rules[0].MinInstanceBootTime = api.AsDuration(10 * time.Minute)
				windows = migration.Windows{admissionSlot("open", time.Now().Add(-time.Minute), 1)}
				if name == "far" {
					later := admissionSlot("later", time.Now().Add(time.Hour), 1)
					later.End = later.Start.Add(time.Hour)
					windows = append(windows, later)
				}
			}

			f.windowBatch(t, "x", rules, windows, 1)
			f.batch(t, "y", time.Time{})
			a := f.vm(t, "a", "free", "x", false)
			b := f.vm(t, "b", "src", "x", false)
			c := f.vm(t, "c", "src", "y", true)
			if name == "due" {
				f.pass(t, a, c)
				require.Equal(t, admissionConstraintWait, f.entry(t, b).MigrationStatusMessage)
			} else {
				f.pass(t, a, b)
			}

			require.Nil(t, f.entry(t, a).GetWindowName())
		})
	}
}

func TestAdmitCreations_Windows(t *testing.T) {
	now := time.Now().UTC()

	t.Run("open windows go first, far windows wait", func(t *testing.T) {
		f := newAdmissionFixture(t, `, "create_limit": 1`)
		d := f.d
		f.source(t, "src", admissionDefaultSource)
		farStart := now.Add(migration.FinalOnlyCreateLead + time.Hour)
		f.batch(t, "near", now.Add(migration.FinalOnlyCreateLead-10*time.Minute))
		f.batch(t, "open", now.Add(-time.Hour))
		f.batch(t, "far", farStart)
		f.batch(t, "none", time.Time{})

		near := f.vm(t, "near1", "src", "near", false)
		far := f.vm(t, "far1", "src", "far", false)
		open := f.vm(t, "open1", "src", "open", false)
		none := f.vm(t, "none1", "src", "none", false)
		nearBackground := f.vm(t, "near2", "src", "near", true)

		// Pass 1: the VM in its window goes before the VM whose window starts soon, whatever the queue order.
		_, err := f.admit(t)
		require.NoError(t, err)
		f.requireStatus(t, api.MIGRATIONSTATUS_CREATING, open)
		f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, near, far, none, nearBackground)
		require.Equal(t, 1, d.target.GetCachedCreations("tgt"))

		// The far window defers the creation with a message; it takes no slot and no place.
		farEntry := f.entry(t, far)
		require.Equal(t, "Waiting to create the migration worker: the migration window starts at "+farStart.Format(time.RFC3339), farEntry.MigrationStatusMessage)
		require.Equal(t, migration.IMPORTSTAGE_BACKGROUND, farEntry.ImportStage)
		require.Nil(t, farEntry.GetWindowName())
		require.Equal(t, "queued", f.entry(t, near).MigrationStatusMessage)

		// Passes 2 and 3: a batch without windows and a VM with background import can import now.
		previous := open
		for _, id := range []uuid.UUID{none, nearBackground} {
			f.finish(t, previous)
			_, err = f.admit(t)
			require.NoError(t, err)
			f.requireStatus(t, api.MIGRATIONSTATUS_CREATING, id)
			f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, near, far)
			previous = id
		}

		// Pass 4: then the VM whose window starts within the lead time. The far one stays.
		f.finish(t, nearBackground)
		_, err = f.admit(t)
		require.NoError(t, err)
		f.requireStatus(t, api.MIGRATIONSTATUS_CREATING, near)
		f.finish(t, near)
		_, err = f.admit(t)
		require.NoError(t, err)
		f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, far)
		require.Zero(t, d.target.GetCachedCreations("tgt"))
	})

	t.Run("no available window defers the creation", func(t *testing.T) {
		f := newAdmissionFixture(t, "")
		d := f.d
		f.source(t, "src", admissionDefaultSource)
		f.batch(t, "full", time.Time{})
		window, err := d.window.Create(t.Context(), migration.Window{Name: "one", Batch: "full", Start: now.Add(-time.Hour), End: now.Add(time.Hour), Config: api.MigrationWindowConfig{Capacity: 1}})
		require.NoError(t, err)

		holder := f.vm(t, "holder", "src", "full", true)
		_, err = d.queue.UpdateStatusByUUID(t.Context(), holder, api.MIGRATIONSTATUS_FINAL_IMPORT, "importing", migration.IMPORTSTAGE_FINAL, &window.Name)
		require.NoError(t, err)
		waiting := f.vm(t, "waiting", "src", "full", false)
		background := f.vm(t, "background", "src", "full", true)

		_, err = f.admit(t)
		require.NoError(t, err)
		f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, waiting)
		require.Equal(t, "Waiting to create the migration worker: no migration window is available", f.entry(t, waiting).MigrationStatusMessage)
		f.requireStatus(t, api.MIGRATIONSTATUS_CREATING, background)
		require.Equal(t, 1, d.target.GetCachedCreations("tgt"))
	})

	t.Run("without any limit a far window does not defer the creation", func(t *testing.T) {
		f := newAdmissionFixture(t, "")
		f.source(t, "src", admissionNoLimitSource)
		f.batch(t, "far", now.Add(48*time.Hour))
		far := f.vm(t, "far1", "src", "far", false)

		_, err := f.admit(t)
		require.NoError(t, err)
		f.requireStatus(t, api.MIGRATIONSTATUS_CREATING, far)
		require.Equal(t, "Creating target instance definition", f.entry(t, far).MigrationStatusMessage)
	})
}

type admissionTarget struct {
	migration.TargetService
	beforeSlot func()
}

func (s *admissionTarget) GetCachedCreations(name string) int {
	if s.beforeSlot != nil {
		s.beforeSlot()
		s.beforeSlot = nil
	}

	return s.TargetService.GetCachedCreations(name)
}

func TestAdmitCreations_ProjectionAfterGates(t *testing.T) {
	for _, name := range []string{"storage", "unlimited", "memory", "slot", "busy", "race", "precedence"} {
		for _, constraint := range []bool{false, true} {
			t.Run(fmt.Sprint(name, constraint), func(t *testing.T) {
				f := newAdmissionFixture(t, `, "create_limit":1`)
				f.source(t, "src", admissionDefaultSource)
				src := "src"
				if name == "unlimited" {
					src = "free"
					f.source(t, src, admissionNoLimitSource)
				}

				if constraint {
					f.windowBatch(t, "x", admissionRules(1), nil, 0)
				} else {
					f.windowBatch(t, "x", nil, migration.Windows{admissionSlot("w", time.Now().Add(-time.Minute), 1)}, 0)
				}

				a := f.vm(t, "a", src, "x", false)
				b := f.vm(t, "b", "src", "x", false)
				reason := "queued"
				switch name {
				case "storage", "unlimited", "precedence":
					f.placeDisk(t, a, "a")
					f.poolRead(t, func(target, pool string) migration.PoolSpace {
						total := 30 * gateGiB
						if pool == "pool1" {
							total = 10 * gateGiB
						}

						return migration.PoolSpace{Target: target, Pool: pool, Status: migration.CapacityRead, Shared: true, Driver: "lvmcluster", Members: []migration.PoolMemberSpace{{Total: total}}}
					})

					reason = `storage pool "pool1"`
					if name == "precedence" {
						f.d.target.RecordCreation("tgt")
						f.memoryRead(t, func(string) target.TargetCapacity {
							return memoryTarget([]migration.MemberCapacity{memoryMember("m", 2, 0)}, nil)
						})

						f.pass(t)
						require.Contains(t, f.entry(t, a).MigrationStatusMessage, reason)
						require.Contains(t, f.entry(t, b).MigrationStatusMessage, "insufficient memory")
						return
					}

				case "memory":
					inst, err := f.d.instance.GetByUUID(t.Context(), a)
					require.NoError(t, err)
					inst.Properties.Memory = 64 * memoryGiB
					require.NoError(t, f.d.instance.Update(t.Context(), inst, true))
					q := f.entry(t, a)
					q.Placement.Running = true
					require.NoError(t, f.d.queue.Update(t.Context(), q))
					f.memoryRead(t, func(string) target.TargetCapacity {
						return memoryTarget([]migration.MemberCapacity{memoryMember("m", 16, 0)}, nil)
					})

					reason = "insufficient memory"
				case "slot":
					f.d.target.RecordCreation("tgt")
					_, err := f.d.target.Create(t.Context(), migration.Target{Name: "other", TargetType: api.TARGETTYPE_INCUS, Properties: json.RawMessage(`{"endpoint":"other","connection_timeout":"10m","connectivity_status":"OK"}`)})
					require.NoError(t, err)
					q := f.entry(t, b)
					q.Placement.TargetName = "other"
					require.NoError(t, f.d.queue.Update(t.Context(), q))
				case "busy", "race":
					var owner *migration.Owner
					acquire := func() {
						owner, _ = f.d.owners.TryAcquire(a, migration.OwnerCancel)
					}

					if name == "busy" {
						acquire()
					} else {
						f.d.target = &admissionTarget{TargetService: f.d.target, beforeSlot: acquire}
					}

					defer func() {
						require.NotNil(t, owner)
						f.d.owners.Release(owner)
					}()
				}

				f.pass(t, b)
				f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, a)
				require.Contains(t, f.entry(t, a).MigrationStatusMessage, reason)
			})
		}
	}
}

func TestAdmitCreations_Forecast(t *testing.T) {
	f := newAdmissionFixture(t, `, "create_limit": 2`)
	d := f.d
	f.source(t, "src", admissionOneImport)
	f.source(t, "free", admissionNoLimitSource)
	f.batch(t, "b1", time.Time{})
	a := f.vm(t, "a", "src", "b1", true)
	b := f.vm(t, "b", "src", "b1", true)
	c := f.vm(t, "c", "free", "b1", true)
	probe := &recoveryQueue{QueueService: d.queue}
	d.queue = probe

	// The entry that does not fit is skipped with its reason; the entry after it is still examined.
	sourceFull := `Waiting to create the migration worker: source "src" has no free import place (import_limit 1, worker_lookahead 0)`
	state, err := f.admit(t)
	require.NoError(t, err)
	f.requireStatus(t, api.MIGRATIONSTATUS_CREATING, a, c)
	entry := f.entry(t, b)
	require.Equal(t, api.MIGRATIONSTATUS_WAITING, entry.MigrationStatus)
	require.Equal(t, sourceFull, entry.MigrationStatusMessage)
	require.Equal(t, migration.IMPORTSTAGE_BACKGROUND, entry.ImportStage)
	require.Equal(t, 2, d.target.GetCachedCreations("tgt"))
	require.Equal(t, 3, probe.writes)
	require.Len(t, state["b1"].Instances, 2)
	require.NotContains(t, state["b1"].Instances, b)

	// The persisted CREATING entry holds the place in the next pass: the same reason is not written again.
	_, err = f.admit(t)
	require.NoError(t, err)
	require.Equal(t, 3, probe.writes)
	require.Equal(t, sourceFull, f.entry(t, b).MigrationStatusMessage)

	// So does the worker that waits for its first import.
	_, err = d.queue.UpdateStatusByUUID(t.Context(), a, api.MIGRATIONSTATUS_IDLE, "Waiting for worker to connect", migration.IMPORTSTAGE_BACKGROUND, nil)
	require.NoError(t, err)
	_, err = f.admit(t)
	require.NoError(t, err)
	require.Equal(t, 4, probe.writes)
	require.Equal(t, sourceFull, f.entry(t, b).MigrationStatusMessage)

	// After its first copy the worker still holds the place while its final import is due: the batch has no window.
	_, err = d.queue.UpdateStatusByUUID(t.Context(), a, api.MIGRATIONSTATUS_IDLE, "Waiting for migration window", migration.IMPORTSTAGE_FINAL, nil)
	require.NoError(t, err)
	_, err = f.admit(t)
	require.NoError(t, err)
	require.Equal(t, 5, probe.writes)
	require.Equal(t, sourceFull, f.entry(t, b).MigrationStatusMessage)

	// After its last copy the worker holds no place. Both creation slots are still taken: the create_limit only
	// replaces the reason that no longer holds.
	_, err = d.queue.UpdateStatusByUUID(t.Context(), a, api.MIGRATIONSTATUS_IDLE, "Waiting for migration window", migration.IMPORTSTAGE_COMPLETE, nil)
	require.NoError(t, err)
	_, err = f.admit(t)
	require.NoError(t, err)
	entry = f.entry(t, b)
	require.Equal(t, api.MIGRATIONSTATUS_WAITING, entry.MigrationStatus)
	require.Equal(t, `Waiting to create the migration worker: target "tgt" has no free creation slot (create_limit 2)`, entry.MigrationStatusMessage)
	require.Equal(t, 7, probe.writes)
	require.Equal(t, 2, d.target.GetCachedCreations("tgt"))

	d.target.RemoveCreation("tgt")
	_, err = f.admit(t)
	require.NoError(t, err)
	f.requireStatus(t, api.MIGRATIONSTATUS_CREATING, b)
	require.Equal(t, 2, d.target.GetCachedCreations("tgt"))
}

func TestAdmitCreations_ProjectionRollback(t *testing.T) {
	for _, name := range []string{"creation", "wait", "expression"} {
		t.Run(name, func(t *testing.T) {
			f := newAdmissionFixture(t, `, "create_limit":3`)
			f.source(t, "src", admissionDefaultSource)
			limit := 1
			if name == "creation" {
				limit = 2
			}

			f.windowBatch(t, "x", admissionRules(limit), nil, 0)
			a := f.vm(t, "a", "src", "x", false)
			b := f.vm(t, "b", "src", "x", false)
			d := f.d
			d.target.RecordCreation("tgt")
			original := d.queue
			writes := &recoveryQueue{QueueService: original, failWrite: b}
			if name == "expression" {
				reads := f.observeForecast(uuid.Nil)
				reads.broken = true
				writes.QueueService = d.queue
				writes.failWrite = uuid.Nil
			}

			d.queue = writes
			state, err := f.admit(t)
			if name == "expression" {
				require.ErrorContains(t, err, "Failed to get the migration window")
				require.Zero(t, writes.writes)
			} else {
				require.ErrorIs(t, err, boom.Error)
				require.Equal(t, 2, writes.writes)
			}

			require.Len(t, state["x"].Instances, 2)
			require.Equal(t, 1, d.target.GetCachedCreations("tgt"))
			require.Zero(t, d.owners.Len())
			f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, a, b)
			d.queue = original
			if limit == 1 {
				f.pass(t, a)
				require.Equal(t, admissionConstraintWait, f.entry(t, b).MigrationStatusMessage)
			} else {
				f.pass(t, a, b)
			}
		})
	}
}

func (f *admissionFixture) warm(t *testing.T, id uuid.UUID, disk, state, generation string, preview bool) {
	t.Helper()

	ctx := t.Context()
	f.status(t, id, api.MIGRATIONSTATUS_CREATING, migration.IMPORTSTAGE_BACKGROUND, nil)
	q := f.entry(t, id)
	q.MigrationStatus = api.MIGRATIONSTATUS_IDLE
	q.ImportStage = migration.IMPORTSTAGE_FINAL
	q.BackgroundPasses = 1
	require.NoError(t, f.d.queue.Update(ctx, q))
	_, err := f.d.db.DB.ExecContext(ctx, `INSERT INTO queue_cursors (queue_id, source_disk, version, state, change_id, generation, revision, publish_seq)
SELECT id, ?, 1, ?, 'uuid/1', coalesce(nullif(?, ''), cursor_generation), 1, cursor_seq FROM queue WHERE id = ?`, disk, state, generation, q.ID)
	require.NoError(t, err)
	require.NoError(t, sqlite.NewQueueCursors(transaction.Enable(f.d.db.DB)).SetPreview(ctx, q.ID, preview))
}

func TestAdmitCreations_GuardedProjection(t *testing.T) {
	for _, name := range []string{"valid", "invalid", "stale", "preview", "full"} {
		t.Run(name, func(t *testing.T) {
			f := newAdmissionFixture(t, "")
			f.source(t, "src", admissionDefaultSource)
			f.windowBatch(t, "x", admissionRules(1), nil, 1)
			a := f.vm(t, "a", "src", "x", true)
			b := f.vm(t, "b", "src", "x", false)
			state, generation := "COMPLETE", ""
			switch name {
			case "invalid", "full":
				state = "INVALID"
				if name == "full" {
					c := f.vm(t, "c", "src", "x", true)
					f.status(t, c, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, nil)
				}

			case "stale":
				generation = "old"
			}

			f.warm(t, a, "a_disk", state, generation, name == "preview")
			qid := f.entry(t, a).ID
			read := func() []any {
				cursor, err := sqlite.NewQueueCursors(transaction.Enable(f.d.db.DB)).Get(t.Context(), qid)
				require.NoError(t, err)
				var state, generation, change string
				var seq, revision int64
				err = f.d.db.DB.QueryRowContext(t.Context(), "SELECT state, generation, change_id, publish_seq, revision FROM queue_cursors WHERE queue_id = ?", qid).Scan(&state, &generation, &change, &seq, &revision)
				require.NoError(t, err)
				return []any{cursor, state, generation, change, seq, revision}
			}

			before := read()
			for range 2 {
				if name == "valid" {
					f.pass(t)
					require.Equal(t, admissionConstraintWait, f.entry(t, b).MigrationStatusMessage)
				} else {
					f.pass(t, b)
					f.d.target.RemoveCreation("tgt")
					f.status(t, b, api.MIGRATIONSTATUS_WAITING, migration.IMPORTSTAGE_BACKGROUND, nil)
				}

				require.Equal(t, before, read())
				require.False(t, f.entry(t, a).FinalGuardDiverted)
				require.Nil(t, f.entry(t, a).GetWindowName())
			}
		})
	}
}

func TestAdmitCreations_Rollback(t *testing.T) {
	f := newAdmissionFixture(t, "")
	d := f.d
	f.source(t, "src", admissionDefaultSource)
	f.batch(t, "b1", time.Time{})
	ids := make([]uuid.UUID, 0, 3)
	for i := range 3 {
		ids = append(ids, f.vm(t, fmt.Sprintf("vm%d", i), "src", "b1", true))
	}

	// A creation from an earlier pass still runs.
	d.target.RecordCreation("tgt")
	orig := d.queue
	d.queue = &recoveryQueue{QueueService: orig, failWrite: ids[2]}

	// The third write fails after its slot was taken: the pass gives back the three slots that it took and writes nothing.
	state, err := f.admit(t)
	require.ErrorIs(t, err, boom.Error)
	require.Equal(t, 1, d.target.GetCachedCreations("tgt"))
	f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, ids...)
	require.Len(t, state["b1"].Instances, 3)

	d.queue = orig
	_, err = f.admit(t)
	require.NoError(t, err)
	f.requireStatus(t, api.MIGRATIONSTATUS_CREATING, ids...)
	require.Equal(t, 4, d.target.GetCachedCreations("tgt"))
}

func TestAdmitCreations_StoredAndBusy(t *testing.T) {
	for _, name := range []string{"owner", "unlimited capacity", "background", "busy"} {
		t.Run(name, func(t *testing.T) {
			f := newAdmissionFixture(t, "")
			f.source(t, "src", admissionDefaultSource)
			w := admissionSlot("w", time.Now().Add(-time.Minute), 1)
			if name == "unlimited capacity" {
				w.Config.Capacity = 0
			}

			f.windowBatch(t, "x", nil, migration.Windows{w}, 0)
			a := f.vm(t, "a", "src", "x", name == "background")
			b := f.vm(t, "b", "src", "x", false)
			switch name {
			case "busy":
				f.status(t, a, api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_BACKGROUND, nil)
				c := f.vm(t, "c", "src", "x", false)
				for _, id := range []uuid.UUID{a, c} {
					owner, err := f.d.owners.TryAcquire(id, migration.OwnerCancel)
					require.NoError(t, err)
					defer f.d.owners.Release(owner)
				}

				f.pass(t)
				require.Equal(t, "queued", f.entry(t, c).MigrationStatusMessage)
			case "background":
				f.status(t, a, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, &w.Name)
				f.pass(t)
			default:
				f.status(t, a, api.MIGRATIONSTATUS_WAITING, migration.IMPORTSTAGE_BACKGROUND, &w.Name)
				if w.Config.Capacity == 0 {
					f.pass(t, a, b)
				} else {
					f.pass(t, a)
				}

				require.Equal(t, &w.Name, f.entry(t, a).GetWindowName())
			}

			if w.Config.Capacity > 0 {
				require.Equal(t, admissionWindowWait, f.entry(t, b).MigrationStatusMessage)
			}
		})
	}
}

func TestAdmitCreations_ReadsEntriesAgain(t *testing.T) {
	f := newAdmissionFixture(t, "")
	f.source(t, "src", `{"endpoint": "bar", "username":"u", "password":"p", "host_session_limit": 1}`)
	f.batch(t, "b1", time.Time{})
	running := f.vm(t, "vm1", "src", "b1", true)
	left := f.vm(t, "vm2", "src", "b1", true)
	moved := f.vm(t, "vm3", "src", "b1", true)

	// A copy runs on host-1 with the one session that the host allows.
	q := f.entry(t, running)
	q.MigrationStatus = api.MIGRATIONSTATUS_BACKGROUND_IMPORT
	q.ChargedHost = "host-1"
	q.ChargedSessions = 1
	require.NoError(t, f.d.queue.Update(t.Context(), q))

	state, err := f.d.queueHandler.GetMigrationState(t.Context(), api.BATCHSTATUS_RUNNING, api.MIGRATIONSTATUS_WAITING)
	require.NoError(t, err)

	// After the state was read, one entry left WAITING, and the host of the other was read: it is on the full host.
	_, err = f.d.queue.UpdateStatusByUUID(t.Context(), left, api.MIGRATIONSTATUS_BLOCKED, "blocked", migration.IMPORTSTAGE_BACKGROUND, nil)
	require.NoError(t, err)
	require.NoError(t, f.d.queue.UpdateSourceHosts(t.Context(), map[uuid.UUID]string{moved: "host-1"}, time.Now().UTC()))

	require.NoError(t, f.admitState(t, state))
	f.requireStatus(t, api.MIGRATIONSTATUS_BLOCKED, left)
	f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, moved)
	require.Equal(t, `Waiting to create the migration worker: ESXi host "host-1" of source "src" has no free NFC sessions (host_session_limit 1, worker_lookahead 0)`, f.entry(t, moved).MigrationStatusMessage)
	require.Empty(t, state["b1"].Instances)
	require.Zero(t, f.d.target.GetCachedCreations("tgt"))
}

// Only forecast and candidate lookups use these wrappers. Storage and memory keep the daemon services.
type admissionCounts struct {
	scans, windows, instances, cursorGets, complete int
	generic, creations, waits                       int
}

type admissionObserver struct {
	migration.QueueService
	lookup migration.QueueService
	counts admissionCounts
	omit   uuid.UUID
	broken bool
	rules  []api.BatchConstraint
}

func (o *admissionObserver) NewCreationForecast(ctx context.Context) (*migration.CreationForecast, error) {
	return o.lookup.NewCreationForecast(ctx)
}

func (o *admissionObserver) GetNextWindowConfigured(ctx context.Context, q migration.QueueEntry) (*migration.Window, bool, error) {
	o.counts.generic++
	return o.lookup.GetNextWindowConfigured(ctx, q)
}

func (o *admissionObserver) UpdateStatusByUUID(ctx context.Context, id uuid.UUID, status api.MigrationStatusType, message string, stage migration.ImportStage, window *string) (*migration.QueueEntry, error) {
	if status == api.MIGRATIONSTATUS_CREATING {
		o.counts.creations++
	} else {
		o.counts.waits++
	}

	return o.QueueService.UpdateStatusByUUID(ctx, id, status, message, stage, window)
}

type admissionEntries struct {
	migration.QueueRepo
	o *admissionObserver
}

func (r admissionEntries) GetAll(ctx context.Context) (migration.QueueEntries, error) {
	r.o.counts.scans++
	return r.QueueRepo.GetAll(ctx)
}

type admissionInstances struct {
	migration.InstanceService
	o *admissionObserver
}

func (s admissionInstances) GetAllQueued(ctx context.Context, entries migration.QueueEntries) (migration.Instances, error) {
	s.o.counts.instances++
	instances, err := s.InstanceService.GetAllQueued(ctx, entries)
	if s.o.omit != uuid.Nil {
		instances = slices.DeleteFunc(instances, func(i migration.Instance) bool { return i.UUID == s.o.omit })
	}

	return instances, err
}

type admissionWindows struct {
	migration.WindowService
	o *admissionObserver
}

func (s admissionWindows) GetAllByBatch(ctx context.Context, name string) (migration.Windows, error) {
	s.o.counts.windows++
	return s.WindowService.GetAllByBatch(ctx, name)
}

type admissionBatches struct {
	migration.BatchService
	o *admissionObserver
}

func (s admissionBatches) GetAll(ctx context.Context) (migration.Batches, error) {
	batches, err := s.BatchService.GetAll(ctx)
	for _, b := range batches {
		if len(b.Constraints) > 0 {
			s.o.rules = b.Constraints
			if s.o.broken {
				s.o.rules[0].IncludeExpression = "bad ("
			}
		}
	}

	return batches, err
}

type admissionCursors struct {
	migration.CursorRepo
	o *admissionObserver
}

func (c admissionCursors) Get(ctx context.Context, id int64) (migration.QueueCursor, error) {
	c.o.counts.cursorGets++
	return c.CursorRepo.Get(ctx, id)
}

func (c admissionCursors) Complete(ctx context.Context, id int64, generation string) (map[string]string, error) {
	c.o.counts.complete++
	return c.CursorRepo.Complete(ctx, id, generation)
}

func (f *admissionFixture) observeForecast(omit uuid.UUID) *admissionObserver {
	d := f.d
	o := &admissionObserver{QueueService: d.queue, omit: omit}
	tx := transaction.Enable(d.db.DB)
	o.lookup = migration.NewQueueService(admissionEntries{sqlite.NewQueue(tx), o}, admissionCursors{sqlite.NewQueueCursors(tx), o},
		admissionBatches{d.batch, o}, admissionInstances{d.instance, o}, d.source, d.target, admissionWindows{d.window, o}, migration.WithQueueEntryOwners(d.owners))
	d.queue = o
	return o
}

func TestAdmitCreations_UnchangedBatch(t *testing.T) {
	f := newAdmissionFixture(t, `, "create_limit":3`)
	f.source(t, "src", admissionDefaultSource)
	f.batch(t, "x", time.Time{})
	f.windowBatch(t, "y", admissionRules(0), nil, 0)
	a := f.vm(t, "a", "src", "x", false)
	b := f.vm(t, "b", "src", "x", false)
	c := f.vm(t, "c", "src", "y", false)
	o := f.observeForecast(uuid.Nil)
	// After the initial sort, any repeated evaluation in the unaffected batch would fail.
	f.d.target = &admissionTarget{TargetService: f.d.target, beforeSlot: func() {
		if len(o.rules) > 0 {
			o.rules[0].IncludeExpression = "bad ("
		}
	}}

	f.pass(t, a, b, c)
	require.Equal(t, admissionCounts{scans: 1, windows: 2, instances: 1, creations: 3}, o.counts)
}

func TestAdmitCreations_WindowsConfiguredDuringPreparation(t *testing.T) {
	f := newAdmissionFixture(t, "")
	f.source(t, "src", admissionDefaultSource)
	f.batch(t, "b1", time.Time{})
	holder := f.vm(t, "vm1", "src", "b1", false)
	candidate := f.vm(t, "vm2", "src", "b1", false)
	_, err := f.d.queue.UpdateStatusByUUID(t.Context(), holder, api.MIGRATIONSTATUS_IDLE, "running", migration.IMPORTSTAGE_BACKGROUND, nil)
	require.NoError(t, err)

	state, err := f.d.queueHandler.GetMigrationState(t.Context(), api.BATCHSTATUS_RUNNING, api.MIGRATIONSTATUS_WAITING)
	require.NoError(t, err)
	require.Empty(t, state["b1"].Windows)

	// During the preparation a window with room for one VM is added, and the other VM takes it.
	start := time.Now().UTC().Add(time.Hour)
	_, err = f.d.window.Create(t.Context(), migration.Window{Name: "w", Batch: "b1", Start: start, End: start.Add(time.Hour), Config: api.MigrationWindowConfig{Capacity: 1}})
	require.NoError(t, err)
	name := "w"
	_, err = f.d.queue.UpdateStatusByUUID(t.Context(), holder, api.MIGRATIONSTATUS_IDLE, "running", migration.IMPORTSTAGE_BACKGROUND, &name)
	require.NoError(t, err)

	require.NoError(t, f.admitState(t, state))
	f.requireStatus(t, api.MIGRATIONSTATUS_WAITING, candidate)
	require.Equal(t, migration.CreationWaitMessage("no migration window is available"), f.entry(t, candidate).MigrationStatusMessage)
}

func TestAdmitCreations_CreationGetsTheWrittenEntry(t *testing.T) {
	f := newAdmissionFixture(t, "")
	f.source(t, "src", admissionDefaultSource)
	f.batch(t, "b1", time.Time{})
	id := f.vm(t, "vm1", "src", "b1", true)

	state, err := f.admit(t)
	require.NoError(t, err)
	q := state["b1"].QueueEntries[id]
	require.Equal(t, api.MIGRATIONSTATUS_CREATING, q.MigrationStatus)
	require.Equal(t, "Creating target instance definition", q.MigrationStatusMessage)
}

func TestMeasureAdmission(t *testing.T) {
	if os.Getenv("MMV2_MEASURE_ADMISSION") != "1" {
		t.Skip("Set MMV2_MEASURE_ADMISSION=1 on the build VM")
	}

	for _, name := range []string{"B1", "B3", "B4", "B5", "B8", "B9", "B11", "B12"} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			f := newAdmissionFixture(t, "")
			source := admissionDefaultSource
			var rules []api.BatchConstraint
			var windows migration.Windows
			want := admissionCounts{scans: 1, windows: 1, instances: 1, creations: 400}
			switch name {
			case "B3":
				now := time.Now()
				windows = migration.Windows{admissionSlot("open", now.Add(-time.Minute), 1), admissionSlot("next", now.Add(15*time.Minute), 0)}
			case "B4":
				rules = admissionRules(1)
				want.creations, want.waits = 1, 399
			case "B5":
				rules = admissionRules(400)
			case "B8", "B9":
				want.creations, want.cursorGets = 1, 399
				if name == "B8" {
					want.complete = 399
				}

			case "B11":
				rules = admissionRules(0)
				want.creations = 1
			case "B12":
				source = admissionNoLimitSource
				want.scans, want.windows = 0, 0
			}

			f.source(t, "src", source)
			f.windowBatch(t, "x", rules, windows, 0)

			// Every disk is in a pool: the storage gate reads its pools in every pass.
			var poolReads atomic.Int64
			f.poolRead(t, func(tgtName string, pool string) migration.PoolSpace {
				poolReads.Add(1)
				return migration.PoolSpace{Target: tgtName, Pool: pool, Driver: "lvmcluster", Shared: true, Status: migration.CapacityRead, Members: []migration.PoolMemberSpace{{Total: 1 << 50}}}
			})

			for i := range 400 {
				vm := fmt.Sprintf("vm%d", i)
				warm := (name == "B8" || name == "B9") && i < 399
				id := f.vm(t, vm, "src", "x", warm || name == "B12")
				f.placeDisk(t, id, vm)
				if warm {
					f.warm(t, id, vm+"_disk", "COMPLETE", "", name == "B9")
				} else if name == "B11" && i < 399 {
					f.status(t, id, api.MIGRATIONSTATUS_CREATING, migration.IMPORTSTAGE_BACKGROUND, nil)
				}
			}

			o := f.observeForecast(uuid.Nil)
			var samples []time.Duration
			var counts admissionCounts
			for pass := range 35 {
				if name != "B11" {
					_, err := f.d.db.DB.ExecContext(ctx, `UPDATE queue SET migration_status = ?, migration_status_message = 'queued',
cursor_generation = '', cursor_seq = 0 WHERE migration_status IN (?, ?)`, api.MIGRATIONSTATUS_WAITING, api.MIGRATIONSTATUS_WAITING, api.MIGRATIONSTATUS_CREATING)
					require.NoError(t, err)
				}

				_, err := f.d.db.DB.ExecContext(ctx, "UPDATE queue SET source_host_read_at = ?", time.Now().UTC())
				require.NoError(t, err)
				state, err := f.d.queueHandler.GetMigrationState(ctx, api.BATCHSTATUS_RUNNING, api.MIGRATIONSTATUS_WAITING)
				require.NoError(t, err)
				o.counts = admissionCounts{}
				start := time.Now()
				owners, err := f.d.admitCreations(ctx, state)
				elapsed := time.Since(start)
				require.NoError(t, err)
				for id, owner := range owners {
					f.d.owners.Release(owner)
					f.d.target.RemoveCreation("tgt")
					if name == "B11" {
						_, err := o.QueueService.UpdateStatusByUUID(ctx, id, api.MIGRATIONSTATUS_WAITING, "queued", migration.IMPORTSTAGE_BACKGROUND, nil)
						require.NoError(t, err)
					}
				}

				require.Equal(t, len(owners), o.counts.creations)
				if pass == 0 {
					counts = o.counts
				}

				require.Equal(t, counts, o.counts)
				if pass >= 5 {
					samples = append(samples, elapsed)
				}
			}

			// One pool on one target: the storage gate reads it once in each of the 35 passes.
			require.Equal(t, int64(35), poolReads.Load())
			slices.Sort(samples)
			t.Logf("median=%v p95=%v max=%v counts=%+v", (samples[14]+samples[15])/2, samples[28], samples[29], counts)
			// The integration base uses the generic resolver for waiting final-only workers.
			if counts.generic == 0 {
				require.Equal(t, want, counts)
			}

			require.LessOrEqual(t, samples[28], time.Second)
		})
	}
}

func TestAdmitCreations_ReplacedEntryIsNotCreated(t *testing.T) {
	f := newAdmissionFixture(t, "")
	f.source(t, "src", admissionDefaultSource)
	f.batch(t, "b1", time.Time{})
	f.batch(t, "b2", time.Time{})
	id := f.vm(t, "vm1", "src", "b1", true)

	state, err := f.d.queueHandler.GetMigrationState(t.Context(), api.BATCHSTATUS_RUNNING, api.MIGRATIONSTATUS_WAITING)
	require.NoError(t, err)

	// During the preparation the entry is deleted and the instance is queued again in another batch.
	old := f.entry(t, id)
	require.NoError(t, f.d.queue.DeleteByUUID(t.Context(), id))
	_, err = f.d.queue.CreateEntry(t.Context(), migration.QueueEntry{
		InstanceUUID:           id,
		BatchName:              "b2",
		MigrationStatus:        api.MIGRATIONSTATUS_WAITING,
		MigrationStatusMessage: "queued",
		SecretToken:            uuid.New(),
		ImportStage:            migration.IMPORTSTAGE_BACKGROUND,
		Placement:              api.Placement{TargetName: "tgt", TargetProject: "default", StoragePools: map[string]string{"root": "default"}, Networks: map[string]api.NetworkPlacement{}},
	})
	require.NoError(t, err)

	require.NoError(t, f.admitState(t, state))
	replacement := f.entry(t, id)
	require.NotEqual(t, old.ID, replacement.ID)
	require.Equal(t, api.MIGRATIONSTATUS_WAITING, replacement.MigrationStatus)
	require.Empty(t, state["b1"].Instances)
	require.Zero(t, f.d.target.GetCachedCreations("tgt"))
}
