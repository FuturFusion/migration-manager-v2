package api

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"net/http"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	incusAPI "github.com/lxc/incus/v7/shared/api"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/internal/target"
	"github.com/FuturFusion/migration-manager/internal/util"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// holdSource answers the final inventory with its VMs of the asked source and its warnings, and records the requested
// source IDs and every source VM start.
type holdSource struct {
	mu         sync.Mutex
	vms        migration.Instances
	warnings   migration.Warnings
	err        error
	powerOnErr error
	requested  [][]string
	powerOns   []uuid.UUID
}

func useHoldSource(t *testing.T, s *holdSource) {
	t.Helper()

	original := source.NewVMSource
	t.Cleanup(func() { source.NewVMSource = original })
	source.NewVMSource = func(apiSrc api.Source) (source.Source, error) {
		return &source.SourceMock{
			TimeoutFunc:    func() time.Duration { return time.Second },
			ConnectFunc:    func(context.Context) error { return nil },
			DisconnectFunc: func(context.Context) error { return nil },
			GetAllVMsFunc: func(_ context.Context, ids ...string) (migration.Instances, migration.Networks, migration.Warnings, error) {
				s.mu.Lock()
				defer s.mu.Unlock()

				s.requested = append(s.requested, slices.Clone(ids))
				if s.err != nil {
					return nil, nil, s.warnings, s.err
				}

				vms := slices.DeleteFunc(slices.Clone(s.vms), func(vm migration.Instance) bool { return vm.Source != apiSrc.Name })
				return vms, nil, s.warnings, nil
			},
			PowerOnVMFunc: func(_ context.Context, id uuid.UUID) error {
				s.mu.Lock()
				defer s.mu.Unlock()

				s.powerOns = append(s.powerOns, id)
				return s.powerOnErr
			},
		}, nil
	}
}

// holdTarget records each inspection, configuration and start of the configuration of a target VM, by VM name.
type holdTarget struct {
	mu         sync.Mutex
	vms        map[string]*incusAPI.Instance
	detailsErr error
	calls      []string
}

func (h *holdTarget) record(call string) {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.calls = append(h.calls, call)
}

func useHoldTarget(t *testing.T, f *watchdogFixture, h *holdTarget) {
	t.Helper()

	original := target.NewTarget
	t.Cleanup(func() { target.NewTarget = original })
	target.NewTarget = func(api.Target) (target.Target, error) {
		return &target.TargetMock{
			TimeoutFunc:    func() time.Duration { return time.Second },
			GetNameFunc:    func() string { return "tgt" },
			ConnectFunc:    func(context.Context) error { return nil },
			DisconnectFunc: func(context.Context) error { return nil },
			SetProjectFunc: func(string) error { return nil },
			GetDetailsFunc: func(context.Context) (*target.IncusDetails, error) {
				if h.detailsErr != nil {
					return nil, h.detailsErr
				}

				return f.details, nil
			},
			GetInstanceFunc: func(name string) (*incusAPI.Instance, string, error) {
				h.record("inspect " + name)
				vm, ok := h.vms[name]
				if !ok {
					return nil, "", incusAPI.StatusErrorf(http.StatusNotFound, "Instance not found")
				}

				return vm, "", nil
			},
			// The real setter starts the VM only with a running placement (internal/target/incus.go).
			SetPostMigrationVMConfigFunc: func(_ context.Context, inst migration.Instance, q migration.QueueEntry) error {
				h.record("set " + inst.GetName())
				if q.Placement.Running {
					h.record("start " + inst.GetName())
				}

				return nil
			},
		}, nil
	}
}

// holdFixture moves vm1 and vm2 to WORKER_DONE (vm1 with the given start decision) with owned worker targets, and
// returns the fixture, the target and the source IDs of vm1 and vm2.
func holdFixture(t *testing.T, vm1Running bool) (*watchdogFixture, *holdTarget, string, string) {
	t.Helper()

	f, state := finishedEntries(t, true, 2)
	f.setEntry(t, f.vm1, api.MIGRATIONSTATUS_WORKER_DONE, migration.IMPORTSTAGE_COMPLETE, vm1Running)
	inst1, inst2 := state["b1"].Instances[f.vm1], state["b1"].Instances[f.vm2]
	h := &holdTarget{vms: map[string]*incusAPI.Instance{
		inst1.GetName(): workerTargetVM(t, f, f.vm1, inst1),
		inst2.GetName(): workerTargetVM(t, f, f.vm2, inst2),
	}}
	useHoldTarget(t, f, h)
	return f, h, inst1.Properties.SourceSpecificID, inst2.Properties.SourceSpecificID
}

// captureLog sends the default logger to a buffer for the test.
func captureLog(t *testing.T) *bytes.Buffer {
	t.Helper()

	var buf bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return &buf
}

// countingQueue counts the direct entry writes, and can refuse them for chosen entries.
type countingQueue struct {
	migration.QueueService
	mu      sync.Mutex
	refuse  map[uuid.UUID]bool
	updates map[uuid.UUID]int
}

func (q *countingQueue) Update(ctx context.Context, entry *migration.QueueEntry) error {
	q.mu.Lock()
	q.updates[entry.InstanceUUID]++
	refused := q.refuse[entry.InstanceUUID]
	q.mu.Unlock()
	if refused {
		return errors.New("entry write refused")
	}

	return q.QueueService.Update(ctx, entry)
}

// A VM that the final fetch does not return waits in WORKER_DONE with the hold message: it is neither inspected nor
// configured nor started, whatever its start decision, and nothing else of its entry changes. Its sibling finishes.
func TestFinalizeMissingSourceVMWaits(t *testing.T) {
	for _, running := range []bool{true, false} {
		t.Run(map[bool]string{true: "running placement", false: "stopped placement"}[running], func(t *testing.T) {
			f, h, id1, id2 := holdFixture(t, running)
			src := &holdSource{vms: migration.Instances{stopped(runningState(t, f), f.vm2)}}
			useHoldSource(t, src)
			before := storedEntry(t, f, f.vm1)

			require.NoError(t, f.d.finalizeCompleteInstances(t.Context()))

			got := storedEntry(t, f, f.vm1)
			require.Equal(t, finalCheckHoldMessage, got.MigrationStatusMessage)
			before.MigrationStatusMessage = got.MigrationStatusMessage
			require.Equal(t, before, got)
			require.Equal(t, api.MIGRATIONSTATUS_FINISHED, storedEntry(t, f, f.vm2).MigrationStatus)
			require.Equal(t, []string{"inspect vm2", "set vm2", "start vm2"}, h.calls)
			require.Len(t, src.requested, 1)
			require.ElementsMatch(t, []string{id1, id2}, src.requested[0])
			require.Empty(t, src.powerOns)
			require.Zero(t, f.d.instance.GetPostMigrationRetries(f.vm1))
			require.Zero(t, f.d.owners.Len())
		})
	}
}

// A VM whose read fails with a warning type is absent with a warning: it waits as an omitted VM does. The warning is
// logged by type and count, never with its text. A VM that is returned with a warning is not held.
func TestFinalizeSourceWarningWaits(t *testing.T) {
	const marker = "marker-172-private"
	t.Run("not returned", func(t *testing.T) {
		f, h, _, _ := holdFixture(t, true)
		logs := captureLog(t)
		inst1 := storedRecord(t, f, f.vm1)
		src := &holdSource{
			vms:      migration.Instances{stopped(runningState(t, f), f.vm2)},
			warnings: migration.Warnings{migration.NewSyncWarning(api.InstanceImportFailed, inst1.Source, "Failed to fetch VMware properties for VM "+marker)},
		}

		useHoldSource(t, src)
		require.NoError(t, f.d.finalizeCompleteInstances(t.Context()))
		got := storedEntry(t, f, f.vm1)
		require.Equal(t, api.MIGRATIONSTATUS_WORKER_DONE, got.MigrationStatus)
		require.Equal(t, finalCheckHoldMessage, got.MigrationStatusMessage)
		require.Equal(t, []string{"inspect vm2", "set vm2", "start vm2"}, h.calls)
		require.Contains(t, logs.String(), "The final source check returned warnings")
		require.Contains(t, logs.String(), string(api.InstanceImportFailed))
		require.Contains(t, logs.String(), f.vm1.String())
		require.NotContains(t, logs.String(), marker)
		require.NotContains(t, got.MigrationStatusMessage, marker)
	})

	t.Run("returned with a warning", func(t *testing.T) {
		f, h, _, _ := holdFixture(t, true)
		state := runningState(t, f)
		src := &holdSource{
			vms:      migration.Instances{stopped(state, f.vm1), stopped(state, f.vm2)},
			warnings: migration.Warnings{migration.NewSyncWarning(api.InstanceCannotMigrate, state["b1"].Instances[f.vm1].Source, "cannot migrate")},
		}

		useHoldSource(t, src)
		require.NoError(t, f.d.finalizeCompleteInstances(t.Context()))
		require.Equal(t, api.MIGRATIONSTATUS_FINISHED, storedEntry(t, f, f.vm1).MigrationStatus)
		require.ElementsMatch(t, []string{"inspect vm1", "set vm1", "start vm1", "inspect vm2", "set vm2", "start vm2"}, h.calls)
	})
}

// The hold message is written once; a later pass that reads the VM again decides about it as usual, and a verified
// entry that still waits for another reason shows the pending message instead of the hold message.
func TestFinalChecksMissingSourceWritesOnceAndRecovers(t *testing.T) {
	for _, tc := range []struct {
		name        string
		running     bool
		unreachable bool
		wantStatus  api.MigrationStatusType
		wantMessage string
		wantCalls   []string
	}{
		{name: "returned stopped", wantStatus: api.MIGRATIONSTATUS_FINISHED, wantMessage: string(api.MIGRATIONSTATUS_FINISHED), wantCalls: []string{"inspect vm1", "set vm1", "start vm1"}},
		{name: "returned running", running: true, wantStatus: api.MIGRATIONSTATUS_ERROR, wantMessage: finalRunningMessage},
		{name: "target unreachable", unreachable: true, wantStatus: api.MIGRATIONSTATUS_WORKER_DONE, wantMessage: finalCheckRecoveredMessage},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, h, _, _ := holdFixture(t, true)
			f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, migration.IMPORTSTAGE_BACKGROUND, true)
			queue := &countingQueue{QueueService: f.d.queue, updates: map[uuid.UUID]int{}}
			f.d.queue = queue
			src := &holdSource{}
			useHoldSource(t, src)

			// Pass 1: one write of the hold message. Pass 2: no write.
			require.NoError(t, f.d.finalizeCompleteInstances(t.Context()))
			require.Equal(t, "The final source check could not verify this VM. Target cutover is on hold. The manager checks again automatically. Check the VM and source inventory access. If the VM was deleted, moved or re-registered, verify both VMs before canceling. Cancellation or a migration-window reset may restart the source VM.", storedEntry(t, f, f.vm1).MigrationStatusMessage)
			require.Equal(t, 1, queue.updates[f.vm1])
			require.NoError(t, f.d.finalizeCompleteInstances(t.Context()))
			require.Equal(t, 1, queue.updates[f.vm1])
			require.Len(t, src.requested, 2)
			require.Empty(t, h.calls)

			// Pass 3: the VM is read again.
			inst := stopped(runningState(t, f), f.vm1)
			inst.Properties.Running = tc.running
			src.mu.Lock()
			src.vms = migration.Instances{inst}
			src.mu.Unlock()
			if tc.unreachable {
				h.detailsErr = errors.New("target down")
			}

			require.NoError(t, f.d.finalizeCompleteInstances(t.Context()))
			require.Equal(t, 2, queue.updates[f.vm1])
			got := storedEntry(t, f, f.vm1)
			require.Equal(t, tc.wantStatus, got.MigrationStatus)
			require.Equal(t, tc.wantMessage, got.MigrationStatusMessage)
			require.Equal(t, tc.wantCalls, h.calls)
			require.Empty(t, src.powerOns)
		})
	}
}

// A refused message write changes no decision: the entry still waits, its sibling finishes, and a later pass writes.
func TestFinalizeMissingSourceMessageWriteFailureIsIsolated(t *testing.T) {
	f, h, _, _ := holdFixture(t, true)
	queue := &countingQueue{QueueService: f.d.queue, refuse: map[uuid.UUID]bool{f.vm1: true}, updates: map[uuid.UUID]int{}}
	f.d.queue = queue
	before := storedEntry(t, f, f.vm1)
	src := &holdSource{vms: migration.Instances{stopped(runningState(t, f), f.vm2)}}
	useHoldSource(t, src)

	require.NoError(t, f.d.finalizeCompleteInstances(t.Context()))
	require.Equal(t, 1, queue.updates[f.vm1])
	require.Equal(t, before, storedEntry(t, f, f.vm1))
	require.Equal(t, api.MIGRATIONSTATUS_FINISHED, storedEntry(t, f, f.vm2).MigrationStatus)
	require.Equal(t, []string{"inspect vm2", "set vm2", "start vm2"}, h.calls)
	require.Zero(t, f.d.owners.Len())

	queue.mu.Lock()
	queue.refuse = nil
	queue.mu.Unlock()
	require.NoError(t, f.d.finalizeCompleteInstances(t.Context()))
	require.Equal(t, finalCheckHoldMessage, storedEntry(t, f, f.vm1).MigrationStatusMessage)
	require.Equal(t, []string{"inspect vm2", "set vm2", "start vm2"}, h.calls)
}

// The message write touches only the entry that the pass read, with the message that the pass read.
func TestSetFinalCheckMessageGuards(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(q *migration.QueueEntry)
	}{
		{name: "row ID", change: func(q *migration.QueueEntry) { q.ID++ }},
		{name: "batch", change: func(q *migration.QueueEntry) { q.BatchName = "b2" }},
		{name: "power check", change: func(q *migration.QueueEntry) { q.FinalPowerCheckPending = true }},
		{name: "restore", change: func(q *migration.QueueEntry) { q.FinalRestoreSuppressed = true }},
		{name: "token", change: func(q *migration.QueueEntry) { q.SecretToken = uuid.New() }},
		{name: "status", change: func(q *migration.QueueEntry) { q.MigrationStatus = api.MIGRATIONSTATUS_CONFLICT }},
		{name: "stage", change: func(q *migration.QueueEntry) { q.ImportStage = migration.IMPORTSTAGE_FINAL }},
		{name: "window", change: func(q *migration.QueueEntry) { q.MigrationWindowName = sql.NullString{String: "other", Valid: true} }},
		{name: "recovery claim", change: func(q *migration.QueueEntry) {
			q.WorkerRecoverySince = sql.NullTime{Time: time.Now().UTC(), Valid: true}
		}},
		{name: "message", change: func(q *migration.QueueEntry) { q.MigrationStatusMessage = "changed" }},
		{name: "placement", change: func(q *migration.QueueEntry) { q.Placement.TargetProject = "other" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, _, _, _ := holdFixture(t, true)
			before := storedEntry(t, f, f.vm1)
			snapshot := before
			tc.change(&snapshot)
			queue := &countingQueue{QueueService: f.d.queue, updates: map[uuid.UUID]int{}}
			f.d.queue = queue
			stored, err := f.d.setFinalCheckMessage(t.Context(), snapshot, finalCheckHoldMessage)
			require.ErrorIs(t, err, migration.ErrOperationNotPermitted)
			require.Nil(t, stored)
			require.Empty(t, queue.updates)
			require.Equal(t, before, storedEntry(t, f, f.vm1))
		})
	}

	t.Run("matching active recovery claim", func(t *testing.T) {
		f, _, _, _ := holdFixture(t, true)
		q := f.entry(t, f.vm1)
		q.WorkerRecoverySince = sql.NullTime{Time: time.Now().UTC(), Valid: true}
		require.NoError(t, f.d.queue.Update(t.Context(), q))
		before := storedEntry(t, f, f.vm1)
		stored, err := f.d.setFinalCheckMessage(t.Context(), before, finalCheckHoldMessage)
		require.ErrorIs(t, err, migration.ErrOperationNotPermitted)
		require.Nil(t, stored)
		require.Equal(t, before, storedEntry(t, f, f.vm1))
	})

	t.Run("matching status outside WORKER_DONE", func(t *testing.T) {
		f, _, _, _ := holdFixture(t, true)
		f.setEntry(t, f.vm1, api.MIGRATIONSTATUS_POST_IMPORT, migration.IMPORTSTAGE_COMPLETE, true)
		before := storedEntry(t, f, f.vm1)
		stored, err := f.d.setFinalCheckMessage(t.Context(), before, finalCheckHoldMessage)
		require.ErrorIs(t, err, migration.ErrOperationNotPermitted)
		require.Nil(t, stored)
		require.Equal(t, before, storedEntry(t, f, f.vm1))
	})

	t.Run("unchanged", func(t *testing.T) {
		f, _, _, _ := holdFixture(t, true)
		snapshot := storedEntry(t, f, f.vm1)
		stored, err := f.d.setFinalCheckMessage(t.Context(), snapshot, finalCheckHoldMessage)
		require.NoError(t, err)
		require.Equal(t, finalCheckHoldMessage, stored.MigrationStatusMessage)
		snapshot.MigrationStatusMessage = finalCheckHoldMessage
		require.Equal(t, snapshot, storedEntry(t, f, f.vm1))
	})
}

// A returned VM verifies exactly one requested entry: the only entry of its key, or the only one with its UUID.
func TestFinalCheckCandidate(t *testing.T) {
	a, b, c := uuid.New(), uuid.New(), uuid.New()
	for _, tc := range []struct {
		name     string
		entries  []uuid.UUID
		returned uuid.UUID
		count    int
		want     uuid.UUID
		ok       bool
	}{
		{name: "single entry", entries: []uuid.UUID{a}, returned: a, count: 1, want: a, ok: true},
		{name: "single entry, changed UUID", entries: []uuid.UUID{a}, returned: c, count: 1, want: a, ok: true},
		{name: "no entry", returned: a, count: 1},
		{name: "duplicate key, exact UUID", entries: []uuid.UUID{a, b}, returned: b, count: 1, want: b, ok: true},
		{name: "duplicate key, no exact UUID", entries: []uuid.UUID{a, b}, returned: c, count: 1},
		{name: "returned twice", entries: []uuid.UUID{a}, returned: a, count: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := finalCheckCandidate(tc.entries, tc.returned, tc.count)
			require.Equal(t, tc.ok, ok)
			require.Equal(t, tc.want, got)
		})
	}
}

// Two entries with the same source ID: the returned VM verifies only the entry with its UUID; a VM with neither UUID
// verifies none. An entry with an empty source ID waits, and the fetch stays filtered. A missing VM waits also with
// forced conflict resolution.
func TestFinalChecksMissingSourceIdentity(t *testing.T) {
	sameKey := func(t *testing.T, f *watchdogFixture) {
		t.Helper()

		inst2 := storedRecord(t, f, f.vm2)
		inst2.Properties.SourceSpecificID = storedRecord(t, f, f.vm1).Properties.SourceSpecificID
		require.NoError(t, f.d.instance.Update(t.Context(), &inst2, true))
	}

	t.Run("same ID on two sources", func(t *testing.T) {
		f, _, _, _ := holdFixture(t, true)
		inst2 := storedRecord(t, f, f.vm2)
		inst2.Source = createInventorySource(t, f.d, "src2").Name
		inst2.Properties.SourceSpecificID = storedRecord(t, f, f.vm1).Properties.SourceSpecificID
		require.NoError(t, f.d.instance.Update(t.Context(), &inst2, true))
		state := runningState(t, f)

		// Only the VM of the second source comes back: it verifies only its own entry.
		useHoldSource(t, &holdSource{vms: migration.Instances{stopped(state, f.vm2)}})
		require.NoError(t, f.d.finalSourceAndTargetChecks(t.Context(), state))
		require.False(t, inPass(state, f.vm1))
		require.True(t, inPass(state, f.vm2))
		require.Equal(t, finalCheckHoldMessage, storedEntry(t, f, f.vm1).MigrationStatusMessage)

		// Both sources return the same ID. Only the second VM has changed UUID.
		state = runningState(t, f)
		other := stopped(state, f.vm2)
		other.UUID = uuid.New()
		other.Properties.UUID = other.UUID
		useHoldSource(t, &holdSource{vms: migration.Instances{stopped(state, f.vm1), other}})
		require.NoError(t, f.d.finalSourceAndTargetChecks(t.Context(), state))
		require.True(t, inPass(state, f.vm1))
		require.Equal(t, "Final migration checks pending.", state["b1"].QueueEntries[f.vm1].MigrationStatusMessage)
		q := storedEntry(t, f, f.vm2)
		require.Equal(t, api.MIGRATIONSTATUS_ERROR, q.MigrationStatus)
		require.Contains(t, q.MigrationStatusMessage, "Instance source UUID has changed")
	})

	t.Run("duplicate key, exact UUID", func(t *testing.T) {
		f, _, _, _ := holdFixture(t, true)
		sameKey(t, f)
		state := runningState(t, f)
		useHoldSource(t, &holdSource{vms: migration.Instances{stopped(state, f.vm1)}})
		require.NoError(t, f.d.finalSourceAndTargetChecks(t.Context(), state))
		require.True(t, inPass(state, f.vm1))
		require.False(t, inPass(state, f.vm2))
		require.Equal(t, finalCheckHoldMessage, storedEntry(t, f, f.vm2).MigrationStatusMessage)
	})

	t.Run("duplicate key, no exact UUID", func(t *testing.T) {
		f, _, _, _ := holdFixture(t, true)
		sameKey(t, f)
		state := runningState(t, f)
		require.True(t, inPass(state, f.vm1))
		require.True(t, inPass(state, f.vm2))
		other := stopped(state, f.vm1)
		other.UUID = uuid.New()
		other.Properties.UUID = other.UUID
		useHoldSource(t, &holdSource{vms: migration.Instances{other}})
		require.NoError(t, f.d.finalSourceAndTargetChecks(t.Context(), state))
		require.False(t, inPass(state, f.vm1))
		require.False(t, inPass(state, f.vm2))
		for _, id := range []uuid.UUID{f.vm1, f.vm2} {
			q := storedEntry(t, f, id)
			require.Equal(t, api.MIGRATIONSTATUS_WORKER_DONE, q.MigrationStatus)
			require.Equal(t, finalCheckHoldMessage, q.MigrationStatusMessage)
		}
	})

	t.Run("source returned VM twice", func(t *testing.T) {
		f, h, _, _ := holdFixture(t, true)
		state := runningState(t, f)
		vm := stopped(state, f.vm1)
		useHoldSource(t, &holdSource{vms: migration.Instances{vm, vm, stopped(state, f.vm2)}})
		require.NoError(t, f.d.finalizeCompleteInstances(t.Context()))
		require.Equal(t, finalCheckHoldMessage, storedEntry(t, f, f.vm1).MigrationStatusMessage)
		require.Equal(t, api.MIGRATIONSTATUS_WORKER_DONE, storedEntry(t, f, f.vm1).MigrationStatus)
		require.Equal(t, []string{"inspect vm2", "set vm2", "start vm2"}, h.calls)
	})

	t.Run("empty source ID", func(t *testing.T) {
		f, _, _, id2 := holdFixture(t, true)
		inst1 := storedRecord(t, f, f.vm1)
		inst1.Properties.SourceSpecificID = ""
		require.NoError(t, f.d.instance.Update(t.Context(), &inst1, true))
		state := runningState(t, f)
		returned := stopped(state, f.vm1)
		src := &holdSource{vms: migration.Instances{returned, stopped(state, f.vm2)}}
		useHoldSource(t, src)
		require.NoError(t, f.d.finalSourceAndTargetChecks(t.Context(), state))
		require.False(t, inPass(state, f.vm1))
		require.Equal(t, finalCheckHoldMessage, storedEntry(t, f, f.vm1).MigrationStatusMessage)
		require.True(t, inPass(state, f.vm2))
		require.ElementsMatch(t, []string{"", id2}, src.requested[0])
	})

	t.Run("forced conflict resolution", func(t *testing.T) {
		f, _, id1, _ := holdFixture(t, true)
		f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_FINAL_IMPORT, migration.IMPORTSTAGE_FINAL, true)
		before := storedEntry(t, f, f.vm2)
		state, err := f.d.queueHandler.GetMigrationState(t.Context(), api.BATCHSTATUS_RUNNING, api.MIGRATIONSTATUS_WORKER_DONE, api.MIGRATIONSTATUS_FINAL_IMPORT)
		require.NoError(t, err)
		b1 := state["b1"]
		b1.Batch.Defaults.ForceConflictResolution = true
		state["b1"] = b1
		src := &holdSource{}
		useHoldSource(t, src)
		require.NoError(t, f.d.finalSourceAndTargetChecks(t.Context(), state))
		require.False(t, inPass(state, f.vm1))
		require.Equal(t, finalCheckHoldMessage, storedEntry(t, f, f.vm1).MigrationStatusMessage)
		require.True(t, inPass(state, f.vm2))
		require.Equal(t, [][]string{{id1}}, src.requested)
		require.Equal(t, before, storedEntry(t, f, f.vm2))
		require.Equal(t, before, state["b1"].QueueEntries[f.vm2])
	})
}

// A missing VM whose window ended is reset by the caller and never configured; a failed source restore keeps it
// waiting with the hold message. Without the caller's reset decision, an ended window does not let it through.
func TestFinalizeMissingSourcePreservesDeadlineReset(t *testing.T) {
	expired := func(t *testing.T) *watchdogFixture {
		t.Helper()

		f := newWatchdogFixture(t)
		f.expiredFinalImport(t, true)
		f.setEntry(t, f.vm2, api.MIGRATIONSTATUS_WORKER_DONE, migration.IMPORTSTAGE_COMPLETE, true)
		owner, err := f.entry(t, f.vm2).OwnerID()
		require.NoError(t, err)
		f.vm.owner = owner
		f.vm.devices = map[string]map[string]string{util.WorkerDevice("x86_64"): {"type": "disk"}}
		return f
	}

	t.Run("reset", func(t *testing.T) {
		f := expired(t)
		src := &holdSource{}
		useHoldSource(t, src)
		require.NoError(t, f.d.finalizeCompleteInstances(t.Context()))
		q := f.entry(t, f.vm2)
		require.Equal(t, api.MIGRATIONSTATUS_WAITING, q.MigrationStatus)
		require.Equal(t, migration.IMPORTSTAGE_BACKGROUND, q.ImportStage)
		require.False(t, q.MigrationWindowName.Valid)
		require.Equal(t, []uuid.UUID{f.vm2}, src.powerOns)
		require.Zero(t, f.vm.starts)
		require.Zero(t, f.d.owners.Len())
	})

	t.Run("failed restore", func(t *testing.T) {
		f := expired(t)
		src := &holdSource{powerOnErr: errors.New("power on failed")}
		useHoldSource(t, src)
		require.NoError(t, f.d.finalizeCompleteInstances(t.Context()))
		q := f.entry(t, f.vm2)
		require.Equal(t, api.MIGRATIONSTATUS_WORKER_DONE, q.MigrationStatus)
		require.Equal(t, finalCheckHoldMessage, q.MigrationStatusMessage)
		require.Equal(t, []uuid.UUID{f.vm2}, src.powerOns)
		require.Zero(t, f.vm.starts)
		require.Zero(t, f.d.owners.Len())
	})

	t.Run("ended without the reset decision", func(t *testing.T) {
		f := expired(t)
		useHoldSource(t, &holdSource{})
		state, err := f.d.queueHandler.GetMigrationState(t.Context(), api.BATCHSTATUS_RUNNING, api.MIGRATIONSTATUS_WORKER_DONE)
		require.NoError(t, err)
		require.True(t, inPass(state, f.vm2))
		require.True(t, state["b1"].Windows["night"].Ended())
		require.NoError(t, f.d.finalSourceAndTargetChecks(t.Context(), state))
		require.False(t, inPass(state, f.vm2))
		q := storedEntry(t, f, f.vm2)
		require.Equal(t, api.MIGRATIONSTATUS_WORKER_DONE, q.MigrationStatus)
		require.Equal(t, finalCheckHoldMessage, q.MigrationStatusMessage)
	})
}

// A failed fetch still fails the whole call, with no hold message.
func TestFinalChecksSourceFetchErrorStillPropagates(t *testing.T) {
	f, h, _, _ := holdFixture(t, true)
	failed := errors.New("inventory failed")
	logs := captureLog(t)
	warning := migration.NewSyncWarning(api.InstanceImportFailed, "src", "marker-172-private")
	useHoldSource(t, &holdSource{err: failed, warnings: migration.Warnings{warning, warning}})
	queue := &countingQueue{QueueService: f.d.queue, updates: map[uuid.UUID]int{}}
	f.d.queue = queue
	before := storedEntry(t, f, f.vm1)
	require.ErrorIs(t, f.d.finalizeCompleteInstances(t.Context()), failed)
	require.Empty(t, queue.updates)
	require.Contains(t, logs.String(), string(api.InstanceImportFailed))
	require.Contains(t, logs.String(), "messages=2")
	require.NotContains(t, logs.String(), "marker-172-private")
	require.Equal(t, before, storedEntry(t, f, f.vm1))
	require.Empty(t, h.calls)
}
