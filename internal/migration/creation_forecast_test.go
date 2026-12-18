package migration_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	incusAPI "github.com/lxc/incus/v7/shared/api"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal"
	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/migration/repo/mock"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// forecastFixture supplies the same initial state to dispatch and forecast construction.
type forecastFixture struct {
	entries   migration.QueueEntries
	instances migration.Instances
	sources   map[string]string
	targets   map[string]string
	syncLimit map[string]int
	windows   migration.Windows

	configs          map[string]api.BatchConfig
	batchWindows     map[string]migration.Windows
	constraints      []api.BatchConstraint
	batchConstraints map[string][]api.BatchConstraint
	queueReads       int
	batchStateReads  int
	instanceReads    int
	batchReads       int
	windowReads      int
	windowErr        error
	peerErr          error
	bulkErr          error
	cursors          migration.CursorRepo
	options          []migration.QueueServiceOption
	selected         int
	refused          bool

	// batchStatus is the status of a batch; a batch without one runs.
	batchStatus map[string]api.BatchStatusType

	// batchMarked holds the batches whose reset is not complete.
	batchMarked map[string]bool

	// queueErr fails every read of the whole queue.
	queueErr error
	updated  *migration.QueueEntry
}

// vm adds a VM with the given number of disks and its queue entry, and returns both.
func (fx *forecastFixture) vm(source string, disks int, background bool, entry migration.QueueEntry) (migration.QueueEntry, migration.Instance) {
	inst := migration.Instance{UUID: uuid.New(), Source: source, SourceType: api.SOURCETYPE_VMWARE}
	inst.Properties.Location = "/some/instance/" + inst.UUID.String()
	inst.Properties.OS = "ubuntu"
	inst.Properties.OSDescription = "Ubuntu 24.04"
	inst.Properties.BackgroundImport = background
	for i := range disks {
		inst.Properties.Disks = append(inst.Properties.Disks, api.InstancePropertiesDisk{Name: fmt.Sprintf("disk%d", i), Supported: true, BackgroundImportVerified: true})
	}

	entry.ID = int64(len(fx.entries) + 1)
	entry.InstanceUUID = inst.UUID
	if entry.BatchName == "" {
		entry.BatchName = "b1"
	}

	if entry.Placement.TargetName == "" {
		entry.Placement.TargetName = "tgt"
	}

	if entry.ImportStage == "" {
		entry.ImportStage = migration.IMPORTSTAGE_BACKGROUND
	}

	// Every queue entry has a disk library: the column defaults to vmware.
	if entry.DiskLibrary == "" {
		entry.DiskLibrary = api.DISKLIBRARY_VMWARE
	}

	if entry.MigrationStatus == "" {
		entry.MigrationStatus = api.MIGRATIONSTATUS_WAITING
	}

	fx.entries = append(fx.entries, entry)
	fx.instances = append(fx.instances, inst)
	return entry, inst
}

type forecastQueue interface {
	NewCreationForecast(context.Context) (*migration.CreationForecast, error)
	GetNextWindowConfigured(context.Context, migration.QueueEntry) (*migration.Window, bool, error)
	BeginWorkerPoll(context.Context, uuid.UUID) (migration.WorkerPoll, error)
}

// Supply individual reads on top of the bulk service mocks.
type forecastInstances struct {
	*InstanceServiceMock
	instances migration.Instances
}

func (s forecastInstances) GetByUUID(_ context.Context, id uuid.UUID) (*migration.Instance, error) {
	for _, inst := range s.instances {
		if inst.UUID == id {
			inst.Properties.Disks = slices.Clone(inst.Properties.Disks)
			return &inst, nil
		}
	}

	return nil, fmt.Errorf("missing instance %q", id)
}

type forecastSources struct {
	*SourceServiceMock
	properties map[string]string
}

func (s forecastSources) GetByName(_ context.Context, name string) (*migration.Source, error) {
	props, ok := s.properties[name]
	if !ok {
		return nil, fmt.Errorf("missing source %q", name)
	}

	return &migration.Source{Name: name, SourceType: api.SOURCETYPE_VMWARE, Properties: json.RawMessage(props)}, nil
}

type forecastTargets struct {
	*TargetServiceMock
	properties map[string]string
}

func (s forecastTargets) GetByName(_ context.Context, name string) (*migration.Target, error) {
	props, ok := s.properties[name]
	if !ok {
		return nil, fmt.Errorf("missing target %q", name)
	}

	return &migration.Target{Name: name, TargetType: api.TARGETTYPE_INCUS, Properties: json.RawMessage(props)}, nil
}

func (fx *forecastFixture) batch(name string) migration.Batch {
	constraints, ok := fx.batchConstraints[name]
	if !ok {
		constraints = fx.constraints
	}

	status, ok := fx.batchStatus[name]
	if !ok {
		status = api.BATCHSTATUS_RUNNING
	}

	return migration.Batch{
		Name:        name,
		Status:      status,
		Defaults:    api.BatchDefaults{SyncLimit: fx.syncLimit[name]},
		Config:      fx.configs[name],
		Constraints: slices.Clone(constraints),
		ResetSince:  sql.NullTime{Time: time.Now().UTC(), Valid: fx.batchMarked[name]},
	}
}

func (fx *forecastFixture) service(t *testing.T) forecastQueue {
	t.Helper()

	byState := func(entries migration.QueueEntries, batch string, statuses []api.MigrationStatusType) migration.QueueEntries {
		found := migration.QueueEntries{}
		for _, e := range entries {
			if slices.Contains(statuses, e.MigrationStatus) && (batch == "" || e.BatchName == batch) {
				found = append(found, e)
			}
		}

		return found
	}

	entries := slices.Clone(fx.entries)
	repo := &mock.QueueRepoMock{
		GetAllFunc: func(_ context.Context) (migration.QueueEntries, error) {
			fx.queueReads++
			if fx.queueErr != nil {
				return nil, fx.queueErr
			}

			return slices.Clone(entries), nil
		},
		GetAllByStateFunc: func(ctx context.Context, statuses ...api.MigrationStatusType) (migration.QueueEntries, error) {
			return byState(entries, "", statuses), nil
		},
		GetAllByBatchAndStateFunc: func(ctx context.Context, batch string, statuses ...api.MigrationStatusType) (migration.QueueEntries, error) {
			fx.batchStateReads++
			return byState(entries, batch, statuses), nil
		},
		GetByInstanceUUIDFunc: func(_ context.Context, id uuid.UUID) (*migration.QueueEntry, error) {
			for _, e := range entries {
				if e.InstanceUUID == id {
					return &e, nil
				}
			}

			return nil, fmt.Errorf("missing entry for %q", id)
		},
		UpdateFunc: func(_ context.Context, entry migration.QueueEntry) error {
			for i, e := range entries {
				if e.InstanceUUID == entry.InstanceUUID {
					entries[i] = entry
					fx.updated = &entry
					return nil
				}
			}

			return fmt.Errorf("missing entry for %q", entry.InstanceUUID)
		},
	}

	instanceSvc := &InstanceServiceMock{
		GetAllQueuedFunc: func(ctx context.Context, queue migration.QueueEntries) (migration.Instances, error) {
			fx.instanceReads++
			if fx.instanceReads == 1 && fx.bulkErr != nil {
				return nil, fx.bulkErr
			}

			if fx.instanceReads > 1 && fx.peerErr != nil {
				return nil, fx.peerErr
			}

			found := migration.Instances{}
			for _, inst := range fx.instances {
				if slices.ContainsFunc(queue, func(e migration.QueueEntry) bool { return e.InstanceUUID == inst.UUID }) {
					inst.Properties.Disks = slices.Clone(inst.Properties.Disks)
					found = append(found, inst)
				}
			}

			return found, nil
		},
	}

	sourceSvc := &SourceServiceMock{
		GetAllFunc: func(ctx context.Context, sourceTypes ...api.SourceType) (migration.Sources, error) {
			require.Equal(t, []api.SourceType{api.SOURCETYPE_VMWARE}, sourceTypes)
			sources := make(migration.Sources, 0, len(fx.sources))
			for name, props := range fx.sources {
				sources = append(sources, migration.Source{Name: name, SourceType: api.SOURCETYPE_VMWARE, Properties: json.RawMessage(props)})
			}

			return sources, nil
		},
	}

	targetSvc := &TargetServiceMock{
		GetAllFunc: func(ctx context.Context) (migration.Targets, error) {
			targets := make(migration.Targets, 0, len(fx.targets))
			for name, props := range fx.targets {
				targets = append(targets, migration.Target{Name: name, TargetType: api.TARGETTYPE_INCUS, Properties: json.RawMessage(props)})
			}

			return targets, nil
		},
	}

	batchSvc := &BatchServiceMock{
		GetAllFunc: func(ctx context.Context) (migration.Batches, error) {
			names := map[string]bool{}
			for name := range fx.syncLimit {
				names[name] = true
			}

			for name := range fx.configs {
				names[name] = true
			}

			for _, e := range entries {
				names[e.BatchName] = true
			}

			batches := make(migration.Batches, 0, len(names))
			for name := range names {
				batches = append(batches, fx.batch(name))
			}

			return batches, nil
		},
		GetByNameFunc: func(ctx context.Context, name string) (*migration.Batch, error) {
			fx.batchReads++
			batch := fx.batch(name)
			return &batch, nil
		},
	}

	windowSvc := &WindowServiceMock{
		// The poll reads the assigned window of a finished final copy (#18).
		GetByNameAndBatchFunc: func(_ context.Context, name string, batchName string) (*migration.Window, error) {
			windows, ok := fx.batchWindows[batchName]
			if !ok {
				windows = fx.windows
			}

			for _, w := range windows {
				if w.Name == name {
					return &w, nil
				}
			}

			return nil, migration.ErrNotFound
		},
		GetAllByBatchFunc: func(_ context.Context, batchName string) (migration.Windows, error) {
			fx.windowReads++
			windows, ok := fx.batchWindows[batchName]
			if !ok {
				windows = fx.windows
			}

			return slices.Clone(windows), fx.windowErr
		},
	}

	cursors := fx.cursors
	if cursors == nil {
		cursors = cursorStub{}
	}

	queueSvc := migration.NewQueueService(repo, cursors, batchSvc,
		forecastInstances{instanceSvc, fx.instances}, forecastSources{sourceSvc, fx.sources},
		forecastTargets{targetSvc, fx.targets}, windowSvc, fx.options...)
	return &queueSvc
}

func (fx *forecastFixture) build(t *testing.T) *migration.CreationForecast {
	t.Helper()

	queueSvc := fx.service(t)
	forecast, err := queueSvc.NewCreationForecast(context.Background())
	require.NoError(t, err)
	return forecast
}

// Source properties of the tests. noHostLimit turns the host dimension off.
const (
	noHostLimit    = `{"host_session_limit": -1, "host_nfc_memory_limit_mib": -1}`
	hostLimitFour  = `{"host_session_limit": 4}`
	sourceLimitTwo = `{"host_session_limit": -1, "host_nfc_memory_limit_mib": -1, "import_limit": 2}`
	hostWait       = "Waiting to create the migration worker: the ESXi host of the VM has not been read recently from the source"
)

func TestCreationForecast_CopyLimits(t *testing.T) {
	running := migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_FINAL_IMPORT, ImportStage: migration.IMPORTSTAGE_FINAL}
	creating := migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_CREATING}
	idle := migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_IDLE}

	t.Run("source import_limit counts running copies, CREATING and IDLE/BACKGROUND workers", func(t *testing.T) {
		for _, outstanding := range []migration.QueueEntry{running, creating, idle} {
			fx := &forecastFixture{sources: map[string]string{"src": sourceLimitTwo}, targets: map[string]string{"tgt": `{}`}}
			fx.vm("src", 1, true, running)
			fx.vm("src", 1, true, outstanding)
			other := creating
			other.Placement.TargetName = "tgt"
			fx.vm("other", 1, true, other)
			entry, inst := fx.vm("src", 1, true, migration.QueueEntry{})
			f := fx.build(t)
			require.True(t, f.Limited(entry, inst))
			require.Equal(t, `Waiting to create the migration worker: source "src" has no free import place (import_limit 2, worker_lookahead 0)`, f.Admit(entry, inst))
		}
	})

	t.Run("a WAITING entry holds no place, and a reservation is counted once", func(t *testing.T) {
		fx := &forecastFixture{sources: map[string]string{"src": sourceLimitTwo}, targets: map[string]string{"tgt": `{}`}}
		fx.vm("src", 1, true, running)
		first, firstInst := fx.vm("src", 1, true, migration.QueueEntry{})
		second, secondInst := fx.vm("src", 1, true, migration.QueueEntry{})
		f := fx.build(t)

		// An admission without a reservation takes nothing.
		require.Empty(t, f.Admit(first, firstInst))
		require.Empty(t, f.Admit(second, secondInst))
		f.Reserve(first, firstInst)
		require.Contains(t, f.Admit(second, secondInst), `source "src" has no free import place`)
	})

	t.Run("worker_lookahead of the target of the candidate adds spare workers", func(t *testing.T) {
		fx := &forecastFixture{sources: map[string]string{"src": sourceLimitTwo}, targets: map[string]string{"tgt": `{"worker_lookahead": 1}`, "plain": `{}`}}
		fx.vm("src", 1, true, running)
		fx.vm("src", 1, true, creating)
		entry, inst := fx.vm("src", 1, true, migration.QueueEntry{})
		plain, plainInst := fx.vm("src", 1, true, migration.QueueEntry{Placement: api.Placement{TargetName: "plain"}})
		next, nextInst := fx.vm("src", 1, true, migration.QueueEntry{})
		f := fx.build(t)
		require.Contains(t, f.Admit(plain, plainInst), "worker_lookahead 0")
		require.Empty(t, f.Admit(entry, inst))
		f.Reserve(entry, inst)
		require.Equal(t, `Waiting to create the migration worker: source "src" has no free import place (import_limit 2, worker_lookahead 1)`, f.Admit(next, nextInst))
	})

	t.Run("target import_limit", func(t *testing.T) {
		fx := &forecastFixture{sources: map[string]string{"src": noHostLimit}, targets: map[string]string{"tgt": `{"import_limit": 2}`, "roomy": `{"import_limit": 2}`, "free": `{}`}}
		fx.vm("src", 1, true, running)
		fx.vm("src", 1, true, idle)
		fx.vm("src", 1, true, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_IDLE, Placement: api.Placement{TargetName: "roomy"}})
		entry, inst := fx.vm("src", 1, true, migration.QueueEntry{})
		roomy, roomyInst := fx.vm("src", 1, true, migration.QueueEntry{Placement: api.Placement{TargetName: "roomy"}})
		free, freeInst := fx.vm("src", 1, true, migration.QueueEntry{Placement: api.Placement{TargetName: "free"}})
		f := fx.build(t)
		require.Equal(t, `Waiting to create the migration worker: target "tgt" has no free import place (import_limit 2, worker_lookahead 0)`, f.Admit(entry, inst))
		require.Empty(t, f.Admit(roomy, roomyInst))
		require.False(t, f.Limited(free, freeInst))
		require.Empty(t, f.Admit(free, freeInst))
	})

	t.Run("batch sync_limit counts background copies and background workers only", func(t *testing.T) {
		fx := &forecastFixture{sources: map[string]string{"src": noHostLimit}, targets: map[string]string{"tgt": `{}`}, syncLimit: map[string]int{"b1": 2}}

		// A final import and the worker of a VM without background import do not use the sync_limit.
		fx.vm("src", 1, true, running)
		fx.vm("src", 1, false, creating)
		fx.vm("src", 1, true, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_BACKGROUND_IMPORT})
		entry, inst := fx.vm("src", 1, true, migration.QueueEntry{})
		next, nextInst := fx.vm("src", 1, true, migration.QueueEntry{})
		finalOnly, finalOnlyInst := fx.vm("src", 1, false, migration.QueueEntry{})
		otherBatch, otherBatchInst := fx.vm("src", 1, true, migration.QueueEntry{BatchName: "b2"})
		f := fx.build(t)
		require.True(t, f.Limited(entry, inst))
		require.False(t, f.Limited(finalOnly, finalOnlyInst))
		require.False(t, f.Limited(otherBatch, otherBatchInst))
		require.Empty(t, f.Admit(entry, inst))
		f.Reserve(entry, inst)
		require.Equal(t, `Waiting to create the migration worker: batch "b1" has no free background import place (sync_limit 2, worker_lookahead 0)`, f.Admit(next, nextInst))
		require.Empty(t, f.Admit(finalOnly, finalOnlyInst))
		require.Empty(t, f.Admit(otherBatch, otherBatchInst))
	})

	t.Run("the first full dimension gives the message: source, target, batch, host", func(t *testing.T) {
		fx := &forecastFixture{
			sources:   map[string]string{"src": `{"host_session_limit": 1, "import_limit": 1}`, "hostonly": `{"host_session_limit": 1}`},
			targets:   map[string]string{"tgt": `{"import_limit": 1}`, "free": `{}`},
			syncLimit: map[string]int{"b1": 1},
		}

		busy := migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_CREATING, SourceHost: "h", SourceHostReadAt: time.Now().UTC()}
		fx.vm("src", 1, true, busy)
		busy.BatchName = "b2"
		busy.Placement.TargetName = "free"
		fx.vm("hostonly", 1, true, busy)
		entry, inst := fx.vm("src", 1, true, migration.QueueEntry{})
		noSource, noSourceInst := fx.vm("hostonly", 1, true, migration.QueueEntry{})
		noTarget, noTargetInst := fx.vm("hostonly", 1, true, migration.QueueEntry{Placement: api.Placement{TargetName: "free"}})
		hostOnly, hostOnlyInst := fx.vm("hostonly", 1, true, migration.QueueEntry{BatchName: "b2", Placement: api.Placement{TargetName: "free"}})
		f := fx.build(t)
		require.Contains(t, f.Admit(entry, inst), `source "src"`)
		require.Contains(t, f.Admit(noSource, noSourceInst), `target "tgt"`)
		require.Contains(t, f.Admit(noTarget, noTargetInst), `batch "b1"`)
		require.Equal(t, hostWait, f.Admit(hostOnly, hostOnlyInst))
		hostOnly.SourceHost = busy.SourceHost
		hostOnly.SourceHostReadAt = busy.SourceHostReadAt
		require.Contains(t, f.Admit(hostOnly, hostOnlyInst), `ESXi host "h"`)
	})

	t.Run("no limit at all: the forecast does not apply", func(t *testing.T) {
		fx := &forecastFixture{sources: map[string]string{"src": noHostLimit, "default": `{}`}, targets: map[string]string{"tgt": `{}`}}
		for range 40 {
			fx.vm("src", 2, true, creating)
		}

		entry, inst := fx.vm("src", 2, true, migration.QueueEntry{})
		limited, limitedInst := fx.vm("default", 2, true, migration.QueueEntry{})
		f := fx.build(t)
		require.False(t, f.Limited(entry, inst))
		require.Empty(t, f.Admit(entry, inst))

		// The default host_session_limit always applies.
		require.True(t, f.Limited(limited, limitedInst))
	})
}

// A worker of a batch that does not run gets no disk copy from the dispatch, so it holds no place. A copy that runs in
// that batch still holds its place.
func TestCreationForecast_BatchThatDoesNotRun(t *testing.T) {
	creating := migration.QueueEntry{BatchName: "b2", MigrationStatus: api.MIGRATIONSTATUS_CREATING}
	idle := migration.QueueEntry{BatchName: "b2", MigrationStatus: api.MIGRATIONSTATUS_IDLE}
	running := migration.QueueEntry{BatchName: "b2", MigrationStatus: api.MIGRATIONSTATUS_FINAL_IMPORT, ImportStage: migration.IMPORTSTAGE_FINAL}
	background := migration.QueueEntry{BatchName: "b2", MigrationStatus: api.MIGRATIONSTATUS_BACKGROUND_IMPORT}
	for _, status := range []api.BatchStatusType{api.BATCHSTATUS_RUNNING, api.BATCHSTATUS_STOPPED, api.BATCHSTATUS_ERROR, api.BATCHSTATUS_DEFINED, api.BATCHSTATUS_FINISHED, ""} {
		for _, outstanding := range []migration.QueueEntry{creating, idle, running, background} {
			t.Run("status "+string(status)+" "+string(outstanding.MigrationStatus), func(t *testing.T) {
				fx := &forecastFixture{sources: map[string]string{"src": sourceLimitTwo}, targets: map[string]string{"tgt": `{}`}, batchStatus: map[string]api.BatchStatusType{"b2": status}}
				fx.vm("src", 1, true, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_FINAL_IMPORT, ImportStage: migration.IMPORTSTAGE_FINAL})
				fx.vm("src", 1, true, outstanding)
				entry, inst := fx.vm("src", 1, true, migration.QueueEntry{})
				f := fx.build(t)
				if status != api.BATCHSTATUS_RUNNING && outstanding.MigrationStatus != api.MIGRATIONSTATUS_FINAL_IMPORT && outstanding.MigrationStatus != api.MIGRATIONSTATUS_BACKGROUND_IMPORT {
					require.Empty(t, f.Admit(entry, inst))
					return
				}

				require.Equal(t, `Waiting to create the migration worker: source "src" has no free import place (import_limit 2, worker_lookahead 0)`, f.Admit(entry, inst))
			})
		}
	}

	// A warm worker after its first copy holds the last source place only while its batch runs.
	now := time.Now().UTC()
	for _, status := range []api.BatchStatusType{api.BATCHSTATUS_RUNNING, api.BATCHSTATUS_STOPPED} {
		t.Run("warm "+string(status), func(t *testing.T) {
			fx := forecastSnapshot()
			fx.batchStatus = map[string]api.BatchStatusType{"b1": status}
			fx.targets["tgt"] = `{"worker_lookahead": 1}`
			fx.vm("src", 1, true, warmEntry(now))
			fx.vm("src", 1, true, warmEntry(now))
			probe, inst := fx.vm("src", 1, true, migration.QueueEntry{BatchName: "b3", SourceHost: "spare", SourceHostReadAt: now})
			if status != api.BATCHSTATUS_RUNNING {
				require.Empty(t, fx.build(t).Admit(probe, inst))
				return
			}

			require.Contains(t, fx.build(t).Admit(probe, inst), `source "src"`)
		})
	}
}

// A running batch whose reset is not complete gets no new disk copy, because the poll of its workers answers IDLE: they
// hold no place. A copy that still runs in it holds its place (#144 PR4).
func TestCreationForecast_MarkedBatch(t *testing.T) {
	creating := migration.QueueEntry{BatchName: "b2", MigrationStatus: api.MIGRATIONSTATUS_CREATING}
	idle := migration.QueueEntry{BatchName: "b2", MigrationStatus: api.MIGRATIONSTATUS_IDLE}
	running := migration.QueueEntry{BatchName: "b2", MigrationStatus: api.MIGRATIONSTATUS_FINAL_IMPORT, ImportStage: migration.IMPORTSTAGE_FINAL}
	background := migration.QueueEntry{BatchName: "b2", MigrationStatus: api.MIGRATIONSTATUS_BACKGROUND_IMPORT}
	for _, marked := range []bool{false, true} {
		for _, outstanding := range []migration.QueueEntry{creating, idle, running, background} {
			t.Run(fmt.Sprintf("marked %v %s", marked, outstanding.MigrationStatus), func(t *testing.T) {
				fx := &forecastFixture{sources: map[string]string{"src": sourceLimitTwo}, targets: map[string]string{"tgt": `{}`}, batchMarked: map[string]bool{"b2": marked}}
				fx.vm("src", 1, true, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_FINAL_IMPORT, ImportStage: migration.IMPORTSTAGE_FINAL})
				fx.vm("src", 1, true, outstanding)
				entry, inst := fx.vm("src", 1, true, migration.QueueEntry{})
				f := fx.build(t)
				if marked && outstanding.MigrationStatus != api.MIGRATIONSTATUS_FINAL_IMPORT && outstanding.MigrationStatus != api.MIGRATIONSTATUS_BACKGROUND_IMPORT {
					require.Empty(t, f.Admit(entry, inst))
					return
				}

				require.Equal(t, `Waiting to create the migration worker: source "src" has no free import place (import_limit 2, worker_lookahead 0)`, f.Admit(entry, inst))
			})
		}
	}
}

func TestCreationForecast_HostSessions(t *testing.T) {
	now := time.Now().UTC()
	onHost := func(status api.MigrationStatusType, host string) migration.QueueEntry {
		return migration.QueueEntry{MigrationStatus: status, SourceHost: host, SourceHostReadAt: now}
	}

	t.Run("only recent observations can hold host sessions", func(t *testing.T) {
		fx := &forecastFixture{sources: map[string]string{"src": hostLimitFour, "src2": hostLimitFour}, targets: map[string]string{"tgt": `{}`}}

		// Only the first two workers occupy host-1.
		fx.vm("src", 2, true, onHost(api.MIGRATIONSTATUS_CREATING, "host-1"))
		fx.vm("src", 1, true, onHost(api.MIGRATIONSTATUS_IDLE, "host-1"))
		fx.vm("src", 3, true, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_CREATING, SourceHost: "host-1", SourceHostReadAt: now.Add(-migration.SourceHostMaxAge - time.Minute)})
		fx.vm("src", 2, true, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_IDLE})
		one, oneInst := fx.vm("src", 1, true, onHost(api.MIGRATIONSTATUS_WAITING, "host-1"))
		two, twoInst := fx.vm("src", 2, true, onHost(api.MIGRATIONSTATUS_WAITING, "host-1"))
		otherHost, otherHostInst := fx.vm("src", 2, true, onHost(api.MIGRATIONSTATUS_WAITING, "host-2"))
		otherSource, otherSourceInst := fx.vm("src2", 2, true, onHost(api.MIGRATIONSTATUS_WAITING, "host-1"))
		unknown, unknownInst := fx.vm("src", 1, true, migration.QueueEntry{})
		otherUnknown, otherUnknownInst := fx.vm("src2", 2, true, migration.QueueEntry{})
		f := fx.build(t)

		require.Equal(t, hostWait, f.Admit(otherUnknown, otherUnknownInst))
		require.Equal(t, `Waiting to create the migration worker: ESXi host "host-1" of source "src" has no free NFC sessions (host_session_limit 4, worker_lookahead 0)`, f.Admit(two, twoInst))
		require.Empty(t, f.Admit(one, oneInst))
		f.Reserve(one, oneInst)
		require.NotEmpty(t, f.Admit(one, oneInst))
		require.Empty(t, f.Admit(otherHost, otherHostInst))
		require.Empty(t, f.Admit(otherSource, otherSourceInst))
		require.Equal(t, hostWait, f.Admit(unknown, unknownInst))
	})

	t.Run("the cost of a worker is at least one session and follows nfc_sessions", func(t *testing.T) {
		fx := &forecastFixture{sources: map[string]string{"src": `{"host_session_limit": 4, "nfc_sessions": 2, "disk_library": "openvddk"}`}, targets: map[string]string{"tgt": `{}`}}
		observed := onHost(api.MIGRATIONSTATUS_WAITING, "host-1")
		observed.DiskLibrary = api.DISKLIBRARY_OPENVDDK
		noDisks, noDisksInst := fx.vm("src", 0, true, observed)
		oneDisk, oneDiskInst := fx.vm("src", 1, true, observed)
		f := fx.build(t)
		f.Reserve(oneDisk, oneDiskInst)
		f.Reserve(noDisks, noDisksInst)
		require.Empty(t, f.Admit(noDisks, noDisksInst))
		f.Reserve(noDisks, noDisksInst)
		require.NotEmpty(t, f.Admit(noDisks, noDisksInst))
	})

	t.Run("a worker whose own cost exceeds the limit is never created", func(t *testing.T) {
		fx := &forecastFixture{sources: map[string]string{"src": `{"host_session_limit": 1}`}, targets: map[string]string{"tgt": `{"worker_lookahead": 10}`}}
		entry, inst := fx.vm("src", 2, true, migration.QueueEntry{})
		f := fx.build(t)
		require.Equal(t, `Waiting to create the migration worker: the disk copy needs 2 NFC sessions, exceeding host_session_limit 1 of source "src"`, f.Admit(entry, inst))
	})

	t.Run("worker_lookahead counts in sessions of the largest queued VM of the source", func(t *testing.T) {
		fx := &forecastFixture{sources: map[string]string{"src": hostLimitFour}, targets: map[string]string{"tgt": `{"worker_lookahead": 1}`}}
		fx.vm("src", 2, true, onHost(api.MIGRATIONSTATUS_CREATING, "host-1"))
		fx.vm("src", 2, true, onHost(api.MIGRATIONSTATUS_CREATING, "host-1"))
		small, smallInst := fx.vm("src", 1, true, onHost(api.MIGRATIONSTATUS_WAITING, "host-1"))
		f := fx.build(t)

		// One spare allowance is 2 sessions: it holds two one-session workers, and no third.
		require.Empty(t, f.Admit(small, smallInst))
		f.Reserve(small, smallInst)
		require.Empty(t, f.Admit(small, smallInst))
		f.Reserve(small, smallInst)
		require.Contains(t, f.Admit(small, smallInst), "worker_lookahead 1")
	})

	t.Run("a running copy counts as the dispatch counts it", func(t *testing.T) {
		fx := &forecastFixture{sources: map[string]string{"src": hostLimitFour}, targets: map[string]string{"tgt": `{}`}}

		// A stored charge counts on its charged host with its stored sessions: a new observation does not move it, and
		// the disks of the VM do not change it.
		fx.vm("src", 2, true, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_FINAL_IMPORT, ChargedHost: "host-1", ChargedSessions: 3, SourceHost: "host-2", SourceHostReadAt: now})

		// Without a charged host, an old observation still names the host; the cost is one session per parallel disk.
		fx.vm("src", 2, true, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_BACKGROUND_IMPORT, SourceHost: "host-3", SourceHostReadAt: now.Add(-time.Hour)})
		one, oneInst := fx.vm("src", 1, true, onHost(api.MIGRATIONSTATUS_WAITING, "host-1"))
		two, twoInst := fx.vm("src", 2, true, onHost(api.MIGRATIONSTATUS_WAITING, "host-2"))
		three, threeInst := fx.vm("src", 2, true, onHost(api.MIGRATIONSTATUS_WAITING, "host-3"))
		f := fx.build(t)

		require.Empty(t, f.Admit(one, oneInst))
		f.Reserve(one, oneInst)
		require.NotEmpty(t, f.Admit(one, oneInst))

		// Host-2 is empty: it holds two two-session workers.
		f.Reserve(two, twoInst)
		require.Empty(t, f.Admit(two, twoInst))
		f.Reserve(two, twoInst)
		require.NotEmpty(t, f.Admit(two, twoInst))

		require.Empty(t, f.Admit(three, threeInst))
		f.Reserve(three, threeInst)
		require.NotEmpty(t, f.Admit(three, threeInst))
	})

	t.Run("a running copy with no host counts on every host of its source", func(t *testing.T) {
		fx := &forecastFixture{sources: map[string]string{"src": hostLimitFour, "src2": hostLimitFour}, targets: map[string]string{"tgt": `{}`}}
		fx.vm("src", 1, true, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_FINAL_IMPORT, ChargedSessions: 3})
		known, knownInst := fx.vm("src", 2, true, onHost(api.MIGRATIONSTATUS_WAITING, "host-1"))
		second, secondInst := fx.vm("src", 2, true, onHost(api.MIGRATIONSTATUS_WAITING, "host-2"))
		small, smallInst := fx.vm("src", 1, true, onHost(api.MIGRATIONSTATUS_WAITING, "host-1"))
		otherSource, otherSourceInst := fx.vm("src2", 2, true, onHost(api.MIGRATIONSTATUS_WAITING, "host-1"))
		f := fx.build(t)
		require.Contains(t, f.Admit(known, knownInst), `ESXi host "host-1"`)
		require.Contains(t, f.Admit(second, secondInst), `ESXi host "host-2"`)
		require.Empty(t, f.Admit(small, smallInst))
		f.Reserve(otherSource, otherSourceInst)
		require.Empty(t, f.Admit(otherSource, otherSourceInst))
	})
}

func TestCreationForecast_Outstanding(t *testing.T) {
	now := time.Now().UTC()
	windowAt := func(start time.Duration) migration.Windows {
		return migration.Windows{{Name: "w", Start: now.Add(start), End: now.Add(start + 10*time.Hour)}}
	}

	cases := []struct {
		name       string
		background bool
		entry      migration.QueueEntry
		windows    migration.Windows

		wantCounted bool
	}{
		{name: "CREATING", background: true, entry: migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_CREATING}, wantCounted: true},
		{name: "CREATING at stage FINAL", background: true, entry: migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_CREATING, ImportStage: migration.IMPORTSTAGE_FINAL}, wantCounted: true},
		{name: "CREATING without background import and a far window", entry: migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_CREATING}, windows: windowAt(48 * time.Hour)},
		{name: "IDLE/BACKGROUND", background: true, entry: migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_IDLE}, wantCounted: true},
		{name: "IDLE/BACKGROUND with a far window and an old sync", background: true, entry: migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_IDLE, LastBackgroundSync: now.Add(-time.Hour)}, windows: windowAt(48 * time.Hour), wantCounted: true},
		{name: "silent IDLE/BACKGROUND in recovery", background: true, entry: migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_IDLE, WorkerRecoverySince: sql.NullTime{Valid: true, Time: now.Add(-time.Hour)}}, wantCounted: true},
		{name: "warm IDLE/FINAL", background: true, entry: migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_IDLE, ImportStage: migration.IMPORTSTAGE_FINAL}, wantCounted: true},
		{name: "warm IDLE/FINAL before its window", background: true, entry: migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_IDLE, ImportStage: migration.IMPORTSTAGE_FINAL}, windows: windowAt(time.Minute)},
		{name: "warm IDLE/FINAL in recovery", background: true, entry: migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_IDLE, ImportStage: migration.IMPORTSTAGE_FINAL, WorkerRecoverySince: sql.NullTime{Valid: true, Time: now}}},
		{name: "IDLE/COMPLETE", background: true, entry: migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_IDLE, ImportStage: migration.IMPORTSTAGE_COMPLETE}},
		{name: "WAITING", background: true, entry: migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_WAITING}},
		{name: "WAITING after a reconciled interrupted creation", background: true, entry: migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_WAITING, MigrationStatusMessage: "Target instance creation was interrupted by a restart of the daemon; creating it again"}},
		{name: "CREATING that the recovery retries after a restart", background: true, entry: migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_CREATING, MigrationStatusMessage: "Recovery of an interrupted target creation failed, retrying: boom"}, wantCounted: true},
		{name: "final-only IDLE without windows", entry: migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_IDLE}, wantCounted: true},
		{name: "final-only IDLE in its window", entry: migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_IDLE}, windows: windowAt(-time.Hour), wantCounted: true},
		{name: "final-only IDLE just inside the lead time", entry: migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_IDLE}, windows: windowAt(migration.FinalOnlyCreateLead - time.Minute), wantCounted: true},
		{name: "final-only IDLE just outside the lead time", entry: migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_IDLE}, windows: windowAt(migration.FinalOnlyCreateLead + time.Minute)},
		{name: "final-only IDLE with a window days away", entry: migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_IDLE}, windows: windowAt(72 * time.Hour)},
		{name: "final-only IDLE with no available window", entry: migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_IDLE}, windows: migration.Windows{{Name: "w", Start: now.Add(-2 * time.Hour), End: now.Add(-time.Hour)}}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// With import_limit 1 of the source, a candidate fits only when the entry holds no place.
			fx := &forecastFixture{sources: map[string]string{"src": `{"host_session_limit": -1, "host_nfc_memory_limit_mib": -1, "import_limit": 1}`}, targets: map[string]string{"tgt": `{}`}, windows: tc.windows}
			fx.vm("src", 1, tc.background, tc.entry)
			entry, inst := fx.vm("src", 1, true, migration.QueueEntry{})
			f := fx.build(t)
			if tc.wantCounted {
				require.NotEmpty(t, f.Admit(entry, inst))
			} else {
				require.Empty(t, f.Admit(entry, inst))
			}
		})
	}
}

func TestCreationWaitMessage(t *testing.T) {
	message := migration.CreationWaitMessage("reason")
	require.Equal(t, "Waiting to create the migration worker: reason", message)
	require.True(t, migration.IsCreationWaitMessage(message))
	require.False(t, migration.IsCreationWaitMessage("Instance creation attempt failed"))

	now := time.Now().UTC()
	require.False(t, migration.FarFromWindow(migration.Window{}, now))
	require.False(t, migration.FarFromWindow(migration.Window{Start: now.Add(-time.Hour)}, now))
	require.False(t, migration.FarFromWindow(migration.Window{Start: now.Add(migration.FinalOnlyCreateLead)}, now))
	require.True(t, migration.FarFromWindow(migration.Window{Start: now.Add(migration.FinalOnlyCreateLead + time.Second)}, now))
	require.Equal(t, 30*time.Minute, migration.FinalOnlyCreateLead)
}

func TestTarget_ValidateWorkerLookahead(t *testing.T) {
	for lookahead, assertErr := range map[int]require.ErrorAssertionFunc{
		-1: func(tt require.TestingT, err error, a ...any) {
			var verr migration.ErrValidation
			require.ErrorAs(tt, err, &verr, a...)
			require.ErrorContains(tt, err, "worker_lookahead -1 can not be negative")
		},
		0: require.NoError,
		3: require.NoError,
	} {
		target := migration.Target{Name: "one", TargetType: api.TARGETTYPE_INCUS, Properties: json.RawMessage(fmt.Sprintf(`{"endpoint": "endpoint.url", "connection_timeout": "10m", "worker_lookahead": %d}`, lookahead))}
		assertErr(t, target.Validate())
	}
}

func TestCreationForecast_LargeLookaheadDoesNotOverflow(t *testing.T) {
	fx := &forecastFixture{
		sources:   map[string]string{"src": `{"import_limit": 1, "host_session_limit": 2}`},
		targets:   map[string]string{"tgt": fmt.Sprintf(`{"import_limit": 1, "worker_lookahead": %d}`, math.MaxInt)},
		syncLimit: map[string]int{"b1": 1},
	}

	entry, inst := fx.vm("src", 2, true, migration.QueueEntry{DiskLibrary: api.DISKLIBRARY_OPENVDDK, SourceHost: "h", SourceHostReadAt: time.Now().UTC()})
	f := fx.build(t)
	for range 2 {
		require.Empty(t, f.Admit(entry, inst))
		f.Reserve(entry, inst)
	}
}

func TestCreationForecast_RunningCopyWithoutInstance(t *testing.T) {
	fx := &forecastFixture{sources: map[string]string{"src": noHostLimit}, targets: map[string]string{"tgt": `{"import_limit": 1}`}, syncLimit: map[string]int{"b1": 1}}
	fx.vm("src", 1, true, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_BACKGROUND_IMPORT})

	// The instance is gone. Both target and batch still count the running copy.
	fx.instances = fx.instances[:0]
	entry, inst := fx.vm("src", 1, true, migration.QueueEntry{})
	other, otherInst := fx.vm("src", 1, true, migration.QueueEntry{Placement: api.Placement{TargetName: "other"}})
	f := fx.build(t)
	require.Equal(t, `Waiting to create the migration worker: target "tgt" has no free import place (import_limit 1, worker_lookahead 0)`, f.Admit(entry, inst))
	require.Contains(t, f.Admit(other, otherInst), `batch "b1"`)
}

func TestCreationForecast_WindowErrorCountsTheWorker(t *testing.T) {
	fx := &forecastFixture{
		sources:     map[string]string{"src": `{"host_session_limit": -1, "host_nfc_memory_limit_mib": -1, "import_limit": 1}`},
		targets:     map[string]string{"tgt": `{}`},
		constraints: []api.BatchConstraint{{Name: "broken", IncludeExpression: "this is not ( an expression"}},
	}

	// The window of a waiting worker without background import can not be resolved: the forecast still builds, and the
	// worker counts.
	fx.vm("src", 1, false, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_IDLE})
	entry, inst := fx.vm("src", 1, true, migration.QueueEntry{})
	f := fx.build(t)
	require.Equal(t, `Waiting to create the migration worker: source "src" has no free import place (import_limit 1, worker_lookahead 0)`, f.Admit(entry, inst))
}

const forecastImportOnly = `{"host_session_limit": -1, "host_nfc_memory_limit_mib": -1, "import_limit": 1}`

// The first VM is the worker under test. All other VMs are controls or occupants.
// forecastRefusedSource is the source of forecastSnapshot with a refused login (#466).
const forecastRefusedSource = `{"host_session_limit": 1, "import_limit": 1, "connectivity_status": "Authentication error"}`

func forecastSnapshot() *forecastFixture {
	return &forecastFixture{
		sources:   map[string]string{"src": `{"host_session_limit": 1, "import_limit": 1}`, "other": noHostLimit},
		targets:   map[string]string{"tgt": `{"import_limit": 1}`, "free": `{}`},
		syncLimit: map[string]int{"b1": 1},
		configs:   map[string]api.BatchConfig{"b1": {PrecutoverTopup: api.PRECUTOVERTOPUP_BOUNDED}},
	}
}

func (fx *forecastFixture) occupy(dimension string) {
	e := migration.QueueEntry{
		MigrationStatus: api.MIGRATIONSTATUS_FINAL_IMPORT,
		ImportStage:     migration.IMPORTSTAGE_FINAL,
		BatchName:       "other",
		Placement:       api.Placement{TargetName: "free"},
		ChargedHost:     "elsewhere",
		ChargedSessions: 1,
	}

	source := "other"
	switch dimension {
	case "source":
		source = "src"
	case "target":
		e.Placement.TargetName = "tgt"
	case "batch":
		e.BatchName = "b1"
		e.ImportStage = migration.IMPORTSTAGE_BACKGROUND
		e.MigrationStatus = api.MIGRATIONSTATUS_BACKGROUND_IMPORT
	case "host", "floating":
		source = "src"
		fx.sources[source] = `{"host_session_limit": 1, "import_limit": 2}`
		e.ChargedHost = "h"
		if dimension == "floating" {
			e.ChargedHost = ""
		}

	case "memory":
		// Without a session limit: a running VMware copy of one disk with two sessions holds 3 x 256 KiB, which leaves
		// 256 KiB of the 1 MiB budget, and a warm worker of one disk needs 2 x 256 KiB.
		source = "src"
		fx.sources[source] = `{"host_session_limit": -1, "host_nfc_memory_limit_mib": 1, "import_limit": 2}`
		e.ChargedHost = "h"
		e.ChargedSessions = 2

	default:
		return
	}

	fx.vm(source, 1, true, e)
}

// Probe each free dimension separately. The control must fit with only the tested worker removed.
func (fx forecastFixture) checkDemand(t *testing.T, want api.WorkerCommandType, full string) {
	t.Helper()

	disk := want == api.WORKERCOMMAND_IMPORT_DISKS || want == api.WORKERCOMMAND_FINALIZE_IMPORT
	for _, dimension := range []string{"source", "target", "batch", "host"} {
		if dimension == full || (dimension == "source" && full == "floating") {
			continue
		}

		trial := fx
		source := "other"
		probe := migration.QueueEntry{BatchName: "other", Placement: api.Placement{TargetName: "free"}, SourceHost: "spare", SourceHostReadAt: time.Now().UTC()}
		held := disk
		switch dimension {
		case "source":
			source = "src"
		case "target":
			probe.Placement.TargetName = "tgt"
		case "batch":
			probe.BatchName = "b1"
			held = want == api.WORKERCOMMAND_IMPORT_DISKS
		case "host":
			// Disabling a saturated source would change the command. A floating copy fills every host. This trial replaces
			// the properties of the source, so it does not apply to a source that refused the login.
			if full == "source" || full == "floating" || fx.sources["src"] == forecastImportOnly || fx.sources["src"] == forecastRefusedSource {
				continue
			}

			source = "src"
			probe.SourceHost = "h"
			trial.sources = map[string]string{"src": `{"host_session_limit": 1}`, "other": noHostLimit}
		}

		var probes forecastFixture
		entry, inst := probes.vm(source, 1, true, probe)
		control := trial
		control.entries = trial.entries[1:]
		control.instances = trial.instances[1:]
		baseline := control.build(t)
		require.True(t, baseline.Limited(entry, inst), dimension)
		require.Empty(t, baseline.Admit(entry, inst), dimension)

		trial.entries = slices.Clone(trial.entries)
		for range 2 {
			f := trial.build(t)
			if fx.entries[0].MigrationStatus == api.MIGRATIONSTATUS_WAITING {
				f.Reserve(fx.entries[0], fx.instances[0])
			}

			if held {
				require.NotEmpty(t, f.Admit(entry, inst), dimension)
			} else {
				require.Empty(t, f.Admit(entry, inst), dimension)
			}

			slices.Reverse(trial.entries)
		}
	}
}

// poll runs the actual resolver and dispatch with fresh repository state for each call.
func (fx forecastFixture) poll(t *testing.T, unavailable bool, want api.WorkerCommandType) {
	t.Helper()

	ctx := context.Background()
	e := fx.entries[0]
	w, configured, err := fx.service(t).GetNextWindowConfigured(ctx, e)
	require.Equal(t, len(fx.windows) > 0, configured)
	if unavailable {
		require.True(t, incusAPI.StatusErrorCheck(err, http.StatusNotFound))
		require.Empty(t, w)
	} else {
		require.NoError(t, err)
		if configured {
			require.Equal(t, fx.windows[fx.selected], *w)
		} else {
			require.True(t, w.IsEmpty())
			require.True(t, w.Begun())
		}
	}

	op, err := fx.service(t).BeginWorkerPoll(ctx, e.InstanceUUID)
	require.NoError(t, err)
	defer op.Abort()
	cmd := op.Command()
	if cmd.Command == api.WORKERCOMMAND_POST_IMPORT {
		require.NoError(t, op.Complete(ctx))
	}

	require.Equal(t, want, cmd.Command)

	status := e.MigrationStatus
	stage := e.ImportStage
	assignment := e.MigrationWindowName
	switch cmd.Command {
	case api.WORKERCOMMAND_IMPORT_DISKS:
		status = api.MIGRATIONSTATUS_BACKGROUND_IMPORT
		stage = migration.IMPORTSTAGE_BACKGROUND
	case api.WORKERCOMMAND_FINALIZE_IMPORT:
		status = api.MIGRATIONSTATUS_FINAL_IMPORT
		assignment = sql.NullString{String: w.Name, Valid: w.Name != ""}
	case api.WORKERCOMMAND_POST_IMPORT:
		status = api.MIGRATIONSTATUS_POST_IMPORT
		assignment = sql.NullString{String: w.Name, Valid: w.Name != ""}
	case api.WORKERCOMMAND_IDLE:
		if fx.refused {
			require.NotNil(t, fx.updated)
			status = api.MIGRATIONSTATUS_ERROR
		}

		if fx.updated == nil {
			return
		}
	}

	require.NotEmpty(t, fx.updated)
	require.Equal(t, e.InstanceUUID, fx.updated.InstanceUUID)
	require.Equal(t, status, fx.updated.MigrationStatus)
	require.Equal(t, stage, fx.updated.ImportStage)
	require.Equal(t, assignment, fx.updated.MigrationWindowName)
	if status == api.MIGRATIONSTATUS_BACKGROUND_IMPORT || status == api.MIGRATIONSTATUS_FINAL_IMPORT {
		// The stored charge is the cost of the copy with the disk policy of its source and queued library.
		var props api.VMwareProperties
		require.NoError(t, json.Unmarshal([]byte(fx.sources[fx.instances[0].Source]), &props))
		profile, err := migration.SelectVMCopyProfile(props, e.DiskLibrary, fx.instances[0])
		require.NoError(t, err)
		require.Equal(t, e.SourceHost, fx.updated.ChargedHost)
		require.Equal(t, migration.CopyCostOf(fx.instances[0], profile, e.DiskLibrary).Sessions, fx.updated.ChargedSessions)
	} else {
		require.Empty(t, fx.updated.ChargedHost)
		require.Empty(t, fx.updated.ChargedSessions)
	}
}

func warmEntry(now time.Time) migration.QueueEntry {
	return migration.QueueEntry{
		MigrationStatus:  api.MIGRATIONSTATUS_IDLE,
		ImportStage:      migration.IMPORTSTAGE_FINAL,
		SourceHost:       "h",
		SourceHostReadAt: now,
		BackgroundPasses: 1,
	}
}

func (fx *forecastFixture) blockWindow(configured bool) {
	occupant := migration.QueueEntry{
		ImportStage:     migration.IMPORTSTAGE_FINAL,
		MigrationStatus: api.MIGRATIONSTATUS_FINAL_IMPORT,
		Placement:       api.Placement{TargetName: "free"},
	}

	if configured {
		fx.windows[0].Config.Capacity = 1
		occupant.MigrationWindowName = sql.NullString{String: fx.windows[0].Name, Valid: true}
	} else {
		fx.constraints = []api.BatchConstraint{{Name: "one", IncludeExpression: "true", MaxConcurrentInstances: 1}}
	}

	fx.vm("other", 1, true, occupant)
}

func TestCreationForecast_Dispatch(t *testing.T) {
	const (
		copyDisks = api.WORKERCOMMAND_IMPORT_DISKS
		finalize  = api.WORKERCOMMAND_FINALIZE_IMPORT
		idle      = api.WORKERCOMMAND_IDLE
	)

	bounded := api.BatchConfig{PrecutoverTopup: api.PRECUTOVERTOPUP_BOUNDED}
	custom := api.BatchConfig{PrecutoverTopup: api.PRECUTOVERTOPUP_BOUNDED, PrecutoverTopupMaxPasses: 3, PrecutoverTopupConvergedBytes: 10}
	known := func(n int64) sql.NullInt64 { return sql.NullInt64{Valid: true, Int64: n} }
	unknown := sql.NullInt64{}

	for _, tc := range []struct {
		name        string
		config      api.BatchConfig
		passes      int
		delta       sql.NullInt64
		stage       migration.ImportStage
		unsupported bool
		window      string
		full        string
		want        api.WorkerCommandType
	}{
		{name: "first pass", config: bounded, passes: 1, want: copyDisks},
		{name: "tiny initial delta", config: bounded, passes: 1, delta: known(1), want: copyDisks},
		{name: "converged", config: bounded, passes: 2, delta: known(2<<30 - 1), want: finalize},
		{name: "threshold", config: bounded, passes: 2, delta: known(2 << 30), want: copyDisks},
		{name: "unknown", config: bounded, passes: 2, delta: unknown, want: copyDisks},
		{name: "unknown exhausted", config: bounded, passes: 3, delta: unknown, want: finalize},
		{name: "known exhausted", config: bounded, passes: 3, delta: known(3 << 30), want: finalize},
		{name: "custom threshold", config: custom, passes: 2, delta: known(9), want: finalize},
		{name: "custom budget", config: custom, passes: 3, delta: known(10), want: copyDisks},
		{name: "custom exhausted", config: custom, passes: 4, delta: unknown, want: finalize},
		{name: "default policy", passes: 1, want: finalize},
		{name: "off", config: api.BatchConfig{PrecutoverTopup: api.PRECUTOVERTOPUP_OFF}, passes: 1, want: finalize},
		{name: "named window", config: bounded, passes: 1, window: "begun", want: finalize},
		{name: "assigned at capacity", config: bounded, passes: 1, window: "assigned", want: finalize},
		{name: "zero passes", config: bounded, want: finalize},
		{name: "unsupported", config: bounded, passes: 1, unsupported: true, want: finalize},
		{name: "future", config: bounded, passes: 1, window: "future", want: idle},
		{name: "capacity 404", config: bounded, passes: 1, window: "capacity", want: idle},
		{name: "constraint 404", config: bounded, passes: 1, window: "constraint", want: idle},
		{name: "pending full batch", config: bounded, passes: 1, full: "batch", want: idle},
		{name: "terminal full batch", config: bounded, passes: 3, full: "batch", want: finalize},
		{name: "full source", config: bounded, passes: 1, full: "source", want: idle},
		{name: "full target", config: bounded, passes: 1, full: "target", want: idle},
		{name: "full host", config: bounded, passes: 1, full: "host", want: idle},
		{name: "floating", config: bounded, passes: 1, full: "floating", want: idle},
		{name: "final full host", passes: 1, full: "host", want: idle},
		{name: "ordinary first copy", stage: migration.IMPORTSTAGE_BACKGROUND, want: copyDisks},
		{name: "final only", stage: migration.IMPORTSTAGE_BACKGROUND, unsupported: true, want: finalize},
		{name: "complete", stage: migration.IMPORTSTAGE_COMPLETE, want: api.WORKERCOMMAND_POST_IMPORT},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Now().UTC()
			fx := forecastSnapshot()
			fx.configs["b1"] = tc.config
			e := warmEntry(now)
			e.BackgroundPasses = tc.passes
			e.LastPassChangedBytes = tc.delta
			if tc.stage == migration.IMPORTSTAGE_COMPLETE {
				e.SourceHost = ""
				e.DiskLibrary = forecastInvalidLibrary
			}

			if tc.stage != "" {
				e.ImportStage = tc.stage
			}

			switch tc.window {
			case "begun", "capacity", "assigned":
				fx.windows = migration.Windows{{Name: "w", Start: now.Add(-time.Hour), End: now.Add(time.Hour)}}
				if tc.window == "assigned" {
					fx.windows[0].Config.Capacity = 1
					e.MigrationWindowName = sql.NullString{String: "w", Valid: true}
				}

			case "future":
				fx.windows = migration.Windows{{Name: "w", Start: now.Add(time.Hour), End: now.Add(2 * time.Hour)}}
			}

			fx.vm("src", 1, !tc.unsupported, e)
			fx.occupy(tc.full)
			unavailable := tc.window == "capacity" || tc.window == "constraint"
			if unavailable {
				fx.blockWindow(tc.window == "capacity")
			}

			fx.poll(t, unavailable, tc.want)
			fx.checkDemand(t, tc.want, tc.full)
		})
	}
}

// F9 characterizes dispatch only. Unbegun interval resyncs remain outside the forecast.
func TestCreationForecast_ResyncDispatch(t *testing.T) {
	const (
		copyDisks = api.WORKERCOMMAND_IMPORT_DISKS
		idle      = api.WORKERCOMMAND_IDLE
	)

	for _, tc := range []struct {
		name        string
		elapsed     time.Duration
		ahead       time.Duration
		terminal    bool
		unsupported bool
		full        string
		want        api.WorkerCommandType
	}{
		{name: "nil window interval reached", elapsed: time.Hour, want: copyDisks},
		{name: "nil window below interval", elapsed: 59 * time.Minute, want: idle},
		{name: "start within interval", elapsed: time.Hour, ahead: 59 * time.Minute, want: copyDisks},
		{name: "start beyond interval", elapsed: time.Hour, ahead: 61 * time.Minute, want: copyDisks},
		{name: "outside buffer", elapsed: 20 * time.Minute, ahead: 16 * time.Minute, want: idle},
		{name: "inside buffer", elapsed: 20 * time.Minute, ahead: 14 * time.Minute, want: idle},
		{name: "gap equals interval", elapsed: 40 * time.Minute, ahead: 20 * time.Minute, want: idle},
		{name: "terminal constraint", elapsed: time.Hour, terminal: true, want: idle},
		{name: "configured bypasses terminal", elapsed: time.Hour, ahead: 2 * time.Hour, terminal: true, want: copyDisks},
		{name: "no prior sync", ahead: 2 * time.Hour, want: idle},
		{name: "unsupported", elapsed: time.Hour, ahead: 2 * time.Hour, unsupported: true, want: idle},
		{name: "batch full", elapsed: time.Hour, ahead: 2 * time.Hour, full: "batch", want: idle},
		{name: "host full", elapsed: time.Hour, ahead: 2 * time.Hour, full: "host", want: idle},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Now().UTC()
			fx := forecastSnapshot()
			e := warmEntry(now)
			config := api.BatchConfig{}
			config.BackgroundSyncInterval.Duration = time.Hour
			config.FinalBackgroundSyncLimit.Duration = 15 * time.Minute
			if tc.terminal {
				config.PrecutoverTopup = api.PRECUTOVERTOPUP_BOUNDED
				e.BackgroundPasses = 3
			}

			fx.configs["b1"] = config
			if tc.elapsed > 0 {
				e.LastBackgroundSync = now.Add(-tc.elapsed)
			}

			fx.vm("src", 1, !tc.unsupported, e)
			if tc.ahead == 0 {
				fx.blockWindow(false)
			} else {
				fx.windows = migration.Windows{{Name: "w", Start: now.Add(tc.ahead), End: now.Add(4 * time.Hour)}}
			}

			fx.occupy(tc.full)
			fx.poll(t, tc.ahead == 0, tc.want)
		})
	}
}

const forecastInvalidLibrary api.DiskLibrary = "unsupported"

// Verify the policy pair before testing either demand or the lookahead unit.
func checkForecastPolicies(t *testing.T, source string, sessions int) string {
	t.Helper()

	var props api.VMwareProperties
	err := json.Unmarshal([]byte(source), &props)
	require.NoError(t, err)
	valid, err := props.DiskPolicy(api.DISKLIBRARY_OPENVDDK)
	require.NoError(t, err)
	require.Equal(t, sessions, valid.SessionsPerDisk())

	_, err = props.DiskPolicy(forecastInvalidLibrary)
	require.Error(t, err, "the queued library must fail DiskPolicy")
	return fmt.Sprintf("%v", err)
}

func TestCreationForecast_Prerequisites(t *testing.T) {
	now := time.Now().UTC()
	for _, worker := range []struct {
		name   string
		status api.MigrationStatusType
		stage  migration.ImportStage
	}{
		{"creating", api.MIGRATIONSTATUS_CREATING, migration.IMPORTSTAGE_BACKGROUND},
		{"first", api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_BACKGROUND},
		{"warm", api.MIGRATIONSTATUS_IDLE, migration.IMPORTSTAGE_FINAL},
		{"reserve", api.MIGRATIONSTATUS_WAITING, migration.IMPORTSTAGE_BACKGROUND},
	} {
		t.Run(worker.name, func(t *testing.T) {
			for _, unlimited := range []bool{false, true} {
				fx := forecastSnapshot()
				sessions := 1
				if unlimited {
					// Without host limits the OpenVDDK default is not lowered.
					fx.sources["src"] = forecastImportOnly
					sessions = api.DefaultOpenVDDKNFCSessions
				}

				e := warmEntry(now)
				e.MigrationStatus = worker.status
				e.ImportStage = worker.stage
				e.DiskLibrary = forecastInvalidLibrary
				entry, inst := fx.vm("src", 1, true, e)
				policyErr := checkForecastPolicies(t, fx.sources["src"], sessions)
				fx.checkDemand(t, api.WORKERCOMMAND_IDLE, "")
				if worker.status == api.MIGRATIONSTATUS_IDLE {
					fx.poll(t, false, api.WORKERCOMMAND_IDLE)
				}

				if worker.status == api.MIGRATIONSTATUS_WAITING {
					fx.occupy("source")
					f := fx.build(t)
					require.True(t, f.Limited(entry, inst))
					message := f.Admit(entry, inst)
					require.True(t, migration.IsCreationWaitMessage(message))
					require.Equal(t, migration.CreationWaitMessage(fmt.Sprintf("the disk policy of source %q for queued library %q is invalid because %v. "+
						"The source can be changed only when none of its instances is in a batch that is Running, Stopped or in Error.", inst.Source, entry.DiskLibrary, policyErr)), message)
					fx.entries = fx.entries[:1]
					fx.instances = fx.instances[:1]
				}

				fx.entries[0].DiskLibrary = api.DISKLIBRARY_OPENVDDK
				for _, observation := range []struct {
					host string
					read time.Time
				}{
					{"", now},
					{"h", now.Add(-migration.SourceHostMaxAge - 1)},
				} {
					fx.entries[0].SourceHost = observation.host
					fx.entries[0].SourceHostReadAt = observation.read
					want := api.WORKERCOMMAND_IDLE
					if unlimited {
						want = api.WORKERCOMMAND_IMPORT_DISKS
					}

					fx.checkDemand(t, want, "")
					if worker.status == api.MIGRATIONSTATUS_IDLE {
						fx.poll(t, false, want)
					}

					if worker.status == api.MIGRATIONSTATUS_WAITING {
						fx.targets["tgt"] = fmt.Sprintf(`{"worker_lookahead": %d}`, math.MaxInt)
						message := fx.build(t).Admit(fx.entries[0], inst)
						if unlimited {
							require.Empty(t, message)
						} else {
							require.Equal(t, hostWait, message)
							require.True(t, migration.IsCreationWaitMessage(message))
						}

						fx.targets["tgt"] = `{"import_limit": 1}`
					}
				}

				fx.entries[0].SourceHostReadAt = now.Add(-migration.SourceHostMaxAge + time.Minute)
				fx.checkDemand(t, api.WORKERCOMMAND_IMPORT_DISKS, "")
				if worker.status == api.MIGRATIONSTATUS_WAITING {
					require.Empty(t, fx.build(t).Admit(fx.entries[0], inst))
				}
			}
		})
	}
}

func TestCreationForecast_ValidPriceUnit(t *testing.T) {
	now := time.Now().UTC()
	for _, status := range []api.MigrationStatusType{
		api.MIGRATIONSTATUS_BLOCKED, api.MIGRATIONSTATUS_WAITING, api.MIGRATIONSTATUS_CREATING,
		api.MIGRATIONSTATUS_IDLE, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, api.MIGRATIONSTATUS_FINAL_IMPORT,
	} {
		t.Run(string(status), func(t *testing.T) {
			fx := &forecastFixture{sources: map[string]string{"src": `{"host_session_limit": 1}`}, targets: map[string]string{"tgt": `{"worker_lookahead": 1}`}}
			checkForecastPolicies(t, fx.sources["src"], 1)
			small := migration.QueueEntry{SourceHost: "h", SourceHostReadAt: now, DiskLibrary: api.DISKLIBRARY_OPENVDDK}
			entry, inst := fx.vm("src", 1, true, small)
			large := migration.QueueEntry{
				MigrationStatus:  status,
				SourceHost:       "h",
				SourceHostReadAt: now.Add(-time.Hour),
				DiskLibrary:      forecastInvalidLibrary,
				ChargedHost:      "elsewhere",
				ChargedSessions:  1,
			}

			if status != api.MIGRATIONSTATUS_BACKGROUND_IMPORT && status != api.MIGRATIONSTATUS_FINAL_IMPORT {
				large.ChargedHost = ""
				large.ChargedSessions = 0
			}

			_, big := fx.vm("src", 2, true, large)
			require.Equal(t, 2, min(len(big.Properties.Disks), internal.MaxParallelDisks)*api.DefaultNFCSessions)

			// Two reservations fill the limit and one spare. An invalid price cannot buy a third.
			f := fx.build(t)
			for range 2 {
				require.Empty(t, f.Admit(entry, inst))
				f.Reserve(entry, inst)
			}

			require.Contains(t, f.Admit(entry, inst), "worker_lookahead 1")

			// A valid two-session price sizes the spare even though the observation is stale and the VM is oversized.
			fx.entries[1].DiskLibrary = api.DISKLIBRARY_OPENVDDK
			f = fx.build(t)
			for range 3 {
				require.Empty(t, f.Admit(entry, inst))
				f.Reserve(entry, inst)
			}

			require.Contains(t, f.Admit(entry, inst), "worker_lookahead 1")
		})
	}
}

func TestCreationForecast_OversizedPromise(t *testing.T) {
	for _, status := range []api.MigrationStatusType{api.MIGRATIONSTATUS_CREATING, api.MIGRATIONSTATUS_IDLE, api.MIGRATIONSTATUS_WAITING} {
		fx := forecastSnapshot()
		e := migration.QueueEntry{MigrationStatus: status, SourceHost: "h", SourceHostReadAt: time.Now().UTC()}
		entry, inst := fx.vm("src", 2, true, e)
		if status == api.MIGRATIONSTATUS_WAITING {
			fx.targets["tgt"] = fmt.Sprintf(`{"worker_lookahead": %d}`, math.MaxInt)
			require.Contains(t, fx.build(t).Admit(entry, inst), "exceeding host_session_limit 1")
			fx.targets["tgt"] = `{"import_limit": 1}`
		}

		fx.checkDemand(t, api.WORKERCOMMAND_IDLE, "")
	}
}

func TestCreationForecast_RunningPolicy(t *testing.T) {
	now := time.Now().UTC()
	for _, library := range []api.DiskLibrary{api.DISKLIBRARY_OPENVDDK, forecastInvalidLibrary} {
		// One session per OpenVDDK disk, so that each probe costs one session.
		const source = `{"host_session_limit": 4, "nfc_sessions": 1}`
		fx := &forecastFixture{sources: map[string]string{"src": source}, targets: map[string]string{"tgt": `{}`}}
		checkForecastPolicies(t, source, 1)
		running := migration.QueueEntry{
			MigrationStatus:  api.MIGRATIONSTATUS_BACKGROUND_IMPORT,
			DiskLibrary:      library,
			ChargedHost:      "stored",
			ChargedSessions:  2,
			SourceHost:       "observed",
			SourceHostReadAt: now.Add(-time.Hour),
		}

		fx.vm("src", 1, true, running)
		running.ChargedHost = ""
		running.SourceHost = "fallback"
		fx.vm("src", 1, true, running)
		running.ChargedSessions = 0
		running.SourceHost = "legacy"
		fx.vm("src", 2, true, running)
		running.SourceHost = ""
		running.ChargedSessions = 1
		fx.vm("src", 2, true, running)
		f := fx.build(t)
		for _, host := range []string{"stored", "fallback", "legacy", "observed"} {
			probe := migration.QueueEntry{SourceHost: host, SourceHostReadAt: now, DiskLibrary: api.DISKLIBRARY_OPENVDDK}
			entry, inst := fx.vm("src", 1, true, probe)
			places := 1
			if host == "observed" {
				places = 3
			}

			for range places {
				require.Empty(t, f.Admit(entry, inst), host)
				f.Reserve(entry, inst)
			}

			require.Contains(t, f.Admit(entry, inst), `ESXi host "`+host+`"`)
		}
	}
}

func TestCreationForecast_WarmCapacity(t *testing.T) {
	now := time.Now().UTC()
	for _, full := range []string{"source", "target", "batch", "host", "floating", "memory"} {
		t.Run(full, func(t *testing.T) {
			fx := forecastSnapshot()
			fx.targets["tgt"] = `{"import_limit": 1, "worker_lookahead": 1}`
			fx.vm("src", 1, true, warmEntry(now))
			fx.occupy(full)
			fx.poll(t, false, api.WORKERCOMMAND_IDLE)
			f := fx.build(t)
			if full != "batch" {
				require.Empty(t, fx.windowReads)
			} else {
				require.Equal(t, 1, fx.windowReads)
			}

			// Use a different dimension with no lookahead on the probing target.
			probe := migration.QueueEntry{Placement: api.Placement{TargetName: "free"}, SourceHost: "spare", SourceHostReadAt: now}
			source := "other"
			if full == "batch" {
				source = "src"
				probe.BatchName = "other"
			}

			entry, inst := fx.vm(source, 1, true, probe)
			require.True(t, f.Limited(entry, inst))
			require.Empty(t, f.Admit(entry, inst))
		})
	}

	t.Run("first promises survive saturation", func(t *testing.T) {
		fx := forecastSnapshot()
		fx.vm("src", 1, true, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_IDLE, SourceHost: "h", SourceHostReadAt: now})
		fx.occupy("source")
		fx.checkDemand(t, api.WORKERCOMMAND_IMPORT_DISKS, "source")
	})

	t.Run("independently eligible workers share the last running place", func(t *testing.T) {
		fx := forecastSnapshot()
		fx.targets["tgt"] = `{"worker_lookahead": 1}`
		fx.vm("src", 1, true, warmEntry(now))
		fx.vm("src", 1, true, warmEntry(now))
		probe, inst := fx.vm("src", 1, true, migration.QueueEntry{SourceHost: "spare", SourceHostReadAt: now})
		require.Contains(t, fx.build(t).Admit(probe, inst), `source "src"`)
	})
}

func TestCreationForecast_WarmWindowReads(t *testing.T) {
	now := time.Now().UTC()
	fx := forecastSnapshot()
	fx.syncLimit["b1"] = 0
	fx.batchWindows = map[string]migration.Windows{"later": {{Name: "w", Start: now.Add(time.Hour), End: now.Add(2 * time.Hour)}}}
	fx.batchConstraints = map[string][]api.BatchConstraint{
		"broken": {{Name: "broken", IncludeExpression: "this is not ( an expression"}},
		"b1":     {{Name: "first", IncludeExpression: "false"}, {Name: "second", IncludeExpression: "false"}},
	}

	e := warmEntry(now)
	e.BatchName = "broken"
	fx.vm("src", 1, true, e)
	e.BatchName = "later"
	fx.vm("src", 1, true, e)
	e.BatchName = "b1"
	e.SourceHost = ""
	fx.vm("src", 1, true, e)
	e = warmEntry(now)
	e.DiskLibrary = forecastInvalidLibrary
	fx.vm("src", 1, true, e)
	e = warmEntry(now)
	e.WorkerRecoverySince = sql.NullTime{Time: now, Valid: true}
	fx.vm("src", 1, true, e)
	e = warmEntry(now)
	e.ImportStage = migration.IMPORTSTAGE_COMPLETE
	fx.vm("src", 1, true, e)
	probe, inst := fx.vm("src", 1, true, migration.QueueEntry{SourceHost: "h", SourceHostReadAt: now})
	require.Empty(t, fx.build(t).Admit(probe, inst))
	require.Equal(t, 3, fx.windowReads)

	fx.queueReads = 0
	fx.instanceReads = 0
	fx.windowReads = 0
	for range 32 {
		fx.vm("src", 1, true, warmEntry(now))
	}

	f := fx.build(t)
	require.Equal(t, 3, fx.windowReads)
	require.Equal(t, 1, fx.queueReads)
	require.Equal(t, 1, fx.instanceReads)
	require.Zero(t, fx.batchStateReads)
	require.Zero(t, fx.batchReads)
	require.Equal(t, "first", fx.batchConstraints["b1"][0].Name)
	require.True(t, f.Limited(probe, inst))
	require.Contains(t, f.Admit(probe, inst), `source "src"`)
	f.Reserve(probe, inst)
	require.Equal(t, 3, fx.windowReads)
}

func TestCreationForecast_WarmConstraintPeers(t *testing.T) {
	now := time.Now().UTC()
	fx := &forecastFixture{
		sources: map[string]string{"src": sourceLimitTwo},
		constraints: []api.BatchConstraint{
			{Name: "older", IncludeExpression: "bad ("},
			{Name: "newer", IncludeExpression: "true", MaxConcurrentInstances: 2},
		},
	}

	// Only one warm worker fits next to a single persisted peer.
	for _, status := range []api.MigrationStatusType{api.MIGRATIONSTATUS_WORKER_DONE, api.MIGRATIONSTATUS_POST_IMPORT, api.MIGRATIONSTATUS_FINAL_IMPORT} {
		t.Run(string(status), func(t *testing.T) {
			trial := *fx
			trial.sources = map[string]string{"src": sourceLimitTwo, "other": noHostLimit}
			trial.vm("src", 1, true, warmEntry(now))
			trial.vm("src", 1, true, warmEntry(now))
			peer := migration.QueueEntry{MigrationStatus: status}
			trial.vm("other", 1, true, peer)
			probe, inst := trial.vm("src", 1, true, migration.QueueEntry{})
			for n := 1; n <= 2; n++ {
				f := trial.build(t)
				require.Empty(t, f.Admit(probe, inst))
				f.Reserve(probe, inst)
				require.Equal(t, n == 1, f.Admit(probe, inst) != "")
				require.Equal(t, n, trial.windowReads)
				require.Equal(t, 2*n, trial.instanceReads)
				trial.vm("other", 1, true, peer)
			}
		})
	}
}

func TestCreationForecast_WarmConstraintBudget(t *testing.T) {
	now := time.Now().UTC()
	for _, tc := range []struct {
		name  string
		peers int
		gets  int
	}{
		{"below", 1021, 2},
		{"growth", 1022, 1},
		{"above", 1023, 1},
		{"exact", 1021, 2},
		{"topups", 1022, 0},
		{"complete", 1022, 0},
		{"irrelevant", 0, 2},
		{"exhausted", 2047, 0},
		{"peer error", 1022, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := &forecastCursors{}
			fx := &forecastFixture{
				sources:     map[string]string{"src": sourceLimitTwo, "first": forecastImportOnly, "other": noHostLimit},
				constraints: []api.BatchConstraint{forecastRule("false", 0)},
				cursors:     c,
			}

			if tc.name == "peer error" {
				fx.peerErr = errors.New("Failed to read peers")
			}

			if tc.name == "topups" {
				fx.configs = map[string]api.BatchConfig{"b1": {PrecutoverTopup: api.PRECUTOVERTOPUP_BOUNDED}}
			}

			e := warmEntry(now)
			if tc.name == "complete" {
				e.ImportStage = migration.IMPORTSTAGE_COMPLETE
			}

			fx.vm("src", 1, true, e)
			first := migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_CREATING}
			if tc.name == "exact" {
				fx.vm("first", 1, false, first)
			}

			fx.vm("src", 1, true, warmEntry(now))
			if tc.name != "exact" {
				fx.vm("first", 1, false, first)
			}

			for range tc.peers {
				fx.vm("other", 1, false, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_WORKER_DONE})
			}

			if tc.name == "irrelevant" {
				for range 700 {
					for _, status := range []api.MigrationStatusType{api.MIGRATIONSTATUS_WAITING, api.MIGRATIONSTATUS_BLOCKED, api.MIGRATIONSTATUS_BACKGROUND_IMPORT} {
						fx.vm("other", 1, true, migration.QueueEntry{MigrationStatus: status})
					}
				}
			}

			// A cheaper constrained batch still gets a prediction if an expensive lookup was skipped.
			extra := 0
			if tc.gets == 1 || tc.name == "exhausted" || tc.name == "complete" || tc.name == "peer error" {
				cheap := warmEntry(now)
				cheap.BatchName = "cheap"
				fx.vm("other", 1, true, cheap)
				extra++
			}

			p, inst := fx.vm("src", 1, false, migration.QueueEntry{})
			q, qi := fx.vm("first", 1, false, migration.QueueEntry{})
			f := fx.build(t)
			require.Equal(t, tc.gets+extra, c.gets)
			require.Equal(t, tc.gets == 2 || tc.name == "topups", f.Admit(p, inst) != "")
			require.NotEmpty(t, f.Admit(q, qi))
			if fx.peerErr != nil {
				_, err := f.CandidateWindow(t.Context(), p)
				require.ErrorIs(t, err, fx.peerErr)
			} else {
				require.Empty(t, forecastDecision(t, f, p).Wait)
			}
		})
	}
}

const (
	forecastConstraintWait = "Waiting to create the migration worker: a batch constraint has reached its maximum number of concurrent instances"
	forecastWindowWait     = "Waiting to create the migration worker: no migration window is available"
)

func forecastRule(expression string, limit int) api.BatchConstraint {
	return api.BatchConstraint{Name: "rule", IncludeExpression: expression, MaxConcurrentInstances: limit}
}

func forecastSlot(name string, start time.Time, capacity int) migration.Window {
	return migration.Window{Name: name, Start: start, End: start.Add(2 * time.Hour), Config: api.MigrationWindowConfig{Capacity: capacity}}
}

func forecastDecision(t *testing.T, f *migration.CreationForecast, entry migration.QueueEntry) migration.CreationWindowDecision {
	t.Helper()

	d, err := f.CandidateWindow(t.Context(), entry)
	require.NoError(t, err)
	return d
}

func TestCreationForecast_CandidateWindowDispatch(t *testing.T) {
	for _, name := range []string{"empty", "constraint", "two", "override", "begun", "full", "assigned", "locked", "short", "fits", "alternative", "lead", "far", "projected"} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				now := time.Now().UTC()
				fx := forecastSnapshot()
				fx.vm("src", 1, false, migration.QueueEntry{SourceHost: "h", SourceHostReadAt: now})
				open := forecastSlot("open", now.Add(-time.Hour), 1)
				near := forecastSlot("near", now.Add(migration.FinalOnlyCreateLead), 1)
				var wait string
				var peer migration.QueueEntry
				switch name {
				case "empty":
				case "constraint", "two", "override", "projected":
					fx.constraints = []api.BatchConstraint{forecastRule("true", 1)}
					peer, _ = fx.vm("other", 1, false, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_WORKER_DONE})
					wait = forecastConstraintWait
					switch name {
					case "two":
						fx.constraints[0].MaxConcurrentInstances = 2
						wait = ""
					case "override":
						fx.constraints[0].IncludeExpression = "cpus == 2"
						fx.instances[0].Overrides.CPUs = 2
						fx.instances[1].Properties.CPUs = 2
					case "projected":
						fx.constraints = append(fx.constraints, forecastRule("cpus == 2", 2))
						fx.instances[1].Properties.CPUs = 2
						fx.entries[1].MigrationStatus = api.MIGRATIONSTATUS_WAITING
						peer = fx.entries[1]
					}

				case "lead", "far":
					if name == "far" {
						near.Start = near.Start.Add(time.Nanosecond)
						wait = migration.CreationWaitMessage("the migration window starts at " + near.Start.Format(time.RFC3339))
					}

					fx.windows = migration.Windows{near}
				default:
					fx.windows = migration.Windows{open}
					switch name {
					case "assigned":
						fx.entries[0].MigrationWindowName = sql.NullString{String: open.Name, Valid: true}
					case "full":
						fx.blockWindow(true)
						wait = forecastWindowWait
					case "locked":
						fx.windows[0].Lockout = now.Add(-time.Minute)
						wait = forecastWindowWait
					case "short", "fits", "alternative":
						fx.constraints = []api.BatchConstraint{{IncludeExpression: "true", MinInstanceBootTime: api.AsDuration(5 * time.Minute)}}
						fx.windows[0].End = now.Add(6 * time.Minute)
						switch name {
						case "short":
							wait = forecastWindowWait
						case "fits":
							fx.windows[0].End = fx.windows[0].End.Add(time.Nanosecond)
						case "alternative":
							fx.windows = append(fx.windows, near)
							fx.selected = 1
						}
					}
				}

				e := fx.entries[0]
				f := fx.build(t)
				twin := *fx
				twin.entries = slices.Clone(fx.entries)
				twin.entries[0].MigrationStatus = api.MIGRATIONSTATUS_IDLE
				if name == "projected" {
					f.ReserveWindow(peer, forecastDecision(t, f, peer))
					twin.entries[1].MigrationStatus = api.MIGRATIONSTATUS_POST_IMPORT
				}

				d := forecastDecision(t, f, e)
				require.Equal(t, wait, d.Wait)
				require.Equal(t, len(fx.windows) > 0, d.Configured)
				require.Equal(t, name == "lead" || name == "alternative", d.Near)
				unavailable := wait == forecastConstraintWait || wait == forecastWindowWait
				if unavailable {
					require.Nil(t, d.Window)
				} else if d.Configured {
					require.Equal(t, &fx.windows[fx.selected], d.Window)
				} else {
					require.Equal(t, &migration.Window{}, d.Window)
				}

				want := api.WORKERCOMMAND_FINALIZE_IMPORT
				if d.Near || wait != "" {
					want = api.WORKERCOMMAND_IDLE
				}

				twin.poll(t, unavailable, want)
			})
		})
	}
}

func TestCreationForecast_ConstraintPrecedence(t *testing.T) {
	for _, name := range []string{"newer", "reversed", "overlap", "disjoint", "unlimited", "nonmatching"} {
		t.Run(name, func(t *testing.T) {
			fx := forecastSnapshot()
			fx.constraints = []api.BatchConstraint{forecastRule("true", 1), forecastRule("cpus == 2", 2)}
			fx.constraints[1].Name = "narrow"
			a, _ := fx.vm("src", 1, false, migration.QueueEntry{})
			b, _ := fx.vm("other", 1, false, migration.QueueEntry{})
			fx.instances[0].Properties.CPUs = 2
			fx.instances[1].Properties.CPUs = 1
			switch name {
			case "newer", "reversed":
				fx.vm("other", 1, false, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_WORKER_DONE})
				fx.instances[2].Properties.CPUs = 2
				if name == "reversed" {
					slices.Reverse(fx.constraints)
				}

			case "disjoint":
				fx.constraints[0].IncludeExpression = "cpus == 1"
			case "unlimited":
				fx.constraints = []api.BatchConstraint{forecastRule("true", 0)}
			case "nonmatching":
				fx.constraints = []api.BatchConstraint{forecastRule("cpus == 1", 1)}
				fx.entries[0].MigrationStatus = api.MIGRATIONSTATUS_WORKER_DONE
			}

			for pass := 1; pass <= 2; pass++ {
				f := fx.build(t)
				if name != "nonmatching" {
					for range 3 {
						d := forecastDecision(t, f, a)
						require.Equal(t, name == "reversed", d.Wait != "")
					}

					f.ReserveWindow(a, forecastDecision(t, f, a))
				}

				d := forecastDecision(t, f, b)
				require.Equal(t, name == "overlap" || name == "newer" || name == "reversed", d.Wait != "")
				require.Equal(t, pass, fx.queueReads)
				require.Equal(t, pass, fx.windowReads)
				reads := pass
				if name == "newer" || name == "reversed" || name == "nonmatching" {
					reads += pass
				}

				require.Equal(t, reads, fx.instanceReads)
			}
		})
	}
}

func TestCreationForecast_WarmWindowCapacity(t *testing.T) {
	now := time.Now().UTC()
	for _, tc := range []struct {
		capacity int
		assigned int
		own      bool
		other    bool
		held     bool
	}{
		{capacity: 3, assigned: 5},
		{capacity: 3, assigned: 3},
		{capacity: 3, assigned: 2, held: true},
		{capacity: 0, assigned: 5, held: true},

		// A worker that already holds a place of the full window keeps it.
		{capacity: 3, assigned: 2, own: true, held: true},
		{capacity: 3, assigned: 5, own: true, held: true},

		// The places of a window with the same name in another batch do not count.
		{capacity: 1, assigned: 1, other: true, held: true},
	} {
		fx := &forecastFixture{
			sources: map[string]string{"src": `{"host_session_limit": -1, "host_nfc_memory_limit_mib": -1, "import_limit": 1}`},
			targets: map[string]string{"tgt": `{}`},
			windows: migration.Windows{{Name: "w", Start: now.Add(-time.Hour), End: now.Add(time.Hour), Config: api.MigrationWindowConfig{Capacity: tc.capacity}}},
		}

		// The window has begun; the finished VMs of the batch hold its places.
		warm := warmEntry(now)
		if tc.own {
			warm.MigrationWindowName = sql.NullString{String: "w", Valid: true}
		}

		fx.vm("src", 1, true, warm)
		for range tc.assigned {
			done := migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_WORKER_DONE, ImportStage: migration.IMPORTSTAGE_COMPLETE, MigrationWindowName: sql.NullString{String: "w", Valid: true}}
			if tc.other {
				done.BatchName = "b2"
			}

			fx.vm("other", 1, true, done)
		}

		want := api.WORKERCOMMAND_IDLE
		if tc.held {
			want = api.WORKERCOMMAND_FINALIZE_IMPORT
		}

		fx.poll(t, !tc.held, want)
		probe, inst := fx.vm("src", 1, true, migration.QueueEntry{BatchName: "pb"})
		if tc.held {
			require.Contains(t, fx.build(t).Admit(probe, inst), `source "src"`, tc)
		} else {
			require.Empty(t, fx.build(t).Admit(probe, inst), tc)
		}
	}
}

func TestCreationForecast_ProjectedViews(t *testing.T) {
	now := time.Now().UTC()
	for _, tc := range []struct {
		stored   string
		capacity int
		limit    int
		free     int
	}{
		{"", 2, 2, 1},
		{"", 0, 2, 1},
		{"", 1, 0, 0},
		{"w2", 2, 0, 1},
		{"w2", 1, 0, 0},
		{"w1", 1, 0, 0},
	} {
		t.Run(fmt.Sprint(tc), func(t *testing.T) {
			fx := forecastSnapshot()
			fx.constraints = []api.BatchConstraint{forecastRule("true", tc.limit)}
			fx.windows = migration.Windows{forecastSlot("w1", now.Add(-4*time.Hour), 1), forecastSlot("w2", now.Add(-time.Hour), tc.capacity)}
			stored := sql.NullString{String: tc.stored, Valid: tc.stored != ""}
			a, _ := fx.vm("src", 1, false, migration.QueueEntry{MigrationWindowName: stored})
			b, _ := fx.vm("src", 1, false, migration.QueueEntry{})
			c, _ := fx.vm("src", 1, false, migration.QueueEntry{})
			other, _ := fx.vm("other", 1, false, migration.QueueEntry{BatchName: "other"})
			f := fx.build(t)
			d := forecastDecision(t, f, a)
			require.Equal(t, "w2", d.Window.Name)
			forecastDecision(t, f, b)
			for range 2 {
				f.ReserveWindow(a, d)
				require.Equal(t, d.Window, forecastDecision(t, f, a).Window)
			}

			require.Equal(t, stored, a.MigrationWindowName)

			// The forecast writes no queue entry, so the stored assignment stays.
			require.Nil(t, fx.updated)
			require.Empty(t, forecastDecision(t, f, other).Wait)
			next := forecastDecision(t, f, b)
			require.Equal(t, tc.free == 1, next.Wait == "")
			f.ReserveWindow(b, next)
			require.Equal(t, forecastWindowWait, forecastDecision(t, f, c).Wait)
			require.Equal(t, 1, fx.queueReads)
			require.Equal(t, 1, fx.instanceReads)
			require.Equal(t, 2, fx.windowReads)
		})
	}

	for _, status := range []api.MigrationStatusType{api.MIGRATIONSTATUS_WAITING, api.MIGRATIONSTATUS_IDLE, api.MIGRATIONSTATUS_ERROR, api.MIGRATIONSTATUS_WORKER_DONE} {
		fx := forecastSnapshot()
		fx.windows = migration.Windows{forecastSlot("w", now.Add(-time.Hour), 1)}
		fx.vm("other", 1, true, migration.QueueEntry{MigrationStatus: status, MigrationWindowName: sql.NullString{Valid: true, String: "w"}})
		b, _ := fx.vm("src", 1, false, migration.QueueEntry{})
		require.Equal(t, forecastWindowWait, forecastDecision(t, fx.build(t), b).Wait, status)
	}
}

func Test515HeldPeer(t *testing.T) {
	now := time.Now().UTC()
	fx := forecastSnapshot()
	fx.sources["src"] = forecastRefusedSource
	fx.constraints = []api.BatchConstraint{forecastRule("true", 1)}
	fx.windows = migration.Windows{forecastSlot("first", now.Add(-time.Hour), 2)}
	owner := warmEntry(now)
	owner.ImportStage = migration.IMPORTSTAGE_COMPLETE
	owner.MigrationWindowName = sql.NullString{String: "first", Valid: true}
	a, _ := fx.vm("src", 1, true, owner)
	b, _ := fx.vm("other", 1, true, warmEntry(now))
	svc, ok := fx.service(t).(migration.QueueService)
	require.True(t, ok)

	require.Equal(t, api.WORKERCOMMAND_IDLE, completeWindowPoll(t, svc, a.InstanceUUID).Command)
	held, err := svc.GetByInstanceUUID(t.Context(), a.InstanceUUID)
	require.NoError(t, err)
	require.Contains(t, held.MigrationStatusMessage, "Post-import is on hold")
	require.Equal(t, api.MIGRATIONSTATUS_IDLE, held.MigrationStatus)
	require.Equal(t, migration.IMPORTSTAGE_COMPLETE, held.ImportStage)
	require.Equal(t, a.MigrationWindowName, held.MigrationWindowName)

	requireWindowLimit(t, svc, b)
	require.Equal(t, api.WORKERCOMMAND_IDLE, completeWindowPoll(t, svc, b.InstanceUUID).Command)
	f, err := svc.NewCreationForecast(t.Context())
	require.NoError(t, err)
	require.Equal(t, forecastWindowWait, forecastDecision(t, f, b).Wait)

	// Keep the stored assignment while its window expires.
	next := forecastSlot("next", now.Add(-time.Hour), 2)
	fx.windows = migration.Windows{forecastSlot("first", now.Add(-4*time.Hour), 2), next}
	f, err = svc.NewCreationForecast(t.Context())
	require.NoError(t, err)
	d := forecastDecision(t, f, b)
	require.Empty(t, d.Wait)
	require.Equal(t, &next, d.Window)
	require.Equal(t, api.WORKERCOMMAND_FINALIZE_IMPORT, completeWindowPoll(t, svc, b.InstanceUUID).Command)
	started, err := svc.GetByInstanceUUID(t.Context(), b.InstanceUUID)
	require.NoError(t, err)
	require.Equal(t, sql.NullString{String: next.Name, Valid: true}, started.MigrationWindowName)
}

func Test515ForecastProjectionOnce(t *testing.T) {
	now := time.Now().UTC()
	for _, tc := range []struct {
		name     string
		stored   string
		capacity int
		limit    int
	}{
		{"live", "open", 3, 2},
		{"last free place", "open", 2, 2},
		{"expired", "old", 3, 1},
		{"replacement full", "old", 1, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fx := forecastSnapshot()
			open := forecastSlot("open", now.Add(-time.Hour), tc.capacity)
			fx.windows = migration.Windows{forecastSlot("old", now.Add(-4*time.Hour), 2), open}
			fx.constraints = []api.BatchConstraint{forecastRule("true", tc.limit)}
			owner := warmEntry(now)
			owner.ImportStage = migration.IMPORTSTAGE_COMPLETE
			owner.MigrationWindowName = sql.NullString{String: tc.stored, Valid: true}
			a, _ := fx.vm("src", 1, true, owner)
			b, _ := fx.vm("other", 1, false, migration.QueueEntry{})
			c, _ := fx.vm("other", 1, false, migration.QueueEntry{})
			svc, ok := fx.service(t).(migration.QueueService)
			require.True(t, ok)
			f, err := svc.NewCreationForecast(t.Context())
			require.NoError(t, err)
			require.Equal(t, &open, forecastDecision(t, f, a).Window)

			d := forecastDecision(t, f, b)
			if tc.limit == 1 || tc.capacity == 1 {
				require.Equal(t, forecastWindowWait, d.Wait)
				require.Nil(t, d.Window)
			} else {
				require.Empty(t, d.Wait)
				require.Equal(t, &open, d.Window)
				f.ReserveWindow(b, d)
				require.Equal(t, forecastWindowWait, forecastDecision(t, f, c).Wait)
			}

			stored, err := svc.GetByInstanceUUID(t.Context(), a.InstanceUUID)
			require.NoError(t, err)
			require.Equal(t, &a, stored)
			require.Nil(t, fx.updated)
			require.Equal(t, 2, fx.instanceReads)
		})
	}
}

func TestCreationForecast_WindowChanged(t *testing.T) {
	for _, name := range []string{"below", "full", "other batch", "other window", "peer", "owner", "background"} {
		t.Run(name, func(t *testing.T) {
			fx := forecastSnapshot()
			open := forecastSlot("open", time.Now().Add(-time.Hour), 1)
			fx.windows = migration.Windows{open}
			a, inst := fx.vm("other", 1, name == "background", migration.QueueEntry{})
			b, _ := fx.vm("src", 1, false, migration.QueueEntry{})
			switch name {
			case "below":
				fx.windows[0].Config.Capacity = 2
			case "other batch":
				a.BatchName = "other"
				fx.entries[0] = a
			case "other window":
				fx.windows = append(fx.windows, forecastSlot("later", time.Now().Add(10*time.Minute), 1))
				fx.windows[0].End = time.Now().Add(4 * time.Minute)
			case "peer", "owner":
				fx.constraints = []api.BatchConstraint{forecastRule("true", 0)}
				fx.windows[0].Config.Capacity = 0
				if name == "owner" {
					b.MigrationWindowName = sql.NullString{Valid: true, String: "open"}
					fx.entries[1] = b
				}
			}

			f := fx.build(t)
			d := forecastDecision(t, f, b)
			require.False(t, f.WindowChanged(b, d))
			if name == "background" {
				require.Equal(t, api.WORKERCOMMAND_IMPORT_DISKS, f.Reserve(a, inst))
			} else {
				selected := forecastDecision(t, f, a)
				if name == "other window" {
					selected.Window = &fx.windows[1]
				}

				f.ReserveWindow(a, selected)
			}

			require.Equal(t, name == "full" || name == "peer", f.WindowChanged(b, d))
			if name == "peer" {
				next := forecastDecision(t, f, b)
				require.False(t, f.WindowChanged(b, next))
			}
		})
	}
}

func TestCreationForecast_WarmQueueReadError(t *testing.T) {
	now := time.Now().UTC()
	for _, fail := range []bool{false, true} {
		fx := &forecastFixture{sources: map[string]string{"src": `{"host_session_limit": -1, "host_nfc_memory_limit_mib": -1, "import_limit": 1}`}}
		fx.vm("src", 1, true, warmEntry(now))
		probe, inst := fx.vm("src", 1, true, migration.QueueEntry{BatchName: "pb"})
		if fail {
			fx.queueErr = errors.New("queue read failed")
		}

		// A worker whose window can not be resolved gets no prediction, as from the dispatch.
		if fail {
			require.Empty(t, fx.build(t).Admit(probe, inst))
		} else {
			require.Contains(t, fx.build(t).Admit(probe, inst), `source "src"`)
		}
	}
}

func TestCreationForecast_BlockedVMSetsTheLookaheadUnit(t *testing.T) {
	now := time.Now().UTC()
	onHost := migration.QueueEntry{SourceHost: "host-1", SourceHostReadAt: now}
	fx := &forecastFixture{sources: map[string]string{"src": hostLimitFour}, targets: map[string]string{"tgt": `{"worker_lookahead": 1}`}}
	for range 4 {
		creating := onHost
		creating.MigrationStatus = api.MIGRATIONSTATUS_CREATING
		fx.vm("src", 1, true, creating)
	}

	// The largest queued VM of the source is BLOCKED: two sessions.
	fx.vm("src", 2, true, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_BLOCKED})
	entry, inst := fx.vm("src", 1, true, onHost)
	f := fx.build(t)
	require.Empty(t, f.Admit(entry, inst))
	f.Reserve(entry, inst)
	require.Empty(t, f.Admit(entry, inst))
	f.Reserve(entry, inst)
	require.Contains(t, f.Admit(entry, inst), "worker_lookahead 1")
}

// The freshness boundary of an ESXi host read is exact: the forecast and the dispatch judge it at one frozen time.
func TestCreationForecast_HostFreshnessBoundary(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		now := time.Now().UTC()
		for _, tc := range []struct {
			name   string
			readAt time.Time
			fresh  bool
		}{
			{name: "read exactly SourceHostMaxAge ago", readAt: now.Add(-migration.SourceHostMaxAge), fresh: true},
			{name: "read one nanosecond later", readAt: now.Add(-migration.SourceHostMaxAge + time.Nanosecond), fresh: true},
			{name: "read one nanosecond earlier", readAt: now.Add(-migration.SourceHostMaxAge - time.Nanosecond)},
		} {
			// A candidate waits for a recent host, whatever the lookahead.
			fx := &forecastFixture{sources: map[string]string{"src": hostLimitFour}, targets: map[string]string{"tgt": `{"worker_lookahead": 1000}`}}
			entry, inst := fx.vm("src", 1, true, migration.QueueEntry{SourceHost: "host-1", SourceHostReadAt: tc.readAt})
			message := fx.build(t).Admit(entry, inst)
			if tc.fresh {
				require.Empty(t, message, tc.name)
			} else {
				require.Equal(t, hostWait, message, tc.name)
			}

			// Outstanding workers and a reservation hold a place only with a recent host.
			for _, worker := range []migration.QueueEntry{
				{MigrationStatus: api.MIGRATIONSTATUS_CREATING},
				{MigrationStatus: api.MIGRATIONSTATUS_IDLE},
				{MigrationStatus: api.MIGRATIONSTATUS_IDLE, ImportStage: migration.IMPORTSTAGE_FINAL},
				{},
			} {
				worker.SourceHost = "host-1"
				worker.SourceHostReadAt = tc.readAt
				fx := &forecastFixture{sources: map[string]string{"src": `{"host_session_limit": 4, "import_limit": 1}`}, targets: map[string]string{"tgt": `{}`}}
				entry, inst := fx.vm("src", 1, true, worker)
				probe, probeInst := fx.vm("src", 1, true, migration.QueueEntry{SourceHost: "host-2", SourceHostReadAt: now})
				f := fx.build(t)
				if worker.MigrationStatus == "" {
					f.Reserve(entry, inst)
				}

				if tc.fresh {
					require.NotEmpty(t, f.Admit(probe, probeInst), tc.name)
				} else {
					require.Empty(t, f.Admit(probe, probeInst), tc.name)
				}
			}

			// The dispatch decides the same at the same time.
			fx = &forecastFixture{sources: map[string]string{"src": hostLimitFour}, targets: map[string]string{"tgt": `{}`}}
			warm, _ := fx.vm("src", 1, true, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_IDLE, ImportStage: migration.IMPORTSTAGE_FINAL, SourceHost: "host-1", SourceHostReadAt: tc.readAt})
			op, err := fx.service(t).BeginWorkerPoll(context.Background(), warm.InstanceUUID)
			require.NoError(t, err)
			command := op.Command()
			op.Abort()
			want := api.WORKERCOMMAND_IDLE
			if tc.fresh {
				want = api.WORKERCOMMAND_FINALIZE_IMPORT
			}

			require.Equal(t, want, command.Command, tc.name)
		}
	})
}

func TestCreationForecast_InvalidPolicyOfTheQueuedLibrary(t *testing.T) {
	// nfc_sessions is valid only for the openvddk library: a queued vmware entry of this source has an invalid policy.
	const source = `{"host_session_limit": 4, "nfc_sessions": 1}`
	var props api.VMwareProperties
	require.NoError(t, json.Unmarshal([]byte(source), &props))
	_, policyErr := props.DiskPolicy(api.DISKLIBRARY_VMWARE)
	require.Error(t, policyErr)
	_, err := props.DiskPolicy(api.DISKLIBRARY_OPENVDDK)
	require.NoError(t, err)

	fx := &forecastFixture{sources: map[string]string{"src": source}, targets: map[string]string{"tgt": fmt.Sprintf(`{"worker_lookahead": %d}`, math.MaxInt)}}
	entry, inst := fx.vm("src", 1, true, migration.QueueEntry{})
	f := fx.build(t)
	require.True(t, f.Limited(entry, inst))
	require.Equal(t, migration.CreationWaitMessage(fmt.Sprintf(`the disk policy of source "src" for queued library "vmware" is invalid because %v. The source can be changed only when none of its instances is in a batch that is Running, Stopped or in Error.`, policyErr)), f.Admit(entry, inst))
}

func TestCreationForecast_FirstFinalRequalification(t *testing.T) {
	for _, status := range []api.MigrationStatusType{api.MIGRATIONSTATUS_CREATING, api.MIGRATIONSTATUS_IDLE} {
		for _, name := range []string{"empty", "begun", "lead", "far", "locked", "full", "constraint", "background"} {
			t.Run(string(status)+"/"+name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					fx := forecastSnapshot()
					now := time.Now().UTC()
					e := migration.QueueEntry{MigrationStatus: status, SourceHost: "h", SourceHostReadAt: now}
					if status == api.MIGRATIONSTATUS_CREATING {
						e.ImportStage = migration.IMPORTSTAGE_FINAL
					}

					fx.vm("src", 1, name == "background", e)
					fx.windows = migration.Windows{forecastSlot("w", now.Add(-time.Hour), 1)}
					want := api.WORKERCOMMAND_IDLE
					switch name {
					case "empty":
						fx.windows = nil
						fx.constraints = []api.BatchConstraint{forecastRule("true", 1)}
						want = api.WORKERCOMMAND_FINALIZE_IMPORT
					case "begun":
						want = api.WORKERCOMMAND_FINALIZE_IMPORT
					case "lead":
						fx.windows[0].Start = now.Add(migration.FinalOnlyCreateLead)
						want = api.WORKERCOMMAND_FINALIZE_IMPORT
					case "far", "background":
						fx.windows[0].Start = now.Add(migration.FinalOnlyCreateLead + time.Nanosecond)
						if name == "background" {
							want = api.WORKERCOMMAND_IMPORT_DISKS
						}

					case "locked":
						fx.windows[0].Lockout = now.Add(-time.Minute)
					case "full":
						fx.blockWindow(true)
					case "constraint":
						fx.windows = nil
						fx.blockWindow(false)
					}

					fx.checkDemand(t, want, "")
					p, _ := fx.vm("other", 1, false, migration.QueueEntry{})
					d := forecastDecision(t, fx.build(t), p)
					require.NotEmpty(t, d.Wait)
					require.Equal(t, name == "far" || name == "background", d.Window != nil)
				})
			})
		}
	}
}

func TestCreationForecast_OutstandingProjectionOrder(t *testing.T) {
	for _, constraint := range []bool{false, true} {
		for _, pair := range []string{"first-first", "first-warm", "warm-warm"} {
			t.Run(fmt.Sprint(pair, constraint), func(t *testing.T) {
				fx := &forecastFixture{sources: map[string]string{"a": forecastImportOnly, "b": forecastImportOnly}}
				if constraint {
					fx.constraints = []api.BatchConstraint{forecastRule("true", 1)}
				} else {
					fx.windows = migration.Windows{forecastSlot("w", time.Now().Add(-time.Hour), 1)}
				}

				for i, src := range []string{"a", "b"} {
					e := warmEntry(time.Now())
					if pair == "first-first" || (pair == "first-warm" && i == 0) {
						e.MigrationStatus = api.MIGRATIONSTATUS_CREATING
					}

					fx.vm(src, 1, false, e)
				}

				a, ai := fx.vm("a", 1, false, migration.QueueEntry{})
				b, bi := fx.vm("b", 1, false, migration.QueueEntry{})
				for range 2 {
					f := fx.build(t)
					require.NotEmpty(t, f.Admit(a, ai))
					require.Empty(t, f.Admit(b, bi))
					require.NotEmpty(t, forecastDecision(t, f, b).Wait)
					slices.Reverse(fx.entries)
				}
			})
		}
	}
}

func TestCreationForecast_WorkerAfterItsLastCopy(t *testing.T) {
	now := time.Now().UTC()
	fx := &forecastFixture{sources: map[string]string{"src": `{"host_session_limit": 4, "import_limit": 2, "nfc_sessions": 1}`}, targets: map[string]string{"tgt": `{}`}}
	fx.vm("src", 1, true, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_FINAL_IMPORT, ImportStage: migration.IMPORTSTAGE_FINAL, DiskLibrary: api.DISKLIBRARY_OPENVDDK, ChargedHost: "host-1", ChargedSessions: 1})
	fx.vm("src", 1, true, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_CREATING, ImportStage: migration.IMPORTSTAGE_COMPLETE, DiskLibrary: api.DISKLIBRARY_OPENVDDK, SourceHost: "host-1", SourceHostReadAt: now})

	// A worker for the post-import step copies no disk: neither the invalid policy of its vmware entry nor its missing host
	// makes it wait, and it holds no place, also with a valid policy and a recent host.
	complete, completeInst := fx.vm("src", 1, true, migration.QueueEntry{ImportStage: migration.IMPORTSTAGE_COMPLETE})
	valid, validInst := fx.vm("src", 1, true, migration.QueueEntry{ImportStage: migration.IMPORTSTAGE_COMPLETE, DiskLibrary: api.DISKLIBRARY_OPENVDDK, SourceHost: "host-1", SourceHostReadAt: now})
	probe, probeInst := fx.vm("src", 1, true, migration.QueueEntry{DiskLibrary: api.DISKLIBRARY_OPENVDDK, SourceHost: "host-1", SourceHostReadAt: now})
	f := fx.build(t)
	require.True(t, f.Limited(complete, completeInst))
	require.Empty(t, f.Admit(complete, completeInst))
	f.Reserve(complete, completeInst)
	require.Empty(t, f.Admit(valid, validInst))
	f.Reserve(valid, validInst)
	require.Empty(t, f.Admit(probe, probeInst))
	f.Reserve(probe, probeInst)
	require.Contains(t, f.Admit(probe, probeInst), `source "src" has no free import place`)
}

type forecastCursors struct {
	migration.CursorRepo
	cursor migration.QueueCursor
	disks  map[string]string
	getErr error
	setErr error
	gets   int
	sets   int
	writes int
}

func (c *forecastCursors) Get(context.Context, int64) (migration.QueueCursor, error) {
	c.gets++
	return c.cursor, c.getErr
}

func (c *forecastCursors) Complete(context.Context, int64, string) (map[string]string, error) {
	c.sets++
	return c.disks, c.setErr
}

func (c *forecastCursors) Invalidate(context.Context, int64, string) error {
	c.writes++
	c.disks = nil
	c.cursor.Preview = false
	return nil
}

func TestCreationForecast_WarmProjection(t *testing.T) {
	for _, stage := range []migration.ImportStage{migration.IMPORTSTAGE_FINAL, migration.IMPORTSTAGE_COMPLETE} {
		for _, name := range []string{"empty", "begun", "assigned", "future", "blocked", "recovery", "reset", "stopped", "invalid", "stale", "source", "target", "host", "topup", "refused"} {
			t.Run(string(stage)+"/"+name, func(t *testing.T) {
				fx := forecastSnapshot()
				cursors := &forecastCursors{}
				fx.cursors = cursors
				fx.constraints = []api.BatchConstraint{forecastRule("true", 1)}
				now := time.Now().UTC()
				e := warmEntry(now)
				e.ImportStage = stage
				e.BackgroundPasses = 3
				complete := stage == migration.IMPORTSTAGE_COMPLETE
				project := true
				full := ""
				switch name {
				case "begun", "assigned":
					fx.windows = migration.Windows{forecastSlot("w", now.Add(-time.Hour), 1)}
					if name == "assigned" {
						e.MigrationWindowName = sql.NullString{Valid: true, String: "w"}
					}

				case "future":
					fx.windows = migration.Windows{forecastSlot("w", now.Add(time.Minute), 1)}
					project = false
				case "blocked", "recovery", "reset":
					e.WorkerRecoverySince.Valid = name == "recovery"
					fx.batchMarked = map[string]bool{"b1": name == "reset"}
					project = false
				case "stopped":
					fx.batchStatus = map[string]api.BatchStatusType{"b1": api.BATCHSTATUS_STOPPED}
					project = complete
				case "invalid":
					e.DiskLibrary = forecastInvalidLibrary
					project = complete
				case "stale":
					e.SourceHost = ""
					project = complete
				case "source", "target", "host":
					full = name
					project = complete
				case "topup":
					e.BackgroundPasses = 1
					project = complete
				case "refused":
					// The poll gives the worker of a source that refused the login no command, also no conversion (#466).
					fx.sources["src"] = forecastRefusedSource
					project = false
				}

				fx.vm("src", 1, true, e)
				fx.occupy(full)
				if name == "blocked" {
					fx.blockWindow(false)
				}

				if name == "begun" && complete {
					twin := *fx
					twin.cursors = nil
					twin.poll(t, false, api.WORKERCOMMAND_POST_IMPORT)
				}

				p, _ := fx.vm("other", 1, false, migration.QueueEntry{})
				f := fx.build(t)
				d := forecastDecision(t, f, p)
				require.Equal(t, project || name == "blocked", d.Wait != "")
				if project && !complete {
					require.Equal(t, 1, cursors.gets)
				} else {
					require.Zero(t, cursors.gets)
				}

				require.Zero(t, cursors.sets)
				want := api.WORKERCOMMAND_IDLE
				if project && !complete {
					want = api.WORKERCOMMAND_FINALIZE_IMPORT
				} else if name == "topup" && !complete {
					want = api.WORKERCOMMAND_IMPORT_DISKS
				}

				fx.checkDemand(t, want, full)
			})
		}
	}
}

func TestCreationForecast_GuardedFinalProjection(t *testing.T) {
	const (
		final = api.WORKERCOMMAND_FINALIZE_IMPORT
		disks = api.WORKERCOMMAND_IMPORT_DISKS
		idle  = api.WORKERCOMMAND_IDLE
	)

	for _, tc := range []struct {
		name string
		want api.WorkerCommandType
		gets int
		sets int
	}{
		{"valid", final, 1, 1},
		{"legacy", final, 1, 0},
		{"override", final, 0, 0},
		{"zero", final, 0, 0},
		{"invalid", disks, 1, 1},
		{"first", disks, 1, 1},
		{"second", disks, 1, 1},
		{"unsupported", final, 1, 1},
		{"preview", disks, 1, 0},
		{"unnamed", final, 1, 0},
		{"used", idle, 1, 1},
		{"incapable", idle, 1, 1},
		{"batch", idle, 1, 1},
		{"metadata error", idle, 1, 0},
		{"set error", idle, 1, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fx := forecastSnapshot()
			now := time.Now().UTC()
			fx.windows = migration.Windows{forecastSlot("w", now.Add(-time.Hour), 1)}
			e := warmEntry(now)
			e.FinalGuardDiverted = tc.name == "used"
			c := &forecastCursors{cursor: migration.QueueCursor{Generation: "g"}, disks: map[string]string{"disk0": "uuid/1"}}
			fx.cursors = c
			full := ""
			switch tc.name {
			case "legacy":
				c.cursor.Generation = ""
				c.disks = nil
			case "override":
				fx.configs["b1"] = api.BatchConfig{AllowFullCopyAtFinalize: true}
				c.disks = nil
			case "zero":
				e.BackgroundPasses = 0
				c.disks = nil
			case "invalid":
				c.disks["disk0"] = "broken"
			case "first", "used", "incapable", "batch":
				c.disks = nil
				if tc.name == "batch" {
					full = "batch"
				}

			case "preview", "unnamed":
				c.cursor.Preview = true
			case "metadata error":
				c.getErr = errors.New("Failed to read cursor")
			case "set error":
				c.setErr = errors.New("Failed to read disks")
			}

			fx.vm("src", 1, tc.name != "incapable", e)
			disks := &fx.instances[0].Properties.Disks
			switch tc.name {
			case "second", "unsupported":
				*disks = append(*disks, api.InstancePropertiesDisk{Name: "disk1", Supported: tc.name == "second", BackgroundImportVerified: true})
				fx.sources["src"] = forecastImportOnly
			case "unnamed":
				(*disks)[0].Name = ""
			case "first":
				(*disks)[0].Supported = false
			}

			fx.occupy(full)
			p, _ := fx.vm("other", 1, false, migration.QueueEntry{})
			twin := *fx
			dispatch := *c
			dispatch.CursorRepo = cursorStub{}
			twin.cursors = &dispatch
			twin.refused = tc.name == "used" || tc.name == "incapable"
			if c.getErr == nil && c.setErr == nil {
				twin.poll(t, false, tc.want)
			}

			f := fx.build(t)
			require.Equal(t, tc.want == final, forecastDecision(t, f, p).Wait != "")
			require.Equal(t, tc.gets, c.gets)
			require.Equal(t, tc.sets, c.sets)
			fx.checkDemand(t, tc.want, full)
			require.Zero(t, c.writes)
			require.Nil(t, fx.updated)
		})
	}
}

func TestCreationForecast_HoldDiscount(t *testing.T) {
	now := time.Now().UTC()
	sessions := migration.HostSessionsBucket("src", "h")
	memory := migration.HostMemoryBucket("src", "h")
	// A VMware disk uses one session and 4 MiB including its query session.
	for _, tc := range []struct {
		name   string
		props  string
		bucket migration.Bucket
		unit   int
	}{
		{"sessions", `{"host_session_limit":2,"host_nfc_memory_limit_mib":-1}`, sessions, 1},
		{"memory", `{"host_session_limit":-1,"host_nfc_memory_limit_mib":8,"nfc_buffer_size_64kb":32,"nfc_buffer_count":1}`, memory, 4096},
	} {
		for _, kind := range []string{"topup", "diversion", "background", "first", "creating", "final", "running", "floating"} {
			t.Run(tc.name+"/"+kind, func(t *testing.T) {
				fx := &forecastFixture{
					sources: map[string]string{"src": tc.props},
					targets: map[string]string{"tgt": "{}"},
					configs: map[string]api.BatchConfig{"b1": {PrecutoverTopup: api.PRECUTOVERTOPUP_BOUNDED}},
				}

				fx.vm("src", 1, true, warmEntry(now))
				other := warmEntry(now)
				other.BatchName = "b2"
				switch kind {
				case "topup":
					other.BatchName = "b1"
				case "diversion":
					fx.cursors = &forecastCursors{cursor: migration.QueueCursor{Generation: "g"}}
				case "background":
					other.ImportStage = migration.IMPORTSTAGE_BACKGROUND
				case "first":
					other.ImportStage = migration.IMPORTSTAGE_BACKGROUND
					other.BackgroundPasses = 0
				case "creating":
					other.MigrationStatus = api.MIGRATIONSTATUS_CREATING
				case "final":
					fx.configs["b2"] = api.BatchConfig{AllowFullCopyAtFinalize: true}
				case "running", "floating":
					other.MigrationStatus = api.MIGRATIONSTATUS_BACKGROUND_IMPORT
					other.ChargedSessions = 1
					if kind == "floating" {
						other.SourceHost = ""
					}
				}

				fx.vm("src", 1, true, other)
				waiting := migration.QueueEntry{SourceHost: "h", SourceHostReadAt: now}
				one, small := fx.vm("src", 1, true, waiting)
				two, large := fx.vm("src", 2, true, waiting)
				f := fx.build(t)
				refusal := f.AdmitDetail(one, small)
				require.Contains(t, refusal.Wait, "no free NFC "+tc.name)
				require.Equal(t, map[migration.Bucket]int{tc.bucket: tc.unit}, refusal.HostNeed)

				apply := func(enabled bool, bucket migration.Bucket, units int) {
					hold := migration.Waiter{Entry: two.InstanceUUID, Need: map[migration.Bucket]int{bucket: units * tc.unit}}
					f.ApplyCreationHolds(migration.CreationHoldSnapshot{Enabled: enabled, Holds: []migration.Waiter{hold}})
				}

				f.ApplyCreationHolds(migration.CreationHoldSnapshot{Enabled: true})
				require.Equal(t, refusal.Wait, f.Admit(one, small))
				f = fx.build(t)
				wrong := tc.bucket
				wrong.Host = "elsewhere"
				apply(true, wrong, 2)
				require.Equal(t, refusal.Wait, f.Admit(one, small))
				f = fx.build(t)
				wrong = tc.bucket
				wrong.Scope = "another"
				apply(true, wrong, 2)
				require.Equal(t, refusal.Wait, f.Admit(one, small))
				f = fx.build(t)
				apply(false, tc.bucket, 2)
				require.Equal(t, refusal.Wait, f.Admit(one, small))

				f = fx.build(t)
				apply(true, tc.bucket, 1)
				require.NotEmpty(t, f.Admit(two, large))

				// A pending first copy or final import keeps its unit: the repeat takes the room beside the hold, and the
				// host is full.
				if kind == "first" || kind == "creating" || kind == "final" {
					require.Equal(t, refusal.Wait, f.Admit(one, small))
				} else {
					require.Empty(t, f.Admit(one, small))
					f.Reserve(one, small)
					require.Equal(t, refusal.Wait, f.Admit(one, small))
				}

				f = fx.build(t)
				apply(true, tc.bucket, 2)
				require.Empty(t, f.Admit(one, small))
				require.Equal(t, kind == "topup" || kind == "diversion" || kind == "background", f.Admit(two, large) == "")
				f.Reserve(one, small)
				require.NotEmpty(t, f.Admit(two, large))
			})
		}
	}
}

func TestCreationForecast_IndependentHoldLimits(t *testing.T) {
	fx := &forecastFixture{
		sources: map[string]string{"src": `{"host_session_limit":2,"host_nfc_memory_limit_mib":8,"nfc_buffer_size_64kb":32,"nfc_buffer_count":1}`},
		targets: map[string]string{"tgt": "{}"},
		configs: map[string]api.BatchConfig{"b1": {PrecutoverTopup: api.PRECUTOVERTOPUP_BOUNDED}},
	}

	now := time.Now().UTC()
	fx.vm("src", 2, true, warmEntry(now))
	e := migration.QueueEntry{SourceHost: "h", SourceHostReadAt: now}
	vmware, a := fx.vm("src", 1, true, e)
	e.DiskLibrary = api.DISKLIBRARY_OPENVDDK
	open, b := fx.vm("src", 1, true, e)
	f := fx.build(t)
	hold := migration.Waiter{Entry: open.InstanceUUID, Need: f.AdmitDetail(open, b).HostNeed}
	require.Equal(t, map[migration.Bucket]int{
		migration.HostSessionsBucket("src", "h"): 1,
		migration.HostMemoryBucket("src", "h"):   2048,
	}, hold.Need)
	f.ApplyCreationHolds(migration.CreationHoldSnapshot{Enabled: true, Holds: []migration.Waiter{hold}})
	require.Contains(t, f.Admit(vmware, a), "no free NFC memory")
	require.Empty(t, f.Admit(open, b))
	f.Reserve(open, b)
	require.Contains(t, f.Admit(open, b), "no free NFC sessions")
}

// TestCreationForecast_HoldBlockedRepeats pins how a live hold changes the count of the predicted repeats (#248): they
// count only up to the room that the dispatch leaves them beside the held need.
func TestCreationForecast_HoldBlockedRepeats(t *testing.T) {
	now := time.Now().UTC()
	repeat := migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_IDLE, ImportStage: migration.IMPORTSTAGE_BACKGROUND, SourceHost: "h", SourceHostReadAt: now, BackgroundPasses: 1}
	waiting := migration.QueueEntry{SourceHost: "h", SourceHostReadAt: now}
	hold := func(bucket migration.Bucket, need int) migration.CreationHoldSnapshot {
		return migration.CreationHoldSnapshot{Enabled: true, Holds: []migration.Waiter{{Entry: uuid.New(), Need: map[migration.Bucket]int{bucket: need}}}}
	}

	t.Run("more predicted repeats than the limit takes", func(t *testing.T) {
		// A VMware disk takes one session. With a limit of 1 the hold leaves the two predicted repeats no room: none of
		// them can start, so the held first copy fits.
		fx := &forecastFixture{sources: map[string]string{"src": `{"host_session_limit":1,"host_nfc_memory_limit_mib":-1}`}, targets: map[string]string{"tgt": "{}"}}
		fx.vm("src", 1, true, repeat)
		fx.vm("src", 1, true, repeat)
		first, firstInst := fx.vm("src", 1, true, waiting)
		f := fx.build(t)
		require.NotEmpty(t, f.Admit(first, firstInst))
		f.ApplyCreationHolds(hold(migration.HostSessionsBucket("src", "h"), 1))
		require.Empty(t, f.Admit(first, firstInst))
		f.Reserve(first, firstInst)
		require.NotEmpty(t, f.Admit(first, firstInst))
	})

	t.Run("predicted repeats beyond the room do not count", func(t *testing.T) {
		// A limit of 4 and three predicted repeats of 2 sessions: beside a hold of 2 they can take only 2.
		fx := &forecastFixture{sources: map[string]string{"src": `{"host_session_limit":4,"host_nfc_memory_limit_mib":-1}`}, targets: map[string]string{"tgt": "{}"}}
		for range 3 {
			fx.vm("src", 2, true, repeat)
		}

		first, firstInst := fx.vm("src", 2, true, waiting)
		f := fx.build(t)
		require.NotEmpty(t, f.Admit(first, firstInst))
		f.ApplyCreationHolds(hold(migration.HostSessionsBucket("src", "h"), 2))
		require.Empty(t, f.Admit(first, firstInst))
		f.Reserve(first, firstInst)
		require.NotEmpty(t, f.Admit(first, firstInst))
	})

	t.Run("a held VM whose worker exists counts once", func(t *testing.T) {
		// A limit of 4, two predicted repeats of 2 sessions, and the hold of VM A, whose worker now waits for its first
		// copy (2): the repeats can take 2 beside the hold, so the host is full and VM B waits.
		fx := &forecastFixture{sources: map[string]string{"src": `{"host_session_limit":4,"host_nfc_memory_limit_mib":-1}`}, targets: map[string]string{"tgt": "{}"}}
		fx.vm("src", 2, true, repeat)
		fx.vm("src", 2, true, repeat)
		created := waiting
		created.MigrationStatus = api.MIGRATIONSTATUS_CREATING
		a, _ := fx.vm("src", 2, true, created)
		b, bInst := fx.vm("src", 2, true, waiting)
		f := fx.build(t)
		snapshot := hold(migration.HostSessionsBucket("src", "h"), 2)
		snapshot.Holds[0].Entry = a.InstanceUUID
		f.ApplyCreationHolds(snapshot)
		require.Contains(t, f.Admit(b, bInst), "no free NFC sessions")
	})

	t.Run("the need of a better-ranked waiter decides the room", func(t *testing.T) {
		// A limit of 3 and two predicted repeats of 2 sessions. A final import that waits for its target (it is not in the
		// forecast) needs 1 session and goes before the held first copy (2): the dispatch keeps only that 1 session from
		// the repeats, so a repeat takes 2 and the held first copy does not fit.
		fx := &forecastFixture{sources: map[string]string{"src": `{"host_session_limit":3,"host_nfc_memory_limit_mib":-1}`}, targets: map[string]string{"tgt": "{}"}}
		fx.vm("src", 2, true, repeat)
		fx.vm("src", 2, true, repeat)
		first, firstInst := fx.vm("src", 2, true, waiting)
		f := fx.build(t)
		bucket := migration.HostSessionsBucket("src", "h")
		snapshot := hold(bucket, 2)
		snapshot.HeadNeeds = map[migration.Bucket]int{bucket: 1}
		f.ApplyCreationHolds(snapshot)
		require.Contains(t, f.Admit(first, firstInst), "no free NFC sessions")

		// When the hold is the head, the repeats can take only 1 session, and the held first copy fits.
		f = fx.build(t)
		snapshot.HeadNeeds = map[migration.Bucket]int{bucket: 2}
		f.ApplyCreationHolds(snapshot)
		require.Empty(t, f.Admit(first, firstInst))
	})

	t.Run("a held VM that started its copy after the snapshot holds nothing", func(t *testing.T) {
		// A limit of 2: the held VM H now copies (1 session) and one repeat is predicted (1). The stale hold of H must not
		// free the repeat a second time, so VM B waits.
		fx := &forecastFixture{sources: map[string]string{"src": `{"host_session_limit":2,"host_nfc_memory_limit_mib":-1}`}, targets: map[string]string{"tgt": "{}"}}
		h, _ := fx.vm("src", 1, true, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_BACKGROUND_IMPORT, ChargedHost: "h", ChargedSessions: 1})
		fx.vm("src", 1, true, repeat)
		b, bInst := fx.vm("src", 1, true, waiting)
		f := fx.build(t)
		snapshot := hold(migration.HostSessionsBucket("src", "h"), 1)
		snapshot.Holds[0].Entry = h.InstanceUUID
		f.ApplyCreationHolds(snapshot)
		require.Contains(t, f.Admit(b, bInst), "no free NFC sessions")
	})

	t.Run("a head that started its copy after the snapshot frees nothing", func(t *testing.T) {
		// A limit of 4. The head D (2 sessions) started its copy after the snapshot, the held VM H needs 1, and one repeat
		// is predicted (1). The snapshot head of 2 is stale and the next head is not known, so this pass discounts nothing:
		// H fits, and VM B does not.
		fx := &forecastFixture{sources: map[string]string{"src": `{"host_session_limit":4,"host_nfc_memory_limit_mib":-1}`}, targets: map[string]string{"tgt": "{}"}}
		d, _ := fx.vm("src", 1, true, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_BACKGROUND_IMPORT, ChargedHost: "h", ChargedSessions: 2})
		fx.vm("src", 1, true, repeat)
		h, hInst := fx.vm("src", 1, true, waiting)
		b, bInst := fx.vm("src", 1, true, waiting)
		f := fx.build(t)
		bucket := migration.HostSessionsBucket("src", "h")
		snapshot := hold(bucket, 1)
		snapshot.Holds[0].Entry = h.InstanceUUID
		snapshot.HeadNeeds = map[migration.Bucket]int{bucket: 2}
		snapshot.HeadEntries = map[migration.Bucket]uuid.UUID{bucket: d.InstanceUUID}
		f.ApplyCreationHolds(snapshot)
		require.Empty(t, f.Admit(h, hInst))
		f.Reserve(h, hInst)
		require.Contains(t, f.Admit(b, bInst), "no free NFC sessions")
	})

	t.Run("a running copy leaves less room", func(t *testing.T) {
		// A limit of 4, a running copy of 2 sessions and two predicted repeats of 2: beside the running copy and a hold of
		// 2 the repeats have no room, so the held first copy fits and nothing more.
		fx := &forecastFixture{sources: map[string]string{"src": `{"host_session_limit":4,"host_nfc_memory_limit_mib":-1}`}, targets: map[string]string{"tgt": "{}"}}
		fx.vm("src", 1, true, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_BACKGROUND_IMPORT, ChargedHost: "h", ChargedSessions: 2})
		fx.vm("src", 2, true, repeat)
		fx.vm("src", 2, true, repeat)
		first, firstInst := fx.vm("src", 2, true, waiting)
		f := fx.build(t)
		f.ApplyCreationHolds(hold(migration.HostSessionsBucket("src", "h"), 2))
		require.Empty(t, f.Admit(first, firstInst))
		f.Reserve(first, firstInst)
		require.NotEmpty(t, f.Admit(first, firstInst))
	})

	t.Run("predicted repeats that fit beside the hold count in full", func(t *testing.T) {
		// OpenVDDK with 2 sessions per disk and 2 MiB buffers, an 8 MiB budget: a disk takes 4 MiB. One predicted repeat of
		// 4 MiB fits beside a hold of 4 MiB, so the dispatch starts it, and a VM of 8 MiB does not fit.
		fx := &forecastFixture{sources: map[string]string{"src": `{"host_session_limit":-1,"host_nfc_memory_limit_mib":8,"disk_library":"openvddk","nfc_sessions":2,"nfc_buffer_size_64kb":32,"nfc_buffer_count":1}`}, targets: map[string]string{"tgt": "{}"}}
		open := repeat
		open.DiskLibrary = api.DISKLIBRARY_OPENVDDK
		fx.vm("src", 1, true, open)
		open = waiting
		open.DiskLibrary = api.DISKLIBRARY_OPENVDDK
		small, smallInst := fx.vm("src", 1, true, open)
		big, bigInst := fx.vm("src", 2, true, open)
		f := fx.build(t)
		f.ApplyCreationHolds(hold(migration.HostMemoryBucket("src", "h"), 4096))
		require.Contains(t, f.Admit(big, bigInst), "no free NFC memory")
		require.Empty(t, f.Admit(small, smallInst))
	})
}

// TestWaiterTable_HeadNeed checks the need of the head of a bucket (#248): the best-ranked fresh waiter or creation hold
// that needs the bucket.
func TestWaiterTable_HeadNeed(t *testing.T) {
	now := time.Now().UTC()
	bucket := migration.HostSessionsBucket("src", "h")
	other := migration.HostSessionsBucket("src", "other")
	table := migration.NewWaiterTable()
	entry, need := table.HeadNeed(bucket, now)
	require.Equal(t, uuid.Nil, entry)
	require.Zero(t, need)

	first := migration.Waiter{Entry: uuid.New(), Rank: migration.RankKey{Class: migration.RankFirstCopy, QueueID: 2}, Need: map[migration.Bucket]int{bucket: 1, other: 5}}
	table.FinishCreationPass([]migration.Waiter{first})
	headNeed := func(bucket migration.Bucket, now time.Time) int {
		_, need := table.HeadNeed(bucket, now)
		return need
	}

	require.Equal(t, 1, headNeed(bucket, now))
	require.Equal(t, 5, headNeed(other, now))

	final := migration.Waiter{Entry: uuid.New(), Rank: migration.RankKey{Class: migration.RankFinal, QueueID: 1}, Need: map[migration.Bucket]int{bucket: 3}, SeenAt: now}
	table.Upsert(final)
	entry, need = table.HeadNeed(bucket, now)
	require.Equal(t, final.Entry, entry)
	require.Equal(t, 3, need)
	require.Equal(t, 5, headNeed(other, now))

	// A dispatch waiter that did not poll for WaiterMaxAge is no head; a creation hold does not expire by time.
	entry, need = table.HeadNeed(bucket, now.Add(migration.WaiterMaxAge))
	require.Equal(t, first.Entry, entry)
	require.Equal(t, 1, need)
}

// TestCreationHoldSnapshot_HeadNeeds checks the head needs of the creation snapshot (#248): for each bucket of a hold,
// the need of the best-ranked fresh waiter or hold there, a dispatch waiter included.
func TestCreationHoldSnapshot_HeadNeeds(t *testing.T) {
	now := time.Now().UTC()
	const gib = int64(1) << 30
	fx := &forecastFixture{sources: map[string]string{"src": `{"host_session_limit": 4, "host_nfc_memory_limit_mib": -1}`}, targets: map[string]string{"tgt": `{}`}}
	rankedVM(fx, 1, 10*gib, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_BACKGROUND_IMPORT, ChargedHost: "host-1", ChargedSessions: 3})
	big := rankedVM(fx, 2, 500*gib, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_IDLE, SourceHost: "host-1", SourceHostReadAt: now})
	svc, ok := fx.service(t).(migration.QueueService)
	require.True(t, ok)
	bucket := migration.HostSessionsBucket("src", "host-1")
	require.Empty(t, svc.CreationHoldSnapshot().HeadNeeds)

	// A small first copy holds 1 session: the hold is the head.
	small := migration.Waiter{Entry: uuid.New(), Rank: migration.RankKey{Class: migration.RankFirstCopy, Capacity: gib, QueueID: 99}, Need: map[migration.Bucket]int{bucket: 1}}
	svc.FinishCreationPass(svc.CreationHoldSnapshot().Generation, []migration.Waiter{small})
	require.Equal(t, map[migration.Bucket]int{bucket: 1}, svc.CreationHoldSnapshot().HeadNeeds)
	require.Equal(t, map[migration.Bucket]uuid.UUID{bucket: small.Entry}, svc.CreationHoldSnapshot().HeadEntries)

	// The big VM polls and waits for its first copy of 2 sessions: it goes before the hold, so its need is the head.
	command, _ := rankedPoll(t, svc, big.InstanceUUID)
	require.Equal(t, api.WORKERCOMMAND_IDLE, command)
	require.Equal(t, map[migration.Bucket]int{bucket: 2}, svc.CreationHoldSnapshot().HeadNeeds)
	require.Equal(t, map[migration.Bucket]uuid.UUID{bucket: big.InstanceUUID}, svc.CreationHoldSnapshot().HeadEntries)

	// The escape setting clears every waiter and hold: no head needs.
	svc.SetRankedDispatch(false)
	require.Empty(t, svc.CreationHoldSnapshot().HeadNeeds)
}

func TestCreationForecast_HostOnly(t *testing.T) {
	now := time.Now().UTC()
	for _, name := range []string{"source", "target", "batch", "invalid", "stale", "oversized"} {
		t.Run(name, func(t *testing.T) {
			fx := forecastSnapshot()
			if name != "source" {
				fx.sources["src"] = `{"host_session_limit":1}`
			}

			if name != "target" {
				fx.targets["tgt"] = "{}"
			}

			if name != "batch" {
				fx.syncLimit["b1"] = 0
			}

			fx.vm("src", 1, true, warmEntry(now))
			e := migration.QueueEntry{SourceHost: "h", SourceHostReadAt: now}
			disks := 1
			switch name {
			case "invalid":
				e.DiskLibrary = forecastInvalidLibrary
			case "stale":
				e.SourceHostReadAt = now.Add(-time.Hour)
			case "oversized":
				disks = 2
			}

			q, inst := fx.vm("src", disks, true, e)
			f := fx.build(t)
			before := f.AdmitDetail(q, inst)
			require.NotEmpty(t, before.Wait)
			require.Empty(t, before.HostNeed)
			hold := migration.Waiter{Need: map[migration.Bucket]int{migration.HostSessionsBucket("src", "h"): 1}}
			f.ApplyCreationHolds(migration.CreationHoldSnapshot{Enabled: true, Holds: []migration.Waiter{hold}})
			require.Equal(t, before, f.AdmitDetail(q, inst))
		})
	}
}

func TestCreationForecast_HostMemory(t *testing.T) {
	now := time.Now().UTC()

	// OpenVDDK with 2 sessions per disk and 2 MiB buffers, without a session limit: a VM of one disk costs 4 MiB, a VM of
	// two disks 8 MiB.
	const source = `{"host_session_limit": -1, "host_nfc_memory_limit_mib": 8, "disk_library": "openvddk", "nfc_sessions": 2, "nfc_buffer_size_64kb": 32, "nfc_buffer_count": 1}`
	onHost := func(status api.MigrationStatusType, host string) migration.QueueEntry {
		return migration.QueueEntry{MigrationStatus: status, SourceHost: host, SourceHostReadAt: now, DiskLibrary: api.DISKLIBRARY_OPENVDDK}
	}

	t.Run("workers fill the memory budget of their host", func(t *testing.T) {
		fx := &forecastFixture{sources: map[string]string{"src": source}, targets: map[string]string{"tgt": `{}`}}
		fx.vm("src", 1, true, onHost(api.MIGRATIONSTATUS_CREATING, "host-1"))
		one, oneInst := fx.vm("src", 1, true, onHost(api.MIGRATIONSTATUS_WAITING, "host-1"))
		otherHost, otherHostInst := fx.vm("src", 2, true, onHost(api.MIGRATIONSTATUS_WAITING, "host-2"))
		f := fx.build(t)

		require.True(t, f.Limited(one, oneInst))
		require.Empty(t, f.Admit(one, oneInst))
		f.Reserve(one, oneInst)
		require.Equal(t, `Waiting to create the migration worker: ESXi host "host-1" of source "src" has no free NFC memory (host_nfc_memory_limit_mib 8, worker_lookahead 0)`, f.Admit(one, oneInst))

		// A VM of two disks fills an empty host exactly.
		require.Empty(t, f.Admit(otherHost, otherHostInst))
		f.Reserve(otherHost, otherHostInst)
		require.Contains(t, f.Admit(otherHost, otherHostInst), "has no free NFC memory")
	})

	for _, tc := range []struct {
		name   string
		source string
	}{
		{"session fit", `{"disk_library":"openvddk","nfc_sessions":4,"nfc_buffer_size_64kb":32}`},
		{"buffer fit", `{"disk_library":"openvddk","nfc_sessions":1,"nfc_buffer_size_64kb":32,"nfc_buffer_count":8,"host_nfc_memory_limit_mib":24}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fx := &forecastFixture{sources: map[string]string{"src": tc.source}, targets: map[string]string{"tgt": `{}`}}
			entry, inst := fx.vm("src", 2, true, onHost(api.MIGRATIONSTATUS_WAITING, "host-1"))
			f := fx.build(t)
			require.Empty(t, f.Admit(entry, inst))
			f.Reserve(entry, inst)
			require.Contains(t, f.Admit(entry, inst), "has no free NFC memory")
		})
	}

	t.Run("a worker reserves the memory of its fitted sessions", func(t *testing.T) {
		fx := &forecastFixture{sources: map[string]string{"src": `{"host_session_limit": -1, "host_nfc_memory_limit_mib": 7, "disk_library": "openvddk", "nfc_sessions": 2, "nfc_buffer_size_64kb": 32, "nfc_buffer_count": 1}`}, targets: map[string]string{"tgt": `{"worker_lookahead": 10}`}}
		big, bigInst := fx.vm("src", 2, true, onHost(api.MIGRATIONSTATUS_WAITING, "host-1"))
		small, smallInst := fx.vm("src", 1, true, onHost(api.MIGRATIONSTATUS_WAITING, "host-1"))
		f := fx.build(t)
		require.Empty(t, f.Admit(big, bigInst))

		// Two disks at one session each reserve 4 MiB. The single disk keeps both sessions and needs 4 MiB too.
		fx.targets["tgt"] = `{}`
		f = fx.build(t)
		require.Empty(t, f.Admit(big, bigInst))
		f.Reserve(big, bigInst)
		require.Equal(t, `Waiting to create the migration worker: ESXi host "host-1" of source "src" has no free NFC memory (host_nfc_memory_limit_mib 7, worker_lookahead 0)`, f.Admit(small, smallInst))
	})

	t.Run("a worker without a recent host holds no place when only the memory budget applies", func(t *testing.T) {
		const memoryOnly = `{"host_session_limit": -1, "import_limit": 1}`
		fx := &forecastFixture{sources: map[string]string{"src": memoryOnly}, targets: map[string]string{"tgt": `{}`}}
		fx.vm("src", 1, true, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_CREATING, SourceHost: "host-1", SourceHostReadAt: now.Add(-migration.SourceHostMaxAge - time.Minute)})
		probe, probeInst := fx.vm("src", 1, true, migration.QueueEntry{SourceHost: "host-2", SourceHostReadAt: now})
		require.Empty(t, fx.build(t).Admit(probe, probeInst))
	})

	t.Run("worker_lookahead counts in memory of the largest queued VM of the source", func(t *testing.T) {
		fx := &forecastFixture{sources: map[string]string{"src": source}, targets: map[string]string{"tgt": `{"worker_lookahead": 1}`}}
		fx.vm("src", 2, true, onHost(api.MIGRATIONSTATUS_CREATING, "host-1"))
		small, smallInst := fx.vm("src", 1, true, onHost(api.MIGRATIONSTATUS_WAITING, "host-1"))
		f := fx.build(t)

		// The host is full (8 MiB). One spare allowance is 8 MiB: it holds two workers of 4 MiB, and no third.
		require.Empty(t, f.Admit(small, smallInst))
		f.Reserve(small, smallInst)
		require.Empty(t, f.Admit(small, smallInst))
		f.Reserve(small, smallInst)
		require.Equal(t, `Waiting to create the migration worker: ESXi host "host-1" of source "src" has no free NFC memory (host_nfc_memory_limit_mib 8, worker_lookahead 1)`, f.Admit(small, smallInst))
	})

	t.Run("running copies count their memory on their host or on every host", func(t *testing.T) {
		fx := &forecastFixture{sources: map[string]string{"src": source, "src2": source}, targets: map[string]string{"tgt": `{}`}}

		// 2 sessions on host-1 (4 MiB) and 1 session with no host (2 MiB, on every host).
		fx.vm("src", 1, true, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_FINAL_IMPORT, ChargedHost: "host-1", ChargedSessions: 2, DiskLibrary: api.DISKLIBRARY_OPENVDDK})
		fx.vm("src", 1, true, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_FINAL_IMPORT, ChargedSessions: 1, DiskLibrary: api.DISKLIBRARY_OPENVDDK})
		first, firstInst := fx.vm("src", 1, true, onHost(api.MIGRATIONSTATUS_WAITING, "host-1"))
		second, secondInst := fx.vm("src", 1, true, onHost(api.MIGRATIONSTATUS_WAITING, "host-2"))
		otherSource, otherSourceInst := fx.vm("src2", 2, true, onHost(api.MIGRATIONSTATUS_WAITING, "host-1"))
		f := fx.build(t)

		// host-1: 4 + 2 + 4 > 8.
		require.Contains(t, f.Admit(first, firstInst), `ESXi host "host-1" of source "src" has no free NFC memory`)

		// host-2: 2 + 4 fits, 2 + 4 + 4 does not.
		require.Empty(t, f.Admit(second, secondInst))
		f.Reserve(second, secondInst)
		require.Contains(t, f.Admit(second, secondInst), `ESXi host "host-2" of source "src" has no free NFC memory`)

		// The same host of another source is another host.
		require.Empty(t, f.Admit(otherSource, otherSourceInst))
	})

	t.Run("a running VMware copy counts its query sessions", func(t *testing.T) {
		const vmware = `{"host_session_limit": -1, "host_nfc_memory_limit_mib": 8, "disk_library": "vmware", "nfc_buffer_size_64kb": 32, "nfc_buffer_count": 1}`
		fx := &forecastFixture{sources: map[string]string{"src": vmware}, targets: map[string]string{"tgt": `{}`}}

		// Two disks, 2 sessions and 2 query sessions: 8 MiB, the whole budget.
		fx.vm("src", 2, true, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_FINAL_IMPORT, ChargedHost: "host-1", ChargedSessions: 2})
		probe, probeInst := fx.vm("src", 1, true, migration.QueueEntry{SourceHost: "host-1", SourceHostReadAt: now})
		require.Contains(t, fx.build(t).Admit(probe, probeInst), "has no free NFC memory")
	})

	t.Run("only both caps at -1 turn the host admission off", func(t *testing.T) {
		for _, tc := range []struct {
			props   string
			limited bool
		}{
			{props: `{"host_session_limit": -1}`, limited: true},
			{props: `{"host_nfc_memory_limit_mib": -1}`, limited: true},
			{props: `{"host_session_limit": -1, "host_nfc_memory_limit_mib": -1}`, limited: false},
		} {
			fx := &forecastFixture{sources: map[string]string{"src": tc.props}, targets: map[string]string{"tgt": `{}`}}
			unknown, unknownInst := fx.vm("src", 1, true, migration.QueueEntry{})
			f := fx.build(t)
			require.Equal(t, tc.limited, f.Limited(unknown, unknownInst), tc.props)
			if tc.limited {
				require.Equal(t, hostWait, f.Admit(unknown, unknownInst), tc.props)
			} else {
				require.Empty(t, f.Admit(unknown, unknownInst), tc.props)
			}
		}
	})
}

func TestCreationForecast_OversizedFinal(t *testing.T) {
	// Only a session limit below the parallel disks makes a copy oversized: the fit lowers a copy above the memory
	// budget until it fits (#592).
	for _, kind := range []string{"creating", "idle", "running", "complete"} {
		t.Run(kind, func(t *testing.T) {
			fx := forecastSnapshot()
			fx.sources["src"] = `{"host_session_limit":1}`
			fx.targets["tgt"] = `{"worker_lookahead":1}`
			fx.constraints = []api.BatchConstraint{forecastRule("true", 1)}
			e := migration.QueueEntry{SourceHost: "h", SourceHostReadAt: time.Now(), DiskLibrary: api.DISKLIBRARY_OPENVDDK}
			p, pi := fx.vm("src", 1, false, e)
			e.MigrationStatus = api.MIGRATIONSTATUS_IDLE
			switch kind {
			case "creating":
				e.MigrationStatus = api.MIGRATIONSTATUS_CREATING
			case "running":
				e.MigrationStatus = api.MIGRATIONSTATUS_FINAL_IMPORT
				e.ChargedHost = "h"
				e.ChargedSessions = 2
			case "complete":
				e.ImportStage = migration.IMPORTSTAGE_COMPLETE
			}

			fx.vm("src", 2, false, e)
			f := fx.build(t)
			require.Equal(t, kind == "running" || kind == "complete", forecastDecision(t, f, p).Wait != "")
			places := 3
			if kind == "running" {
				places = 1
			}

			for range places {
				require.Empty(t, f.Admit(p, pi))
				require.Equal(t, api.WORKERCOMMAND_FINALIZE_IMPORT, f.Reserve(p, pi))
			}

			require.NotEmpty(t, f.Admit(p, pi))
		})
	}
}

func TestCreationForecast_ResolverFailures(t *testing.T) {
	for _, name := range []string{"queue", "window", "peers", "expression", "bulk", "missing"} {
		t.Run(name, func(t *testing.T) {
			fx := &forecastFixture{sources: map[string]string{"src": sourceLimitTwo}, constraints: []api.BatchConstraint{forecastRule("true", 0)}}
			fx.vm("src", 1, false, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_CREATING})
			fx.vm("src", 1, true, warmEntry(time.Now()))
			fx.vm("src", 1, true, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_IDLE, ImportStage: migration.IMPORTSTAGE_COMPLETE})
			fx.vm("src", 1, true, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_WORKER_DONE})
			p, inst := fx.vm("src", 1, false, migration.QueueEntry{})
			failure := errors.New("Failed to read forecast inputs")
			switch name {
			case "bulk":
				fx.bulkErr = failure
				_, err := fx.service(t).NewCreationForecast(t.Context())
				require.ErrorIs(t, err, failure)
				return
			case "missing":
				fx.instances = fx.instances[:4]
				f := fx.build(t)
				_, err := f.CandidateInstance(p)
				require.ErrorContains(t, err, p.InstanceUUID.String())
				require.ErrorContains(t, err, fmt.Sprint(p.ID))
				_, err = f.CandidateWindow(t.Context(), p)
				require.Error(t, err)
				return
			case "queue":
				fx.queueErr = failure
			case "window":
				fx.windowErr = failure
			case "peers":
				fx.peerErr = failure
			case "expression":
				fx.constraints[0].IncludeExpression = "bad ("
			}

			f := fx.build(t)
			require.Empty(t, f.Admit(p, inst))
			f.Reserve(p, inst)
			require.NotEmpty(t, f.Admit(p, inst))
			for range 3 {
				d, err := f.CandidateWindow(t.Context(), p)
				require.Error(t, err)
				require.Nil(t, d.Window)
				require.Empty(t, d.Wait)
			}

			require.Equal(t, 1, fx.queueReads)
			if name == "queue" {
				require.Zero(t, fx.windowReads)
			} else {
				require.Equal(t, 1, fx.windowReads)
			}

			if name == "peers" || name == "expression" {
				require.Equal(t, 2, fx.instanceReads)
			} else {
				require.Equal(t, 1, fx.instanceReads)
			}
		})
	}
}

func TestCreationForecast_NoWorkerContact(t *testing.T) {
	for _, name := range []string{"first", "topup", "final", "divert", "complete"} {
		t.Run(name, func(t *testing.T) {
			fx := forecastSnapshot()
			owners := migration.NewEntryOwners()
			fx.options = []migration.QueueServiceOption{
				migration.WithQueueEntryOwners(owners),
				migration.WithWorkerClock(func() time.Time { panic("Worker clock read") }),
				migration.WithWorkerContact(func() migration.WorkerContact { panic("Worker contact read") }),
			}

			e := warmEntry(time.Now())
			c := &forecastCursors{}
			fx.cursors = c
			switch name {
			case "first":
				e.ImportStage = migration.IMPORTSTAGE_BACKGROUND
			case "final", "divert":
				fx.configs = nil
				if name == "divert" {
					c.cursor.Generation = "g"
				}

			case "complete":
				e.ImportStage = migration.IMPORTSTAGE_COMPLETE
			}

			fx.vm("src", 1, name != "first", e)
			p, _ := fx.vm("other", 1, false, migration.QueueEntry{})
			f := fx.build(t)
			f.ReserveWindow(p, forecastDecision(t, f, p))
			if name == "final" || name == "divert" {
				require.Equal(t, 1, c.gets)
			} else {
				require.Zero(t, c.gets)
			}

			require.Zero(t, c.writes)
			require.Zero(t, owners.Len())
			require.Nil(t, fx.updated)
		})
	}
}

func TestCreationForecast_LightProfile(t *testing.T) {
	now := time.Now().UTC()
	const gib = int64(1) << 30

	// vmSized adds a VM whose disks all have the given capacity.
	vmSized := func(fx *forecastFixture, capacity int64, entry migration.QueueEntry) (migration.QueueEntry, migration.Instance) {
		entry.DiskLibrary = api.DISKLIBRARY_OPENVDDK
		e, _ := fx.vm("src", 2, true, entry)
		inst := &fx.instances[len(fx.instances)-1]
		for i := range inst.Properties.Disks {
			inst.Properties.Disks[i].Capacity = capacity
		}

		return e, *inst
	}

	waiting := migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_WAITING, SourceHost: "host-1", SourceHostReadAt: now}

	// fits admits and reserves the probe until the forecast refuses it, and returns how many fitted.
	fits := func(t *testing.T, f *migration.CreationForecast, entry migration.QueueEntry, inst migration.Instance, dimension string) int {
		t.Helper()

		for n := range 20 {
			message := f.Admit(entry, inst)
			if message != "" {
				require.Contains(t, message, dimension)
				return n
			}

			f.Reserve(entry, inst)
		}

		require.Fail(t, "the forecast never refused the probe")
		return 0
	}

	for _, tc := range []struct {
		name      string
		threshold int64
		capacity  int64
		source    string
		running   []migration.QueueEntry
		want      int
		dimension string
	}{
		// The default limit of 16 sessions; a running small copy that was charged 8 keeps its stored charge.
		{
			name: "small VMs cost 2 sessions next to a stored charge of 8", threshold: 100 * gib, capacity: 50 * gib, source: `{"disk_library": "openvddk"}`, want: 4, dimension: "no free NFC sessions",
			running: []migration.QueueEntry{{MigrationStatus: api.MIGRATIONSTATUS_FINAL_IMPORT, ChargedHost: "host-1", ChargedSessions: 8, DiskLibrary: api.DISKLIBRARY_OPENVDDK}},
		},
		{
			name: "disabled: small VMs cost the default", threshold: 0, capacity: 50 * gib, source: `{"disk_library": "openvddk"}`, want: 8 / (2 * api.DefaultOpenVDDKNFCSessions), dimension: "no free NFC sessions",
			running: []migration.QueueEntry{{MigrationStatus: api.MIGRATIONSTATUS_FINAL_IMPORT, ChargedHost: "host-1", ChargedSessions: 8, DiskLibrary: api.DISKLIBRARY_OPENVDDK}},
		},
		{
			name: "big VMs keep the default", threshold: 100 * gib, capacity: 200 * gib, source: `{"disk_library": "openvddk"}`, want: 8 / (2 * api.DefaultOpenVDDKNFCSessions), dimension: "no free NFC sessions",
			running: []migration.QueueEntry{{MigrationStatus: api.MIGRATIONSTATUS_FINAL_IMPORT, ChargedHost: "host-1", ChargedSessions: 8, DiskLibrary: api.DISKLIBRARY_OPENVDDK}},
		},

		// A legacy copy (no stored count: one session per parallel disk) and a floating copy (no host) count too.
		{
			name: "small VMs next to a legacy and a floating copy", threshold: 100 * gib, capacity: 50 * gib, source: `{"disk_library": "openvddk"}`, want: 6, dimension: "no free NFC sessions",
			running: []migration.QueueEntry{
				{MigrationStatus: api.MIGRATIONSTATUS_BACKGROUND_IMPORT, SourceHost: "host-1", SourceHostReadAt: now.Add(-time.Hour), DiskLibrary: api.DISKLIBRARY_OPENVDDK},
				{MigrationStatus: api.MIGRATIONSTATUS_FINAL_IMPORT, ChargedSessions: 2, DiskLibrary: api.DISKLIBRARY_OPENVDDK},
			},
		},

		// The memory dimension: 2 MiB buffers on an 8 MiB budget without a session limit.
		{
			name: "memory: small VMs cost 4 MiB", threshold: 100 * gib, capacity: 50 * gib, want: 2, dimension: "no free NFC memory",
			source: `{"disk_library": "openvddk", "nfc_buffer_size_64kb": 32, "nfc_buffer_count": 1, "host_nfc_memory_limit_mib": 8, "host_session_limit": -1}`,
		},
		{
			name: "memory: disabled, small VMs cost the fitted default", threshold: 0, capacity: 50 * gib, want: 2 / min(api.DefaultOpenVDDKNFCSessions, 2), dimension: "no free NFC memory",
			source: `{"disk_library": "openvddk", "nfc_buffer_size_64kb": 32, "nfc_buffer_count": 1, "host_nfc_memory_limit_mib": 8, "host_session_limit": -1}`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			migration.SetLightVMMaxDiskBytes(t, tc.threshold)
			fx := &forecastFixture{sources: map[string]string{"src": tc.source}, targets: map[string]string{"tgt": `{}`}}
			for _, running := range tc.running {
				vmSized(fx, tc.capacity, running)
			}

			entry, inst := vmSized(fx, tc.capacity, waiting)
			f := fx.build(t)
			require.Equal(t, tc.want, fits(t, f, entry, inst, tc.dimension))
		})
	}
}

// A final-only worker under a recovery claim gets no command until its recovery ends: it takes no constraint place, so
// a candidate of another source is not held by it (#273, #271).
func TestCreationForecast_RecoveryClaimTakesNoWindowPlace(t *testing.T) {
	now := time.Now().UTC()
	for _, claimed := range []bool{false, true} {
		fx := &forecastFixture{
			sources:     map[string]string{"src": forecastImportOnly, "other": forecastImportOnly},
			targets:     map[string]string{"tgt": `{}`},
			constraints: []api.BatchConstraint{forecastRule("true", 1)},
		}

		e := migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_IDLE}
		if claimed {
			e.WorkerRecoverySince = sql.NullTime{Valid: true, Time: now}
		}

		fx.vm("src", 1, false, e)
		probe, _ := fx.vm("other", 1, false, migration.QueueEntry{})
		decision := forecastDecision(t, fx.build(t), probe)
		if claimed {
			require.Empty(t, decision.Wait)
		} else {
			require.Equal(t, forecastConstraintWait, decision.Wait)
		}
	}
}
