package migration_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	incusAPI "github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/osarch"
	"github.com/lxc/incus/v7/shared/osinfo"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/migration/repo/mock"
	"github.com/FuturFusion/migration-manager/internal/testing/boom"
	"github.com/FuturFusion/migration-manager/shared/api"
)

type cursorStub struct {
	migration.CursorRepo
}

func (cursorStub) Get(context.Context, int64) (migration.QueueCursor, error) {
	return migration.QueueCursor{}, nil
}

func (cursorStub) RecordDelivery(context.Context, int64, bool, bool) error {
	return nil
}

func (cursorStub) Deliveries(context.Context, int64) (int64, error) {
	return 0, nil
}

func (cursorStub) Invalidate(context.Context, int64, string) error {
	return nil
}

// guardCursors is a cursor store with a generation and the given COMPLETE cursors.
type guardCursors struct {
	cursorStub
	generation string
	complete   map[string]string
}

func (c guardCursors) Get(context.Context, int64) (migration.QueueCursor, error) {
	return migration.QueueCursor{Generation: c.generation}, nil
}

func (c guardCursors) Complete(context.Context, int64, string) (map[string]string, error) {
	return c.complete, nil
}

func TestQueueService_GetAll(t *testing.T) {
	tests := []struct {
		name          string
		repoGetAll    migration.QueueEntries
		repoGetAllErr error

		assertErr      require.ErrorAssertionFunc
		wantQueueItems migration.QueueEntries
	}{
		{
			name: "success - no batches",

			assertErr: require.NoError,
		},
		{
			name: "success - with batches",
			repoGetAll: migration.QueueEntries{
				{BatchName: "one"},
				{BatchName: "two"},
				{BatchName: "three"},
				{BatchName: "four"},
				{BatchName: "five"},
			},

			assertErr: require.NoError,
			wantQueueItems: migration.QueueEntries{
				{BatchName: "one"},
				{BatchName: "two"},
				{BatchName: "three"},
				{BatchName: "four"},
				{BatchName: "five"},
			},
		},
		{
			name:          "error - repo.GetAll",
			repoGetAllErr: boom.Error,

			assertErr: boom.ErrorIs,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			repo := &mock.QueueRepoMock{
				GetAllFunc: func(ctx context.Context) (migration.QueueEntries, error) {
					return tc.repoGetAll, tc.repoGetAllErr
				},
			}

			queueSvc := migration.NewQueueService(repo, cursorStub{}, nil, nil, nil, nil, nil)

			// Run test
			queueItems, err := queueSvc.GetAll(context.Background())

			// Assert
			tc.assertErr(t, err)
			require.Equal(t, tc.wantQueueItems, queueItems)
		})
	}
}

func TestQueueService_GetByInstanceID(t *testing.T) {
	tests := []struct {
		name    string
		uuidArg uuid.UUID

		repoGetByInstanceUUID    *migration.QueueEntry
		repoGetByInstanceUUIDErr error

		assertErr      require.ErrorAssertionFunc
		wantQueueEntry *migration.QueueEntry
	}{
		{
			name:                  "success",
			uuidArg:               uuidA,
			repoGetByInstanceUUID: &migration.QueueEntry{InstanceUUID: uuidA},
			wantQueueEntry:        &migration.QueueEntry{InstanceUUID: uuidA},
			assertErr:             require.NoError,
		},
		{
			name:                     "error - instance.GetByID",
			uuidArg:                  uuidA,
			repoGetByInstanceUUIDErr: boom.Error,

			assertErr: boom.ErrorIs,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			repo := &mock.QueueRepoMock{
				GetByInstanceUUIDFunc: func(ctx context.Context, id uuid.UUID) (*migration.QueueEntry, error) {
					return tc.repoGetByInstanceUUID, tc.repoGetByInstanceUUIDErr
				},
			}
			// Setup

			queueSvc := migration.NewQueueService(repo, cursorStub{}, nil, nil, nil, nil, nil)

			// Run test
			queueEntry, err := queueSvc.GetByInstanceUUID(context.Background(), tc.uuidArg)

			// Assert
			tc.assertErr(t, err)
			require.Equal(t, tc.wantQueueEntry, queueEntry)
		})
	}
}

func TestQueueService_CreateEntry(t *testing.T) {
	tests := []struct {
		name             string
		sourceProperties string
		presetLibrary    api.DiskLibrary

		assertErr       require.ErrorAssertionFunc
		wantDiskLibrary api.DiskLibrary
	}{
		{
			name:             "success - source without a disk library uses openvddk",
			sourceProperties: `{}`,
			assertErr:        require.NoError,
			wantDiskLibrary:  api.DISKLIBRARY_OPENVDDK,
		},
		{
			name:             "success - source with the vmware disk library",
			sourceProperties: `{"disk_library": "vmware"}`,
			assertErr:        require.NoError,
			wantDiskLibrary:  api.DISKLIBRARY_VMWARE,
		},
		{
			name:             "success - the source value replaces a preset value",
			sourceProperties: `{"disk_library": "openvddk"}`,
			presetLibrary:    api.DISKLIBRARY_VMWARE,
			assertErr:        require.NoError,
			wantDiskLibrary:  api.DISKLIBRARY_OPENVDDK,
		},
		{
			name:             "error - source with an unknown disk library",
			sourceProperties: `{"disk_library": "bogus"}`,
			assertErr:        require.Error,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var created migration.QueueEntry
			repo := &mock.QueueRepoMock{
				CreateFunc: func(ctx context.Context, queue migration.QueueEntry) (int64, error) {
					created = queue
					return 1, nil
				},
			}

			instanceSvc := &InstanceServiceMock{
				GetByUUIDFunc: func(ctx context.Context, id uuid.UUID) (*migration.Instance, error) {
					return &migration.Instance{UUID: id, Source: "one", SourceType: api.SOURCETYPE_VMWARE}, nil
				},
			}

			sourceSvc := &SourceServiceMock{
				GetByNameFunc: func(ctx context.Context, name string) (*migration.Source, error) {
					return &migration.Source{Name: name, SourceType: api.SOURCETYPE_VMWARE, Properties: []byte(tc.sourceProperties)}, nil
				},
			}

			batches := &BatchServiceMock{
				GetByNameFunc: func(context.Context, string) (*migration.Batch, error) { return &migration.Batch{}, nil },
			}

			queueSvc := migration.NewQueueService(repo, cursorStub{}, batches, instanceSvc, sourceSvc, nil, nil)

			_, err := queueSvc.CreateEntry(context.Background(), migration.QueueEntry{
				InstanceUUID:    uuidA,
				BatchName:       "one",
				SecretToken:     uuidB,
				MigrationStatus: api.MIGRATIONSTATUS_WAITING,
				Placement:       api.Placement{TargetName: "one", TargetProject: "default", StoragePools: map[string]string{"disk": "default"}, Networks: map[string]api.NetworkPlacement{}},
				DiskLibrary:     tc.presetLibrary,
			})

			tc.assertErr(t, err)
			require.Equal(t, tc.wantDiskLibrary, created.DiskLibrary)
		})
	}
}

// policyKeys are the source properties that the worker command carries as the explicit disk policy of the copy (#248).
var policyKeys = []string{"transports", "nfc_sessions", "nfc_requests_in_flight", "nfc_buffer_size_64kb", "nfc_buffer_count", "nfc_read_ahead_kb", "nfc_read_ahead_depth"}

// requireWorkerCommand compares a polled worker command with the wanted one. The source of the command must be the
// stored source with the disk policy of the VM for the queued library written explicitly, computed here independently of
// the queue service; a policy that does not resolve leaves the stored source unchanged. The rest must be equal.
func requireWorkerCommand(t *testing.T, want migration.WorkerCommand, got migration.WorkerCommand, instance migration.Instance, library api.DiskLibrary) {
	t.Helper()

	got = withoutExecutionID(t, got)
	if want.Source.SourceType == api.SOURCETYPE_VMWARE && len(want.Source.Properties) > 0 {
		var props api.VMwareProperties
		require.NoError(t, json.Unmarshal(want.Source.Properties, &props))
		profile, err := migration.SelectVMCopyProfile(props, library, instance)
		if err != nil {
			require.Equal(t, string(want.Source.Properties), string(got.Source.Properties))
		} else {
			stored := map[string]json.RawMessage{}
			require.NoError(t, json.Unmarshal(want.Source.Properties, &stored))
			sent := map[string]json.RawMessage{}
			require.NoError(t, json.Unmarshal(got.Source.Properties, &sent))

			wantValues := map[string]any{
				"transports":             profile.Policy.Transports,
				"nfc_sessions":           profile.Policy.NFCSessions,
				"nfc_requests_in_flight": profile.Policy.NFCRequestsInFlight,
				"nfc_buffer_size_64kb":   profile.Policy.NFCBufferSizeIn64KB,
				"nfc_buffer_count":       profile.Policy.NFCBufferCount,
				"nfc_read_ahead_kb":      profile.Policy.NFCReadAheadKB,
				"nfc_read_ahead_depth":   profile.Policy.NFCReadAheadDepth,
			}

			for _, key := range policyKeys {
				data, err := json.Marshal(wantValues[key])
				require.NoError(t, err)
				require.JSONEq(t, string(data), string(sent[key]), key)
				delete(sent, key)
				delete(stored, key)
			}

			// Every other property keeps its stored bytes.
			require.Equal(t, stored, sent)

			// The worker resolves exactly the charged policy from the sent properties.
			var sentProps api.VMwareProperties
			require.NoError(t, json.Unmarshal(got.Source.Properties, &sentProps))
			resolved, err := sentProps.DiskPolicy(library)
			require.NoError(t, err)
			require.Equal(t, profile.Policy, resolved)
		}

		got.Source.Properties = want.Source.Properties
	}

	require.Equal(t, want, got)
}

// withoutExecutionID checks that an active command carries an execution identifier and returns the command without
// it, for a compare with an expected command.
func withoutExecutionID(t *testing.T, cmd migration.WorkerCommand) migration.WorkerCommand {
	t.Helper()

	if cmd.Command == api.WORKERCOMMAND_IDLE || cmd.Command == api.WORKERCOMMAND_UNKNOWN {
		require.Empty(t, cmd.ExecutionID)
	} else {
		require.NotEmpty(t, cmd.ExecutionID)
	}

	cmd.ExecutionID = ""
	return cmd
}

func TestQueueService_BeginWorkerPoll(t *testing.T) {
	type testCase struct {
		name    string
		uuidArg uuid.UUID
		attempt uuid.UUID

		repoGetByInstanceUUID    migration.QueueEntry
		repoGetByInstanceUUIDErr error

		repoGetAll    migration.QueueEntries
		repoGetAllErr error

		repoUpdateErr error

		batchSvcGetByName    migration.Batch
		batchSvcGetByNameErr error

		instanceSvcGetByIDInstance migration.Instance
		instanceSvcGetByIDErr      error

		instanceSvcGetQueued    migration.Instances
		instanceSvcGetQueuedErr error

		sourceSvcGetByIDSource migration.Source
		sourceSvcGetByIDErr    error

		targetSvcGetByIDTarget migration.Target
		targetSvcGetByIDErr    error

		batchSvcGetWindows    migration.Windows
		batchSvcGetWindowsErr error

		sourceImportLimit int
		targetImportLimit int
		batchSyncLimit    int

		repoll          bool
		isRunningErr    error
		otherImports    int // running copies of another source, target and batch
		sameBatchFinals int // final imports of the same batch, which do not use its sync_limit

		noSourceHost        bool                   // the entry has no known ESXi host
		hostImports         migration.QueueEntries // more running copies, for the host session limit
		hostImportInstances migration.Instances    // the instances of hostImports
		checkCharge         bool
		wantChargedHost     string
		wantChargedSessions int

		// lightThreshold is the size limit of the light copy profile (#248); 0 disables it.
		lightThreshold int64

		checkTopup  bool
		wantOutcome string

		// checkFit captures the log: wantFitNote is the adjustment of the one fit warning of the poll, "" for none (#592).
		checkFit    bool
		wantFitNote string

		assertErr                  require.ErrorAssertionFunc
		checkUpdate                bool
		wantMigrationStatus        api.MigrationStatusType
		wantMigrationStatusMessage string
		wantImportStage            migration.ImportStage
		wantWindowName             sql.NullString
		wantWorkerCommand          migration.WorkerCommand

		cursors      migration.CursorRepo // nil uses cursorStub
		wantDiverted bool

		noBatchStatus bool // the batch has no status; every other row without a status runs
		messageOnly   bool // the one write of the poll changes only the status message
		noWrite       bool // the poll writes nothing
		noReads       bool // the poll reads no import count, no target and no window
	}

	tests := []testCase{
		{
			name:    "success - no update due to concurrency limit on source",
			uuidArg: uuidA,

			repoGetByInstanceUUID: migration.QueueEntry{InstanceUUID: uuidA, BatchName: "one", MigrationStatus: api.MIGRATIONSTATUS_IDLE, Placement: api.Placement{TargetName: "one"}},

			batchSvcGetByName: migration.Batch{Defaults: defaultPlacement, Name: "one"},
			instanceSvcGetByIDInstance: migration.Instance{
				UUID:       uuidA,
				Source:     "one",
				SourceType: api.SOURCETYPE_VMWARE,
				Properties: api.InstanceProperties{
					Location:      "/some/instance/A",
					OS:            "ubuntu",
					OSDescription: "Ubuntu 24.04",
				},
			},
			sourceSvcGetByIDSource: migration.Source{
				ID:         1,
				Name:       "one",
				SourceType: api.SOURCETYPE_VMWARE,
				Properties: []byte(`{"import_limit": 1}`),
			},

			sourceImportLimit: 1,

			targetSvcGetByIDTarget: migration.Target{
				ID:         1,
				Name:       "one",
				TargetType: api.TARGETTYPE_INCUS,
				Properties: []byte("{}"),
			},

			assertErr: require.NoError,
			wantWorkerCommand: migration.WorkerCommand{
				IncusAgent:    api.DefaultIncusAgentConfig(),
				Command:       api.WORKERCOMMAND_IDLE,
				Location:      "/some/instance/A",
				SourceType:    api.SOURCETYPE_VMWARE,
				Source:        migration.Source{ID: 1, Name: "one", SourceType: api.SOURCETYPE_VMWARE, Properties: []byte(`{"import_limit": 1}`)},
				Distro:        osinfo.UbuntuLinux,
				DistroVersion: "24.04",
				OSType:        api.OSTYPE_LINUX,
				Architecture:  osarch.ArchitectureDefault,
			},
			wantMigrationStatus:        api.MIGRATIONSTATUS_IDLE,
			wantMigrationStatusMessage: "Waiting for other instances to finish importing",
		},
		{
			name:    "success - no update due to concurrency limit on source and target",
			uuidArg: uuidA,

			repoGetByInstanceUUID: migration.QueueEntry{InstanceUUID: uuidA, BatchName: "one", MigrationStatus: api.MIGRATIONSTATUS_IDLE, Placement: api.Placement{TargetName: "one"}},

			batchSvcGetByName: migration.Batch{Defaults: defaultPlacement, Name: "one"},
			instanceSvcGetByIDInstance: migration.Instance{
				UUID:       uuidA,
				Source:     "one",
				SourceType: api.SOURCETYPE_VMWARE,
				Properties: api.InstanceProperties{
					Location:      "/some/instance/A",
					OS:            "ubuntu",
					OSDescription: "Ubuntu 24.04",
				},
			},
			sourceSvcGetByIDSource: migration.Source{
				ID:         1,
				Name:       "one",
				SourceType: api.SOURCETYPE_VMWARE,
				Properties: []byte(`{"import_limit": 1}`),
			},

			sourceImportLimit: 1,
			targetImportLimit: 1,

			targetSvcGetByIDTarget: migration.Target{
				ID:         1,
				Name:       "one",
				TargetType: api.TARGETTYPE_INCUS,
				Properties: []byte(`{"import_limit": 1}`),
			},

			assertErr: require.NoError,
			wantWorkerCommand: migration.WorkerCommand{
				IncusAgent:    api.DefaultIncusAgentConfig(),
				Command:       api.WORKERCOMMAND_IDLE,
				Location:      "/some/instance/A",
				SourceType:    api.SOURCETYPE_VMWARE,
				Source:        migration.Source{ID: 1, Name: "one", SourceType: api.SOURCETYPE_VMWARE, Properties: []byte(`{"import_limit": 1}`)},
				Distro:        osinfo.UbuntuLinux,
				DistroVersion: "24.04",
				OSType:        api.OSTYPE_LINUX,
				Architecture:  osarch.ArchitectureDefault,
			},
			wantMigrationStatus:        api.MIGRATIONSTATUS_IDLE,
			wantMigrationStatusMessage: "Waiting for other instances to finish importing",
		},
		{
			name:    "success - no update due to concurrency limit on target, but unmet on source",
			uuidArg: uuidA,

			repoGetByInstanceUUID: migration.QueueEntry{InstanceUUID: uuidA, BatchName: "one", MigrationStatus: api.MIGRATIONSTATUS_IDLE, Placement: api.Placement{TargetName: "one"}},

			batchSvcGetByName: migration.Batch{Defaults: defaultPlacement, Name: "one"},
			instanceSvcGetByIDInstance: migration.Instance{
				UUID:       uuidA,
				Source:     "one",
				SourceType: api.SOURCETYPE_VMWARE,
				Properties: api.InstanceProperties{
					Location:      "/some/instance/A",
					OS:            "ubuntu",
					OSDescription: "Ubuntu 24.04",
				},
			},
			sourceSvcGetByIDSource: migration.Source{
				ID:         1,
				Name:       "one",
				SourceType: api.SOURCETYPE_VMWARE,
				Properties: []byte(`{"import_limit": 1}`),
			},

			targetImportLimit: 1,

			targetSvcGetByIDTarget: migration.Target{
				ID:         1,
				Name:       "one",
				TargetType: api.TARGETTYPE_INCUS,
				Properties: []byte(`{"import_limit": 1}`),
			},

			assertErr: require.NoError,
			wantWorkerCommand: migration.WorkerCommand{
				IncusAgent:    api.DefaultIncusAgentConfig(),
				Command:       api.WORKERCOMMAND_IDLE,
				Location:      "/some/instance/A",
				SourceType:    api.SOURCETYPE_VMWARE,
				Source:        migration.Source{ID: 1, Name: "one", SourceType: api.SOURCETYPE_VMWARE, Properties: []byte(`{"import_limit": 1}`)},
				Distro:        osinfo.UbuntuLinux,
				DistroVersion: "24.04",
				OSType:        api.OSTYPE_LINUX,
				Architecture:  osarch.ArchitectureDefault,
			},
			wantMigrationStatus:        api.MIGRATIONSTATUS_IDLE,
			wantMigrationStatusMessage: "Waiting for other instances to finish importing",
		},
		{
			name:    "success - no update due to batch sync_limit",
			uuidArg: uuidA,

			repoGetByInstanceUUID: migration.QueueEntry{InstanceUUID: uuidA, BatchName: "one", ImportStage: migration.IMPORTSTAGE_BACKGROUND, MigrationStatus: api.MIGRATIONSTATUS_IDLE, Placement: api.Placement{TargetName: "one"}},

			batchSvcGetByName: migration.Batch{Defaults: api.BatchDefaults{Placement: defaultPlacement.Placement, SyncLimit: 1}, Name: "one"},
			instanceSvcGetByIDInstance: migration.Instance{
				UUID:       uuidA,
				Source:     "one",
				SourceType: api.SOURCETYPE_VMWARE,
				Properties: api.InstanceProperties{
					Location:         "/some/instance/A",
					OS:               "ubuntu",
					OSDescription:    "Ubuntu 24.04",
					BackgroundImport: true,
					Disks:            []api.InstancePropertiesDisk{{BackgroundImportVerified: true}},
				},
			},
			sourceSvcGetByIDSource: migration.Source{
				ID:         1,
				Name:       "one",
				SourceType: api.SOURCETYPE_VMWARE,
				Properties: []byte("{}"),
			},

			batchSyncLimit: 1,

			targetSvcGetByIDTarget: migration.Target{
				ID:         1,
				Name:       "one",
				TargetType: api.TARGETTYPE_INCUS,
				Properties: []byte("{}"),
			},
			batchSvcGetWindows: migration.Windows{{Name: "w1", Start: time.Now().Add(time.Hour)}},

			assertErr: require.NoError,
			wantWorkerCommand: migration.WorkerCommand{
				IncusAgent:    api.DefaultIncusAgentConfig(),
				Command:       api.WORKERCOMMAND_IDLE,
				Location:      "/some/instance/A",
				SourceType:    api.SOURCETYPE_VMWARE,
				Source:        migration.Source{ID: 1, Name: "one", SourceType: api.SOURCETYPE_VMWARE, Properties: []byte("{}")},
				Distro:        osinfo.UbuntuLinux,
				DistroVersion: "24.04",
				OSType:        api.OSTYPE_LINUX,
				Architecture:  osarch.ArchitectureDefault,
			},
		},
		{
			name:    "success - batch sync_limit does not block final import in migration window",
			uuidArg: uuidA,

			repoGetByInstanceUUID: migration.QueueEntry{InstanceUUID: uuidA, BatchName: "one", ImportStage: migration.IMPORTSTAGE_FINAL, MigrationStatus: api.MIGRATIONSTATUS_IDLE, Placement: api.Placement{TargetName: "one"}},

			batchSvcGetByName: migration.Batch{Defaults: api.BatchDefaults{Placement: defaultPlacement.Placement, SyncLimit: 1}, Name: "one"},
			instanceSvcGetByIDInstance: migration.Instance{
				UUID:       uuidA,
				Source:     "one",
				SourceType: api.SOURCETYPE_VMWARE,
				Properties: api.InstanceProperties{
					Location:         "/some/instance/A",
					OS:               "ubuntu",
					OSDescription:    "Ubuntu 24.04",
					BackgroundImport: true,
				},
			},
			sourceSvcGetByIDSource: migration.Source{
				ID:         1,
				Name:       "one",
				SourceType: api.SOURCETYPE_VMWARE,
				Properties: []byte("{}"),
			},

			batchSyncLimit: 1,

			targetSvcGetByIDTarget: migration.Target{
				ID:         1,
				Name:       "one",
				TargetType: api.TARGETTYPE_INCUS,
				Properties: []byte("{}"),
			},
			batchSvcGetWindows: migration.Windows{{Name: "w1", Start: time.Now().Add(-time.Minute)}},

			assertErr: require.NoError,
			wantWorkerCommand: migration.WorkerCommand{
				IncusAgent: api.DefaultIncusAgentConfig(),
				Command:    api.WORKERCOMMAND_FINALIZE_IMPORT,
				Location:   "/some/instance/A",
				SourceType: api.SOURCETYPE_VMWARE,
				Source: migration.Source{
					ID:         1,
					Name:       "one",
					SourceType: api.SOURCETYPE_VMWARE,
					Properties: []byte("{}"),
				},
				Distro:        osinfo.UbuntuLinux,
				DistroVersion: "24.04",
				OSType:        api.OSTYPE_LINUX,
				Architecture:  osarch.ArchitectureDefault,
			},
			wantMigrationStatus:        api.MIGRATIONSTATUS_FINAL_IMPORT,
			wantMigrationStatusMessage: string(api.MIGRATIONSTATUS_FINAL_IMPORT),
		},
		{
			name:    "success - no resync due to batch sync_limit",
			uuidArg: uuidA,

			repoGetByInstanceUUID: migration.QueueEntry{InstanceUUID: uuidA, BatchName: "one", ImportStage: migration.IMPORTSTAGE_FINAL, MigrationStatus: api.MIGRATIONSTATUS_IDLE, MigrationStatusMessage: "Waiting for migration window", LastBackgroundSync: time.Now().UTC(), Placement: api.Placement{TargetName: "one"}},

			batchSvcGetByName: migration.Batch{Defaults: api.BatchDefaults{Placement: defaultPlacement.Placement, SyncLimit: 1}, Name: "one"},
			instanceSvcGetByIDInstance: migration.Instance{
				UUID:       uuidA,
				Source:     "one",
				SourceType: api.SOURCETYPE_VMWARE,
				Properties: api.InstanceProperties{
					Location:         "/some/instance/A",
					OS:               "ubuntu",
					OSDescription:    "Ubuntu 24.04",
					BackgroundImport: true,
				},
			},
			sourceSvcGetByIDSource: migration.Source{
				ID:         1,
				Name:       "one",
				SourceType: api.SOURCETYPE_VMWARE,
				Properties: []byte("{}"),
			},

			batchSyncLimit: 1,

			targetSvcGetByIDTarget: migration.Target{
				ID:         1,
				Name:       "one",
				TargetType: api.TARGETTYPE_INCUS,
				Properties: []byte("{}"),
			},
			batchSvcGetWindows: migration.Windows{{Name: "w1", Start: time.Now().Add(time.Hour)}},

			assertErr: require.NoError,
			wantWorkerCommand: migration.WorkerCommand{
				IncusAgent:    api.DefaultIncusAgentConfig(),
				Command:       api.WORKERCOMMAND_IDLE,
				Location:      "/some/instance/A",
				SourceType:    api.SOURCETYPE_VMWARE,
				Source:        migration.Source{ID: 1, Name: "one", SourceType: api.SOURCETYPE_VMWARE, Properties: []byte("{}")},
				Distro:        osinfo.UbuntuLinux,
				DistroVersion: "24.04",
				OSType:        api.OSTYPE_LINUX,
				Architecture:  osarch.ArchitectureDefault,
			},
			wantMigrationStatus:        api.MIGRATIONSTATUS_IDLE,
			wantMigrationStatusMessage: string(api.MIGRATIONSTATUS_WAITING_IMPORT),
		},
		{
			name:    "success - update due to unmet concurrency limits",
			uuidArg: uuidA,

			repoGetByInstanceUUID: migration.QueueEntry{InstanceUUID: uuidA, BatchName: "one", MigrationStatus: api.MIGRATIONSTATUS_IDLE, Placement: api.Placement{TargetName: "one"}},

			batchSvcGetByName: migration.Batch{Defaults: defaultPlacement, Name: "one"},
			instanceSvcGetByIDInstance: migration.Instance{
				UUID:       uuidA,
				Source:     "one",
				SourceType: api.SOURCETYPE_VMWARE,
				Properties: api.InstanceProperties{
					Location:      "/some/instance/A",
					OS:            "ubuntu",
					OSDescription: "Ubuntu 24.04",
				},
			},
			sourceSvcGetByIDSource: migration.Source{
				ID:         1,
				Name:       "one",
				SourceType: api.SOURCETYPE_VMWARE,
				Properties: []byte(`{"import_limit": 1}`),
			},

			targetSvcGetByIDTarget: migration.Target{
				ID:         1,
				Name:       "one",
				TargetType: api.TARGETTYPE_INCUS,
				Properties: []byte(`{"import_limit": 1}`),
			},

			assertErr: require.NoError,
			wantWorkerCommand: migration.WorkerCommand{
				IncusAgent:    api.DefaultIncusAgentConfig(),
				Command:       api.WORKERCOMMAND_FINALIZE_IMPORT,
				Location:      "/some/instance/A",
				SourceType:    api.SOURCETYPE_VMWARE,
				Source:        migration.Source{ID: 1, Name: "one", SourceType: api.SOURCETYPE_VMWARE, Properties: []byte(`{"import_limit": 1}`)},
				Distro:        osinfo.UbuntuLinux,
				DistroVersion: "24.04",
				OSType:        api.OSTYPE_LINUX,
				Architecture:  osarch.ArchitectureDefault,
			},
			wantMigrationStatus:        api.MIGRATIONSTATUS_FINAL_IMPORT,
			wantMigrationStatusMessage: string(api.MIGRATIONSTATUS_FINAL_IMPORT),
		},
		{
			name:    "success - without migration window start time",
			uuidArg: uuidA,

			repoGetByInstanceUUID: migration.QueueEntry{InstanceUUID: uuidA, BatchName: "one", MigrationStatus: api.MIGRATIONSTATUS_IDLE, Placement: api.Placement{TargetName: "one"}},

			batchSvcGetByName: migration.Batch{Defaults: defaultPlacement, Name: "one"},
			instanceSvcGetByIDInstance: migration.Instance{
				UUID:       uuidA,
				Source:     "one",
				SourceType: api.SOURCETYPE_VMWARE,
				Properties: api.InstanceProperties{
					Location:      "/some/instance/A",
					OS:            "ubuntu",
					OSDescription: "Ubuntu 24.04",
				},
			},
			sourceSvcGetByIDSource: migration.Source{
				ID:         1,
				Name:       "one",
				SourceType: api.SOURCETYPE_VMWARE,
				Properties: []byte("{}"),
			},

			targetSvcGetByIDTarget: migration.Target{
				ID:         1,
				Name:       "one",
				TargetType: api.TARGETTYPE_INCUS,
				Properties: []byte("{}"),
			},

			assertErr: require.NoError,
			wantWorkerCommand: migration.WorkerCommand{
				IncusAgent:    api.DefaultIncusAgentConfig(),
				Command:       api.WORKERCOMMAND_FINALIZE_IMPORT,
				Location:      "/some/instance/A",
				SourceType:    api.SOURCETYPE_VMWARE,
				Source:        migration.Source{ID: 1, Name: "one", SourceType: api.SOURCETYPE_VMWARE, Properties: []byte("{}")},
				Distro:        osinfo.UbuntuLinux,
				DistroVersion: "24.04",
				OSType:        api.OSTYPE_LINUX,
				Architecture:  osarch.ArchitectureDefault,
			},
			wantMigrationStatus:        api.MIGRATIONSTATUS_FINAL_IMPORT,
			wantMigrationStatusMessage: string(api.MIGRATIONSTATUS_FINAL_IMPORT),
		},
		{
			name:    "success - without migration window start time, with matching constraint",
			uuidArg: uuidA,

			repoGetAll:            migration.QueueEntries{{InstanceUUID: uuidA, BatchName: "one", MigrationStatus: api.MIGRATIONSTATUS_IDLE}},
			repoGetByInstanceUUID: migration.QueueEntry{InstanceUUID: uuidA, BatchName: "one", MigrationStatus: api.MIGRATIONSTATUS_IDLE, Placement: api.Placement{TargetName: "one"}},

			batchSvcGetByName:    migration.Batch{Defaults: defaultPlacement, Name: "one", Constraints: []api.BatchConstraint{{IncludeExpression: "true", MaxConcurrentInstances: 1}}},
			instanceSvcGetQueued: migration.Instances{{UUID: uuidA}},
			instanceSvcGetByIDInstance: migration.Instance{
				UUID:       uuidA,
				Source:     "one",
				SourceType: api.SOURCETYPE_VMWARE,
				Properties: api.InstanceProperties{
					Location:      "/some/instance/A",
					OS:            "ubuntu",
					OSDescription: "Ubuntu 24.04",
				},
			},
			sourceSvcGetByIDSource: migration.Source{
				ID:         1,
				Name:       "one",
				SourceType: api.SOURCETYPE_VMWARE,
				Properties: []byte("{}"),
			},
			targetSvcGetByIDTarget: migration.Target{
				ID:         1,
				Name:       "one",
				TargetType: api.TARGETTYPE_INCUS,
				Properties: []byte("{}"),
			},

			assertErr: require.NoError,
			wantWorkerCommand: migration.WorkerCommand{
				IncusAgent:    api.DefaultIncusAgentConfig(),
				Command:       api.WORKERCOMMAND_FINALIZE_IMPORT,
				Location:      "/some/instance/A",
				SourceType:    api.SOURCETYPE_VMWARE,
				Source:        migration.Source{ID: 1, Name: "one", SourceType: api.SOURCETYPE_VMWARE, Properties: []byte("{}")},
				Distro:        osinfo.UbuntuLinux,
				DistroVersion: "24.04",
				OSType:        api.OSTYPE_LINUX,
				Architecture:  osarch.ArchitectureDefault,
			},
			wantMigrationStatus:        api.MIGRATIONSTATUS_FINAL_IMPORT,
			wantMigrationStatusMessage: string(api.MIGRATIONSTATUS_FINAL_IMPORT),
		},
		{
			name:                  "success - background disk sync",
			uuidArg:               uuidA,
			batchSvcGetByName:     migration.Batch{Defaults: defaultPlacement, Name: "one"},
			repoGetByInstanceUUID: migration.QueueEntry{InstanceUUID: uuidA, BatchName: "one", ImportStage: migration.IMPORTSTAGE_BACKGROUND, MigrationStatus: api.MIGRATIONSTATUS_IDLE, Placement: api.Placement{TargetName: "one"}},
			instanceSvcGetByIDInstance: migration.Instance{
				UUID:       uuidA,
				Source:     "one",
				SourceType: api.SOURCETYPE_VMWARE,
				Properties: api.InstanceProperties{
					Location:         "/some/instance/A",
					OS:               "ubuntu",
					OSDescription:    "Ubuntu 24.04",
					BackgroundImport: true,
				},
			},
			sourceSvcGetByIDSource: migration.Source{
				ID:         1,
				Name:       "one",
				SourceType: api.SOURCETYPE_VMWARE,
				Properties: []byte("{}"),
			},
			targetSvcGetByIDTarget: migration.Target{
				ID:         1,
				Name:       "one",
				TargetType: api.TARGETTYPE_INCUS,
				Properties: []byte("{}"),
			},

			assertErr: require.NoError,
			wantWorkerCommand: migration.WorkerCommand{
				IncusAgent: api.DefaultIncusAgentConfig(),
				Command:    api.WORKERCOMMAND_IMPORT_DISKS,
				Location:   "/some/instance/A",
				SourceType: api.SOURCETYPE_VMWARE,
				Source: migration.Source{
					ID:         1,
					Name:       "one",
					SourceType: api.SOURCETYPE_VMWARE,
					Properties: []byte("{}"),
				},
				Distro:        osinfo.UbuntuLinux,
				DistroVersion: "24.04",
				OSType:        api.OSTYPE_LINUX,
				Architecture:  osarch.ArchitectureDefault,
			},
			wantMigrationStatus:        api.MIGRATIONSTATUS_BACKGROUND_IMPORT,
			wantMigrationStatusMessage: string(api.MIGRATIONSTATUS_BACKGROUND_IMPORT),
		},
		{
			name:                  "success - background disk sync keeps the disk library of the queue entry",
			uuidArg:               uuidA,
			batchSvcGetByName:     migration.Batch{Defaults: defaultPlacement, Name: "one"},
			repoGetByInstanceUUID: migration.QueueEntry{InstanceUUID: uuidA, BatchName: "one", ImportStage: migration.IMPORTSTAGE_BACKGROUND, MigrationStatus: api.MIGRATIONSTATUS_IDLE, Placement: api.Placement{TargetName: "one"}, DiskLibrary: api.DISKLIBRARY_VMWARE},
			instanceSvcGetByIDInstance: migration.Instance{
				UUID:       uuidA,
				Source:     "one",
				SourceType: api.SOURCETYPE_VMWARE,
				Properties: api.InstanceProperties{
					Location:         "/some/instance/A",
					OS:               "ubuntu",
					OSDescription:    "Ubuntu 24.04",
					BackgroundImport: true,
				},
			},
			sourceSvcGetByIDSource: migration.Source{
				ID:         1,
				Name:       "one",
				SourceType: api.SOURCETYPE_VMWARE,
				Properties: []byte("{}"),
			},
			targetSvcGetByIDTarget: migration.Target{
				ID:         1,
				Name:       "one",
				TargetType: api.TARGETTYPE_INCUS,
				Properties: []byte("{}"),
			},

			assertErr: require.NoError,
			wantWorkerCommand: migration.WorkerCommand{
				IncusAgent: api.DefaultIncusAgentConfig(),
				Command:    api.WORKERCOMMAND_IMPORT_DISKS,
				Location:   "/some/instance/A",
				SourceType: api.SOURCETYPE_VMWARE,
				Source: migration.Source{
					ID:         1,
					Name:       "one",
					SourceType: api.SOURCETYPE_VMWARE,
					Properties: []byte("{}"),
				},
				Distro:        osinfo.UbuntuLinux,
				DistroVersion: "24.04",
				OSType:        api.OSTYPE_LINUX,
				Architecture:  osarch.ArchitectureDefault,
				DiskLibrary:   api.DISKLIBRARY_VMWARE,
			},
			wantMigrationStatus:        api.MIGRATIONSTATUS_BACKGROUND_IMPORT,
			wantMigrationStatusMessage: string(api.MIGRATIONSTATUS_BACKGROUND_IMPORT),
		},
		{
			name:                  "success - migration window started (perform final import)",
			uuidArg:               uuidA,
			batchSvcGetByName:     migration.Batch{Defaults: defaultPlacement, Name: "one"},
			repoGetByInstanceUUID: migration.QueueEntry{InstanceUUID: uuidA, BatchName: "one", MigrationStatus: api.MIGRATIONSTATUS_IDLE, ImportStage: migration.IMPORTSTAGE_FINAL, Placement: api.Placement{TargetName: "one"}},
			instanceSvcGetByIDInstance: migration.Instance{
				UUID:       uuidA,
				Source:     "one",
				SourceType: api.SOURCETYPE_VMWARE,
				Properties: api.InstanceProperties{
					Location:         "/some/instance/A",
					OS:               "ubuntu",
					OSDescription:    "Ubuntu 24.04",
					BackgroundImport: true,
				},
			},
			sourceSvcGetByIDSource: migration.Source{
				ID:         1,
				Name:       "one",
				SourceType: api.SOURCETYPE_VMWARE,
				Properties: []byte("{}"),
			},
			targetSvcGetByIDTarget: migration.Target{
				ID:         1,
				Name:       "one",
				TargetType: api.TARGETTYPE_INCUS,
				Properties: []byte("{}"),
			},
			batchSvcGetWindows: migration.Windows{{Name: "w1", Start: time.Now().Add(-time.Minute)}},

			assertErr: require.NoError,
			wantWorkerCommand: migration.WorkerCommand{
				IncusAgent: api.DefaultIncusAgentConfig(),
				Command:    api.WORKERCOMMAND_FINALIZE_IMPORT,
				Location:   "/some/instance/A",
				SourceType: api.SOURCETYPE_VMWARE,
				Source: migration.Source{
					ID:         1,
					Name:       "one",
					SourceType: api.SOURCETYPE_VMWARE,
					Properties: []byte("{}"),
				},
				Distro:        osinfo.UbuntuLinux,
				DistroVersion: "24.04",
				OSType:        api.OSTYPE_LINUX,
				Architecture:  osarch.ArchitectureDefault,
			},
			wantMigrationStatus:        api.MIGRATIONSTATUS_FINAL_IMPORT,
			wantMigrationStatusMessage: string(api.MIGRATIONSTATUS_FINAL_IMPORT),
		},
		{
			name:                  "success - migration window started (perform full initial import)",
			uuidArg:               uuidA,
			batchSvcGetByName:     migration.Batch{Defaults: defaultPlacement, Name: "one"},
			repoGetByInstanceUUID: migration.QueueEntry{InstanceUUID: uuidA, BatchName: "one", MigrationStatus: api.MIGRATIONSTATUS_IDLE, ImportStage: migration.IMPORTSTAGE_BACKGROUND, Placement: api.Placement{TargetName: "one"}},
			instanceSvcGetByIDInstance: migration.Instance{
				UUID:       uuidA,
				Source:     "one",
				SourceType: api.SOURCETYPE_VMWARE,
				Properties: api.InstanceProperties{
					Location:         "/some/instance/A",
					OS:               "ubuntu",
					OSDescription:    "Ubuntu 24.04",
					BackgroundImport: false,
				},
			},
			sourceSvcGetByIDSource: migration.Source{
				ID:         1,
				Name:       "one",
				SourceType: api.SOURCETYPE_VMWARE,
				Properties: []byte("{}"),
			},
			targetSvcGetByIDTarget: migration.Target{
				ID:         1,
				Name:       "one",
				TargetType: api.TARGETTYPE_INCUS,
				Properties: []byte("{}"),
			},
			batchSvcGetWindows: migration.Windows{{Name: "w1", Start: time.Now().Add(-time.Minute)}},

			assertErr: require.NoError,
			wantWorkerCommand: migration.WorkerCommand{
				IncusAgent: api.DefaultIncusAgentConfig(),
				Command:    api.WORKERCOMMAND_FINALIZE_IMPORT,
				Location:   "/some/instance/A",
				SourceType: api.SOURCETYPE_VMWARE,
				Source: migration.Source{
					ID:         1,
					Name:       "one",
					SourceType: api.SOURCETYPE_VMWARE,
					Properties: []byte("{}"),
				},
				Distro:        osinfo.UbuntuLinux,
				DistroVersion: "24.04",
				OSType:        api.OSTYPE_LINUX,
				Architecture:  osarch.ArchitectureDefault,
			},
			wantMigrationStatus:        api.MIGRATIONSTATUS_FINAL_IMPORT,
			wantMigrationStatusMessage: string(api.MIGRATIONSTATUS_FINAL_IMPORT),
		},
		{
			name:                  "success - migration window started (perform post import)",
			uuidArg:               uuidA,
			batchSvcGetByName:     migration.Batch{Defaults: defaultPlacement, Name: "one"},
			repoGetByInstanceUUID: migration.QueueEntry{InstanceUUID: uuidA, BatchName: "one", MigrationStatus: api.MIGRATIONSTATUS_IDLE, ImportStage: migration.IMPORTSTAGE_COMPLETE, Placement: api.Placement{TargetName: "one"}},
			instanceSvcGetByIDInstance: migration.Instance{
				UUID:       uuidA,
				Source:     "one",
				SourceType: api.SOURCETYPE_VMWARE,
				Properties: api.InstanceProperties{
					Location:         "/some/instance/A",
					OS:               "ubuntu",
					OSDescription:    "Ubuntu 24.04",
					BackgroundImport: true,
				},
			},
			sourceSvcGetByIDSource: migration.Source{
				ID:         1,
				Name:       "one",
				SourceType: api.SOURCETYPE_VMWARE,
				Properties: []byte("{}"),
			},
			targetSvcGetByIDTarget: migration.Target{
				ID:         1,
				Name:       "one",
				TargetType: api.TARGETTYPE_INCUS,
				Properties: []byte("{}"),
			},
			batchSvcGetWindows: migration.Windows{{Name: "w1", Start: time.Now().Add(-time.Minute)}},

			assertErr: require.NoError,
			wantWorkerCommand: migration.WorkerCommand{
				IncusAgent: api.DefaultIncusAgentConfig(),
				Command:    api.WORKERCOMMAND_POST_IMPORT,
				Location:   "/some/instance/A",
				SourceType: api.SOURCETYPE_VMWARE,
				Source: migration.Source{
					ID:         1,
					Name:       "one",
					SourceType: api.SOURCETYPE_VMWARE,
					Properties: []byte("{}"),
				},
				Distro:        osinfo.UbuntuLinux,
				DistroVersion: "24.04",
				OSType:        api.OSTYPE_LINUX,
				Architecture:  osarch.ArchitectureDefault,
			},
			wantMigrationStatus:        api.MIGRATIONSTATUS_POST_IMPORT,
			wantMigrationStatusMessage: string(api.MIGRATIONSTATUS_POST_IMPORT),
		},
		{
			name:                  "success - migration window started (perform post import with full import)",
			uuidArg:               uuidA,
			batchSvcGetByName:     migration.Batch{Defaults: defaultPlacement, Name: "one"},
			repoGetByInstanceUUID: migration.QueueEntry{InstanceUUID: uuidA, BatchName: "one", MigrationStatus: api.MIGRATIONSTATUS_IDLE, ImportStage: migration.IMPORTSTAGE_COMPLETE, Placement: api.Placement{TargetName: "one"}},
			instanceSvcGetByIDInstance: migration.Instance{
				UUID:       uuidA,
				Source:     "one",
				SourceType: api.SOURCETYPE_VMWARE,
				Properties: api.InstanceProperties{
					Location:         "/some/instance/A",
					OS:               "ubuntu",
					OSDescription:    "Ubuntu 24.04",
					BackgroundImport: false,
				},
			},
			sourceSvcGetByIDSource: migration.Source{
				ID:         1,
				Name:       "one",
				SourceType: api.SOURCETYPE_VMWARE,
				Properties: []byte("{}"),
			},
			targetSvcGetByIDTarget: migration.Target{
				ID:         1,
				Name:       "one",
				TargetType: api.TARGETTYPE_INCUS,
				Properties: []byte("{}"),
			},
			batchSvcGetWindows: migration.Windows{{Name: "w1", Start: time.Now().Add(-time.Minute)}},

			assertErr: require.NoError,
			wantWorkerCommand: migration.WorkerCommand{
				IncusAgent: api.DefaultIncusAgentConfig(),
				Command:    api.WORKERCOMMAND_POST_IMPORT,
				Location:   "/some/instance/A",
				SourceType: api.SOURCETYPE_VMWARE,
				Source: migration.Source{
					ID:         1,
					Name:       "one",
					SourceType: api.SOURCETYPE_VMWARE,
					Properties: []byte("{}"),
				},
				Distro:        osinfo.UbuntuLinux,
				DistroVersion: "24.04",
				OSType:        api.OSTYPE_LINUX,
				Architecture:  osarch.ArchitectureDefault,
			},
			wantMigrationStatus:        api.MIGRATIONSTATUS_POST_IMPORT,
			wantMigrationStatusMessage: string(api.MIGRATIONSTATUS_POST_IMPORT),
		},
		{
			name:    "success - migration window started, with matching constraint",
			uuidArg: uuidA,

			repoGetAll:            migration.QueueEntries{{InstanceUUID: uuidA, BatchName: "one", MigrationStatus: api.MIGRATIONSTATUS_IDLE}},
			repoGetByInstanceUUID: migration.QueueEntry{InstanceUUID: uuidA, BatchName: "one", MigrationStatus: api.MIGRATIONSTATUS_IDLE, Placement: api.Placement{TargetName: "one"}},

			batchSvcGetByName:    migration.Batch{Defaults: defaultPlacement, Name: "one", Constraints: []api.BatchConstraint{{IncludeExpression: "true", MaxConcurrentInstances: 1}}},
			instanceSvcGetQueued: migration.Instances{{UUID: uuidA}},
			instanceSvcGetByIDInstance: migration.Instance{
				UUID:       uuidA,
				Source:     "one",
				SourceType: api.SOURCETYPE_VMWARE,
				Properties: api.InstanceProperties{
					Location:         "/some/instance/A",
					OS:               "ubuntu",
					OSDescription:    "Ubuntu 24.04",
					BackgroundImport: true,
				},
			},
			sourceSvcGetByIDSource: migration.Source{
				ID:         1,
				Name:       "one",
				SourceType: api.SOURCETYPE_VMWARE,
				Properties: []byte("{}"),
			},
			targetSvcGetByIDTarget: migration.Target{
				ID:         1,
				Name:       "one",
				TargetType: api.TARGETTYPE_INCUS,
				Properties: []byte("{}"),
			},
			batchSvcGetWindows: migration.Windows{{Name: "w1", Start: time.Now().Add(-time.Minute)}},

			assertErr: require.NoError,
			wantWorkerCommand: migration.WorkerCommand{
				IncusAgent:    api.DefaultIncusAgentConfig(),
				Command:       api.WORKERCOMMAND_FINALIZE_IMPORT,
				Location:      "/some/instance/A",
				SourceType:    api.SOURCETYPE_VMWARE,
				Source:        migration.Source{ID: 1, Name: "one", SourceType: api.SOURCETYPE_VMWARE, Properties: []byte("{}")},
				Distro:        osinfo.UbuntuLinux,
				DistroVersion: "24.04",
				OSType:        api.OSTYPE_LINUX,
				Architecture:  osarch.ArchitectureDefault,
			},
			wantMigrationStatus:        api.MIGRATIONSTATUS_FINAL_IMPORT,
			wantMigrationStatusMessage: string(api.MIGRATIONSTATUS_FINAL_IMPORT),
		},
		{
			name:    "success - migration window started, with matching constraint and min migration time",
			uuidArg: uuidA,

			repoGetAll:            migration.QueueEntries{{InstanceUUID: uuidA, BatchName: "one", MigrationStatus: api.MIGRATIONSTATUS_IDLE}},
			repoGetByInstanceUUID: migration.QueueEntry{InstanceUUID: uuidA, BatchName: "one", MigrationStatus: api.MIGRATIONSTATUS_IDLE, Placement: api.Placement{TargetName: "one"}},

			batchSvcGetByName:    migration.Batch{Defaults: defaultPlacement, Name: "one", Constraints: []api.BatchConstraint{{IncludeExpression: "true", MaxConcurrentInstances: 1, MinInstanceBootTime: api.AsDuration(time.Hour)}}},
			instanceSvcGetQueued: migration.Instances{{UUID: uuidA}},
			instanceSvcGetByIDInstance: migration.Instance{
				UUID:       uuidA,
				Source:     "one",
				SourceType: api.SOURCETYPE_VMWARE,
				Properties: api.InstanceProperties{
					Location:         "/some/instance/A",
					OS:               "ubuntu",
					OSDescription:    "Ubuntu 24.04",
					BackgroundImport: true,
				},
			},
			sourceSvcGetByIDSource: migration.Source{
				ID:         1,
				Name:       "one",
				SourceType: api.SOURCETYPE_VMWARE,
				Properties: []byte("{}"),
			},
			targetSvcGetByIDTarget: migration.Target{
				ID:         1,
				Name:       "one",
				TargetType: api.TARGETTYPE_INCUS,
				Properties: []byte("{}"),
			},
			batchSvcGetWindows: migration.Windows{{Name: "w1", Start: time.Now().Add(-time.Minute), End: time.Now().Add(time.Hour * 2)}},

			assertErr: require.NoError,
			wantWorkerCommand: migration.WorkerCommand{
				IncusAgent:    api.DefaultIncusAgentConfig(),
				Command:       api.WORKERCOMMAND_FINALIZE_IMPORT,
				Location:      "/some/instance/A",
				SourceType:    api.SOURCETYPE_VMWARE,
				Source:        migration.Source{ID: 1, Name: "one", SourceType: api.SOURCETYPE_VMWARE, Properties: []byte("{}")},
				Distro:        osinfo.UbuntuLinux,
				DistroVersion: "24.04",
				OSType:        api.OSTYPE_LINUX,
				Architecture:  osarch.ArchitectureDefault,
			},
			wantMigrationStatus:        api.MIGRATIONSTATUS_FINAL_IMPORT,
			wantMigrationStatusMessage: string(api.MIGRATIONSTATUS_FINAL_IMPORT),
		},
		{
			name:    "no change - migration window started, with matching constraint and min migration time not met",
			uuidArg: uuidA,

			repoGetAll:            migration.QueueEntries{{InstanceUUID: uuidA, BatchName: "one", MigrationStatus: api.MIGRATIONSTATUS_IDLE}},
			repoGetByInstanceUUID: migration.QueueEntry{InstanceUUID: uuidA, BatchName: "one", MigrationStatus: api.MIGRATIONSTATUS_IDLE, Placement: api.Placement{TargetName: "one"}},

			batchSvcGetByName:    migration.Batch{Defaults: defaultPlacement, Name: "one", Constraints: []api.BatchConstraint{{IncludeExpression: "true", MaxConcurrentInstances: 1, MinInstanceBootTime: api.AsDuration(time.Hour)}}},
			instanceSvcGetQueued: migration.Instances{{UUID: uuidA}},
			instanceSvcGetByIDInstance: migration.Instance{
				UUID:       uuidA,
				Source:     "one",
				SourceType: api.SOURCETYPE_VMWARE,
				Properties: api.InstanceProperties{
					Location:         "/some/instance/A",
					OS:               "ubuntu",
					OSDescription:    "Ubuntu 24.04",
					BackgroundImport: true,
				},
			},
			sourceSvcGetByIDSource: migration.Source{
				ID:         1,
				Name:       "one",
				SourceType: api.SOURCETYPE_VMWARE,
				Properties: []byte("{}"),
			},
			targetSvcGetByIDTarget: migration.Target{
				ID:         1,
				Name:       "one",
				TargetType: api.TARGETTYPE_INCUS,
				Properties: []byte("{}"),
			},
			batchSvcGetWindows: migration.Windows{{Name: "w1", Start: time.Now().Add(-time.Minute), End: time.Now().Add(time.Hour)}},

			assertErr: require.NoError,
			wantWorkerCommand: migration.WorkerCommand{
				IncusAgent:    api.DefaultIncusAgentConfig(),
				Command:       api.WORKERCOMMAND_IDLE,
				Location:      "/some/instance/A",
				SourceType:    api.SOURCETYPE_VMWARE,
				Source:        migration.Source{ID: 1, Name: "one", SourceType: api.SOURCETYPE_VMWARE, Properties: []byte("{}")},
				Distro:        osinfo.UbuntuLinux,
				DistroVersion: "24.04",
				OSType:        api.OSTYPE_LINUX,
				Architecture:  osarch.ArchitectureDefault,
			},
			wantMigrationStatus:        api.MIGRATIONSTATUS_FINAL_IMPORT,
			wantMigrationStatusMessage: string(api.MIGRATIONSTATUS_FINAL_IMPORT),
		},
		{
			name:    "no change - migration window started, with matching constraint and concurrent instances exceeded",
			uuidArg: uuidA,

			repoGetAll:            migration.QueueEntries{{InstanceUUID: uuidA, BatchName: "one", MigrationStatus: api.MIGRATIONSTATUS_IDLE}, {InstanceUUID: uuidB, BatchName: "one", MigrationStatus: api.MIGRATIONSTATUS_FINAL_IMPORT}},
			repoGetByInstanceUUID: migration.QueueEntry{InstanceUUID: uuidA, BatchName: "one", MigrationStatus: api.MIGRATIONSTATUS_IDLE, Placement: api.Placement{TargetName: "one"}},

			batchSvcGetByName:    migration.Batch{Name: "one", Constraints: []api.BatchConstraint{{IncludeExpression: "true", MaxConcurrentInstances: 1, MinInstanceBootTime: api.AsDuration(time.Hour)}}},
			instanceSvcGetQueued: migration.Instances{{UUID: uuidA}, {UUID: uuidB}},
			instanceSvcGetByIDInstance: migration.Instance{
				UUID:       uuidA,
				Source:     "one",
				SourceType: api.SOURCETYPE_VMWARE,
				Properties: api.InstanceProperties{
					Location:         "/some/instance/A",
					OS:               "ubuntu",
					OSDescription:    "Ubuntu 24.04",
					BackgroundImport: true,
				},
			},
			sourceSvcGetByIDSource: migration.Source{
				ID:         1,
				Name:       "one",
				SourceType: api.SOURCETYPE_VMWARE,
				Properties: []byte(`{}`),
			},
			targetSvcGetByIDTarget: migration.Target{
				ID:         1,
				Name:       "one",
				TargetType: api.TARGETTYPE_INCUS,
				Properties: []byte("{}"),
			},
			batchSvcGetWindows: migration.Windows{{Name: "w1", Start: time.Now().Add(-time.Minute), End: time.Now().Add(time.Hour * 2)}},

			assertErr: require.NoError,
			wantWorkerCommand: migration.WorkerCommand{
				IncusAgent:    api.DefaultIncusAgentConfig(),
				Command:       api.WORKERCOMMAND_IDLE,
				Location:      "/some/instance/A",
				SourceType:    api.SOURCETYPE_VMWARE,
				Source:        migration.Source{ID: 1, Name: "one", SourceType: api.SOURCETYPE_VMWARE, Properties: []byte("{}")},
				Distro:        osinfo.UbuntuLinux,
				DistroVersion: "24.04",
				OSType:        api.OSTYPE_LINUX,
				Architecture:  osarch.ArchitectureDefault,
			},
			wantMigrationStatus:        api.MIGRATIONSTATUS_FINAL_IMPORT,
			wantMigrationStatusMessage: string(api.MIGRATIONSTATUS_FINAL_IMPORT),
		},
		{
			name:                  "error - instance.GetByID",
			uuidArg:               uuidA,
			instanceSvcGetByIDErr: boom.Error,

			assertErr: boom.ErrorIs,
		},
		{
			name:                  "error - source.GetByID",
			uuidArg:               uuidA,
			repoGetByInstanceUUID: migration.QueueEntry{InstanceUUID: uuidA, BatchName: "one", MigrationStatus: api.MIGRATIONSTATUS_IDLE, Placement: api.Placement{TargetName: "one"}},
			instanceSvcGetByIDInstance: migration.Instance{
				UUID:       uuidA,
				Source:     "one",
				SourceType: api.SOURCETYPE_VMWARE,
				Properties: api.InstanceProperties{
					Location:                       "/some/instance/A",
					OS:                             "ubuntu",
					OSDescription:                  "Ubuntu 24.04",
					InstancePropertiesConfigurable: api.InstancePropertiesConfigurable{Name: "A"},
				},
			},
			sourceSvcGetByIDErr: boom.Error,

			assertErr: boom.ErrorIs,
		},
		{
			name:                  "error - batch.GetByName",
			uuidArg:               uuidA,
			repoGetByInstanceUUID: migration.QueueEntry{InstanceUUID: uuidA, BatchName: "one", MigrationStatus: api.MIGRATIONSTATUS_IDLE, Placement: api.Placement{TargetName: "one"}},
			targetSvcGetByIDTarget: migration.Target{
				ID:         1,
				Name:       "one",
				TargetType: api.TARGETTYPE_INCUS,
				Properties: []byte("{}"),
			},
			batchSvcGetByNameErr: boom.Error,
			instanceSvcGetByIDInstance: migration.Instance{
				UUID:       uuidA,
				Source:     "one",
				SourceType: api.SOURCETYPE_VMWARE,
				Properties: api.InstanceProperties{
					Location:                       "/some/instance/A",
					OS:                             "ubuntu",
					OSDescription:                  "Ubuntu 24.04",
					InstancePropertiesConfigurable: api.InstancePropertiesConfigurable{Name: "A"},
				},
			},
			sourceSvcGetByIDSource: migration.Source{
				ID:         1,
				Name:       "one",
				SourceType: api.SOURCETYPE_VMWARE,
				Properties: []byte("{}"),
			},

			assertErr: boom.ErrorIs,
		},
		{
			name:                  "error - target.GetByName",
			uuidArg:               uuidA,
			repoGetByInstanceUUID: migration.QueueEntry{InstanceUUID: uuidA, BatchName: "one", MigrationStatus: api.MIGRATIONSTATUS_IDLE, Placement: api.Placement{TargetName: "one"}},
			batchSvcGetByName:     migration.Batch{Name: "one", Constraints: []api.BatchConstraint{{IncludeExpression: "true", MaxConcurrentInstances: 1, MinInstanceBootTime: api.AsDuration(time.Hour)}}},
			instanceSvcGetByIDInstance: migration.Instance{
				UUID:       uuidA,
				Source:     "one",
				SourceType: api.SOURCETYPE_VMWARE,
				Properties: api.InstanceProperties{
					Location:                       "/some/instance/A",
					OS:                             "ubuntu",
					OSDescription:                  "Ubuntu 24.04",
					InstancePropertiesConfigurable: api.InstancePropertiesConfigurable{Name: "A"},
				},
			},
			sourceSvcGetByIDSource: migration.Source{
				ID:         1,
				Name:       "one",
				SourceType: api.SOURCETYPE_VMWARE,
				Properties: []byte("{}"),
			},
			targetSvcGetByIDErr: boom.Error,

			assertErr: boom.ErrorIs,
		},
		{
			name:                  "error - batch.GetEarliestWindow",
			uuidArg:               uuidA,
			repoGetByInstanceUUID: migration.QueueEntry{InstanceUUID: uuidA, BatchName: "one", MigrationStatus: api.MIGRATIONSTATUS_IDLE, Placement: api.Placement{TargetName: "one"}},
			batchSvcGetByName:     migration.Batch{Name: "one", Constraints: []api.BatchConstraint{{IncludeExpression: "true", MaxConcurrentInstances: 1, MinInstanceBootTime: api.AsDuration(time.Hour)}}},
			instanceSvcGetByIDInstance: migration.Instance{
				UUID:       uuidA,
				Source:     "one",
				SourceType: api.SOURCETYPE_VMWARE,
				Properties: api.InstanceProperties{
					Location:                       "/some/instance/A",
					OS:                             "ubuntu",
					OSDescription:                  "Ubuntu 24.04",
					InstancePropertiesConfigurable: api.InstancePropertiesConfigurable{Name: "A"},
				},
			},
			sourceSvcGetByIDSource: migration.Source{
				ID:         1,
				Name:       "one",
				SourceType: api.SOURCETYPE_VMWARE,
				Properties: []byte("{}"),
			},
			targetSvcGetByIDTarget: migration.Target{
				ID:         1,
				Name:       "one",
				TargetType: api.TARGETTYPE_INCUS,
				Properties: []byte("{}"),
			},
			batchSvcGetWindowsErr: boom.Error,

			assertErr: boom.ErrorIs,
		},
		{
			name:                     "error - repo.GetByInstanceUUID",
			repoGetByInstanceUUIDErr: boom.Error,
			uuidArg:                  uuidA,

			assertErr: boom.ErrorIs,
		},
		{
			name:                  "error - repo.Update",
			uuidArg:               uuidA,
			batchSvcGetByName:     migration.Batch{Name: "one", Constraints: []api.BatchConstraint{{IncludeExpression: "true", MaxConcurrentInstances: 1, MinInstanceBootTime: api.AsDuration(time.Hour)}}},
			repoGetByInstanceUUID: migration.QueueEntry{InstanceUUID: uuidA, BatchName: "one", ImportStage: migration.IMPORTSTAGE_BACKGROUND, MigrationStatus: api.MIGRATIONSTATUS_IDLE, Placement: api.Placement{TargetName: "one"}},
			instanceSvcGetByIDInstance: migration.Instance{
				Source:     "one",
				SourceType: api.SOURCETYPE_VMWARE,
				UUID:       uuidA,
				Properties: api.InstanceProperties{
					Location:         "/some/instance/A",
					OS:               "ubuntu",
					OSDescription:    "Ubuntu 24.04",
					BackgroundImport: true,
				},
			},
			sourceSvcGetByIDSource: migration.Source{
				ID:         1,
				Name:       "one",
				SourceType: api.SOURCETYPE_VMWARE,
				Properties: []byte("{}"),
			},
			targetSvcGetByIDTarget: migration.Target{
				ID:         1,
				Name:       "one",
				TargetType: api.TARGETTYPE_INCUS,
				Properties: []byte("{}"),
			},
			repoUpdateErr: boom.Error,

			assertErr: boom.ErrorIs,
		},
	}

	for _, base := range tests {
		if base.name != "success - migration window started (perform post import)" {
			continue
		}

		for _, restart := range []bool{false, true} {
			for _, instanceFeatures := range []*api.IncusAgentConfig{nil, {}, {Features: &api.IncusAgentFeatures{}}, {Features: &api.IncusAgentFeatures{Exec: true}}} {
				tc := base
				tc.name = "agent configuration restart=" + strconv.FormatBool(restart) + " override=" + strconv.Itoa(len(tests))
				tc.batchSvcGetByName.Config.IncusAgent = &api.IncusAgentConfig{Features: &api.IncusAgentFeatures{Exec: false, State: true}}
				tc.instanceSvcGetByIDInstance.Overrides.IncusAgent = instanceFeatures
				tc.wantWorkerCommand.IncusAgent = tc.batchSvcGetByName.Config.IncusAgent
				if instanceFeatures != nil && instanceFeatures.Features != nil {
					tc.wantWorkerCommand.IncusAgent = instanceFeatures
				}

				if restart {
					tc.repoGetByInstanceUUID.MigrationStatus = api.MIGRATIONSTATUS_FINAL_IMPORT
					tc.repoGetByInstanceUUID.ImportStage = migration.IMPORTSTAGE_FINAL
					tc.repoGetByInstanceUUID.LastWorkerStatus = api.WORKERRESPONSE_RUNNING
					tc.wantWorkerCommand.Command = api.WORKERCOMMAND_FINALIZE_IMPORT
					tc.checkUpdate = false
				}

				tests = append(tests, tc)
			}
		}
	}

	source := migration.Source{ID: 1, Name: "one", SourceType: api.SOURCETYPE_VMWARE, Properties: []byte("{}")}
	noWindows := testCase{
		name:    "success - no configured windows",
		uuidArg: uuidA,
		repoGetByInstanceUUID: migration.QueueEntry{
			InstanceUUID:           uuidA,
			BatchName:              "one",
			MigrationStatus:        api.MIGRATIONSTATUS_IDLE,
			MigrationStatusMessage: "Waiting for worker to connect",
			ImportStage:            migration.IMPORTSTAGE_FINAL,
			Placement:              api.Placement{TargetName: "one"},
		},
		batchSvcGetByName: migration.Batch{Defaults: defaultPlacement, Name: "one"},
		instanceSvcGetByIDInstance: migration.Instance{
			UUID:       uuidA,
			Source:     "one",
			SourceType: api.SOURCETYPE_VMWARE,
			Properties: api.InstanceProperties{Location: "/some/instance/A", OS: "ubuntu", OSDescription: "Ubuntu 24.04", BackgroundImport: true},
		},
		sourceSvcGetByIDSource: source,
		targetSvcGetByIDTarget: migration.Target{ID: 1, Name: "one", TargetType: api.TARGETTYPE_INCUS, Properties: []byte("{}")},
		batchSvcGetWindows:     migration.Windows{},

		assertErr:                  require.NoError,
		checkUpdate:                true,
		wantMigrationStatus:        api.MIGRATIONSTATUS_FINAL_IMPORT,
		wantMigrationStatusMessage: string(api.MIGRATIONSTATUS_FINAL_IMPORT),
		wantImportStage:            migration.IMPORTSTAGE_FINAL,
		wantWorkerCommand: migration.WorkerCommand{
			IncusAgent:    api.DefaultIncusAgentConfig(),
			Command:       api.WORKERCOMMAND_FINALIZE_IMPORT,
			Location:      "/some/instance/A",
			SourceType:    api.SOURCETYPE_VMWARE,
			Source:        source,
			Distro:        osinfo.UbuntuLinux,
			DistroVersion: "24.04",
			OSType:        api.OSTYPE_LINUX,
			Architecture:  osarch.ArchitectureDefault,
		},
	}

	fullWindow := noWindows
	fullWindow.name = "success - configured window full"
	fullWindow.batchSvcGetWindows = migration.Windows{{Name: "w0", Start: time.Now().Add(-time.Minute), Config: api.MigrationWindowConfig{Capacity: 1}}}
	fullWindow.repoGetAll = migration.QueueEntries{{
		InstanceUUID:        uuidB,
		BatchName:           "one",
		MigrationStatus:     api.MIGRATIONSTATUS_FINAL_IMPORT,
		MigrationWindowName: sql.NullString{Valid: true, String: "w0"},
	}}
	fullWindow.wantWorkerCommand.Command = api.WORKERCOMMAND_IDLE
	fullWindow.wantMigrationStatus = api.MIGRATIONSTATUS_IDLE
	fullWindow.wantMigrationStatusMessage = "Waiting for migration window"

	zeroTime := noWindows
	zeroTime.name = "success - named zero-time window"
	zeroTime.batchSvcGetWindows = migration.Windows{{Name: "w0", Config: api.MigrationWindowConfig{Capacity: 1}}}
	zeroTime.wantWindowName = sql.NullString{Valid: true, String: "w0"}

	tests = append(tests, fullWindow, noWindows, zeroTime)

	for _, last := range []api.WorkerResponseType{api.WORKERRESPONSE_UNKNOWN, api.WORKERRESPONSE_SUCCESS} {
		final := noWindows
		final.name = "lost final dispatch last=" + strconv.Itoa(int(last))
		final.repoGetByInstanceUUID.LastWorkerStatus = last
		final.repoll = true

		background := final
		background.name = "lost background dispatch last=" + strconv.Itoa(int(last))
		background.repoGetByInstanceUUID.ImportStage = migration.IMPORTSTAGE_BACKGROUND
		background.wantWorkerCommand.Command = api.WORKERCOMMAND_IMPORT_DISKS
		background.wantMigrationStatus = api.MIGRATIONSTATUS_BACKGROUND_IMPORT
		background.wantMigrationStatusMessage = string(api.MIGRATIONSTATUS_BACKGROUND_IMPORT)
		background.wantImportStage = migration.IMPORTSTAGE_BACKGROUND
		tests = append(tests, background, final)
	}

	failedCheck := zeroTime
	failedCheck.name = "repoll after final import IsRunning failure"
	failedCheck.repoGetByInstanceUUID.LastWorkerStatus = api.WORKERRESPONSE_SUCCESS
	failedCheck.repoll = true
	failedCheck.isRunningErr = boom.Error
	tests = append(tests, failedCheck)

	refusal := noWindows
	refusal.repoGetByInstanceUUID.ImportStage = migration.IMPORTSTAGE_COMPLETE
	refusal.checkUpdate = false
	refusal.noWrite = true
	refusal.wantWorkerCommand = migration.WorkerCommand{}

	failed := refusal
	failed.name = "error - repoll failed entry"
	failed.repoGetByInstanceUUID.MigrationStatus = api.MIGRATIONSTATUS_ERROR
	failed.repoGetByInstanceUUID.SecretToken = uuidB
	failed.attempt = uuidB
	failed.assertErr = func(tt require.TestingT, err error, a ...any) {
		require.Same(tt, migration.ErrWorkerEntryFailed, err, a...)
		require.ErrorIs(tt, err, migration.ErrOperationNotPermitted, a...)
	}

	stale := failed
	stale.name = "error - repoll failed entry with stale attempt"
	stale.attempt = uuidA
	stale.assertErr = func(tt require.TestingT, err error, a ...any) {
		require.True(tt, incusAPI.StatusErrorCheck(err, http.StatusUnauthorized), a...)
		require.EqualError(tt, err, "Worker attempt has changed", a...)
	}

	recovering := failed
	recovering.name = "error - repoll failed entry during recovery"
	recovering.repoGetByInstanceUUID.WorkerRecoverySince = sql.NullTime{Time: time.Now().UTC(), Valid: true}
	recovering.assertErr = func(tt require.TestingT, err error, a ...any) {
		require.ErrorIs(tt, err, migration.ErrOperationNotPermitted, a...)
		require.EqualError(tt, err, fmt.Sprintf("Instance %q: the recovery of its worker is in progress: Operation not permitted", uuidA), a...)
	}

	lookupFailed := failed
	lookupFailed.name = "error - repoll failed entry with failed instance lookup"
	lookupFailed.instanceSvcGetByIDErr = boom.Error
	lookupFailed.assertErr = func(tt require.TestingT, err error, a ...any) {
		require.ErrorIs(tt, err, boom.Error, a...)
	}

	tests = append(tests, failed, stale, recovering, lookupFailed)

	for _, refused := range []struct {
		name   string
		status api.MigrationStatusType
		last   api.WorkerResponseType
	}{
		{"conflict", api.MIGRATIONSTATUS_CONFLICT, api.WORKERRESPONSE_FAILED},
		{"canceled", api.MIGRATIONSTATUS_CANCELED, api.WORKERRESPONSE_UNKNOWN},
		{"blocked", api.MIGRATIONSTATUS_BLOCKED, api.WORKERRESPONSE_UNKNOWN},
		{"waiting", api.MIGRATIONSTATUS_WAITING, api.WORKERRESPONSE_UNKNOWN},
		{"waiting import", api.MIGRATIONSTATUS_WAITING_IMPORT, api.WORKERRESPONSE_UNKNOWN},
		{"creating", api.MIGRATIONSTATUS_CREATING, api.WORKERRESPONSE_UNKNOWN},
		{"worker done", api.MIGRATIONSTATUS_WORKER_DONE, api.WORKERRESPONSE_SUCCESS},
		{"finished", api.MIGRATIONSTATUS_FINISHED, api.WORKERRESPONSE_SUCCESS},
		{"post import restart", api.MIGRATIONSTATUS_POST_IMPORT, api.WORKERRESPONSE_RUNNING},
	} {
		tc := refusal
		tc.name = "error - repoll " + refused.name
		tc.repoGetByInstanceUUID.MigrationStatus = refused.status
		tc.repoGetByInstanceUUID.LastWorkerStatus = refused.last
		tc.assertErr = func(tt require.TestingT, err error, a ...any) {
			require.ErrorIs(tt, err, migration.ErrOperationNotPermitted, a...)
			want := fmt.Sprintf("Instance '%s' isn't idle: %s (%s): Operation not permitted",
				refusal.instanceSvcGetByIDInstance.Properties.Location, refused.status, refusal.repoGetByInstanceUUID.MigrationStatusMessage)
			require.EqualError(tt, err, want, a...)
		}

		tests = append(tests, tc)
	}

	// The import limits count only the copies of the same source, target and batch.
	otherCopies := noWindows
	otherCopies.name = "success - copies of other sources, targets and batches do not count"
	otherCopies.sourceSvcGetByIDSource.Properties = []byte(`{"import_limit": 1}`)
	otherCopies.wantWorkerCommand.Source.Properties = otherCopies.sourceSvcGetByIDSource.Properties
	otherCopies.targetSvcGetByIDTarget.Properties = []byte(`{"import_limit": 1}`)
	otherCopies.batchSvcGetByName.Defaults.SyncLimit = 1
	otherCopies.otherImports = 3

	sourceFull := otherCopies
	sourceFull.name = "no change - a stored copy of the same source holds the final import"
	sourceFull.sourceImportLimit = 1
	sourceFull.wantWorkerCommand.Command = api.WORKERCOMMAND_IDLE
	sourceFull.wantMigrationStatus = api.MIGRATIONSTATUS_IDLE
	sourceFull.wantMigrationStatusMessage = string(api.MIGRATIONSTATUS_WAITING_IMPORT)

	postImport := sourceFull
	postImport.name = "success - post-import is not held by reached import limits"
	postImport.targetImportLimit = 1
	postImport.repoGetByInstanceUUID.ImportStage = migration.IMPORTSTAGE_COMPLETE
	postImport.wantWorkerCommand.Command = api.WORKERCOMMAND_POST_IMPORT
	postImport.wantMigrationStatus = api.MIGRATIONSTATUS_POST_IMPORT
	postImport.wantMigrationStatusMessage = string(api.MIGRATIONSTATUS_POST_IMPORT)
	postImport.wantImportStage = migration.IMPORTSTAGE_COMPLETE

	// A batch that does not run holds a new disk pass and a new final import, and changes only the message of the entry.
	for _, status := range []struct {
		name   string
		status api.BatchStatusType
	}{
		{"stopped", api.BATCHSTATUS_STOPPED},
		{"error", api.BATCHSTATUS_ERROR},
		{"defined", api.BATCHSTATUS_DEFINED},
		{"finished", api.BATCHSTATUS_FINISHED},
		{"no status", ""},
	} {
		for _, stage := range []migration.ImportStage{migration.IMPORTSTAGE_BACKGROUND, migration.IMPORTSTAGE_FINAL} {
			tc := noWindows
			tc.name = "batch gate - " + status.name + " batch holds stage " + string(stage)
			tc.batchSvcGetByName.Status = status.status
			tc.noBatchStatus = status.status == ""
			tc.repoGetByInstanceUUID.ImportStage = stage
			tc.repoGetByInstanceUUID.MigrationWindowName = sql.NullString{Valid: true, String: "w0"}
			tc.repoGetByInstanceUUID.BackgroundPasses = 2
			tc.repoGetByInstanceUUID.LastPassChangedBytes = sql.NullInt64{Valid: true, Int64: 7}
			tc.repoGetByInstanceUUID.FinalGuardDiverted = true
			tc.wantDiverted = true
			tc.wantMigrationStatus = api.MIGRATIONSTATUS_IDLE
			tc.wantMigrationStatusMessage = "Waiting for the batch to run"
			tc.wantImportStage = stage
			tc.wantWindowName = sql.NullString{Valid: true, String: "w0"}
			tc.wantWorkerCommand.Command = api.WORKERCOMMAND_IDLE
			tc.messageOnly = true
			tc.noReads = true

			again := tc
			again.name += " without a second write"
			again.repoGetByInstanceUUID.MigrationStatusMessage = "Waiting for the batch to run"
			again.checkUpdate = false
			again.messageOnly = false
			again.noWrite = true
			tests = append(tests, tc, again)
		}
	}

	// The conversion after a finished final import runs in every batch: its source is already off.
	for _, status := range []api.BatchStatusType{api.BATCHSTATUS_STOPPED, api.BATCHSTATUS_ERROR} {
		tc := postImport
		tc.name = "batch gate - " + string(status) + " batch still converts"
		tc.batchSvcGetByName.Status = status
		tests = append(tests, tc)
	}

	// A command in flight is sent again in a batch that does not run: the worker may have powered the source off.
	gateResend := noWindows
	gateResend.name = "batch gate - stopped batch re-sends an active final import"
	gateResend.batchSvcGetByName.Status = api.BATCHSTATUS_STOPPED
	gateResend.repoGetByInstanceUUID.MigrationStatus = api.MIGRATIONSTATUS_FINAL_IMPORT
	gateResend.repoGetByInstanceUUID.LastWorkerStatus = api.WORKERRESPONSE_RUNNING
	gateResend.checkUpdate = false
	gateResend.noWrite = true
	tests = append(tests, gateResend)

	// A batch that runs again replaces the wait message, also when the entry then waits for its window without a write.
	gateResumed := noWindows
	gateResumed.name = "batch gate - running batch replaces the wait message"
	gateResumed.instanceSvcGetByIDInstance.Properties.BackgroundImport = false
	gateResumed.repoGetByInstanceUUID.ImportStage = migration.IMPORTSTAGE_BACKGROUND
	gateResumed.repoGetByInstanceUUID.MigrationStatusMessage = "Waiting for the batch to run"
	gateResumed.repoGetByInstanceUUID.BackgroundPasses = 2
	gateResumed.repoGetByInstanceUUID.LastPassChangedBytes = sql.NullInt64{Valid: true, Int64: 7}
	gateResumed.repoGetByInstanceUUID.FinalGuardDiverted = true
	gateResumed.batchSvcGetWindows = migration.Windows{{Name: "w0", Start: time.Now().Add(time.Hour), End: time.Now().Add(2 * time.Hour)}}
	gateResumed.wantDiverted = true
	gateResumed.wantMigrationStatus = api.MIGRATIONSTATUS_IDLE
	gateResumed.wantMigrationStatusMessage = "Waiting for migration window"
	gateResumed.wantImportStage = migration.IMPORTSTAGE_BACKGROUND
	gateResumed.wantWorkerCommand.Command = api.WORKERCOMMAND_IDLE
	gateResumed.messageOnly = true
	tests = append(tests, gateResumed)

	batchFinals := otherCopies
	batchFinals.name = "success - final imports of the same batch do not use its sync_limit"
	batchFinals.sameBatchFinals = 2
	batchFinals.repoGetByInstanceUUID.ImportStage = migration.IMPORTSTAGE_BACKGROUND
	batchFinals.wantWorkerCommand.Command = api.WORKERCOMMAND_IMPORT_DISKS
	batchFinals.wantMigrationStatus = api.MIGRATIONSTATUS_BACKGROUND_IMPORT
	batchFinals.wantMigrationStatusMessage = string(api.MIGRATIONSTATUS_BACKGROUND_IMPORT)
	batchFinals.wantImportStage = migration.IMPORTSTAGE_BACKGROUND

	tests = append(tests, otherCopies, sourceFull, postImport, batchFinals)

	// The host session limit: a final import of a VM with two disks on host "host-1" of source "one", limit 4.
	hostLimit := noWindows
	hostLimit.name = "host limit - copy fits next to a running copy on the same host"
	hostLimit.repoGetByInstanceUUID.SourceHost = "host-1"
	hostLimit.repoGetByInstanceUUID.SourceHostReadAt = time.Now().UTC().Add(-2 * time.Minute)
	hostLimit.instanceSvcGetByIDInstance.Properties.Disks = []api.InstancePropertiesDisk{{Name: "a", Supported: true, BackgroundImportVerified: true}, {Name: "b", Supported: true, BackgroundImportVerified: true}}
	hostLimit.sourceSvcGetByIDSource.Properties = []byte(`{"host_session_limit": 4}`)
	hostLimit.wantWorkerCommand.Source.Properties = hostLimit.sourceSvcGetByIDSource.Properties
	hostLimit.hostImports, hostLimit.hostImportInstances = chargedImport("one", "host-1", 2)
	hostLimit.checkCharge = true
	hostLimit.wantChargedHost = "host-1"
	hostLimit.wantChargedSessions = 2

	// hostWait returns the row of a copy that does not start: the entry keeps its status, import stage and window.
	hostWait := func(base testCase, name string, message string) testCase {
		tc := base
		tc.name = name
		tc.wantWorkerCommand.Command = api.WORKERCOMMAND_IDLE
		tc.wantMigrationStatus = base.repoGetByInstanceUUID.MigrationStatus
		tc.wantMigrationStatusMessage = message
		tc.wantImportStage = base.repoGetByInstanceUUID.ImportStage
		tc.wantWindowName = base.repoGetByInstanceUUID.MigrationWindowName
		tc.wantChargedHost = ""
		tc.wantChargedSessions = 0
		return tc
	}

	const hostUnknownMessage = "Waiting for the ESXi host of the VM to be read from the source"
	const hostFullMessage = `Waiting for other disk copies on ESXi host "host-1" to finish (host_session_limit 4)`

	hostUnknown := hostWait(hostLimit, "host limit - unknown host waits", hostUnknownMessage)
	hostUnknown.repoGetByInstanceUUID.SourceHost = ""
	hostUnknown.repoGetByInstanceUUID.SourceHostReadAt = time.Time{}
	hostUnknown.noSourceHost = true
	hostUnknown.hostImports, hostUnknown.hostImportInstances = nil, nil

	hostStale := hostWait(hostLimit, "host limit - host read too long ago waits", hostUnknownMessage)
	hostStale.repoGetByInstanceUUID.SourceHostReadAt = time.Now().UTC().Add(-4 * time.Minute)

	hostFull := hostWait(hostLimit, "host limit - full host waits", hostFullMessage)
	hostFull.hostImports, hostFull.hostImportInstances = chargedImport("one", "host-1", 3)

	// The window of a final import is not assigned when the copy does not start.
	hostFullWindow := hostWait(hostLimit, "host limit - full host does not assign the window", hostFullMessage)
	hostFullWindow.batchSvcGetWindows = zeroTime.batchSvcGetWindows
	hostFullWindow.hostImports, hostFullWindow.hostImportInstances = chargedImport("one", "host-1", 3)

	hostOther := hostLimit
	hostOther.name = "host limit - copies on another host do not count"
	hostOther.hostImports, hostOther.hostImportInstances = chargedImport("one", "host-2", 4)

	hostOtherSource := hostLimit
	hostOtherSource.name = "host limit - the same host ID on another source does not count"
	hostOtherSource.hostImports, hostOtherSource.hostImportInstances = chargedImport("other", "host-1", 4)

	// A copy from before the host limit has no charge. It counts min(disks, parallel disks) on every host of its
	// source, until its host is known. A charged copy of 1 session on host-1 makes the sum decide: 2 + 1 + 2 > 4.
	hostUncharged := hostWait(hostLimit, "host limit - running copy without a charge counts on every host", hostFullMessage)
	hostUncharged.hostImports, hostUncharged.hostImportInstances = chargedImport("one", "", 0)
	hostUncharged.hostImportInstances[0].Properties.Disks = make([]api.InstancePropertiesDisk, 3)
	extraImports, extraInstances := chargedImport("one", "host-1", 1)
	hostUncharged.hostImports = append(hostUncharged.hostImports, extraImports...)
	hostUncharged.hostImportInstances = append(hostUncharged.hostImportInstances, extraInstances...)

	hostUnchargedKnown := hostLimit
	hostUnchargedKnown.name = "host limit - running copy without a charge counts on its known host only"
	hostUnchargedKnown.hostImports, hostUnchargedKnown.hostImportInstances = chargedImport("one", "", 0)
	hostUnchargedKnown.hostImports[0].SourceHost = "host-2"
	hostUnchargedKnown.hostImportInstances[0].Properties.Disks = make([]api.InstancePropertiesDisk, 3)

	hostUnchargedSame := hostWait(hostUnchargedKnown, "host limit - running copy without a charge counts on the same known host", hostFullMessage)
	hostUnchargedSame.hostImports, hostUnchargedSame.hostImportInstances = chargedImport("one", "", 0)
	hostUnchargedSame.hostImports[0].SourceHost = "host-1"
	hostUnchargedSame.hostImportInstances[0].Properties.Disks = make([]api.InstancePropertiesDisk, 3)
	extraImports, extraInstances = chargedImport("one", "host-1", 1)
	hostUnchargedSame.hostImports = append(hostUnchargedSame.hostImports, extraImports...)
	hostUnchargedSame.hostImportInstances = append(hostUnchargedSame.hostImportInstances, extraInstances...)

	hostOversize := hostWait(hostUnknown, "host limit - copy larger than the limit waits, also with an unknown host", `Waiting for source "one". The disk copy needs 2 NFC sessions (parallel disks: 2, sessions per disk: 1, library "vmware"), exceeding host_session_limit 1. Raise host_session_limit only after measuring that the ESXi host can serve 2 sessions with this buffer profile. The source can be changed only when none of its instances is in a batch that is Running, Stopped or in Error.`)
	hostOversize.sourceSvcGetByIDSource.Properties = []byte(`{"host_session_limit": 1}`)
	hostOversize.wantWorkerCommand.Source.Properties = hostOversize.sourceSvcGetByIDSource.Properties
	hostOversize.hostImports, hostOversize.hostImportInstances = nil, nil

	hostNoLimit := hostLimit
	hostNoLimit.name = "host limit - no host limit starts the copy without a host"
	hostNoLimit.sourceSvcGetByIDSource.Properties = []byte(`{"host_session_limit": -1, "host_nfc_memory_limit_mib": -1}`)
	hostNoLimit.wantWorkerCommand.Source.Properties = hostNoLimit.sourceSvcGetByIDSource.Properties
	hostNoLimit.repoGetByInstanceUUID.SourceHost = ""
	hostNoLimit.repoGetByInstanceUUID.SourceHostReadAt = time.Time{}
	hostNoLimit.noSourceHost = true
	hostNoLimit.hostImports, hostNoLimit.hostImportInstances = chargedImport("one", "host-1", 100)
	hostNoLimit.wantChargedHost = ""

	hostDefault := hostLimit
	hostDefault.name = "host limit - default limit of 16 sessions fits"
	hostDefault.sourceSvcGetByIDSource.Properties = []byte("{}")
	hostDefault.wantWorkerCommand.Source.Properties = hostDefault.sourceSvcGetByIDSource.Properties
	hostDefault.hostImports, hostDefault.hostImportInstances = chargedImport("one", "host-1", 14)

	hostDefaultFull := hostWait(hostDefault, "host limit - default limit of 16 sessions is full", `Waiting for other disk copies on ESXi host "host-1" to finish (host_session_limit 16)`)
	hostDefaultFull.hostImports, hostDefaultFull.hostImportInstances = chargedImport("one", "host-1", 15)

	hostBackground := hostLimit
	hostBackground.name = "host limit - background copy is charged"
	hostBackground.repoGetByInstanceUUID.ImportStage = migration.IMPORTSTAGE_BACKGROUND
	hostBackground.wantWorkerCommand.Command = api.WORKERCOMMAND_IMPORT_DISKS
	hostBackground.wantMigrationStatus = api.MIGRATIONSTATUS_BACKGROUND_IMPORT
	hostBackground.wantMigrationStatusMessage = string(api.MIGRATIONSTATUS_BACKGROUND_IMPORT)
	hostBackground.wantImportStage = migration.IMPORTSTAGE_BACKGROUND

	hostBackgroundFull := hostWait(hostBackground, "host limit - background copy waits for a full host", hostFullMessage)
	hostBackgroundFull.hostImports, hostBackgroundFull.hostImportInstances = chargedImport("one", "host-1", 3)

	// The post-import step copies no disk.
	hostPostImport := hostUnknown
	hostPostImport.name = "host limit - post-import is not held"
	hostPostImport.repoGetByInstanceUUID.ImportStage = migration.IMPORTSTAGE_COMPLETE
	hostPostImport.sourceSvcGetByIDSource.Properties = []byte(`{"host_session_limit": 1}`)
	hostPostImport.wantWorkerCommand.Source.Properties = hostPostImport.sourceSvcGetByIDSource.Properties
	hostPostImport.wantWorkerCommand.Command = api.WORKERCOMMAND_POST_IMPORT
	hostPostImport.wantMigrationStatus = api.MIGRATIONSTATUS_POST_IMPORT
	hostPostImport.wantMigrationStatusMessage = string(api.MIGRATIONSTATUS_POST_IMPORT)
	hostPostImport.wantImportStage = migration.IMPORTSTAGE_COMPLETE

	// The worker copies at most internal.MaxParallelDisks disks of a VM at the same time: a VM with more disks costs only
	// that many sessions.
	hostManyDisks := hostLimit
	hostManyDisks.name = "host limit - a VM with more disks than the parallel disks costs the parallel disks"
	hostManyDisks.sourceSvcGetByIDSource.Properties = []byte(`{"host_session_limit": 2}`)
	hostManyDisks.wantWorkerCommand.Source.Properties = hostManyDisks.sourceSvcGetByIDSource.Properties
	hostManyDisks.instanceSvcGetByIDInstance.Properties.Disks = make([]api.InstancePropertiesDisk, 5)
	hostManyDisks.hostImports, hostManyDisks.hostImportInstances = nil, nil
	tests = append(tests, hostManyDisks)

	// A copy that needs exactly the limit starts on an empty host.
	hostExact := hostLimit
	hostExact.name = "host limit - a copy that needs exactly the limit starts"
	hostExact.sourceSvcGetByIDSource.Properties = []byte(`{"host_session_limit": 2}`)
	hostExact.wantWorkerCommand.Source.Properties = hostExact.sourceSvcGetByIDSource.Properties
	hostExact.hostImports, hostExact.hostImportInstances = nil, nil
	tests = append(tests, hostExact)

	// A copy dispatched with no host limit and no known host stored its session count: that count is used.
	hostStoredSessions := hostWait(hostLimit, "host limit - running copy without a host keeps its stored session count", hostFullMessage)
	hostStoredSessions.hostImports, hostStoredSessions.hostImportInstances = chargedImport("one", "", 3)
	hostStoredSessions.hostImportInstances[0].Properties.Disks = make([]api.InstancePropertiesDisk, 1)
	tests = append(tests, hostStoredSessions)

	// The NFC sessions per disk come from the disk policy of the queued library (#168).
	nfcRow := func(name string, library api.DiskLibrary, props string, disks int, sessions int) testCase {
		tc := hostLimit
		tc.name = "nfc sessions - " + name
		tc.repoGetByInstanceUUID.DiskLibrary = library
		tc.wantWorkerCommand.DiskLibrary = library
		tc.sourceSvcGetByIDSource.Properties = []byte(props)
		tc.wantWorkerCommand.Source.Properties = tc.sourceSvcGetByIDSource.Properties
		tc.instanceSvcGetByIDInstance.Properties.Disks = make([]api.InstancePropertiesDisk, disks)
		tc.hostImports, tc.hostImportInstances = nil, nil
		tc.wantChargedSessions = sessions
		return tc
	}

	const sourceChangeHint = "The source can be changed only when none of its instances is in a batch that is Running, Stopped or in Error."

	// A source without nfc_sessions uses the OpenVDDK default, lowered so that a copy of two disks fits the limits (#463).
	nfcDefault := nfcRow("openvddk without nfc_sessions uses the default, at most 2 sessions per disk at a host limit of 4", api.DISKLIBRARY_OPENVDDK, `{"disk_library": "openvddk", "host_session_limit": 4}`, 2, 2*min(api.DefaultOpenVDDKNFCSessions, 2))
	nfcDefaultLimits := nfcRow("openvddk without nfc_sessions uses the default, at most 8 sessions per disk at the default limits", api.DISKLIBRARY_OPENVDDK, `{"disk_library": "openvddk"}`, 2, 2*min(api.DefaultOpenVDDKNFCSessions, 8))
	nfcDefaultMemory := nfcRow("openvddk without nfc_sessions and 8 MiB buffers uses the default, at most 3 sessions per disk at the default memory budget", api.DISKLIBRARY_OPENVDDK, `{"disk_library": "openvddk", "nfc_buffer_size_64kb": 32}`, 2, 2*min(api.DefaultOpenVDDKNFCSessions, 3))
	nfcSessionFit := nfcRow("four explicit sessions per disk fit at three", api.DISKLIBRARY_OPENVDDK, `{"disk_library":"openvddk","nfc_sessions":4,"nfc_buffer_size_64kb":32}`, 2, 6)
	nfcBufferFit := nfcRow("eight buffers per session fit at six", api.DISKLIBRARY_OPENVDDK, `{"disk_library":"openvddk","nfc_sessions":1,"nfc_buffer_size_64kb":32,"nfc_buffer_count":8,"host_nfc_memory_limit_mib":24}`, 2, 2)
	nfcDefaultMemory.checkFit = true
	nfcSessionFit.checkFit = true
	nfcSessionFit.wantFitNote = "NFC sessions per disk lowered from 4 to 3 to fit the 48 MiB host NFC memory limit"
	nfcBufferFit.checkFit = true
	nfcBufferFit.wantFitNote = "NFC buffers lowered from 2048 KiB x 8 to 2048 KiB x 6 to fit the 24 MiB host NFC memory limit"
	tests = append(tests, nfcDefaultLimits, nfcDefaultMemory, nfcSessionFit, nfcBufferFit)

	// The NFC memory of a copy is its sessions times the memory of one session (the buffer product when not measured),
	// plus one query session per parallel disk with the VMware library. Running copies are priced the same way from
	// their stored sessions. 2 MiB buffers here: 2 MiB per session.
	const twoMiB = `"nfc_buffer_size_64kb": 32, "nfc_buffer_count": 1`
	memFits := nfcRow("memory - a copy of 16 MiB fits next to 8 MiB on a budget of 24 MiB", api.DISKLIBRARY_OPENVDDK, `{"disk_library": "openvddk", "nfc_sessions": 4, `+twoMiB+`, "host_nfc_memory_limit_mib": 24}`, 2, 8)
	memFits.hostImports, memFits.hostImportInstances = chargedImport("one", "host-1", 4)
	memFits.hostImports[0].DiskLibrary = api.DISKLIBRARY_OPENVDDK
	memFull := hostWait(memFits, "memory - a copy of 16 MiB waits next to 10 MiB on a budget of 24 MiB", `Waiting for other disk copies on ESXi host "host-1" to finish (host_nfc_memory_limit_mib 24)`)
	memFull.hostImports, memFull.hostImportInstances = chargedImport("one", "host-1", 5)
	memFull.hostImports[0].DiskLibrary = api.DISKLIBRARY_OPENVDDK
	memOversize := nfcRow("memory - three sessions per disk fit 12 MiB into 15 MiB", api.DISKLIBRARY_OPENVDDK, `{"disk_library": "openvddk", "nfc_sessions": 4, `+twoMiB+`, "host_nfc_memory_limit_mib": 15}`, 2, 6)
	memOversize.checkFit = true
	memOversize.wantFitNote = "NFC sessions per disk lowered from 4 to 3 to fit the 15 MiB host NFC memory limit"
	memVMware := nfcRow("memory - the vmware library counts one query session per disk: 8 MiB fits 8 MiB", api.DISKLIBRARY_VMWARE, `{"disk_library": "vmware", `+twoMiB+`, "host_nfc_memory_limit_mib": 8}`, 2, 2)
	memVMwareOversize := nfcRow("memory - 1792 KiB per data and query session fits 7 MiB", api.DISKLIBRARY_VMWARE, `{"disk_library": "vmware", `+twoMiB+`, "host_nfc_memory_limit_mib": 7}`, 2, 2)
	memVMwareOversize.checkFit = true
	memVMwareOversize.wantFitNote = "NFC buffers lowered from 2048 KiB x 1 to 1792 KiB x 1 to fit the 7 MiB host NFC memory limit"

	// A running copy without a stored count of the VMware library: 2 sessions and 2 query sessions, 8 MiB.
	memLegacyFits := nfcRow("memory - a running vmware copy without a stored count counts its query sessions: 8 + 16 fits 24 MiB", api.DISKLIBRARY_OPENVDDK, `{"disk_library": "openvddk", "nfc_sessions": 4, `+twoMiB+`, "host_nfc_memory_limit_mib": 24}`, 2, 8)
	memLegacyFits.hostImports, memLegacyFits.hostImportInstances = chargedImport("one", "", 0)
	memLegacyFits.hostImports[0].SourceHost = "host-1"
	memLegacyFits.hostImports[0].DiskLibrary = api.DISKLIBRARY_VMWARE
	memLegacyFits.hostImportInstances[0].Properties.Disks = make([]api.InstancePropertiesDisk, 2)
	memLegacyFull := hostWait(memLegacyFits, "memory - a running vmware copy without a stored count: 8 + 16 waits for 23 MiB", `Waiting for other disk copies on ESXi host "host-1" to finish (host_nfc_memory_limit_mib 23)`)
	memLegacyFull.sourceSvcGetByIDSource.Properties = []byte(`{"disk_library": "openvddk", "nfc_sessions": 4, ` + twoMiB + `, "host_nfc_memory_limit_mib": 23}`)
	memLegacyFull.wantWorkerCommand.Source.Properties = memLegacyFull.sourceSvcGetByIDSource.Properties

	// A source with only the memory budget: the session count is not limited, but the copy needs a recent host.
	memOnly := nfcRow("memory - without a session limit a copy of 32 sessions fits the memory budget", api.DISKLIBRARY_OPENVDDK, `{"disk_library": "openvddk", "nfc_sessions": 16, "host_session_limit": -1}`, 2, 32)
	memOnlyStale := hostWait(memOnly, "memory - without a session limit the copy waits for its host read", hostUnknownMessage)
	memOnlyStale.repoGetByInstanceUUID.SourceHostReadAt = time.Now().UTC().Add(-4 * time.Minute)
	memOnlyStale.hostImports, memOnlyStale.hostImportInstances = nil, nil
	tests = append(tests, memFits, memFull, memOversize, memVMware, memVMwareOversize, memLegacyFits, memLegacyFull, memOnly, memOnlyStale)

	// A small VM of an OpenVDDK source without nfc_sessions gets the light profile (#248): one session per disk, in its
	// charge and in the policy of its command; a big VM keeps the default. The limit is 100 GiB here.
	sizedDisks := func(capacities ...int64) []api.InstancePropertiesDisk {
		disks := make([]api.InstancePropertiesDisk, 0, len(capacities))
		for i, capacity := range capacities {
			disks = append(disks, api.InstancePropertiesDisk{Name: string(rune('a' + i)), Capacity: capacity, Supported: true, BackgroundImportVerified: true})
		}

		return disks
	}

	lightSmall := nfcRow("light profile - a small VM holds one session per disk", api.DISKLIBRARY_OPENVDDK, `{"disk_library": "openvddk"}`, 2, 2)
	lightSmall.instanceSvcGetByIDInstance.Properties.Disks = sizedDisks(50<<30, 60<<30)
	lightSmall.lightThreshold = 100 << 30
	lightBig := nfcRow("light profile - a big VM keeps the default", api.DISKLIBRARY_OPENVDDK, `{"disk_library": "openvddk"}`, 2, 2*min(api.DefaultOpenVDDKNFCSessions, 8))
	lightBig.instanceSvcGetByIDInstance.Properties.Disks = sizedDisks(50<<30, 200<<30)
	lightBig.lightThreshold = 100 << 30
	lightOff := nfcRow("light profile - disabled, a small VM keeps the default", api.DISKLIBRARY_OPENVDDK, `{"disk_library": "openvddk"}`, 2, 2*min(api.DefaultOpenVDDKNFCSessions, 8))
	lightOff.instanceSvcGetByIDInstance.Properties.Disks = sizedDisks(50<<30, 60<<30)
	tests = append(tests, lightSmall, lightBig, lightOff)

	// A disk copy is never sent with a source whose policy does not resolve for the queued library: a fresh copy waits
	// (nfcPolicy above), and a re-sent copy fails the poll with the entry unchanged. A post-import step still gets the
	// stored source: it does not read the disks.
	for _, status := range []api.MigrationStatusType{api.MIGRATIONSTATUS_BACKGROUND_IMPORT, api.MIGRATIONSTATUS_FINAL_IMPORT} {
		tc := noWindows
		tc.name = "invalid policy - a re-sent " + string(status) + " fails the poll"
		tc.repoGetByInstanceUUID.MigrationStatus = status
		tc.repoGetByInstanceUUID.DiskLibrary = api.DISKLIBRARY_VMWARE
		tc.sourceSvcGetByIDSource.Properties = []byte(`{"disk_library": "openvddk", "nfc_sessions": 4}`)
		tc.checkUpdate = false
		tc.noWrite = true
		tc.wantWorkerCommand = migration.WorkerCommand{}
		tc.assertErr = func(tt require.TestingT, err error, a ...any) {
			require.ErrorIs(tt, err, migration.ErrOperationNotPermitted, a...)
			require.ErrorContains(tt, err, `the disk policy of source "one" for queued library "vmware" is invalid`, a...)
		}

		tests = append(tests, tc)
	}

	postImportInvalid := postImport
	postImportInvalid.name = "invalid policy - post-import gets the stored source"
	postImportInvalid.repoGetByInstanceUUID.DiskLibrary = api.DISKLIBRARY_VMWARE
	postImportInvalid.sourceSvcGetByIDSource.Properties = []byte(`{"disk_library": "openvddk", "nfc_sessions": 4}`)
	postImportInvalid.wantWorkerCommand.Source.Properties = postImportInvalid.sourceSvcGetByIDSource.Properties
	postImportInvalid.wantWorkerCommand.DiskLibrary = api.DISKLIBRARY_VMWARE
	tests = append(tests, postImportInvalid)

	idleInvalid := noWindows
	idleInvalid.name = "invalid policy - an IDLE answer gets the stored source"
	idleInvalid.batchSvcGetByName.Status = api.BATCHSTATUS_STOPPED
	idleInvalid.repoGetByInstanceUUID.ImportStage = migration.IMPORTSTAGE_BACKGROUND
	idleInvalid.repoGetByInstanceUUID.DiskLibrary = api.DISKLIBRARY_VMWARE
	idleInvalid.sourceSvcGetByIDSource.Properties = []byte(`{"disk_library": "openvddk", "nfc_sessions": 4}`)
	idleInvalid.wantWorkerCommand.Command = api.WORKERCOMMAND_IDLE
	idleInvalid.wantWorkerCommand.Source.Properties = idleInvalid.sourceSvcGetByIDSource.Properties
	idleInvalid.wantWorkerCommand.DiskLibrary = api.DISKLIBRARY_VMWARE
	idleInvalid.wantMigrationStatus = idleInvalid.repoGetByInstanceUUID.MigrationStatus
	idleInvalid.wantMigrationStatusMessage = "Waiting for the batch to run"
	idleInvalid.wantImportStage = migration.IMPORTSTAGE_BACKGROUND
	idleInvalid.checkUpdate = false
	idleInvalid.messageOnly = true
	tests = append(tests, idleInvalid)

	postImportResendInvalid := postImportInvalid
	postImportResendInvalid.name = "invalid policy - a re-sent post-import gets the stored source"
	postImportResendInvalid.repoGetByInstanceUUID.MigrationStatus = api.MIGRATIONSTATUS_POST_IMPORT
	postImportResendInvalid.repoGetByInstanceUUID.LastWorkerStatus = api.WORKERRESPONSE_UNKNOWN
	postImportResendInvalid.wantWorkerCommand.PostImportResend = true
	postImportResendInvalid.checkUpdate = false
	postImportResendInvalid.noWrite = true
	tests = append(tests, postImportResendInvalid)

	nfcOne := nfcRow("openvddk with nfc_sessions 1", api.DISKLIBRARY_OPENVDDK, `{"disk_library": "openvddk", "nfc_sessions": 1, "host_session_limit": 4}`, 2, 2)
	nfcFour := nfcRow("nfc_sessions 4 with two disks", api.DISKLIBRARY_OPENVDDK, `{"disk_library": "openvddk", "nfc_sessions": 4, "host_session_limit": 16}`, 2, 8)
	nfcFourOneDisk := nfcRow("nfc_sessions 4 with one disk", api.DISKLIBRARY_OPENVDDK, `{"disk_library": "openvddk", "nfc_sessions": 4, "host_session_limit": 16}`, 1, 4)
	nfcFourThreeDisks := nfcRow("nfc_sessions 4 with three disks counts the parallel disks", api.DISKLIBRARY_OPENVDDK, `{"disk_library": "openvddk", "nfc_sessions": 4, "host_session_limit": 16}`, 3, 8)
	nfcVMware := nfcRow("the vmware library holds one session per disk", api.DISKLIBRARY_VMWARE, `{"disk_library": "vmware", "host_session_limit": 4}`, 3, 2)
	nfcSourceVMware := nfcRow("the queued library decides, not the library of the source", api.DISKLIBRARY_OPENVDDK, `{"disk_library": "vmware", "nfc_sessions": 4, "host_session_limit": 16}`, 3, 8)

	nfcNoLimit := nfcRow("the charge is stored without a host limit", api.DISKLIBRARY_OPENVDDK, `{"disk_library": "openvddk", "nfc_sessions": 16, "host_session_limit": -1, "host_nfc_memory_limit_mib": -1}`, 2, 32)
	nfcNoLimit.repoGetByInstanceUUID.SourceHost = ""
	nfcNoLimit.repoGetByInstanceUUID.SourceHostReadAt = time.Time{}
	nfcNoLimit.noSourceHost = true
	nfcNoLimit.wantChargedHost = ""

	nfcFits := nfcRow("a charge of 8 fits a limit of 8 on an empty host", api.DISKLIBRARY_OPENVDDK, `{"disk_library": "openvddk", "nfc_sessions": 4, "host_session_limit": 8}`, 2, 8)
	nfcFull := hostWait(nfcFits, "nfc sessions - a charge of 8 waits next to one running session (limit 8)", `Waiting for other disk copies on ESXi host "host-1" to finish (host_session_limit 8)`)
	nfcFull.hostImports, nfcFull.hostImportInstances = chargedImport("one", "host-1", 1)

	nfcOversize := nfcRow("nfc sessions - two disks fit the default limit at eight sessions each", api.DISKLIBRARY_OPENVDDK, `{"disk_library": "openvddk", "nfc_sessions": 16}`, 2, 16)
	nfcOversize.checkFit = true
	nfcOversize.wantFitNote = "NFC sessions per disk lowered from 16 to 8 to fit the host session limit of 16"
	nfcOversizeOneDisk := nfcRow("nfc sessions - one disk fits a stored limit of one", api.DISKLIBRARY_OPENVDDK, `{"disk_library": "openvddk", "nfc_sessions": 2, "host_session_limit": 1}`, 1, 1)
	nfcOversizeOneDisk.checkFit = true
	nfcOversizeOneDisk.wantFitNote = "NFC sessions per disk lowered from 2 to 1 to fit the host session limit of 1"

	// A session limit below the parallel disks cannot be met by any fit: the copy waits with the remedy to raise it.
	nfcOversizeTwoDisks := hostWait(nfcRow("x", api.DISKLIBRARY_OPENVDDK, `{"disk_library": "openvddk", "nfc_sessions": 2, "host_session_limit": 1}`, 2, 0), "nfc sessions - two disks with two sessions wait for a limit of 1",
		`Waiting for source "one". The disk copy needs 4 NFC sessions (parallel disks: 2, sessions per disk: 2, library "openvddk"), exceeding host_session_limit 1. Lower nfc_sessions if the limit allows at least one session per parallel disk, or raise host_session_limit only after measuring that the ESXi host can serve 4 sessions with this buffer profile. `+sourceChangeHint)
	nfcOversizeTwoDisks.checkFit = true

	const policyMessage = `Waiting for source "one". The disk policy for queued library "vmware" is invalid because nfc_sessions requires disk library "openvddk" (got "vmware"). ` + sourceChangeHint
	nfcPolicy := hostWait(nfcRow("x", api.DISKLIBRARY_VMWARE, `{"disk_library": "openvddk", "nfc_sessions": 4, "host_session_limit": 4}`, 2, 0), "nfc sessions - a policy that the queued library refuses waits", policyMessage)
	nfcPolicyNoLimit := hostWait(nfcRow("x", api.DISKLIBRARY_VMWARE, `{"disk_library": "openvddk", "nfc_sessions": 4, "host_session_limit": -1, "host_nfc_memory_limit_mib": -1}`, 2, 0), "nfc sessions - a refused policy waits also without a host limit", policyMessage)
	nfcTransports := hostWait(nfcRow("x", api.DISKLIBRARY_OPENVDDK, `{"disk_library": "openvddk", "transports": ["nbd", "nbdssl"], "host_session_limit": 4}`, 2, 0), "nfc sessions - invalid transports wait",
		`Waiting for source "one". The disk policy for queued library "openvddk" is invalid because transports must be ["nbdssl"], ["nbdssl","nbd"] or ["nbd"]. `+sourceChangeHint)
	nfcRange := hostWait(nfcRow("x", api.DISKLIBRARY_OPENVDDK, `{"disk_library": "openvddk", "nfc_sessions": 17, "host_session_limit": 4}`, 2, 0), "nfc sessions - nfc_sessions out of range waits",
		`Waiting for source "one". The disk policy for queued library "openvddk" is invalid because nfc_sessions must be 0 or between 1 and 16. `+sourceChangeHint)

	// The post-import step copies no disk, so its disk policy is not checked.
	nfcPostImport := hostPostImport
	nfcPostImport.name = "nfc sessions - post-import starts with a refused policy"
	nfcPostImport.repoGetByInstanceUUID.DiskLibrary = api.DISKLIBRARY_VMWARE
	nfcPostImport.wantWorkerCommand.DiskLibrary = api.DISKLIBRARY_VMWARE
	nfcPostImport.sourceSvcGetByIDSource.Properties = []byte(`{"disk_library": "openvddk", "nfc_sessions": 4, "host_session_limit": 4}`)
	nfcPostImport.wantWorkerCommand.Source.Properties = nfcPostImport.sourceSvcGetByIDSource.Properties

	// A running copy without a stored session count is from before the host limit: one session per parallel disk,
	// whatever nfc_sessions the source has now. 2 + 8 = 10.
	nfcLegacy := nfcRow("a running copy without a stored count counts one session per disk", api.DISKLIBRARY_OPENVDDK, `{"disk_library": "openvddk", "nfc_sessions": 4, "host_session_limit": 10}`, 2, 8)
	nfcLegacy.hostImports, nfcLegacy.hostImportInstances = chargedImport("one", "", 0)
	nfcLegacy.hostImports[0].SourceHost = "host-1"
	nfcLegacy.hostImports[0].DiskLibrary = api.DISKLIBRARY_VMWARE
	nfcLegacy.hostImportInstances[0].Properties.Disks = make([]api.InstancePropertiesDisk, 3)
	nfcLegacyFull := hostWait(nfcLegacy, "nfc sessions - a running copy without a stored count fills a limit of 9", `Waiting for other disk copies on ESXi host "host-1" to finish (host_session_limit 9)`)
	nfcLegacyFull.sourceSvcGetByIDSource.Properties = []byte(`{"disk_library": "openvddk", "nfc_sessions": 4, "host_session_limit": 9}`)
	nfcLegacyFull.wantWorkerCommand.Source.Properties = nfcLegacyFull.sourceSvcGetByIDSource.Properties

	// More sources for the stored charge: the highest nfc_sessions, three disks with eight sessions, and one disk with
	// the vmware library.
	nfcSixteenOneDisk := nfcRow("nfc_sessions 16 with one disk fills the default limit", api.DISKLIBRARY_OPENVDDK, `{"disk_library": "openvddk", "nfc_sessions": 16}`, 1, 16)
	nfcEightThreeDisks := nfcRow("nfc_sessions 8 with three disks counts the parallel disks", api.DISKLIBRARY_OPENVDDK, `{"disk_library": "openvddk", "nfc_sessions": 8, "host_session_limit": 16}`, 3, 16)
	nfcVMwareOneDisk := nfcRow("the vmware library with one disk", api.DISKLIBRARY_VMWARE, `{"disk_library": "vmware", "host_session_limit": 4}`, 1, 1)
	tests = append(tests, nfcSixteenOneDisk, nfcEightThreeDisks, nfcVMwareOneDisk)

	tests = append(tests, nfcDefault, nfcOne, nfcFour, nfcFourOneDisk, nfcFourThreeDisks, nfcVMware, nfcSourceVMware, nfcNoLimit, nfcFits, nfcFull,
		nfcOversize, nfcOversizeOneDisk, nfcOversizeTwoDisks, nfcPolicy, nfcPolicyNoLimit, nfcTransports, nfcRange, nfcPostImport, nfcLegacy, nfcLegacyFull)

	tests = append(tests, hostLimit, hostUnknown, hostStale, hostFull, hostFullWindow, hostOther, hostOtherSource, hostUncharged, hostUnchargedKnown, hostUnchargedSame,
		hostOversize, hostNoLimit, hostDefault, hostDefaultFull, hostBackground, hostBackgroundFull, hostPostImport)

	// Use the same admission fixtures for bounded top-ups and ordinary imports.
	blocked := noWindows
	blocked.batchSvcGetByName.Constraints = []api.BatchConstraint{{IncludeExpression: "true", MaxConcurrentInstances: 1}}
	blocked.repoGetAll = migration.QueueEntries{noWindows.repoGetByInstanceUUID, {InstanceUUID: uuidB, MigrationStatus: api.MIGRATIONSTATUS_FINAL_IMPORT}}
	blocked.instanceSvcGetQueued = migration.Instances{noWindows.instanceSvcGetByIDInstance, {UUID: uuidB}}
	blocked.checkUpdate = false
	blocked.wantWorkerCommand.Command = api.WORKERCOMMAND_IDLE

	unsupported := noWindows
	unsupported.instanceSvcGetByIDInstance.Properties.BackgroundImport = false
	noBackground := unsupported
	noBackground.repoGetByInstanceUUID.ImportStage = migration.IMPORTSTAGE_BACKGROUND
	noBackground.wantImportStage = migration.IMPORTSTAGE_BACKGROUND

	targetFull := sourceFull
	targetFull.sourceImportLimit = 0
	targetFull.targetImportLimit = 1
	busy := noWindows
	busy.batchSvcGetByName.Defaults.SyncLimit = 1
	busy.batchSyncLimit = 1
	wait := hostWait(busy, "batch full", string(api.MIGRATIONSTATUS_WAITING_IMPORT))
	custom := noWindows
	custom.batchSvcGetByName.Config.PrecutoverTopupMaxPasses = 1
	custom.batchSvcGetByName.Config.PrecutoverTopupConvergedBytes = 10
	openCap := noWindows
	openCap.batchSvcGetByName.Config.PrecutoverTopupMaxPasses = 3
	future := noWindows
	future.batchSvcGetWindows = migration.Windows{{Name: "w0", Start: time.Now().Add(2 * time.Hour)}}

	// The final-import guard: a warm entry (one background pass) with two disks and the cursors of generation g1.
	twoDisks := []api.InstancePropertiesDisk{{Name: "root", Supported: true, BackgroundImportVerified: true}, {Name: "data", Supported: true, BackgroundImportVerified: true}}
	cursorOf := func(complete map[string]string) *api.Cursor {
		disks := map[string]api.CursorDisk{}
		for name, id := range complete {
			if id != "garbage" {
				disks[name] = api.CursorDisk{State: api.CursorComplete, ChangeID: id}
			}
		}

		return &api.Cursor{Generation: "g1", Disks: disks}
	}

	guard := func(name string, complete map[string]string) testCase {
		tc := noWindows
		tc.name = "guard - " + name
		tc.repoGetByInstanceUUID.BackgroundPasses = 1
		tc.instanceSvcGetByIDInstance.Properties.Disks = twoDisks
		tc.cursors = guardCursors{generation: "g1", complete: complete}
		tc.wantWorkerCommand.ForbidFullCopy = true
		tc.wantWorkerCommand.Cursor = cursorOf(complete)
		return tc
	}

	divert := func(tc testCase, message string) testCase {
		tc.wantWorkerCommand.Command = api.WORKERCOMMAND_IMPORT_DISKS
		tc.wantWorkerCommand.ForbidFullCopy = false
		tc.wantMigrationStatus = api.MIGRATIONSTATUS_BACKGROUND_IMPORT
		tc.wantMigrationStatusMessage = message
		tc.wantImportStage = migration.IMPORTSTAGE_BACKGROUND
		tc.wantDiverted = true
		return tc
	}

	stop := func(tc testCase, message string) testCase {
		tc.wantWorkerCommand.Command = api.WORKERCOMMAND_IDLE
		tc.wantWorkerCommand.ForbidFullCopy = false
		tc.wantWorkerCommand.Cursor = nil
		tc.wantMigrationStatus = api.MIGRATIONSTATUS_ERROR
		tc.wantMigrationStatusMessage = message
		return tc
	}

	rootOnly := map[string]string{"root": "uuid/1"}
	complete := guard("complete cursors finalize", map[string]string{"root": "uuid/1", "data": "uuid/1"})
	missingData := divert(guard("missing disk diverts", rootOnly), "Final import deferred: disk \"data\" has no valid change-tracking cursor; copying it in the background first (1/1)")
	missingRoot := divert(guard("missing first disk diverts", map[string]string{"data": "uuid/1"}), "Final import deferred: disk \"root\" has no valid change-tracking cursor; copying it in the background first (1/1)")
	garbage := divert(guard("unparseable change ID diverts", map[string]string{"root": "uuid/1", "data": "garbage"}), "Final import deferred: disk \"data\" has no valid change-tracking cursor; copying it in the background first (1/1)")
	overrides := divert(guard("admission overrides keep the guard", rootOnly), "Final import deferred: disk \"data\" has no valid change-tracking cursor; copying it in the background first (1/1)")
	overrides.batchSvcGetByName.Config.RestrictionOverrides.AllowNoBackgroundImport = true
	overrides.instanceSvcGetByIDInstance.Overrides.IgnoreRestrictions = true
	batchOverride := overrides
	batchOverride.name = "guard - the batch admission override keeps the guard"
	batchOverride.instanceSvcGetByIDInstance.Overrides.IgnoreRestrictions = false
	instanceOverride := overrides
	instanceOverride.name = "guard - the instance admission override keeps the guard"
	instanceOverride.batchSvcGetByName.Config.RestrictionOverrides.AllowNoBackgroundImport = false
	again := stop(guard("second time stops", rootOnly), "Final import stopped before a full copy of disk \"data\": it has no valid change-tracking cursor and the guard already ran one background pass for it. The source VM keeps running. Check change tracking (CBT) on the source VM, then cancel and retry the migration, or allow a full copy at finalize in the batch configuration, which can keep the source VM off for hours.")
	again.repoGetByInstanceUUID.FinalGuardDiverted = true
	again.wantDiverted = true
	unsupportedNow := stop(guard("lost background support stops", rootOnly), "Final import stopped before a full copy of disk \"data\": it has no valid change-tracking cursor and background copying is not possible for it. The source VM keeps running. Check change tracking (CBT) on the source VM, then cancel and retry the migration, or allow a full copy at finalize in the batch configuration, which can keep the source VM off for hours.")
	unsupportedNow.instanceSvcGetByIDInstance.Properties.BackgroundImport = false
	batchWait := guard("batch full waits and keeps the allowance", rootOnly)
	batchWait.batchSvcGetByName.Defaults.SyncLimit = 1
	batchWait.batchSyncLimit = 1
	batchWait.wantWorkerCommand.Command = api.WORKERCOMMAND_IDLE
	batchWait.wantWorkerCommand.ForbidFullCopy = false
	batchWait.wantWorkerCommand.Cursor = nil
	batchWait.wantMigrationStatus = api.MIGRATIONSTATUS_IDLE
	batchWait.wantMigrationStatusMessage = string(api.MIGRATIONSTATUS_WAITING_IMPORT)
	override := guard("override allows a full copy", rootOnly)
	override.batchSvcGetByName.Config.AllowFullCopyAtFinalize = true
	override.wantWorkerCommand.ForbidFullCopy = false
	cold := guard("no background pass finalizes", rootOnly)
	cold.repoGetByInstanceUUID.BackgroundPasses = 0
	cold.wantWorkerCommand.ForbidFullCopy = false
	legacy := guard("legacy generation finalizes", nil)
	legacy.cursors = guardCursors{}
	legacy.wantWorkerCommand.Cursor = nil
	resend := guard("re-send keeps the flag and never diverts", rootOnly)
	resend.repoGetByInstanceUUID.MigrationStatus = api.MIGRATIONSTATUS_FINAL_IMPORT
	resend.checkUpdate = false
	hostGuard := hostFull
	hostGuard.name = "guard - host wait keeps the allowance"
	hostGuard.repoGetByInstanceUUID.BackgroundPasses = 1
	hostGuard.cursors = guardCursors{generation: "g1", complete: map[string]string{"a": "uuid/1"}}
	hostGuard.checkTopup = true
	// A diversion and a stop keep the stored window: only a final import takes the selected one.
	windowed := func(tc testCase, name string) testCase {
		tc.name = "guard - " + name
		tc.batchSvcGetWindows = zeroTime.batchSvcGetWindows
		return tc
	}

	divertWindow := windowed(missingData, "diversion keeps the stored window")
	stopWindow := windowed(again, "stop keeps the stored window")
	tests = append(tests, complete, missingData, missingRoot, garbage, overrides, batchOverride, instanceOverride, again, unsupportedNow, batchWait, override, cold, legacy, resend, hostGuard, divertWindow, stopWindow)

	unknown := sql.NullInt64{}
	known := func(n int64) sql.NullInt64 { return sql.NullInt64{Int64: n, Valid: true} }
	for _, row := range []struct {
		name    string
		base    testCase
		policy  api.PrecutoverTopupType
		passes  int
		changed sql.NullInt64
		due     bool
		copyNow bool
		outcome string
	}{
		{"legacy", noWindows, "", 1, unknown, false, false, ""},
		{"off", noWindows, api.PRECUTOVERTOPUP_OFF, 1, unknown, false, false, ""},
		{"no recorded copy", noWindows, api.PRECUTOVERTOPUP_BOUNDED, 0, unknown, false, false, ""},
		{"unsupported", unsupported, api.PRECUTOVERTOPUP_BOUNDED, 1, unknown, false, false, ""},
		{"direct final", noBackground, api.PRECUTOVERTOPUP_BOUNDED, 0, unknown, false, false, ""},
		{"complete", postImport, api.PRECUTOVERTOPUP_BOUNDED, 1, unknown, false, false, ""},
		{"named window", zeroTime, api.PRECUTOVERTOPUP_BOUNDED, 1, unknown, false, false, ""},
		{"full window resync", fullWindow, api.PRECUTOVERTOPUP_BOUNDED, 3, unknown, true, true, ""},
		{"future window beyond cap", future, api.PRECUTOVERTOPUP_BOUNDED, 5, unknown, true, true, ""},
		{"first copy", noWindows, api.PRECUTOVERTOPUP_BOUNDED, 1, known(0), false, true, ""},
		{"zero on extra pass", noWindows, api.PRECUTOVERTOPUP_BOUNDED, 2, known(0), false, false, "converged"},
		{"unknown below cap", noWindows, api.PRECUTOVERTOPUP_BOUNDED, 2, unknown, false, true, ""},
		{"at threshold", noWindows, api.PRECUTOVERTOPUP_BOUNDED, 2, known(2147483648), false, true, ""},
		{"below threshold", noWindows, api.PRECUTOVERTOPUP_BOUNDED, 2, known(2147483647), false, false, "converged"},
		{"unknown at cap", noWindows, api.PRECUTOVERTOPUP_BOUNDED, 3, unknown, false, false, "convergence unknown"},
		{"at cap", noWindows, api.PRECUTOVERTOPUP_BOUNDED, 3, known(2147483648), false, false, "convergence not confirmed"},
		{"custom cap", custom, api.PRECUTOVERTOPUP_BOUNDED, 2, known(10), false, false, "convergence not confirmed"},
		{"custom cap still open", openCap, api.PRECUTOVERTOPUP_BOUNDED, 3, unknown, false, true, ""},
		{"custom threshold", custom, api.PRECUTOVERTOPUP_BOUNDED, 2, known(9), false, false, "converged"},
		{"blocked early", blocked, api.PRECUTOVERTOPUP_BOUNDED, 1, unknown, false, false, ""},
		{"blocked due", blocked, api.PRECUTOVERTOPUP_BOUNDED, 1, unknown, true, true, ""},
		{"blocked at threshold", blocked, api.PRECUTOVERTOPUP_BOUNDED, 2, known(2147483648), true, true, ""},
		{"blocked at cap", blocked, api.PRECUTOVERTOPUP_BOUNDED, 3, unknown, true, false, ""},
		{"blocked converged", blocked, api.PRECUTOVERTOPUP_BOUNDED, 2, known(0), true, false, ""},
		{"blocked off", blocked, api.PRECUTOVERTOPUP_OFF, 3, unknown, true, true, ""},
		{"source full", sourceFull, api.PRECUTOVERTOPUP_BOUNDED, 1, unknown, false, false, ""},
		{"target full", targetFull, api.PRECUTOVERTOPUP_BOUNDED, 1, unknown, false, false, ""},
		{"batch full", wait, api.PRECUTOVERTOPUP_BOUNDED, 1, unknown, false, false, ""},
		{"batch full at cap", busy, api.PRECUTOVERTOPUP_BOUNDED, 3, unknown, false, false, "convergence unknown"},
		{"host full", hostFull, api.PRECUTOVERTOPUP_BOUNDED, 2, known(2147483648), false, false, ""},
		{"host full at cap", hostFull, api.PRECUTOVERTOPUP_BOUNDED, 3, unknown, false, false, ""},
		{"host charged", hostLimit, api.PRECUTOVERTOPUP_BOUNDED, 1, unknown, false, true, ""},
	} {
		tc := row.base
		tc.name = "top-up " + row.name
		tc.checkTopup = true
		tc.wantOutcome = row.outcome
		tc.batchSvcGetByName.Config.PrecutoverTopup = row.policy
		tc.batchSvcGetByName.Config.BackgroundSyncInterval = api.AsDuration(time.Hour)
		tc.repoGetByInstanceUUID.BackgroundPasses = row.passes
		tc.repoGetByInstanceUUID.LastPassChangedBytes = row.changed
		tc.repoGetByInstanceUUID.LastBackgroundSync = time.Now()
		if row.due {
			tc.repoGetByInstanceUUID.LastBackgroundSync = time.Now().Add(-2 * time.Hour)
		}

		if row.copyNow {
			tc.checkUpdate = true
			tc.wantWorkerCommand.Command = api.WORKERCOMMAND_IMPORT_DISKS
			tc.wantMigrationStatus = api.MIGRATIONSTATUS_BACKGROUND_IMPORT
			tc.wantMigrationStatusMessage = string(api.MIGRATIONSTATUS_BACKGROUND_IMPORT)
			tc.wantImportStage = migration.IMPORTSTAGE_BACKGROUND
		}

		// A final import of an entry with a background pass carries the full-copy guard.
		tc.wantWorkerCommand.ForbidFullCopy = tc.wantWorkerCommand.Command == api.WORKERCOMMAND_FINALIZE_IMPORT && row.passes >= 1
		tc.repoll = tc.wantWorkerCommand.Command == api.WORKERCOMMAND_FINALIZE_IMPORT || row.copyNow
		tests = append(tests, tc)
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			migration.SetLightVMMaxDiskBytes(t, tc.lightThreshold)
			before := tc.repoGetByInstanceUUID
			var logs bytes.Buffer
			if tc.checkTopup || tc.checkFit {
				previous := slog.Default()
				slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
				t.Cleanup(func() { slog.SetDefault(previous) })
			}

			var updated *migration.QueueEntry
			active, activeInstances := runningImports(tc.sourceImportLimit, tc.targetImportLimit, tc.batchSyncLimit, tc.sameBatchFinals, tc.otherImports)
			active = append(active, tc.hostImports...)
			activeInstances = append(activeInstances, tc.hostImportInstances...)

			// A disk copy needs a recent ESXi host on its entry. The rows of the host limit set their own.
			if tc.repoGetByInstanceUUID.SourceHost == "" && !tc.noSourceHost {
				tc.repoGetByInstanceUUID.SourceHost = "host-1"
				tc.repoGetByInstanceUUID.SourceHostReadAt = time.Now().UTC()
			}

			// Every queue entry has a disk library (the column defaults to vmware). A row that expects an error expects no
			// command at all, so only a row that expects a command gets the library in its expected command.
			if tc.repoGetByInstanceUUID.DiskLibrary == "" {
				tc.repoGetByInstanceUUID.DiskLibrary = api.DISKLIBRARY_VMWARE
				if tc.wantWorkerCommand.Command != api.WORKERCOMMAND_UNKNOWN && tc.wantWorkerCommand.DiskLibrary == "" {
					tc.wantWorkerCommand.DiskLibrary = api.DISKLIBRARY_VMWARE
				}
			}

			// Every batch of the table runs, unless the row sets another status.
			if tc.batchSvcGetByName.Status == "" && !tc.noBatchStatus {
				tc.batchSvcGetByName.Status = api.BATCHSTATUS_RUNNING
			}

			stored := tc.repoGetByInstanceUUID

			repo := &mock.QueueRepoMock{
				GetAllByStateFunc: func(ctx context.Context, statuses ...api.MigrationStatusType) (migration.QueueEntries, error) {
					require.ElementsMatch(t, []api.MigrationStatusType{api.MIGRATIONSTATUS_BACKGROUND_IMPORT, api.MIGRATIONSTATUS_FINAL_IMPORT}, statuses)
					return active, nil
				},

				GetByInstanceUUIDFunc: func(ctx context.Context, id uuid.UUID) (*migration.QueueEntry, error) {
					return &tc.repoGetByInstanceUUID, tc.repoGetByInstanceUUIDErr
				},

				UpdateFunc: func(ctx context.Context, entry migration.QueueEntry) error {
					updated = &entry
					return tc.repoUpdateErr
				},

				GetAllByBatchAndStateFunc: func(ctx context.Context, batch string, statuses ...api.MigrationStatusType) (migration.QueueEntries, error) {
					return tc.repoGetAll, tc.repoGetAllErr
				},

				GetAllFunc: func(ctx context.Context) (migration.QueueEntries, error) {
					return tc.repoGetAll, nil
				},
			}
			// Setup
			instanceSvc := &InstanceServiceMock{
				GetByUUIDFunc: func(ctx context.Context, id uuid.UUID) (*migration.Instance, error) {
					return &tc.instanceSvcGetByIDInstance, tc.instanceSvcGetByIDErr
				},
				GetAllQueuedFunc: func(ctx context.Context, queue migration.QueueEntries) (migration.Instances, error) {
					if len(active) > 0 && len(queue) > 0 && queue[0].InstanceUUID == active[0].InstanceUUID {
						require.ElementsMatch(t, active, queue)
						return activeInstances, nil
					}

					return tc.instanceSvcGetQueued, tc.instanceSvcGetQueuedErr
				},
			}

			sourceSvc := &SourceServiceMock{
				GetByNameFunc: func(ctx context.Context, name string) (*migration.Source, error) {
					return &tc.sourceSvcGetByIDSource, tc.sourceSvcGetByIDErr
				},
			}

			batchSvc := &BatchServiceMock{
				GetByNameFunc: func(ctx context.Context, name string) (*migration.Batch, error) {
					return &tc.batchSvcGetByName, tc.batchSvcGetByNameErr
				},
			}

			targetSvc := &TargetServiceMock{
				GetByNameFunc: func(ctx context.Context, name string) (*migration.Target, error) {
					return &tc.targetSvcGetByIDTarget, tc.targetSvcGetByIDErr
				},
			}

			windowSvc := &WindowServiceMock{
				GetAllByBatchFunc: func(ctx context.Context, batchName string) (migration.Windows, error) {
					return tc.batchSvcGetWindows, tc.batchSvcGetWindowsErr
				},
			}

			cursors := tc.cursors
			if cursors == nil {
				cursors = cursorStub{}
			}

			queueSvc := migration.NewQueueService(repo, cursors, batchSvc, instanceSvc, sourceSvc, targetSvc, windowSvc)

			ctx := context.Background()
			if tc.attempt != uuid.Nil {
				ctx = migration.WithWorkerAttempt(ctx, tc.attempt)
			}

			// Model an IsRunning failure after the final import has been committed.
			poll := func(isRunningErr error) (migration.WorkerCommand, error) {
				op, err := queueSvc.BeginWorkerPoll(ctx, tc.uuidArg)
				if err != nil {
					require.Nil(t, op)
					return migration.WorkerCommand{}, err
				}

				defer op.Abort()
				if op.PowerCheckPending() && isRunningErr != nil {
					return migration.WorkerCommand{}, isRunningErr
				}

				if op.Command().Command == api.WORKERCOMMAND_POST_IMPORT {
					return op.Command(), op.Complete(ctx)
				}

				return op.Command(), nil
			}

			last := tc.repoGetByInstanceUUID.LastWorkerStatus
			workerCommand, err := poll(tc.isRunningErr)
			if tc.repoll {
				if tc.isRunningErr != nil {
					require.ErrorIs(t, err, tc.isRunningErr)
				} else {
					require.NoError(t, err)
					requireWorkerCommand(t, tc.wantWorkerCommand, workerCommand, tc.instanceSvcGetByIDInstance, tc.repoGetByInstanceUUID.DiskLibrary)
				}

				require.NotNil(t, updated)
				require.Equal(t, tc.wantMigrationStatus, updated.MigrationStatus)
				require.Equal(t, last, updated.LastWorkerStatus)
				tc.repoGetByInstanceUUID = *updated
				windows := len(windowSvc.GetAllByBatchCalls())
				targetLookups := len(targetSvc.GetByNameCalls())
				importCounts := len(repo.GetAllByStateCalls())

				workerCommand, err = poll(nil)
				require.Len(t, repo.UpdateCalls(), 1)
				require.Len(t, targetSvc.GetByNameCalls(), targetLookups)
				require.Len(t, windowSvc.GetAllByBatchCalls(), windows)
				require.Len(t, repo.GetAllByStateCalls(), importCounts)
			}

			// Assert
			tc.assertErr(t, err)
			requireWorkerCommand(t, tc.wantWorkerCommand, workerCommand, tc.instanceSvcGetByIDInstance, tc.repoGetByInstanceUUID.DiskLibrary)
			if tc.checkUpdate {
				require.NotNil(t, updated)
				require.Equal(t, tc.wantMigrationStatus, updated.MigrationStatus)
				require.Equal(t, tc.wantMigrationStatusMessage, updated.MigrationStatusMessage)
				require.Equal(t, tc.wantImportStage, updated.ImportStage)
				require.Equal(t, tc.wantWindowName, updated.MigrationWindowName)
			}

			// The guard allowance is used only by an admitted diversion.
			if updated != nil {
				require.Equal(t, tc.wantDiverted, updated.FinalGuardDiverted)
			}

			if tc.checkTopup {
				if !tc.checkUpdate {
					require.Empty(t, repo.UpdateCalls())
				} else {
					require.Equal(t, before.BackgroundPasses, updated.BackgroundPasses)
					require.Equal(t, before.LastPassChangedBytes, updated.LastPassChangedBytes)
				}

				reports := bytes.Count(logs.Bytes(), []byte(`"msg":"Pre-cutover top-up"`))
				if tc.wantOutcome == "" {
					require.Zero(t, reports)
				} else {
					require.Equal(t, 1, reports)
					require.Contains(t, logs.String(), `"outcome":"`+tc.wantOutcome+`"`)
				}
			}

			if tc.checkFit {
				var fitLogs []string
				for line := range bytes.Lines(logs.Bytes()) {
					if bytes.Contains(line, []byte(`"msg":"Admitted disk copy with reduced NFC settings (the stored source settings are unchanged)"`)) {
						fitLogs = append(fitLogs, string(line))
					}
				}

				if tc.wantFitNote == "" {
					require.Empty(t, fitLogs)
				} else {
					require.Len(t, fitLogs, 1)
					require.Contains(t, fitLogs[0], `"level":"WARN"`)
					require.Contains(t, fitLogs[0], `"adjustment":"`+tc.wantFitNote+`"`)
				}
			}

			// The charge is stored in the write that starts the copy, and in no other write.
			if tc.checkCharge {
				require.NotNil(t, updated)
				require.Len(t, repo.UpdateCalls(), 1)
				require.Equal(t, tc.wantChargedHost, updated.ChargedHost)
				require.Equal(t, tc.wantChargedSessions, updated.ChargedSessions)

				// A stored charge is the cost of the copy with the profile of the queued library.
				if tc.wantChargedSessions != 0 {
					var props api.VMwareProperties
					require.NoError(t, json.Unmarshal(tc.sourceSvcGetByIDSource.Properties, &props))

					profile, err := migration.SelectVMCopyProfile(props, tc.repoGetByInstanceUUID.DiskLibrary, tc.instanceSvcGetByIDInstance)
					require.NoError(t, err)
					require.Equal(t, migration.CopyCostOf(tc.instanceSvcGetByIDInstance, profile, tc.repoGetByInstanceUUID.DiskLibrary).Sessions, updated.ChargedSessions)
				}
			}

			// A held or resumed entry changes only its message.
			if tc.messageOnly {
				require.Len(t, repo.UpdateCalls(), 1)
				want := stored
				want.MigrationStatusMessage = tc.wantMigrationStatusMessage
				require.Equal(t, want, *updated)
			}

			if tc.noWrite {
				require.Empty(t, repo.UpdateCalls())
			}

			// A held entry reads no import count, no target and no window.
			if tc.noReads {
				require.Empty(t, repo.GetAllByStateCalls())
				require.Empty(t, targetSvc.GetByNameCalls())
				require.Empty(t, windowSvc.GetAllByBatchCalls())
			}

			// A post-import dispatch reads no import counts.
			if tc.repoGetByInstanceUUID.ImportStage == migration.IMPORTSTAGE_COMPLETE {
				require.Empty(t, repo.GetAllByStateCalls())
			}
		})
	}
}

// runningImports returns the stored queue entries of running copies: sources final imports of source "one", targets
// background copies to target "one", batches background copies of batch "one", batchFinals final imports of batch "one", and
// others copies of other sources, targets and batches.
func runningImports(sources int, targets int, batches int, batchFinals int, others int) (migration.QueueEntries, migration.Instances) {
	entries := migration.QueueEntries{}
	instances := migration.Instances{}
	add := func(n int, status api.MigrationStatusType, source string, target string, batch string) {
		for i := 0; i < n; i++ {
			id := uuid.New()
			entries = append(entries, migration.QueueEntry{InstanceUUID: id, BatchName: batch, MigrationStatus: status, Placement: api.Placement{TargetName: target}})
			instances = append(instances, migration.Instance{UUID: id, Source: source})
		}
	}

	add(sources, api.MIGRATIONSTATUS_FINAL_IMPORT, "one", "other", "other")
	add(targets, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, "other", "one", "other")
	add(batches, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, "other", "other", "one")
	add(batchFinals, api.MIGRATIONSTATUS_FINAL_IMPORT, "other", "other", "one")
	add(others, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, "other", "other", "other")
	return entries, instances
}

// chargedImport returns the stored queue entry and the instance of one running final import of the given source, with
// the host charge that its dispatch stored.
func chargedImport(source string, host string, sessions int) (migration.QueueEntries, migration.Instances) {
	id := uuid.New()
	entry := migration.QueueEntry{InstanceUUID: id, BatchName: "other", MigrationStatus: api.MIGRATIONSTATUS_FINAL_IMPORT, Placement: api.Placement{TargetName: "other"}, ChargedHost: host, ChargedSessions: sessions}
	return migration.QueueEntries{entry}, migration.Instances{{UUID: id, Source: source}}
}

func TestQueueService_UpdateSourceHosts(t *testing.T) {
	readAt := time.Now().UTC()
	stored := migration.QueueEntry{InstanceUUID: uuidA, BatchName: "one", MigrationStatus: api.MIGRATIONSTATUS_BACKGROUND_IMPORT, MigrationStatusMessage: "copying", ImportStage: migration.IMPORTSTAGE_BACKGROUND, ChargedHost: "host-1", ChargedSessions: 2}

	var updates migration.QueueEntries
	repo := &mock.QueueRepoMock{
		GetByInstanceUUIDFunc: func(ctx context.Context, id uuid.UUID) (*migration.QueueEntry, error) {
			if id != uuidA {
				return nil, migration.ErrNotFound
			}

			entry := stored
			return &entry, nil
		},
		UpdateFunc: func(ctx context.Context, entry migration.QueueEntry) error {
			updates = append(updates, entry)
			return nil
		},
	}

	queueSvc := migration.NewQueueService(repo, cursorStub{}, nil, nil, nil, nil, nil)

	// The host and its read time are stored. The rest of the entry stays, and an entry that is gone is skipped.
	err := queueSvc.UpdateSourceHosts(context.Background(), map[uuid.UUID]string{uuidA: "host-2", uuidB: "host-3"}, readAt)
	require.NoError(t, err)

	want := stored
	want.SourceHost = "host-2"
	want.SourceHostReadAt = readAt
	require.Equal(t, migration.QueueEntries{want}, updates)

	// Another read error stops the update.
	repo.GetByInstanceUUIDFunc = func(ctx context.Context, id uuid.UUID) (*migration.QueueEntry, error) {
		return nil, boom.Error
	}

	err = queueSvc.UpdateSourceHosts(context.Background(), map[uuid.UUID]string{uuidA: "host-2"}, readAt)
	boom.ErrorIs(t, err)
	require.Len(t, updates, 1)
}

func progressRepo(stored *migration.QueueEntry) *mock.QueueRepoMock {
	return &mock.QueueRepoMock{
		GetByInstanceUUIDFunc: func(context.Context, uuid.UUID) (*migration.QueueEntry, error) {
			entry := *stored
			return &entry, nil
		},
		UpdateFunc: func(_ context.Context, entry migration.QueueEntry) error {
			*stored = entry
			return nil
		},
	}
}

func TestQueueService_BackgroundProgress(t *testing.T) {
	ctx := t.Context()
	var stored migration.QueueEntry
	svc := migration.NewQueueService(progressRepo(&stored), cursorStub{}, nil, nil, nil, nil, nil)
	negative, zero, positive := int64(-1), int64(0), int64(42)
	for _, tc := range []struct {
		name  string
		value *int64
		want  *int64
	}{
		{"absent", nil, nil},
		{"negative", &negative, nil},
		{"zero", &zero, &zero},
		{"positive", &positive, &positive},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stored = migration.QueueEntry{InstanceUUID: uuidA, MigrationStatus: api.MIGRATIONSTATUS_BACKGROUND_IMPORT}
			success := api.WorkerResponse{Status: api.WORKERRESPONSE_SUCCESS, Command: api.WORKERCOMMAND_IMPORT_DISKS, ChangedBytes: &positive}
			_, err := svc.ProcessWorkerUpdate(ctx, uuidA, success)
			require.NoError(t, err)
			require.Equal(t, 1, stored.BackgroundPasses)
			require.Equal(t, sql.NullInt64{Int64: 42, Valid: true}, stored.LastPassChangedBytes)

			stored.MigrationStatus = api.MIGRATIONSTATUS_BACKGROUND_IMPORT
			stored.ImportStage = migration.IMPORTSTAGE_BACKGROUND
			success.ChangedBytes = tc.value
			_, err = svc.ProcessWorkerUpdate(ctx, uuidA, success)
			require.NoError(t, err)
			require.Equal(t, 2, stored.BackgroundPasses)
			require.Equal(t, tc.want != nil, stored.LastPassChangedBytes.Valid)
			view := stored.ToAPI("vm", time.Time{}, migration.Window{})
			require.Equal(t, 2, view.BackgroundPasses)
			require.Equal(t, tc.want, view.LastPassChangedBytes)

			_, err = svc.ProcessWorkerUpdate(ctx, uuidA, success)
			require.Error(t, err)
			require.Equal(t, 2, stored.BackgroundPasses)

			last := stored.LastPassChangedBytes
			stored.MigrationStatus = api.MIGRATIONSTATUS_FINAL_IMPORT
			success.Command = api.WORKERCOMMAND_FINALIZE_IMPORT
			success.ChangedBytes = &zero
			_, err = svc.ProcessWorkerUpdate(ctx, uuidA, success)
			require.NoError(t, err)
			require.Equal(t, 2, stored.BackgroundPasses)
			require.Equal(t, last, stored.LastPassChangedBytes)
		})
	}

	stored.BackgroundPasses = 2
	stored.LastPassChangedBytes = sql.NullInt64{Int64: 42, Valid: true}
	changed := int64(7)
	for _, status := range []api.WorkerResponseType{api.WORKERRESPONSE_RUNNING, api.WORKERRESPONSE_FAILED} {
		stored.MigrationStatus = api.MIGRATIONSTATUS_BACKGROUND_IMPORT
		stored.ImportStage = migration.IMPORTSTAGE_BACKGROUND
		_, err := svc.ProcessWorkerUpdate(ctx, uuidA, api.WorkerResponse{Status: status, Command: api.WORKERCOMMAND_IMPORT_DISKS, ChangedBytes: &changed})
		require.NoError(t, err)
		require.Equal(t, 2, stored.BackgroundPasses)
		require.Equal(t, sql.NullInt64{Int64: 42, Valid: true}, stored.LastPassChangedBytes)
	}
}

func TestQueueService_ResetBackgroundProgress(t *testing.T) {
	ctx := t.Context()
	last := sql.NullInt64{Int64: 42, Valid: true}
	stored := migration.QueueEntry{InstanceUUID: uuidA, BatchName: "one", MigrationStatus: api.MIGRATIONSTATUS_FINAL_IMPORT, BackgroundPasses: 3, LastPassChangedBytes: last, FinalGuardDiverted: true}
	batches := &BatchServiceMock{
		GetByNameFunc: func(context.Context, string) (*migration.Batch, error) {
			return &migration.Batch{Name: "one"}, nil
		},
		DeterminePlacementFunc: func(context.Context, migration.Instance, migration.Networks, migration.Batch, migration.Windows) (*api.Placement, error) {
			return &api.Placement{TargetName: "one"}, nil
		},
	}

	instances := &InstanceServiceMock{
		GetByUUIDFunc: func(context.Context, uuid.UUID) (*migration.Instance, error) {
			return &migration.Instance{UUID: uuidA}, nil
		},
	}

	windows := &WindowServiceMock{
		GetAllByBatchFunc: func(context.Context, string) (migration.Windows, error) {
			return nil, nil
		},
	}

	networks := &NetworkServiceMock{
		GetAllBySourceFunc: func(context.Context, string) (migration.Networks, error) {
			return nil, nil
		},
	}

	svc := migration.NewQueueService(progressRepo(&stored), cursorStub{}, batches, instances, nil, nil, windows)
	_, err := svc.UpdateStatusByUUID(ctx, uuidA, api.MIGRATIONSTATUS_IDLE, "Window ended", migration.IMPORTSTAGE_FINAL, nil)
	require.NoError(t, err)
	require.Equal(t, api.MIGRATIONSTATUS_IDLE, stored.MigrationStatus)
	require.Equal(t, migration.IMPORTSTAGE_FINAL, stored.ImportStage)
	require.Equal(t, 3, stored.BackgroundPasses)
	require.Equal(t, last, stored.LastPassChangedBytes)
	require.True(t, stored.FinalGuardDiverted)

	t.Run("dispatch preserves progress", func(t *testing.T) {
		entry := stored
		svc := migration.NewQueueService(progressRepo(&entry), cursorStub{}, nil, nil, nil, nil, nil)
		_, err := svc.UpdateStatusByUUID(ctx, uuidA, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, string(api.MIGRATIONSTATUS_BACKGROUND_IMPORT), migration.IMPORTSTAGE_BACKGROUND, nil)
		require.NoError(t, err)
		require.Equal(t, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, entry.MigrationStatus)
		require.Equal(t, 3, entry.BackgroundPasses)
		require.Equal(t, last, entry.LastPassChangedBytes)
		require.True(t, entry.FinalGuardDiverted)
	})

	t.Run("idle final to idle background resets progress", func(t *testing.T) {
		entry := stored
		svc := migration.NewQueueService(progressRepo(&entry), cursorStub{}, nil, nil, nil, nil, nil)
		_, err := svc.UpdateStatusByUUID(ctx, uuidA, api.MIGRATIONSTATUS_IDLE, "Waiting for worker to connect", migration.IMPORTSTAGE_BACKGROUND, nil)
		require.NoError(t, err)
		require.Zero(t, entry.BackgroundPasses)
		require.False(t, entry.LastPassChangedBytes.Valid)
		require.False(t, entry.FinalGuardDiverted)
	})

	stored.MigrationStatus = api.MIGRATIONSTATUS_CREATING
	_, err = svc.UpdateStatusByUUID(ctx, uuidA, api.MIGRATIONSTATUS_IDLE, "Waiting for worker to connect", migration.IMPORTSTAGE_BACKGROUND, nil)
	require.NoError(t, err)
	require.Zero(t, stored.BackgroundPasses)
	require.False(t, stored.LastPassChangedBytes.Valid)

	stored.MigrationStatus = api.MIGRATIONSTATUS_CANCELED
	stored.BackgroundPasses = 3
	stored.LastPassChangedBytes = last
	stored.FinalGuardDiverted = true
	_, err = svc.RetryByUUID(ctx, uuidA, networks)
	require.NoError(t, err)
	require.Zero(t, stored.BackgroundPasses)
	require.False(t, stored.LastPassChangedBytes.Valid)
	require.False(t, stored.FinalGuardDiverted)
}

func TestPrecutoverTopupConfig(t *testing.T) {
	batch := migration.Batch{Name: "one", Defaults: defaultPlacement, Status: api.BATCHSTATUS_DEFINED, IncludeExpression: "true"}
	for _, tc := range []struct {
		policy    api.PrecutoverTopupType
		maxPasses int
		threshold int64
		check     require.ErrorAssertionFunc
	}{
		{"", 0, 0, require.NoError},
		{api.PRECUTOVERTOPUP_OFF, 0, 0, require.NoError},
		{api.PRECUTOVERTOPUP_BOUNDED, 0, 0, require.NoError},
		{api.PRECUTOVERTOPUP_BOUNDED, 1, 1, require.NoError},
		{"always", 1, 1, require.Error},
		{api.PRECUTOVERTOPUP_OFF, -1, 0, require.Error},
		{api.PRECUTOVERTOPUP_BOUNDED, 0, -1, require.Error},
	} {
		batch.Config = api.BatchConfig{
			BackgroundSyncInterval:        api.AsDuration(time.Hour),
			FinalBackgroundSyncLimit:      api.AsDuration(time.Minute),
			PrecutoverTopup:               tc.policy,
			PrecutoverTopupMaxPasses:      tc.maxPasses,
			PrecutoverTopupConvergedBytes: tc.threshold,
		}

		tc.check(t, batch.Validate(), "%+v", batch.Config)
	}
}

func TestQueueService_ProcessWorkerUpdate(t *testing.T) {
	tests := []struct {
		name                  string
		uuidArg               uuid.UUID
		workerResponseTypeArg api.WorkerResponseType
		commandArg            api.WorkerCommandType
		statusStringArg       string

		repoGetByUUIDQueueEntry          *migration.QueueEntry
		repoGetByUUIDErr                 error
		repoUpdateStatusByUUIDQueueEntry *migration.QueueEntry
		repoUpdateStatusByUUIDErr        error

		instanceSvcGetByUUIDInstance migration.Instance
		instanceSvcGetByUUIDErr      error

		batchSvcGetByNameBatch migration.Batch
		batchSvcGetByNameErr   error

		assertErr                  require.ErrorAssertionFunc
		wantMigrationStatus        api.MigrationStatusType
		wantMigrationStatusMessage string
		wantImportStage            migration.ImportStage
	}{
		{
			name:                  "success - migration running",
			uuidArg:               uuidA,
			workerResponseTypeArg: api.WORKERRESPONSE_RUNNING,
			statusStringArg:       "creating",
			repoGetByUUIDQueueEntry: &migration.QueueEntry{
				InstanceUUID:    uuidA,
				MigrationStatus: api.MIGRATIONSTATUS_CREATING,
				BatchName:       "one",
				ImportStage:     migration.IMPORTSTAGE_BACKGROUND,
			},

			assertErr:                  require.NoError,
			wantMigrationStatus:        api.MIGRATIONSTATUS_CREATING,
			wantMigrationStatusMessage: "creating",
			wantImportStage:            migration.IMPORTSTAGE_BACKGROUND,
		},
		{
			name:                  "success - migration success background import",
			uuidArg:               uuidA,
			workerResponseTypeArg: api.WORKERRESPONSE_SUCCESS,
			statusStringArg:       "done",
			repoGetByUUIDQueueEntry: &migration.QueueEntry{
				InstanceUUID: uuidA,

				MigrationStatus: api.MIGRATIONSTATUS_BACKGROUND_IMPORT,
				ImportStage:     migration.IMPORTSTAGE_BACKGROUND,
				BatchName:       "one",
				Placement:       api.Placement{TargetName: "one"},
			},
			instanceSvcGetByUUIDInstance: migration.Instance{UUID: uuidA, Source: "one"},
			batchSvcGetByNameBatch:       migration.Batch{Name: "one", Defaults: defaultPlacement},

			assertErr:                  require.NoError,
			wantMigrationStatus:        api.MIGRATIONSTATUS_IDLE,
			wantMigrationStatusMessage: "Waiting for migration window",
			wantImportStage:            migration.IMPORTSTAGE_FINAL,
		},
		{
			name:                  "success - migration success final import (full initial import)",
			uuidArg:               uuidA,
			workerResponseTypeArg: api.WORKERRESPONSE_SUCCESS,
			statusStringArg:       "done",
			repoGetByUUIDQueueEntry: &migration.QueueEntry{
				InstanceUUID: uuidA,

				MigrationStatus: api.MIGRATIONSTATUS_FINAL_IMPORT,
				BatchName:       "one",
				ImportStage:     migration.IMPORTSTAGE_BACKGROUND,
				Placement:       api.Placement{TargetName: "one"},
			},

			assertErr:                  require.NoError,
			wantMigrationStatus:        api.MIGRATIONSTATUS_IDLE,
			wantMigrationStatusMessage: "Waiting for worker to begin post-import tasks",
			wantImportStage:            migration.IMPORTSTAGE_COMPLETE,
		},
		{
			name:                  "success - migration success final import (incremental import)",
			uuidArg:               uuidA,
			workerResponseTypeArg: api.WORKERRESPONSE_SUCCESS,
			statusStringArg:       "done",
			repoGetByUUIDQueueEntry: &migration.QueueEntry{
				InstanceUUID: uuidA,

				MigrationStatus: api.MIGRATIONSTATUS_FINAL_IMPORT,
				BatchName:       "one",
				ImportStage:     migration.IMPORTSTAGE_FINAL,
				Placement:       api.Placement{TargetName: "one"},
			},

			assertErr:                  require.NoError,
			wantMigrationStatus:        api.MIGRATIONSTATUS_IDLE,
			wantMigrationStatusMessage: "Waiting for worker to begin post-import tasks",
			wantImportStage:            migration.IMPORTSTAGE_COMPLETE,
		},
		{
			name:                  "success - migration success post import",
			uuidArg:               uuidA,
			workerResponseTypeArg: api.WORKERRESPONSE_SUCCESS,
			commandArg:            api.WORKERCOMMAND_POST_IMPORT,
			statusStringArg:       "done",
			repoGetByUUIDQueueEntry: &migration.QueueEntry{
				InstanceUUID: uuidA,

				MigrationStatus: api.MIGRATIONSTATUS_POST_IMPORT,
				BatchName:       "one",
				ImportStage:     migration.IMPORTSTAGE_COMPLETE,
				Placement:       api.Placement{TargetName: "one"},
			},

			assertErr:                  require.NoError,
			wantMigrationStatus:        api.MIGRATIONSTATUS_WORKER_DONE,
			wantMigrationStatusMessage: "Starting target instance",
			wantImportStage:            migration.IMPORTSTAGE_COMPLETE,
		},
		{
			name:                  "success - migration failed",
			uuidArg:               uuidA,
			workerResponseTypeArg: api.WORKERRESPONSE_FAILED,
			statusStringArg:       "boom!",
			repoGetByUUIDQueueEntry: &migration.QueueEntry{
				InstanceUUID: uuidA,

				MigrationStatus: api.MIGRATIONSTATUS_FINAL_IMPORT,
				ImportStage:     migration.IMPORTSTAGE_FINAL,
				BatchName:       "one",
				Placement:       api.Placement{TargetName: "one"},
			},

			assertErr:                  require.NoError,
			wantMigrationStatus:        api.MIGRATIONSTATUS_ERROR,
			wantMigrationStatusMessage: "boom!",
			wantImportStage:            migration.IMPORTSTAGE_FINAL,
		},
		{
			name:                  "error - GetByUUID",
			uuidArg:               uuidA,
			workerResponseTypeArg: api.WORKERRESPONSE_RUNNING,
			statusStringArg:       "creating",
			repoGetByUUIDErr:      boom.Error,

			assertErr: boom.ErrorIs,
		},
		{
			name:                  "error - instance not in migration state",
			uuidArg:               uuidA,
			workerResponseTypeArg: api.WORKERRESPONSE_RUNNING,
			statusStringArg:       "creating",
			repoGetByUUIDQueueEntry: &migration.QueueEntry{
				InstanceUUID: uuidA,

				MigrationStatus: api.MIGRATIONSTATUS_FINISHED, // not in migration state
				BatchName:       "one",
				Placement:       api.Placement{TargetName: "one"},
			},

			assertErr: func(tt require.TestingT, err error, a ...any) {
				require.ErrorIs(tt, err, migration.ErrNotFound, a...)
			},
		},
		{
			name:                  "error - UpdateStatusByUUID",
			uuidArg:               uuidA,
			workerResponseTypeArg: api.WORKERRESPONSE_RUNNING,
			statusStringArg:       "creating",
			repoGetByUUIDQueueEntry: &migration.QueueEntry{
				InstanceUUID: uuidA,

				MigrationStatus: api.MIGRATIONSTATUS_CREATING,
				BatchName:       "one",
				Placement:       api.Placement{TargetName: "one"},
			},
			repoUpdateStatusByUUIDErr: boom.Error,

			assertErr:                  boom.ErrorIs,
			wantMigrationStatus:        api.MIGRATIONSTATUS_CREATING,
			wantMigrationStatusMessage: "creating",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// Setup
			repo := &mock.QueueRepoMock{
				GetByInstanceUUIDFunc: func(ctx context.Context, id uuid.UUID) (*migration.QueueEntry, error) {
					return tc.repoGetByUUIDQueueEntry, tc.repoGetByUUIDErr
				},
				UpdateFunc: func(ctx context.Context, i migration.QueueEntry) error {
					require.Equal(t, tc.wantMigrationStatus, i.MigrationStatus)
					require.Equal(t, tc.wantMigrationStatusMessage, i.MigrationStatusMessage)
					require.Equal(t, tc.wantImportStage, i.ImportStage)
					return tc.repoUpdateStatusByUUIDErr
				},
			}

			instanceSvc := &InstanceServiceMock{
				GetByUUIDFunc: func(ctx context.Context, id uuid.UUID) (*migration.Instance, error) {
					return &tc.instanceSvcGetByUUIDInstance, tc.instanceSvcGetByUUIDErr
				},
			}

			batchSvc := &BatchServiceMock{
				GetByNameFunc: func(ctx context.Context, name string) (*migration.Batch, error) {
					return &tc.batchSvcGetByNameBatch, tc.batchSvcGetByNameErr
				},
			}

			sourceSvc := &SourceServiceMock{}
			targetSvc := &TargetServiceMock{}

			queueSvc := migration.NewQueueService(repo, cursorStub{}, batchSvc, instanceSvc, sourceSvc, targetSvc, nil)

			// Run test
			resp := api.WorkerResponse{
				Command:       tc.commandArg,
				Status:        tc.workerResponseTypeArg,
				StatusMessage: tc.statusStringArg,
			}

			_, err := queueSvc.ProcessWorkerUpdate(context.Background(), tc.uuidArg, resp)

			// Assert
			tc.assertErr(t, err)
		})
	}
}

func TestQueueService_RejectWorkerUpdates(t *testing.T) {
	tests := []struct {
		name    string
		state   api.MigrationStatusType
		command api.WorkerCommandType
		status  api.WorkerResponseType
	}{
		{"stale progress", api.MIGRATIONSTATUS_FINAL_IMPORT, api.WORKERCOMMAND_IMPORT_DISKS, api.WORKERRESPONSE_RUNNING},
		{"stale success", api.MIGRATIONSTATUS_POST_IMPORT, api.WORKERCOMMAND_FINALIZE_IMPORT, api.WORKERRESPONSE_SUCCESS},
		{"stale failure", api.MIGRATIONSTATUS_BACKGROUND_IMPORT, api.WORKERCOMMAND_FINALIZE_IMPORT, api.WORKERRESPONSE_FAILED},
		{"tagged progress while idle", api.MIGRATIONSTATUS_IDLE, api.WORKERCOMMAND_IMPORT_DISKS, api.WORKERRESPONSE_RUNNING},
		{"idle success", api.MIGRATIONSTATUS_IDLE, api.WORKERCOMMAND_UNKNOWN, api.WORKERRESPONSE_SUCCESS},
		{"idle failure", api.MIGRATIONSTATUS_IDLE, api.WORKERCOMMAND_UNKNOWN, api.WORKERRESPONSE_FAILED},
		{"creating success", api.MIGRATIONSTATUS_CREATING, api.WORKERCOMMAND_UNKNOWN, api.WORKERRESPONSE_SUCCESS},
		{"creating failure", api.MIGRATIONSTATUS_CREATING, api.WORKERCOMMAND_UNKNOWN, api.WORKERRESPONSE_FAILED},
		{"worker done success", api.MIGRATIONSTATUS_WORKER_DONE, api.WORKERCOMMAND_UNKNOWN, api.WORKERRESPONSE_SUCCESS},
		{"worker done failure", api.MIGRATIONSTATUS_WORKER_DONE, api.WORKERCOMMAND_UNKNOWN, api.WORKERRESPONSE_FAILED},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			before := migration.QueueEntry{
				InstanceUUID:    uuidA,
				BatchName:       "one",
				MigrationStatus: tc.state,
				Placement:       api.Placement{TargetName: "one"},
			}

			entry := before
			repo := &mock.QueueRepoMock{
				GetByInstanceUUIDFunc: func(ctx context.Context, id uuid.UUID) (*migration.QueueEntry, error) {
					return &entry, nil
				},
			}
			// Stop a regression before it can write a real metadata file.
			instanceSvc := &InstanceServiceMock{
				GetByUUIDFunc: func(ctx context.Context, id uuid.UUID) (*migration.Instance, error) {
					return nil, boom.Error
				},
			}

			batchSvc := &BatchServiceMock{}
			sourceSvc := &SourceServiceMock{}
			targetSvc := &TargetServiceMock{}
			queueSvc := migration.NewQueueService(repo, cursorStub{}, batchSvc, instanceSvc, sourceSvc, targetSvc, nil)

			got, err := queueSvc.ProcessWorkerUpdate(context.Background(), uuidA, api.WorkerResponse{
				Command:       tc.command,
				Status:        tc.status,
				StatusMessage: "late update",
				Metadata:      []byte("worker log"),
			})

			require.ErrorIs(t, err, migration.ErrOperationNotPermitted)
			require.Equal(t, migration.QueueEntry{}, got)
			require.Equal(t, before, entry)
			require.Empty(t, instanceSvc.GetByUUIDCalls())
			require.Empty(t, repo.UpdateCalls())
		})
	}
}

func TestQueueService_RejectUnpreparedFinalSuccess(t *testing.T) {
	tests := []struct {
		name      string
		command   api.WorkerCommandType
		execution string
		current   bool
	}{
		{"no command or ID", api.WORKERCOMMAND_UNKNOWN, "", false},
		{"empty ID", api.WORKERCOMMAND_FINALIZE_IMPORT, "", false},
		{"unknown ID", api.WORKERCOMMAND_FINALIZE_IMPORT, "unknown", false},
		{"current ID", api.WORKERCOMMAND_FINALIZE_IMPORT, "current", true},
	}

	for _, stage := range []migration.ImportStage{migration.IMPORTSTAGE_BACKGROUND, migration.IMPORTSTAGE_FINAL} {
		for _, tc := range tests {
			t.Run(string(stage)+"/"+tc.name, func(t *testing.T) {
				before := migration.QueueEntry{
					InstanceUUID:           uuidA,
					MigrationStatus:        api.MIGRATIONSTATUS_FINAL_IMPORT,
					ImportStage:            stage,
					FinalPowerCheckPending: true,
					// A current worker already showed heartbeats: the heartbeat of the current ID writes nothing (#470).
					HeartbeatCapable: true,
				}

				entry := before
				repo := &mock.QueueRepoMock{
					GetByInstanceUUIDFunc: func(context.Context, uuid.UUID) (*migration.QueueEntry, error) {
						return &entry, nil
					},
					UpdateFunc: func(context.Context, migration.QueueEntry) error { return nil },
				}

				queueSvc := migration.NewQueueService(repo, cursorStub{}, nil, nil, nil, nil, nil)
				resp := api.WorkerResponse{Command: tc.command, ExecutionID: tc.execution}
				if tc.current {
					resp.Status = api.WORKERRESPONSE_HEARTBEAT
					_, err := queueSvc.ProcessWorkerUpdate(t.Context(), uuidA, resp)
					require.NoError(t, err)
				}

				resp.Status = api.WORKERRESPONSE_SUCCESS
				_, err := queueSvc.ProcessWorkerUpdate(t.Context(), uuidA, resp)
				require.ErrorIs(t, err, migration.ErrOperationNotPermitted)
				require.ErrorContains(t, err, "the power check of the source VM is not complete")
				require.Empty(t, repo.UpdateCalls())
				require.Equal(t, before, entry)
			})
		}
	}
}

func completeWindowPoll(t *testing.T, svc forecastQueue, id uuid.UUID) migration.WorkerCommand {
	t.Helper()

	ctx := t.Context()
	op, err := svc.BeginWorkerPoll(ctx, id)
	require.NoError(t, err)
	defer op.Abort()

	if op.PowerCheckPending() {
		require.NoError(t, op.MergePower(ctx, true))
	}

	require.NoError(t, op.Complete(ctx))
	return op.Command()
}

func requireWindowLimit(t *testing.T, svc forecastQueue, entry migration.QueueEntry) {
	t.Helper()

	w, configured, err := svc.GetNextWindowConfigured(t.Context(), entry)
	require.ErrorContains(t, err, "maximum limit 1 reached")
	require.True(t, incusAPI.StatusErrorCheck(err, http.StatusNotFound))
	require.True(t, configured)
	require.Nil(t, w)
}

func Test515HealthyHandoff(t *testing.T) {
	now := time.Now().UTC()
	fx := forecastSnapshot()
	fx.windows = migration.Windows{forecastSlot("open", now.Add(-time.Hour), 2)}
	fx.constraints = []api.BatchConstraint{forecastRule("true", 1)}
	a, _ := fx.vm("src", 1, true, warmEntry(now))
	b, _ := fx.vm("other", 1, true, warmEntry(now))
	svc, ok := fx.service(t).(migration.QueueService)
	require.True(t, ok)

	cmd := completeWindowPoll(t, svc, a.InstanceUUID)
	require.Equal(t, api.WORKERCOMMAND_FINALIZE_IMPORT, cmd.Command)
	require.NotEmpty(t, cmd.ExecutionID)
	_, err := svc.ProcessWorkerUpdate(t.Context(), a.InstanceUUID, api.WorkerResponse{
		Command:     cmd.Command,
		ExecutionID: cmd.ExecutionID,
		Status:      api.WORKERRESPONSE_SUCCESS,
	})
	require.NoError(t, err)
	done, err := svc.GetByInstanceUUID(t.Context(), a.InstanceUUID)
	require.NoError(t, err)
	require.Equal(t, api.MIGRATIONSTATUS_IDLE, done.MigrationStatus)
	require.Equal(t, migration.IMPORTSTAGE_COMPLETE, done.ImportStage)
	require.Equal(t, sql.NullString{String: "open", Valid: true}, done.MigrationWindowName)

	requireWindowLimit(t, svc, b)
	require.Equal(t, api.WORKERCOMMAND_IDLE, completeWindowPoll(t, svc, b.InstanceUUID).Command)
	waiting, err := svc.GetByInstanceUUID(t.Context(), b.InstanceUUID)
	require.NoError(t, err)
	require.Equal(t, api.MIGRATIONSTATUS_IDLE, waiting.MigrationStatus)
	require.Nil(t, waiting.GetWindowName())

	require.Equal(t, api.WORKERCOMMAND_POST_IMPORT, completeWindowPoll(t, svc, a.InstanceUUID).Command)
}

func Test515IdleAssignmentLiveness(t *testing.T) {
	now := time.Now().UTC()
	open := forecastSlot("open", now.Add(-time.Hour), 2)
	locked := open
	locked.Lockout = now.Add(-time.Minute)
	full := open
	full.Config.Capacity = 1
	old := forecastSlot("old", now.Add(-4*time.Hour), 2)
	later := forecastSlot("later", now.Add(2*time.Hour), 2)
	one := forecastRule("true", 1)
	const complete = migration.IMPORTSTAGE_COMPLETE

	for _, tc := range []struct {
		name     string
		window   migration.Window
		assigned string
		stage    migration.ImportStage
		rule     api.BatchConstraint
		blocked  bool
	}{
		{"live", open, "open", complete, one, true},
		{"locked", locked, "open", complete, one, true},
		{"full", full, "open", complete, one, true},
		{"future", open, "later", complete, one, true},
		{"background", open, "open", migration.IMPORTSTAGE_BACKGROUND, one, true},
		{"final", open, "open", migration.IMPORTSTAGE_FINAL, one, true},
		{"expired", open, "old", complete, one, false},
		{"missing", open, "gone", complete, one, false},
		{"unnamed", open, "", complete, one, false},
		{"nonmatching peer", open, "open", complete, forecastRule("cpus == 2", 1), false},
		{"nonmatching requester", open, "open", complete, forecastRule("cpus == 1", 1), false},
		{"unlimited", open, "open", complete, forecastRule("true", 0), false},
		{"two", open, "open", complete, forecastRule("true", 2), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fx := forecastSnapshot()
			fx.windows = migration.Windows{old, tc.window, later}
			fx.constraints = []api.BatchConstraint{tc.rule}
			owner := warmEntry(now)
			owner.ImportStage = tc.stage
			owner.MigrationWindowName = sql.NullString{String: tc.assigned, Valid: tc.assigned != ""}
			a, _ := fx.vm("src", 1, true, owner)
			retry := warmEntry(now)
			retry.MigrationWindowName = sql.NullString{String: old.Name, Valid: true}
			b, _ := fx.vm("other", 1, true, retry)
			fx.instances[0].Properties.CPUs = 1
			fx.instances[1].Properties.CPUs = 2
			svc := fx.service(t)

			if tc.blocked {
				requireWindowLimit(t, svc, b)
				w, _, err := svc.GetNextWindowConfigured(t.Context(), a)
				require.NoError(t, err)
				require.NotNil(t, w)
				require.Equal(t, tc.assigned, w.Name)
			} else {
				w, _, err := svc.GetNextWindowConfigured(t.Context(), b)
				require.NoError(t, err)
				require.Equal(t, &open, w)
			}
		})
	}
}

func TestQueueService_GetNextWindow(t *testing.T) {
	type window struct {
		s int
		e int
		c int
	}

	toWindows := func(ws []window, t time.Time) migration.Windows {
		windows := make([]migration.Window, len(ws))
		for i, w := range ws {
			windows[i] = migration.Window{
				ID:    int64(i),
				Name:  "w" + strconv.Itoa(i),
				Start: t.Add(time.Duration(w.s) * time.Minute),
				End:   t.Add(time.Duration(w.e) * time.Minute),
				Config: api.MigrationWindowConfig{
					Capacity: w.c,
				},
			}
		}

		return windows
	}

	assertUnavailable := func(t require.TestingT, err error, _ ...any) {
		require.ErrorContains(t, err, "No available migration windows")
		require.True(t, incusAPI.StatusErrorCheck(err, http.StatusNotFound))
	}

	cases := []struct {
		name        string
		queueEntry  migration.QueueEntry
		constraints []api.BatchConstraint

		matchingInstances    []int // slice where the index represents the constraint index, and the value is the number of matching instances.
		notMatchingInstances []int // slice where the index represents the constraint index, and the value is the number of non-matching instances.
		targetExprValue      int   // corresponds to index-1 of the matching constraint (0 is none).
		windows              []window
		waitingEntries       map[string]int // number of entries already assigned to a particular window name.
		foreignEntry         *migration.QueueEntry

		wantWindowIndex int
		assertErr       require.ErrorAssertionFunc
	}{
		{
			name:                 "success - no constraints",
			queueEntry:           migration.QueueEntry{},
			constraints:          []api.BatchConstraint{},
			matchingInstances:    []int{},
			notMatchingInstances: []int{},
			targetExprValue:      0,
			windows:              []window{{s: 10, e: 20}, {s: 30, e: 40}},
			wantWindowIndex:      0,
			assertErr:            require.NoError,
		},
		{
			name:                 "success - no constraints, matches already started window",
			queueEntry:           migration.QueueEntry{},
			constraints:          []api.BatchConstraint{},
			matchingInstances:    []int{},
			notMatchingInstances: []int{},
			targetExprValue:      0,
			windows:              []window{{s: 10, e: 20}, {s: -30, e: 40}},
			wantWindowIndex:      1,
			assertErr:            require.NoError,
		},
		{
			name:                 "success - no constraints, earlier window is at capacity",
			queueEntry:           migration.QueueEntry{},
			constraints:          []api.BatchConstraint{},
			matchingInstances:    []int{},
			notMatchingInstances: []int{},
			targetExprValue:      0,
			windows:              []window{{s: 10, e: 20, c: 10}, {s: -30, e: 40, c: 10}},
			wantWindowIndex:      0,
			waitingEntries:       map[string]int{"w0": 5, "w1": 10},
			assertErr:            require.NoError,
		},
		{
			name:                 "success - no constraints, earlier window is at capacity, but already assigned to this instance",
			queueEntry:           migration.QueueEntry{MigrationWindowName: sql.NullString{Valid: true, String: "w1"}},
			constraints:          []api.BatchConstraint{},
			matchingInstances:    []int{},
			notMatchingInstances: []int{},
			targetExprValue:      0,
			windows:              []window{{s: 10, e: 20, c: 10}, {s: -30, e: 40, c: 10}},
			wantWindowIndex:      1,
			waitingEntries:       map[string]int{"w0": 5, "w1": 10},
			assertErr:            require.NoError,
		},
		{
			name:                 "success - window already assigned",
			queueEntry:           migration.QueueEntry{MigrationWindowName: sql.NullString{Valid: true, String: "w1"}},
			constraints:          []api.BatchConstraint{},
			matchingInstances:    []int{},
			notMatchingInstances: []int{},
			targetExprValue:      0,
			windows:              []window{{s: 10, e: 20}, {s: 30, e: 40}},
			wantWindowIndex:      1,
			assertErr:            require.NoError,
		},
		{
			name:                 "success - window already assigned, but ended",
			queueEntry:           migration.QueueEntry{MigrationWindowName: sql.NullString{Valid: true, String: "w1"}},
			constraints:          []api.BatchConstraint{},
			matchingInstances:    []int{},
			notMatchingInstances: []int{},
			targetExprValue:      0,
			windows:              []window{{s: 10, e: 20}, {s: -30, e: -40}, {s: -30, e: 2}},
			wantWindowIndex:      2,
			assertErr:            require.NoError,
		},
		{
			name:                 "success - constraint matches but limit not reached (no other instances)",
			queueEntry:           migration.QueueEntry{},
			constraints:          []api.BatchConstraint{{IncludeExpression: "cpus == 1", MaxConcurrentInstances: 10}},
			matchingInstances:    []int{},
			notMatchingInstances: []int{},
			targetExprValue:      1,
			windows:              []window{{s: 10, e: 20}, {s: 30, e: 40}},
			wantWindowIndex:      0,
			assertErr:            require.NoError,
		},
		{
			name:                 "success - constraint matches but limit not reached (no other instances)",
			queueEntry:           migration.QueueEntry{},
			constraints:          []api.BatchConstraint{{IncludeExpression: "cpus == 1", MaxConcurrentInstances: 1}},
			matchingInstances:    []int{},
			notMatchingInstances: []int{},
			targetExprValue:      1,
			windows:              []window{{s: 10, e: 20}, {s: 30, e: 40}},
			wantWindowIndex:      0,
			assertErr:            require.NoError,
		},
		{
			name:                 "success - constraint matches only other instances",
			queueEntry:           migration.QueueEntry{},
			constraints:          []api.BatchConstraint{{IncludeExpression: "cpus == 1", MaxConcurrentInstances: 3}},
			matchingInstances:    []int{3},
			notMatchingInstances: []int{},
			targetExprValue:      0,
			windows:              []window{{s: 10, e: 20}, {s: 30, e: 40}},
			wantWindowIndex:      0,
			assertErr:            require.NoError,
		},
		{
			name:                 "success - constraint matches only other instances, with some not matching",
			queueEntry:           migration.QueueEntry{},
			constraints:          []api.BatchConstraint{{IncludeExpression: "cpus == 1", MaxConcurrentInstances: 3}},
			matchingInstances:    []int{3},
			notMatchingInstances: []int{3},
			targetExprValue:      0,
			windows:              []window{{s: 10, e: 20}, {s: 30, e: 40}},
			wantWindowIndex:      0,
			assertErr:            require.NoError,
		},
		{
			name:                 "success - constraint matches target and other instances, with some not matching",
			queueEntry:           migration.QueueEntry{},
			constraints:          []api.BatchConstraint{{IncludeExpression: "cpus == 1", MaxConcurrentInstances: 4}},
			matchingInstances:    []int{3},
			notMatchingInstances: []int{3},
			targetExprValue:      1,
			windows:              []window{{s: 10, e: 20}, {s: 30, e: 40}},
			wantWindowIndex:      0,
			assertErr:            require.NoError,
		},
		{
			name:                 "success - last constraint considered first - sequential match",
			queueEntry:           migration.QueueEntry{},
			constraints:          []api.BatchConstraint{{IncludeExpression: "cpus == 1", MaxConcurrentInstances: 3}, {IncludeExpression: "cpus == 2", MaxConcurrentInstances: 3}, {IncludeExpression: "cpus == 3", MaxConcurrentInstances: 3}},
			matchingInstances:    []int{3, 3, 2},
			notMatchingInstances: []int{3, 3, 3},
			targetExprValue:      3,
			windows:              []window{{s: 10, e: 20}, {s: 30, e: 40}},
			wantWindowIndex:      0,
			assertErr:            require.NoError,
		},
		{
			name:                 "success - last constraint considered first",
			queueEntry:           migration.QueueEntry{},
			constraints:          []api.BatchConstraint{{IncludeExpression: "cpus == 2", MaxConcurrentInstances: 1}, {IncludeExpression: "cpus == 2", MaxConcurrentInstances: 3}},
			matchingInstances:    []int{0, 2},
			notMatchingInstances: []int{3, 3},
			targetExprValue:      2,
			windows:              []window{{s: 10, e: 20}, {s: 30, e: 40}},
			wantWindowIndex:      0,
			assertErr:            require.NoError,
		},
		{
			name:                 "success - matching constraints with unlimited concurrency",
			queueEntry:           migration.QueueEntry{},
			constraints:          []api.BatchConstraint{{IncludeExpression: "cpus == 1"}, {IncludeExpression: "cpus == 2"}},
			matchingInstances:    []int{5, 5},
			notMatchingInstances: []int{3, 3},
			targetExprValue:      1,
			windows:              []window{{s: 10, e: 20}, {s: 30, e: 40}},
			wantWindowIndex:      0,
			assertErr:            require.NoError,
		},
		{
			name:                 "success - matches constraint with boot time forcing later window",
			queueEntry:           migration.QueueEntry{},
			constraints:          []api.BatchConstraint{{IncludeExpression: "cpus == 1", MinInstanceBootTime: api.AsDuration(5 * time.Minute)}},
			matchingInstances:    []int{3},
			notMatchingInstances: []int{3},
			targetExprValue:      1,
			windows:              []window{{s: 10, e: 14}, {s: 30, e: 40}},
			wantWindowIndex:      1,
			assertErr:            require.NoError,
		},
		{
			name:                 "success - matches constraint with boot time forcing later window, respects time left",
			queueEntry:           migration.QueueEntry{},
			constraints:          []api.BatchConstraint{{IncludeExpression: "cpus == 1", MinInstanceBootTime: api.AsDuration(5 * time.Minute)}},
			matchingInstances:    []int{3},
			notMatchingInstances: []int{3},
			targetExprValue:      1,
			windows:              []window{{s: 10, e: 14}, {s: -30, e: 6}, {s: -30, e: 7}, {s: 1, e: 8}}, // expects >1 minute buffer.
			wantWindowIndex:      2,                                                                      // picks the earliest valid window.
			assertErr:            require.NoError,
		},
		{
			name:                 "success - non-matching constraint with boot time using earlier window",
			queueEntry:           migration.QueueEntry{},
			constraints:          []api.BatchConstraint{{IncludeExpression: "cpus == 1", MinInstanceBootTime: api.AsDuration(5 * time.Minute)}},
			matchingInstances:    []int{3},
			notMatchingInstances: []int{3},
			targetExprValue:      0,
			windows:              []window{{s: 10, e: 14}, {s: 30, e: 40}},
			wantWindowIndex:      0,
			assertErr:            require.NoError,
		},
		{
			name:                 "error - constraint limit reached",
			queueEntry:           migration.QueueEntry{},
			constraints:          []api.BatchConstraint{{IncludeExpression: "cpus == 1", MaxConcurrentInstances: 3}},
			matchingInstances:    []int{3},
			notMatchingInstances: []int{3},
			targetExprValue:      1,
			windows:              []window{{s: 10, e: 14}, {s: 30, e: 40}},
			wantWindowIndex:      0,
			assertErr: func(tt require.TestingT, err error, i ...any) {
				require.True(t, incusAPI.StatusErrorCheck(err, http.StatusNotFound))
			},
		},
		{
			name:                 "error - constraint limit reached, earlier matches ignored",
			queueEntry:           migration.QueueEntry{},
			constraints:          []api.BatchConstraint{{IncludeExpression: "cpus == 2", MaxConcurrentInstances: 10}, {IncludeExpression: "cpus == 2", MaxConcurrentInstances: 3}},
			matchingInstances:    []int{0, 3},
			notMatchingInstances: []int{3, 3},
			targetExprValue:      2,
			windows:              []window{{s: 10, e: 14}, {s: 30, e: 40}},
			wantWindowIndex:      0,
			assertErr: func(tt require.TestingT, err error, i ...any) {
				require.True(t, incusAPI.StatusErrorCheck(err, http.StatusNotFound))
			},
		},
		{
			name:                 "error - no valid window for boot time",
			queueEntry:           migration.QueueEntry{},
			constraints:          []api.BatchConstraint{{IncludeExpression: "cpus == 1", MinInstanceBootTime: api.AsDuration(time.Hour)}},
			matchingInstances:    []int{3},
			notMatchingInstances: []int{3},
			targetExprValue:      1,
			windows:              []window{{s: 10, e: 14}, {s: 30, e: 40}},
			wantWindowIndex:      0,
			assertErr: func(tt require.TestingT, err error, i ...any) {
				require.True(t, incusAPI.StatusErrorCheck(err, http.StatusNotFound))
			},
		},
		{
			name:                 "error - no valid window with no restrictions",
			queueEntry:           migration.QueueEntry{},
			constraints:          []api.BatchConstraint{{IncludeExpression: "cpus == 1"}},
			matchingInstances:    []int{3},
			notMatchingInstances: []int{3},
			targetExprValue:      1,
			windows:              []window{{s: -10, e: -14}, {s: -30, e: -40}, {s: -35, e: 1}, {s: 10, e: 11}}, // all windows ended, or fail >1 min buffer requirement.
			wantWindowIndex:      0,
			assertErr: func(tt require.TestingT, err error, i ...any) {
				require.True(t, incusAPI.StatusErrorCheck(err, http.StatusNotFound))
			},
		},
		{
			name:           "error - all windows full, no constraints",
			queueEntry:     migration.QueueEntry{BatchName: "A"},
			windows:        []window{{s: -10, e: 30, c: 1}, {s: 40, e: 70, c: 1}},
			waitingEntries: map[string]int{"w0": 1, "w1": 1},
			assertErr:      assertUnavailable,
		},
		{
			name:            "error - all windows full, constraint does not match",
			constraints:     []api.BatchConstraint{{IncludeExpression: "cpus == 1"}},
			targetExprValue: 0,
			windows:         []window{{s: -10, e: 30, c: 1}},
			waitingEntries:  map[string]int{"w0": 1},
			assertErr:       assertUnavailable,
		},
		{
			name:            "error - all windows full, matching constraint permits migration",
			constraints:     []api.BatchConstraint{{IncludeExpression: "cpus == 1", MaxConcurrentInstances: 2, MinInstanceBootTime: api.AsDuration(5 * time.Minute)}},
			targetExprValue: 1,
			windows:         []window{{s: -10, e: 30, c: 1}},
			waitingEntries:  map[string]int{"w0": 1},
			assertErr:       assertUnavailable,
		},
		{
			name:              "error - all windows full, concurrency limit reached",
			constraints:       []api.BatchConstraint{{IncludeExpression: "cpus == 1", MaxConcurrentInstances: 1}},
			matchingInstances: []int{1},
			targetExprValue:   1,
			windows:           []window{{s: -10, e: 30, c: 1}},
			waitingEntries:    map[string]int{"w0": 1},
			assertErr: func(t require.TestingT, err error, _ ...any) {
				require.ErrorContains(t, err, "maximum limit 1 reached")
				require.True(t, incusAPI.StatusErrorCheck(err, http.StatusNotFound))
			},
		},
		{
			name:           "error - all windows full, invalid criteria",
			constraints:    []api.BatchConstraint{{IncludeExpression: "cpus =="}},
			windows:        []window{{s: -10, e: 30, c: 1}},
			waitingEntries: map[string]int{"w0": 1},
			assertErr: func(t require.TestingT, err error, _ ...any) {
				require.ErrorContains(t, err, "Failed to compile include expression")
				require.False(t, incusAPI.StatusErrorCheck(err, http.StatusNotFound))
			},
		},
		{
			name:      "success - no configured windows, no constraints",
			windows:   []window{},
			assertErr: require.NoError,
		},
		{
			name:            "success - no configured windows, matching constraint permits migration",
			constraints:     []api.BatchConstraint{{IncludeExpression: "cpus == 1", MaxConcurrentInstances: 2}},
			targetExprValue: 1,
			windows:         []window{},
			assertErr:       require.NoError,
		},
		{
			name:            "success - same window name in another batch",
			queueEntry:      migration.QueueEntry{BatchName: "A"},
			windows:         []window{{s: -10, e: 30, c: 2}},
			waitingEntries:  map[string]int{"w0": 1},
			foreignEntry:    &migration.QueueEntry{BatchName: "B", MigrationWindowName: sql.NullString{Valid: true, String: "w0"}},
			wantWindowIndex: 0,
			assertErr:       require.NoError,
		},
	}

	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Logf("\n\nTEST %02d: %s\n\n", i, tc.name)

			// sanity check.
			require.LessOrEqual(t, len(tc.matchingInstances), len(tc.constraints))
			require.LessOrEqual(t, len(tc.notMatchingInstances), len(tc.constraints))
			require.LessOrEqual(t, tc.targetExprValue, len(tc.constraints))

			now := time.Now().UTC()
			windows := toWindows(tc.windows, now)
			tc.queueEntry.InstanceUUID = uuid.New()
			repo := &mock.QueueRepoMock{
				GetAllByBatchAndStateFunc: func(ctx context.Context, batch string, statuses ...api.MigrationStatusType) (migration.QueueEntries, error) {
					entries := []migration.QueueEntry{tc.queueEntry}
					for _, count := range tc.matchingInstances {
						for i := 0; i < count; i++ {
							entries = append(entries, migration.QueueEntry{})
						}
					}

					for _, count := range tc.notMatchingInstances {
						for i := 0; i < count; i++ {
							entries = append(entries, migration.QueueEntry{})
						}
					}

					return entries, nil
				},

				GetAllFunc: func(ctx context.Context) (migration.QueueEntries, error) {
					entries := migration.QueueEntries{}
					for wName, count := range tc.waitingEntries {
						if tc.queueEntry.MigrationWindowName.String == wName {
							entries = append(entries, tc.queueEntry)
							count = count - 1
						}

						for i := 0; i < count; i++ {
							entries = append(entries, migration.QueueEntry{BatchName: tc.queueEntry.BatchName, MigrationWindowName: sql.NullString{Valid: true, String: wName}})
						}
					}

					if tc.foreignEntry != nil {
						entries = append(entries, *tc.foreignEntry)
					}

					return entries, nil
				},
			}

			instanceSvc := &InstanceServiceMock{
				GetAllQueuedFunc: func(ctx context.Context, queue migration.QueueEntries) (migration.Instances, error) {
					targetInstance := migration.Instance{
						UUID:       tc.queueEntry.InstanceUUID,
						Properties: api.InstanceProperties{InstancePropertiesConfigurable: api.InstancePropertiesConfigurable{CPUs: int64(tc.targetExprValue)}},
					}

					instances := []migration.Instance{targetInstance}
					for idx, count := range tc.matchingInstances {
						for i := 0; i < count; i++ {
							instances = append(instances, migration.Instance{Properties: api.InstanceProperties{InstancePropertiesConfigurable: api.InstancePropertiesConfigurable{CPUs: int64(idx) + 1}}})
						}
					}

					for _, count := range tc.notMatchingInstances {
						for i := 0; i < count; i++ {
							instances = append(instances, migration.Instance{})
						}
					}

					return instances, nil
				},
			}

			batchSvc := &BatchServiceMock{
				GetByNameFunc: func(ctx context.Context, name string) (*migration.Batch, error) {
					return &migration.Batch{Constraints: tc.constraints}, nil
				},
			}

			windowSvc := &WindowServiceMock{
				GetAllByBatchFunc: func(ctx context.Context, batchName string) (migration.Windows, error) {
					return windows, nil
				},
			}

			queueSvc := migration.NewQueueService(repo, cursorStub{}, batchSvc, instanceSvc, nil, nil, windowSvc)
			w, err := queueSvc.GetNextWindow(context.Background(), tc.queueEntry)
			tc.assertErr(t, err)
			if err != nil {
				require.Nil(t, w)
			} else if len(windows) == 0 {
				require.Equal(t, &migration.Window{}, w)
			} else {
				require.Equal(t, &windows[tc.wantWindowIndex], w)
			}
		})
	}
}
