package api

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	incusAPI "github.com/lxc/incus/v7/shared/api"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/migration/endpoint/mock"
	"github.com/FuturFusion/migration-manager/internal/properties"
	"github.com/FuturFusion/migration-manager/internal/queue"
	"github.com/FuturFusion/migration-manager/internal/server/sys"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/internal/target"
	"github.com/FuturFusion/migration-manager/internal/testing/boom"
	"github.com/FuturFusion/migration-manager/internal/util"
	"github.com/FuturFusion/migration-manager/shared/api"
)

type uuidCache map[string]uuid.UUID

// newTestInstance creates a new Instance object with the given parameters.
// - disks are a map of disk index to whether the disk is supported.
// - nics are a map of nic index to the nic's IPv4 address.
func (u uuidCache) newTestInstance(name string, disks map[int]bool, nics map[int]string, osType api.OSType, ignoreRestrictions bool) migration.Instance {
	osName := "linux"
	osVersion := "Debian"
	description := "description for " + name
	switch osType {
	case api.OSTYPE_WINDOWS:
		osName = "windows"
		osVersion = "Windows Server 2025"
	case api.OSTYPE_FORTIGATE:
		description = "FortiGate ..."
	}

	instUUID := uuid.New()
	u[name] = instUUID
	inst := migration.Instance{
		UUID:                 instUUID,
		Source:               "src",
		SourceType:           api.SOURCETYPE_VMWARE,
		LastUpdateFromSource: time.Time{},
		Overrides: api.InstanceOverride{
			IgnoreRestrictions: ignoreRestrictions,
		},
		Properties: api.InstanceProperties{
			Description:   description,
			OS:            osName,
			OSDescription: osVersion,
			InstancePropertiesConfigurable: api.InstancePropertiesConfigurable{
				CPUs:         1,
				Memory:       1024 * 1024 * 1024,
				Config:       map[string]string{},
				Architecture: "x86_64",
				Name:         name,
			},
			UUID:             instUUID,
			Location:         "/path/to/" + name,
			SecureBoot:       false,
			LegacyBoot:       false,
			TPM:              false,
			BackgroundImport: true,
			NICs:             []api.InstancePropertiesNIC{},
			Disks:            []api.InstancePropertiesDisk{},
			Snapshots:        []api.InstancePropertiesSnapshot{},
		},
	}

	for i, supported := range disks {
		inst.Properties.Disks = append(inst.Properties.Disks, api.InstancePropertiesDisk{
			Capacity:                 1024 * 1024 * 1024,
			Name:                     fmt.Sprintf("%s_disk_%d", name, i),
			Supported:                supported,
			BackgroundImportVerified: true,
		})
	}

	for i, ipv4 := range nics {
		inst.Properties.NICs = append(inst.Properties.NICs, api.InstancePropertiesNIC{
			UUID:             uuid.New(),
			SourceSpecificID: fmt.Sprintf("%s_%d", "net_id", i),
			HardwareAddress:  fmt.Sprintf("00:00:00:00:00:0%d", i),
			Location:         fmt.Sprintf("/path/to/network_%d", i),
			IPv4Address:      ipv4,
			// TODO: Add default when we support IPv6.
			IPv6Address: "",
		})
	}

	return inst
}

type recoveryQueue struct {
	migration.QueueService
	readErr   error
	failWrite uuid.UUID
	writes    int
}

func (q *recoveryQueue) GetByInstanceUUID(ctx context.Context, id uuid.UUID) (*migration.QueueEntry, error) {
	if q.readErr != nil {
		return nil, q.readErr
	}

	return q.QueueService.GetByInstanceUUID(ctx, id)
}

func (q *recoveryQueue) UpdateStatusByUUID(ctx context.Context, id uuid.UUID, status api.MigrationStatusType, message string, stage migration.ImportStage, window *string) (*migration.QueueEntry, error) {
	q.writes++
	if id == q.failWrite {
		return nil, boom.Error
	}

	return q.QueueService.UpdateStatusByUUID(ctx, id, status, message, stage, window)
}

func newCreationFixture(t *testing.T) (*sourceHostFixture, *target.TargetMock) {
	t.Helper()

	f := newSourceHostFixture(t, api.EXTERNALCONNECTIVITYSTATUS_OK)
	d := f.d
	ctx := t.Context()
	seedDBWithTargets(t, d, []target.Target{&target.TargetMock{
		GetNameFunc:                func() string { return "tgt" },
		ConnectFunc:                func(context.Context) error { return nil },
		DisconnectFunc:             func(ctx context.Context) error { return nil },
		IsWaitingForOIDCTokensFunc: func() bool { return false },
		DoBasicConnectivityCheckFunc: func() (api.ExternalConnectivityStatus, *x509.Certificate) {
			return api.EXTERNALCONNECTIVITYSTATUS_OK, nil
		},
	}})
	w, err := d.window.Create(ctx, migration.Window{Name: "night", Batch: "b1"})
	require.NoError(t, err)
	_, err = d.queue.UpdateStatusByUUID(ctx, f.vm1, api.MIGRATIONSTATUS_CREATING, "creating", migration.IMPORTSTAGE_FINAL, &w.Name)
	require.NoError(t, err)

	it := &target.TargetMock{
		TimeoutFunc: func() time.Duration { return time.Minute },
		ConnectFunc: func(ctx context.Context) error {
			_, ok := ctx.Deadline()
			require.True(t, ok)
			return nil
		},
		DisconnectFunc: func(ctx context.Context) error { return nil },
		SetProjectFunc: func(project string) error {
			require.Equal(t, "default", project)
			return nil
		},
		GetInstanceFunc: func(name string) (*incusAPI.Instance, string, error) {
			vm := &incusAPI.Instance{}
			vm.Name = name
			vm.Location = "member"
			return vm, "", nil
		},
		CleanupVMFunc: func(context.Context, string, target.Owner, bool) error { return nil },
		FindOwnedVolumesFunc: func(context.Context, target.Owner) ([]target.OwnedVolume, error) {
			return nil, nil
		},
		CleanupCreationVolumesFunc: func(context.Context, migration.Instance, api.Placement, target.Owner, string) error {
			return nil
		},
	}

	orig := target.NewTarget
	t.Cleanup(func() { target.NewTarget = orig })
	target.NewTarget = func(tgt api.Target) (target.Target, error) {
		require.Equal(t, "tgt", tgt.Name)
		return it, nil
	}

	require.NoError(t, d.syncActiveBatches(ctx))
	return f, it
}

func TestStrandedCreationOrder(t *testing.T) {
	f, it := newCreationFixture(t)
	d := f.d
	ctx := t.Context()
	_, err := d.batch.UpdateStatusByName(ctx, "b2", api.BATCHSTATUS_STOPPED, "")
	require.NoError(t, err)
	_, err = d.queue.UpdateStatusByUUID(ctx, f.vm3, api.MIGRATIONSTATUS_CREATING, "", migration.IMPORTSTAGE_BACKGROUND, nil)
	require.NoError(t, err)
	d.target.RecordCreation("tgt")
	require.NoError(t, d.syncActiveBatches(ctx))
	require.Equal(t, map[uuid.UUID]struct{}{f.vm1: {}, f.vm3: {}}, d.strandedCreations)
	require.Zero(t, d.target.GetCachedCreations("tgt"))
	require.NotZero(t, d.queueHandler.LastWorkerUpdate(f.vm2))
	require.Zero(t, d.queueHandler.LastWorkerUpdate(f.vm1))
	require.Empty(t, it.ConnectCalls())

	require.NoError(t, d.reconcileStrandedCreations(ctx, true))
	require.Len(t, it.SetProjectCalls(), 2)
	require.Len(t, it.GetInstanceCalls(), 2)
	require.Len(t, it.CleanupVMCalls(), 2)
	calls := it.CleanupCreationVolumesCalls()
	require.Len(t, calls, 2)
	want := []string{f.vm1.String(), f.vm3.String()}
	slices.Sort(want)
	require.Equal(t, want, []string{calls[0].InstDef.UUID.String(), calls[1].InstDef.UUID.String()})
	for i, call := range calls {
		q := f.entry(t, call.InstDef.UUID)
		owner, err := target.OwnerOf(*q)
		require.NoError(t, err)
		require.Equal(t, owner, call.Owner)
		require.Equal(t, q.Placement, call.Placement)
		require.Equal(t, "member", call.Location)
		require.ErrorIs(t, call.Ctx.Err(), context.Canceled)
		vm := it.CleanupVMCalls()[i]
		require.Equal(t, owner, vm.Owner)
		require.Equal(t, call.InstDef.GetName(), vm.Name)
		require.Equal(t, vm.Name, it.GetInstanceCalls()[i].Name)
		require.False(t, vm.RequireWorkerVolume)
		require.Equal(t, api.MIGRATIONSTATUS_WAITING, q.MigrationStatus)
		require.Equal(t, migration.IMPORTSTAGE_BACKGROUND, q.ImportStage)
		require.Equal(t, "Target instance creation was interrupted by a restart of the daemon; creating it again", q.MigrationStatusMessage)
	}

	require.Equal(t, "night", *f.entry(t, f.vm1).GetWindowName())
	require.Empty(t, d.strandedCreations)
}

func TestStrandedCreationRead(t *testing.T) {
	f, it := newCreationFixture(t)
	d := f.d
	ctx := t.Context()
	probe := &recoveryQueue{QueueService: d.queue, readErr: boom.Error}
	d.queue = probe
	_, err := probe.QueueService.UpdateStatusByUUID(ctx, f.vm1, api.MIGRATIONSTATUS_WAITING, "queued", migration.IMPORTSTAGE_BACKGROUND, nil)
	require.NoError(t, err)
	require.ErrorIs(t, d.beginImports(ctx, true), boom.Error)
	require.Contains(t, d.strandedCreations, f.vm1)
	require.Zero(t, probe.writes)

	probe.readErr = nil
	_, err = d.queue.UpdateStatusByUUID(ctx, f.vm1, api.MIGRATIONSTATUS_CANCELED, "canceled", migration.IMPORTSTAGE_FINAL, nil)
	require.NoError(t, err)
	d.strandedCreations[uuid.New()] = struct{}{}
	require.NoError(t, d.reconcileStrandedCreations(ctx, true))
	require.Empty(t, d.strandedCreations)
	require.Empty(t, it.ConnectCalls())
	require.Equal(t, api.MIGRATIONSTATUS_CANCELED, f.entry(t, f.vm1).MigrationStatus)
	require.Equal(t, 1, probe.writes)
}

func TestStrandedCreationRefusal(t *testing.T) {
	const prefix = "Recovery of an interrupted target creation refused: "
	for _, tc := range []struct {
		name     string
		testing  bool
		invalid  bool
		detached bool
	}{
		{name: "testing", testing: true},
		{name: "invalid owner", invalid: true},
		{name: "foreign VM"},
		{name: "foreign attached volume"},
		{name: "missing dependent volume"},
		{name: "foreign unattached volume", detached: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, it := newCreationFixture(t)
			d := f.d
			ctx := t.Context()
			refused := fmt.Errorf("%s: %w", tc.name, target.ErrOwnershipRefused)
			want := prefix + refused.Error()
			stage := migration.IMPORTSTAGE_FINAL
			original := d.queue
			switch {
			case tc.testing:
				want = prefix + "target cleanup disabled in testing mode"
				stage = migration.IMPORTSTAGE_BACKGROUND
			case tc.invalid:
				q := *f.entry(t, f.vm1)
				q.SecretToken = uuid.Nil
				_, err := q.OwnerID()
				require.Error(t, err)
				want = prefix + err.Error()
				d.queue = workerLogsQueue{QueueService: d.queue, entry: q}
			case tc.detached:
				it.CleanupCreationVolumesFunc = func(context.Context, migration.Instance, api.Placement, target.Owner, string) error {
					return refused
				}

			default:
				it.CleanupVMFunc = func(context.Context, string, target.Owner, bool) error { return refused }
			}

			if tc.testing || tc.invalid {
				target.NewTarget = func(api.Target) (target.Target, error) {
					t.Fatal("unexpected target access")
					return nil, boom.Error
				}
			}

			require.NoError(t, d.reconcileStrandedCreations(ctx, !tc.testing))
			d.queue = original
			q := f.entry(t, f.vm1)
			require.Equal(t, api.MIGRATIONSTATUS_ERROR, q.MigrationStatus)
			require.Equal(t, stage, q.ImportStage)
			require.Equal(t, want, q.MigrationStatusMessage)
			require.Equal(t, "night", *q.GetWindowName())
			require.Empty(t, d.strandedCreations)
			if !tc.detached {
				require.Empty(t, it.CleanupCreationVolumesCalls())
			}
		})
	}
}

func TestStrandedCreationRetry(t *testing.T) {
	for _, step := range []string{"connect", "read", "cleanup", "volumes"} {
		t.Run(step, func(t *testing.T) {
			f, it := newCreationFixture(t)
			d := f.d
			ctx := t.Context()
			probe := &recoveryQueue{QueueService: d.queue}
			d.queue = probe
			failure := errors.New(step)
			switch step {
			case "connect":
				it.ConnectFunc = func(context.Context) error { return failure }
			case "read":
				it.GetInstanceFunc = func(string) (*incusAPI.Instance, string, error) {
					return nil, "", failure
				}

			case "cleanup":
				it.CleanupVMFunc = func(context.Context, string, target.Owner, bool) error { return failure }
			case "volumes":
				it.CleanupCreationVolumesFunc = func(context.Context, migration.Instance, api.Placement, target.Owner, string) error {
					return failure
				}
			}

			for range 2 {
				require.NoError(t, d.reconcileStrandedCreations(ctx, true))
				q := f.entry(t, f.vm1)
				require.Equal(t, api.MIGRATIONSTATUS_CREATING, q.MigrationStatus)
				require.Equal(t, migration.IMPORTSTAGE_FINAL, q.ImportStage)
				require.Equal(t, "night", *q.GetWindowName())
				require.Equal(t, "Recovery of an interrupted target creation failed, retrying: "+step, q.MigrationStatusMessage)
				require.Contains(t, d.strandedCreations, f.vm1)
			}

			require.Equal(t, 1, probe.writes)
			require.Len(t, it.ConnectCalls(), 2)
			if step != "volumes" {
				require.Empty(t, it.CleanupCreationVolumesCalls())
			}

			failure = nil
			it.GetInstanceFunc = func(string) (*incusAPI.Instance, string, error) {
				return nil, "", incusAPI.StatusErrorf(http.StatusNotFound, "gone")
			}

			before := len(it.CleanupVMCalls())
			require.NoError(t, d.reconcileStrandedCreations(ctx, true))
			require.Len(t, it.CleanupVMCalls(), before)
			calls := it.CleanupCreationVolumesCalls()
			require.NotEmpty(t, calls)
			require.Empty(t, calls[len(calls)-1].Location)
			require.Equal(t, 2, probe.writes)
			require.Empty(t, d.strandedCreations)
			require.Equal(t, api.MIGRATIONSTATUS_WAITING, f.entry(t, f.vm1).MigrationStatus)
		})
	}
}

func TestStrandedCreationWriteFailure(t *testing.T) {
	for _, status := range []api.MigrationStatusType{api.MIGRATIONSTATUS_WAITING, api.MIGRATIONSTATUS_ERROR} {
		t.Run(string(status), func(t *testing.T) {
			f, it := newCreationFixture(t)
			ctx := t.Context()
			d := f.d
			probe := &recoveryQueue{QueueService: d.queue, failWrite: f.vm1}
			d.queue = probe
			var logs bytes.Buffer
			orig := slog.Default()
			t.Cleanup(func() { slog.SetDefault(orig) })
			slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
			if status == api.MIGRATIONSTATUS_ERROR {
				it.CleanupVMFunc = func(context.Context, string, target.Owner, bool) error {
					return target.ErrOwnershipRefused
				}
			}

			require.NoError(t, d.reconcileStrandedCreations(ctx, true))
			require.Contains(t, logs.String(), f.vm1.String())
			require.Contains(t, logs.String(), string(status))
			require.Contains(t, logs.String(), boom.Error.Error())
			require.Equal(t, api.MIGRATIONSTATUS_CREATING, f.entry(t, f.vm1).MigrationStatus)
			require.Contains(t, d.strandedCreations, f.vm1)

			if status == api.MIGRATIONSTATUS_WAITING {
				it.GetInstanceFunc = func(string) (*incusAPI.Instance, string, error) {
					return nil, "", incusAPI.StatusErrorf(http.StatusNotFound, "gone")
				}
			}

			probe.failWrite = uuid.Nil
			require.NoError(t, d.reconcileStrandedCreations(ctx, true))
			require.Equal(t, 2, probe.writes)
			require.Equal(t, status, f.entry(t, f.vm1).MigrationStatus)
			require.Empty(t, d.strandedCreations)
			if status == api.MIGRATIONSTATUS_WAITING {
				require.Len(t, it.CleanupVMCalls(), 1)
				require.Len(t, it.CleanupCreationVolumesCalls(), 2)
			}
		})
	}
}

func TestWorkerAbsentVMRecovery(t *testing.T) {
	for _, path := range []string{"stranded", "deadline"} {
		t.Run(path, func(t *testing.T) {
			f, it := newCreationFixture(t)
			q := *f.entry(t, f.vm1)
			owner, err := target.OwnerOf(q)
			require.NoError(t, err)
			inst := migration.Instance{UUID: q.InstanceUUID}
			inst.Properties.Name = "vm"
			vol := target.OwnedVolume{Pool: "data", Location: "member", Name: "vm-disk2"}
			remaining := []target.OwnedVolume{vol}
			var calls []string
			var validationErr, listErr, deleteErr error
			it.GetInstanceFunc = func(name string) (*incusAPI.Instance, string, error) {
				require.Equal(t, inst.GetName(), name)
				return nil, "", incusAPI.StatusErrorf(http.StatusNotFound, "gone")
			}

			it.FindOwnedVolumesFunc = func(ctx context.Context, got target.Owner) ([]target.OwnedVolume, error) {
				require.NoError(t, ctx.Err())
				require.Equal(t, owner, got)
				calls = append(calls, "find")
				return remaining, listErr
			}

			it.DeleteOwnedVolumeFunc = func(ctx context.Context, got target.Owner, v target.OwnedVolume) error {
				require.NoError(t, ctx.Err())
				require.Equal(t, owner, got)
				require.Equal(t, vol, v)
				calls = append(calls, "delete")
				if deleteErr == nil {
					remaining = nil
				}

				return deleteErr
			}

			it.CleanupCreationVolumesFunc = func(_ context.Context, _ migration.Instance, _ api.Placement, got target.Owner, location string) error {
				require.Equal(t, owner, got)
				require.Empty(t, location)
				calls = append(calls, "creation")
				return nil
			}

			validate := func() error {
				calls = append(calls, "validate")
				return validationErr
			}

			commit := func() { calls = append(calls, "commit") }
			update := func(status api.MigrationStatusType, _ string, stage migration.ImportStage, window *string) error {
				require.Equal(t, api.MIGRATIONSTATUS_WAITING, status)
				require.Equal(t, migration.IMPORTSTAGE_BACKGROUND, stage)
				require.Nil(t, window)
				calls = append(calls, "rewind")
				return nil
			}

			run := func(want error, actions ...string) {
				t.Helper()
				calls = nil
				var err error
				if path == "stranded" {
					err = cleanupStrandedCreation(t.Context(), migration.Target{Name: q.Placement.TargetName}, inst, q.Placement, owner)
				} else {
					q.MigrationStatus = api.MIGRATIONSTATUS_POST_IMPORT
					err = resetDeadlineTarget(t.Context(), it, inst, q, slog.Default(), validate, commit, update)
				}

				require.ErrorIs(t, err, want)
				require.Equal(t, actions, calls)
				require.Empty(t, it.CleanupVMCalls())
			}

			if path == "deadline" {
				validationErr = errDeadlineChanged
				run(validationErr, "commit", "validate")
				validationErr = nil
				listErr = target.ErrInspectionIncomplete
				run(listErr, "commit", "validate", "find")
				listErr = nil
				deleteErr = errors.New("busy")
				run(deleteErr, "commit", "validate", "find", "delete")
				deleteErr = nil
				run(nil, "commit", "validate", "find", "delete", "creation", "rewind")
				run(nil, "commit", "validate", "find", "creation", "rewind")
				return
			}

			listErr = target.ErrInspectionIncomplete
			run(listErr, "find")
			listErr = nil
			deleteErr = errors.New("busy")
			run(deleteErr, "find", "delete")
			deleteErr = nil
			run(nil, "find", "delete", "creation")
			run(nil, "find", "creation")
		})
	}
}

func TestMigration_beginImports(t *testing.T) {
	defaultTargetEndpoint := func(api.Target) (migration.TargetEndpoint, error) {
		return &mock.TargetEndpointMock{
			DisconnectFunc:             func(context.Context) error { return nil },
			ConnectFunc:                func(ctx context.Context) error { return nil },
			IsWaitingForOIDCTokensFunc: func() bool { return false },
			DoBasicConnectivityCheckFunc: func() (api.ExternalConnectivityStatus, *x509.Certificate) {
				return api.EXTERNALCONNECTIVITYSTATUS_OK, nil
			},
		}, nil
	}

	defaultSourceEndpointFunc := func(api.Source) (migration.SourceEndpoint, error) {
		return &mock.SourceEndpointMock{
			ConnectFunc: func(ctx context.Context) error { return nil },
			DoBasicConnectivityCheckFunc: func() (api.ExternalConnectivityStatus, *x509.Certificate) {
				return api.EXTERNALCONNECTIVITYSTATUS_OK, nil
			},
		}, nil
	}

	// just a convenience to reduce line length.
	type setMap map[string][]string
	netMap := func(set setMap) map[string][]incusAPI.Network {
		netPlacement := map[string][]incusAPI.Network{}
		for p, n := range set {
			if netPlacement[p] == nil {
				netPlacement[p] = []incusAPI.Network{}
			}

			for _, name := range n {
				netPlacement[p] = append(netPlacement[p], incusAPI.Network{Name: name, Managed: true})
			}
		}

		return netPlacement
	}

	uuids := uuidCache{}
	type testCase struct {
		name              string
		batchCount        int
		instances         migration.Instances
		initialPlacements map[uuid.UUID]api.Placement

		targetDetails []target.IncusDetails

		// extraTargets are registered, but their details cannot be read.
		extraTargets []string

		rerunScriptlet bool
		checkOwnedPass bool

		scriptlet string

		// dbProbe checks that the placement scriptlet runs while no transaction holds the database connection.
		dbProbe bool

		// duringScriptlet, if set, runs while the placement scriptlet runs.
		duringScriptlet func(t *testing.T, d *Daemon)

		// unverified holds the instances whose disks still need the background import verification. The test source
		// cannot verify them.
		unverified []string

		concurrentCreations     int
		restart                 bool
		diskLibrary             api.DiskLibrary
		hasVMwareSDK            bool
		hasWindowsDriversArches []string
		hasFortigateImageArches []string
		hasWorker               bool
		hasWorkerVolume         bool
		hasLegacyWorkerVolume   bool
		digestOverride          func(*sys.OS, string) ([sha256.Size]byte, error)
		checkImports            bool
		wantImports             int
		otherArch               string
		resultBatchStates       map[string]api.BatchStatusType
		assertErr               require.ErrorAssertionFunc

		backupCreateErr   error
		backupErrByTarget map[string]error

		// workerVolumeOn lists the targets that already hold the worker volume, in addition to hasWorkerVolume.
		workerVolumeOn []string
		vmStartErr     map[string]error

		ranCleanup           bool
		resultMigrationState map[uuid.UUID]api.MigrationStatusType
		resultBatchState     api.BatchStatusType

		// resultBatchMessage, if set, is the status message of every batch after the pass.
		resultBatchMessage string
	}

	withFourBatches := func(tc testCase, want api.MigrationStatusType) testCase {
		tc.batchCount = 4
		tc.initialPlacements = make(map[uuid.UUID]api.Placement, tc.batchCount)
		tc.resultMigrationState = make(map[uuid.UUID]api.MigrationStatusType, tc.batchCount)
		for n := 1; n <= tc.batchCount; n++ {
			name := fmt.Sprintf("vm%d", n)
			ip := fmt.Sprintf("10.0.0.%d", 10+n)
			inst := uuids.newTestInstance(name, map[int]bool{1: true}, map[int]string{1: ip}, api.OSTYPE_LINUX, false)
			tc.instances = append(tc.instances, inst)
			tc.initialPlacements[inst.UUID] = api.Placement{
				TargetName:    "tgt",
				TargetProject: "project1",
				StoragePools:  map[string]string{name + "_disk_1": fmt.Sprintf("pool%d", n)},
				Networks:      map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}},
			}

			tc.resultMigrationState[inst.UUID] = want
		}

		return tc
	}

	cases := []testCase{
		{
			name:           "2 vms (1 disk, 1 nic), initial placement",
			checkOwnedPass: true,
			instances: migration.Instances{
				uuids.newTestInstance("vm1", map[int]bool{1: true}, map[int]string{1: "10.0.0.10"}, api.OSTYPE_LINUX, false),
				uuids.newTestInstance("vm2", map[int]bool{1: true}, map[int]string{1: "10.0.0.11"}, api.OSTYPE_LINUX, false),
			},

			initialPlacements: map[uuid.UUID]api.Placement{
				uuids["vm1"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm1_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
				uuids["vm2"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm2_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
			},

			targetDetails: []target.IncusDetails{
				{Name: "tgt", Projects: []string{"project1"}, StoragePools: []string{"pool1"}, NetworksByProject: netMap(setMap{"project1": {"net1"}}), InstancesByProject: setMap{"project1": {}}},
			},

			hasVMwareSDK:    true,
			hasWorker:       true,
			hasWorkerVolume: false,
			rerunScriptlet:  false,

			resultMigrationState: map[uuid.UUID]api.MigrationStatusType{uuids["vm1"]: api.MIGRATIONSTATUS_IDLE, uuids["vm2"]: api.MIGRATIONSTATUS_IDLE},
			resultBatchState:     api.BATCHSTATUS_RUNNING,
			assertErr:            require.NoError,
		},
		{
			// #30: a registered target that no entry uses is not contacted, so its failure stops nothing.
			name: "an unreachable target that no entry uses does not stop imports",
			instances: migration.Instances{
				uuids.newTestInstance("vm1", map[int]bool{1: true}, map[int]string{1: "10.0.0.10"}, api.OSTYPE_LINUX, false),
				uuids.newTestInstance("vm2", map[int]bool{1: true}, map[int]string{1: "10.0.0.11"}, api.OSTYPE_LINUX, false),
			},

			initialPlacements: map[uuid.UUID]api.Placement{
				uuids["vm1"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm1_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
				uuids["vm2"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm2_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
			},

			targetDetails: []target.IncusDetails{
				{Name: "tgt", Projects: []string{"project1"}, StoragePools: []string{"pool1"}, NetworksByProject: netMap(setMap{"project1": {"net1"}}), InstancesByProject: setMap{"project1": {}}},
			},
			extraTargets: []string{"down"},

			hasVMwareSDK:    true,
			hasWorker:       true,
			hasWorkerVolume: false,

			resultMigrationState: map[uuid.UUID]api.MigrationStatusType{uuids["vm1"]: api.MIGRATIONSTATUS_IDLE, uuids["vm2"]: api.MIGRATIONSTATUS_IDLE},
			resultBatchState:     api.BATCHSTATUS_RUNNING,
			assertErr:            require.NoError,
		},
		{
			// #30: an unreachable target blocks only its own entries; the batch and its other entries go on.
			name: "a mixed-target batch with an unreachable target blocks only that target's entries",
			instances: migration.Instances{
				uuids.newTestInstance("vm1", map[int]bool{1: true}, map[int]string{1: "10.0.0.10"}, api.OSTYPE_LINUX, false),
				uuids.newTestInstance("vm2", map[int]bool{1: true}, map[int]string{1: "10.0.0.11"}, api.OSTYPE_LINUX, false),
			},

			initialPlacements: map[uuid.UUID]api.Placement{
				uuids["vm1"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm1_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
				uuids["vm2"]: {TargetName: "down", TargetProject: "project1", StoragePools: map[string]string{"vm2_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
			},

			targetDetails: []target.IncusDetails{
				{Name: "tgt", Projects: []string{"project1"}, StoragePools: []string{"pool1"}, NetworksByProject: netMap(setMap{"project1": {"net1"}}), InstancesByProject: setMap{"project1": {}}},
			},
			extraTargets: []string{"down"},

			hasVMwareSDK:    true,
			hasWorker:       true,
			hasWorkerVolume: false,

			resultMigrationState: map[uuid.UUID]api.MigrationStatusType{uuids["vm1"]: api.MIGRATIONSTATUS_IDLE, uuids["vm2"]: api.MIGRATIONSTATUS_BLOCKED},
			resultBatchState:     api.BATCHSTATUS_RUNNING,
			assertErr:            require.NoError,
		},
		{
			// A worker volume error on one target of a mixed-target batch blocks only that target's entries.
			name: "a mixed-target batch with a worker volume error on one target blocks only that target's entries",
			instances: migration.Instances{
				uuids.newTestInstance("vm1", map[int]bool{1: true}, map[int]string{1: "10.0.0.10"}, api.OSTYPE_LINUX, false),
				uuids.newTestInstance("vm2", map[int]bool{1: true}, map[int]string{1: "10.0.0.11"}, api.OSTYPE_LINUX, false),
			},

			initialPlacements: map[uuid.UUID]api.Placement{
				uuids["vm1"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm1_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
				uuids["vm2"]: {TargetName: "tgt2", TargetProject: "project1", StoragePools: map[string]string{"vm2_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
			},

			targetDetails: []target.IncusDetails{
				{Name: "tgt", Projects: []string{"project1"}, StoragePools: []string{"pool1"}, NetworksByProject: netMap(setMap{"project1": {"net1"}}), InstancesByProject: setMap{"project1": {}}},
				{Name: "tgt2", Projects: []string{"project1"}, StoragePools: []string{"pool1"}, NetworksByProject: netMap(setMap{"project1": {"net1"}}), InstancesByProject: setMap{"project1": {}}},
			},

			hasVMwareSDK:      true,
			hasWorker:         true,
			hasWorkerVolume:   false,
			backupErrByTarget: map[string]error{"tgt2": boom.Error},
			// tgt holds the worker volume, so only the failed upload to tgt2 writes a progress message.
			workerVolumeOn: []string{"tgt"},

			resultMigrationState: map[uuid.UUID]api.MigrationStatusType{uuids["vm1"]: api.MIGRATIONSTATUS_IDLE, uuids["vm2"]: api.MIGRATIONSTATUS_BLOCKED},
			resultBatchState:     api.BATCHSTATUS_RUNNING,
			// The failed upload of tgt2 leaves no progress message on the batch, which goes on.
			resultBatchMessage: string(api.BATCHSTATUS_RUNNING),
			assertErr:          require.NoError,
		},
		{
			name: "2 vms, default profile has no NIC and no migration network matches",
			instances: migration.Instances{
				uuids.newTestInstance("vm1", map[int]bool{1: true}, map[int]string{1: "10.0.0.10"}, api.OSTYPE_LINUX, false),
				uuids.newTestInstance("vm2", map[int]bool{1: true}, map[int]string{1: "10.0.0.11"}, api.OSTYPE_LINUX, false),
			},

			initialPlacements: map[uuid.UUID]api.Placement{
				uuids["vm1"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm1_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
				uuids["vm2"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm2_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
			},

			targetDetails: []target.IncusDetails{
				{
					Name:                    "tgt",
					Projects:                []string{"project1"},
					StoragePools:            []string{"pool1"},
					NetworksByProject:       netMap(setMap{"project1": {"net1"}}),
					InstancesByProject:      setMap{"project1": {}},
					DefaultProfileByProject: map[string]target.DefaultProfileResult{"project1": {HasNIC: false}},
				},
			},

			hasVMwareSDK: true,
			hasWorker:    true,

			resultMigrationState: map[uuid.UUID]api.MigrationStatusType{uuids["vm1"]: api.MIGRATIONSTATUS_BLOCKED, uuids["vm2"]: api.MIGRATIONSTATUS_BLOCKED},
			resultBatchState:     api.BATCHSTATUS_RUNNING,
			assertErr:            require.NoError,
		},
		{
			name: "1 vm (1 disk, 2 nics), stored placement misses the second NIC",
			instances: migration.Instances{
				uuids.newTestInstance("vm1", map[int]bool{1: true}, map[int]string{1: "10.0.0.10", 2: "10.0.0.11"}, api.OSTYPE_LINUX, false),
			},

			initialPlacements: map[uuid.UUID]api.Placement{
				uuids["vm1"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm1_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
			},

			targetDetails: []target.IncusDetails{
				{
					Name:                    "tgt",
					Projects:                []string{"project1"},
					StoragePools:            []string{"pool1"},
					NetworksByProject:       netMap(setMap{"project1": {"net1"}}),
					InstancesByProject:      setMap{"project1": {}},
					DefaultProfileByProject: map[string]target.DefaultProfileResult{"project1": {HasNIC: true}},
				},
			},

			hasVMwareSDK:   true,
			hasWorker:      true,
			rerunScriptlet: false,

			resultMigrationState: map[uuid.UUID]api.MigrationStatusType{uuids["vm1"]: api.MIGRATIONSTATUS_BLOCKED},
			resultBatchState:     api.BATCHSTATUS_RUNNING,
			assertErr:            require.NoError,
		},
		{
			name: "2 vms (1 disk, 1 nic), initial placement, limit concurrency to 1",
			instances: migration.Instances{
				uuids.newTestInstance("vm1", map[int]bool{1: true}, map[int]string{1: "10.0.0.10"}, api.OSTYPE_LINUX, false),
				uuids.newTestInstance("vm2", map[int]bool{1: true}, map[int]string{1: "10.0.0.11"}, api.OSTYPE_LINUX, false),
			},

			initialPlacements: map[uuid.UUID]api.Placement{
				uuids["vm1"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm1_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
				uuids["vm2"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm2_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
			},

			targetDetails: []target.IncusDetails{
				{Name: "tgt", Projects: []string{"project1"}, StoragePools: []string{"pool1"}, NetworksByProject: netMap(setMap{"project1": {"net1"}}), InstancesByProject: setMap{"project1": {}}},
			},

			hasVMwareSDK:    true,
			hasWorker:       true,
			hasWorkerVolume: false,
			rerunScriptlet:  false,

			concurrentCreations: 1,
			resultBatchState:    api.BATCHSTATUS_RUNNING,
			assertErr:           require.NoError,
		},
		{
			name: "2 vms (1 disk, 1 nic), initial placement, with pre-existing worker",
			instances: migration.Instances{
				uuids.newTestInstance("vm1", map[int]bool{1: true}, map[int]string{1: "10.0.0.10"}, api.OSTYPE_LINUX, false),
				uuids.newTestInstance("vm2", map[int]bool{1: true}, map[int]string{1: "10.0.0.11"}, api.OSTYPE_LINUX, false),
			},

			initialPlacements: map[uuid.UUID]api.Placement{
				uuids["vm1"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm1_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
				uuids["vm2"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm2_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
			},

			targetDetails: []target.IncusDetails{
				{Name: "tgt", Projects: []string{"project1"}, StoragePools: []string{"pool1"}, NetworksByProject: netMap(setMap{"project1": {"net1"}}), InstancesByProject: setMap{"project1": {}}},
			},

			hasVMwareSDK:    true, // We still validate that the VIX tarball must exist.
			hasWorker:       true,
			hasWorkerVolume: true,
			rerunScriptlet:  false,

			backupCreateErr: boom.Error, // This shouldn't trigger since the whole block is skipped.

			resultMigrationState: map[uuid.UUID]api.MigrationStatusType{uuids["vm1"]: api.MIGRATIONSTATUS_IDLE, uuids["vm2"]: api.MIGRATIONSTATUS_IDLE},
			resultBatchState:     api.BATCHSTATUS_RUNNING,
			assertErr:            require.NoError,
		},
		{
			name: "2 vms (1 disk, 1 nic), initial placement, with pre-existing worker, but no worker files",
			instances: migration.Instances{
				uuids.newTestInstance("vm1", map[int]bool{1: true}, map[int]string{1: "10.0.0.10"}, api.OSTYPE_LINUX, false),
				uuids.newTestInstance("vm2", map[int]bool{1: true}, map[int]string{1: "10.0.0.11"}, api.OSTYPE_LINUX, false),
			},

			initialPlacements: map[uuid.UUID]api.Placement{
				uuids["vm1"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm1_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
				uuids["vm2"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm2_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
			},

			targetDetails: []target.IncusDetails{
				{Name: "tgt", Projects: []string{"project1"}, StoragePools: []string{"pool1"}, NetworksByProject: netMap(setMap{"project1": {"net1"}}), InstancesByProject: setMap{"project1": {}}},
			},

			hasVMwareSDK:    true, // We still validate that the VIX tarball must exist.
			hasWorker:       false,
			hasWorkerVolume: true,
			rerunScriptlet:  false,

			backupCreateErr: boom.Error, // This shouldn't trigger since the whole block is skipped.

			resultMigrationState: map[uuid.UUID]api.MigrationStatusType{uuids["vm1"]: api.MIGRATIONSTATUS_BLOCKED, uuids["vm2"]: api.MIGRATIONSTATUS_BLOCKED},
			resultBatchState:     api.BATCHSTATUS_RUNNING,
			assertErr:            require.NoError,
		},
		{
			name: "2 vms (1 disk, 1 nic), initial placement (windows VMs)",
			instances: migration.Instances{
				uuids.newTestInstance("vm1", map[int]bool{1: true}, map[int]string{1: "10.0.0.10"}, api.OSTYPE_WINDOWS, false),
				uuids.newTestInstance("vm2", map[int]bool{1: true}, map[int]string{1: "10.0.0.11"}, api.OSTYPE_WINDOWS, false),
			},

			initialPlacements: map[uuid.UUID]api.Placement{
				uuids["vm1"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm1_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
				uuids["vm2"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm2_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
			},

			targetDetails: []target.IncusDetails{
				{Name: "tgt", Projects: []string{"project1"}, StoragePools: []string{"pool1"}, NetworksByProject: netMap(setMap{"project1": {"net1"}}), InstancesByProject: setMap{"project1": {}}},
			},

			hasVMwareSDK:            true,
			hasWindowsDriversArches: []string{"x86_64"},
			hasWorker:               true,
			hasWorkerVolume:         false,
			rerunScriptlet:          false,

			resultMigrationState: map[uuid.UUID]api.MigrationStatusType{uuids["vm1"]: api.MIGRATIONSTATUS_IDLE, uuids["vm2"]: api.MIGRATIONSTATUS_IDLE},
			resultBatchState:     api.BATCHSTATUS_RUNNING,
			assertErr:            require.NoError,
		},
		{
			name: "2 vms (1 disk, 1 nic), initial placement (fortigate VMs)",
			instances: migration.Instances{
				uuids.newTestInstance("vm1", map[int]bool{1: true}, map[int]string{1: "10.0.0.10"}, api.OSTYPE_FORTIGATE, false),
				uuids.newTestInstance("vm2", map[int]bool{1: true}, map[int]string{1: "10.0.0.11"}, api.OSTYPE_FORTIGATE, false),
			},

			initialPlacements: map[uuid.UUID]api.Placement{
				uuids["vm1"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm1_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
				uuids["vm2"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm2_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
			},

			targetDetails: []target.IncusDetails{
				{Name: "tgt", Projects: []string{"project1"}, StoragePools: []string{"pool1"}, NetworksByProject: netMap(setMap{"project1": {"net1"}}), InstancesByProject: setMap{"project1": {}}},
			},

			hasVMwareSDK:            true,
			hasFortigateImageArches: []string{"x86_64"},
			hasWorker:               true,
			hasWorkerVolume:         false,
			rerunScriptlet:          false,

			resultMigrationState: map[uuid.UUID]api.MigrationStatusType{uuids["vm1"]: api.MIGRATIONSTATUS_IDLE, uuids["vm2"]: api.MIGRATIONSTATUS_IDLE},
			resultBatchState:     api.BATCHSTATUS_RUNNING,
			assertErr:            require.NoError,
		},
		{
			name: "2 vms (1 disk, 1 nic), initial placement with missing network on 1 vm",
			instances: migration.Instances{
				uuids.newTestInstance("vm1", map[int]bool{1: true}, map[int]string{1: "10.0.0.10"}, api.OSTYPE_LINUX, false),
				uuids.newTestInstance("vm2", map[int]bool{1: true}, map[int]string{}, api.OSTYPE_LINUX, true), // Ignore restrictions so VM is not blocked
			},

			initialPlacements: map[uuid.UUID]api.Placement{
				uuids["vm1"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm1_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
				uuids["vm2"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm2_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
			},

			targetDetails: []target.IncusDetails{
				{Name: "tgt", Projects: []string{"project1"}, StoragePools: []string{"pool1"}, NetworksByProject: netMap(setMap{"project1": {"net1"}}), InstancesByProject: setMap{"project1": {}}},
			},

			hasVMwareSDK:    true,
			hasWorker:       true,
			hasWorkerVolume: false,
			rerunScriptlet:  false,

			resultMigrationState: map[uuid.UUID]api.MigrationStatusType{uuids["vm1"]: api.MIGRATIONSTATUS_IDLE, uuids["vm2"]: api.MIGRATIONSTATUS_IDLE},
			resultBatchState:     api.BATCHSTATUS_RUNNING,
			assertErr:            require.NoError,
		},
		{
			name: "2 vms (1 disk, 1 nic), initial placement to different targets",
			instances: migration.Instances{
				uuids.newTestInstance("vm1", map[int]bool{1: true}, map[int]string{1: "10.0.0.10"}, api.OSTYPE_LINUX, false),
				uuids.newTestInstance("vm2", map[int]bool{1: true}, map[int]string{1: "10.0.0.11"}, api.OSTYPE_LINUX, false),
			},

			initialPlacements: map[uuid.UUID]api.Placement{
				uuids["vm1"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm1_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
				uuids["vm2"]: {TargetName: "tgt2", TargetProject: "project2", StoragePools: map[string]string{"vm2_disk_1": "pool2"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net2", NICType: api.INCUSNICTYPE_MANAGED}}},
			},

			targetDetails: []target.IncusDetails{
				{Name: "tgt", Projects: []string{"project1"}, StoragePools: []string{"pool1"}, NetworksByProject: netMap(setMap{"project1": {"net1"}}), InstancesByProject: setMap{"project1": {}}},
				{Name: "tgt2", Projects: []string{"project2"}, StoragePools: []string{"pool2"}, NetworksByProject: netMap(setMap{"project2": {"net2"}}), InstancesByProject: setMap{"project2": {}}},
			},

			hasVMwareSDK:    true,
			hasWorker:       true,
			hasWorkerVolume: false,
			rerunScriptlet:  false,

			resultMigrationState: map[uuid.UUID]api.MigrationStatusType{uuids["vm1"]: api.MIGRATIONSTATUS_IDLE, uuids["vm2"]: api.MIGRATIONSTATUS_IDLE},
			resultBatchState:     api.BATCHSTATUS_RUNNING,
			assertErr:            require.NoError,
		},
		{
			name: "2 vms (1 disk, 1 nic), rerun placement with no scriptlet",
			instances: migration.Instances{
				uuids.newTestInstance("vm1", map[int]bool{1: true}, map[int]string{1: "10.0.0.10"}, api.OSTYPE_LINUX, false),
				uuids.newTestInstance("vm2", map[int]bool{1: true}, map[int]string{1: "10.0.0.11"}, api.OSTYPE_LINUX, false),
			},

			initialPlacements: map[uuid.UUID]api.Placement{
				uuids["vm1"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm1_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
				uuids["vm2"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm2_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
			},

			targetDetails: []target.IncusDetails{
				// Since there's no scriptlet to run, the batch defaults will be used.
				{Name: "default", Projects: []string{"default"}, StoragePools: []string{"default"}, NetworksByProject: netMap(setMap{"default": {"network_1"}}), InstancesByProject: setMap{"default": {}}},
			},

			hasVMwareSDK:    true,
			hasWorker:       true,
			hasWorkerVolume: false,
			rerunScriptlet:  true,

			resultMigrationState: map[uuid.UUID]api.MigrationStatusType{uuids["vm1"]: api.MIGRATIONSTATUS_IDLE, uuids["vm2"]: api.MIGRATIONSTATUS_IDLE},
			resultBatchState:     api.BATCHSTATUS_RUNNING,
			assertErr:            require.NoError,
		},
		{
			name: "2 vms (1 disk, 1 nic), rerun placement with scriptlet",
			instances: migration.Instances{
				uuids.newTestInstance("vm1", map[int]bool{1: true}, map[int]string{1: "10.0.0.10"}, api.OSTYPE_LINUX, false),
				uuids.newTestInstance("vm2", map[int]bool{1: true}, map[int]string{1: "10.0.0.11"}, api.OSTYPE_LINUX, false),
			},

			initialPlacements: map[uuid.UUID]api.Placement{
				uuids["vm1"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm1_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
				uuids["vm2"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm2_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
			},

			targetDetails: []target.IncusDetails{
				{Name: "tgt2", Projects: []string{"project2"}, StoragePools: []string{"pool2"}, NetworksByProject: netMap(setMap{"project2": {"net2"}}), InstancesByProject: setMap{"project2": {}}},
			},

			scriptlet: `
def placement(instance, batch):
	set_target('tgt2')
	set_project('project2')
	set_pool('{}_disk_1'.format(instance.name), 'pool2')
	set_network('00:00:00:00:00:01', 'net2', 'managed', '')`,

			hasVMwareSDK:    true,
			hasWorker:       true,
			hasWorkerVolume: false,
			rerunScriptlet:  true,

			resultMigrationState: map[uuid.UUID]api.MigrationStatusType{uuids["vm1"]: api.MIGRATIONSTATUS_IDLE, uuids["vm2"]: api.MIGRATIONSTATUS_IDLE},
			resultBatchState:     api.BATCHSTATUS_RUNNING,
			assertErr:            require.NoError,
		},
		{
			// #238: the rerun of the placement scriptlet holds no transaction.
			name: "rerun placement with scriptlet holds no transaction",
			instances: migration.Instances{
				uuids.newTestInstance("vm1", map[int]bool{1: true}, map[int]string{1: "10.0.0.10"}, api.OSTYPE_LINUX, false),
				uuids.newTestInstance("vm2", map[int]bool{1: true}, map[int]string{1: "10.0.0.11"}, api.OSTYPE_LINUX, false),
			},

			initialPlacements: map[uuid.UUID]api.Placement{
				uuids["vm1"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm1_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
				uuids["vm2"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm2_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
			},

			targetDetails: []target.IncusDetails{
				{Name: "tgt2", Projects: []string{"project2"}, StoragePools: []string{"pool2"}, NetworksByProject: netMap(setMap{"project2": {"net2"}}), InstancesByProject: setMap{"project2": {}}},
			},

			scriptlet: `
def placement(instance, batch):
	log_info('db-probe')
	set_target('tgt2')
	set_project('project2')
	set_pool('{}_disk_1'.format(instance.name), 'pool2')
	set_network('00:00:00:00:00:01', 'net2', 'managed', '')`,

			hasVMwareSDK:    true,
			hasWorker:       true,
			hasWorkerVolume: false,
			rerunScriptlet:  true,
			dbProbe:         true,

			resultMigrationState: map[uuid.UUID]api.MigrationStatusType{uuids["vm1"]: api.MIGRATIONSTATUS_IDLE, uuids["vm2"]: api.MIGRATIONSTATUS_IDLE},
			resultBatchState:     api.BATCHSTATUS_RUNNING,
			assertErr:            require.NoError,
		},
		{
			// An entry that changes while the scriptlet runs keeps the change: the placement pass writes nothing for it,
			// also when its scriptlet fails and the pass would block it.
			name: "an entry canceled while the scriptlet runs stays canceled",
			instances: migration.Instances{
				uuids.newTestInstance("vm1", map[int]bool{1: true}, map[int]string{1: "10.0.0.10"}, api.OSTYPE_LINUX, false),
				uuids.newTestInstance("vm2", map[int]bool{1: true}, map[int]string{1: "10.0.0.11"}, api.OSTYPE_LINUX, false),
			},

			initialPlacements: map[uuid.UUID]api.Placement{
				uuids["vm1"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm1_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
				uuids["vm2"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm2_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
			},

			targetDetails: []target.IncusDetails{
				{Name: "tgt2", Projects: []string{"project2"}, StoragePools: []string{"pool2"}, NetworksByProject: netMap(setMap{"project2": {"net2"}}), InstancesByProject: setMap{"project2": {}}},
			},

			scriptlet: `
def placement(instance, batch):
	log_info('db-probe')
	if instance.name == 'vm2':
		fail('no placement for vm2')
	set_target('tgt2')
	set_project('project2')
	set_pool('{}_disk_1'.format(instance.name), 'pool2')
	set_network('00:00:00:00:00:01', 'net2', 'managed', '')`,

			duringScriptlet: cancelEntry(uuids["vm2"]),

			hasVMwareSDK:    true,
			hasWorker:       true,
			hasWorkerVolume: false,
			rerunScriptlet:  true,

			resultMigrationState: map[uuid.UUID]api.MigrationStatusType{uuids["vm1"]: api.MIGRATIONSTATUS_IDLE, uuids["vm2"]: api.MIGRATIONSTATUS_CANCELED},
			resultBatchState:     api.BATCHSTATUS_RUNNING,
			assertErr:            require.NoError,
		},
		{
			// The checks read the instance: an instance that changes while the scriptlet runs keeps its entry waiting for a
			// later pass, and the other entry goes on.
			name: "an instance changed while the scriptlet runs keeps its entry waiting",
			instances: migration.Instances{
				uuids.newTestInstance("vm1", map[int]bool{1: true}, map[int]string{1: "10.0.0.10"}, api.OSTYPE_LINUX, false),
				uuids.newTestInstance("vm2", map[int]bool{1: true}, map[int]string{1: "10.0.0.11"}, api.OSTYPE_LINUX, false),
			},

			initialPlacements: map[uuid.UUID]api.Placement{
				uuids["vm1"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm1_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
				uuids["vm2"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm2_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
			},

			targetDetails: []target.IncusDetails{
				{Name: "tgt2", Projects: []string{"project2"}, StoragePools: []string{"pool2"}, NetworksByProject: netMap(setMap{"project2": {"net2"}}), InstancesByProject: setMap{"project2": {}}},
			},

			scriptlet: `
def placement(instance, batch):
	log_info('db-probe')
	set_target('tgt2')
	set_project('project2')
	set_pool('{}_disk_1'.format(instance.name), 'pool2')
	set_network('00:00:00:00:00:01', 'net2', 'managed', '')`,

			duringScriptlet: changeInstance(uuids["vm2"]),

			hasVMwareSDK:    true,
			hasWorker:       true,
			hasWorkerVolume: false,
			rerunScriptlet:  true,

			resultMigrationState: map[uuid.UUID]api.MigrationStatusType{uuids["vm1"]: api.MIGRATIONSTATUS_IDLE, uuids["vm2"]: api.MIGRATIONSTATUS_WAITING},
			resultBatchState:     api.BATCHSTATUS_RUNNING,
			assertErr:            require.NoError,
		},
		{
			// #238: a scriptlet error blocks only the entry that it concerns.
			name: "rerun placement with scriptlet that fails for one instance blocks only that instance",
			instances: migration.Instances{
				uuids.newTestInstance("vm1", map[int]bool{1: true}, map[int]string{1: "10.0.0.10"}, api.OSTYPE_LINUX, false),
				uuids.newTestInstance("vm2", map[int]bool{1: true}, map[int]string{1: "10.0.0.11"}, api.OSTYPE_LINUX, false),
			},

			initialPlacements: map[uuid.UUID]api.Placement{
				uuids["vm1"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm1_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
				uuids["vm2"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm2_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
			},

			targetDetails: []target.IncusDetails{
				{Name: "tgt2", Projects: []string{"project2"}, StoragePools: []string{"pool2"}, NetworksByProject: netMap(setMap{"project2": {"net2"}}), InstancesByProject: setMap{"project2": {}}},
			},

			scriptlet: `
def placement(instance, batch):
	if instance.name == 'vm2':
		fail('no placement for vm2')
	set_target('tgt2')
	set_project('project2')
	set_pool('{}_disk_1'.format(instance.name), 'pool2')
	set_network('00:00:00:00:00:01', 'net2', 'managed', '')`,

			hasVMwareSDK:    true,
			hasWorker:       true,
			hasWorkerVolume: false,
			rerunScriptlet:  true,

			resultMigrationState: map[uuid.UUID]api.MigrationStatusType{uuids["vm1"]: api.MIGRATIONSTATUS_IDLE, uuids["vm2"]: api.MIGRATIONSTATUS_BLOCKED},
			resultBatchState:     api.BATCHSTATUS_RUNNING,
			assertErr:            require.NoError,
		},
		{
			// A source that cannot verify the background import keeps its entries for a later pass: nothing of it is
			// imported, and the pass ends with no error.
			name: "a source that cannot verify the background import keeps its entries waiting",
			instances: migration.Instances{
				uuids.newTestInstance("vm1", map[int]bool{1: true}, map[int]string{1: "10.0.0.10"}, api.OSTYPE_LINUX, false),
				uuids.newTestInstance("vm2", map[int]bool{1: true}, map[int]string{1: "10.0.0.11"}, api.OSTYPE_LINUX, false),
			},

			initialPlacements: map[uuid.UUID]api.Placement{
				uuids["vm1"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm1_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
				uuids["vm2"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm2_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
			},

			targetDetails: []target.IncusDetails{
				{Name: "tgt", Projects: []string{"project1"}, StoragePools: []string{"pool1"}, NetworksByProject: netMap(setMap{"project1": {"net1"}}), InstancesByProject: setMap{"project1": {}}},
			},

			hasVMwareSDK:    true,
			hasWorker:       true,
			hasWorkerVolume: false,
			unverified:      []string{"vm1"},

			// vm1 starts blocked, because its disks are not verified, and stays so; vm2 is not imported in this pass.
			resultMigrationState: map[uuid.UUID]api.MigrationStatusType{uuids["vm1"]: api.MIGRATIONSTATUS_BLOCKED, uuids["vm2"]: api.MIGRATIONSTATUS_WAITING},
			resultBatchState:     api.BATCHSTATUS_RUNNING,
			assertErr:            require.NoError,
		},
		{
			name: "blocked vm remains blocked",
			instances: migration.Instances{
				uuids.newTestInstance("vm1", map[int]bool{1: true}, map[int]string{1: ""}, api.OSTYPE_LINUX, false), // No IP means the VM will be blocked
				uuids.newTestInstance("vm2", map[int]bool{1: true}, map[int]string{1: "10.0.0.11"}, api.OSTYPE_LINUX, false),
			},

			initialPlacements: map[uuid.UUID]api.Placement{
				uuids["vm1"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm1_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
				uuids["vm2"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm2_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
			},

			targetDetails: []target.IncusDetails{
				{Name: "tgt", Projects: []string{"project1"}, StoragePools: []string{"pool1"}, NetworksByProject: netMap(setMap{"project1": {"net1"}}), InstancesByProject: setMap{"project1": {}}},
			},

			hasVMwareSDK:    true,
			hasWorker:       true,
			hasWorkerVolume: false,
			rerunScriptlet:  false,

			resultMigrationState: map[uuid.UUID]api.MigrationStatusType{uuids["vm1"]: api.MIGRATIONSTATUS_BLOCKED, uuids["vm2"]: api.MIGRATIONSTATUS_IDLE},
			resultBatchState:     api.BATCHSTATUS_RUNNING,
			assertErr:            require.NoError,
		},
		{
			name: "missing vix tarball -- all blocked",
			instances: migration.Instances{
				uuids.newTestInstance("vm1", map[int]bool{1: true}, map[int]string{1: "10.0.0.10"}, api.OSTYPE_LINUX, false),
				uuids.newTestInstance("vm2", map[int]bool{1: true}, map[int]string{1: "10.0.0.11"}, api.OSTYPE_LINUX, false),
			},

			initialPlacements: map[uuid.UUID]api.Placement{
				uuids["vm1"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm1_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
				uuids["vm2"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm2_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
			},

			targetDetails: []target.IncusDetails{
				{Name: "tgt", Projects: []string{"project1"}, StoragePools: []string{"pool1"}, NetworksByProject: netMap(setMap{"project1": {"net1"}}), InstancesByProject: setMap{"project1": {}}},
			},

			diskLibrary:     api.DISKLIBRARY_VMWARE,
			hasVMwareSDK:    false,
			hasWorker:       true,
			hasWorkerVolume: false,
			rerunScriptlet:  false,

			resultMigrationState: map[uuid.UUID]api.MigrationStatusType{uuids["vm1"]: api.MIGRATIONSTATUS_BLOCKED, uuids["vm2"]: api.MIGRATIONSTATUS_BLOCKED},
			resultBatchState:     api.BATCHSTATUS_RUNNING,
			assertErr:            require.NoError,
		},
		{
			name: "missing vix tarball with OpenVDDK -- not blocked",
			instances: migration.Instances{
				uuids.newTestInstance("vm1", map[int]bool{1: true}, map[int]string{1: "10.0.0.10"}, api.OSTYPE_LINUX, false),
				uuids.newTestInstance("vm2", map[int]bool{1: true}, map[int]string{1: "10.0.0.11"}, api.OSTYPE_LINUX, false),
			},

			initialPlacements: map[uuid.UUID]api.Placement{
				uuids["vm1"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm1_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
				uuids["vm2"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm2_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
			},

			targetDetails: []target.IncusDetails{
				{Name: "tgt", Projects: []string{"project1"}, StoragePools: []string{"pool1"}, NetworksByProject: netMap(setMap{"project1": {"net1"}}), InstancesByProject: setMap{"project1": {}}},
			},

			hasVMwareSDK:    false,
			hasWorker:       true,
			hasWorkerVolume: false,
			rerunScriptlet:  false,

			resultMigrationState: map[uuid.UUID]api.MigrationStatusType{uuids["vm1"]: api.MIGRATIONSTATUS_IDLE, uuids["vm2"]: api.MIGRATIONSTATUS_IDLE},
			resultBatchState:     api.BATCHSTATUS_RUNNING,
			assertErr:            require.NoError,
		},
		{
			name: "missing worker binary -- all blocked, batch errored",
			instances: migration.Instances{
				uuids.newTestInstance("vm1", map[int]bool{1: true}, map[int]string{1: "10.0.0.10"}, api.OSTYPE_LINUX, false),
				uuids.newTestInstance("vm2", map[int]bool{1: true}, map[int]string{1: "10.0.0.11"}, api.OSTYPE_LINUX, false),
			},

			initialPlacements: map[uuid.UUID]api.Placement{
				uuids["vm1"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm1_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
				uuids["vm2"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm2_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
			},

			targetDetails: []target.IncusDetails{
				{Name: "tgt", Projects: []string{"project1"}, StoragePools: []string{"pool1"}, NetworksByProject: netMap(setMap{"project1": {"net1"}}), InstancesByProject: setMap{"project1": {}}},
			},

			hasVMwareSDK:    true,
			hasWorker:       false,
			hasWorkerVolume: false,
			rerunScriptlet:  false,

			resultMigrationState: map[uuid.UUID]api.MigrationStatusType{uuids["vm1"]: api.MIGRATIONSTATUS_BLOCKED, uuids["vm2"]: api.MIGRATIONSTATUS_BLOCKED},
			resultBatchState:     api.BATCHSTATUS_RUNNING,
			assertErr:            require.NoError,
		},
		{
			name: "failed backup creation -- all blocked, batch errored",
			instances: migration.Instances{
				uuids.newTestInstance("vm1", map[int]bool{1: true}, map[int]string{1: "10.0.0.10"}, api.OSTYPE_LINUX, false),
				uuids.newTestInstance("vm2", map[int]bool{1: true}, map[int]string{1: "10.0.0.11"}, api.OSTYPE_LINUX, false),
			},

			initialPlacements: map[uuid.UUID]api.Placement{
				uuids["vm1"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm1_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
				uuids["vm2"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm2_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
			},

			targetDetails: []target.IncusDetails{
				{Name: "tgt", Projects: []string{"project1"}, StoragePools: []string{"pool1"}, NetworksByProject: netMap(setMap{"project1": {"net1"}}), InstancesByProject: setMap{"project1": {}}},
			},

			hasVMwareSDK:    true,
			hasWorker:       true,
			hasWorkerVolume: false,
			rerunScriptlet:  false,

			resultMigrationState: map[uuid.UUID]api.MigrationStatusType{uuids["vm1"]: api.MIGRATIONSTATUS_WAITING, uuids["vm2"]: api.MIGRATIONSTATUS_WAITING},
			resultBatchState:     api.BATCHSTATUS_ERROR,
			assertErr:            require.NoError,

			backupCreateErr: boom.Error,
		},
		{
			name: "missing os image artifacts -- only windows and fortigate blocked",
			instances: migration.Instances{
				uuids.newTestInstance("vm1", map[int]bool{1: true}, map[int]string{1: "10.0.0.10"}, api.OSTYPE_WINDOWS, false), // requires a windows VM
				uuids.newTestInstance("vm2", map[int]bool{1: true}, map[int]string{1: "10.0.0.11"}, api.OSTYPE_LINUX, false),
				uuids.newTestInstance("vm3", map[int]bool{1: true}, map[int]string{1: "10.0.0.12"}, api.OSTYPE_FORTIGATE, false), // requires a fortigate VM
			},

			initialPlacements: map[uuid.UUID]api.Placement{
				uuids["vm1"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm1_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
				uuids["vm2"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm2_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
				uuids["vm3"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm3_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
			},

			targetDetails: []target.IncusDetails{
				{Name: "tgt", Projects: []string{"project1"}, StoragePools: []string{"pool1"}, NetworksByProject: netMap(setMap{"project1": {"net1"}}), InstancesByProject: setMap{"project1": {}}},
			},

			hasVMwareSDK:    true,
			hasWorker:       true,
			hasWorkerVolume: false,
			rerunScriptlet:  false,

			resultMigrationState: map[uuid.UUID]api.MigrationStatusType{uuids["vm1"]: api.MIGRATIONSTATUS_BLOCKED, uuids["vm2"]: api.MIGRATIONSTATUS_IDLE, uuids["vm3"]: api.MIGRATIONSTATUS_BLOCKED},
			resultBatchState:     api.BATCHSTATUS_RUNNING,
			assertErr:            require.NoError,
		},
		{
			name: "os image artifact doesn't match architecture -- only windows and fortigate blocked",
			instances: migration.Instances{
				uuids.newTestInstance("vm1", map[int]bool{1: true}, map[int]string{1: "10.0.0.10"}, api.OSTYPE_WINDOWS, false), // requires a windows VM
				uuids.newTestInstance("vm2", map[int]bool{1: true}, map[int]string{1: "10.0.0.11"}, api.OSTYPE_LINUX, false),
				uuids.newTestInstance("vm3", map[int]bool{1: true}, map[int]string{1: "10.0.0.12"}, api.OSTYPE_FORTIGATE, false), // requires a fortigate VM
			},

			initialPlacements: map[uuid.UUID]api.Placement{
				uuids["vm1"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm1_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
				uuids["vm2"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm2_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
				uuids["vm3"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm3_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
			},

			targetDetails: []target.IncusDetails{
				{Name: "tgt", Projects: []string{"project1"}, StoragePools: []string{"pool1"}, NetworksByProject: netMap(setMap{"project1": {"net1"}}), InstancesByProject: setMap{"project1": {}}},
			},

			hasVMwareSDK:            true,
			hasWindowsDriversArches: []string{"aarch64"},
			hasFortigateImageArches: []string{"aarch64"},
			hasWorker:               true,
			hasWorkerVolume:         false,
			rerunScriptlet:          false,

			resultMigrationState: map[uuid.UUID]api.MigrationStatusType{uuids["vm1"]: api.MIGRATIONSTATUS_BLOCKED, uuids["vm2"]: api.MIGRATIONSTATUS_IDLE, uuids["vm3"]: api.MIGRATIONSTATUS_BLOCKED},
			resultBatchState:     api.BATCHSTATUS_RUNNING,
			assertErr:            require.NoError,
		},
		{
			name: "failed instance start -- queue entry error",
			instances: migration.Instances{
				uuids.newTestInstance("vm1", map[int]bool{1: true}, map[int]string{1: "10.0.0.10"}, api.OSTYPE_LINUX, false),
				uuids.newTestInstance("vm2", map[int]bool{1: true}, map[int]string{1: "10.0.0.11"}, api.OSTYPE_LINUX, false),
			},

			initialPlacements: map[uuid.UUID]api.Placement{
				uuids["vm1"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm1_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
				uuids["vm2"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm2_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
			},

			targetDetails: []target.IncusDetails{
				{Name: "tgt", Projects: []string{"project1"}, StoragePools: []string{"pool1"}, NetworksByProject: netMap(setMap{"project1": {"net1"}}), InstancesByProject: setMap{"project1": {}}},
			},

			hasVMwareSDK:    true,
			hasWorker:       true,
			hasWorkerVolume: false,
			rerunScriptlet:  false,

			resultMigrationState: map[uuid.UUID]api.MigrationStatusType{uuids["vm1"]: api.MIGRATIONSTATUS_WAITING, uuids["vm2"]: api.MIGRATIONSTATUS_IDLE}, // failed VM moves to WAITING to be re-run.
			resultBatchState:     api.BATCHSTATUS_RUNNING,
			assertErr:            boom.ErrorIs,
			vmStartErr:           map[string]error{"vm1": boom.Error},
			ranCleanup:           true,
		},
		withFourBatches(testCase{
			name: "4 batches, worker volume upload fails in each pool",
			targetDetails: []target.IncusDetails{
				{Name: "tgt", Projects: []string{"project1"}, StoragePools: []string{"pool1", "pool2", "pool3", "pool4"}, NetworksByProject: netMap(setMap{"project1": {"net1"}}), InstancesByProject: setMap{"project1": {}}},
			},

			hasVMwareSDK:    true,
			hasWorker:       true,
			hasWorkerVolume: false,
			backupCreateErr: boom.Error,

			resultBatchState: api.BATCHSTATUS_ERROR,
			assertErr:        require.NoError,
		}, api.MIGRATIONSTATUS_WAITING),
		withFourBatches(testCase{
			name: "4 batches, rerun placement with scriptlet",
			targetDetails: []target.IncusDetails{
				{Name: "tgt2", Projects: []string{"project2"}, StoragePools: []string{"pool2"}, NetworksByProject: netMap(setMap{"project2": {"net2"}}), InstancesByProject: setMap{"project2": {}}},
			},

			scriptlet: `
def placement(instance, batch):
	set_target('tgt2')
	set_project('project2')
	set_pool('{}_disk_1'.format(instance.name), 'pool2')
	set_network('00:00:00:00:00:01', 'net2', 'managed', '')`,

			hasVMwareSDK:    true,
			hasWorker:       true,
			hasWorkerVolume: true,
			rerunScriptlet:  true,

			resultBatchState: api.BATCHSTATUS_RUNNING,
			assertErr:        require.NoError,
		}, api.MIGRATIONSTATUS_IDLE),
		{
			name: "legacy worker volume only -- a volume with the new name is imported",
			instances: migration.Instances{
				uuids.newTestInstance("vm1", map[int]bool{1: true}, map[int]string{1: "10.0.0.10"}, api.OSTYPE_LINUX, false),
				uuids.newTestInstance("vm2", map[int]bool{1: true}, map[int]string{1: "10.0.0.11"}, api.OSTYPE_LINUX, false),
			},

			initialPlacements: map[uuid.UUID]api.Placement{
				uuids["vm1"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm1_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
				uuids["vm2"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm2_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
			},

			targetDetails: []target.IncusDetails{
				{Name: "tgt", Projects: []string{"project1"}, StoragePools: []string{"pool1"}, NetworksByProject: netMap(setMap{"project1": {"net1"}}), InstancesByProject: setMap{"project1": {}}},
			},

			hasVMwareSDK:          true,
			hasWorker:             true,
			hasLegacyWorkerVolume: true,
			checkImports:          true,
			wantImports:           1,

			resultMigrationState: map[uuid.UUID]api.MigrationStatusType{uuids["vm1"]: api.MIGRATIONSTATUS_IDLE, uuids["vm2"]: api.MIGRATIONSTATUS_IDLE},
			resultBatchState:     api.BATCHSTATUS_RUNNING,
			assertErr:            require.NoError,
		},
		{
			name: "worker digest fails -- batch errored, nothing imported",
			instances: migration.Instances{
				uuids.newTestInstance("vm1", map[int]bool{1: true}, map[int]string{1: "10.0.0.10"}, api.OSTYPE_LINUX, false),
				uuids.newTestInstance("vm2", map[int]bool{1: true}, map[int]string{1: "10.0.0.11"}, api.OSTYPE_LINUX, false),
			},

			initialPlacements: map[uuid.UUID]api.Placement{
				uuids["vm1"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm1_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
				uuids["vm2"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm2_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
			},

			targetDetails: []target.IncusDetails{
				{Name: "tgt", Projects: []string{"project1"}, StoragePools: []string{"pool1"}, NetworksByProject: netMap(setMap{"project1": {"net1"}}), InstancesByProject: setMap{"project1": {}}},
			},

			hasVMwareSDK:   true,
			hasWorker:      true,
			digestOverride: func(*sys.OS, string) ([sha256.Size]byte, error) { return [sha256.Size]byte{}, boom.Error },
			checkImports:   true,

			resultMigrationState: map[uuid.UUID]api.MigrationStatusType{uuids["vm1"]: api.MIGRATIONSTATUS_WAITING, uuids["vm2"]: api.MIGRATIONSTATUS_WAITING},
			resultBatchState:     api.BATCHSTATUS_ERROR,
			assertErr:            require.NoError,
		},
		{
			name: "worker image changed during preparation -- batch errored, nothing imported",
			instances: migration.Instances{
				uuids.newTestInstance("vm1", map[int]bool{1: true}, map[int]string{1: "10.0.0.10"}, api.OSTYPE_LINUX, false),
				uuids.newTestInstance("vm2", map[int]bool{1: true}, map[int]string{1: "10.0.0.11"}, api.OSTYPE_LINUX, false),
			},

			initialPlacements: map[uuid.UUID]api.Placement{
				uuids["vm1"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm1_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
				uuids["vm2"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm2_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
			},

			targetDetails: []target.IncusDetails{
				{Name: "tgt", Projects: []string{"project1"}, StoragePools: []string{"pool1"}, NetworksByProject: netMap(setMap{"project1": {"net1"}}), InstancesByProject: setMap{"project1": {}}},
			},

			hasVMwareSDK:   true,
			hasWorker:      true,
			digestOverride: func(*sys.OS, string) ([sha256.Size]byte, error) { return sha256.Sum256([]byte("an older worker")), nil },
			checkImports:   true,

			resultMigrationState: map[uuid.UUID]api.MigrationStatusType{uuids["vm1"]: api.MIGRATIONSTATUS_WAITING, uuids["vm2"]: api.MIGRATIONSTATUS_WAITING},
			resultBatchState:     api.BATCHSTATUS_ERROR,
			assertErr:            require.NoError,
		},
		// Two batches with VMs of two architectures: the worker digest of one fails, the other batch goes on.
		{
			name: "worker digest of one architecture fails -- only its batch errored",
			instances: migration.Instances{
				func() migration.Instance {
					inst := uuids.newTestInstance("vm1", map[int]bool{1: true}, map[int]string{1: "10.0.0.10"}, api.OSTYPE_LINUX, false)
					inst.Properties.Architecture = "aarch64"
					return inst
				}(),
				uuids.newTestInstance("vm2", map[int]bool{1: true}, map[int]string{1: "10.0.0.11"}, api.OSTYPE_LINUX, false),
			},
			initialPlacements: map[uuid.UUID]api.Placement{
				uuids["vm1"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm1_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
				uuids["vm2"]: {TargetName: "tgt", TargetProject: "project1", StoragePools: map[string]string{"vm2_disk_1": "pool1"}, Networks: map[string]api.NetworkPlacement{"00:00:00:00:00:01": {Network: "net1", NICType: api.INCUSNICTYPE_MANAGED}}},
			},
			targetDetails: []target.IncusDetails{
				{Name: "tgt", Projects: []string{"project1"}, StoragePools: []string{"pool1"}, NetworksByProject: netMap(setMap{"project1": {"net1"}}), InstancesByProject: setMap{"project1": {}}},
			},
			batchCount:   2,
			diskLibrary:  api.DISKLIBRARY_VMWARE,
			hasVMwareSDK: true,
			hasWorker:    true,
			otherArch:    "aarch64",
			digestOverride: func(o *sys.OS, arch string) ([sha256.Size]byte, error) {
				if arch == "aarch64" {
					return [sha256.Size]byte{}, boom.Error
				}

				return o.WorkerDigest(arch)
			},
			checkImports: true,
			wantImports:  1,

			resultMigrationState: map[uuid.UUID]api.MigrationStatusType{uuids["vm1"]: api.MIGRATIONSTATUS_WAITING, uuids["vm2"]: api.MIGRATIONSTATUS_IDLE},
			resultBatchStates:    map[string]api.BatchStatusType{"b1": api.BATCHSTATUS_ERROR},
			resultBatchState:     api.BATCHSTATUS_RUNNING,
			assertErr:            require.NoError,
		},
		withFourBatches(testCase{
			name: "restart recovers stopped batches and admits live work at the creation limit",
			targetDetails: []target.IncusDetails{
				{Name: "tgt", Projects: []string{"project1"}, StoragePools: []string{"pool1", "pool2", "pool3", "pool4"}, NetworksByProject: netMap(setMap{"project1": {"net1"}}), InstancesByProject: setMap{"project1": {}}},
			},
			restart:             true,
			concurrentCreations: 1,
			hasVMwareSDK:        true,
			hasWorker:           true,
			hasWorkerVolume:     true,
			resultBatchStates:   map[string]api.BatchStatusType{"b2": api.BATCHSTATUS_STOPPED},
			resultBatchState:    api.BATCHSTATUS_RUNNING,
			assertErr:           require.NoError,
		}, api.MIGRATIONSTATUS_WAITING),
	}

	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Logf("\n\nTEST %02d: %s\n\n", i, tc.name)

			require.NoError(t, properties.InitDefinitions())
			d := daemonSetup(t)
			d.queueHandler = queue.NewMigrationHandler(d.batch, d.instance, d.network, d.source, d.target, d.queue, d.window)
			_, _ = startTestDaemon(t, d, nil, []APIEndpoint{workerUpdateCmd, workerCommandCmd})

			origTarget := target.NewTarget
			origSource := source.NewVMSource
			defer func() {
				target.NewTarget = origTarget
				source.NewVMSource = origSource
			}()

			// The test sources have no vCenter: the privilege check of the import pass ends as inconclusive at once.
			source.NewVMSource = func(api.Source) (source.Source, error) {
				return nil, errors.New("No vCenter in this test")
			}

			if tc.digestOverride != nil {
				origDigest := workerDigest
				workerDigest = tc.digestOverride
				defer func() { workerDigest = origDigest }()
			}

			var recordLock sync.Mutex
			var importedVolumes, bootVolumes []string
			var volumeChecks int
			var ranCleanup bool
			target.NewTarget = func(t api.Target) (target.Target, error) {
				return &target.TargetMock{
					ConnectFunc:    func(ctx context.Context) error { return nil },
					DisconnectFunc: func(ctx context.Context) error { return nil },
					SetProjectFunc: func(project string) error { return nil },
					GetNameFunc:    func() string { return t.Name },
					StartVMFunc:    func(ctx context.Context, name string) error { return nil },
					TimeoutFunc:    func() time.Duration { return time.Second },
					GetInstanceFunc: func(name string) (*incusAPI.Instance, string, error) {
						if tc.restart && name == "vm3" {
							return nil, "", boom.Error
						}

						return nil, "", incusAPI.StatusErrorf(http.StatusNotFound, "missing")
					},
					FindOwnedVolumesFunc: func(context.Context, target.Owner) ([]target.OwnedVolume, error) {
						return nil, nil
					},
					CleanupCreationVolumesFunc: func(context.Context, migration.Instance, api.Placement, target.Owner, string) error {
						return nil
					},
					CheckIncusAgentFunc: func(ctx context.Context, instanceName string) error {
						if tc.vmStartErr == nil {
							return nil
						}

						return tc.vmStartErr[instanceName]
					},
					CreateStoragePoolVolumeFromBackupFunc: func(ctx context.Context, poolName, backupFilePath string, architecture string, volumeName string) error {
						recordLock.Lock()
						importedVolumes = append(importedVolumes, volumeName)
						recordLock.Unlock()
						if tc.backupErrByTarget[t.Name] != nil {
							return tc.backupErrByTarget[t.Name]
						}

						return tc.backupCreateErr
					},
					CreateVMDefinitionFunc: func(instanceDef migration.Instance, usedNetworks migration.Networks, q migration.QueueEntry, fingerprint, endpoint string, targeNetwork api.MigrationNetworkPlacement) (incusAPI.InstancesPost, error) {
						tgt := target.InternalIncusTarget{InternalTarget: target.NewInternalTarget(t, "6.0")}
						return tgt.CreateVMDefinition(instanceDef, usedNetworks, q, fingerprint, endpoint, targeNetwork)
					},
					CreateNewVMFunc: func(ctx context.Context, instDef migration.Instance, apiDef incusAPI.InstancesPost, placement api.Placement, bootISOImage string) (func(context.Context) error, func(t target.Target), error) {
						if tc.restart {
							if d.target.GetCachedCreations(t.Name) != 1 {
								return nil, nil, errors.New("expected one live creation")
							}

							err := d.reconcileStrandedCreations(ctx, true)
							if err != nil {
								return nil, nil, err
							}

							entry, err := d.queue.GetByInstanceUUID(ctx, instDef.UUID)
							if err != nil {
								return nil, nil, err
							}

							if entry.MigrationStatus != api.MIGRATIONSTATUS_CREATING {
								return nil, nil, errors.New("recovered the live creation")
							}
						}

						recordLock.Lock()
						bootVolumes = append(bootVolumes, bootISOImage)
						recordLock.Unlock()
						return func(_ context.Context) error { return nil }, func(t target.Target) { ranCleanup = true }, nil
					},
					SetupVMFunc: func(ctx context.Context, instDef migration.Instance, apiDef incusAPI.InstancesPost, placement api.Placement) error {
						return nil
					},
					GetDetailsFunc: func(ctx context.Context) (*target.IncusDetails, error) {
						for _, tgt := range tc.targetDetails {
							if tgt.Name == t.Name {
								if tgt.DefaultProfileByProject == nil {
									tgt.DefaultProfileByProject = make(map[string]target.DefaultProfileResult, len(tgt.Projects))
									for _, project := range tgt.Projects {
										tgt.DefaultProfileByProject[project] = target.DefaultProfileResult{HasNIC: true}
									}
								}

								return &tgt, nil
							}
						}

						return nil, boom.Error
					},
					WorkerVolumeCompleteFunc: func(ctx context.Context, poolName string, volumeName string) (bool, error) {
						recordLock.Lock()
						volumeChecks++
						recordLock.Unlock()

						if tc.hasWorkerVolume || slices.Contains(tc.workerVolumeOn, t.Name) {
							digest, err := workerDigest(d.os, "x86_64")
							if err != nil {
								return false, err
							}

							if volumeName == util.WorkerVolume("x86_64", digest) {
								return true, nil
							}
						}

						// The volume of release 0.8.4, as stock Migration Manager names it, is a different volume.
						if tc.hasLegacyWorkerVolume && volumeName == util.WorkerDevice("x86_64") {
							return true, nil
						}

						return false, nil
					},
				}, nil
			}

			// Always write the worker image and drivers ISO so that we don't reach out to GitHub.
			require.NoError(t, os.WriteFile(filepath.Join(d.os.CacheDir, util.RawWorkerImage("x86_64")), nil, 0o660))

			if tc.hasVMwareSDK {
				art := migration.Artifact{UUID: uuid.New(), Type: api.ARTIFACTTYPE_SDK, Properties: api.ArtifactPut{SourceType: api.SOURCETYPE_VMWARE}}
				_, err := d.artifact.Create(d.ShutdownCtx, art)
				require.NoError(t, err)

				require.NoError(t, os.MkdirAll(d.artifact.FileDirectory(art.UUID), 0o755))
				require.NoError(t, os.WriteFile(filepath.Join(d.artifact.FileDirectory(art.UUID), "vmware-sdk.tar.gz"), nil, 0o644))
			}

			if tc.hasWindowsDriversArches != nil {
				art := migration.Artifact{UUID: uuid.New(), Type: api.ARTIFACTTYPE_DRIVER, Properties: api.ArtifactPut{OS: api.OSTYPE_WINDOWS, Architectures: tc.hasWindowsDriversArches}}
				_, err := d.artifact.Create(d.ShutdownCtx, art)
				require.NoError(t, err)
				require.NoError(t, os.MkdirAll(d.artifact.FileDirectory(art.UUID), 0o755))
				require.NoError(t, os.WriteFile(filepath.Join(d.artifact.FileDirectory(art.UUID), "virtio-win.iso"), nil, 0o644))
			}

			if tc.hasFortigateImageArches != nil {
				art := migration.Artifact{UUID: uuid.New(), Type: api.ARTIFACTTYPE_OSIMAGE, Properties: api.ArtifactPut{OS: api.OSTYPE_FORTIGATE, Architectures: tc.hasFortigateImageArches, Versions: []string{"7.4"}}}
				_, err := d.artifact.Create(d.ShutdownCtx, art)
				require.NoError(t, err)
				require.NoError(t, os.MkdirAll(d.artifact.FileDirectory(art.UUID), 0o755))
				require.NoError(t, os.WriteFile(filepath.Join(d.artifact.FileDirectory(art.UUID), "fortigate.qcow2"), nil, 0o644))
			}

			if tc.otherArch != "" {
				require.NoError(t, os.WriteFile(filepath.Join(d.os.CacheDir, util.RawWorkerImage(tc.otherArch)), nil, 0o660))
			}

			if tc.hasWorker {
				require.NoError(t, os.WriteFile(filepath.Join(d.os.UsrDir, "migration-manager-worker"), nil, 0o660))
				require.NoError(t, os.WriteFile(filepath.Join(d.os.CacheDir, util.RawWorkerImage("x86_64")), nil, 0o660))
			}

			// Prepare state for test.
			sourceProperties := fmt.Sprintf(`{"endpoint": "bar", "username":"u", "password":"p", "disk_library": %q}`, tc.diskLibrary)
			if tc.diskLibrary == "" {
				sourceProperties = `{"endpoint": "bar", "username":"u", "password":"p"}`
			}

			// The restart case also checks the forecast after the reconciliation: the source allows four copies.
			if tc.restart {
				sourceProperties = `{"endpoint": "bar", "username":"u", "password":"p", "import_limit": 4}`
			}

			source := migration.Source{Name: "src", SourceType: api.SOURCETYPE_VMWARE, Properties: json.RawMessage(sourceProperties), EndpointFunc: defaultSourceEndpointFunc}
			_, err := d.source.Create(d.ShutdownCtx, source)
			require.NoError(t, err)

			targetNames := slices.Clone(tc.extraTargets)
			for _, tgt := range tc.targetDetails {
				targetNames = append(targetNames, tgt.Name)
			}

			for _, name := range targetNames {
				target := migration.Target{Name: name, TargetType: api.TARGETTYPE_INCUS, Properties: json.RawMessage(fmt.Sprintf(`{"endpoint": "bar", "create_limit": %d, "connection_timeout": "30s"}`, tc.concurrentCreations)), EndpointFunc: defaultTargetEndpoint}
				_, err = d.target.Create(d.ShutdownCtx, target)
				require.NoError(t, err)
			}

			batch := migration.Batch{
				Defaults: api.BatchDefaults{
					Placement: api.BatchPlacement{
						Target:        "default",
						TargetProject: "default",
						StoragePool:   "default",
					},
				},
				Status:            api.BATCHSTATUS_DEFINED,
				IncludeExpression: "true",
				Config: api.BatchConfig{
					RerunScriptlets:          tc.rerunScriptlet,
					BackgroundSyncInterval:   api.AsDuration(10 * time.Minute),
					FinalBackgroundSyncLimit: api.AsDuration(10 * time.Minute),
					PlacementScriptlet:       tc.scriptlet,
				},
			}

			batchNames := make([]string, max(1, tc.batchCount))
			for j := range batchNames {
				batch.Name = fmt.Sprintf("b%d", j+1)
				batchNames[j] = batch.Name
				_, err = d.batch.Create(d.ShutdownCtx, batch)
				require.NoError(t, err)
				_, err = d.batch.UpdateStatusByName(d.ShutdownCtx, batch.Name, api.BATCHSTATUS_RUNNING, batch.StatusMessage)
				require.NoError(t, err)
			}

			createdNetworks := map[string]bool{}
			for idx, i := range tc.instances {
				i.Source = "src"
				if slices.Contains(tc.unverified, i.Properties.Name) {
					i.Properties.Disks = slices.Clone(i.Properties.Disks)
					for n := range i.Properties.Disks {
						i.Properties.Disks[n].BackgroundImportVerified = false
					}
				}

				_, err = d.instance.Create(d.ShutdownCtx, i)
				require.NoError(t, err)

				state := api.MIGRATIONSTATUS_WAITING
				if i.DisabledReason(batch.Config.RestrictionOverrides) != nil {
					state = api.MIGRATIONSTATUS_BLOCKED
				}

				_, err = d.queue.CreateEntry(d.ShutdownCtx, migration.QueueEntry{
					InstanceUUID:    i.UUID,
					BatchName:       batchNames[idx%len(batchNames)],
					SecretToken:     uuid.NameSpaceDNS,
					ImportStage:     migration.IMPORTSTAGE_BACKGROUND,
					MigrationStatus: state,
					Placement:       tc.initialPlacements[i.UUID],
				})
				require.NoError(t, err)

				// The host reader gives a waiting VM a recently read ESXi host: a worker of a host-limited source is
				// created only then. Each VM has a host of its own.
				err = d.queue.UpdateSourceHosts(d.ShutdownCtx, map[uuid.UUID]string{i.UUID: "host-" + i.UUID.String()}, time.Now().UTC())
				require.NoError(t, err)

				for _, nic := range i.Properties.NICs {
					if !createdNetworks[nic.SourceSpecificID] {
						_, err = d.network.Create(d.ShutdownCtx, migration.Network{UUID: nic.UUID, Type: api.NETWORKTYPE_VMWARE_STANDARD, SourceSpecificID: nic.SourceSpecificID, Location: "path/to/" + nic.Location, Source: i.Source})
						require.NoError(t, err)

						createdNetworks[nic.SourceSpecificID] = true
					}
				}
			}

			if tc.restart {
				_, err = d.batch.UpdateStatusByName(t.Context(), "b2", api.BATCHSTATUS_STOPPED, "")
				require.NoError(t, err)
				for _, inst := range tc.instances {
					_, err = d.queue.UpdateStatusByUUID(t.Context(), inst.UUID, api.MIGRATIONSTATUS_CREATING, "", migration.IMPORTSTAGE_BACKGROUND, nil)
					require.NoError(t, err)
				}

				require.NoError(t, d.syncActiveBatches(t.Context()))
				require.Len(t, d.strandedCreations, 4)
				require.Zero(t, d.target.GetCachedCreations("tgt"))
				d.queue = &recoveryQueue{QueueService: d.queue, failWrite: tc.instances[3].UUID}
			}

			// An earlier failed creation attempt of the first instance is on record.
			d.recordCreationFailure(tc.instances[0].UUID)

			var probe *dbProbe
			if tc.dbProbe || tc.duringScriptlet != nil {
				probe = installDBProbe(t, d.db.DB)
			}

			if tc.duringScriptlet != nil {
				var once sync.Once
				probe.hook = func() { once.Do(func() { tc.duringScriptlet(t, d) }) }
			}

			if tc.checkOwnedPass {
				t.Run("waiting while the finalizer still owns the entries", func(t *testing.T) {
					for _, inst := range tc.instances {
						owner, err := d.owners.TryAcquire(inst.UUID, migration.OwnerFinalize)
						require.NoError(t, err)
						defer d.owners.Release(owner)
					}

					require.NoError(t, d.beginImports(t.Context(), true))
					require.Zero(t, volumeChecks)
					require.Empty(t, importedVolumes)
					require.Empty(t, bootVolumes)
					for _, inst := range tc.instances {
						q, err := d.queue.GetByInstanceUUID(t.Context(), inst.UUID)
						require.NoError(t, err)
						require.Equal(t, api.MIGRATIONSTATUS_WAITING, q.MigrationStatus)
					}
				})
			}

			err = d.beginImports(context.Background(), true)
			tc.assertErr(t, err)
			if tc.checkOwnedPass {
				require.Positive(t, volumeChecks)
			}

			if probe != nil {
				probe.requireNoWait(t)
			}

			// The build folder of each worker image goes when its upload ends, also while the pass context lives on.
			require.Eventually(t, func() bool {
				builds, err := filepath.Glob(filepath.Join(d.os.CacheDir, sys.WorkerImageBuildPrefix+"*"))
				return err == nil && len(builds) == 0
			}, 10*time.Second, 20*time.Millisecond, "a worker image build folder is left after the pass")

			if len(tc.backupErrByTarget) > 0 {
				// The healthy entry has left WAITING. The batch is still mixed.
				require.NoError(t, d.beginImports(context.Background(), true))
			}

			// The creation of a worker clears the record of its instance.
			for _, inst := range tc.instances {
				q, err := d.queue.GetByInstanceUUID(d.ShutdownCtx, inst.UUID)
				require.NoError(t, err)
				if q.MigrationStatus == api.MIGRATIONSTATUS_IDLE {
					_, failed := d.creationFailure(inst.UUID)
					require.False(t, failed)
				}
			}

			if tc.restart {
				for i, want := range []api.MigrationStatusType{api.MIGRATIONSTATUS_IDLE, api.MIGRATIONSTATUS_WAITING, api.MIGRATIONSTATUS_CREATING, api.MIGRATIONSTATUS_CREATING} {
					q, err := d.queue.GetByInstanceUUID(t.Context(), tc.instances[i].UUID)
					require.NoError(t, err)
					require.Equal(t, want, q.MigrationStatus)
				}

				require.Equal(t, map[uuid.UUID]struct{}{tc.instances[2].UUID: {}, tc.instances[3].UUID: {}}, d.strandedCreations)
				require.Zero(t, d.target.GetCachedCreations("tgt"))

				// The forecast counts the reconciled state: the two CREATING entries and the new worker hold three of the
				// four import places of the source, so one more worker fits and a second does not.
				q, err := d.queue.GetByInstanceUUID(t.Context(), tc.instances[1].UUID)
				require.NoError(t, err)
				inst, err := d.instance.GetByUUID(t.Context(), q.InstanceUUID)
				require.NoError(t, err)
				forecast, err := d.queue.NewCreationForecast(t.Context())
				require.NoError(t, err)
				require.Empty(t, forecast.Admit(*q, *inst))
				forecast.Reserve(*q, *inst)
				require.Equal(t, `Waiting to create the migration worker: source "src" has no free import place (import_limit 4, worker_lookahead 0)`, forecast.Admit(*q, *inst))
			}

			// If testing concurrency, assume all queue entries either succeed or for the next run.
			if tc.concurrentCreations > 0 {
				idleCount := 0
				qs, err := d.queue.GetAll(d.ShutdownCtx)
				require.NoError(t, err)
				require.Len(t, tc.instances, len(qs))

				for _, q := range qs {
					if api.MIGRATIONSTATUS_IDLE == q.MigrationStatus {
						idleCount++
					}
				}

				require.Equal(t, tc.concurrentCreations, idleCount)
			} else {
				for instUUID, state := range tc.resultMigrationState {
					q, err := d.queue.GetByInstanceUUID(d.ShutdownCtx, instUUID)
					require.NoError(t, err)

					t.Logf("Result message: %v", q.MigrationStatusMessage)
					require.Equal(t, state, q.MigrationStatus)
				}
			}

			for _, name := range batchNames {
				b, err := d.batch.GetByName(d.ShutdownCtx, name)
				require.NoError(t, err)
				want, ok := tc.resultBatchStates[name]
				if !ok {
					want = tc.resultBatchState
				}

				require.Equal(t, want, b.Status)
				if tc.resultBatchMessage != "" {
					require.Equal(t, tc.resultBatchMessage, b.StatusMessage)
				}
			}

			require.Equal(t, tc.ranCleanup, ranCleanup)

			if tc.hasWorker && tc.digestOverride == nil {
				digest, err := d.os.WorkerDigest("x86_64")
				require.NoError(t, err)
				for _, name := range append(append([]string{}, importedVolumes...), bootVolumes...) {
					require.Equal(t, util.WorkerVolume("x86_64", digest), name)
				}
			}

			if tc.checkImports {
				require.Len(t, importedVolumes, tc.wantImports)
			}

			if tc.hasWorkerVolume {
				require.Empty(t, importedVolumes)
			}

			if tc.hasLegacyWorkerVolume {
				require.Len(t, bootVolumes, len(tc.instances))
			}
		})
	}
}
