package api

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/migration/endpoint/mock"
	"github.com/FuturFusion/migration-manager/internal/properties"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// sourceHostFixture is a daemon with one VMware source, a running batch with two queued VMs and a batch that does not
// run with one queued VM. The source is replaced by a mock that counts its calls.
type sourceHostFixture struct {
	d *Daemon

	vm1 uuid.UUID
	vm2 uuid.UUID
	vm3 uuid.UUID

	connectErr error
	readErr    error
	hosts      map[string]string

	connects    int
	disconnects int
	reads       [][]string
}

func newSourceHostFixture(t *testing.T, connectivity api.ExternalConnectivityStatus) *sourceHostFixture {
	t.Helper()

	return newSourceHostFixtureWith(t, connectivity, `{"endpoint": "bar", "username":"u", "password":"p"}`)
}

func newSourceHostFixtureWith(t *testing.T, connectivity api.ExternalConnectivityStatus, sourceProperties string) *sourceHostFixture {
	t.Helper()

	require.NoError(t, properties.InitDefinitions())

	f := &sourceHostFixture{d: daemonSetup(t), vm1: uuid.New(), vm2: uuid.New(), vm3: uuid.New()}
	ctx := t.Context()

	for name, status := range map[string]api.BatchStatusType{"b1": api.BATCHSTATUS_RUNNING, "b2": api.BATCHSTATUS_DEFINED} {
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

		_, err := f.d.batch.Create(ctx, batch)
		require.NoError(t, err)
		if status != api.BATCHSTATUS_DEFINED {
			_, err = f.d.batch.UpdateStatusByName(ctx, name, status, "")
			require.NoError(t, err)
		}
	}

	sourceEndpoint := func(api.Source) (migration.SourceEndpoint, error) {
		return &mock.SourceEndpointMock{
			ConnectFunc: func(ctx context.Context) error { return nil },
			DoBasicConnectivityCheckFunc: func() (api.ExternalConnectivityStatus, *x509.Certificate) {
				return connectivity, nil
			},
		}, nil
	}

	src := migration.Source{Name: "src", SourceType: api.SOURCETYPE_VMWARE, Properties: json.RawMessage(sourceProperties), EndpointFunc: sourceEndpoint}
	_, err := f.d.source.Create(ctx, src)
	require.NoError(t, err)

	vms := []struct {
		id     uuid.UUID
		name   string
		vmID   string
		batch  string
		status api.MigrationStatusType
	}{
		{id: f.vm1, name: "vm1", vmID: "VirtualMachine:vm-1", batch: "b1", status: api.MIGRATIONSTATUS_IDLE},
		{id: f.vm2, name: "vm2", vmID: "VirtualMachine:vm-2", batch: "b1", status: api.MIGRATIONSTATUS_BACKGROUND_IMPORT},
		{id: f.vm3, name: "vm3", vmID: "VirtualMachine:vm-3", batch: "b2", status: api.MIGRATIONSTATUS_IDLE},
	}

	for _, vm := range vms {
		inst := migration.Instance{
			UUID:                 vm.id,
			Source:               src.Name,
			SourceType:           src.SourceType,
			LastUpdateFromSource: time.Now(),
			Properties:           api.InstanceProperties{InstancePropertiesConfigurable: api.InstancePropertiesConfigurable{Name: vm.name}, Location: "/dc/vm/" + vm.name, SourceSpecificID: vm.vmID, Running: true},
		}

		_, err = f.d.instance.Create(ctx, inst)
		require.NoError(t, err)

		_, err = f.d.queue.CreateEntry(ctx, migration.QueueEntry{
			InstanceUUID:    vm.id,
			BatchName:       vm.batch,
			MigrationStatus: vm.status,
			SecretToken:     uuid.New(),
			ImportStage:     migration.IMPORTSTAGE_BACKGROUND,
			Placement:       api.Placement{TargetName: "tgt", TargetProject: "default", StoragePools: map[string]string{"root": "default"}, Networks: map[string]api.NetworkPlacement{}},
		})
		require.NoError(t, err)
	}

	f.hosts = map[string]string{"VirtualMachine:vm-1": "host-10", "VirtualMachine:vm-2": "host-20"}

	origSource := source.NewVMSource
	t.Cleanup(func() { source.NewVMSource = origSource })
	source.NewVMSource = func(s api.Source) (source.Source, error) {
		require.Equal(t, "src", s.Name)
		return &source.SourceMock{
			ConnectFunc: func(ctx context.Context) error {
				f.connects++
				return f.connectErr
			},
			DisconnectFunc: func(ctx context.Context) error {
				f.disconnects++
				return nil
			},
			GetVMHostsFunc: func(ctx context.Context, sourceSpecificIDs []string) (map[string]string, error) {
				f.reads = append(f.reads, slices.Clone(sourceSpecificIDs))
				if f.readErr != nil {
					return nil, f.readErr
				}

				return f.hosts, nil
			},
		}, nil
	}

	return f
}

func (f *sourceHostFixture) entry(t *testing.T, id uuid.UUID) *migration.QueueEntry {
	t.Helper()

	q, err := f.d.queue.GetByInstanceUUID(t.Context(), id)
	require.NoError(t, err)

	return q
}

// retryNow ends the wait of the source after a failure.
func (f *sourceHostFixture) retryNow() {
	f.d.sourceHostReaders["src"].retryAt = time.Now().Add(-time.Second)
}

func TestReadSourceHosts(t *testing.T) {
	f := newSourceHostFixture(t, api.EXTERNALCONNECTIVITYSTATUS_OK)
	ctx := t.Context()

	// The hosts of the VMs of the running batch are read with one request and stored with the read time.
	start := time.Now().Add(-time.Second)
	require.NoError(t, f.d.readSourceHosts(ctx))
	require.Equal(t, 1, f.connects)
	require.Equal(t, [][]string{{"VirtualMachine:vm-1", "VirtualMachine:vm-2"}}, f.reads)

	vm1 := f.entry(t, f.vm1)
	require.Equal(t, "host-10", vm1.SourceHost)
	require.True(t, vm1.SourceHostReadAt.After(start))
	require.Less(t, time.Since(vm1.SourceHostReadAt), migration.SourceHostMaxAge)
	require.Equal(t, api.MIGRATIONSTATUS_IDLE, vm1.MigrationStatus)

	vm2 := f.entry(t, f.vm2)
	require.Equal(t, "host-20", vm2.SourceHost)
	require.Equal(t, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, vm2.MigrationStatus)

	// The VM of the batch that does not run is not read.
	vm3 := f.entry(t, f.vm3)
	require.Empty(t, vm3.SourceHost)
	require.True(t, vm3.SourceHostReadAt.IsZero())

	// The next run uses the same session, and stores a host that changed. A VM that the source no longer reports keeps
	// its last host and read time.
	f.hosts = map[string]string{"VirtualMachine:vm-1": "host-30"}
	require.NoError(t, f.d.readSourceHosts(ctx))
	require.Equal(t, 1, f.connects)
	require.Equal(t, 0, f.disconnects)
	require.Len(t, f.reads, 2)
	require.Equal(t, "host-30", f.entry(t, f.vm1).SourceHost)
	require.Equal(t, vm2.SourceHost, f.entry(t, f.vm2).SourceHost)
	require.Equal(t, vm2.SourceHostReadAt, f.entry(t, f.vm2).SourceHostReadAt)

	// With no VM left to read, the task logs out and sends no request. An entry that waits for its post-import step
	// copies no disk and needs no host.
	_, err := f.d.queue.UpdateStatusByUUID(ctx, f.vm1, api.MIGRATIONSTATUS_IDLE, "", migration.IMPORTSTAGE_COMPLETE, nil)
	require.NoError(t, err)
	_, err = f.d.queue.UpdateStatusByUUID(ctx, f.vm2, api.MIGRATIONSTATUS_FINISHED, "", migration.IMPORTSTAGE_COMPLETE, nil)
	require.NoError(t, err)

	require.NoError(t, f.d.readSourceHosts(ctx))
	require.Equal(t, 1, f.disconnects)
	require.Len(t, f.reads, 2)

	require.NoError(t, f.d.readSourceHosts(ctx))
	require.Equal(t, 1, f.connects)
	require.Equal(t, 1, f.disconnects)
}

func TestReadSourceHosts_backOff(t *testing.T) {
	f := newSourceHostFixture(t, api.EXTERNALCONNECTIVITYSTATUS_OK)
	ctx := t.Context()

	// A failed connect is tried once more on the next run. After that the task waits.
	f.connectErr = errors.New("connection refused")
	require.Error(t, f.d.readSourceHosts(ctx))
	require.Equal(t, 1, f.connects)
	require.Error(t, f.d.readSourceHosts(ctx))
	require.Equal(t, 2, f.connects)

	for range 3 {
		require.NoError(t, f.d.readSourceHosts(ctx))
	}

	require.Equal(t, 2, f.connects)
	require.Greater(t, time.Until(f.d.sourceHostReaders["src"].retryAt), time.Minute)
	require.Empty(t, f.entry(t, f.vm1).SourceHost)

	// Each further failure doubles the wait.
	f.retryNow()
	require.Error(t, f.d.readSourceHosts(ctx))
	require.Equal(t, 3, f.connects)
	require.Greater(t, time.Until(f.d.sourceHostReaders["src"].retryAt), 3*time.Minute)
	require.NoError(t, f.d.readSourceHosts(ctx))
	require.Equal(t, 3, f.connects)

	// A failed read closes the session and counts as a failure too.
	f.connectErr = nil
	f.readErr = errors.New("session is not authenticated")
	f.retryNow()
	require.Error(t, f.d.readSourceHosts(ctx))
	require.Equal(t, 4, f.connects)
	require.Equal(t, 1, f.disconnects)
	require.Greater(t, time.Until(f.d.sourceHostReaders["src"].retryAt), 7*time.Minute)

	// A success ends the wait.
	f.readErr = nil
	f.retryNow()
	require.NoError(t, f.d.readSourceHosts(ctx))
	require.Equal(t, 5, f.connects)
	require.Equal(t, "host-10", f.entry(t, f.vm1).SourceHost)
	require.Zero(t, f.d.sourceHostReaders["src"].failures)

	// A refused login is never repeated, also not after the wait.
	f.readErr = errors.New("session is not authenticated")
	require.Error(t, f.d.readSourceHosts(ctx))
	require.Equal(t, 2, f.disconnects)

	f.readErr = nil
	f.connectErr = refusedLogin()
	require.NoError(t, f.d.readSourceHosts(ctx))
	require.Equal(t, 6, f.connects)
	require.True(t, f.d.sourceHostReaders["src"].authFailed)

	// The refusal is the stored status of the source now: no later run logs in.
	refused, err := f.d.source.GetByName(ctx, "src")
	require.NoError(t, err)
	require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_AUTH_ERROR, refused.GetExternalConnectivityStatus())
	f.connectErr = nil
	for range 3 {
		require.NoError(t, f.d.readSourceHosts(ctx))
	}

	require.Equal(t, 6, f.connects)

	// The operator saves the source again: its hosts are read again, with a new reader.
	refused.SetExternalConnectivityStatus(api.EXTERNALCONNECTIVITYSTATUS_OK)
	require.NoError(t, f.d.source.Update(ctx, "src", refused, nil))
	require.NoError(t, f.d.readSourceHosts(ctx))
	require.Equal(t, 7, f.connects)
	require.False(t, f.d.sourceHostReaders["src"].authFailed)
}

func TestReadSourceHosts_unreachableSource(t *testing.T) {
	f := newSourceHostFixture(t, api.EXTERNALCONNECTIVITYSTATUS_CANNOT_CONNECT)

	// A source whose stored status is not OK gets no login.
	require.NoError(t, f.d.readSourceHosts(t.Context()))
	require.Zero(t, f.connects)
	require.Empty(t, f.reads)
	require.Empty(t, f.entry(t, f.vm1).SourceHost)
}

func TestSourceHostRetryDelay(t *testing.T) {
	require.Equal(t, time.Duration(0), sourceHostRetryDelay(1))
	require.Equal(t, 2*time.Minute, sourceHostRetryDelay(2))
	require.Equal(t, 4*time.Minute, sourceHostRetryDelay(3))
	require.Equal(t, 32*time.Minute, sourceHostRetryDelay(6))
	require.Equal(t, time.Hour, sourceHostRetryDelay(7))
	require.Equal(t, time.Hour, sourceHostRetryDelay(40))
}

func TestReadSourceHosts_noHostLimit(t *testing.T) {
	f := newSourceHostFixtureWith(t, api.EXTERNALCONNECTIVITYSTATUS_OK, `{"endpoint": "bar", "username":"u", "password":"p", "host_session_limit": -1, "host_nfc_memory_limit_mib": -1}`)

	require.NoError(t, f.d.readSourceHosts(t.Context()))
	require.Zero(t, f.connects)
	require.Empty(t, f.reads)
}

// TestReadSourceHosts_oneHostCap checks that either host cap alone makes the task read the hosts: the memory budget
// needs the host as much as the session limit does.
func TestReadSourceHosts_oneHostCap(t *testing.T) {
	for _, caps := range []string{`"host_session_limit": -1`, `"host_nfc_memory_limit_mib": -1`, `"host_session_limit": -1, "host_nfc_memory_limit_mib": 96`} {
		t.Run(caps, func(t *testing.T) {
			f := newSourceHostFixtureWith(t, api.EXTERNALCONNECTIVITYSTATUS_OK, `{"endpoint": "bar", "username":"u", "password":"p", `+caps+`}`)

			require.NoError(t, f.d.readSourceHosts(t.Context()))
			require.Equal(t, 1, f.connects)
			require.Equal(t, [][]string{{"VirtualMachine:vm-1", "VirtualMachine:vm-2"}}, f.reads)
			require.Equal(t, "host-10", f.entry(t, f.vm1).SourceHost)
		})
	}
}

func TestReadSourceHosts_storedPropertiesWithoutDefaults(t *testing.T) {
	f := newSourceHostFixture(t, api.EXTERNALCONNECTIVITYSTATUS_OK)
	ctx := t.Context()

	// A source from before a default existed: its stored properties are not what SetDefaults would write.
	src, err := f.d.source.GetByName(ctx, "src")
	require.NoError(t, err)
	stored := bytes.Replace(src.Properties, []byte(`,"disk_library":"openvddk"`), nil, 1)
	require.NotEqual(t, string(src.Properties), string(stored))
	_, err = f.d.db.DB.ExecContext(ctx, "UPDATE sources SET properties = ? WHERE name = ?", stored, "src")
	require.NoError(t, err)

	// The session is still held between runs.
	require.NoError(t, f.d.readSourceHosts(ctx))
	require.NoError(t, f.d.readSourceHosts(ctx))
	require.Equal(t, 1, f.connects)
	require.Equal(t, 0, f.disconnects)

	// A refused login is still not repeated.
	f.readErr = errors.New("session is not authenticated")
	require.Error(t, f.d.readSourceHosts(ctx))
	f.readErr = nil
	f.connectErr = refusedLogin()
	require.NoError(t, f.d.readSourceHosts(ctx))
	require.Equal(t, 2, f.connects)
	f.connectErr = nil
	for range 3 {
		require.NoError(t, f.d.readSourceHosts(ctx))
	}

	require.Equal(t, 2, f.connects)
}

func TestReadSourceHosts_readErrorIsNotRefusedLogin(t *testing.T) {
	f := newSourceHostFixture(t, api.EXTERNALCONNECTIVITYSTATUS_OK)
	ctx := t.Context()

	require.NoError(t, f.d.readSourceHosts(ctx))

	// A read error on an open session is not a refused login, also when its text looks like one.
	f.readErr = errors.New("ServerFaultCode: not authorized")
	require.Error(t, f.d.readSourceHosts(ctx))
	require.Equal(t, 1, f.disconnects)
	require.False(t, f.d.sourceHostReaders["src"].authFailed)

	f.readErr = nil
	require.NoError(t, f.d.readSourceHosts(ctx))
	require.Equal(t, 2, f.connects)
}

func TestReadSourceHosts_changedSourceLogsOut(t *testing.T) {
	f := newSourceHostFixture(t, api.EXTERNALCONNECTIVITYSTATUS_OK)
	ctx := t.Context()

	require.NoError(t, f.d.readSourceHosts(ctx))
	require.Equal(t, 1, f.connects)

	src, err := f.d.source.GetByName(ctx, "src")
	require.NoError(t, err)
	changed := bytes.Replace(src.Properties, []byte(`"sync_limit":1`), []byte(`"sync_limit":2`), 1)
	require.NotEqual(t, string(src.Properties), string(changed))
	_, err = f.d.db.DB.ExecContext(ctx, "UPDATE sources SET properties = ? WHERE name = ?", changed, "src")
	require.NoError(t, err)

	// The session of the old configuration is closed, and the new configuration logs in again.
	require.NoError(t, f.d.readSourceHosts(ctx))
	require.Equal(t, 1, f.disconnects)
	require.Equal(t, 2, f.connects)
}

func TestReadSourceHosts_parallelSources(t *testing.T) {
	f := newSourceHostFixture(t, api.EXTERNALCONNECTIVITYSTATUS_OK)
	ctx := t.Context()

	endpoint := func(api.Source) (migration.SourceEndpoint, error) {
		return &mock.SourceEndpointMock{
			ConnectFunc: func(ctx context.Context) error { return nil },
			DoBasicConnectivityCheckFunc: func() (api.ExternalConnectivityStatus, *x509.Certificate) {
				return api.EXTERNALCONNECTIVITYSTATUS_OK, nil
			},
		}, nil
	}

	_, err := f.d.source.Create(ctx, migration.Source{Name: "src2", SourceType: api.SOURCETYPE_VMWARE, Properties: json.RawMessage(`{"endpoint": "bar2", "username":"u", "password":"p"}`), EndpointFunc: endpoint})
	require.NoError(t, err)

	vm9 := uuid.New()
	_, err = f.d.instance.Create(ctx, migration.Instance{
		UUID:                 vm9,
		Source:               "src2",
		SourceType:           api.SOURCETYPE_VMWARE,
		LastUpdateFromSource: time.Now(),
		Properties:           api.InstanceProperties{InstancePropertiesConfigurable: api.InstancePropertiesConfigurable{Name: "vm9"}, Location: "/dc/vm/vm9", SourceSpecificID: "VirtualMachine:vm-9", Running: true},
	})
	require.NoError(t, err)

	_, err = f.d.queue.CreateEntry(ctx, migration.QueueEntry{
		InstanceUUID:    vm9,
		BatchName:       "b1",
		MigrationStatus: api.MIGRATIONSTATUS_IDLE,
		SecretToken:     uuid.New(),
		ImportStage:     migration.IMPORTSTAGE_BACKGROUND,
		Placement:       api.Placement{TargetName: "tgt", TargetProject: "default", StoragePools: map[string]string{"root": "default"}, Networks: map[string]api.NetworkPlacement{}},
	})
	require.NoError(t, err)

	// Each read waits until the read of the other source has started: a task that reads the sources one after the
	// other runs into the timeout.
	started := map[string]chan struct{}{"src": make(chan struct{}), "src2": make(chan struct{})}
	other := map[string]string{"src": "src2", "src2": "src"}
	hosts := map[string]map[string]string{
		"src":  {"VirtualMachine:vm-1": "host-10", "VirtualMachine:vm-2": "host-20"},
		"src2": {"VirtualMachine:vm-9": "host-90"},
	}

	source.NewVMSource = func(s api.Source) (source.Source, error) {
		return &source.SourceMock{
			ConnectFunc:    func(ctx context.Context) error { return nil },
			DisconnectFunc: func(ctx context.Context) error { return nil },
			GetVMHostsFunc: func(ctx context.Context, sourceSpecificIDs []string) (map[string]string, error) {
				close(started[s.Name])
				select {
				case <-started[other[s.Name]]:
					return hosts[s.Name], nil
				case <-time.After(5 * time.Second):
					return nil, errors.New("the sources were not read in parallel")
				}
			},
		}, nil
	}

	require.NoError(t, f.d.readSourceHosts(ctx))
	require.Equal(t, "host-10", f.entry(t, f.vm1).SourceHost)
	require.Equal(t, "host-90", f.entry(t, vm9).SourceHost)
}
