package api

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/migration/endpoint/mock"
	"github.com/FuturFusion/migration-manager/internal/properties"
	"github.com/FuturFusion/migration-manager/internal/server/response"
	"github.com/FuturFusion/migration-manager/internal/server/util"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/internal/target"
	"github.com/FuturFusion/migration-manager/internal/transaction"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// adminFixture is a daemon with one VMware source and one instance that is not queued.
type adminFixture struct {
	d    *Daemon
	inst migration.Instance
}

func okSourceEndpoint(api.Source) (migration.SourceEndpoint, error) {
	return &mock.SourceEndpointMock{
		ConnectFunc: func(ctx context.Context) error { return nil },
		DoBasicConnectivityCheckFunc: func() (api.ExternalConnectivityStatus, *x509.Certificate) {
			return api.EXTERNALCONNECTIVITYSTATUS_OK, nil
		},
	}, nil
}

func newAdminFixture(t *testing.T, running bool) adminFixture {
	t.Helper()
	require.NoError(t, properties.InitDefinitions())

	d := daemonSetup(t)
	_, err := d.source.Create(t.Context(), migration.Source{
		Name:         "src",
		SourceType:   api.SOURCETYPE_VMWARE,
		Properties:   json.RawMessage(`{"endpoint":"bar","username":"u","password":"p"}`),
		EndpointFunc: okSourceEndpoint,
	})
	require.NoError(t, err)

	id := uuid.New()
	inst := migration.Instance{
		UUID: id,
		Properties: api.InstanceProperties{
			InstancePropertiesConfigurable: api.InstancePropertiesConfigurable{Name: "vm1"},
			UUID:                           id,
			Location:                       "/path/to/vm1",
			Running:                        running,
		},
		Source:     "src",
		SourceType: api.SOURCETYPE_VMWARE,
	}

	_, err = d.instance.Create(t.Context(), inst)
	require.NoError(t, err)

	return adminFixture{d: d, inst: inst}
}

// useSource makes every VMware source connection return the mock; trackSourceConnections checks the disconnects.
func useSource(t *testing.T, build func(connect func(context.Context) error, disconnect func(context.Context) error) *source.SourceMock) {
	t.Helper()
	orig := source.NewVMSource
	t.Cleanup(func() { source.NewVMSource = orig })

	connect, disconnect := trackSourceConnections(t)
	source.NewVMSource = func(api.Source) (source.Source, error) {
		return build(connect, disconnect), nil
	}
}

// post sends a request without the test helpers that stop the test, so a goroutine can call it.
func post(client *http.Client, url string) (int, string, error) {
	req, err := http.NewRequest(http.MethodPost, url, nil)
	if err != nil {
		return 0, "", err
	}

	resp, err := client.Do(req)
	if err != nil {
		return 0, "", err
	}

	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	return resp.StatusCode, string(body), err
}

type answer struct {
	code int
	body string
	err  error
}

func postAsync(client *http.Client, url string) chan answer {
	done := make(chan answer, 1)
	go func() {
		code, body, err := post(client, url)
		done <- answer{code: code, body: body, err: err}
	}()

	return done
}

func waitAnswer(t *testing.T, done chan answer) answer {
	t.Helper()
	select {
	case a := <-done:
		require.NoError(t, a.err)
		return a
	case <-time.After(10 * time.Second):
		t.Fatal("The request did not end")
		return answer{}
	}
}

func waitEntered(t *testing.T, entered, release chan struct{}) {
	t.Helper()
	// A test that fails before it releases the fake must not leave the request blocked for the server shutdown.
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})

	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("The source call did not start")
	}
}

// requireDatabaseFree reads the instance with a short deadline: an open transaction of the request under test holds the
// only database connection and makes the read fail.
func requireDatabaseFree(t *testing.T, d *Daemon, id uuid.UUID) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	_, err := d.instance.GetByUUID(ctx, id)
	require.NoError(t, err, "a request holds the database connection during its source call")
}

// requireReserved checks that the instance is reserved: no delete, no queue entry and no second action.
func requireReserved(t *testing.T, d *Daemon, id uuid.UUID) {
	t.Helper()
	require.ErrorIs(t, d.instance.DeleteByUUID(t.Context(), id), migration.ErrEntryBusy)

	err := transaction.Do(t.Context(), func(ctx context.Context) error {
		_, err := d.queue.CreateEntry(ctx, migration.QueueEntry{InstanceUUID: id, BatchName: "b1"})
		return err
	})
	require.ErrorIs(t, err, migration.ErrEntryBusy)

	_, err = d.queue.ReserveInstance(t.Context(), id, migration.OwnerAdmin)
	require.ErrorIs(t, err, migration.ErrEntryBusy)
}

func requireFree(t *testing.T, d *Daemon, id uuid.UUID) {
	t.Helper()
	owner, err := d.queue.ReserveInstance(t.Context(), id, migration.OwnerAdmin)
	require.NoError(t, err)
	d.queue.ReleaseInstance(owner)
}

func TestInstancePowerCallsTheSourceOutsideATransaction(t *testing.T) {
	require.NoError(t, properties.InitDefinitions())
	d := daemonSetup(t)
	createInventorySource(t, d, "src")
	f := adminFixture{d: d, inst: createInventoryInstance(t, d, "src", "vm1", "vm-1", "n1")}
	network := createInventoryNetwork(t, d, "src", "n1", api.NetworkPlacement{Network: "target1", NICType: api.INCUSNICTYPE_BRIDGED})

	entered, release := make(chan struct{}), make(chan struct{})
	useSource(t, func(connect func(context.Context) error, disconnect func(context.Context) error) *source.SourceMock {
		return &source.SourceMock{
			TimeoutFunc:    func() time.Duration { return time.Minute },
			ConnectFunc:    connect,
			DisconnectFunc: disconnect,
			PowerOnVMFunc: func(ctx context.Context, id uuid.UUID) error {
				close(entered)
				<-release
				return nil
			},
		}
	})

	client, baseURL := startTestDaemon(t, f.d, []APIEndpoint{instancePowerCmd}, nil)
	done := postAsync(client, fmt.Sprintf("%s/1.0/instances/%s/:power?state=on", baseURL, f.inst.UUID))
	waitEntered(t, entered, release)

	requireDatabaseFree(t, f.d, f.inst.UUID)
	requireReserved(t, f.d, f.inst.UUID)

	// A source sync that no longer finds the VM keeps going when the delete of the reserved instance is refused, and it
	// keeps the record and the network that the record uses, with its placement.
	_, _, err := f.d.syncSourceData(t.Context(), inventoryReads(t, f.d, "src"),
		map[string]map[uuid.UUID]migration.Instance{"src": {}},
		map[string]map[string]migration.Network{"src": {}}, nil, nil)
	require.NoError(t, err)
	_, err = f.d.instance.GetByUUID(t.Context(), f.inst.UUID)
	require.NoError(t, err)
	kept, err := f.d.network.GetByNameAndSource(t.Context(), "n1", "src")
	require.NoError(t, err)
	require.Equal(t, network.UUID, kept.UUID)
	require.Equal(t, network.Overrides, kept.Overrides)

	close(release)
	a := waitAnswer(t, done)
	require.Equal(t, http.StatusOK, a.code, a.body)
	requireFree(t, f.d, f.inst.UUID)
}

func TestInstancePowerStoresTheRequestedState(t *testing.T) {
	for _, tc := range []struct {
		running bool
		state   api.PowerState
	}{
		{running: true, state: api.PowerStateOn},
		{running: false, state: api.PowerStateOn},
		{running: false, state: api.PowerStateOff},
		{running: true, state: api.PowerStateOff},
	} {
		t.Run(fmt.Sprintf("%v-%s", tc.running, tc.state), func(t *testing.T) {
			f := newAdminFixture(t, tc.running)
			useSource(t, func(connect func(context.Context) error, disconnect func(context.Context) error) *source.SourceMock {
				return &source.SourceMock{
					TimeoutFunc:    func() time.Duration { return time.Minute },
					ConnectFunc:    connect,
					DisconnectFunc: disconnect,
					PowerOnVMFunc:  func(context.Context, uuid.UUID) error { return nil },
					PowerOffVMFunc: func(context.Context, uuid.UUID) error { return nil },
				}
			})

			client, baseURL := startTestDaemon(t, f.d, []APIEndpoint{instancePowerCmd}, nil)
			a := waitAnswer(t, postAsync(client, fmt.Sprintf("%s/1.0/instances/%s/:power?state=%s", baseURL, f.inst.UUID, tc.state)))
			require.Equal(t, http.StatusOK, a.code, a.body)

			inst, err := f.d.instance.GetByUUID(t.Context(), f.inst.UUID)
			require.NoError(t, err)
			require.Equal(t, tc.state == api.PowerStateOn, inst.Properties.Running)
			requireFree(t, f.d, f.inst.UUID)
		})
	}
}

func TestInstancePowerFailureReleasesTheInstance(t *testing.T) {
	f := newAdminFixture(t, false)
	useSource(t, func(connect func(context.Context) error, disconnect func(context.Context) error) *source.SourceMock {
		return &source.SourceMock{
			TimeoutFunc:    func() time.Duration { return time.Minute },
			ConnectFunc:    connect,
			DisconnectFunc: disconnect,
			PowerOnVMFunc:  func(context.Context, uuid.UUID) error { return fmt.Errorf("vCenter refused") },
		}
	})

	client, baseURL := startTestDaemon(t, f.d, []APIEndpoint{instancePowerCmd}, nil)
	a := waitAnswer(t, postAsync(client, fmt.Sprintf("%s/1.0/instances/%s/:power?state=on", baseURL, f.inst.UUID)))
	require.Equal(t, http.StatusInternalServerError, a.code, a.body)
	require.Contains(t, a.body, "vCenter refused")

	inst, err := f.d.instance.GetByUUID(t.Context(), f.inst.UUID)
	require.NoError(t, err)
	require.False(t, inst.Properties.Running)
	requireFree(t, f.d, f.inst.UUID)
}

func TestReserveInstanceRefusesAnOpenTransaction(t *testing.T) {
	f := newAdminFixture(t, false)

	// The reservation takes the worker lock before the database: it refuses a caller that holds a transaction.
	err := transaction.Do(t.Context(), func(ctx context.Context) error {
		_, err := f.d.queue.ReserveInstance(ctx, f.inst.UUID, migration.OwnerAdmin)
		return err
	})
	require.ErrorContains(t, err, "inside an open transaction")
	requireFree(t, f.d, f.inst.UUID)

	// A failed transaction installs no owner.
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = f.d.queue.ReserveInstance(canceled, f.inst.UUID, migration.OwnerAdmin)
	require.Error(t, err)
	requireFree(t, f.d, f.inst.UUID)

	// An instance that does not exist gets no owner.
	_, err = f.d.queue.ReserveInstance(t.Context(), uuid.New(), migration.OwnerAdmin)
	require.ErrorIs(t, err, migration.ErrNotFound)
}

func TestInstancePowerRefusesASourceEndpointChangeDuringTheCall(t *testing.T) {
	f := newAdminFixture(t, false)
	entered, release := make(chan struct{}), make(chan struct{})
	useSource(t, func(connect func(context.Context) error, disconnect func(context.Context) error) *source.SourceMock {
		return &source.SourceMock{
			TimeoutFunc:    func() time.Duration { return time.Minute },
			ConnectFunc:    connect,
			DisconnectFunc: disconnect,
			PowerOnVMFunc: func(ctx context.Context, id uuid.UUID) error {
				close(entered)
				<-release
				return nil
			},
		}
	})

	client, baseURL := startTestDaemon(t, f.d, []APIEndpoint{instancePowerCmd}, nil)
	done := postAsync(client, fmt.Sprintf("%s/1.0/instances/%s/:power?state=on", baseURL, f.inst.UUID))
	waitEntered(t, entered, release)

	// The source gets another endpoint under the same name during the call: the answer came from the old endpoint.
	src, err := f.d.source.GetByName(t.Context(), "src")
	require.NoError(t, err)
	src.Properties = json.RawMessage(`{"endpoint":"other","username":"u","password":"p"}`)
	require.NoError(t, f.d.source.Update(t.Context(), "src", src, nil))

	close(release)
	a := waitAnswer(t, done)
	require.Equal(t, http.StatusBadRequest, a.code, a.body)
	require.Contains(t, a.body, "changed during the source call")

	inst, err := f.d.instance.GetByUUID(t.Context(), f.inst.UUID)
	require.NoError(t, err)
	require.False(t, inst.Properties.Running)
	requireFree(t, f.d, f.inst.UUID)
}

func TestInstancePowerRefusesASourceChangeDuringTheCall(t *testing.T) {
	f := newAdminFixture(t, false)
	_, err := f.d.source.Create(t.Context(), migration.Source{
		Name:         "src2",
		SourceType:   api.SOURCETYPE_VMWARE,
		Properties:   json.RawMessage(`{"endpoint":"baz","username":"u","password":"p"}`),
		EndpointFunc: okSourceEndpoint,
	})
	require.NoError(t, err)

	entered, release := make(chan struct{}), make(chan struct{})
	useSource(t, func(connect func(context.Context) error, disconnect func(context.Context) error) *source.SourceMock {
		return &source.SourceMock{
			TimeoutFunc:    func() time.Duration { return time.Minute },
			ConnectFunc:    connect,
			DisconnectFunc: disconnect,
			PowerOnVMFunc: func(ctx context.Context, id uuid.UUID) error {
				close(entered)
				<-release
				return nil
			},
		}
	})

	client, baseURL := startTestDaemon(t, f.d, []APIEndpoint{instancePowerCmd}, nil)
	done := postAsync(client, fmt.Sprintf("%s/1.0/instances/%s/:power?state=on", baseURL, f.inst.UUID))
	waitEntered(t, entered, release)

	// A source sync moves the VM to another source during the call: the answer of the old source is not about it.
	inst, err := f.d.instance.GetByUUID(t.Context(), f.inst.UUID)
	require.NoError(t, err)
	inst.Source = "src2"
	require.NoError(t, f.d.instance.Update(t.Context(), inst, false))

	close(release)
	a := waitAnswer(t, done)
	require.Equal(t, http.StatusBadRequest, a.code, a.body)
	require.Contains(t, a.body, "moved to source")

	inst, err = f.d.instance.GetByUUID(t.Context(), f.inst.UUID)
	require.NoError(t, err)
	require.False(t, inst.Properties.Running)
	requireFree(t, f.d, f.inst.UUID)
}

func TestInstanceEnableBackgroundImportCallsTheSourceOutsideATransaction(t *testing.T) {
	f := newAdminFixture(t, false)
	entered, release := make(chan struct{}), make(chan struct{})
	useSource(t, func(connect func(context.Context) error, disconnect func(context.Context) error) *source.SourceMock {
		return &source.SourceMock{
			TimeoutFunc:    func() time.Duration { return time.Minute },
			ConnectFunc:    connect,
			DisconnectFunc: disconnect,
			EnableBackgroundImportFunc: func(ctx context.Context, id uuid.UUID) error {
				close(entered)
				<-release
				return nil
			},
		}
	})

	client, baseURL := startTestDaemon(t, f.d, []APIEndpoint{instanceEnableBackgroundImportCmd}, nil)
	done := postAsync(client, fmt.Sprintf("%s/1.0/instances/%s/:enable-background-import", baseURL, f.inst.UUID))
	waitEntered(t, entered, release)

	requireDatabaseFree(t, f.d, f.inst.UUID)
	requireReserved(t, f.d, f.inst.UUID)

	close(release)
	a := waitAnswer(t, done)
	require.Equal(t, http.StatusOK, a.code, a.body)
	inst, err := f.d.instance.GetByUUID(t.Context(), f.inst.UUID)
	require.NoError(t, err)
	require.True(t, inst.Properties.BackgroundImport)
	requireFree(t, f.d, f.inst.UUID)
}

func TestInstanceResetBackgroundImportCallsTheSourceOutsideATransaction(t *testing.T) {
	f := newAdminFixture(t, false)
	entered, release := make(chan struct{}), make(chan struct{})
	useSource(t, func(connect func(context.Context) error, disconnect func(context.Context) error) *source.SourceMock {
		return &source.SourceMock{
			TimeoutFunc:    func() time.Duration { return time.Minute },
			ConnectFunc:    connect,
			DisconnectFunc: disconnect,
			GetBackgroundImportFunc: func(ctx context.Context, id uuid.UUID) (bool, error) {
				close(entered)
				<-release
				return true, nil
			},
		}
	})

	client, baseURL := startTestDaemon(t, f.d, []APIEndpoint{instanceResetBackgroundImportCmd}, nil)
	done := postAsync(client, fmt.Sprintf("%s/1.0/instances/%s/:reset-background-import", baseURL, f.inst.UUID))
	waitEntered(t, entered, release)

	// The check takes no owner: it only reads the source.
	requireDatabaseFree(t, f.d, f.inst.UUID)
	requireFree(t, f.d, f.inst.UUID)

	close(release)
	a := waitAnswer(t, done)
	require.Equal(t, http.StatusOK, a.code, a.body)
	inst, err := f.d.instance.GetByUUID(t.Context(), f.inst.UUID)
	require.NoError(t, err)
	require.True(t, inst.Properties.BackgroundImport)
}

func TestInstanceResetBackgroundImportRefusesAReplacedInstance(t *testing.T) {
	f := newAdminFixture(t, false)
	useSource(t, func(connect func(context.Context) error, disconnect func(context.Context) error) *source.SourceMock {
		return &source.SourceMock{
			TimeoutFunc:    func() time.Duration { return time.Minute },
			ConnectFunc:    connect,
			DisconnectFunc: disconnect,
			GetBackgroundImportFunc: func(ctx context.Context, id uuid.UUID) (bool, error) {
				// A source sync deletes the instance and imports it again during the check.
				err := f.d.instance.DeleteByUUID(ctx, id)
				if err != nil {
					return false, err
				}

				_, err = f.d.instance.Create(ctx, f.inst)
				return true, err
			},
		}
	})

	client, baseURL := startTestDaemon(t, f.d, []APIEndpoint{instanceResetBackgroundImportCmd}, nil)
	a := waitAnswer(t, postAsync(client, fmt.Sprintf("%s/1.0/instances/%s/:reset-background-import", baseURL, f.inst.UUID)))
	require.Equal(t, http.StatusBadRequest, a.code, a.body)
	require.Contains(t, a.body, "was replaced")

	inst, err := f.d.instance.GetByUUID(t.Context(), f.inst.UUID)
	require.NoError(t, err)
	require.False(t, inst.Properties.BackgroundImport)
}

func TestAdminActionRefusesAQueuedInstance(t *testing.T) {
	f := newAdminFixture(t, false)
	useSource(t, func(connect func(context.Context) error, disconnect func(context.Context) error) *source.SourceMock {
		return &source.SourceMock{
			TimeoutFunc:    func() time.Duration { return time.Minute },
			ConnectFunc:    connect,
			DisconnectFunc: disconnect,
		}
	})

	_, err := f.d.batch.Create(t.Context(), migration.Batch{
		Name: "b1",
		Defaults: api.BatchDefaults{
			Placement: api.BatchPlacement{Target: "default", TargetProject: "default", StoragePool: "default"},
		},
		Status:            api.BATCHSTATUS_DEFINED,
		IncludeExpression: "true",
		Config: api.BatchConfig{
			BackgroundSyncInterval:   api.AsDuration(10 * time.Minute),
			FinalBackgroundSyncLimit: api.AsDuration(10 * time.Minute),
		},
	})
	require.NoError(t, err)

	// A batch start refuses an instance that an administrative action holds, and starts nothing.
	owner, err := f.d.queue.ReserveInstance(t.Context(), f.inst.UUID, migration.OwnerAdmin)
	require.NoError(t, err)
	_, err = f.d.batch.StartBatchByName(t.Context(), "b1", f.d.window, f.d.network, f.d.queue)
	f.d.queue.ReleaseInstance(owner)
	require.ErrorIs(t, err, migration.ErrEntryBusy)
	batch, err := f.d.batch.GetByName(t.Context(), "b1")
	require.NoError(t, err)
	require.Equal(t, api.BATCHSTATUS_DEFINED, batch.Status)

	_, err = f.d.queue.CreateEntry(t.Context(), migration.QueueEntry{
		InstanceUUID:    f.inst.UUID,
		BatchName:       "b1",
		MigrationStatus: api.MIGRATIONSTATUS_WAITING,
		ImportStage:     migration.IMPORTSTAGE_BACKGROUND,
		SecretToken:     uuid.New(),
		Placement:       api.Placement{TargetName: "tgt", TargetProject: "default", StoragePools: map[string]string{"root": "default"}, Networks: map[string]api.NetworkPlacement{}},
	})
	require.NoError(t, err)

	client, baseURL := startTestDaemon(t, f.d, []APIEndpoint{instancePowerCmd, instanceEnableBackgroundImportCmd}, nil)
	for _, path := range []string{":power?state=on", ":enable-background-import"} {
		a := waitAnswer(t, postAsync(client, fmt.Sprintf("%s/1.0/instances/%s/%s", baseURL, f.inst.UUID, path)))
		require.NotEqual(t, http.StatusOK, a.code, path)
		require.Contains(t, a.body, "Cannot perform action on migrating instance", path)
	}

	// A refused reservation leaves nothing behind.
	require.NoError(t, f.d.queue.DeleteByUUID(t.Context(), f.inst.UUID))
	requireFree(t, f.d, f.inst.UUID)
}

func TestSourcePutChecksConnectivityOutsideATransaction(t *testing.T) {
	f := newAdminFixture(t, false)
	entered, release := make(chan struct{}), make(chan struct{})
	connects := 0
	useSource(t, func(connect func(context.Context) error, disconnect func(context.Context) error) *source.SourceMock {
		return &source.SourceMock{
			DoBasicConnectivityCheckFunc: func() (api.ExternalConnectivityStatus, *x509.Certificate) {
				return api.EXTERNALCONNECTIVITYSTATUS_OK, nil
			},
			ConnectFunc: func(ctx context.Context) error {
				connects++
				if connects == 1 {
					close(entered)
					<-release
				}

				return nil
			},
			// The PUT syncs the source after the update: report the fixture's own VM, so that the sync changes nothing.
			GetAllVMsFunc: func(ctx context.Context, sourceSpecificIDs ...string) (migration.Instances, migration.Networks, migration.Warnings, error) {
				return migration.Instances{f.inst}, nil, nil, nil
			},
			TimeoutFunc:    func() time.Duration { return time.Minute },
			DisconnectFunc: func(ctx context.Context) error { return nil },
		}
	})

	client, baseURL := startTestDaemon(t, f.d, []APIEndpoint{sourceCmd}, nil)
	put := func(body string) chan answer {
		done := make(chan answer, 1)
		go func() {
			req, err := http.NewRequest(http.MethodPut, baseURL+"/1.0/sources/src", strings.NewReader(body))
			if err != nil {
				done <- answer{err: err}
				return
			}

			resp, err := client.Do(req)
			if err != nil {
				done <- answer{err: err}
				return
			}

			defer func() { _ = resp.Body.Close() }()
			b, err := io.ReadAll(resp.Body)
			done <- answer{code: resp.StatusCode, body: string(b), err: err}
		}()

		return done
	}

	props := `{"endpoint":"bar","username":"u","password":"p2"}`
	done := put(`{"name":"src","properties":` + props + `}`)
	waitEntered(t, entered, release)
	requireDatabaseFree(t, f.d, f.inst.UUID)

	// A change during the check: the request must not overwrite it.
	changed, err := f.d.source.GetByName(t.Context(), "src")
	require.NoError(t, err)
	changed.Properties = json.RawMessage(`{"endpoint":"bar","username":"other","password":"p"}`)
	require.NoError(t, f.d.source.Update(t.Context(), "src", changed, nil))

	close(release)
	a := waitAnswer(t, done)
	require.Equal(t, http.StatusPreconditionFailed, a.code, a.body)

	stored, err := f.d.source.GetByName(t.Context(), "src")
	require.NoError(t, err)
	require.Contains(t, string(stored.Properties), `"other"`)

	// Without a change, the request stores its properties.
	a = waitAnswer(t, put(`{"name":"src","properties":`+props+`}`))
	require.Equal(t, http.StatusCreated, a.code, a.body)
	stored, err = f.d.source.GetByName(t.Context(), "src")
	require.NoError(t, err)
	require.Contains(t, string(stored.Properties), `"p2"`)
}

func TestSourcePutRefusesASourceRenamedDuringTheCheck(t *testing.T) {
	f := newAdminFixture(t, false)
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	useSource(t, func(connect func(context.Context) error, disconnect func(context.Context) error) *source.SourceMock {
		return &source.SourceMock{
			DoBasicConnectivityCheckFunc: func() (api.ExternalConnectivityStatus, *x509.Certificate) {
				return api.EXTERNALCONNECTIVITYSTATUS_OK, nil
			},
			ConnectFunc: func(ctx context.Context) error {
				once.Do(func() {
					close(entered)
					<-release
				})

				return nil
			},
		}
	})

	client, baseURL := startTestDaemon(t, f.d, []APIEndpoint{sourceCmd}, nil)
	done := putAsync(client, baseURL+"/1.0/sources/src", `{"name":"src","properties":{"endpoint":"bar","username":"u","password":"p2"}}`)
	waitEntered(t, entered, release)

	// The source gets another name during the check: the request must not create or change a source.
	renamed, err := f.d.source.GetByName(t.Context(), "src")
	require.NoError(t, err)
	renamed.Name = "src-renamed"
	require.NoError(t, f.d.source.Update(t.Context(), "src", renamed, nil))

	close(release)
	a := waitAnswer(t, done)
	require.Equal(t, http.StatusPreconditionFailed, a.code, a.body)

	_, err = f.d.source.GetByName(t.Context(), "src")
	require.ErrorIs(t, err, migration.ErrNotFound)
	stored, err := f.d.source.GetByName(t.Context(), "src-renamed")
	require.NoError(t, err)
	require.Contains(t, string(stored.Properties), `"p"`)
}

func TestStoreOIDCTargetKeepsANewerChange(t *testing.T) {
	d := daemonSetup(t)
	seedDBWithConnectivityTarget(t, d)

	// The OIDC login reads the target, then an administrator changes it before the login stores its result.
	read, err := d.target.GetByName(t.Context(), "foo")
	require.NoError(t, err)
	checkedHash, err := util.EtagHash(read)
	require.NoError(t, err)

	changed, err := d.target.GetByName(t.Context(), "foo")
	require.NoError(t, err)
	changed.SetExternalConnectivityStatus(api.EXTERNALCONNECTIVITYSTATUS_AUTH_ERROR)
	require.NoError(t, d.target.Update(t.Context(), "foo", changed))

	read.SetExternalConnectivityStatus(api.EXTERNALCONNECTIVITYSTATUS_OK)
	require.NoError(t, storeOIDCTarget(t.Context(), d, "foo", read, checkedHash))
	stored, err := d.target.GetByName(t.Context(), "foo")
	require.NoError(t, err)
	require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_AUTH_ERROR, stored.GetExternalConnectivityStatus())

	// With no change since its read, the login stores its result.
	checkedHash, err = util.EtagHash(stored)
	require.NoError(t, err)
	stored.SetExternalConnectivityStatus(api.EXTERNALCONNECTIVITYSTATUS_OK)
	require.NoError(t, storeOIDCTarget(t.Context(), d, "foo", stored, checkedHash))
	stored, err = d.target.GetByName(t.Context(), "foo")
	require.NoError(t, err)
	require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_OK, stored.GetExternalConnectivityStatus())
}

// putAsync sends a PUT request from another goroutine.
func putAsync(client *http.Client, url string, body string) chan answer {
	done := make(chan answer, 1)
	go func() {
		req, err := http.NewRequest(http.MethodPut, url, strings.NewReader(body))
		if err != nil {
			done <- answer{err: err}
			return
		}

		resp, err := client.Do(req)
		if err != nil {
			done <- answer{err: err}
			return
		}

		defer func() { _ = resp.Body.Close() }()
		b, err := io.ReadAll(resp.Body)
		done <- answer{code: resp.StatusCode, body: string(b), err: err}
	}()

	return done
}

func TestTargetPutChecksConnectivityOutsideATransaction(t *testing.T) {
	for _, remove := range []bool{false, true} {
		t.Run(fmt.Sprintf("delete=%t", remove), func(t *testing.T) {
			d := daemonSetup(t)
			seedDBWithConnectivityTarget(t, d)

			// The first connectivity check of the update waits; later checks pass at once.
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			orig := target.NewTarget
			t.Cleanup(func() { target.NewTarget = orig })
			target.NewTarget = func(api.Target) (target.Target, error) {
				return &target.TargetMock{
					DoBasicConnectivityCheckFunc: func() (api.ExternalConnectivityStatus, *x509.Certificate) {
						once.Do(func() { close(entered) })
						<-release
						return api.EXTERNALCONNECTIVITYSTATUS_CANNOT_CONNECT, nil
					},
				}, nil
			}

			client, baseURL := startTestDaemon(t, d, []APIEndpoint{targetCmd}, nil)
			body := `{"name": "foo", "target_type": "incus", "properties": {"endpoint": "https://some-endpoint", "connection_timeout": "10m"}}`
			done := putAsync(client, baseURL+"/1.0/targets/foo", body)
			waitEntered(t, entered, release)

			// The check holds no transaction: a database read ends while it is blocked.
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			changed, err := d.target.GetByName(ctx, "foo")
			require.NoError(t, err, "the request holds the database connection during its target call")

			// A change or a delete during the check: the request must not overwrite it.
			if remove {
				require.NoError(t, d.target.DeleteByName(ctx, "foo"))
			} else {
				changed.SetExternalConnectivityStatus(api.EXTERNALCONNECTIVITYSTATUS_AUTH_ERROR)
				require.NoError(t, d.target.Update(ctx, "foo", changed))
			}

			close(release)
			a := waitAnswer(t, done)
			require.Equal(t, http.StatusPreconditionFailed, a.code, a.body)
			if remove {
				_, err = d.target.GetByName(t.Context(), "foo")
				require.ErrorIs(t, err, migration.ErrNotFound)
				return
			}

			stored, err := d.target.GetByName(t.Context(), "foo")
			require.NoError(t, err)
			require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_AUTH_ERROR, stored.GetExternalConnectivityStatus())

			// Without a change, the request stores its properties.
			a = waitAnswer(t, putAsync(client, baseURL+"/1.0/targets/foo", body))
			require.Equal(t, http.StatusCreated, a.code, a.body)
			stored, err = d.target.GetByName(t.Context(), "foo")
			require.NoError(t, err)
			require.Contains(t, string(stored.Properties), "some-endpoint")
		})
	}
}

// requireBodyReadBeforeLock runs a handler whose request body arrives late and checks that it holds no worker lock while
// it waits for the body.
func requireBodyReadBeforeLock(t *testing.T, handler func(r *http.Request) response.Response, method string, path string, contentType string, body string, pathValues map[string]string) {
	t.Helper()
	reader, writer := io.Pipe()
	req := httptest.NewRequestWithContext(t.Context(), method, path, reader)
	req.Header.Set("Content-Type", contentType)
	for key, value := range pathValues {
		req.SetPathValue(key, value)
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		defer func() { _ = reader.Close() }()
		_ = handler(req).Render(httptest.NewRecorder())
	}()

	// The write of the first byte returns when the handler has read it: the handler is in its body read now.
	defer func() { _ = writer.Close() }()
	_, err := writer.Write([]byte(body[:1]))
	require.NoError(t, err)
	require.True(t, workerLock.TryLock(), "the handler holds the worker lock while it reads the request")
	workerLock.Unlock()

	_, err = writer.Write([]byte(body[1:]))
	require.NoError(t, err)
	require.NoError(t, writer.Close())
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the handler did not end")
	}
}

func TestHandlersReadTheBodyBeforeTheWorkerLock(t *testing.T) {
	f := newWatchdogFixture(t)
	id := uuid.New().String()

	// The worker update waits for the schema update first: end that wait, so that only the body is late.
	close(f.d.migrationCh)

	t.Run("cancel", func(t *testing.T) {
		requireBodyReadBeforeLock(t, func(r *http.Request) response.Response { return queueCancel(f.d, r) }, http.MethodPost, "/1.0/queue/"+id+"/:cancel", "application/x-www-form-urlencoded", "cleanup=0", map[string]string{"uuid": id})
	})

	t.Run("override put", func(t *testing.T) {
		requireBodyReadBeforeLock(t, func(r *http.Request) response.Response { return instanceOverridePut(f.d, r) }, http.MethodPut, "/1.0/instances/"+id+"/override", "application/json", "{}", map[string]string{"uuid": id})
	})

	t.Run("worker update", func(t *testing.T) {
		requireBodyReadBeforeLock(t, func(r *http.Request) response.Response { return workerUpdatePost(f.d, r) }, http.MethodPost, "/internal/worker/"+id+"/:update", "application/json", `{"status":"heartbeat"}`, map[string]string{"uuid": id})
	})
}
