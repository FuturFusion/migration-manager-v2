package api

import (
	"bytes"
	"context"
	"crypto/x509"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi/vim25/soap"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/migration/repo/sqlite"
	"github.com/FuturFusion/migration-manager/internal/queue"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/internal/transaction"
	"github.com/FuturFusion/migration-manager/shared/api"
)

func refusedLogin() error {
	return &source.LoginError{Err: soap.WrapSoapFault(&soap.Fault{
		Code:   "ServerFaultCode",
		String: "Cannot complete login due to an incorrect user name or password.",
	})}
}

type loginClient struct {
	*source.SourceMock
	readErr error
}

func (c *loginClient) CheckDiskLibraryPrivileges(_ context.Context, _ api.DiskLibrary, instances migration.Instances) (map[uuid.UUID]source.PrivilegeCheck, error) {
	return map[uuid.UUID]source.PrivilegeCheck{instances[0].UUID: {Outcome: source.PrivilegesGranted}}, c.readErr
}

type loginFixture struct {
	d          *Daemon
	state      map[string]queue.MigrationState
	id         uuid.UUID
	now        time.Time
	task       int
	calls      [3]int
	client     *loginClient
	connectErr error
	logs       bytes.Buffer
}

func newLoginFixture(t *testing.T) *loginFixture {
	t.Helper()
	host := newSourceHostFixture(t, api.EXTERNALCONNECTIVITYSTATUS_OK)
	f := &loginFixture{d: host.d, state: map[string]queue.MigrationState{}, now: time.Unix(1000, 0)}
	f.id = addPrivilegeEntry(f.state, "batch", "src", "vm-1")
	instances, err := f.d.instance.GetAllBySource(t.Context(), "src")
	require.NoError(t, err)

	clock, log := privilegeNow, slog.Default()
	t.Cleanup(func() {
		privilegeNow = clock
		slog.SetDefault(log)
	})

	privilegeNow = func() time.Time { return f.now }
	slog.SetDefault(slog.New(slog.NewTextHandler(&f.logs, nil)))
	f.client = &loginClient{SourceMock: &source.SourceMock{
		TimeoutFunc: func() time.Duration { return time.Minute },
		ConnectFunc: func(context.Context) error {
			f.calls[f.task]++
			return f.connectErr
		},
		DisconnectFunc: func(context.Context) error { return nil },
		GetAllVMsFunc: func(context.Context, ...string) (migration.Instances, migration.Networks, migration.Warnings, error) {
			return instances, nil, nil, f.client.readErr
		},
		GetVMHostsFunc: func(context.Context, []string) (map[string]string, error) {
			return host.hosts, f.client.readErr
		},
	}}
	installPrivilegeSource(t, func(api.Source) (source.Source, error) { return f.client, nil })
	return f
}

func (f *loginFixture) stored(t *testing.T) migration.Source {
	t.Helper()
	src, err := f.d.source.GetByName(t.Context(), "src")
	require.NoError(t, err)
	return *src
}

func (f *loginFixture) privileges(t *testing.T) {
	t.Helper()
	f.task = 0
	src := f.stored(t)
	for id := range f.state["batch"].Sources {
		f.state["batch"].Sources[id] = src
	}

	f.d.refreshPrivileges(t.Context(), f.state)
}

func (f *loginFixture) pass(t *testing.T) {
	t.Helper()
	f.privileges(t)
	f.task = 1
	require.NoError(t, f.d.trySyncAllSources(t.Context()))
	f.task = 2
	require.NoError(t, f.d.readSourceHosts(t.Context()))
}

func (f *loginFixture) restart() {
	old := f.d
	d := NewDaemon(old.logHandler)
	d.db = old.db
	d.source = migration.NewSourceService(sqlite.NewSource(transaction.Enable(d.db.DB)))
	d.instance, d.network, d.warning = old.instance, old.network, old.warning
	d.batch, d.queue = old.batch, old.queue
	f.d = d
}

func (f *loginFixture) save(t *testing.T) {
	t.Helper()
	src := f.stored(t)
	src.Properties = []byte(`{"endpoint":"bar","username":"u","password":"replacement"}`)
	src.EndpointFunc = okSourceEndpoint
	require.NoError(t, f.d.source.PrepareUpdate(t.Context(), &src))
	require.NoError(t, f.d.source.Update(t.Context(), src.Name, &src, nil))
	require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_OK, f.stored(t).GetExternalConnectivityStatus())
}

func TestCheckLoginConcurrentRefusal(t *testing.T) {
	f := newLoginFixture(t)
	d := f.d
	src := f.stored(t)
	require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_OK, src.GetExternalConnectivityStatus())

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	done := make(chan struct{})
	waited := false
	var waitErr error
	p := &finalLoginProbe{SourceService: d.source}
	d.source = p
	p.read = func(*migration.Source) error {
		p.read = nil
		before := d.db.DB.Stats().WaitCount
		go func() {
			defer close(done)
			d.recordLoginRefusal(ctx, src, "")
		}()

		// Let the read return when the writer queues or finishes.
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()
		timeout := time.After(5 * time.Second)
		for {
			select {
			case <-done:
				return nil
			case <-timeout:
				waitErr = errors.New("timed out waiting for the refusal write")
				return waitErr
			case <-ticker.C:
				if d.db.DB.Stats().WaitCount > before {
					waited = true
					return nil
				}
			}
		}
	}

	err := d.checkLogin(ctx, src)
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	require.NoError(t, waitErr)
	require.ErrorIs(t, err, errLoginSkipped)
	require.True(t, waited, "the refusal write did not wait for the connection")
	require.Equal(t, 1, p.writes)
	stored, err := d.source.GetByName(ctx, src.Name)
	require.NoError(t, err)
	require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_AUTH_ERROR, stored.GetExternalConnectivityStatus())
	require.False(t, d.loginPending(src))
}

const wantLoginReadError = "Cannot read the current source before login"

func TestCheckLoginResults(t *testing.T) {
	for _, tc := range []struct {
		name string
		want error
	}{
		{"unchanged", nil},
		{"stale", errLoginSkipped},
		{"missing", errLoginSkipped},
		{"pending", errLoginSkipped},
		{"refused", errLoginSkipped},
		{"read failure", errors.New(wantLoginReadError)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newLoginFixture(t)
			src := f.stored(t)
			switch tc.name {
			case "stale":
				f.save(t)
			case "missing":
				src.Name = "missing"
			case "pending":
				f.d.publishLoginRefusal(src)
			case "refused":
				f.d.recordLoginRefusal(t.Context(), src, "")
				src = f.stored(t)
				require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_AUTH_ERROR, src.GetExternalConnectivityStatus())
			case "read failure":
				f.d.source = failingReads{}
			}

			err := f.d.checkLogin(t.Context(), src)
			switch tc.want {
			case nil:
				require.NoError(t, err)
			case errLoginSkipped:
				require.ErrorIs(t, err, errLoginSkipped)
			default:
				require.EqualError(t, err, tc.want.Error())
			}
		})
	}
}

func TestCheckLoginCommitFailure(t *testing.T) {
	f := newLoginFixture(t)
	src := f.stored(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	f.d.source = &finalLoginProbe{
		SourceService: f.d.source,
		read: func(*migration.Source) error {
			// Cancel after the read succeeds but before commit.
			cancel()
			return nil
		},
	}

	err := f.d.checkLogin(ctx, src)
	require.ErrorIs(t, ctx.Err(), context.Canceled)
	require.EqualError(t, err, wantLoginReadError)
}

func TestAutomaticLoginRefusal(t *testing.T) {
	for task, name := range []string{"privileges", "sync", "hosts"} {
		t.Run(name, func(t *testing.T) {
			f := newLoginFixture(t)
			ctx := t.Context()
			f.task = task
			f.connectErr = refusedLogin()
			switch task {
			case 0:
				f.privileges(t)
			case 1:
				require.NoError(t, f.d.trySyncAllSources(ctx))
			case 2:
				require.NoError(t, f.d.readSourceHosts(ctx))
			}

			refused := f.stored(t)
			require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_AUTH_ERROR, refused.GetExternalConnectivityStatus())
			require.True(t, f.d.loginRefused(refused))
			f.connectErr = nil
			for i := range 7 {
				if i == 1 {
					addPrivilegeEntry(f.state, "batch", "src", "vm-2")
				}

				if i == 2 {
					f.d.refreshPrivileges(ctx, nil)
				}

				f.pass(t)
				require.ErrorIs(t, f.d.syncOneSource(ctx, refused), errLoginSkipped)
				f.now = f.now.Add(5 * time.Minute)
			}

			f.restart()
			f.pass(t)
			var want [3]int
			want[task] = 1
			require.Equal(t, want, f.calls)
			require.Equal(t, 1, strings.Count(f.logs.String(), "level=ERROR"))
			require.Contains(t, f.logs.String(), "source=src")
			require.Contains(t, f.logs.String(), "task="+name)
			require.NotContains(t, f.logs.String(), "connectivity_status")
			require.Equal(t, task == 1, hasSyncWarning(t, f.d, "src", "Cannot complete login"))

			f.save(t)
			f.pass(t)
			for i := range want {
				want[i]++
			}

			require.Equal(t, want, f.calls)
			require.False(t, hasSyncWarning(t, f.d, "src", "Cannot complete login"))
		})
	}
}

func TestLoginWithoutDefaults(t *testing.T) {
	f := newLoginFixture(t)
	ctx := t.Context()
	src := f.stored(t)
	src.Properties = bytes.Replace(src.Properties, []byte(`,"disk_library":"openvddk"`), nil, 1)
	require.NotContains(t, string(src.Properties), "disk_library")
	_, err := f.d.db.DB.ExecContext(ctx, "UPDATE sources SET properties = ? WHERE name = ?", src.Properties, src.Name)
	require.NoError(t, err)
	f.task = 1
	f.connectErr = refusedLogin()
	err = f.d.syncOneSource(ctx, src)
	require.ErrorIs(t, err, f.connectErr)
	require.ErrorContains(t, err, "Failed to connect to source: Failed to login to VMware: ServerFaultCode: Cannot complete login")
	require.NotContains(t, string(f.stored(t).Properties), "disk_library")
	require.ErrorIs(t, f.d.syncOneSource(ctx, src), errLoginSkipped)
	f.pass(t)
	require.Equal(t, [3]int{0, 1, 0}, f.calls)
	require.True(t, hasSyncWarning(t, f.d, "src", "Cannot complete login"))
}

func TestLoginRetry(t *testing.T) {
	f := newLoginFixture(t)
	f.connectErr = errors.New("temporarily unavailable")
	f.privileges(t)
	require.Equal(t, [3]int{1, 0, 0}, f.calls)
	f.connectErr = nil
	f.now = f.now.Add(5*time.Minute - time.Second)
	f.privileges(t)
	require.Equal(t, [3]int{1, 0, 0}, f.calls)
	f.now = f.now.Add(time.Second)
	f.pass(t)
	require.Equal(t, [3]int{2, 1, 1}, f.calls)
}

func TestLoginReadErrors(t *testing.T) {
	f := newLoginFixture(t)
	f.client.readErr = errors.New(refusedLogin().Error())
	for range 2 {
		f.privileges(t)
		f.task = 1
		require.NoError(t, f.d.trySyncAllSources(t.Context()))
		f.task = 2
		require.ErrorIs(t, f.d.readSourceHosts(t.Context()), f.client.readErr)
		f.now = f.now.Add(privilegeRetryInterval)
	}

	require.Equal(t, [3]int{2, 2, 2}, f.calls)
	require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_OK, f.stored(t).GetExternalConnectivityStatus())
	f.d.dropUncheckedEntries(f.state)
	require.NotEmpty(t, f.state)
}

type staleSources struct {
	migration.SourceService
	snapshot migration.Source
}

func (s staleSources) GetAll(ctx context.Context, types ...api.SourceType) (migration.Sources, error) {
	if len(types) == 0 || types[0] == api.SOURCETYPE_VMWARE {
		return migration.Sources{s.snapshot}, nil
	}

	return s.SourceService.GetAll(ctx, types...)
}

func TestLoginStaleSnapshot(t *testing.T) {
	for _, change := range []string{"refusal", "save"} {
		t.Run(change, func(t *testing.T) {
			f := newLoginFixture(t)
			ctx := t.Context()
			src := f.stored(t)
			if change == "save" {
				f.save(t)
			} else {
				changed, err := f.d.source.MarkLoginRefused(ctx, src.Name, src.Properties)
				require.NoError(t, err)
				require.True(t, changed)
				f.pass(t)
				f.requireHeld(t)
			}

			// Hand every task an old OK snapshot while GetByName still sees the live row.
			f.d.source = staleSources{f.d.source, src}
			f.state = map[string]queue.MigrationState{}
			f.id = addPrivilegeEntry(f.state, "batch", "src", "vm-1")
			f.state["batch"].Sources[f.id] = src
			f.d.refreshPrivileges(ctx, f.state)
			require.NoError(t, f.d.trySyncAllSources(ctx))
			require.ErrorIs(t, f.d.syncOneSource(ctx, src), errLoginSkipped)
			require.NoError(t, f.d.readSourceHosts(ctx))
			require.Equal(t, [3]int{}, f.calls)
		})
	}
}

func (f *loginFixture) requireHeld(t *testing.T) {
	t.Helper()
	b := f.state["batch"]
	q, inst, src := b.QueueEntries[f.id], b.Instances[f.id], b.Sources[f.id]
	f.d.privileges.records = map[uuid.UUID]privilegeRecord{f.id: {
		key:     privilegeKeyFor(q, inst, src),
		check:   source.PrivilegeCheck{Outcome: source.PrivilegesGranted},
		checked: f.now,
	}}
	reason := f.d.privilegeDenial(q, inst, src, true)
	require.True(t, strings.HasPrefix(reason, blockedReasonLogin+":"))
	f.d.dropUncheckedEntries(f.state)
	require.Empty(t, f.state)
}

func TestLoginSaveFirst(t *testing.T) {
	f := newLoginFixture(t)
	connect := f.client.ConnectFunc
	f.client.ConnectFunc = func(ctx context.Context) error {
		f.save(t)
		return connect(ctx)
	}

	f.connectErr = refusedLogin()
	f.privileges(t)
	require.Equal(t, [3]int{1, 0, 0}, f.calls)
	require.Contains(t, string(f.stored(t).Properties), "replacement")
	require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_OK, f.stored(t).GetExternalConnectivityStatus())
	f.client.ConnectFunc = connect
	f.connectErr = nil
	f.pass(t)
	require.Equal(t, [3]int{2, 1, 1}, f.calls)
}

func TestLoginIndependentSources(t *testing.T) {
	f := newLoginFixture(t)
	other := createInventorySource(t, f.d, "other")
	f.task = 1
	f.connectErr = refusedLogin()
	require.ErrorIs(t, f.d.syncOneSource(t.Context(), other), f.connectErr)
	require.Equal(t, [3]int{0, 1, 0}, f.calls)
	f.connectErr = nil
	f.pass(t)
	require.Equal(t, [3]int{1, 2, 1}, f.calls)
	require.True(t, hasSyncWarning(t, f.d, "other", "Cannot complete login"))
}

func TestLoginWriteRetry(t *testing.T) {
	f := newLoginFixture(t)
	ctx := t.Context()
	_, err := f.d.db.DB.ExecContext(ctx, "CREATE TRIGGER fail_mark BEFORE UPDATE OF properties ON sources BEGIN SELECT RAISE(FAIL, 'write failed'); END")
	require.NoError(t, err)
	f.connectErr = refusedLogin()
	f.privileges(t)
	f.connectErr = nil
	for range 2 {
		f.now = f.now.Add(privilegeMaxAge)
		f.pass(t)
	}

	require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_OK, f.stored(t).GetExternalConnectivityStatus())
	f.requireHeld(t)
	_, err = f.d.db.DB.ExecContext(ctx, "DROP TRIGGER fail_mark")
	require.NoError(t, err)
	require.NoError(t, f.d.trySyncAllSources(ctx))
	require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_AUTH_ERROR, f.stored(t).GetExternalConnectivityStatus())
	f.restart()
	f.id = addPrivilegeEntry(f.state, "batch", "src", "vm-1")
	f.pass(t)
	require.Equal(t, [3]int{1, 0, 0}, f.calls)
	require.Equal(t, 1, strings.Count(f.logs.String(), "level=ERROR"))
}

func TestSourcePutOverlapsLoginRefusal(t *testing.T) {
	d := daemonSetup(t)
	src := createInventorySource(t, d, "src")
	calls := 0
	basic := 0
	installPrivilegeSource(t, func(api.Source) (source.Source, error) {
		return &source.SourceMock{
			DoBasicConnectivityCheckFunc: func() (api.ExternalConnectivityStatus, *x509.Certificate) {
				basic++
				return api.EXTERNALCONNECTIVITYSTATUS_OK, nil
			},
			ConnectFunc: func(ctx context.Context) error {
				calls++
				if calls == 1 {
					changed, err := d.source.MarkLoginRefused(ctx, src.Name, src.Properties)
					require.NoError(t, err)
					require.True(t, changed)
				}

				return nil
			},
			GetAllVMsFunc: func(context.Context, ...string) (migration.Instances, migration.Networks, migration.Warnings, error) {
				return nil, nil, nil, nil
			},
			TimeoutFunc:    func() time.Duration { return time.Minute },
			DisconnectFunc: func(context.Context) error { return nil },
		}, nil
	})

	put := func() *httptest.ResponseRecorder {
		t.Helper()
		body := `{"name":"src","properties":{"endpoint":"bar","username":"u","password":"replacement","connectivity_status":"OK"}}`
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPut, "/1.0/sources/src", strings.NewReader(body))
		req.SetPathValue("name", src.Name)
		rec := httptest.NewRecorder()
		require.NoError(t, sourcePut(d, req).Render(rec))
		return rec
	}

	first := put()
	require.Equal(t, http.StatusPreconditionFailed, first.Code, first.Body.String())
	require.Contains(t, first.Body.String(), "changed during the connectivity check")
	require.Equal(t, 1, calls)
	stored, err := d.source.GetByName(t.Context(), src.Name)
	require.NoError(t, err)
	require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_AUTH_ERROR, stored.GetExternalConnectivityStatus())

	second := put()
	require.Equal(t, http.StatusCreated, second.Code, second.Body.String())
	require.Equal(t, 2, basic)
	require.Equal(t, 3, calls)
	stored, err = d.source.GetByName(t.Context(), src.Name)
	require.NoError(t, err)
	require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_OK, stored.GetExternalConnectivityStatus())
	require.Contains(t, string(stored.Properties), "replacement")
}
