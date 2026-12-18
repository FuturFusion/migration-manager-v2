package api

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// deadlineCall records the context that an operation of the single-source sync got, at the entry of the operation.
type deadlineCall struct {
	name     string
	at       time.Time
	deadline time.Time
	ok       bool
	err      error
	ctxErr   func() error
}

func recordDeadline(ctx context.Context, name string) deadlineCall {
	deadline, ok := ctx.Deadline()
	return deadlineCall{name: name, at: time.Now(), deadline: deadline, ok: ok, err: ctx.Err(), ctxErr: ctx.Err}
}

// requireOwnDeadline checks that the call got a live context whose deadline is the timeout, counted from a moment
// after earliest and not after the call.
func requireOwnDeadline(t *testing.T, call deadlineCall, earliest time.Time, timeout time.Duration) {
	t.Helper()

	require.True(t, call.ok, call.name)
	require.NoError(t, call.err, call.name)
	started := call.deadline.Add(-timeout)
	require.False(t, started.Before(earliest), call.name)
	require.False(t, started.After(call.at), call.name)
}

func createDeadlineSource(t *testing.T, d *Daemon, name string, sourceType api.SourceType, timeout string) migration.Source {
	t.Helper()

	props, err := json.Marshal(map[string]string{
		"endpoint":            "https://" + name,
		"username":            "admin",
		"password":            "secret",
		"connectivity_status": string(api.EXTERNALCONNECTIVITYSTATUS_OK),
		"connection_timeout":  timeout,
	})
	require.NoError(t, err)

	src, err := d.source.Create(t.Context(), migration.Source{Name: name, SourceType: sourceType, Properties: props})
	require.NoError(t, err)

	return src
}

// deadlineFixture is a VMware source whose inventory has one VM on an NSX network, so the single-source sync runs its NSX
// steps. vmCalls holds the context of each VMware operation: the inventory, then the lookup Connect.
type deadlineFixture struct {
	d         *Daemon
	src       migration.Source
	vmSources int
	vmCalls   []deadlineCall

	// The source and the context of the lookup Connect.
	lookupSrc source.Source
	lookupCtx context.Context
}

func newDeadlineFixture(t *testing.T) *deadlineFixture {
	t.Helper()

	origSource := source.NewVMSource
	origFetch := fetchNSXForOneSource
	origLookup := asVMwareForLookup
	t.Cleanup(func() {
		source.NewVMSource = origSource
		fetchNSXForOneSource = origFetch
		asVMwareForLookup = origLookup
	})

	f := &deadlineFixture{d: daemonSetup(t)}
	f.src = createDeadlineSource(t, f.d, "src", api.SOURCETYPE_VMWARE, "20m")
	vm := createInventoryInstance(t, f.d, "src", "vm1", "vm-1", "net-nsx")
	nsxNet := migration.Network{
		UUID:             uuid.New(),
		Type:             api.NETWORKTYPE_VMWARE_NSX,
		SourceSpecificID: "net-nsx",
		Location:         "/net/net-nsx",
		Source:           "src",
		Properties:       json.RawMessage(`{}`),
	}

	connect, disconnect := trackSourceConnections(t)
	source.NewVMSource = func(api.Source) (source.Source, error) {
		f.vmSources++
		m := &source.SourceMock{
			TimeoutFunc: func() time.Duration { return time.Minute },
			ConnectFunc: func(ctx context.Context) error {
				if f.vmSources > 1 {
					// The inventory context ended before the lookup connects.
					require.ErrorIs(t, f.vmCalls[0].ctxErr(), context.Canceled)
					f.vmCalls = append(f.vmCalls, recordDeadline(ctx, "lookup connect"))
					f.lookupCtx = ctx
				}

				return connect(ctx)
			},
			DisconnectFunc: disconnect,
			GetAllVMsFunc: func(ctx context.Context, _ ...string) (migration.Instances, migration.Networks, migration.Warnings, error) {
				f.vmCalls = append(f.vmCalls, recordDeadline(ctx, "inventory"))
				return migration.Instances{vm}, migration.Networks{nsxNet}, nil, nil
			},
		}

		if f.vmSources > 1 {
			f.lookupSrc = m
		}

		return m, nil
	}

	return f
}

func TestSyncOneSourceGivesEachNSXCandidateItsOwnDeadline(t *testing.T) {
	f := newDeadlineFixture(t)
	createDeadlineSource(t, f.d, "nsx-a", api.SOURCETYPE_NSX_T, "3m")
	createDeadlineSource(t, f.d, "nsx-b", api.SOURCETYPE_NSX_T, "7m")
	timeouts := map[string]time.Duration{"nsx-a": 3 * time.Minute, "nsx-b": 7 * time.Minute}

	var candidates []deadlineCall
	fetchNSXForOneSource = func(ctx context.Context, src migration.Source, _ map[string]migration.Source, _ map[string]map[string]migration.Network) (bool, error) {
		// The context of the operation before this one is already cancelled.
		if len(candidates) == 0 {
			require.Error(t, f.vmCalls[0].ctxErr())
		} else {
			require.Error(t, candidates[len(candidates)-1].ctxErr())
		}

		candidates = append(candidates, recordDeadline(ctx, src.Name))
		return len(candidates) == 2, nil
	}

	asVMwareForLookup = func(source.Source) (nsxManagerReader, bool) {
		t.Fatal("the NSX manager lookup must not run after a matching NSX source")
		return nil, false
	}

	before := time.Now()
	require.NoError(t, f.d.syncOneSource(t.Context(), f.src))

	require.Equal(t, 1, f.vmSources)
	require.Len(t, f.vmCalls, 1)
	requireOwnDeadline(t, f.vmCalls[0], before, 20*time.Minute)

	require.Len(t, candidates, 2)
	require.ElementsMatch(t, []string{"nsx-a", "nsx-b"}, []string{candidates[0].name, candidates[1].name})
	requireOwnDeadline(t, candidates[0], f.vmCalls[0].at, timeouts[candidates[0].name])
	requireOwnDeadline(t, candidates[1], candidates[0].at, timeouts[candidates[1].name])
}

type managerReaderFunc func(ctx context.Context) (string, error)

func (f managerReaderFunc) GetNSXManagerIP(ctx context.Context) (string, error) {
	return f(ctx)
}

func TestSyncOneSourceGivesTheNSXManagerLookupItsOwnDeadline(t *testing.T) {
	f := newDeadlineFixture(t)
	fetchNSXForOneSource = func(context.Context, migration.Source, map[string]migration.Source, map[string]map[string]migration.Network) (bool, error) {
		t.Fatal("no NSX source is configured")
		return false, nil
	}

	lookupErr := errors.New("lookup stopped by the test")
	var lookup deadlineCall
	asVMwareForLookup = func(src source.Source) (nsxManagerReader, bool) {
		// The lookup reads the source that it connected, with the context of its Connect.
		require.Same(t, f.lookupSrc, src)
		return managerReaderFunc(func(ctx context.Context) (string, error) {
			require.Same(t, f.lookupCtx, ctx)
			lookup = recordDeadline(ctx, "lookup")
			return "", lookupErr
		}), true
	}

	before := time.Now()
	err := f.d.syncOneSource(t.Context(), f.src)
	require.ErrorIs(t, err, lookupErr)

	require.Equal(t, 2, f.vmSources)
	require.Len(t, f.vmCalls, 2)
	inventory, connect := f.vmCalls[0], f.vmCalls[1]
	requireOwnDeadline(t, inventory, before, 20*time.Minute)

	// The lookup Connect and GetNSXManagerIP share one fresh deadline (the fixture checked that the inventory context
	// ended before the lookup connected).
	requireOwnDeadline(t, connect, inventory.at, 20*time.Minute)
	requireOwnDeadline(t, lookup, inventory.at, 20*time.Minute)
	require.Equal(t, connect.deadline, lookup.deadline)
}

func TestSyncOneSourceStopsAtAFailedNSXCandidate(t *testing.T) {
	f := newDeadlineFixture(t)
	createDeadlineSource(t, f.d, "nsx-a", api.SOURCETYPE_NSX_T, "3m")
	createDeadlineSource(t, f.d, "nsx-b", api.SOURCETYPE_NSX_T, "7m")

	fetchErr := errors.New("NSX fetch failed")
	calls := 0
	fetchNSXForOneSource = func(context.Context, migration.Source, map[string]migration.Source, map[string]map[string]migration.Network) (bool, error) {
		calls++
		return false, fetchErr
	}

	asVMwareForLookup = func(source.Source) (nsxManagerReader, bool) {
		t.Fatal("the NSX manager lookup must not run after a failed NSX source")
		return nil, false
	}

	err := f.d.syncOneSource(t.Context(), f.src)
	require.ErrorIs(t, err, fetchErr)
	require.Equal(t, 1, calls)
	require.Equal(t, 1, f.vmSources)
}
