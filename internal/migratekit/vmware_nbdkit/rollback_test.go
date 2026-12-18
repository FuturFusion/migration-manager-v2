package vmware_nbdkit

import (
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migratekit/nbdkit"
)

type fakeStarted struct {
	mu        *sync.Mutex
	events    *[]string
	name      string
	violation error
}

func (f *fakeStarted) Stop() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	*f.events = append(*f.events, "stop "+f.name)
	return errors.New("Stop failed")
}

func (f *fakeStarted) SyncResult(err error) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	*f.events = append(*f.events, "check "+f.name)
	if f.violation != nil {
		return f.violation
	}

	return err
}

func TestRollbackStart(t *testing.T) {
	startErr := errors.New("Disk b did not start")
	violation := errors.Join(nbdkit.ErrTransportPolicy, errors.New("Disk a used nbd"))

	// Every started server is stopped before any result is read, and a recorded violation wins over the start error.
	var mu sync.Mutex
	events := []string{}
	started := []startedServer{&fakeStarted{mu: &mu, events: &events, name: "a", violation: violation}, &fakeStarted{mu: &mu, events: &events, name: "c"}}
	err := rollbackStart(started, startErr)
	require.ErrorIs(t, err, nbdkit.ErrTransportPolicy)
	require.ElementsMatch(t, []string{"stop a", "stop c"}, events[:2])
	require.Equal(t, []string{"check a"}, events[2:])

	// With no violation, the start error stays.
	events = []string{}
	started = []startedServer{&fakeStarted{mu: &mu, events: &events, name: "a"}, &fakeStarted{mu: &mu, events: &events, name: "c"}}
	require.Equal(t, startErr, rollbackStart(started, startErr))
	require.ElementsMatch(t, []string{"stop a", "stop c"}, events[:2])
	require.Equal(t, []string{"check a", "check c"}, events[2:])

	// A start that failed with a policy error keeps it; the servers are still stopped.
	events = []string{}
	started = []startedServer{&fakeStarted{mu: &mu, events: &events, name: "a", violation: errors.New("Other")}}
	policyErr := errors.Join(nbdkit.ErrTransportPolicy, errors.New("Disk b used nbd"))
	require.Equal(t, policyErr, rollbackStart(started, policyErr))
	require.Equal(t, []string{"stop a"}, events)

	// Nothing started: the start error stays.
	require.Equal(t, startErr, rollbackStart(nil, startErr))
}
