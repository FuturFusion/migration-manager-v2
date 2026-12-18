package api

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"net/url"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi/simulator"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/queue"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/internal/testcert"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// The inventory sync stores a refused login in the database; the next sync does not log in, and the operator's save
// with valid credentials clears the refusal.
func TestSyncRefusedLogin(t *testing.T) {
	ctx := t.Context()
	model := simulator.VPX()
	model.Machine = 0
	require.NoError(t, model.Create())
	defer model.Remove()

	cert, err := tls.X509KeyPair(testcert.LocalhostCert, testcert.LocalhostKey)
	require.NoError(t, err)

	model.Service.TLS = &tls.Config{Certificates: []tls.Certificate{cert}}
	model.Service.Listen = &url.URL{Host: "127.0.0.1:0", User: url.UserPassword("user", "pass")}
	server := model.Service.NewServer()
	defer server.Close()

	endpoint := *server.URL
	endpoint.User = nil
	properties := func(password string) []byte {
		props, err := json.Marshal(api.VMwareProperties{
			Endpoint:                            endpoint.String(),
			Username:                            "user",
			Password:                            password,
			ServerCertificate:                   cert.Certificate[0],
			TrustedServerCertificateFingerprint: testcert.LocalhostCertFingerprint,
			ConnectivityStatus:                  api.EXTERNALCONNECTIVITYSTATUS_OK,
		})
		require.NoError(t, err)
		return props
	}

	d := daemonSetup(t)
	src, err := d.source.Create(ctx, migration.Source{Name: "vc", SourceType: api.SOURCETYPE_VMWARE, Properties: properties("wrong")})
	require.NoError(t, err)

	err = d.syncOneSource(ctx, src)
	require.True(t, source.LoginRefused(err))
	refused, err := d.source.GetByName(ctx, "vc")
	require.NoError(t, err)
	require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_AUTH_ERROR, refused.GetExternalConnectivityStatus())

	// Only the status changed.
	var before, after map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(src.Properties, &before))
	require.NoError(t, json.Unmarshal(refused.Properties, &after))
	delete(before, "connectivity_status")
	delete(after, "connectivity_status")
	require.Equal(t, before, after)

	// The task still holds the old copy: it does not log in again.
	err = d.syncOneSource(ctx, src)
	require.ErrorIs(t, err, errLoginSkipped)
	require.NoError(t, d.trySyncAllSources(ctx))

	// The operator saves valid credentials: the save logs in, and the next sync runs.
	saved := *refused
	saved.Properties = properties("pass")
	saved.EndpointFunc = func(s api.Source) (migration.SourceEndpoint, error) { return source.NewVMSource(s) }
	require.NoError(t, d.source.PrepareUpdate(ctx, &saved))
	require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_OK, saved.GetExternalConnectivityStatus())
	require.NoError(t, d.source.Update(ctx, "vc", &saved, nil))
	stored, err := d.source.GetByName(ctx, "vc")
	require.NoError(t, err)
	require.NoError(t, d.syncOneSource(ctx, *stored))
}

// markingSources is a stored source table that stores a refused login as the repository does: the stored status of
// the source becomes "Authentication error".
type markingSources struct {
	privilegeSources
	marked []string
}

func (s *markingSources) GetByName(ctx context.Context, name string) (*migration.Source, error) {
	src, err := s.privilegeSources.GetByName(ctx, name)
	if err == nil && slices.Contains(s.marked, name) {
		src.Properties = []byte(`{"connectivity_status":"Authentication error"}`)
	}

	return src, err
}

func (s *markingSources) MarkLoginRefused(_ context.Context, name string, _ []byte) (bool, error) {
	s.marked = append(s.marked, name)
	return true, nil
}

// A refused login of the privilege check holds the entry at once with the login reason, also while the task still has
// the copy of the source that shows OK, and no later pass logs in until the operator saves the source.
func TestPrivilegeRefusalHeldAtOnce(t *testing.T) {
	now := time.Unix(1000, 0)
	original := privilegeNow
	t.Cleanup(func() { privilegeNow = original })
	privilegeNow = func() time.Time { return now }

	state := make(map[string]queue.MigrationState)
	a := addPrivilegeEntry(state, "batch", "vc", "vm-1")
	fake := &privilegeTestSource{t: t, results: map[uuid.UUID]source.PrivilegeCheck{a: {Outcome: source.PrivilegesGranted}}}
	installPrivilegeSource(t, func(api.Source) (source.Source, error) { return fake, nil })

	stored := &markingSources{privilegeSources: privilegeSources{state: state}}
	d := &Daemon{source: stored}
	d.refreshPrivileges(t.Context(), state)
	require.Equal(t, 1, fake.connects)

	q, inst, src := state["batch"].QueueEntries[a], state["batch"].Instances[a], state["batch"].Sources[a]
	require.Empty(t, d.privilegeDenial(q, inst, src, true))

	// The next check is refused: the GRANTED result no longer lets the entry through.
	now = now.Add(privilegeRecheckInterval)
	fake.connectErr = refusedLogin()
	d.refreshPrivileges(t.Context(), state)
	require.Equal(t, 2, fake.connects)
	require.Equal(t, []string{"vc"}, stored.marked)
	require.False(t, d.loginRefused(src))
	require.True(t, d.privileges.records[a].refused)
	require.Equal(t, blockedLoginRefused, d.privilegeDenial(q, inst, src, true))
	selection := map[string]queue.MigrationState{"batch": {
		QueueEntries: map[uuid.UUID]migration.QueueEntry{a: q},
		Instances:    map[uuid.UUID]migration.Instance{a: inst},
		Sources:      map[uuid.UUID]migration.Source{a: src},
		Targets:      map[uuid.UUID]migration.Target{},
	}}
	d.dropUncheckedEntries(selection)
	require.Empty(t, selection)

	// No later pass logs in again, also after the retry interval and after the record expired.
	for range 3 {
		now = now.Add(privilegeMaxAge)
		d.refreshPrivileges(t.Context(), state)
	}

	require.Equal(t, 2, fake.connects)

	// The next read of the queue shows the stored status: the entry stays held.
	refused := src
	refused.Properties = []byte(`{"connectivity_status":"Authentication error"}`)
	require.Equal(t, blockedLoginRefused, d.privilegeDenial(q, inst, refused, true))

	// The operator saves new credentials: the entry is checked again.
	batch := state["batch"]
	changed := batch.Sources[a]
	changed.Properties = []byte(`{"connectivity_status":"OK","password":"new"}`)
	batch.Sources[a] = changed
	stored.marked = nil
	fake.connectErr = nil
	d.refreshPrivileges(t.Context(), state)
	require.Equal(t, 3, fake.connects)
	require.Empty(t, d.privilegeDenial(q, inst, changed, true))
}

// A source with another status than OK or a refused login is checked as before, and a failed check lets the entry
// through (fail-open). A source that changed after the task read it is not logged in to, and its entry waits.
func TestPrivilegeCheckOtherStatus(t *testing.T) {
	state := make(map[string]queue.MigrationState)
	a := addPrivilegeEntry(state, "batch", "vc", "vm-1")
	src := state["batch"].Sources[a]
	src.Properties = []byte(`{"connectivity_status":"Cannot connect"}`)
	state["batch"].Sources[a] = src
	fake := &privilegeTestSource{t: t, connectErr: &source.LoginError{Err: errors.New("connection refused")}}
	installPrivilegeSource(t, func(api.Source) (source.Source, error) { return fake, nil })

	q, inst := state["batch"].QueueEntries[a], state["batch"].Instances[a]
	selection := func() map[string]queue.MigrationState {
		return map[string]queue.MigrationState{"batch": {
			QueueEntries: map[uuid.UUID]migration.QueueEntry{a: q},
			Instances:    map[uuid.UUID]migration.Instance{a: inst},
			Sources:      map[uuid.UUID]migration.Source{a: src},
			Targets:      map[uuid.UUID]migration.Target{},
		}}
	}

	stored := &markingSources{privilegeSources: privilegeSources{state: state}}
	d := &Daemon{source: stored}
	d.refreshPrivileges(t.Context(), state)
	require.Equal(t, 1, fake.connects)
	require.Empty(t, stored.marked)
	require.Equal(t, source.PrivilegesIndeterminate, d.privileges.records[a].check.Outcome)
	require.False(t, d.privileges.records[a].refused)
	kept := selection()
	d.dropUncheckedEntries(kept)
	require.Len(t, kept["batch"].QueueEntries, 1)
	require.Empty(t, d.privilegeDenial(q, inst, src, true))

	// The stored source has other properties than the copy of the task: no login, and the entry waits for this pass.
	other := map[string]queue.MigrationState{"stored": {Sources: map[uuid.UUID]migration.Source{a: {Name: "vc", SourceType: api.SOURCETYPE_VMWARE, Properties: []byte(`{"connectivity_status":"OK","password":"other"}`)}}}}
	d = &Daemon{source: privilegeSources{state: other}}
	d.refreshPrivileges(t.Context(), state)
	require.Equal(t, 1, fake.connects)
	require.Empty(t, d.privileges.records)
	held := selection()
	d.dropUncheckedEntries(held)
	require.Empty(t, held)
}

// failingReads is a stored source table whose reads fail with another error than "not found".
type failingReads struct {
	privilegeSources
}

func (s failingReads) GetByName(context.Context, string) (*migration.Source, error) {
	return nil, errors.New("database is locked")
}

// A failed read of the stored source does not log in, and the check is inconclusive: the entry is not held (fail-open).
func TestPrivilegeCheckReadError(t *testing.T) {
	state := make(map[string]queue.MigrationState)
	a := addPrivilegeEntry(state, "batch", "vc", "vm-1")
	fake := &privilegeTestSource{t: t}
	installPrivilegeSource(t, func(api.Source) (source.Source, error) { return fake, nil })

	d := &Daemon{source: failingReads{privilegeSources{state: state}}}
	d.refreshPrivileges(t.Context(), state)
	require.Zero(t, fake.connects)
	require.Equal(t, source.PrivilegesIndeterminate, d.privileges.records[a].check.Outcome)
	require.False(t, d.privileges.records[a].refused)

	q, inst, src := state["batch"].QueueEntries[a], state["batch"].Instances[a], state["batch"].Sources[a]
	selection := map[string]queue.MigrationState{"batch": {
		QueueEntries: map[uuid.UUID]migration.QueueEntry{a: q},
		Instances:    map[uuid.UUID]migration.Instance{a: inst},
		Sources:      map[uuid.UUID]migration.Source{a: src},
		Targets:      map[uuid.UUID]migration.Target{},
	}}
	d.dropUncheckedEntries(selection)
	require.Len(t, selection["batch"].QueueEntries, 1)
	require.Empty(t, d.privilegeDenial(q, inst, src, true))
}

// A refusal that another task records holds an entry with a cached GRANTED result at once. When the stored source is
// OK again with the same bytes, the next pass checks it again at once, not after the retry interval.
func TestPrivilegeRefusalOfOtherTask(t *testing.T) {
	now := time.Unix(1000, 0)
	original := privilegeNow
	t.Cleanup(func() { privilegeNow = original })
	privilegeNow = func() time.Time { return now }

	state := make(map[string]queue.MigrationState)
	a := addPrivilegeEntry(state, "batch", "vc", "vm-1")
	fake := &privilegeTestSource{t: t, results: map[uuid.UUID]source.PrivilegeCheck{a: {Outcome: source.PrivilegesGranted}}}
	installPrivilegeSource(t, func(api.Source) (source.Source, error) { return fake, nil })

	stored := &markingSources{privilegeSources: privilegeSources{state: state}}
	d := &Daemon{source: stored}
	d.refreshPrivileges(t.Context(), state)
	require.Equal(t, 1, fake.connects)

	q, inst, src := state["batch"].QueueEntries[a], state["batch"].Instances[a], state["batch"].Sources[a]
	require.Empty(t, d.privilegeDenial(q, inst, src, true))

	// The inventory sync records a refusal; the privilege cache still has the copy that shows OK.
	d.recordLoginRefusal(t.Context(), src, "sync")
	require.Equal(t, []string{"vc"}, stored.marked)
	require.True(t, d.privileges.records[a].refused)
	require.Equal(t, blockedLoginRefused, d.privilegeDenial(q, inst, src, true))
	selection := map[string]queue.MigrationState{"batch": {
		QueueEntries: map[uuid.UUID]migration.QueueEntry{a: q},
		Instances:    map[uuid.UUID]migration.Instance{a: inst},
		Sources:      map[uuid.UUID]migration.Source{a: src},
		Targets:      map[uuid.UUID]migration.Target{},
	}}
	d.dropUncheckedEntries(selection)
	require.Empty(t, selection)

	// The stored source is OK again with the same bytes (an operator save): checked again at once.
	stored.marked = nil
	d.refreshPrivileges(t.Context(), state)
	require.Equal(t, 2, fake.connects)
	require.False(t, d.privileges.records[a].refused)
	require.Empty(t, d.privilegeDenial(q, inst, src, true))
}
