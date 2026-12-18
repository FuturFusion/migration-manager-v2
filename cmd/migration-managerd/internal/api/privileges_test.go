package api

import (
	"context"
	"crypto/sha256"
	"errors"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/queue"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/shared/api"
)

type privilegeTestSource struct {
	source.Source
	t             *testing.T
	results       map[uuid.UUID]source.PrivilegeCheck
	connectErr    error
	checkErr      error
	disconnectErr error
	cancel        context.CancelFunc
	timeout       time.Duration
	connects      int
	deadlines     []time.Time
	logouts       []time.Time
	checks        [][]uuid.UUID
	disconnects   int
}

func (s *privilegeTestSource) Timeout() time.Duration {
	if s.timeout != 0 {
		return s.timeout
	}

	return time.Minute
}

func (s *privilegeTestSource) Connect(ctx context.Context) error {
	s.connects++
	deadline, ok := ctx.Deadline()
	require.True(s.t, ok)
	s.deadlines = append(s.deadlines, deadline)
	return s.connectErr
}

func (s *privilegeTestSource) CheckDiskLibraryPrivileges(ctx context.Context, library api.DiskLibrary, instances migration.Instances) (map[uuid.UUID]source.PrivilegeCheck, error) {
	require.Equal(s.t, api.DiskLibrary("openvddk"), library)
	_, ok := ctx.Deadline()
	require.True(s.t, ok)
	require.NotEmpty(s.t, instances)
	ids := make([]uuid.UUID, 0, len(instances))
	for _, inst := range instances {
		require.Equal(s.t, instances[0].Source, inst.Source)
		ids = append(ids, inst.UUID)
	}

	s.checks = append(s.checks, ids)
	if s.cancel != nil {
		s.cancel()
	}

	return s.results, s.checkErr
}

func (s *privilegeTestSource) Disconnect(ctx context.Context) error {
	s.disconnects++
	deadline, ok := ctx.Deadline()
	require.True(s.t, ok)
	s.logouts = append(s.logouts, deadline)
	require.NoError(s.t, ctx.Err())
	return s.disconnectErr
}

func installPrivilegeSource(t *testing.T, factory func(api.Source) (source.Source, error)) {
	t.Helper()
	original := source.NewVMSource
	t.Cleanup(func() { source.NewVMSource = original })
	source.NewVMSource = factory
}

type privilegeSources struct {
	migration.SourceService
	state map[string]queue.MigrationState
}

func (s privilegeSources) GetByName(_ context.Context, name string) (*migration.Source, error) {
	for _, batch := range s.state {
		for _, src := range batch.Sources {
			if src.Name == name {
				return &src, nil
			}
		}
	}

	return nil, migration.ErrNotFound
}

func addPrivilegeEntry(state map[string]queue.MigrationState, batchName, name, vm string) uuid.UUID {
	b, ok := state[batchName]
	if !ok {
		b = queue.MigrationState{
			QueueEntries: make(map[uuid.UUID]migration.QueueEntry),
			Instances:    make(map[uuid.UUID]migration.Instance),
			Sources:      make(map[uuid.UUID]migration.Source),
			Targets:      make(map[uuid.UUID]migration.Target),
		}

		state[batchName] = b
	}

	id := uuid.New()
	b.QueueEntries[id] = migration.QueueEntry{
		InstanceUUID:    id,
		BatchName:       batchName,
		DiskLibrary:     "openvddk",
		MigrationStatus: api.MIGRATIONSTATUS_WAITING,
	}

	inst := migration.Instance{UUID: id, Source: name, SourceType: api.SOURCETYPE_VMWARE}
	inst.Properties.SourceSpecificID = vm
	b.Instances[id] = inst
	b.Sources[id] = migration.Source{Name: name, SourceType: api.SOURCETYPE_VMWARE, Properties: []byte(`{"connectivity_status":"OK"}`)}
	var target migration.Target
	b.Targets[id] = target
	return id
}

func TestRefreshPrivileges(t *testing.T) {
	now := time.Unix(1000, 0)
	original := privilegeNow
	t.Cleanup(func() { privilegeNow = original })
	privilegeNow = func() time.Time { return now }

	state := make(map[string]queue.MigrationState)
	a := addPrivilegeEntry(state, "first", "a", "vm-1")
	b := addPrivilegeEntry(state, "second", "a", "vm-2")
	fake := &privilegeTestSource{t: t, results: map[uuid.UUID]source.PrivilegeCheck{
		a: {Outcome: source.PrivilegesGranted},
		b: {Outcome: source.PrivilegesDenied, Detail: "OpenVDDK needs Datastore.Browse"},
	}}
	installPrivilegeSource(t, func(api.Source) (source.Source, error) { return fake, nil })

	d := Daemon{source: privilegeSources{state: state}}
	d.refreshPrivileges(t.Context(), state)
	require.Len(t, fake.checks, 1)
	require.ElementsMatch(t, []uuid.UUID{a, b}, fake.checks[0])
	require.Equal(t, privilegeKey{source: "a", library: "openvddk", vm: "vm-1", config: sha256.Sum256(state["first"].Sources[a].Properties)}, d.privileges.records[a].key)
	require.Equal(t, fake.results[b], d.privileges.records[b].check)
	require.Equal(t, now, d.privileges.records[a].checked)

	now = now.Add(59 * time.Second)
	d.refreshPrivileges(t.Context(), state)
	require.Len(t, fake.checks, 1)

	now = now.Add(time.Second)
	d.refreshPrivileges(t.Context(), state)
	require.Len(t, fake.checks, 2)
	require.Equal(t, now, d.privileges.records[b].checked)

	now = now.Add(61 * time.Second)
	d.refreshPrivileges(t.Context(), state)
	require.Len(t, fake.checks, 3)
	require.Equal(t, now, d.privileges.records[a].checked)

	// A failure on a newly queued source leaves the other source's checks intact.
	c := addPrivilegeEntry(state, "first", "b", "vm-1")
	fake.checkErr = errors.New("Check failed")
	d.refreshPrivileges(t.Context(), state)
	require.Len(t, fake.checks, 4)
	require.Equal(t, []uuid.UUID{c}, fake.checks[3])
	require.Equal(t, source.PrivilegesIndeterminate, d.privileges.records[c].check.Outcome)
	require.Equal(t, fake.results[a], d.privileges.records[a].check)
	require.Equal(t, fake.results[b], d.privileges.records[b].check)

	// One changed VM reference refreshes both batches on its source.
	now = now.Add(time.Second)
	inst := state["first"].Instances[a]
	inst.Properties.SourceSpecificID = "vm-3"
	state["first"].Instances[a] = inst
	fake.checkErr = nil
	fake.results[b] = source.PrivilegeCheck{Outcome: source.PrivilegesGranted}
	d.refreshPrivileges(t.Context(), state)
	require.Len(t, fake.checks, 5)
	require.ElementsMatch(t, []uuid.UUID{a, b}, fake.checks[4])
	require.Equal(t, "vm-3", d.privileges.records[a].key.vm)
	require.Equal(t, fake.results[b], d.privileges.records[b].check)
	require.Equal(t, now, d.privileges.records[b].checked)
	require.Equal(t, 5, fake.connects)
	require.Equal(t, 5, fake.disconnects)

	q := state["first"].QueueEntries[a]
	q.DiskLibrary = "vmware"
	state["first"].QueueEntries[a] = q
	delete(state["first"].Sources, c)
	delete(state, "second")
	d.refreshPrivileges(t.Context(), state)
	require.Empty(t, d.privileges.records)
	require.Len(t, fake.checks, 5)
}

func TestRefreshPrivilegesFailures(t *testing.T) {
	for _, tt := range []struct {
		name          string
		factoryErr    error
		noChecker     bool
		connectErr    error
		checkErr      error
		disconnectErr error
		connects      int
		checks        int
		reason        string
	}{
		{name: "Factory", factoryErr: errors.New("Factory failed"), reason: "Failed to parse source: Factory failed"},
		{name: "No checker", noChecker: true, reason: `Source type "vmware" cannot check privileges`},
		{name: "Connect", connectErr: errors.New("Connect failed"), connects: 1, reason: "Failed to connect: Connect failed"},
		{name: "Check", checkErr: errors.New("Check failed"), connects: 1, checks: 1, reason: "Check failed"},
		{name: "Omitted result and logout error", disconnectErr: errors.New("Logout failed"), connects: 1, checks: 1, reason: "no result"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			state := make(map[string]queue.MigrationState)
			a := addPrivilegeEntry(state, "batch", "vc", "vm-1")
			b := addPrivilegeEntry(state, "batch", "vc", "vm-2")
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			fake := &privilegeTestSource{
				t:             t,
				connectErr:    tt.connectErr,
				checkErr:      tt.checkErr,
				disconnectErr: tt.disconnectErr,
				results:       map[uuid.UUID]source.PrivilegeCheck{a: {Outcome: source.PrivilegesGranted}},
			}

			if tt.checkErr != nil {
				fake.cancel = cancel
			}

			installPrivilegeSource(t, func(api.Source) (source.Source, error) {
				if tt.factoryErr != nil {
					return nil, tt.factoryErr
				}

				if tt.noChecker {
					return struct{ source.Source }{fake}, nil
				}

				return fake, nil
			})

			d := Daemon{source: privilegeSources{state: state}}
			d.refreshPrivileges(ctx, state)
			require.Equal(t, tt.connects, fake.connects)
			require.Len(t, fake.checks, tt.checks)
			require.Equal(t, tt.checks, fake.disconnects)
			want := source.PrivilegeCheck{Outcome: source.PrivilegesIndeterminate, Detail: tt.reason}
			require.Equal(t, want, d.privileges.records[b].check)
			if tt.checks == 1 && tt.checkErr == nil {
				require.Equal(t, fake.results[a], d.privileges.records[a].check)
			} else {
				require.Equal(t, want, d.privileges.records[a].check)
			}
		})
	}
}

func TestRefreshPrivilegesRetryAndTimeout(t *testing.T) {
	now := time.Unix(1000, 0)
	original := privilegeNow
	t.Cleanup(func() { privilegeNow = original })
	privilegeNow = func() time.Time { return now }

	state := make(map[string]queue.MigrationState)
	a := addPrivilegeEntry(state, "batch", "vc", "vm-1")
	fake := &privilegeTestSource{t: t, connectErr: errors.New("Connect failed")}
	installPrivilegeSource(t, func(api.Source) (source.Source, error) { return fake, nil })

	d := Daemon{source: privilegeSources{state: state}}
	d.refreshPrivileges(t.Context(), state)
	require.Equal(t, 1, fake.connects)
	require.True(t, d.privileges.records[a].failed)

	// The check of a source is limited to privilegeCheckTimeout, below the source timeout (one minute).
	remaining := time.Until(fake.deadlines[0])
	require.Greater(t, remaining, privilegeCheckTimeout-10*time.Second)
	require.LessOrEqual(t, remaining, privilegeCheckTimeout)

	// A source whose check failed is not asked again before privilegeRetryInterval.
	now = now.Add(privilegeRetryInterval - time.Second)
	d.refreshPrivileges(t.Context(), state)
	require.Equal(t, 1, fake.connects)

	// A newly queued instance makes its source due at once, also while the source waits after a failure.
	b := addPrivilegeEntry(state, "batch", "vc", "vm-2")
	d.refreshPrivileges(t.Context(), state)
	require.Equal(t, 2, fake.connects)
	require.True(t, d.privileges.records[b].failed)

	// The source is asked again at privilegeRetryInterval after its last failure.
	now = now.Add(privilegeRetryInterval - time.Second)
	d.refreshPrivileges(t.Context(), state)
	require.Equal(t, 2, fake.connects)

	now = now.Add(time.Second)
	fake.connectErr = nil
	fake.results = map[uuid.UUID]source.PrivilegeCheck{a: {Outcome: source.PrivilegesGranted}}
	d.refreshPrivileges(t.Context(), state)
	require.Equal(t, 3, fake.connects)
	require.False(t, d.privileges.records[a].failed)
	require.Equal(t, source.PrivilegesGranted, d.privileges.records[a].check.Outcome)

	// An omitted result is inconclusive for that instance only; the source did not fail.
	require.False(t, d.privileges.records[b].failed)
	require.Equal(t, source.PrivilegeCheck{Outcome: source.PrivilegesIndeterminate, Detail: "no result"}, d.privileges.records[b].check)

	// The logout has its own short limit.
	require.Len(t, fake.logouts, 1)
	logout := time.Until(fake.logouts[0])
	require.Positive(t, logout)
	require.LessOrEqual(t, logout, privilegeLogoutTimeout)

	// A source that did not fail is asked again after privilegeRecheckInterval.
	now = now.Add(privilegeRecheckInterval - time.Second)
	d.refreshPrivileges(t.Context(), state)
	require.Equal(t, 3, fake.connects)

	now = now.Add(time.Second)
	d.refreshPrivileges(t.Context(), state)
	require.Equal(t, 4, fake.connects)

	// A source timeout below the limits is used as it is.
	fake.timeout = 5 * time.Second
	now = now.Add(privilegeRecheckInterval)
	d.refreshPrivileges(t.Context(), state)
	require.Equal(t, 5, fake.connects)
	require.LessOrEqual(t, time.Until(fake.deadlines[4]), 5*time.Second)
	require.LessOrEqual(t, time.Until(fake.logouts[len(fake.logouts)-1]), 5*time.Second)
}

func TestPrivilegeKeySourceConfig(t *testing.T) {
	now := time.Unix(1000, 0)
	original := privilegeNow
	t.Cleanup(func() { privilegeNow = original })
	privilegeNow = func() time.Time { return now }

	state := make(map[string]queue.MigrationState)
	a := addPrivilegeEntry(state, "batch", "vc", "vm-1")
	batch := state["batch"]
	batch.Sources[a] = migration.Source{Name: "vc", SourceType: api.SOURCETYPE_VMWARE, Properties: []byte(`{"connectivity_status":"OK","endpoint":"vc1","username":"u1"}`)}
	fake := &privilegeTestSource{t: t, results: map[uuid.UUID]source.PrivilegeCheck{a: {Outcome: source.PrivilegesGranted}}}
	installPrivilegeSource(t, func(api.Source) (source.Source, error) { return fake, nil })

	d := Daemon{source: privilegeSources{state: state}}
	d.refreshPrivileges(t.Context(), state)
	require.Len(t, fake.checks, 1)

	q, inst := batch.QueueEntries[a], batch.Instances[a]
	q.MigrationStatus = api.MIGRATIONSTATUS_BLOCKED
	q.MigrationStatusMessage = blockedReasonPrivilege + ": OpenVDDK needs X"
	require.Empty(t, d.privilegeDenial(q, inst, batch.Sources[a], true))

	// The same source with other credentials: the GRANTED result no longer applies, so a stored denial stays
	// and the entry is left out of the selection until the source is checked again.
	changed := batch.Sources[a]
	changed.Properties = []byte(`{"connectivity_status":"OK","endpoint":"vc1","username":"u2"}`)
	require.Equal(t, q.MigrationStatusMessage, d.privilegeDenial(q, inst, changed, true))

	selection := map[string]queue.MigrationState{"batch": {
		QueueEntries: map[uuid.UUID]migration.QueueEntry{a: batch.QueueEntries[a]},
		Instances:    map[uuid.UUID]migration.Instance{a: inst},
		Sources:      map[uuid.UUID]migration.Source{a: changed},
		Targets:      map[uuid.UUID]migration.Target{},
	}}
	d.dropUncheckedEntries(selection)
	require.Empty(t, selection)

	// The next pass asks vCenter again at once, before the recheck interval.
	batch.Sources[a] = changed
	d.refreshPrivileges(t.Context(), state)
	require.Len(t, fake.checks, 2)
	require.Empty(t, d.privilegeDenial(q, inst, changed, true))
}

func TestRefreshPrivilegesPassBudget(t *testing.T) {
	now := time.Unix(1000, 0)
	originalNow, originalBudget := privilegeNow, privilegePassBudget
	t.Cleanup(func() { privilegeNow, privilegePassBudget = originalNow, originalBudget })
	privilegeNow = func() time.Time { return now }
	privilegePassBudget = 0

	state := make(map[string]queue.MigrationState)
	a := addPrivilegeEntry(state, "batch", "a", "vm-1")
	b := addPrivilegeEntry(state, "batch", "b", "vm-2")
	fakes := map[string]*privilegeTestSource{
		"a": {t: t, results: map[uuid.UUID]source.PrivilegeCheck{a: {Outcome: source.PrivilegesGranted}}},
		"b": {t: t, results: map[uuid.UUID]source.PrivilegeCheck{b: {Outcome: source.PrivilegesGranted}}},
	}

	installPrivilegeSource(t, func(s api.Source) (source.Source, error) { return fakes[s.Name], nil })

	// With the budget used up, one source is checked in each pass, in name order.
	d := Daemon{source: privilegeSources{state: state}}
	d.refreshPrivileges(t.Context(), state)
	require.Len(t, fakes["a"].checks, 1)
	require.Empty(t, fakes["b"].checks)
	require.NotContains(t, d.privileges.records, b)

	d.refreshPrivileges(t.Context(), state)
	require.Len(t, fakes["a"].checks, 1)
	require.Len(t, fakes["b"].checks, 1)
	require.Contains(t, d.privileges.records, b)

	// Every source stays due (the clock moves past the recheck interval in each pass): the sources are still
	// reached in turn, so none of them starves.
	c := addPrivilegeEntry(state, "batch", "c", "vm-3")
	fakes["c"] = &privilegeTestSource{t: t, results: map[uuid.UUID]source.PrivilegeCheck{c: {Outcome: source.PrivilegesGranted}}}
	order := []string{}
	for i := 0; i < 6; i++ {
		now = now.Add(privilegeRecheckInterval)
		before := map[string]int{"a": len(fakes["a"].checks), "b": len(fakes["b"].checks), "c": len(fakes["c"].checks)}
		d.refreshPrivileges(t.Context(), state)
		for _, name := range []string{"a", "b", "c"} {
			if len(fakes[name].checks) > before[name] {
				order = append(order, name)
			}
		}
	}

	require.Equal(t, []string{"c", "a", "b", "c", "a", "b"}, order)
}

func TestPrivilegeRecordMaxAge(t *testing.T) {
	now := time.Unix(1000, 0)
	original := privilegeNow
	t.Cleanup(func() { privilegeNow = original })
	privilegeNow = func() time.Time { return now }

	state := make(map[string]queue.MigrationState)
	a := addPrivilegeEntry(state, "batch", "vc", "vm-1")
	batch := state["batch"]
	q, inst, src := batch.QueueEntries[a], batch.Instances[a], batch.Sources[a]
	q.MigrationStatus = api.MIGRATIONSTATUS_BLOCKED
	q.MigrationStatusMessage = blockedReasonPrivilege + ": OpenVDDK needs X"

	var d Daemon
	d.privileges.records = map[uuid.UUID]privilegeRecord{a: {key: privilegeKeyFor(q, inst, src), check: source.PrivilegeCheck{Outcome: source.PrivilegesGranted}, checked: now}}

	// A young GRANTED result releases the stored denial and keeps the entry in the selection.
	now = now.Add(privilegeMaxAge - time.Second)
	require.Empty(t, d.privilegeDenial(q, inst, src, true))
	selection := map[string]queue.MigrationState{"batch": {
		QueueEntries: map[uuid.UUID]migration.QueueEntry{a: q},
		Instances:    map[uuid.UUID]migration.Instance{a: inst},
		Sources:      map[uuid.UUID]migration.Source{a: src},
		Targets:      map[uuid.UUID]migration.Target{},
	}}
	d.dropUncheckedEntries(selection)
	require.Contains(t, selection["batch"].QueueEntries, a)

	// At privilegeMaxAge the result is not used any more: the denial stays and the entry is left out.
	now = now.Add(time.Second)
	require.Equal(t, q.MigrationStatusMessage, d.privilegeDenial(q, inst, src, true))
	d.dropUncheckedEntries(selection)
	require.Empty(t, selection)
}

func TestPrivilegeDenial(t *testing.T) {
	state := make(map[string]queue.MigrationState)
	id := addPrivilegeEntry(state, "batch", "vc", "vm-1")
	batch := state["batch"]
	q, inst, src := batch.QueueEntries[id], batch.Instances[id], batch.Sources[id]
	q.MigrationStatus = api.MIGRATIONSTATUS_BLOCKED
	const saved = "Missing vCenter privilege: OpenVDDK needs Datastore.Browse"
	const composite = saved + "\nArtifact error: Old"
	q.MigrationStatusMessage = composite

	var d Daemon
	require.Equal(t, saved, d.privilegeDenial(q, inst, src, true))
	require.Equal(t, saved, d.privilegeDenial(q, inst, migration.Source{}, false))

	record := privilegeRecord{key: privilegeKeyFor(q, inst, src), checked: privilegeNow()}
	d.privileges.records = make(map[uuid.UUID]privilegeRecord)
	record.check = source.PrivilegeCheck{Outcome: source.PrivilegesDenied, Detail: "OpenVDDK needs Datastore.FileManagement"}
	d.privileges.records[id] = record
	require.Equal(t, "Missing vCenter privilege: OpenVDDK needs Datastore.FileManagement", d.privilegeDenial(q, inst, src, true))

	waiting := q
	waiting.MigrationStatus = api.MIGRATIONSTATUS_WAITING
	require.Equal(t, "Missing vCenter privilege: OpenVDDK needs Datastore.FileManagement", d.privilegeDenial(waiting, inst, src, true))
	require.Empty(t, d.privilegeDenial(waiting, inst, src, false))
	require.Empty(t, d.privilegeDenial(waiting, inst, migration.Source{Name: src.Name}, true))
	other := q
	other.DiskLibrary = "vmware"
	require.Empty(t, d.privilegeDenial(other, inst, src, true))

	record.check = source.PrivilegeCheck{Outcome: source.PrivilegesGranted}
	d.privileges.records[id] = record
	require.Empty(t, d.privilegeDenial(q, inst, src, true))
	require.Equal(t, saved, d.privilegeDenial(q, inst, src, false))
	require.Equal(t, saved, d.privilegeDenial(q, inst, migration.Source{Name: src.Name}, true))
	moved := src
	moved.Name = "other"
	require.Equal(t, saved, d.privilegeDenial(q, inst, moved, true))
	changed := inst
	changed.Properties.SourceSpecificID = "vm-2"
	require.Equal(t, saved, d.privilegeDenial(q, changed, src, true))
	record.key.library = "vmware"
	d.privileges.records[id] = record
	require.Equal(t, saved, d.privilegeDenial(q, inst, src, true))

	record.key = privilegeKeyFor(q, inst, src)
	record.check = source.PrivilegeCheck{Outcome: source.PrivilegesIndeterminate, Detail: "no result"}
	d.privileges.records[id] = record
	require.Empty(t, d.privilegeDenial(waiting, inst, src, true))
	for _, local := range []string{"Artifact error: New", "Filesystem error: Missing", "Filesystem error: Missing", ""} {
		denial := d.privilegeDenial(q, inst, src, true)
		require.Equal(t, saved, denial)
		q.MigrationStatusMessage = combineBlockReasons(denial, local)
		if local == "" {
			require.Equal(t, saved, q.MigrationStatusMessage)
		} else {
			require.Equal(t, saved+"\n"+local, q.MigrationStatusMessage)
		}
	}

	for _, message := range []string{"", "Missing vCenter privilege", "Missing vCenter privileges: Other", "Artifact error: Old\n" + saved} {
		q.MigrationStatusMessage = message
		require.Empty(t, d.privilegeDenial(q, inst, src, true))
	}

	require.Equal(t, "Artifact error: New", combineBlockReasons("", "Artifact error: New"))
	require.Empty(t, combineBlockReasons("", ""))
}

func TestDropUncheckedEntries(t *testing.T) {
	state := make(map[string]queue.MigrationState)
	var d Daemon
	d.privileges.records = make(map[uuid.UUID]privilegeRecord)
	add := func(name string, outcome source.PrivilegeOutcome) uuid.UUID {
		id := addPrivilegeEntry(state, name, "vc", "vm-1")
		batch := state[name]
		d.privileges.records[id] = privilegeRecord{
			key:     privilegeKeyFor(batch.QueueEntries[id], batch.Instances[id], batch.Sources[id]),
			check:   source.PrivilegeCheck{Outcome: outcome},
			checked: privilegeNow(),
		}

		return id
	}

	granted := add("mixed", source.PrivilegesGranted)
	unknown := add("mixed", source.PrivilegesIndeterminate)
	other := addPrivilegeEntry(state, "mixed", "vc", "vm-2")
	addPrivilegeEntry(state, "mixed", "vc", "vm-3")
	add("mixed", source.PrivilegesDenied)
	mismatch := add("mixed", source.PrivilegesGranted)
	missing := add("mixed", source.PrivilegesGranted)
	wrongType := add("mixed", source.PrivilegesGranted)
	add("empty", source.PrivilegesDenied)

	batch := state["mixed"]
	q := batch.QueueEntries[other]
	q.DiskLibrary = "vmware"
	batch.QueueEntries[other] = q
	inst := batch.Instances[mismatch]
	inst.Properties.SourceSpecificID = "vm-4"
	batch.Instances[mismatch] = inst
	delete(batch.Sources, missing)
	batch.Sources[wrongType] = migration.Source{Name: "vc"}

	d.dropUncheckedEntries(state)
	require.NotContains(t, state, "empty")
	batch = state["mixed"]
	want := []uuid.UUID{granted, unknown, other}
	require.ElementsMatch(t, want, slices.Collect(maps.Keys(batch.QueueEntries)))
	require.ElementsMatch(t, want, slices.Collect(maps.Keys(batch.Instances)))
	require.ElementsMatch(t, want, slices.Collect(maps.Keys(batch.Sources)))
	require.ElementsMatch(t, want, slices.Collect(maps.Keys(batch.Targets)))
	require.Equal(t, q, batch.QueueEntries[other])
}

func TestBlockedReasonPrivilege(t *testing.T) {
	var snapshot statsSnapshot
	for _, tt := range []struct {
		message string
		want    string
	}{
		{"Missing vCenter privilege: OpenVDDK needs Datastore.Browse\nArtifact error: Missing", blockedReasonPrivilege},
		{"VMware source refused the login: Update the source credentials", blockedReasonLogin},
		{"Missing vCenter privilege", blockedReasonUnknown},
		{"Missing vCenter privileges: Other", blockedReasonUnknown},
		{"Missing vCenter privilege : Other", blockedReasonUnknown},
		{"Artifact error: Missing\nMissing vCenter privilege: Other", blockedReasonArtifact},
	} {
		q := migration.QueueEntry{MigrationStatusMessage: tt.message}
		require.Equal(t, tt.want, snapshot.blockedReason(q), "%s", tt.message)
	}
}
