package api

import (
	"context"
	"database/sql"
	"errors"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	incusAPI "github.com/lxc/incus/v7/shared/api"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/queue"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/internal/target"
	"github.com/FuturFusion/migration-manager/internal/util"
	"github.com/FuturFusion/migration-manager/shared/api"
)

const (
	finalRunningMessage    = "The source VM is running again after the final copy. Its later writes are not in the copy. The source VM was left running. Check the target state, then cancel and retry."
	finalUnconfirmedTarget = "The source VM was not started because the target state could not be confirmed."
	finalRestartPending    = "The source VM was off at the final check. The restart outcome is not yet confirmed. Check both VMs before starting either."
)

// finalChecksSource answers the final inventory of each source with its VMs of vms and its networks of networks, and
// records every source VM start; a PowerOffVM call would panic. onPowerOn, when set, runs before each start.
type finalChecksSource struct {
	mu         sync.Mutex
	vms        migration.Instances
	networks   migration.Networks
	powerOns   []uuid.UUID
	powerOnErr map[uuid.UUID]error
	onPowerOn  func(id uuid.UUID)

	// failFirst makes the first start fail, whatever VM it is for.
	failFirst error
}

func useFinalChecksSource(t *testing.T, s *finalChecksSource) {
	t.Helper()

	original := source.NewVMSource
	t.Cleanup(func() { source.NewVMSource = original })
	source.NewVMSource = func(apiSrc api.Source) (source.Source, error) {
		return &source.SourceMock{
			TimeoutFunc:    func() time.Duration { return time.Second },
			ConnectFunc:    func(context.Context) error { return nil },
			DisconnectFunc: func(context.Context) error { return nil },
			GetAllVMsFunc: func(context.Context, ...string) (migration.Instances, migration.Networks, migration.Warnings, error) {
				vms := slices.DeleteFunc(slices.Clone(s.vms), func(vm migration.Instance) bool { return vm.Source != apiSrc.Name })
				networks := slices.DeleteFunc(slices.Clone(s.networks), func(n migration.Network) bool { return n.Source != apiSrc.Name })
				return vms, networks, nil, nil
			},
			PowerOnVMFunc: func(_ context.Context, id uuid.UUID) error {
				if s.onPowerOn != nil {
					s.onPowerOn(id)
				}

				s.mu.Lock()
				defer s.mu.Unlock()

				s.powerOns = append(s.powerOns, id)
				if len(s.powerOns) == 1 && s.failFirst != nil {
					return s.failFirst
				}

				return s.powerOnErr[id]
			},
		}, nil
	}
}

// renameTarget is a target whose VMs the test sets by name; it records every inspected name.
type renameTarget struct {
	mu        sync.Mutex
	vms       map[string]*incusAPI.Instance
	inspected []string
}

func useRenameTarget(t *testing.T, f *watchdogFixture, r *renameTarget) {
	t.Helper()

	original := target.NewTarget
	t.Cleanup(func() { target.NewTarget = original })
	target.NewTarget = func(api.Target) (target.Target, error) {
		return &target.TargetMock{
			TimeoutFunc:    func() time.Duration { return time.Second },
			GetNameFunc:    func() string { return "tgt" },
			ConnectFunc:    func(context.Context) error { return nil },
			DisconnectFunc: func(context.Context) error { return nil },
			SetProjectFunc: func(string) error { return nil },
			GetDetailsFunc: func(context.Context) (*target.IncusDetails, error) {
				return f.details, nil
			},
			GetInstanceFunc: func(name string) (*incusAPI.Instance, string, error) {
				r.mu.Lock()
				defer r.mu.Unlock()

				r.inspected = append(r.inspected, name)
				vm, ok := r.vms[name]
				if !ok {
					return nil, "", incusAPI.StatusErrorf(http.StatusNotFound, "Instance not found")
				}

				return vm, "", nil
			},
		}, nil
	}
}

// workerTargetVM returns the target VM of the entry of id: running, owned by the entry, with the worker device.
func workerTargetVM(t *testing.T, f *watchdogFixture, id uuid.UUID, inst migration.Instance) *incusAPI.Instance {
	t.Helper()

	owner, err := f.entry(t, id).OwnerID()
	require.NoError(t, err)
	vm := &incusAPI.Instance{Name: inst.GetName(), StatusCode: incusAPI.Running, Status: incusAPI.Running.String()}
	vm.Config = map[string]string{"user.migration_owner": owner}
	vm.ExpandedConfig = vm.Config
	vm.Devices = map[string]map[string]string{util.WorkerDevice(inst.GetArchitecture()): {"type": "disk"}}
	vm.ExpandedDevices = vm.Devices
	return vm
}

// finishedEntries moves the first count entries of batch b1 (vm1, then vm2) to WORKER_DONE with a complete copy and
// returns the fixture and the state of the running batch. running is the power state of the source VMs at the start
// of the migration.
func finishedEntries(t *testing.T, running bool, count int) (*watchdogFixture, queue.BatchMigrationState) {
	t.Helper()

	f := newWatchdogFixture(t)
	for _, id := range []uuid.UUID{f.vm1, f.vm2}[:count] {
		f.setEntry(t, id, api.MIGRATIONSTATUS_WORKER_DONE, migration.IMPORTSTAGE_COMPLETE, running)
	}

	state, err := f.d.queueHandler.GetMigrationState(t.Context(), api.BATCHSTATUS_RUNNING, api.MIGRATIONSTATUS_WORKER_DONE)
	require.NoError(t, err)
	return f, state
}

// stopped returns the inventory record of the VM of id with the source VM off.
func stopped(state queue.BatchMigrationState, id uuid.UUID) migration.Instance {
	inst := state["b1"].Instances[id]
	inst.Properties.Running = false
	return inst
}

func storedEntry(t *testing.T, f *watchdogFixture, id uuid.UUID) migration.QueueEntry {
	t.Helper()

	q, err := f.d.queue.GetByInstanceUUID(t.Context(), id)
	require.NoError(t, err)
	return *q
}

// A renamed source VM that ran at the start of the migration is started again only when the target still runs the
// migration worker under the stored name; the message tells the outcome.
func TestFinalChecksRenamedSource(t *testing.T) {
	prefix := "Instance source name has changed (expected \"vm1\", found \"vm1-renamed\"). "
	withWorker := func(t *testing.T, f *watchdogFixture, inst migration.Instance) *incusAPI.Instance {
		t.Helper()

		return workerTargetVM(t, f, f.vm1, inst)
	}

	tests := []struct {
		name        string
		running     bool
		vm          func(t *testing.T, f *watchdogFixture, inst migration.Instance) *incusAPI.Instance
		powerOnErr  error
		wantMessage string
		wantStarts  int
		wantInspect bool
	}{
		{name: "started again", running: true, vm: withWorker, wantMessage: prefix + "The source VM was started again.", wantStarts: 1, wantInspect: true},
		{name: "off at the start", vm: withWorker, wantMessage: prefix + "The source VM was left off because it was off when the migration started."},
		{
			name:    "the target runs the migrated system",
			running: true,
			vm: func(t *testing.T, f *watchdogFixture, inst migration.Instance) *incusAPI.Instance {
				t.Helper()

				vm := workerTargetVM(t, f, f.vm1, inst)
				vm.Devices, vm.ExpandedDevices = nil, nil
				return vm
			},
			wantMessage: prefix + finalUnconfirmedTarget,
			wantInspect: true,
		},
		{
			name:    "the target VM is off without the worker",
			running: true,
			vm: func(t *testing.T, f *watchdogFixture, inst migration.Instance) *incusAPI.Instance {
				t.Helper()

				vm := workerTargetVM(t, f, f.vm1, inst)
				vm.Devices, vm.ExpandedDevices = nil, nil
				vm.StatusCode, vm.Status = incusAPI.Stopped, incusAPI.Stopped.String()
				return vm
			},
			wantMessage: prefix + finalUnconfirmedTarget,
			wantInspect: true,
		},
		{
			name:    "another entry owns the target VM",
			running: true,
			vm: func(t *testing.T, f *watchdogFixture, inst migration.Instance) *incusAPI.Instance {
				t.Helper()

				vm := workerTargetVM(t, f, f.vm1, inst)
				vm.Config = map[string]string{"user.migration_owner": "other"}
				vm.ExpandedConfig = vm.Config
				return vm
			},
			wantMessage: prefix + finalUnconfirmedTarget,
			wantInspect: true,
		},
		{name: "the target VM is missing", running: true, wantMessage: prefix + finalUnconfirmedTarget, wantInspect: true},
		{
			name:        "the start fails",
			running:     true,
			vm:          withWorker,
			powerOnErr:  errors.New("vCenter refused"),
			wantMessage: prefix + "Starting the source VM failed: Failed to power on source VM: vCenter refused; check its power state.",
			wantStarts:  1,
			wantInspect: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f, state := finishedEntries(t, tc.running, 1)
			inst := state["b1"].Instances[f.vm1]
			renamed := stopped(state, f.vm1)
			renamed.Properties.Name = "vm1-renamed"

			r := &renameTarget{vms: map[string]*incusAPI.Instance{}}
			if tc.vm != nil {
				r.vms["vm1"] = tc.vm(t, f, inst)
			}

			useRenameTarget(t, f, r)
			src := &finalChecksSource{vms: migration.Instances{renamed}, powerOnErr: map[uuid.UUID]error{f.vm1: tc.powerOnErr}}

			// The ERROR is stored before the source VM is started.
			src.onPowerOn = func(id uuid.UUID) {
				q := storedEntry(t, f, id)
				require.Equal(t, api.MIGRATIONSTATUS_ERROR, q.MigrationStatus)
				require.Equal(t, prefix+finalRestartPending, q.MigrationStatusMessage)
			}

			useFinalChecksSource(t, src)

			require.NoError(t, f.d.finalSourceAndTargetChecks(t.Context(), state))
			q := storedEntry(t, f, f.vm1)
			require.Equal(t, api.MIGRATIONSTATUS_ERROR, q.MigrationStatus)
			require.Equal(t, tc.wantMessage, q.MigrationStatusMessage)
			require.Equal(t, migration.IMPORTSTAGE_COMPLETE, q.ImportStage)
			require.Equal(t, tc.wantMessage, state["b1"].QueueEntries[f.vm1].MigrationStatusMessage)
			require.Len(t, src.powerOns, tc.wantStarts)
			if tc.wantInspect {
				// The target VM still has the stored name.
				require.Equal(t, []string{"vm1"}, r.inspected)
			} else {
				require.Empty(t, r.inspected)
			}
		})
	}
}

// Each renamed source VM has its own outcome: a failed start does not stop the start of the next one.
func TestFinalChecksTwoRenamedSources(t *testing.T) {
	f, state := finishedEntries(t, true, 2)
	r := &renameTarget{vms: map[string]*incusAPI.Instance{}}
	inventory := make(migration.Instances, 0, 2)
	for _, id := range []uuid.UUID{f.vm1, f.vm2} {
		inst := state["b1"].Instances[id]
		r.vms[inst.GetName()] = workerTargetVM(t, f, id, inst)
		renamed := stopped(state, id)
		renamed.Properties.Name = inst.GetName() + "-renamed"
		inventory = append(inventory, renamed)
	}

	useRenameTarget(t, f, r)

	// The first start fails, whichever VM comes first; the second still runs.
	src := &finalChecksSource{vms: inventory, failFirst: errors.New("vCenter refused")}
	useFinalChecksSource(t, src)

	require.NoError(t, f.d.finalSourceAndTargetChecks(t.Context(), state))
	require.Len(t, src.powerOns, 2)
	require.ElementsMatch(t, []uuid.UUID{f.vm1, f.vm2}, src.powerOns)
	require.True(t, strings.HasSuffix(storedEntry(t, f, src.powerOns[0]).MigrationStatusMessage, "Starting the source VM failed: Failed to power on source VM: vCenter refused; check its power state."))
	require.True(t, strings.HasSuffix(storedEntry(t, f, src.powerOns[1]).MigrationStatusMessage, "The source VM was started again."))
}

// A target that does not answer ends the inspection at the target timeout: the source VM is not started, and the
// message says so.
func TestFinalChecksRenameInspectionTimesOut(t *testing.T) {
	f, state := finishedEntries(t, true, 1)
	renamed := stopped(state, f.vm1)
	renamed.Properties.Name = "vm1-renamed"

	// Like the Incus client, the target answers within the context of its Connect only.
	original := target.NewTarget
	t.Cleanup(func() { target.NewTarget = original })
	target.NewTarget = func(api.Target) (target.Target, error) {
		var connected context.Context
		return &target.TargetMock{
			TimeoutFunc: func() time.Duration { return 100 * time.Millisecond },
			GetNameFunc: func() string { return "tgt" },
			ConnectFunc: func(ctx context.Context) error {
				connected = ctx
				return nil
			},
			DisconnectFunc: func(context.Context) error { return nil },
			SetProjectFunc: func(string) error { return nil },
			GetInstanceFunc: func(string) (*incusAPI.Instance, string, error) {
				<-connected.Done()
				return nil, "", connected.Err()
			},
		}, nil
	}

	src := &finalChecksSource{vms: migration.Instances{renamed}}
	useFinalChecksSource(t, src)

	done := make(chan error, 1)
	go func() { done <- f.d.finalSourceAndTargetChecks(t.Context(), state) }()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("The final checks did not end")
	}

	require.Empty(t, src.powerOns)
	require.True(t, strings.HasSuffix(storedEntry(t, f, f.vm1).MigrationStatusMessage, finalUnconfirmedTarget))
}

// An inspection that answers only after the target timeout does not count, also when its answer is a worker: that
// source VM is not started, and the next renamed source VM is.
func TestFinalChecksRenameLateInspection(t *testing.T) {
	f, state := finishedEntries(t, true, 2)
	inventory := make(migration.Instances, 0, 2)
	workers := map[string]*incusAPI.Instance{}
	for _, id := range []uuid.UUID{f.vm1, f.vm2} {
		inst := state["b1"].Instances[id]
		workers[inst.GetName()] = workerTargetVM(t, f, id, inst)
		renamed := stopped(state, id)
		renamed.Properties.Name = inst.GetName() + "-renamed"
		inventory = append(inventory, renamed)
	}

	original := target.NewTarget
	t.Cleanup(func() { target.NewTarget = original })
	target.NewTarget = func(api.Target) (target.Target, error) {
		var connected context.Context
		return &target.TargetMock{
			TimeoutFunc: func() time.Duration { return 100 * time.Millisecond },
			GetNameFunc: func() string { return "tgt" },
			ConnectFunc: func(ctx context.Context) error {
				connected = ctx
				return nil
			},
			DisconnectFunc: func(context.Context) error { return nil },
			SetProjectFunc: func(string) error { return nil },
			GetInstanceFunc: func(name string) (*incusAPI.Instance, string, error) {
				// The target VM of vm1 answers with a worker, but only after the target timeout.
				if name == "vm1" {
					<-connected.Done()
				}

				return workers[name], "", nil
			},
		}, nil
	}

	src := &finalChecksSource{vms: inventory}
	useFinalChecksSource(t, src)

	require.NoError(t, f.d.finalSourceAndTargetChecks(t.Context(), state))
	require.Equal(t, []uuid.UUID{f.vm2}, src.powerOns)
	require.True(t, strings.HasSuffix(storedEntry(t, f, f.vm1).MigrationStatusMessage, finalUnconfirmedTarget))
	require.True(t, strings.HasSuffix(storedEntry(t, f, f.vm2).MigrationStatusMessage, "The source VM was started again."))
}

// A batch that would compute another destination AND other networks now does not move the completed copy: the
// whole stored placement stays, its networks included, and the entry finishes its checks.
func TestFinalChecksKeepTheStoredPlacementWithOtherNetworks(t *testing.T) {
	f, state := finishedEntries(t, true, 1)
	ctx := t.Context()
	hwaddr := "00:16:3e:00:00:01"
	inst := state["b1"].Instances[f.vm1]
	inst.Properties.NICs = []api.InstancePropertiesNIC{{UUID: uuid.New(), SourceSpecificID: "network-1", HardwareAddress: hwaddr, Location: "net-a"}}
	require.NoError(t, f.d.instance.Update(ctx, &inst, true))
	_, err := f.d.network.Create(ctx, migration.Network{
		UUID:             inst.Properties.NICs[0].UUID,
		Type:             api.NETWORKTYPE_VMWARE_STANDARD,
		SourceSpecificID: "network-1",
		Location:         "path/to/net-a",
		Source:           inst.Source,
		Overrides:        api.NetworkPlacement{Network: "computed-net", NICType: api.INCUSNICTYPE_MANAGED},
	})
	require.NoError(t, err)

	q := f.entry(t, f.vm1)
	q.Placement.Networks = map[string]api.NetworkPlacement{hwaddr: {Network: "stored-net", NICType: api.INCUSNICTYPE_MANAGED}}
	require.NoError(t, f.d.queue.Update(ctx, q))
	before := storedEntry(t, f, f.vm1).Placement

	state, err = f.d.queueHandler.GetMigrationState(ctx, api.BATCHSTATUS_RUNNING, api.MIGRATIONSTATUS_WORKER_DONE)
	require.NoError(t, err)

	// The batch computes another target and other networks now.
	networks, err := f.d.network.GetAll(ctx)
	require.NoError(t, err)
	s := state["b1"]
	computed, err := f.d.batch.DeterminePlacement(ctx, s.Instances[f.vm1], migration.FilterUsedNetworks(networks, migration.Instances{s.Instances[f.vm1]}), s.Batch, nil)
	require.NoError(t, err)
	require.NotEqual(t, before.TargetName, computed.TargetName)
	require.Equal(t, "computed-net", computed.Networks[hwaddr].Network)

	f.details.NetworksByProject = map[string][]incusAPI.Network{"default": {{Name: "stored-net", Managed: true, Type: "bridge"}}}
	src := &finalChecksSource{vms: migration.Instances{stopped(state, f.vm1)}}
	useFinalChecksSource(t, src)

	require.NoError(t, f.d.finalSourceAndTargetChecks(ctx, state))
	after := storedEntry(t, f, f.vm1)
	require.Equal(t, api.MIGRATIONSTATUS_WORKER_DONE, after.MigrationStatus)
	require.Equal(t, before, after.Placement)
	require.Empty(t, src.powerOns)
}

// An inspection answer counts only when it completed before the deadline, also when the timer has not cancelled the
// context yet.
func TestInspectionAnswer(t *testing.T) {
	deadline := time.Now().Add(time.Hour)
	live, cancelLive := context.WithDeadline(t.Context(), deadline)
	defer cancelLive()

	cancelled, cancel := context.WithDeadline(t.Context(), deadline)
	cancel()

	tests := []struct {
		name      string
		ctx       context.Context
		completed time.Time
		want      workerDoneState
		wantErr   error
	}{
		{name: "before the deadline", ctx: live, completed: deadline.Add(-time.Nanosecond), want: targetWorker},
		{name: "at the deadline", ctx: live, completed: deadline, want: targetUnknown, wantErr: context.DeadlineExceeded},
		{name: "after the deadline", ctx: live, completed: deadline.Add(time.Second), want: targetUnknown, wantErr: context.DeadlineExceeded},
		{name: "cancelled", ctx: cancelled, completed: deadline.Add(-time.Second), want: targetUnknown, wantErr: context.Canceled},
		{name: "no deadline", ctx: t.Context(), completed: deadline.Add(time.Hour), want: targetWorker},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := inspectionAnswer(tc.ctx, tc.completed, targetWorker, nil)
			require.Equal(t, tc.want, got)
			if tc.wantErr == nil {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, tc.wantErr)
			}
		})
	}
}

// The placement of a completed copy: a changed destination keeps the whole stored placement, changed network
// mappings alone replace only those.
func TestFinalPlacementUpdate(t *testing.T) {
	stored := api.Placement{
		TargetName:    "tgt",
		TargetProject: "default",
		StoragePools:  map[string]string{"root": "pool1"},
		Networks:      map[string]api.NetworkPlacement{"00:16:3e:00:00:01": {Network: "net1"}},
		Running:       true,
	}

	otherNetworks := map[string]api.NetworkPlacement{"00:16:3e:00:00:01": {Network: "net2"}}
	tests := []struct {
		name        string
		change      func(p *api.Placement)
		wantReplace *api.Placement
		wantChanged bool
	}{
		{name: "nothing changed", change: func(p *api.Placement) {}},
		{name: "other target", change: func(p *api.Placement) { p.TargetName = "other" }, wantChanged: true},
		{name: "other project", change: func(p *api.Placement) { p.TargetProject = "other" }, wantChanged: true},
		{name: "other storage pool", change: func(p *api.Placement) { p.StoragePools = map[string]string{"root": "pool2"} }, wantChanged: true},
		{
			name:        "other target and other networks",
			change:      func(p *api.Placement) { p.TargetName, p.Networks = "other", otherNetworks },
			wantChanged: true,
		},
		{
			name:        "other networks only",
			change:      func(p *api.Placement) { p.Networks, p.Running = otherNetworks, false },
			wantReplace: &api.Placement{TargetName: "tgt", TargetProject: "default", StoragePools: map[string]string{"root": "pool1"}, Networks: otherNetworks, Running: true},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			computed := stored
			tc.change(&computed)
			replace, changed := finalPlacementUpdate(stored, computed)
			require.Equal(t, tc.wantChanged, changed)
			require.Equal(t, tc.wantReplace, replace)
		})
	}
}

// A changed disk list decides before a changed name, and a running source VM decides before both and before force:
// neither source VM is started or stopped.
func TestFinalChecksOutcomeOrder(t *testing.T) {
	tests := []struct {
		name       string
		running    bool
		force      bool
		wantPrefix string
		wantSuffix string
	}{
		{name: "disks and name changed", wantPrefix: "Instance source disks have changed (old: ", wantSuffix: "). The source VM was left off because its disk list changed after the copy. Start it in vCenter when it is safe, then cancel and retry."},
		{name: "running, disks and name changed, forced", running: true, force: true, wantPrefix: finalRunningMessage, wantSuffix: finalRunningMessage},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f, state := finishedEntries(t, true, 1)
			s := state["b1"]
			s.Batch.Defaults.ForceConflictResolution = tc.force
			state["b1"] = s

			changed := stopped(state, f.vm1)
			changed.Properties.Running = tc.running
			changed.Properties.Name = "vm1-renamed"
			changed.Properties.Disks = append(changed.Properties.Disks, api.InstancePropertiesDisk{Name: "disk2"})

			r := &renameTarget{vms: map[string]*incusAPI.Instance{"vm1": workerTargetVM(t, f, f.vm1, state["b1"].Instances[f.vm1])}}
			useRenameTarget(t, f, r)
			src := &finalChecksSource{vms: migration.Instances{changed}}
			useFinalChecksSource(t, src)

			require.NoError(t, f.d.finalSourceAndTargetChecks(t.Context(), state))
			q := storedEntry(t, f, f.vm1)
			require.Equal(t, api.MIGRATIONSTATUS_ERROR, q.MigrationStatus)
			require.True(t, strings.HasPrefix(q.MigrationStatusMessage, tc.wantPrefix), q.MigrationStatusMessage)
			require.True(t, strings.HasSuffix(q.MigrationStatusMessage, tc.wantSuffix), q.MigrationStatusMessage)
			require.Empty(t, src.powerOns)
			require.Empty(t, r.inspected)
		})
	}
}

// Every finished entry gets the target check, also with an unchanged source after a resolve; a failure is a CONFLICT
// that leaves the source VM off.
func TestFinalChecksValidateEveryEntry(t *testing.T) {
	f, state := finishedEntries(t, true, 1)

	// The stored record and the inventory are equal: ApplyUpdates reports no change (an empty architecture would be
	// set to its default and count as one).
	unchanged := stopped(state, f.vm1)
	unchanged.Properties.Architecture = "x86_64"
	_, updated := unchanged.ApplyUpdates(unchanged)
	require.False(t, updated)
	s := state["b1"]
	s.Instances[f.vm1] = unchanged
	state["b1"] = s

	// The target no longer has the instance.
	f.details = &target.IncusDetails{Name: "tgt", Projects: []string{"default"}, StoragePools: []string{"default"}}
	src := &finalChecksSource{vms: migration.Instances{unchanged}}
	useFinalChecksSource(t, src)

	require.NoError(t, f.d.finalSourceAndTargetChecks(t.Context(), state))
	q := storedEntry(t, f, f.vm1)
	require.Equal(t, api.MIGRATIONSTATUS_CONFLICT, q.MigrationStatus)
	require.Equal(t, "Instance can no longer be placed on the target: Could not find instance with name \"vm1\" on target \"tgt\" in project \"default\". The source VM is off and stays off so that the completed copy stays current. Fix the cause and resolve to retry the final checks. When the checks pass, the migration proceeds to its final steps unless the manager had already detected that the migration window had ended. In that case, the manager tries to reset the migration for the next window and to restart the source VM if it was initially running. Or cancel to request a source restart.", q.MigrationStatusMessage)
	require.Equal(t, migration.IMPORTSTAGE_COMPLETE, q.ImportStage)
	require.Empty(t, src.powerOns)
}

// A placement that the batch would compute differently now (the batch default target is "default") does not move the
// completed copy: the whole stored placement stays and the entry finishes its checks.
func TestFinalChecksKeepTheStoredPlacement(t *testing.T) {
	f, state := finishedEntries(t, true, 1)
	before := storedEntry(t, f, f.vm1).Placement
	src := &finalChecksSource{vms: migration.Instances{stopped(state, f.vm1)}}
	useFinalChecksSource(t, src)

	require.NoError(t, f.d.finalSourceAndTargetChecks(t.Context(), state))
	q := storedEntry(t, f, f.vm1)
	require.Equal(t, api.MIGRATIONSTATUS_WORKER_DONE, q.MigrationStatus)
	require.Equal(t, before, q.Placement)
	require.Equal(t, "tgt", q.Placement.TargetName)
	require.Empty(t, src.powerOns)
}

// At the end of its window, an entry that the final checks stopped keeps its ERROR or CONFLICT: the window-end reset
// does not start its source VM.
func TestFinalizeKeepsTheOutcomeAtTheWindowEnd(t *testing.T) {
	tests := []struct {
		name       string
		running    bool
		wantStatus api.MigrationStatusType
	}{
		{name: "running source", running: true, wantStatus: api.MIGRATIONSTATUS_ERROR},
		{name: "target check fails", wantStatus: api.MIGRATIONSTATUS_CONFLICT},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f, state := finishedEntries(t, true, 1)
			// A valid window that ended. The service refuses a window in the past, so the window moves into the past
			// afterwards.
			start := time.Now().UTC().Add(time.Hour)
			_, err := f.d.window.Create(t.Context(), migration.Window{Name: "night", Batch: "b1", Start: start, End: start.Add(time.Hour)})
			require.NoError(t, err)
			_, err = f.d.db.DB.ExecContext(t.Context(), "UPDATE migration_windows SET start = ?, end = ? WHERE name = ?", start.Add(-3*time.Hour), start.Add(-2*time.Hour), "night")
			require.NoError(t, err)
			q := f.entry(t, f.vm1)
			q.MigrationWindowName = sql.NullString{String: "night", Valid: true}
			require.NoError(t, f.d.queue.Update(t.Context(), q))

			inventory := stopped(state, f.vm1)
			inventory.Properties.Running = tc.running
			if !tc.running {
				f.details = &target.IncusDetails{Name: "tgt", Projects: []string{"default"}, StoragePools: []string{"default"}}
			}

			src := &finalChecksSource{vms: migration.Instances{inventory}}
			useFinalChecksSource(t, src)

			require.NoError(t, f.d.finalizeCompleteInstances(t.Context()))
			require.Equal(t, tc.wantStatus, storedEntry(t, f, f.vm1).MigrationStatus)
			require.Empty(t, src.powerOns)
		})
	}
}
