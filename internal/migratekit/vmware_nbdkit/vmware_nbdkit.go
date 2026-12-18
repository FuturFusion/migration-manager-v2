package vmware_nbdkit

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"os/exec"
	"slices"
	"sync"
	"time"

	"github.com/vmware/govmomi/object"
	"github.com/vmware/govmomi/vim25/mo"
	"github.com/vmware/govmomi/vim25/soap"
	"github.com/vmware/govmomi/vim25/types"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sys/unix"

	"github.com/FuturFusion/migration-manager/internal"
	"github.com/FuturFusion/migration-manager/internal/migratekit/importerr"
	"github.com/FuturFusion/migration-manager/internal/migratekit/logingate"
	"github.com/FuturFusion/migration-manager/internal/migratekit/nbdcopy"
	"github.com/FuturFusion/migration-manager/internal/migratekit/nbdkit"
	"github.com/FuturFusion/migration-manager/internal/migratekit/passprogress"
	"github.com/FuturFusion/migration-manager/internal/migratekit/progress"
	"github.com/FuturFusion/migration-manager/internal/migratekit/target"
	"github.com/FuturFusion/migration-manager/internal/migratekit/vmware"
	"github.com/FuturFusion/migration-manager/internal/stagelog"
	"github.com/FuturFusion/migration-manager/internal/worker"
	"github.com/FuturFusion/migration-manager/shared/api"
)

type VddkConfig struct {
	Debug       bool
	Endpoint    *url.URL
	Thumbprint  string
	Compression nbdkit.CompressionMethod
	Policy      api.VMwareDiskPolicy
}

type NbdkitServers struct {
	VddkConfig     *VddkConfig
	VirtualMachine *object.VirtualMachine
	SnapshotRef    types.ManagedObjectReference
	Servers        []*NbdkitServer
	StatusCallback func(string, bool)
	Library        nbdkit.DiskLibrary

	createUncertain bool
	createTask      *object.Task
}

type NbdkitServer struct {
	Servers *NbdkitServers
	Disk    *types.VirtualDisk
	Nbdkit  *nbdkit.NbdkitServer
}

func NewNbdkitServers(vddk *VddkConfig, vm *object.VirtualMachine, library nbdkit.DiskLibrary, statusCallback func(string, bool)) *NbdkitServers {
	return &NbdkitServers{
		VddkConfig:     vddk,
		VirtualMachine: vm,
		Servers:        []*NbdkitServer{},
		StatusCallback: statusCallback,
		Library:        library,
	}
}

func (s *NbdkitServers) createSnapshot(ctx context.Context) error {
	s.createUncertain = false
	s.createTask = nil
	passprogress.Enter(ctx, api.WorkerStageVCenterTask)
	task, err := s.VirtualMachine.CreateSnapshot(ctx, internal.IncusSnapshotName, "Ephemeral snapshot for Incus migration", false, false)
	if err != nil {
		// A lost reply can leave a create running on the server.
		s.createUncertain = !soap.IsSoapFault(err)
		return fmt.Errorf("Failed to create snapshot: %w", err)
	}

	bar := progress.NewVMwareProgressBar("Creating snapshot")
	s.StatusCallback("Creating snapshot", true)
	ctx, cancel := context.WithCancel(ctx)
	go func() {
		bar.Loop(ctx.Done())
	}()
	defer cancel()

	info, err := vmware.WaitTask(ctx, task, bar)
	if err != nil {
		if !vmware.TaskFinished(info) {
			s.createUncertain = true
			s.createTask = task
		}

		return fmt.Errorf("Snapshot create task error: %w", err)
	}

	ref, err := snapshotRef(info)
	if err != nil {
		return err
	}

	passprogress.Enter(ctx, api.WorkerStageCopy)
	s.StatusCallback("Done creating snapshot", true)
	s.SnapshotRef = ref
	return nil
}

// snapshotRef returns the snapshot that a successful create task made.
func snapshotRef(info *types.TaskInfo) (types.ManagedObjectReference, error) {
	if info == nil {
		return types.ManagedObjectReference{}, errors.New("Snapshot create task has no result")
	}

	ref, ok := info.Result.(types.ManagedObjectReference)
	if !ok || ref.Value == "" || ref.Type != "VirtualMachineSnapshot" {
		return types.ManagedObjectReference{}, fmt.Errorf("Snapshot create task has an unexpected result %v", info.Result)
	}

	return ref, nil
}

func (s *NbdkitServers) Start(ctx context.Context, validate func(d []*types.VirtualDisk) error) (err error) {
	// A failed create can still leave a snapshot, even without a task reference.
	defer func() {
		if err == nil {
			return
		}

		span := stagelog.Begin(ctx, stagelog.SnapshotRemove)
		rec, recErr := RecoverSnapshots(ctx, s.VirtualMachine, internal.IncusSnapshotName, RecoverOptions{
			Final:     target.FinalImport(ctx),
			Uncertain: s.createUncertain,
			Task:      s.createTask,
		})
		span.End(recErr)
		err = &StartRecovery{Recovery: rec, err: errors.Join(err, recErr)}
	}()

	span := stagelog.Begin(ctx, stagelog.SnapshotCreate)
	err = s.createSnapshot(ctx)
	span.End(err)
	if err != nil {
		return err
	}

	var snapshot mo.VirtualMachineSnapshot
	err = s.VirtualMachine.Properties(ctx, s.SnapshotRef, []string{"config.hardware"}, &snapshot)
	if err != nil {
		return err
	}

	allDisks := []*types.VirtualDisk{}
	for _, device := range snapshot.Config.Hardware.Device {
		switch disk := device.(type) {
		case *types.VirtualDisk:
			allDisks = append(allDisks, disk)
		}
	}

	if validate != nil {
		err := validate(allDisks)
		if err != nil {
			return fmt.Errorf("Failed to validate source disks: %w", err)
		}
	}

	span = stagelog.Begin(ctx, stagelog.NbdkitStart)
	err = s.startServers(allDisks)
	span.End(err, slog.Int("disks", len(allDisks)))
	if err != nil {
		return err
	}

	return nil
}

// startedServer is the part of a started nbdkit server that a failed start needs.
type startedServer interface {
	Stop() error
	SyncResult(err error) error
}

// stopServers stops the servers in parallel, so that their bounded waits do not add up, and returns their errors in
// server order.
func stopServers(servers []startedServer) []error {
	errs := make([]error, len(servers))
	var wg sync.WaitGroup
	for i, server := range servers {
		wg.Go(func() { errs[i] = server.Stop() })
	}

	wg.Wait()
	return errs
}

// rollbackStart stops the servers that started before a failed start, and then returns a transport violation that
// one of them recorded in place of the start error.
func rollbackStart(started []startedServer, err error) error {
	for _, stopErr := range stopServers(started) {
		if stopErr != nil {
			slog.Error("Failed to stop nbdkit server", slog.Any("error", stopErr))
		}
	}

	if errors.Is(err, nbdkit.ErrTransportPolicy) {
		return err
	}

	for _, server := range started {
		violation := server.SyncResult(nil)
		if violation != nil {
			return violation
		}
	}

	return err
}

func (s *NbdkitServers) startServers(allDisks []*types.VirtualDisk) (err error) {
	s.Servers = make([]*NbdkitServer, 0, len(allDisks))

	// The server whose start failed gives the diagnosis of the start error.
	var failed *nbdkit.NbdkitServer
	defer func() {
		if err == nil {
			return
		}

		started := make([]startedServer, 0, len(s.Servers))
		for _, server := range s.Servers {
			started = append(started, server.Nbdkit)
		}

		err = rollbackStart(started, err)

		// The rollback read the stderr of every server to the end.
		if failed != nil {
			importerr.Fill(err, func(string) *importerr.Diagnosis {
				d := failed.Diagnosis()
				return &d
			})
		}

		s.Servers = nil
	}()

	for _, disk := range allDisks {
		diskName, snapshotTree, err := vmware.IsSupportedDisk(disk)
		if err != nil {
			return err
		}

		name := diskName

		// Use the latest snapshot vmdk as the disk source so we traverse all snapshots.
		if len(snapshotTree) > 0 {
			diskName = snapshotTree[0]
		}

		password, _ := s.VddkConfig.Endpoint.User.Password()
		server, err := nbdkit.NewNbdkitBuilder().
			Server(s.VddkConfig.Endpoint.Host).
			Username(s.VddkConfig.Endpoint.User.Username()).
			Password(password).
			Thumbprint(s.VddkConfig.Thumbprint).
			VirtualMachine(s.VirtualMachine.Reference().Value).
			Snapshot(s.SnapshotRef.Value).
			Filename(diskName).
			Compression(s.VddkConfig.Compression).
			SDK(s.Library.Root).
			DiskPolicy(s.VddkConfig.Policy, s.Library.Provider).
			Build()
		if err != nil {
			return err
		}

		if err := server.Start(); err != nil {
			// The rollback also stops this server and removes its folder.
			s.Servers = append(s.Servers, &NbdkitServer{Servers: s, Disk: disk, Nbdkit: server})

			// A failed start is no disk open: the library opens the disk only for a connection.
			failed = server
			return &importerr.Error{Stage: importerr.StageStart, Disk: name, Err: err}
		}

		s.Servers = append(s.Servers, &NbdkitServer{
			Servers: s,
			Disk:    disk,
			Nbdkit:  server,
		})
	}

	return nil
}

func (s *NbdkitServers) removeSnapshot(ctx context.Context) error {
	err := removeAndConsolidate(ctx, s.removeSnapshotTask)
	if err != nil {
		return err
	}

	s.StatusCallback("Done removing snapshot", true)
	return nil
}

func removeAndConsolidate(ctx context.Context, run func(context.Context, bool) error) error {
	passprogress.Enter(ctx, api.WorkerStageVCenterTask)
	err := run(ctx, true)
	if err != nil {
		return err
	}

	passprogress.Enter(ctx, api.WorkerStageCopy)
	return nil
}

func (s *NbdkitServers) removeSnapshotTask(ctx context.Context, consolidate bool) error {
	task, err := s.VirtualMachine.RemoveSnapshot(ctx, s.SnapshotRef.Value, false, &consolidate)
	if err != nil {
		return fmt.Errorf("Failed to remove snapshot: %w", err)
	}

	bar := progress.NewVMwareProgressBar("Removing snapshot")
	s.StatusCallback("Removing snapshot", true)
	ctx, cancel := context.WithCancel(ctx)
	go func() {
		bar.Loop(ctx.Done())
	}()
	defer cancel()

	_, err = vmware.WaitTask(ctx, task, bar)
	if err != nil {
		return fmt.Errorf("Snapshot remove task failed: %w", err)
	}

	return nil
}

func (s *NbdkitServers) Stop(ctx context.Context) error {
	// Try every server and the snapshot, so one failure does not leave the rest behind.
	servers := make([]startedServer, 0, len(s.Servers))
	for _, server := range s.Servers {
		servers = append(servers, server.Nbdkit)
	}

	var errs []error
	for _, err := range stopServers(servers) {
		if err != nil {
			errs = append(errs, err)
		}
	}

	span := stagelog.Begin(ctx, stagelog.SnapshotRemove)
	err := s.removeSnapshot(ctx)
	span.End(err)
	if err != nil {
		errs = append(errs, err)
	}

	return errors.Join(errs...)
}

// interruptAll kills every nbdkit server so that blocked reads of the disk copies return.
func (s *NbdkitServers) interruptAll() {
	for _, server := range s.Servers {
		err := server.Nbdkit.Interrupt()
		if err != nil {
			slog.Error("Failed to interrupt nbdkit server", slog.Any("error", err))
		}
	}
}

// cleanupGrace bounds the cleanup once the worker is cancelled; a healthy cleanup may take as long as it needs.
var cleanupGrace = 60 * time.Second

// cleanupContext ignores the cancellation of ctx, but ends cleanupGrace after ctx is cancelled.
func cleanupContext(ctx context.Context) (context.Context, context.CancelFunc) {
	cleanup, cancel := context.WithCancel(context.WithoutCancel(ctx))
	stop := context.AfterFunc(ctx, func() {
		time.AfterFunc(cleanupGrace, cancel)
	})

	return cleanup, func() {
		stop()
		cancel()
	}
}

func (s *NbdkitServers) checkLoadedLibrary(server *NbdkitServer) error {
	diskName, _, err := vmware.IsSupportedDisk(server.Disk)
	if err != nil {
		return err
	}

	m, err := server.Nbdkit.LoadedLibrary()
	if err != nil {
		return err
	}

	err = s.Library.CheckMapped(m)
	if err != nil {
		return err
	}

	attrs := []any{
		slog.String("provider", string(s.Library.Provider)),
		slog.String("vm", s.VirtualMachine.Reference().Value),
		slog.String("snapshot", s.SnapshotRef.Value),
		slog.String("disk", diskName),
		slog.Int("pid", m.PID),
		slog.String("root", s.Library.Root),
		slog.String("path", m.Path),
		slog.Uint64("device", m.Device),
		slog.Uint64("inode", m.Inode),
		slog.String("sha256", m.SHA256),
	}

	if s.Library.Provider == api.DISKLIBRARY_OPENVDDK {
		attrs = append(attrs, slog.String("version", nbdkit.OpenVDDKVersion), slog.String("commit", nbdkit.OpenVDDKCommit))
	} else {
		attrs = append(attrs, slog.String("artifact", s.Library.ArtifactUUID.String()), slog.Time("artifact_last_updated", s.Library.ArtifactLastUpdated.UTC()))
	}

	slog.Info("Loaded disk library", attrs...)
	return nil
}

func (s *NbdkitServers) MigrationCycle(ctx context.Context, diskValidator func([]*types.VirtualDisk) error, runV2V bool) (err error) {
	err = s.Start(ctx, diskValidator)
	if err != nil {
		return err
	}
	defer func() {
		cleanupCtx, cancel := cleanupContext(ctx)
		defer cancel()

		span := stagelog.Begin(ctx, stagelog.Cleanup)
		stopErr := s.Stop(cleanupCtx)
		span.End(stopErr)
		if stopErr != nil {
			slog.Error("Failed to stop nbdkit servers", slog.Any("error", stopErr))
			err = errors.Join(err, stopErr)
		}

		// The stop read the stderr of every server to the end; only now is the diagnosis of a failed disk complete.
		importerr.Fill(err, diagnoseDisk(s.Servers, serverDiagnosis))

		// A transport report can reach its server after that disk's check: report it here.
		if errors.Is(err, nbdkit.ErrTransportPolicy) {
			return
		}

		for _, server := range s.Servers {
			violation := server.Nbdkit.SyncResult(nil)
			if violation != nil {
				err = errors.Join(err, violation)
				return
			}
		}
	}()

	// Check that every nbdkit process loaded the selected disk library before any data is copied.
	for _, server := range s.Servers {
		err := s.checkLoadedLibrary(server)
		if err != nil {
			return err
		}
	}

	jobs, err := s.planDisks(ctx, runV2V)
	if err != nil {
		return err
	}

	// Conversion-bearing copies stay serial.
	limit := internal.MaxParallelDisks
	if runV2V {
		limit = 1
	}

	if limit > 1 {
		largestFirst(jobs)
	}

	statusCallback := serializeCallback(s.StatusCallback)
	return copyJobs(ctx, jobs, limit, s.interruptAll, func(ctx context.Context, job diskJob) error {
		return syncDisk(ctx, job, statusCallback)
	})
}

// syncDisk runs the job of one disk and names the disk in its error.
func syncDisk(ctx context.Context, job diskJob, statusCallback func(string, bool)) error {
	diskCtx := stagelog.With(ctx, slog.Int("device_key", int(job.server.Disk.Key)), slog.Int64("capacity_bytes", job.server.Disk.CapacityInBytes))
	span := stagelog.Begin(diskCtx, stagelog.DiskSync)
	err := job.server.SyncToTarget(diskCtx, job.target, job.runV2V, statusCallback)
	// A forbidden transport fails this disk's copy; runDisks then stops the other copies.
	err = diskError(job.server.Disk, job.server.Nbdkit.SyncResult(err))
	span.End(err)
	return err
}

// diskError marks the error of one disk job; its diagnosis is filled after the stop of the servers.
func diskError(disk *types.VirtualDisk, err error) error {
	if err == nil {
		return nil
	}

	name, _, _ := vmware.IsSupportedDisk(disk)
	return &importerr.Error{Stage: importerr.StageDisk, Disk: name, Err: err}
}

// serverDiagnosis reads the diagnosis of the nbdkit process of a server.
func serverDiagnosis(server *NbdkitServer) importerr.Diagnosis {
	return server.Nbdkit.Diagnosis()
}

// diagnoseDisk returns the diagnosis of the server of a disk: the lines of the other servers never feed its cause.
func diagnoseDisk(servers []*NbdkitServer, read func(*NbdkitServer) importerr.Diagnosis) func(string) *importerr.Diagnosis {
	return func(disk string) *importerr.Diagnosis {
		for _, server := range servers {
			name, _, _ := vmware.IsSupportedDisk(server.Disk)
			if name == disk {
				d := read(server)
				return &d
			}
		}

		return nil
	}
}

// copyJobs runs the disk jobs; a pass that forbids a full copy decides its disks first and copies none if one is refused or fails.
func copyJobs(ctx context.Context, jobs []diskJob, limit int, interrupt func(), fn func(context.Context, diskJob) error) error {
	if target.FullCopyForbidden(ctx) {
		// A refusal of any disk wins over another error, so a refused pass is not retried.
		var firstErr error
		for _, job := range jobs {
			_, _, err := target.NeedsFullCopy(ctx, job.target)
			if errors.As(err, new(*target.FinalFullCopyError)) {
				return err
			}

			if err != nil && firstErr == nil {
				firstErr = err
			}
		}

		if firstErr != nil {
			return firstErr
		}
	}

	return runDisks(ctx, jobs, limit, interrupt, fn)
}

// diskJob is one planned disk copy of a migration cycle.
type diskJob struct {
	server *NbdkitServer
	target *target.DiskTarget
	runV2V bool
}

// diskDestination identifies where a disk copy writes.
type diskDestination struct {
	path   string
	cursor string
	device uint64
}

// importedDisks resolves the imported disks of the worker, with the rule of the disk guard; tests replace it.
var importedDisks = worker.ResolveImportedDisks

// planDisks resolves every target through the Incus agent, once, before any copy starts.
func (s *NbdkitServers) planDisks(ctx context.Context, runV2V bool) ([]diskJob, error) {
	disks, err := importedDisks(ctx)
	if err != nil {
		return nil, err
	}

	return s.planJobs(runV2V, diskResolver(disks), blockDevice)
}

// diskResolver finds the worker device of a source disk; an empty or unknown source disk matches no device.
func diskResolver(disks []worker.ImportedDisk) func(string) (string, bool, error) {
	return func(diskName string) (string, bool, error) {
		if diskName == "" {
			return "", false, fmt.Errorf("Source disk has no name")
		}

		for _, disk := range disks {
			if disk.Source == diskName {
				return disk.Path, disk.Device == "root", nil
			}
		}

		return "", false, fmt.Errorf("Failed to find any disk with migration source %q", diskName)
	}
}

// planJobs builds one job per disk and rejects shared destinations before any copy starts.
func (s *NbdkitServers) planJobs(runV2V bool, resolve func(string) (string, bool, error), device func(string) (uint64, error)) ([]diskJob, error) {
	jobs := make([]diskJob, 0, len(s.Servers))
	destinations := make([]diskDestination, 0, len(s.Servers))
	for _, server := range s.Servers {
		diskName, _, err := vmware.IsSupportedDisk(server.Disk)
		if err != nil {
			return nil, err
		}

		diskID, isRoot, err := resolve(diskName)
		if err != nil {
			return nil, err
		}

		if isRoot {
			runV2V = false
		}

		t, err := target.NewDiskTarget(s.VirtualMachine, server.Disk, diskID)
		if err != nil {
			return nil, err
		}

		number, err := device(diskID)
		if err != nil {
			return nil, err
		}

		destinations = append(destinations, diskDestination{path: diskID, cursor: t.ChangeIDPath(), device: number})
		jobs = append(jobs, diskJob{server: server, target: t, runV2V: runV2V})
	}

	err := checkDistinct(destinations)
	if err != nil {
		return nil, err
	}

	return jobs, nil
}

// blockDevice returns the device number of a block device.
func blockDevice(path string) (uint64, error) {
	var st unix.Stat_t
	err := unix.Stat(path, &st)
	if err != nil {
		return 0, fmt.Errorf("Failed to inspect target disk %q: %w", path, err)
	}

	if st.Mode&unix.S_IFMT != unix.S_IFBLK {
		return 0, importerr.Mark(importerr.StageTarget, importerr.Terminal, fmt.Errorf("Target disk %q is not a block device", path))
	}

	return st.Rdev, nil
}

// checkDistinct fails when two disks would write to the same device or change ID file.
func checkDistinct(destinations []diskDestination) error {
	paths := map[string]bool{}
	cursors := map[string]bool{}
	devices := map[uint64]bool{}
	for _, d := range destinations {
		if paths[d.path] || cursors[d.cursor] || devices[d.device] {
			return importerr.Mark(importerr.StagePlan, importerr.Terminal, fmt.Errorf("Two source disks resolve to the same target disk %q", d.path))
		}

		paths[d.path] = true
		cursors[d.cursor] = true
		devices[d.device] = true
	}

	return nil
}

// runJob runs one admitted job; a job admitted after the attempt was cancelled does no work.
func runJob(ctx context.Context, cancel context.CancelCauseFunc, job diskJob, fn func(context.Context, diskJob) error) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}

	err := fn(ctx, job)
	if err != nil {
		cancel(err)
	}

	return err
}

// largestFirst orders the jobs by capacity, largest first, so the snapshot lives about as long as the largest disk.
func largestFirst(jobs []diskJob) {
	slices.SortStableFunc(jobs, func(a, b diskJob) int {
		return cmp.Compare(b.server.Disk.CapacityInBytes, a.server.Disk.CapacityInBytes)
	})
}

// serializeCallback makes a status callback safe for concurrent disk copies.
func serializeCallback(callback func(string, bool)) func(string, bool) {
	var mu sync.Mutex
	return func(status string, isImportant bool) {
		mu.Lock()
		defer mu.Unlock()
		callback(status, isImportant)
	}
}

// runDisks runs fn for each job, at most limit at a time. The first error cancels the other jobs and calls
// interrupt to release blocked reads; runDisks returns only after every job and the interrupt have finished.
func runDisks(ctx context.Context, jobs []diskJob, limit int, interrupt func(), fn func(context.Context, diskJob) error) error {
	attemptCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	attemptCtx = context.WithValue(attemptCtx, cancelCopiesKey{}, cancel)

	interrupted := make(chan struct{})
	stop := context.AfterFunc(attemptCtx, func() {
		defer close(interrupted)
		interrupt()
	})

	var g errgroup.Group
	g.SetLimit(limit)
	for _, job := range jobs {
		if attemptCtx.Err() != nil {
			break
		}

		g.Go(func() error {
			return runJob(attemptCtx, cancel, job, fn)
		})
	}

	waitErr := g.Wait()
	if !stop() {
		<-interrupted
	}

	// The cause is the first failed job, or the parent's cancellation even after the last job succeeded.
	err := context.Cause(attemptCtx)
	if err != nil {
		return err
	}

	return waitErr
}

// runFullCopy runs nbdcopy for a full copy; tests replace it.
var runFullCopy = nbdcopy.Run

type cancelCopiesKey struct{}

// authorizeLogin asks for the permission of the next login of this disk and arms the report of its refusal (#466).
func (s *NbdkitServer) authorizeLogin(ctx context.Context) error {
	gate := logingate.From(ctx)
	if gate == nil {
		return nil
	}

	refused, err := gate.Before(ctx)
	if err != nil {
		return err
	}

	s.Nbdkit.ArmLogin(cancelOnRefusal(ctx, gate, refused))
	return nil
}

// cancelOnRefusal returns the report of a refused disk login: it reports the refusal, then cancels the sibling disk
// copies of the attempt, which do not log in again.
func cancelOnRefusal(ctx context.Context, gate logingate.Gate, refused func()) func() {
	return func() {
		refused()
		cancel, _ := ctx.Value(cancelCopiesKey{}).(context.CancelCauseFunc)
		if cancel != nil {
			cancel(gate.Err())
		}
	}
}

func (s *NbdkitServer) FullCopyToTarget(ctx context.Context, t target.Target, path string, targetIsClean bool, statusCallback func(string, bool)) error {
	diskName, _, err := vmware.IsSupportedDisk(s.Disk)
	if err != nil {
		return err
	}

	log := slog.With(
		slog.String("vm", s.Servers.VirtualMachine.Name()),
		slog.String("disk", diskName),
	)

	log.Info("Starting full copy")

	index := 1
	for i, server := range s.Servers.Servers {
		serverDiskName, _, err := vmware.IsSupportedDisk(server.Disk)
		if err != nil {
			return err
		}

		if serverDiskName == diskName {
			index = i + 1
			break
		}
	}

	uri := s.Nbdkit.LibNBDExportName()
	capacity := s.Disk.CapacityInBytes

	// A second open with the VMware library can fall back to clear-text NBD.
	if s.Servers.Library.Provider == api.DISKLIBRARY_OPENVDDK {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}

		err = s.authorizeLogin(ctx)
		if err != nil {
			return err
		}

		err = probeExportSize(uri, capacity)
		if err != nil {
			return fmt.Errorf("Failed to check the export size of disk %q: %w", diskName, err)
		}

		// The probe opened the disk and may have exposed a forbidden transport.
		err = s.Nbdkit.SyncResult(nil)
		if err != nil {
			return err
		}

		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
	}

	msg := fmt.Sprintf("Importing disk (%d/%d)", index, len(s.Servers.Servers))
	err = s.authorizeLogin(ctx)
	if err != nil {
		return err
	}

	err = runFullCopy(
		ctx,
		msg,
		uri,
		path,
		capacity,
		s.Nbdkit.CopyRequestSize(),
		targetIsClean,
		diskName,
		statusCallback,
	)
	if err != nil {
		// nbdcopy does not tell which side failed; the diagnosis of the server can.
		return fmt.Errorf("Failed full copy of disk %q: %w", diskName, importerr.Mark(importerr.StageCopy, importerr.Unknown, err))
	}

	log.Info("Full copy completed")

	return nil
}

func (s *NbdkitServer) SyncToTarget(ctx context.Context, t target.Target, runV2V bool, statusCallback func(string, bool)) error {
	snapshotChangeId, err := vmware.GetChangeID(s.Disk)
	if err != nil {
		// Rather than returning an error when CBT isn't enabled, just proceed with a dummy change ID.
		// This will always force a full disk copy, which is OK for our use case.
		snapshotChangeId = &vmware.ChangeID{
			UUID:   "",
			Number: "",
			Value:  "",
		}
	}

	needFullCopy, targetIsClean, err := target.NeedsFullCopy(ctx, t)
	if err != nil {
		return err
	}

	err = t.Connect(ctx)
	if err != nil {
		return err
	}
	defer t.Disconnect(ctx)

	path, err := t.GetPath(ctx)
	if err != nil {
		return err
	}

	var changed int64
	if needFullCopy {
		copyCtx := stagelog.With(ctx, slog.String("copy_mode", "full"))
		span := stagelog.Begin(copyCtx, stagelog.DiskCopy)
		err = s.FullCopyToTarget(ctx, t, path, targetIsClean, statusCallback)
		span.End(err, slog.String("bytes_state", "unknown"))
		if err != nil {
			return err
		}
	} else {
		copyCtx := stagelog.With(ctx, slog.String("copy_mode", "incremental"))
		span := stagelog.Begin(copyCtx, stagelog.DiskCopy)
		var stats deltaStats
		stats, err = s.incrementalCopy(ctx, t, path, statusCallback)
		changed = stats.changed
		state := "complete"
		if err != nil {
			state = "partial"
		}

		span.End(err,
			slog.Int64("changed_bytes", stats.changed),
			slog.Int64("written_bytes", stats.written),
			slog.String("bytes_state", state),
			slog.Int("inflight", stats.inflight),
			slog.Int64("request_bytes", stats.request),
			slog.Int64("slot_wait_ns", int64(stats.slotWait)),
			slog.Int64("writer_idle_ns", int64(stats.writerIdle)),
		)
		if err != nil {
			return err
		}
	}

	// The pass counts every completed copy before its change ID is written: a failed write or a retry can only count a
	// disk twice, never miss it.
	recordCompletedCopy(ctx, needFullCopy, runV2V, changed)

	if runV2V {
		slog.Info("Running virt-v2v-in-place")

		os.Setenv("LIBGUESTFS_BACKEND", "direct")

		var cmd *exec.Cmd
		if s.Servers.VddkConfig.Debug {
			cmd = exec.Command("virt-v2v-in-place", "-v", "-x", "--no-selinux-relabel", "-i", "disk", path)
		} else {
			cmd = exec.Command("virt-v2v-in-place", "--no-selinux-relabel", "-i", "disk", path)
		}

		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr

		err := cmd.Run()
		if err != nil {
			return err
		}

		err = t.WriteChangeID(ctx, &vmware.ChangeID{})
		if err != nil {
			return err
		}
	} else {
		// A cancelled attempt does not publish the change ID, after a full copy and after an incremental copy.
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}

		err = t.WriteChangeID(ctx, snapshotChangeId)
		if err != nil {
			return err
		}
	}

	return nil
}
