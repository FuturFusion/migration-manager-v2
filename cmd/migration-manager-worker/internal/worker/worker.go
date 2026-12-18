package worker

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	incusAPI "github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/revert"
	incusTLS "github.com/lxc/incus/v7/shared/tls"
	"golang.org/x/mod/semver"
	"golang.org/x/sys/unix"

	"github.com/FuturFusion/migration-manager/internal"
	"github.com/FuturFusion/migration-manager/internal/logger"
	"github.com/FuturFusion/migration-manager/internal/migratekit/logingate"
	"github.com/FuturFusion/migration-manager/internal/migratekit/nbdkit"
	"github.com/FuturFusion/migration-manager/internal/migratekit/passbytes"
	"github.com/FuturFusion/migration-manager/internal/migratekit/passprogress"
	"github.com/FuturFusion/migration-manager/internal/migratekit/target"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/internal/stagelog"
	"github.com/FuturFusion/migration-manager/internal/util"
	"github.com/FuturFusion/migration-manager/internal/version"
	"github.com/FuturFusion/migration-manager/internal/worker"
	"github.com/FuturFusion/migration-manager/internal/workerlog"
	"github.com/FuturFusion/migration-manager/internal/workertoken"
	"github.com/FuturFusion/migration-manager/shared/api"
)

type Worker struct {
	endpoint           *url.URL
	incusClient        *http.Client
	trustedFingerprint string
	source             source.Source
	uuid               string
	token              string
	runID              string
	command            api.WorkerCommandType

	// executionID identifies the execution of the current command; it is sent back with every response.
	executionID string

	// heartbeatStop joins the current work or delivery heartbeat, if registered.
	heartbeatStop func()

	idleSleep           time.Duration
	lastArtifactUpdates map[uuid.UUID]time.Time
	logFile             string
	logForwarder        *workerlog.Forwarder

	// interrupted is set when a shutdown interrupted an import.
	interrupted atomic.Bool

	// client is the one HTTP client of the worker for the migration manager; daemonClient builds it once.
	clientOnce sync.Once
	client     *http.Client

	// diskGuard resolves the imported disks and makes them read-only or writable; nil means the kernel guard.
	diskGuard DiskGuard

	// vmwareSDKRoot is where this worker unpacks the VMware SDK artifact.
	vmwareSDKRoot string

	// syncFilesystems lets tests hold the final flush without syncing the host.
	syncFilesystems func()

	connected sourceSnapshot
	newSource func(api.Source) (source.Source, error)

	// gate decides the logins of the current command; nil when the migration manager does not gate them (#466).
	gate *loginGate

	// latches hold the logins that the source refused in this worker process, by login identity (#466).
	latchMu sync.Mutex
	latches map[[sha256.Size]byte][]loginLatch
}

type sourceSnapshot struct {
	kind   api.SourceType
	digest [sha256.Size]byte
	valid  bool
}

// DiskGuard resolves the imported disks and switches them between read-only (a preview) and writable (a writer).
type DiskGuard interface {
	ImportedDisks(ctx context.Context, instance api.Instance) ([]string, error)
	Protect(ctx context.Context, disks []string) error
	SetWritable(disks []string) error
}

// kernelDiskGuard uses the kernel read-only flag of the imported disks.
type kernelDiskGuard struct{}

func (kernelDiskGuard) ImportedDisks(ctx context.Context, instance api.Instance) ([]string, error) {
	return worker.ImportedDisks(ctx, instance)
}

func (kernelDiskGuard) Protect(ctx context.Context, disks []string) error {
	return worker.ProtectImportedDisks(ctx, disks)
}

func (kernelDiskGuard) SetWritable(disks []string) error {
	return worker.SetImportedDisksWritable(disks)
}

// The bounds of the requests to the migration manager; tests shorten them.
var (
	// daemonDialTimeout bounds the TCP connect of a new connection, daemonTLSTimeout its TLS handshake.
	daemonDialTimeout = 10 * time.Second
	daemonTLSTimeout  = 10 * time.Second

	// daemonIdleTimeout stays below the idle timeout of 30 s of the migration manager. This reduces the chance that
	// the worker sends a request on a connection that the daemon closes at that moment; it does not remove it.
	daemonIdleTimeout = 15 * time.Second

	// requestTimeout bounds one control request (start-up check, command poll, instance, artifact list), body included.
	requestTimeout = 30 * time.Second

	// A shutdown stops retries but does not cancel a terminal POST in flight.
	terminalReportTimeout = 30 * time.Second
	terminalRetryDelay    = time.Second
	importReportBudget    = 5 * time.Minute

	// conversionAckBudget bounds the wait for the accepted RUNNING that the conversion needs before it writes a disk.
	conversionAckBudget = 5 * time.Minute

	// downloadStallTimeout ends an artifact download that receives no headers or no data for this long.
	downloadStallTimeout = 60 * time.Second
)

// errDownloadStalled is the cause of an artifact download that received nothing for downloadStallTimeout.
var errDownloadStalled = errors.New("The artifact download stalled")

type WorkerOption func(*Worker) error

func NewWorker(ctx context.Context, client *http.Client, logFile string, opts ...WorkerOption) (*Worker, error) {
	// Parse the provided URL for the migration manager endpoint.

	endpoint, err := getIncusConfig(ctx, client, "user.migration.endpoint")
	if err != nil {
		return nil, fmt.Errorf("Failed to find worker endpoint from Incus: %w", err)
	}

	token, err := getIncusConfig(ctx, client, "user.migration.token")
	if err != nil {
		return nil, fmt.Errorf("Failed to find connection token from Incus: %w", err)
	}

	fingerprint, err := getIncusConfig(ctx, client, "user.migration.fingerprint")
	if err != nil {
		return nil, fmt.Errorf("Failed to find trusted certificate fingerprint from Incus: %w", err)
	}

	workerUUID, err := getIncusConfig(ctx, client, "user.migration.uuid")
	if err != nil {
		return nil, fmt.Errorf("Failed to find instance UUID from Incus: %w", err)
	}

	parsedURL, err := url.Parse(endpoint)
	if err != nil {
		return nil, err
	}

	wrkr := &Worker{
		endpoint:            parsedURL,
		incusClient:         client,
		source:              nil,
		uuid:                workerUUID,
		token:               token,
		runID:               newID(),
		trustedFingerprint:  fingerprint,
		idleSleep:           10 * time.Second,
		lastArtifactUpdates: map[uuid.UUID]time.Time{},
		logFile:             logFile,
		vmwareSDKRoot:       worker.VMwareSDKRoot,
	}

	for _, opt := range opts {
		err := opt(wrkr)
		if err != nil {
			return nil, err
		}
	}

	// Do a quick connectivity check to the endpoint.
	_, err = wrkr.controlRequest(ctx, "/1.0", http.MethodGet, "")
	if err != nil {
		return nil, err
	}

	return wrkr, nil
}

func WithIdleSleep(sleep time.Duration) WorkerOption {
	return func(w *Worker) error {
		w.idleSleep = sleep
		return nil
	}
}

// WithVMwareSDKRoot sets the directory where the worker unpacks the VMware SDK.
func WithVMwareSDKRoot(dir string) WorkerOption {
	return func(w *Worker) error {
		w.vmwareSDKRoot = dir
		return nil
	}
}

func WithSource(src source.Source) WorkerOption {
	return func(w *Worker) error {
		w.source = src
		return nil
	}
}

// WithDiskGuard replaces the kernel guard of the imported disks.
func WithDiskGuard(guard DiskGuard) WorkerOption {
	return func(w *Worker) error {
		w.diskGuard = guard
		return nil
	}
}

func (w *Worker) guard() DiskGuard {
	if w.diskGuard == nil {
		return kernelDiskGuard{}
	}

	return w.diskGuard
}

func (w *Worker) Run(ctx context.Context) {
	slog.Info("Starting up", slog.String("version", version.Version))

	// Try to clean up artifacts when the worker first starts, or restarts.
	_ = w.cleanupArtifacts()
	defer func() { _ = w.cleanupArtifacts() }()

	skipped := false
	for {
		done, pollNow := func() (done bool, pollNow bool) {
			resp, err := w.controlRequest(ctx, "/internal/worker/"+w.uuid+"/:command", http.MethodPost, "")

			// A shutdown during the poll is no daemon failure, and it starts no command.
			if ctx.Err() != nil {
				return true, false
			}

			if err != nil {
				slog.Error("HTTP request failed", logger.Err(err))
				return false, false
			}

			cmd := api.WorkerCommand{}

			err = responseToStruct(resp, &cmd)
			if err != nil {
				slog.Error("Failed to unmarshal http response", logger.Err(err))
				return false, false
			}

			if cmd.Command == api.WORKERCOMMAND_IDLE {
				slog.Debug("Received IDLE command, sleeping")
				return false, false
			}

			passCtx := w.passContext(ctx, cmd.Command)
			pass := stagelog.Begin(passCtx, stagelog.Pass)

			// Every response carries the identifier of this execution.
			w.command = cmd.Command
			w.executionID = cmd.ExecutionID

			// The gate exists before the command logs in (#466).
			w.gate = w.newLoginGate(cmd)
			if w.gate != nil {
				defer w.gate.waitReports()
				passCtx = logingate.With(passCtx, w.gate)
			}
			// A conversion starts its heartbeat only after its RUNNING was accepted. Every import execution has its own
			// progress tracker, which the heartbeat reports.
			if cmd.Command != api.WORKERCOMMAND_POST_IMPORT {
				passCtx = passprogress.With(passCtx, passprogress.New(api.WorkerStagePrepare))
				w.startHeartbeat(passCtx)
			}

			defer w.stopHeartbeat()

			switch cmd.Command {
			case api.WORKERCOMMAND_IMPORT_DISKS, api.WORKERCOMMAND_FINALIZE_IMPORT:
				var reported bool
				reported, err = w.importDisks(passCtx, cmd)

				// The conversion command follows a final copy whose SUCCESS report arrived.
				pollNow = reported && cmd.Command == api.WORKERCOMMAND_FINALIZE_IMPORT

			case api.WORKERCOMMAND_POST_IMPORT:
				done, err = w.doPostImportTasks(passCtx, cmd)

			default:
				slog.Error("Received unknown command", slog.Any("command", cmd.Command))
				err = errors.New("unknown command")
			}

			pass.End(err)
			return done, pollNow
		}()
		if done || w.Interrupted() {
			return
		}

		// The source is off after the final copy: ask for the next command once without the idle wait, never twice in
		// a row.
		if pollNow && !skipped && ctx.Err() == nil {
			skipped = true
			continue
		}

		skipped = false
		t := time.NewTimer(w.idleSleep)

		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-t.C:
			t.Stop()
		}
	}
}

func (w *Worker) checkGeneration(ctx context.Context, cursor *api.Cursor) error {
	if cursor == nil {
		return nil
	}

	generation, err := getIncusConfig(ctx, w.incusClient, "user.migration.generation")
	if err != nil {
		return fmt.Errorf("Failed to read the migration generation: %w", err)
	}

	if generation == "" || generation != cursor.Generation {
		return errors.New("The worker VM does not match the migration generation")
	}

	return nil
}

// importDisks returns the error that it already reported to the migration manager, and whether the SUCCESS report
// of a completed import arrived.
func (w *Worker) importDisks(ctx context.Context, cmd api.WorkerCommand) (bool, error) {
	w.command = cmd.Command

	err := w.checkGeneration(ctx, cmd.Cursor)
	if err != nil {
		w.reportFailure(ctx, err)
		return false, err
	}

	// A final pass that must not copy a disk in full and has no valid cursor stops before the source is powered off.
	if cmd.ForbidFullCopy && cmd.Cursor != nil && !hasCompleteCursor(cmd.Cursor) {
		err := &target.FinalFullCopyError{Reason: target.ReasonNoCursor}
		w.reportFailure(ctx, err)
		return false, err
	}

	// The source VM is found by its instance UUID, never by its inventory path (cmd.Location).
	instUUID, err := uuid.Parse(w.uuid)
	if err != nil {
		err = fmt.Errorf("Invalid user.migration.uuid: %w", err)
		w.reportFailure(ctx, err)
		return false, err
	}

	err = w.ensureSourceConnected(ctx, cmd)
	if err != nil {
		w.reportFailure(ctx, err)
		return false, err
	}

	// Find the disk library before the source VM is powered off or its snapshot is removed.
	libSpan := stagelog.Begin(ctx, stagelog.SDKArtifact)
	library, err := w.resolveDiskLibrary(ctx, cmd)
	libSpan.End(err)
	if err != nil {
		w.reportFailure(ctx, err)
		return false, err
	}

	if cmd.Command == api.WORKERCOMMAND_FINALIZE_IMPORT {
		slog.Info("Shutting down source VM")

		span := stagelog.Begin(ctx, stagelog.PowerOff)
		err := w.source.PowerOffVM(ctx, instUUID)
		span.End(err)
		if err != nil {
			w.reportFailure(ctx, err)
			return false, err
		}

		slog.Info("Source VM shutdown complete")
	}

	slog.Info("Performing disk import")

	// The disk copies of this pass record their changed bytes for the SUCCESS report.
	ctx, changes := passbytes.With(ctx)
	err = w.importDisksHelper(ctx, cmd, instUUID, library)
	if err != nil {
		w.reportFailure(ctx, err)
		return false, err
	}

	slog.Info("Performing dry-run of post-import steps")
	span := stagelog.Begin(ctx, stagelog.DryRun)
	err = w.previewPostImport(ctx, cmd)
	span.End(err)
	if err != nil {
		w.reportFailure(ctx, err)
		return false, err
	}

	slog.Info("Disk import completed successfully")
	if cmd.Cursor != nil && cmd.Cursor.Deliveries > 1 {
		changes.Unknown()
	}

	return w.reportSuccess(ctx, "Disk import completed successfully", changes.Value()), nil
}

// hasCompleteCursor reports whether the cursor block holds at least one COMPLETE disk.
func hasCompleteCursor(cursor *api.Cursor) bool {
	for _, disk := range cursor.Disks {
		if disk.State == api.CursorComplete {
			return true
		}
	}

	return false
}

func (w *Worker) importDisksHelper(ctx context.Context, cmd api.WorkerCommand, instUUID uuid.UUID, library nbdkit.DiskLibrary) error {
	// Delete any existing migration snapshot that might be left over.
	passprogress.Enter(ctx, api.WorkerStageVCenterTask)
	span := stagelog.Begin(ctx, stagelog.SnapshotPreclean)
	err := w.source.DeleteVMSnapshot(ctx, instUUID, internal.IncusSnapshotName)
	span.End(err)
	if err != nil {
		return err
	}

	passprogress.Enter(ctx, api.WorkerStagePrepare)

	resp, err := w.controlRequest(ctx, "/1.0/instances/"+w.uuid, http.MethodGet, "instance="+w.uuid)
	if err != nil {
		return err
	}

	var instance api.Instance
	err = responseToStruct(resp, &instance)
	if err != nil {
		return err
	}

	// A preview leaves the imported disks read-only; the copy writes them, so make them writable first.
	disks, err := w.guard().ImportedDisks(ctx, instance)
	if err != nil {
		return err
	}

	err = w.guard().SetWritable(disks)
	if err != nil {
		return err
	}

	if cmd.Cursor != nil {
		// A started publish ends at shutdown or with its budget, not when another disk cancels the attempt.
		pass := ctx
		ctx = target.WithCursors(ctx, cmd.Cursor.Disks, func(_ context.Context, disk string, changeID string) error {
			return w.sendCursor(pass, cmd.Cursor, api.CursorPublish, disk, changeID)
		})
	}

	if cmd.ForbidFullCopy {
		ctx = target.WithFullCopyForbidden(ctx)
	}

	// A final import retries with a short policy, because its source is powered off.
	if cmd.Command == api.WORKERCOMMAND_FINALIZE_IMPORT {
		ctx = target.WithFinalImport(ctx)
	}

	// Do the actual import.
	span = stagelog.Begin(ctx, stagelog.Import)
	mailbox := w.newProgressMailbox(ctx)

	passprogress.Enter(ctx, api.WorkerStageCopy)
	tracker := passprogress.From(ctx)
	importDisks := func(publish func(string, bool)) error {
		return w.source.ImportDisks(ctx, instUUID, library, instance.Disks, importStatus(tracker, publish))
	}

	err = importDisks(func(status string, isImportant bool) {
		slog.Info(status) //nolint:sloglint
		mailbox.publish(status, isImportant)
	})

	// No progress update may follow the terminal status of this command.
	mailbox.closeAndWait()
	span.End(err)

	return err
}

func (w *Worker) postImportTasks(ctx context.Context, cmd api.WorkerCommand, mode worker.PostImportMode) error {
	if cmd.Cursor == nil || mode != worker.PostImportClonesOnly {
		return w.runPostImportTasks(ctx, cmd, mode)
	}

	err := w.sendCursor(ctx, cmd.Cursor, api.CursorPreviewBegin, "", "")
	if err != nil {
		return err
	}

	err = w.runPostImportTasks(ctx, cmd, mode)
	if errors.Is(err, worker.ErrOriginalsUnprotected) {
		return err
	}

	// An unconfirmed END can leave the mark open, and an open mark makes the next pass copy every disk in full.
	endErr := w.sendCursor(ctx, cmd.Cursor, api.CursorPreviewEnd, "", "")
	if endErr != nil {
		slog.Warn("The end of the preview mark is not confirmed; an open mark makes the next pass copy every disk in full", logger.Err(endErr))
	}

	return err
}

func (w *Worker) runPostImportTasks(ctx context.Context, cmd api.WorkerCommand, mode worker.PostImportMode) (err error) {
	err = w.ensureSourceConnected(ctx, cmd)
	if err != nil {
		return err
	}

	getSpan := stagelog.Begin(ctx, stagelog.InstanceGet)
	resp, err := w.controlRequest(ctx, "/1.0/instances/"+w.uuid, http.MethodGet, "instance="+w.uuid)
	if err != nil {
		getSpan.End(err)
		return err
	}

	var instance api.Instance
	err = responseToStruct(resp, &instance)
	getSpan.End(err)
	if err != nil {
		return err
	}

	// Refuse an unsupported request before the disks are touched.
	if cmd.IncusAgent != nil && cmd.IncusAgent.Features != nil {
		switch cmd.OSType {
		case api.OSTYPE_WINDOWS, api.OSTYPE_LINUX:
		case api.OSTYPE_FORTIGATE:
			return fmt.Errorf("Cannot configure Incus agent on Fortigate")
		default:
			return fmt.Errorf("Cannot configure Incus agent for OS type %q", cmd.OSType)
		}
	}

	if mode != worker.PostImportClonesOnly && mode != worker.PostImportWritesOriginals {
		return fmt.Errorf("Invalid post-import mode %d", mode)
	}

	disks, err := w.guard().ImportedDisks(ctx, instance)
	if err != nil {
		return err
	}

	if cmd.Cursor == nil && mode == worker.PostImportWritesOriginals {
		// The conversion writes the imported disks: no change ID stays valid, also when the conversion runs again.
		err = target.InvalidateChangeIDs(disks)
		if err != nil {
			return fmt.Errorf("Failed to invalidate the change IDs before the conversion: %w", err)
		}
	} else if cmd.Cursor == nil {
		// A preview that left an imported disk reachable for writing may have changed it.
		defer func() {
			if errors.Is(err, worker.ErrOriginalsUnprotected) {
				err = errors.Join(err, target.InvalidateChangeIDs(disks))
			}
		}()
	}

	// A preview may only write clones: protect the imported disks before any step reads them. The final conversion
	// writes them, also after a stopped preview that left them read-only.
	if mode == worker.PostImportClonesOnly {
		err = w.guard().Protect(ctx, disks)
	} else {
		err = w.guard().SetWritable(disks)
	}

	if err != nil {
		return err
	}

	scope := worker.PostImportScope{Mode: mode, Disks: disks}
	dryRun := mode == worker.PostImportClonesOnly

	switch cmd.OSType {
	case api.OSTYPE_WINDOWS:
		artifactSpan := stagelog.Begin(ctx, stagelog.Artifact)
		file, _, err := w.getArtifact(ctx, api.ARTIFACTTYPE_DRIVER, cmd, "")
		artifactSpan.End(err)
		if err != nil {
			return err
		}

		span := stagelog.Begin(ctx, stagelog.OSPrepare, slog.Bool("dry_run", dryRun))
		err = worker.WindowsInjectDrivers(ctx, cmd.DistributionVersion, cmd.Architecture, file, cmd.IncusAgent, scope)
		span.End(err)
		if err != nil {
			return err
		}

	case api.OSTYPE_FORTIGATE:
		ver, err := worker.DetermineFortigateVersion(ctx, scope)
		if err != nil {
			return err
		}

		artifactSpan := stagelog.Begin(ctx, stagelog.Artifact)
		file, _, err := w.getArtifact(ctx, api.ARTIFACTTYPE_OSIMAGE, cmd, ver)
		artifactSpan.End(err)
		if err != nil {
			return err
		}

		span := stagelog.Begin(ctx, stagelog.OSPrepare, slog.Bool("dry_run", dryRun))
		err = worker.ReplaceFortigateBoot(ctx, file, scope)
		span.End(err)
		if err != nil {
			return err
		}

	case api.OSTYPE_LINUX:
		span := stagelog.Begin(ctx, stagelog.OSPrepare, slog.Bool("dry_run", dryRun))
		err := worker.LinuxDoPostMigrationConfig(ctx, instance, cmd.Distribution, cmd.DistributionVersion, cmd.IncusAgent, scope)
		span.End(err)
		if err != nil {
			return err
		}
	}

	return nil
}

// doPostImportTasks performs some finalizing tasks. It returns true once the conversion has been attempted,
// also when it failed, so migration-manager-worker shuts down: retrying a failed conversion can damage a
// partially converted guest. If the source connection fails before the conversion, false is returned.
// The returned error is the error of the failed step, also when its report did not reach the migration manager.
func (w *Worker) doPostImportTasks(ctx context.Context, cmd api.WorkerCommand) (bool, error) {
	w.command = cmd.Command

	err := w.checkGeneration(ctx, cmd.Cursor)
	if err != nil {
		_ = w.sendErrorResponse(ctx, err)
		return false, err
	}

	err = w.ensureSourceConnected(ctx, cmd)
	if err != nil {
		_ = w.sendErrorResponse(ctx, err)
		return false, err
	}

	slog.Info("Performing final migration tasks")
	// The conversion writes the original disks only after the migration manager accepted its RUNNING.
	err = w.authorizeConversion(ctx, "Performing final migration tasks")
	if err != nil {
		return false, err
	}

	ctx = passprogress.With(ctx, passprogress.New(api.WorkerStageConvert))
	w.startHeartbeat(ctx)

	span := stagelog.Begin(ctx, stagelog.Conversion)
	err = w.postImportTasks(ctx, cmd, worker.PostImportWritesOriginals)
	span.End(err)
	if err != nil {
		_ = w.sendErrorResponse(ctx, err)
		return true, err
	}

	// When the worker is done, the VM will be forced off, so call sync() to ensure all data is saved to disk.
	flush := w.syncFilesystems
	if flush == nil {
		flush = unix.Sync
	}

	passprogress.Enter(ctx, api.WorkerStageSync)
	span = stagelog.Begin(ctx, stagelog.FSSync)
	flush()
	span.End(nil)

	slog.Info("Final migration tasks completed successfully")
	_ = w.sendStatusResponse(ctx, api.WORKERRESPONSE_SUCCESS, "Final migration tasks completed successfully")

	// When we've finished the import, shutdown the worker.
	return true, nil
}

func commandSource(cmd api.WorkerCommand) (api.Source, sourceSnapshot, error) {
	var src api.Source
	err := json.Unmarshal(cmd.Source, &src)
	if err != nil {
		return api.Source{}, sourceSnapshot{}, err
	}

	if cmd.SourceType != src.SourceType {
		return api.Source{}, sourceSnapshot{}, fmt.Errorf("Source type mismatch; expecting %s but got %s", cmd.SourceType, src.SourceType)
	}

	if src.SourceType != api.SOURCETYPE_VMWARE {
		return api.Source{}, sourceSnapshot{}, fmt.Errorf("Provided source type %q is not usable with `migration-manager-worker`", src.SourceType)
	}

	var props api.VMwareProperties
	err = json.Unmarshal(src.Properties, &props)
	if err != nil {
		return api.Source{}, sourceSnapshot{}, err
	}

	props.ConnectivityStatus = ""
	raw, err := json.Marshal(props)
	if err != nil {
		return api.Source{}, sourceSnapshot{}, err
	}

	return src, sourceSnapshot{kind: src.SourceType, digest: sha256.Sum256(raw), valid: true}, nil
}

func (w *Worker) ensureSourceConnected(ctx context.Context, cmd api.WorkerCommand) (err error) {
	// Only this function connects a source in the worker and records its snapshot; a source set in another way
	// (WithSource in tests) serves every command.
	if w.source != nil && !w.connected.valid {
		return nil
	}

	src, snapshot, err := commandSource(cmd)
	if err == nil && w.source != nil && w.connected.valid && w.connected == snapshot {
		return nil
	}

	span := stagelog.Begin(ctx, stagelog.ConnectSource)
	defer func() { span.End(err) }()

	old := w.source
	w.source = nil
	w.connected = sourceSnapshot{}
	if old != nil {
		logoutCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		logoutErr := old.Disconnect(logoutCtx)
		cancel()
		if logoutErr != nil {
			slog.Warn("Failed to disconnect the previous VMware source")
		}
	}

	if err != nil {
		return err
	}

	var next source.Source
	if w.newSource != nil {
		next, err = w.newSource(src)
	} else {
		next, err = source.NewVMSource(src)
	}

	if err != nil {
		return err
	}

	// A gated command asks for the permission of the login first (#466).
	var refused func()
	if w.gate != nil {
		refused, err = w.gate.Before(ctx)
		if err != nil {
			return err
		}
	}

	err = next.Connect(ctx)
	if err != nil {
		if refused != nil && source.LoginRefused(err) {
			refused()
			return w.gate.Err()
		}

		return err
	}

	w.source = next
	w.connected = snapshot
	return nil
}

// sendStatusResponse returns the delivery result; a terminal status is recorded as a report stage.
func (w *Worker) sendStatusResponse(ctx context.Context, statusVal api.WorkerResponseType, statusMessage string) error {
	return w.sendResponse(ctx, api.WorkerResponse{Command: w.command, Status: statusVal, StatusMessage: statusMessage})
}

// sendResponse sends one status response and returns the delivery result; a terminal status is recorded as a report
// stage.
func (w *Worker) sendResponse(ctx context.Context, resp api.WorkerResponse) (err error) {
	terminal := resp.Status != api.WORKERRESPONSE_RUNNING && resp.Status != api.WORKERRESPONSE_CURSOR
	var hadHeartbeat bool
	if terminal {
		span := stagelog.Begin(ctx, stagelog.Report)
		defer func() { span.End(err) }()

		// Join the progress heartbeat before flushing the logs.
		hadHeartbeat = w.heartbeatStop != nil
		w.stopHeartbeat()
	}

	resp.ExecutionID = w.executionID
	resp.StatusMessage = boundedStatusMessage(resp.StatusMessage)

	if resp.Status == api.WORKERRESPONSE_SUCCESS {
		w.flushLogs()
	}

	content, err := json.Marshal(resp)
	if err != nil {
		slog.Error("Failed to marshal status response for migration manager", logger.Err(err))
		return err
	}

	if resp.Status == api.WORKERRESPONSE_CURSOR {
		if resp.Cursor == nil {
			return errors.New("Missing cursor report")
		}

		return w.postCursor(ctx, content, *resp.Cursor)
	}

	if terminal {
		err = w.postTerminalUpdate(ctx, content, hadHeartbeat)
	} else {
		err = w.postRunning(ctx, content)
	}

	if err != nil {
		slog.Error("Failed to send status back to migration manager", logger.Err(err))
		return err
	}

	return nil
}

// sendErrorResponse reports a failure and returns the delivery result.
func (w *Worker) sendErrorResponse(ctx context.Context, cause error) (err error) {
	span := stagelog.Begin(ctx, stagelog.Report)
	defer func() { span.End(err) }()

	// A refused or a withheld login is reported with its fixed text and its refused grants (#466).
	var refusedGrants []string
	if w.gate != nil {
		refusedGrants = w.gate.refusedGrants()
		gateErr := w.gate.Err()
		if gateErr != nil {
			cause = gateErr
		}
	}

	slog.Error("worker error", logger.Err(cause))
	w.flushLogs()
	b, readErr := readFailedLogTail(w.logFile)
	if readErr != nil && !os.IsNotExist(readErr) {
		slog.Error("Failed to read worker log tail", slog.String("file", w.logFile), logger.Err(readErr))
	}

	// A failure before conversion authorization has no heartbeat to resume.
	hadHeartbeat := w.heartbeatStop != nil
	w.stopHeartbeat()

	resp := api.WorkerResponse{
		Command:            w.command,
		ExecutionID:        w.executionID,
		Status:             api.WORKERRESPONSE_FAILED,
		StatusMessage:      boundedStatusMessage(cause.Error()),
		Metadata:           b,
		RefusedLoginGrants: refusedGrants,
	}

	content, err := json.Marshal(resp)
	if err != nil {
		slog.Error("Failed to send error back to migration manager", logger.Err(err))
		return err
	}

	err = w.postTerminalUpdate(ctx, content, hadHeartbeat)
	if err != nil {
		slog.Error("Failed to send error back to migration manager", logger.Err(err))
		return err
	}

	return nil
}

func (w *Worker) postRunning(ctx context.Context, content []byte) error {
	requestCtx, cancel := context.WithTimeout(ctx, statusSendTimeout)
	defer cancel()

	_, err := w.doHTTPRequestV1Context(requestCtx, "/internal/worker/"+w.uuid+"/:update", http.MethodPost, "", content)

	return err
}

func (w *Worker) postTerminalUpdate(ctx context.Context, content []byte, hadHeartbeat bool) error {
	// Even during shutdown, give the first attempt its full timeout. Only imports
	// have a delivery deadline, after which the worker resumes polling.
	delivery := context.WithoutCancel(ctx)
	var deadline time.Time
	if w.command == api.WORKERCOMMAND_POST_IMPORT {
		deadline = time.Now().Add(postImportContactBudget)
	} else {
		deadline = time.Now().Add(importReportBudget)
		var cancel context.CancelFunc
		delivery, cancel = context.WithDeadline(delivery, deadline)
		defer cancel()
	}

	// Shutdown ends contact even while a detached attempt is still in flight.
	if hadHeartbeat && ctx.Err() == nil {
		contact, cancel := context.WithDeadline(ctx, deadline)
		defer cancel()

		w.startHeartbeat(passprogress.With(contact, nil))
	}

	defer w.stopHeartbeat()
	return w.retryUpdate(ctx, delivery, content, stagelog.ReportRequest, w.stopHeartbeat)
}

// authorizeConversion sends the RUNNING of the conversion until the migration manager accepts it. A refusal, the end of
// conversionAckBudget or a shutdown means: no conversion.
func (w *Worker) authorizeConversion(ctx context.Context, status string) error {
	content, err := json.Marshal(api.WorkerResponse{
		Command:       w.command,
		ExecutionID:   w.executionID,
		Status:        api.WORKERRESPONSE_RUNNING,
		StatusMessage: boundedStatusMessage(status),
	})
	if err != nil {
		return err
	}

	delivery, cancel := context.WithTimeout(ctx, conversionAckBudget)
	defer cancel()

	err = w.retryUpdate(ctx, delivery, content, stagelog.ConversionAck, nil)
	if err != nil {
		return fmt.Errorf("The migration manager did not accept the start of the conversion: %w", err)
	}

	return ctx.Err()
}

// retryUpdate sends an update until it is accepted or refused; it retries a failed attempt until ctx or delivery ends.
// Only terminal reports supply stopContact.
func (w *Worker) retryUpdate(ctx context.Context, delivery context.Context, content []byte, stage stagelog.Stage, stopContact func()) error {
	delay := terminalRetryDelay
	for {
		span := stagelog.Begin(ctx, stage)
		attempt, cancel := context.WithTimeout(delivery, terminalReportTimeout)
		retry, err := w.tryTerminalUpdate(attempt, content, stopContact)
		cancel()
		span.End(err)
		if !retry {
			return err
		}

		select {
		case <-ctx.Done():
			return err
		case <-delivery.Done():
			return delivery.Err()
		case <-time.After(delay):
		}

		// The timer and shutdown or expiry can become ready together.
		if ctx.Err() != nil || delivery.Err() != nil {
			return err
		}

		delay = min(2*delay, 30*time.Second)
	}
}

func (w *Worker) previewPostImport(ctx context.Context, cmd api.WorkerCommand) error {
	passprogress.Enter(ctx, api.WorkerStagePreview)
	return w.postImportTasks(ctx, cmd, worker.PostImportClonesOnly)
}

// importStatus counts callbacks before logging or handing them to the lossy mailbox.
func importStatus(tracker *passprogress.Tracker, publish func(string, bool)) func(string, bool) {
	return func(status string, important bool) {
		if !important {
			tracker.Tick()
		}

		publish(status, important)
	}
}

// sendCursor sends a cursor report. An accepted report is a progress milestone of the execution, once per report.
func (w *Worker) sendCursor(ctx context.Context, cursor *api.Cursor, op api.CursorOperation, disk string, changeID string) error {
	report := &api.CursorReport{Operation: op, Seq: cursor.Seq, Generation: cursor.Generation, SourceDisk: disk, ChangeID: changeID}
	err := w.sendResponse(ctx, api.WorkerResponse{Command: w.command, Status: api.WORKERRESPONSE_CURSOR, Cursor: report})
	if err == nil {
		passprogress.From(ctx).Milestone(fmt.Sprintf("%s %d %q %q %q", op, cursor.Seq, cursor.Generation, disk, changeID))
	}

	return err
}

// Retry a lost acknowledgement or a daemon error with the same payload within the report budget, never a refusal.
func (w *Worker) postCursor(ctx context.Context, content []byte, report api.CursorReport) error {
	// Like a terminal report, the first attempt runs even during shutdown, and a shutdown stops the retries.
	delivery, cancel := context.WithTimeout(context.WithoutCancel(ctx), importReportBudget)
	defer cancel()

	delay := terminalRetryDelay
	for {
		attempt, cancelAttempt := context.WithTimeout(delivery, statusSendTimeout)
		retry, err := w.tryCursor(attempt, content, report)
		cancelAttempt()
		if !retry {
			return w.redact(err)
		}

		select {
		case <-ctx.Done():
			return w.redact(err)
		case <-delivery.Done():
			return w.redact(err)
		case <-time.After(delay):
		}

		// The timer and shutdown or expiry can become ready together.
		if ctx.Err() != nil || delivery.Err() != nil {
			return w.redact(err)
		}

		delay = min(2*delay, 30*time.Second)
	}
}

func (w *Worker) tryCursor(ctx context.Context, content []byte, report api.CursorReport) (bool, error) {
	req, err := w.newUpdateRequest(ctx, content)
	if err != nil {
		return false, err
	}

	resp, err := w.send(req)
	if err != nil {
		return !errors.Is(err, errProtocolSwitch), err
	}

	defer closeBody(resp)
	if resp.StatusCode/100 == 5 {
		return true, fmt.Errorf("Cursor report failed with HTTP %d", resp.StatusCode)
	}

	if resp.StatusCode != http.StatusOK {
		return false, fmt.Errorf("Cursor report refused with HTTP %d", resp.StatusCode)
	}

	var response incusAPI.Response
	err = json.NewDecoder(resp.Body).Decode(&response)
	if err != nil {
		return true, err
	}

	if response.Code != 0 {
		return false, fmt.Errorf("Cursor report refused with code %d", response.Code)
	}

	var ack api.CursorAck
	err = responseToStruct(&response, &ack)
	if err != nil {
		return true, err
	}

	if ack != api.CursorAck(report) {
		return false, errors.New("Cursor acknowledgement does not match the report")
	}

	return false, nil
}

func (w *Worker) newUpdateRequest(ctx context.Context, content []byte) (*http.Request, error) {
	req, err := w.newRequest(ctx, "/internal/worker/"+w.uuid+"/:update", http.MethodPost, "", bytes.NewReader(content))
	if err != nil {
		return nil, err
	}

	req.Header.Set("Content-Type", "application/json")
	return req, nil
}

// tryTerminalUpdate returns whether the request can be retried. The HTTP
// status decides delivery even if the response body is missing or malformed.
func (w *Worker) tryTerminalUpdate(ctx context.Context, content []byte, stopContact func()) (_ bool, err error) {
	defer func() { err = w.redact(err) }()

	req, err := w.newUpdateRequest(ctx, content)
	if err != nil {
		return false, err
	}

	resp, err := w.send(req)
	if err != nil {
		return !errors.Is(err, errProtocolSwitch), err
	}

	defer closeBody(resp)

	// Only 5xx responses need another attempt. The body can stall after the headers.
	if stopContact != nil && resp.StatusCode/100 != 5 {
		stopContact()
	}

	switch resp.StatusCode / 100 {
	case 2:
		return false, nil
	case 4:
		return false, fmt.Errorf("Terminal report refused with HTTP %d", resp.StatusCode)
	case 5:
		return true, fmt.Errorf("Terminal report failed with HTTP %d", resp.StatusCode)
	default:
		return false, fmt.Errorf("Unexpected HTTP status %d for terminal report", resp.StatusCode)
	}
}

// passContext returns the stage context of one received command.
func (w *Worker) passContext(ctx context.Context, command api.WorkerCommandType) context.Context {
	names := map[api.WorkerCommandType]string{
		api.WORKERCOMMAND_IMPORT_DISKS:    "import_disks",
		api.WORKERCOMMAND_FINALIZE_IMPORT: "finalize_import",
		api.WORKERCOMMAND_POST_IMPORT:     "post_import",
	}

	name, ok := names[command]
	if !ok {
		name = "unknown"
	}

	attrs := []slog.Attr{slog.String("migration_id", w.uuid), slog.String("command", name)}
	if w.runID != "" {
		attrs = append(attrs, slog.String("run_id", w.runID))
	}

	passID := newID()
	if passID != "" {
		attrs = append(attrs, slog.String("pass_id", passID))
	}

	return stagelog.With(ctx, attrs...)
}

// newID returns a random ID, or an empty string if no random data is available.
func newID() string {
	id, err := uuid.NewRandom()
	if err != nil {
		return ""
	}

	return id.String()
}

// newRequest returns a request to the migration manager; ctx bounds it.
func (w *Worker) newRequest(ctx context.Context, endpoint string, method string, query string, reader io.Reader) (*http.Request, error) {
	requestURL := *w.endpoint
	requestURL.Path = endpoint
	requestURL.RawQuery = query

	req, err := http.NewRequestWithContext(ctx, method, requestURL.String(), reader)
	if err != nil {
		return nil, err
	}

	req.Header.Set(workertoken.Header, w.token)
	return req, nil
}

// daemonClient returns the one HTTP client of the worker for the migration manager, which reuses its connections.
// Every new connection checks the certificate fingerprint. The TLS configuration has no session cache: Go does not
// call VerifyPeerCertificate on a resumed session.
func (w *Worker) daemonClient() *http.Client {
	w.clientOnce.Do(func() {
		trustedFingerprint := strings.ToLower(strings.ReplaceAll(w.trustedFingerprint, ":", ""))
		dialer := &net.Dialer{Timeout: daemonDialTimeout}
		transport := &http.Transport{
			DialContext:         dialer.DialContext,
			TLSHandshakeTimeout: daemonTLSTimeout,
			IdleConnTimeout:     daemonIdleTimeout,
			MaxIdleConnsPerHost: 4,
			TLSClientConfig: &tls.Config{
				InsecureSkipVerify: true,
				VerifyPeerCertificate: func(rawCerts [][]byte, verifiedChains [][]*x509.Certificate) error {
					if len(rawCerts) == 0 {
						return &tls.CertificateVerificationError{Err: fmt.Errorf("No TLS certificates found")}
					}

					if trustedFingerprint == "" {
						return &tls.CertificateVerificationError{Err: fmt.Errorf("No trusted fingerprint found")}
					}

					fingerprint, err := incusTLS.CertFingerprintStr(api.CertEncodeToPEM(rawCerts[0]))
					if err != nil {
						return &tls.CertificateVerificationError{Err: err}
					}

					if fingerprint != trustedFingerprint {
						return &tls.CertificateVerificationError{Err: fmt.Errorf("Fingerprints do not match. Expected (%s), Got (%s)", trustedFingerprint, fingerprint)}
					}

					return nil
				},
			},
		}

		// The migration manager never redirects: a redirect answer stays a non-2xx answer.
		w.client = &http.Client{
			Transport: transport,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
	})

	return w.client
}

var errProtocolSwitch = errors.New("Received an unexpected protocol switch (HTTP 101)")

// send sends one request to the migration manager. A transport error names only the method and the path:
// request queries may contain sensitive data.
func (w *Worker) send(req *http.Request) (*http.Response, error) {
	resp, err := w.daemonClient().Do(req)
	if err != nil {
		var urlErr *url.Error
		if errors.As(err, &urlErr) {
			return nil, fmt.Errorf("%s %s: %w", req.Method, req.URL.Path, urlErr.Err)
		}

		return nil, err
	}

	// A protocol switch hands the raw connection to the reader, out of reach of the request bound.
	if resp.StatusCode == http.StatusSwitchingProtocols {
		_ = resp.Body.Close()
		return nil, fmt.Errorf("%s %s: %w", req.Method, req.URL.Path, errProtocolSwitch)
	}

	return resp, nil
}

// redactedError holds an error text without the worker token; errors.Is and errors.As still see the cause.
type redactedError struct {
	text string
	err  error
}

func (e *redactedError) Error() string {
	return e.text
}

// Format prints only the redacted text for every verb, so no verb prints the cause, whose text can hold the token.
func (e *redactedError) Format(s fmt.State, _ rune) {
	_, _ = io.WriteString(s, e.text)
}

func (e *redactedError) Unwrap() error {
	return e.err
}

// redact hides the worker token in an error of a request to the migration manager.
func (w *Worker) redact(err error) error {
	if err == nil || w.token == "" {
		return err
	}

	return &redactedError{text: strings.ReplaceAll(err.Error(), w.token, "<redacted>"), err: err}
}

// closeBody reads a response body to EOF and closes it, so that the connection can be reused. The request context
// bounds the read.
func closeBody(resp *http.Response) {
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
}

// download writes one artifact file to writer. It has no total deadline: it fails when ctx ends, or when it receives no
// headers or no data for downloadStallTimeout. An error answer never reaches writer.
func (w *Worker) download(ctx context.Context, endpoint string, query string, writer io.Writer) (err error) {
	defer func() { err = w.redact(err) }()

	ctx, stop := context.WithCancelCause(ctx)
	defer stop(nil)

	watchdog := time.AfterFunc(downloadStallTimeout, func() { stop(errDownloadStalled) })
	defer watchdog.Stop()

	req, err := w.newRequest(ctx, endpoint, http.MethodGet, query, nil)
	if err != nil {
		return err
	}

	resp, err := w.send(req)
	if err != nil {
		return downloadError(ctx, err)
	}

	// A complete download reads the body to its end; a failed one closes the connection and does not read the rest of
	// a large file.
	defer func() { _ = resp.Body.Close() }()
	watchdog.Reset(downloadStallTimeout)

	// An error answer is small; it is read to its end within the watchdog.
	if resp.StatusCode != http.StatusOK {
		body := &stallReader{reader: resp.Body, watchdog: watchdog}
		response := incusAPI.Response{}
		decodeErr := json.NewDecoder(body).Decode(&response)
		_, drainErr := io.Copy(io.Discard, body)
		err = fmt.Errorf("Received an error from the endpoint (%d): %s", resp.StatusCode, response.Error)
		readErr := errors.Join(decodeErr, drainErr)
		if readErr != nil {
			err = fmt.Errorf("%w: %w", err, readErr)
		}

		return downloadError(ctx, err)
	}

	_, err = io.Copy(writer, &stallReader{reader: resp.Body, watchdog: watchdog})
	if err != nil {
		return downloadError(ctx, err)
	}

	return nil
}

// downloadError names the stall when the watchdog ended the download.
func downloadError(ctx context.Context, err error) error {
	if errors.Is(context.Cause(ctx), errDownloadStalled) {
		return fmt.Errorf("%w for %s: %w", errDownloadStalled, downloadStallTimeout, err)
	}

	return err
}

// stallReader re-arms the download watchdog on every read that returns data.
type stallReader struct {
	reader   io.Reader
	watchdog *time.Timer
}

func (r *stallReader) Read(p []byte) (int, error) {
	n, err := r.reader.Read(p)
	if n > 0 {
		r.watchdog.Reset(downloadStallTimeout)
	}

	return n, err
}

// controlRequest sends one control request with no body to the migration manager, bounded by ctx and requestTimeout.
func (w *Worker) controlRequest(ctx context.Context, endpoint string, method string, query string) (*incusAPI.Response, error) {
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()

	return w.doHTTPRequestV1Context(ctx, endpoint, method, query, nil)
}

// doHTTPRequestV1Context sends one request to the migration manager; ctx bounds it, body included.
func (w *Worker) doHTTPRequestV1Context(ctx context.Context, endpoint string, method string, query string, content []byte) (_ *incusAPI.Response, err error) {
	defer func() { err = w.redact(err) }()

	req, err := w.newRequest(ctx, endpoint, method, query, bytes.NewBuffer(content))
	if err != nil {
		return nil, err
	}

	req.Header.Set("Content-Type", "application/json")
	resp, err := w.send(req)
	if err != nil {
		return nil, err
	}

	defer closeBody(resp)

	decoder := json.NewDecoder(resp.Body)
	response := incusAPI.Response{}

	err = decoder.Decode(&response)
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		if err != nil {
			return nil, fmt.Errorf("Received HTTP status %d from the endpoint: %w", resp.StatusCode, err)
		}

		return nil, fmt.Errorf("Received HTTP status %d from the endpoint: %s", resp.StatusCode, response.Error)
	}

	if err != nil {
		return nil, err
	}

	if response.Code != 0 {
		return &response, fmt.Errorf("Received an error from the endpoint: %s", response.Error)
	}

	return &response, nil
}

func responseToStruct(response *incusAPI.Response, targetStruct any) error {
	return json.Unmarshal(response.Metadata, &targetStruct)
}

func getIncusConfig(ctx context.Context, client *http.Client, key string) (string, error) {
	ctx, ctxCancel := context.WithTimeout(ctx, time.Second*5)
	defer ctxCancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("http://unix.socket/1.0/config/%s", key), nil)
	if err != nil {
		return "", err
	}

	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}

	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("Incus config key %q returned HTTP %d", key, resp.StatusCode)
	}

	out, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", err
	}

	return string(out), nil
}

func (w *Worker) getArtifact(ctx context.Context, artifactType api.ArtifactType, cmd api.WorkerCommand, osVersion string) (string, bool, error) {
	artifactPath, _, newArtifact, err := w.fetchArtifact(ctx, artifactType, cmd, osVersion)
	return artifactPath, newArtifact, err
}

// fetchArtifact returns the local path of the matching artifact file, the artifact, and whether it was downloaded now.
func (w *Worker) fetchArtifact(ctx context.Context, artifactType api.ArtifactType, cmd api.WorkerCommand, osVersion string) (string, *api.Artifact, bool, error) {
	reverter := revert.New()
	defer reverter.Fail()

	query := "instance=" + w.uuid
	resp, err := w.controlRequest(ctx, "/1.0/artifacts", http.MethodGet, query)
	if err != nil {
		return "", nil, false, err
	}

	var artifacts []api.Artifact
	err = responseToStruct(resp, &artifacts)
	if err != nil {
		return "", nil, false, err
	}

	var artifact *api.Artifact
	var dir string
	switch artifactType {
	case api.ARTIFACTTYPE_DRIVER:
		artifact, err = w.matchDriverArtifact(artifacts, cmd)
	case api.ARTIFACTTYPE_OSIMAGE:
		artifact, err = w.matchImageArtifact(artifacts, cmd, osVersion)
	case api.ARTIFACTTYPE_SDK:
		artifact, err = w.matchSourceArtifact(artifacts, cmd)
	default:
		return "", nil, false, fmt.Errorf("Unknown artifact type %q", artifactType)
	}

	if err != nil {
		return "", nil, false, err
	}

	requiredFile, err := artifact.DefaultArtifactFile()
	if err != nil {
		return "", nil, false, err
	}

	// A cached file is only valid while the artifact still lists it.
	if !slices.Contains(artifact.Files, requiredFile) {
		return "", nil, false, fmt.Errorf("Required file %q not found", requiredFile)
	}

	dir = filepath.Join("/tmp", artifact.UUID.String())
	artifactPath := filepath.Join(dir, requiredFile)

	_, err = os.Stat(artifactPath)
	if err != nil && !os.IsNotExist(err) {
		return "", nil, false, fmt.Errorf("Failed to stat artifact file %q: %w", artifactPath, err)
	}

	newArtifact := err != nil || !artifact.LastUpdated.Equal(w.lastArtifactUpdates[artifact.UUID])
	if newArtifact {
		err = os.RemoveAll(dir)
		if err != nil {
			return "", nil, false, err
		}

		err = os.MkdirAll(dir, 0o755)
		if err != nil {
			return "", nil, false, err
		}

		reverter.Add(func() { _ = os.RemoveAll(dir) })

		f, err := os.Create(artifactPath)
		if err != nil {
			return "", nil, false, err
		}

		defer func() { _ = f.Close() }()
		err = w.download(ctx, "/1.0/artifacts/"+artifact.UUID.String()+"/files/"+requiredFile, query, f)
		if err != nil {
			return "", nil, false, err
		}
	}

	w.lastArtifactUpdates[artifact.UUID] = artifact.LastUpdated
	reverter.Success()

	return artifactPath, artifact, newArtifact, nil
}

// resolveDiskLibrary returns the disk library selected for this queue entry; it never switches to the other one.
func (w *Worker) resolveDiskLibrary(ctx context.Context, cmd api.WorkerCommand) (nbdkit.DiskLibrary, error) {
	switch cmd.DiskLibrary {
	case api.DISKLIBRARY_OPENVDDK:
		return openVDDKLibrary(nbdkit.OpenVDDKPath, nbdkit.OpenVDDKLibrarySHA256)
	case api.DISKLIBRARY_VMWARE:
		return w.vmwareLibrary(ctx, cmd)
	default:
		return nbdkit.DiskLibrary{}, fmt.Errorf("Unknown disk library %q", cmd.DiskLibrary)
	}
}

// openVDDKLibrary checks the OpenVDDK library that is built into the worker image.
func openVDDKLibrary(root string, expectedSHA256 string) (nbdkit.DiskLibrary, error) {
	candidates, err := nbdkit.LibraryCandidates(root)
	if err != nil {
		return nbdkit.DiskLibrary{}, fmt.Errorf("Built-in OpenVDDK %s is missing from %q: %w", nbdkit.OpenVDDKVersion, root, err)
	}

	// nbdkit loads lib64/libvixDiskLib.so.8 first; it must be the kit's library.
	expected := filepath.Join(root, "lib", "libvixDiskLib.so.8.0.3")
	library, err := filepath.EvalSymlinks(filepath.Join(root, "lib64", "libvixDiskLib.so.8"))
	if err == nil && (library != expected || len(candidates) == 0 || library != candidates[0]) {
		err = fmt.Errorf("%q is not the kit's library", library)
	}

	if err != nil {
		return nbdkit.DiskLibrary{}, fmt.Errorf("Built-in OpenVDDK %s is missing from %q: %w", nbdkit.OpenVDDKVersion, root, err)
	}

	sum, err := nbdkit.FileSHA256(library)
	if err != nil {
		return nbdkit.DiskLibrary{}, fmt.Errorf("Built-in OpenVDDK %s is missing from %q: %w", nbdkit.OpenVDDKVersion, root, err)
	}

	if sum != expectedSHA256 {
		return nbdkit.DiskLibrary{}, fmt.Errorf("Built-in OpenVDDK library SHA-256 mismatch, expected %s, got %s", expectedSHA256, sum)
	}

	return nbdkit.DiskLibrary{Provider: api.DISKLIBRARY_OPENVDDK, Root: root, ExpectedSHA256: expectedSHA256}, nil
}

// vmwareLibrary unpacks the VMware SDK artifact again on each pass and finds its single installation.
func (w *Worker) vmwareLibrary(ctx context.Context, cmd api.WorkerCommand) (nbdkit.DiskLibrary, error) {
	sdkFile, artifact, _, err := w.fetchArtifact(ctx, api.ARTIFACTTYPE_SDK, cmd, "")
	if err != nil {
		return nbdkit.DiskLibrary{}, err
	}

	err = os.RemoveAll(w.vmwareSDKRoot)
	if err != nil {
		return nbdkit.DiskLibrary{}, err
	}

	err = util.UnpackTarball(w.vmwareSDKRoot, sdkFile)
	if err != nil {
		return nbdkit.DiskLibrary{}, fmt.Errorf("Failed to unpack VMware SDK: %w", err)
	}

	root, err := nbdkit.FindLibraryRoot(w.vmwareSDKRoot)
	if err != nil {
		return nbdkit.DiskLibrary{}, err
	}

	return nbdkit.DiskLibrary{Provider: api.DISKLIBRARY_VMWARE, Root: root, ArtifactUUID: artifact.UUID, ArtifactLastUpdated: artifact.LastUpdated}, nil
}

func (w *Worker) matchSourceArtifact(artifacts []api.Artifact, cmd api.WorkerCommand) (*api.Artifact, error) {
	var artifact *api.Artifact
	for _, a := range artifacts {
		if a.Type == api.ARTIFACTTYPE_SDK && a.SourceType == cmd.SourceType {
			artifact = &a
			break
		}
	}

	if artifact == nil {
		return nil, fmt.Errorf("Failed to find matching artifact for source type %q", cmd.SourceType)
	}

	return artifact, nil
}

func (w *Worker) matchDriverArtifact(artifacts []api.Artifact, cmd api.WorkerCommand) (*api.Artifact, error) {
	var matchingArtifact *api.Artifact
	for _, a := range artifacts {
		match := a.Type == api.ARTIFACTTYPE_DRIVER && a.OS == cmd.OSType && util.MatchArchitecture(a.Architectures, cmd.Architecture) == nil
		if match && (len(a.Versions) == 0 || slices.Contains(a.Versions, cmd.DistributionVersion)) {
			if matchingArtifact == nil {
				matchingArtifact = &a
				// Keep looking for a more precise match if no version is specified.
				if len(matchingArtifact.Versions) > 0 {
					break
				} else {
					continue
				}
			}

			// If the another artifact matches more precisely to the version, use that instead.
			if len(matchingArtifact.Versions) == 0 && slices.Contains(a.Versions, cmd.DistributionVersion) {
				matchingArtifact = &a
				break
			}
		}
	}

	if matchingArtifact == nil {
		return nil, fmt.Errorf("Failed to find a matching artifact for %q architecture %q", cmd.OSType, cmd.Architecture)
	}

	slog.Info("Using driver artifact", slog.String("uuid", matchingArtifact.UUID.String()), slog.String("ver", cmd.DistributionVersion), slog.Int("len", len(artifacts)))
	return matchingArtifact, nil
}

func (w *Worker) matchImageArtifact(artifacts []api.Artifact, cmd api.WorkerCommand, osVersion string) (*api.Artifact, error) {
	var artifact *api.Artifact
	for _, a := range artifacts {
		match := a.Type == api.ARTIFACTTYPE_OSIMAGE && a.OS == cmd.OSType && util.MatchArchitecture(a.Architectures, cmd.Architecture) == nil
		expected := semver.Canonical("v" + osVersion)
		if expected == "" {
			return nil, fmt.Errorf("Invalid OS version %q", osVersion)
		}

		var versionsMatch bool
		for _, v := range a.Versions {
			if semver.Compare(semver.MajorMinor("v"+v), semver.MajorMinor(expected)) == 0 {
				versionsMatch = true
				break
			}
		}

		match = match && versionsMatch
		if match {
			artifact = &a
			break
		}
	}

	if artifact == nil {
		return nil, fmt.Errorf("Failed to find a matching artifact for %q architecture %q version %q", cmd.OSType, cmd.Architecture, osVersion)
	}

	return artifact, nil
}

func (w *Worker) cleanupArtifacts() error {
	err := os.RemoveAll(w.vmwareSDKRoot)
	if err != nil {
		return err
	}

	for artifactUUID := range w.lastArtifactUpdates {
		err := os.RemoveAll(filepath.Join("/tmp", artifactUUID.String()))
		if err != nil {
			return err
		}

		delete(w.lastArtifactUpdates, artifactUUID)
	}

	return nil
}
