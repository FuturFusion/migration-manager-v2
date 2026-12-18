package api

import (
	"context"
	"crypto/x509"
	"database/sql"
	"encoding/pem"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/lxc/incus/v7/shared/revert"
	incusTLS "github.com/lxc/incus/v7/shared/tls"
	incusUtil "github.com/lxc/incus/v7/shared/util"
	"golang.org/x/sync/errgroup"

	"github.com/FuturFusion/migration-manager/cmd/migration-managerd/internal/config"
	"github.com/FuturFusion/migration-manager/cmd/migration-managerd/internal/listener"
	"github.com/FuturFusion/migration-manager/internal/acme"
	"github.com/FuturFusion/migration-manager/internal/db"
	"github.com/FuturFusion/migration-manager/internal/logger"
	"github.com/FuturFusion/migration-manager/internal/logsanitize"
	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/migration/repo/sqlite"
	"github.com/FuturFusion/migration-manager/internal/migration/repo/sqlite/entities"
	"github.com/FuturFusion/migration-manager/internal/properties"
	"github.com/FuturFusion/migration-manager/internal/queue"
	"github.com/FuturFusion/migration-manager/internal/server/auth"
	"github.com/FuturFusion/migration-manager/internal/server/auth/oidc"
	"github.com/FuturFusion/migration-manager/internal/server/request"
	"github.com/FuturFusion/migration-manager/internal/server/response"
	"github.com/FuturFusion/migration-manager/internal/server/sys"
	"github.com/FuturFusion/migration-manager/internal/transaction"
	"github.com/FuturFusion/migration-manager/internal/util"
	"github.com/FuturFusion/migration-manager/internal/version"
	"github.com/FuturFusion/migration-manager/shared/api"
)

type Daemon struct {
	// workerWatchdog is the in-memory state of the worker watchdog; use watchdogState.
	workerWatchdog     *workerWatchdog
	workerWatchdogOnce sync.Once

	parking *workerParking

	// finalizeWake holds the instances whose worker finished; use wakeState.
	finalizeWake     *finalizeWake
	finalizeWakeOnce sync.Once

	db          *db.Node
	dbtx        transaction.DBTX
	os          *sys.OS
	logHandler  *logger.Handler
	migrationCh chan struct{}

	queueHandler *queue.Handler
	batch        migration.BatchService
	resets       migration.BatchResets
	instance     migration.InstanceService
	network      migration.NetworkService
	source       migration.SourceService
	target       migration.TargetService
	queue        migration.QueueService
	warning      migration.WarningService
	artifact     migration.ArtifactService
	window       migration.WindowService

	// owners is the owner registry that the services share. A path that already holds a transaction looks it up
	// without waiting.
	owners *migration.EntryOwners

	errgroup *errgroup.Group

	// certLock serialises every writer of the configuration and of the server certificate: the ACME renewal, a
	// configuration change and a certificate upload. Take certLock before configLock, never the other way.
	certLock sync.Mutex

	// acmeChallenge is the ACME configuration of the challenge of a configuration change in progress, for the
	// HTTP-01 callback. It is guarded by configLock.
	acmeChallenge *api.SystemSecurityACME

	// updateCertificate obtains a certificate with ACME. Tests replace it.
	updateCertificate func(ctx context.Context, filesystem *sys.OS, cfg api.SystemSecurityACME, force bool) (*api.SystemCertificatePost, error)

	// lastCertificateRenewalCheck is the last completed renewal check since the daemon started, nil before the first.
	// A published record is never changed. It is guarded by certificateRenewalCheckMu, which nests in no other lock.
	certificateRenewalCheckMu   sync.Mutex
	lastCertificateRenewalCheck *api.SystemCertificateRenewalCheck

	configLock   sync.Mutex
	config       api.SystemConfig
	authorizer   auth.Authorizer
	oidcVerifier *oidc.Verifier
	serverCert   *incusTLS.CertInfo
	listener     net.Listener
	server       *http.Server

	batchLock util.IDLock[string]
	syncCache *util.Cache[string, struct{}]

	// inventorySeq orders VMware collections. syncLock protects inventoryApplied by source ID.
	inventorySeq     atomic.Uint64
	inventoryApplied map[int64]uint64

	privileges  privilegeCache
	powerLogins powerLoginBudget

	// Only creations found at startup are eligible for recovery.
	strandedCreations   map[uuid.UUID]struct{}
	strandedCreationsMu sync.Mutex

	// Time of the last failed creation attempt per instance, for the creation order. It is lost at a restart.
	creationFailures   map[uuid.UUID]time.Time
	creationFailuresMu sync.Mutex

	// State of the source host task, keyed by source name. Only that task uses it.
	sourceHostReaders map[string]*sourceHostReader

	ShutdownCtx    context.Context    // Canceled when shutdown starts.
	ShutdownCancel context.CancelFunc // Cancels the shutdownCtx to indicate shutdown starting.
	ShutdownDoneCh chan error         // Receives the result of the d.Stop() function and tells the daemon to end.
}

func NewDaemon(logHandler *logger.Handler) *Daemon {
	shutdownCtx, shutdownCancel := context.WithCancel(context.Background())

	d := &Daemon{
		db:             &db.Node{},
		migrationCh:    make(chan struct{}),
		os:             sys.DefaultOS(),
		logHandler:     logHandler,
		batchLock:      util.NewIDLock[string](),
		syncCache:      util.NewCache[string, struct{}](),
		ShutdownCtx:    shutdownCtx,
		ShutdownCancel: shutdownCancel,
		ShutdownDoneCh: make(chan error),
	}

	d.updateCertificate = acme.UpdateCertificate

	return d
}

// allowPermission is a wrapper to check access against a given object. Currently server is the only supported object.
func allowPermission(objectType auth.ObjectType, entitlement auth.Entitlement) func(d *Daemon, r *http.Request) response.Response { // nolint:unparam
	return func(d *Daemon, r *http.Request) response.Response {
		if objectType != auth.ObjectTypeServer {
			return response.InternalError(fmt.Errorf("Unsupported object: %s", objectType))
		}

		// Validate whether the user has the needed permission
		authorizer := d.Authorizer()
		err := authorizer.CheckPermission(r.Context(), r, auth.ObjectServer(), entitlement)
		if err != nil {
			return response.SmartError(err)
		}

		return response.EmptySyncResponse
	}
}

// cleanupCacheDir removes extraneous files from the Migration Manager cache directory.
func (d *Daemon) cleanupCacheDir(ctx context.Context) error {
	if d.queue != nil {
		var qs migration.QueueEntries
		err := transaction.Do(ctx, func(ctx context.Context) error {
			var err error
			qs, err = d.queue.GetAll(ctx)
			return err
		})
		if err != nil {
			return err
		}

		if slices.ContainsFunc(qs, func(q migration.QueueEntry) bool { return q.StatusBeforePlacement() }) {
			slog.Info("Skipping cache cleanup, migration in progress")
			return nil
		}
	}

	files, err := filepath.Glob(filepath.Join(d.os.CacheDir, sys.WorkerImageBuildPrefix+"*"))
	if err != nil {
		return err
	}

	for _, f := range files {
		err := os.RemoveAll(f)
		if err != nil {
			return err
		}
	}

	dir, err := os.ReadDir(d.os.CacheDir)
	if err != nil {
		return err
	}

	var workerImages []string
	if !util.IsIncusOS() {
		workerImages, err = filepath.Glob(filepath.Join(d.os.CacheDir, util.RawWorkerImage("*")))
		if err != nil {
			return err
		}
	}

	for _, e := range dir {
		fullPath := filepath.Join(d.os.CacheDir, e.Name())
		if e.IsDir() && fullPath == d.os.ACMEDir {
			// Always keep the ACME dir.
			continue
		}

		if !util.IsIncusOS() && slices.Contains(workerImages, fullPath) {
			// Always keep worker images.
			continue
		}

		info, err := e.Info()
		if err != nil {
			return err
		}

		if time.Since(info.ModTime()) >= 7*24*time.Hour {
			slog.Info("Deleting expired cache file", slog.String("filename", fullPath))
			err := os.RemoveAll(fullPath)
			if err != nil {
				return err
			}
		}
	}

	return nil
}

func (d *Daemon) Start() error {
	restoredSchemaChanged, err := d.restoreBackup(d.ShutdownCtx)
	if err != nil {
		slog.Error("Failed to restore from backup", slog.Any("error", err))
	}

	cfg, err := config.InitConfig(d.os.ConfigFile)
	if err != nil {
		return err
	}

	d.setLogLevel(true, cfg.Settings.LogLevel)

	err = d.cleanupCacheDir(d.ShutdownCtx)
	if err != nil {
		return err
	}

	d.config = *cfg

	slog.Info("Starting up", slog.String("version", version.Version))

	// Open the local sqlite database.
	var schemaChanged bool
	d.db, schemaChanged, err = db.OpenDatabase(d.os.DatabaseDir, true)
	schemaChanged = schemaChanged || restoredSchemaChanged
	if err != nil {
		slog.Error("Failed to open sqlite database", logger.Err(err))
		return err
	}

	dbWithTransaction := transaction.Enable(d.db.DB)

	entities.PreparedStmts, err = entities.PrepareStmts(dbWithTransaction, false)
	if err != nil {
		return fmt.Errorf("Failed to prepare statements: %w", err)
	}

	err = properties.InitDefinitions()
	if err != nil {
		return err
	}

	d.dbtx = dbWithTransaction
	d.artifact = migration.NewArtifactService(sqlite.NewArtifact(d.DBTX()), d.os)
	d.warning = migration.NewWarningService(sqlite.NewWarning(d.DBTX()))
	d.network = migration.NewNetworkService(sqlite.NewNetwork(d.DBTX()))
	d.target = migration.NewTargetService(sqlite.NewTarget(d.DBTX()))
	d.source = migration.NewSourceService(sqlite.NewSource(d.DBTX()))
	// One owner registry for every service that can change or remove an instance or its queue entry.
	owners := migration.NewRecoveringEntryOwners(d.recoverOwnedSource)
	batches := sqlite.NewBatch(d.DBTX())
	entries := sqlite.NewQueue(d.DBTX())
	d.instance = migration.NewInstanceService(sqlite.NewInstance(d.DBTX()), migration.WithInstanceEntryOwners(owners, batches))
	d.batch = migration.NewBatchService(batches, d.instance, migration.WithBatchEntryOwners(owners, entries))
	d.window = migration.NewWindowService(sqlite.NewMigrationWindow(d.DBTX()))
	d.owners = owners
	queueSvc := migration.NewQueueService(entries, sqlite.NewQueueCursors(d.DBTX()), d.batch, d.instance, d.source, d.target, d.window, d.queueOptions()...)
	d.queue = queueSvc
	d.queue.SetRankedDispatch(!d.config.Settings.DisableRankedDispatch)
	d.resets = queueSvc.BatchResets(batches)

	d.queueHandler = queue.NewMigrationHandler(d.batch, d.instance, d.network, d.source, d.target, d.queue, d.window)

	err = d.syncActiveBatches(d.ShutdownCtx)
	if err != nil {
		return fmt.Errorf("Failed to sync active batches: %w", err)
	}

	// Setup web server
	d.server = restServer(d)

	d.serverCert, err = incusTLS.KeyPairAndCA(d.os.VarDir, "server", incusTLS.CertServer, true)
	if err != nil {
		return err
	}

	group, errgroupCtx := errgroup.WithContext(context.Background())
	d.errgroup = group

	err = d.ReloadConfig(true, d.config)
	if err != nil {
		return err
	}

	group.Go(func() error {
		_, err := net.Dial("unix", d.os.GetUnixSocket())
		if err == nil {
			return fmt.Errorf("Active unix socket found at %q", d.os.GetUnixSocket())
		}

		if incusUtil.PathExists(d.os.GetUnixSocket()) {
			err := os.RemoveAll(d.os.GetUnixSocket())
			if err != nil {
				return fmt.Errorf("Failed to delete stale unix socket at %q: %w", d.os.GetUnixSocket(), err)
			}
		}

		unixListener, err := net.Listen("unix", d.os.GetUnixSocket())
		if err != nil {
			return err
		}

		slog.Info("Start unix socket listener", slog.Any("addr", unixListener.Addr()))

		err = d.server.Serve(unixListener)
		if errors.Is(err, http.ErrServerClosed) {
			// Ignore error from graceful shutdown.
			return nil
		}

		return err
	})

	if schemaChanged {
		slog.Info("Schema version changed, initiating sync of all sources before allowing migrations")
		err := d.trySyncAllSources(d.ShutdownCtx)
		if err != nil {
			return fmt.Errorf("Failed to perform full sync after schema update: %w", err)
		}
	}

	close(d.migrationCh)

	// Start background workers
	d.runPeriodicTask(d.ShutdownCtx, ACMEUpdateTask, d.renewACMECertificate, 24*time.Hour)

	d.runPeriodicTask(d.ShutdownCtx, SyncTask, d.trySyncAllSources, time.Minute*10)

	d.runPeriodicTask(d.ShutdownCtx, ImportTask, func(ctx context.Context) error {
		// Cleanup of instances is set to false for testing. In practice we should set it to true, so that we can retry creating VMs in case it fails.
		return d.beginImports(ctx, !util.InTestingMode())
	}, 10*time.Second)

	go runPostImportTask(d.ShutdownCtx, 10*time.Second, time.After, d.wakeState(), d.finalizeInstances)
	d.runPeriodicTask(d.ShutdownCtx, WorkerWatchdogTask, d.checkSilentWorkers, workerWatchdogInterval)
	d.parking = newWorkerParking(d)
	go d.parking.run(d.ShutdownCtx)
	d.runPeriodicTask(d.ShutdownCtx, WorkerParkingTask, d.parking.refresh, workerWatchdogInterval)
	d.runPeriodicTask(d.ShutdownCtx, SourceHostTask, d.readSourceHosts, sourceHostInterval)
	d.runPeriodicTask(d.ShutdownCtx, CacheCleanupTask, d.cleanupCacheDir, 24*time.Hour)

	select {
	case <-errgroupCtx.Done():
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer shutdownCancel()
		return d.Stop(shutdownCtx)
	case <-time.After(500 * time.Millisecond):
		// Grace period we wait for potential immediate errors from serving the http server.
		// TODO: More clean way would be to check if the listeners are reachable (http, unix socket).
	}

	slog.Info("Daemon started")

	return nil
}

func (d *Daemon) WaitForSchemaUpdate(ctx context.Context) error {
	_, ok := ctx.Deadline()
	if !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Minute*10)
		defer cancel()
	}

	select {
	case <-ctx.Done():
		return fmt.Errorf("Failed to wait for schema update sync: %w", ctx.Err())
	case <-d.migrationCh:
		return nil
	}
}

func (d *Daemon) Authorizer() auth.Authorizer {
	d.configLock.Lock()
	defer d.configLock.Unlock()

	return d.authorizer
}

func (d *Daemon) OIDCVerifier() *oidc.Verifier {
	d.configLock.Lock()
	defer d.configLock.Unlock()

	return d.oidcVerifier
}

func (d *Daemon) ServerCert() *incusTLS.CertInfo {
	d.configLock.Lock()
	defer d.configLock.Unlock()

	cert := *d.serverCert
	return &cert
}

func (d *Daemon) TrustedFingerprints() []string {
	d.configLock.Lock()
	defer d.configLock.Unlock()

	trustedFingerprints, err := d.config.Security.TrustedTLSClientFingerprints()
	if err != nil {
		slog.Error("Failed to derive trusted TLS client certificate fingerprints", logger.Err(err))
		return nil
	}

	metricsFingerprints, err := d.config.Security.TrustedTLSMetricsClientFingerprints()
	if err != nil {
		slog.Error("Failed to derive trusted TLS metrics client certificate fingerprints", logger.Err(err))
		return nil
	}

	return append(trustedFingerprints, metricsFingerprints...)
}

func (d *Daemon) queueOptions() []migration.QueueServiceOption {
	return []migration.QueueServiceOption{
		migration.WithQueueEntryOwners(d.owners),
		migration.WithWorkerClock(func() time.Time { return watchdogNow() }),
		migration.WithWorkerContact(d.workerContact),
		migration.WithWorkerLoginRefused(d.loginRefused),
	}
}

// workerContact returns the recorder of worker contact for the queue service, or nil before the queue handler exists.
func (d *Daemon) workerContact() migration.WorkerContact {
	if d.queueHandler == nil {
		return nil
	}

	return d.queueHandler
}

func (d *Daemon) DBTX() transaction.DBTX {
	return d.dbtx
}

func (d *Daemon) updateHTTPListener(address string) <-chan error {
	ch := make(chan error, 1)
	if address == "" {
		var err error
		if d.listener != nil {
			slog.Info("Stopping existing https listener", slog.Any("addr", d.listener.Addr().String()))
			err = d.listener.Close()
			d.listener = nil
		}

		slog.Info("Exiting without listener")
		ch <- err
		return ch
	}

	d.errgroup.Go(func() error {
		if d.listener != nil {
			slog.Info("Stopping existing https listener", slog.Any("addr", d.listener.Addr().String()))
			err := d.listener.Close()
			if err != nil {
				ch <- err
				return err
			}
		}

		slog.Info("Start https listener", slog.Any("addr", address))
		tcpListener, err := net.Listen("tcp", address)
		if err != nil {
			ch <- err
			return err
		}

		d.listener = listener.NewFancyTLSListener(tcpListener, d.serverCert)

		// Unblock the channel here before we block for the server.
		ch <- nil

		if d.server != nil {
			err = d.server.Serve(d.listener)
			if errors.Is(err, http.ErrServerClosed) {
				slog.Info("Shutting down server", slog.Any("addr", address))
				// Ignore error from graceful shutdown.
				return nil
			}

			return err
		}

		return nil
	})

	return ch
}

// servedCertificateNotAfter returns the expiry of the served server certificate in UTC, or nil when it is unknown.
func (d *Daemon) servedCertificateNotAfter() *time.Time {
	cert := d.ServerCert()
	if cert == nil {
		return nil
	}

	chain := cert.KeyPair().Certificate
	if len(chain) == 0 {
		return nil
	}

	leaf, err := x509.ParseCertificate(chain[0])
	if err != nil {
		return nil
	}

	notAfter := leaf.NotAfter.UTC()
	return &notAfter
}

// servedCertificateExpiry returns the expiry of the current server certificate, or "unknown".
func (d *Daemon) servedCertificateExpiry() string {
	notAfter := d.servedCertificateNotAfter()
	if notAfter == nil {
		return "unknown"
	}

	return notAfter.Format(time.RFC3339)
}

// recordCertificateRenewalCheck publishes the result of a completed renewal check.
func (d *Daemon) recordCertificateRenewalCheck(result api.SystemCertificateRenewalResult) {
	check := &api.SystemCertificateRenewalCheck{CompletedAt: time.Now().UTC(), Result: result}

	d.certificateRenewalCheckMu.Lock()
	defer d.certificateRenewalCheckMu.Unlock()

	d.lastCertificateRenewalCheck = check
}

// lastCertificateRenewalCheckSnapshot returns a copy of the last completed renewal check, or nil.
func (d *Daemon) lastCertificateRenewalCheckSnapshot() *api.SystemCertificateRenewalCheck {
	d.certificateRenewalCheckMu.Lock()
	defer d.certificateRenewalCheckMu.Unlock()

	if d.lastCertificateRenewalCheck == nil {
		return nil
	}

	check := *d.lastCertificateRenewalCheck
	return &check
}

// renewalWarningClock returns the time that the expiry warning of a skipped renewal compares with. Tests replace it.
var renewalWarningClock = time.Now

// skipACMERenewal reports whether a migration prevents certificate renewal: a running or coming worker trusts only
// the current server certificate. Finished, failed, cleaned-up (canceled) and blocked entries have no worker; any
// other state, an unknown one included, blocks the renewal. The caller holds certLock and does not hold configLock.
func (d *Daemon) skipACMERenewal(ctx context.Context) (bool, error) {
	entries, err := d.queue.GetAll(ctx)
	if err != nil {
		return false, err
	}

	for _, entry := range entries {
		switch entry.MigrationStatus {
		case api.MIGRATIONSTATUS_FINISHED, api.MIGRATIONSTATUS_ERROR, api.MIGRATIONSTATUS_CANCELED, api.MIGRATIONSTATUS_BLOCKED:
			continue
		default:
			notAfter := d.servedCertificateNotAfter()
			now := renewalWarningClock()
			switch {
			case notAfter == nil:
				slog.WarnContext(ctx, "Skipping ACME certificate renewal check because migrations are active", slog.String("expires_at", "unknown"))
			case !notAfter.After(now):
				slog.WarnContext(ctx, "Skipping ACME certificate renewal check because migrations are active; served certificate has expired", slog.String("expires_at", notAfter.Format(time.RFC3339)))
			case !notAfter.After(now.Add(7 * 24 * time.Hour)):
				slog.WarnContext(ctx, "Skipping ACME certificate renewal check because migrations are active; served certificate expires within 7 days", slog.String("expires_at", notAfter.Format(time.RFC3339)))
			default:
				slog.WarnContext(ctx, "Skipping ACME certificate renewal check because migrations are active", slog.String("expires_at", notAfter.Format(time.RFC3339)))
			}

			return true, nil
		}
	}

	return false, nil
}

// renewACMECertificate renews the server certificate when ACME is configured, the certificate expires soon and no
// migration prevents the renewal. The queue checks and the challenge run without configLock, so that authentication
// does not wait for them.
func (d *Daemon) renewACMECertificate(ctx context.Context) error {
	d.certLock.Lock()
	defer d.certLock.Unlock()

	// Each return sets the result first. The record is published before certLock is released (and after configLock
	// is released on the install path), so an older check never overwrites a newer one.
	result := api.CertificateRenewalCertificateUpdateFailed
	defer func() { d.recordCertificateRenewalCheck(result) }()

	err := ctx.Err()
	if err != nil {
		return err
	}

	d.configLock.Lock()
	acmeCfg := d.config.Security.ACME
	d.configLock.Unlock()

	var skip bool

	configured := acme.IsConfigured(acmeCfg)
	if configured {
		skip, err = d.skipACMERenewal(ctx)
		if err != nil {
			result = api.CertificateRenewalQueueCheckFailed
			return err
		}

		if skip {
			result = api.CertificateRenewalBlockedActiveMigrations
			return nil
		}
	}

	newCert, err := d.updateCertificate(ctx, d.os, acmeCfg, false)
	if err != nil {
		return err
	}

	if newCert == nil {
		result = api.CertificateRenewalNotDue
		if !configured {
			result = api.CertificateRenewalNotConfigured
		}
	} else {
		// A migration can start during the challenge.
		skip, err = d.skipACMERenewal(ctx)
		if err != nil {
			result = api.CertificateRenewalQueueCheckFailed
			return err
		}

		if skip {
			result = api.CertificateRenewalBlockedActiveMigrations
			return nil
		}

		result = api.CertificateRenewalInstallFailed

		d.configLock.Lock()
		defer d.configLock.Unlock()

		// A shutdown does not start an install.
		err = ctx.Err()
		if err != nil {
			return err
		}

		slog.Info("Renewing server certificate")
		err = d.replaceServerCert(*newCert)
		if err != nil {
			return err
		}

		result = api.CertificateRenewalRenewed
	}

	slog.Info("Completed server certificate renewal check")

	return nil
}

// errActiveMigration refuses a change of the server configuration or of the server certificate while a migration runs.
var errActiveMigration = errors.New("Unable to update server config, active migration in progress")

// checkNoActiveMigration returns errActiveMigration when a queue entry is neither finished nor failed.
func (d *Daemon) checkNoActiveMigration(ctx context.Context) error {
	entries, err := d.queue.GetAll(ctx)
	if err != nil {
		return err
	}

	for _, e := range entries {
		if e.MigrationStatus != api.MIGRATIONSTATUS_FINISHED && e.MigrationStatus != api.MIGRATIONSTATUS_ERROR {
			return errActiveMigration
		}
	}

	return nil
}

// updateServerCert updates the server certificate via the API.
func (d *Daemon) updateServerCert(ctx context.Context, cfg api.SystemCertificatePost) error {
	d.certLock.Lock()
	defer d.certLock.Unlock()

	err := d.ShutdownCtx.Err()
	if err != nil {
		return err
	}

	// A migration can start while the upload waits for certLock.
	err = d.checkNoActiveMigration(ctx)
	if err != nil {
		return err
	}

	d.configLock.Lock()
	defer d.configLock.Unlock()

	err = d.ShutdownCtx.Err()
	if err != nil {
		return err
	}

	return d.replaceServerCert(cfg)
}

// serverCertChange records the server certificate files before a replacement and the changes that were attempted, so
// that a failed replacement can write the exact previous files back.
type serverCertChange struct {
	certPath string
	keyPath  string
	caPath   string

	oldCert []byte
	oldKey  []byte
	oldCA   []byte
	hadCA   bool

	certWriteAttempted bool
	keyWriteAttempted  bool
	caRemoveAttempted  bool
}

// snapshotServerCertFiles reads the server certificate files byte for byte, without changing them. Only a missing CA
// file is allowed.
func snapshotServerCertFiles() (*serverCertChange, error) {
	change := &serverCertChange{
		certPath: util.VarPath("server.crt"),
		keyPath:  util.VarPath("server.key"),
		caPath:   util.VarPath("server.ca"),
	}

	var err error

	change.oldCert, err = os.ReadFile(change.certPath)
	if err != nil {
		return nil, fmt.Errorf("Failed to read existing server certificate %q: %w", change.certPath, err)
	}

	change.oldKey, err = os.ReadFile(change.keyPath)
	if err != nil {
		return nil, fmt.Errorf("Failed to read existing server key %q: %w", change.keyPath, err)
	}

	change.oldCA, err = os.ReadFile(change.caPath)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("Failed to read existing server CA %q: %w", change.caPath, err)
	}

	change.hadCA = err == nil

	return change, nil
}

// write installs the new certificate and key. Each change is recorded before it is attempted, because a failed write
// can already have truncated its file.
func (c *serverCertChange) write(certBytes []byte, keyBytes []byte) error {
	if c.hadCA {
		c.caRemoveAttempted = true
		err := os.Remove(c.caPath)
		if err != nil {
			return fmt.Errorf("Failed to remove certificate file %q: %w", c.caPath, err)
		}
	}

	c.certWriteAttempted = true
	err := os.WriteFile(c.certPath, certBytes, 0o664)
	if err != nil {
		return err
	}

	c.keyWriteAttempted = true

	return os.WriteFile(c.keyPath, keyBytes, 0o600)
}

// restore writes the exact previous content back to every file whose change was attempted.
func (c *serverCertChange) restore() error {
	var certErr, keyErr, caErr error

	if c.certWriteAttempted {
		certErr = os.WriteFile(c.certPath, c.oldCert, 0o664)
	}

	if c.keyWriteAttempted {
		keyErr = os.WriteFile(c.keyPath, c.oldKey, 0o600)
	}

	if c.hadCA && c.caRemoveAttempted {
		caErr = os.WriteFile(c.caPath, c.oldCA, 0o664)
	}

	return errors.Join(certErr, keyErr, caErr)
}

// replaceServerCert is a helper to replace the server certificate and update associated listeners (and revert on errors).
func (d *Daemon) replaceServerCert(cfg api.SystemCertificatePost) (_err error) {
	certBlock, _ := pem.Decode([]byte(cfg.Cert))
	if certBlock == nil {
		return fmt.Errorf("Certificate must be base64 encoded PEM certificate")
	}

	keyBlock, _ := pem.Decode([]byte(cfg.Key))
	if keyBlock == nil {
		return fmt.Errorf("Key must be base64 encoded PEM key")
	}

	change, err := snapshotServerCertFiles()
	if err != nil {
		return err
	}

	reverter := revert.New()
	defer reverter.Fail()

	// The certificate in memory and the listener change only after a successful load, so the revert restores the files
	// only.
	reverter.Add(func() {
		slog.Error("Reverting daemon certificate change due to error", slog.Any("error", _err))

		restoreErr := change.restore()
		if restoreErr != nil {
			slog.Error("Failed to revert daemon certificate changes", slog.Any("error", restoreErr))
		}
	})

	err = change.write([]byte(cfg.Cert), []byte(cfg.Key))
	if err != nil {
		return err
	}

	cert, err := incusTLS.KeyPairAndCA(d.os.VarDir, "server", incusTLS.CertServer, true)
	if err != nil {
		return err
	}

	d.serverCert = cert
	if d.listener != nil {
		l, ok := d.listener.(*listener.FancyTLSListener)
		if ok {
			l.Config(d.serverCert)
			d.listener = l
		}
	}

	reverter.Success()

	return nil
}

func (d *Daemon) Stop(ctx context.Context) error {
	d.ShutdownCancel()

	shutdownErr := d.server.Shutdown(ctx)

	errgroupWaitErr := d.errgroup.Wait()

	err := errors.Join(shutdownErr, errgroupWaitErr)

	slog.Info("Daemon stopped")

	return err
}

func (d *Daemon) setLogLevel(init bool, levelStr string) {
	level := d.logHandler.Level()

	// If the log level was set to DEBUG or INFO with a flag, then don't override it during initialization.
	if init && (level == slog.LevelDebug || level == slog.LevelInfo) {
		return
	}

	level = logger.ParseLevel(levelStr)
	if level != d.logHandler.Level() {
		d.logHandler.Set(level)
	}
}

// ReloadConfig applies a new configuration. It is used at start.
func (d *Daemon) ReloadConfig(init bool, newCfg api.SystemConfig) error {
	d.certLock.Lock()
	defer d.certLock.Unlock()

	return d.reloadConfig(d.ShutdownCtx, init, newCfg, false)
}

// updateConfig applies change to a copy of the committed configuration. It takes certLock before the copy, so that a
// change that waits for a running challenge does not apply an old copy. With requireIdle, it refuses the change while
// a migration runs.
func (d *Daemon) updateConfig(ctx context.Context, requireIdle bool, change func(cfg *api.SystemConfig)) error {
	d.certLock.Lock()
	defer d.certLock.Unlock()

	err := d.ShutdownCtx.Err()
	if err != nil {
		return err
	}

	// A migration can start while the change waits for certLock.
	if requireIdle {
		err = d.checkNoActiveMigration(ctx)
		if err != nil {
			return err
		}
	}

	d.configLock.Lock()
	newCfg := d.config
	d.configLock.Unlock()

	change(&newCfg)

	return d.reloadConfig(ctx, false, newCfg, requireIdle)
}

// acquireACMECertificate obtains a certificate for a new ACME configuration. Meanwhile the HTTP-01 callback serves the
// challenge of that configuration. The caller holds certLock, not configLock.
func (d *Daemon) acquireACMECertificate(acmeCfg api.SystemSecurityACME) (*api.SystemCertificatePost, error) {
	d.configLock.Lock()
	d.acmeChallenge = &acmeCfg
	d.configLock.Unlock()

	defer func() {
		d.configLock.Lock()
		d.acmeChallenge = nil
		d.configLock.Unlock()
	}()

	return d.updateCertificate(d.ShutdownCtx, d.os, acmeCfg, true)
}

// reloadConfig applies a new configuration. The caller holds certLock. A changed ACME configuration gets its
// certificate before anything is applied, without configLock, so that authentication does not wait for the challenge.
func (d *Daemon) reloadConfig(ctx context.Context, init bool, newCfg api.SystemConfig, requireIdle bool) (_err error) {
	d.configLock.Lock()
	fullCfg, err := config.SetDefaults(newCfg)
	var oldCfg *api.SystemConfig
	if err == nil {
		oldCfg, err = config.SetDefaults(d.config)
	}

	if err != nil {
		d.configLock.Unlock()
		return err
	}

	newCfg = *fullCfg
	changedNetwork := init || newCfg.Network != oldCfg.Network
	changedProxy := init || !slices.Equal(newCfg.Security.TrustedHTTPSProxies, oldCfg.Security.TrustedHTTPSProxies)
	changedOIDC := init || newCfg.Security.OIDC != oldCfg.Security.OIDC
	changedOpenFGA := init || newCfg.Security.OpenFGA != oldCfg.Security.OpenFGA || !slices.Equal(newCfg.Security.TrustedTLSClientCertFingerprints, oldCfg.Security.TrustedTLSClientCertFingerprints) || !slices.Equal(newCfg.Security.TrustedTLSClientCertificates, oldCfg.Security.TrustedTLSClientCertificates) || !slices.Equal(newCfg.Security.TrustedTLSMetricsClientCertFingerprints, oldCfg.Security.TrustedTLSMetricsClientCertFingerprints) || !slices.Equal(newCfg.Security.TrustedTLSMetricsClientCertificates, oldCfg.Security.TrustedTLSMetricsClientCertificates)
	logTargetsChanged := init || logger.WebhookConfigChanged(oldCfg.Settings.LogTargets, newCfg.Settings.LogTargets)
	acmeChanged := !init && acme.ACMEConfigChanged(oldCfg.Security.ACME, newCfg.Security.ACME)
	d.configLock.Unlock()

	// An invalid configuration gets no certificate: the apply below refuses it as before.
	var newCert *api.SystemCertificatePost
	if acmeChanged && config.Validate(newCfg, *oldCfg) == nil {
		newCert, err = d.acquireACMECertificate(newCfg.Security.ACME)
		if err != nil {
			return err
		}

		// A migration can start during the challenge.
		if newCert != nil && requireIdle {
			err = d.checkNoActiveMigration(ctx)
			if err != nil {
				return err
			}
		}
	}

	d.configLock.Lock()
	defer d.configLock.Unlock()

	// saved records that the config file holds the new configuration.
	saved := false

	updateHandlers := func(applyCfg api.SystemConfig, cert *api.SystemCertificatePost) error {
		// Since this block is repeated on revert, always update the daemon's in-memory config.
		defer func() { d.config = applyCfg }()

		err := config.Validate(applyCfg, *oldCfg)
		if err != nil {
			return err
		}

		d.setLogLevel(init, applyCfg.Settings.LogLevel)

		// The escape of the ranked dispatch applies at once, also on a revert.
		if d.queue != nil {
			d.queue.SetRankedDispatch(!applyCfg.Settings.DisableRankedDispatch)
		}

		if logTargetsChanged {
			err = d.logHandler.SetHandlers(applyCfg.Settings.LogTargets)
			if err != nil {
				return err
			}
		}

		if changedNetwork {
			errCh := d.updateHTTPListener(applyCfg.Network.Address)
			err := <-errCh
			if err != nil {
				return err
			}
		}

		if changedProxy && d.listener != nil {
			err := d.listener.(*listener.FancyTLSListener).TrustedProxy(applyCfg.Security.TrustedHTTPSProxies)
			if err != nil {
				return err
			}
		}

		if changedOIDC {
			oidcCfg := applyCfg.Security.OIDC
			d.oidcVerifier, err = oidc.NewVerifier(oidcCfg.Issuer, oidcCfg.ClientID, oidcCfg.Scope, oidcCfg.Audience, oidcCfg.Claim)
			if err != nil {
				return err
			}
		}

		if changedOpenFGA {
			err := d.setupOpenFGA(applyCfg.Security)
			if err != nil {
				return err
			}
		}

		err = config.SaveConfig(applyCfg)
		if err != nil {
			return err
		}

		saved = true

		// The certificate is installed last, so that a revert never has to restore it.
		if cert != nil {
			// A shutdown does not start an install.
			err = d.ShutdownCtx.Err()
			if err != nil {
				return err
			}

			slog.Info("Renewing server certificate")
			err = d.replaceServerCert(*cert)
			if err != nil {
				return err
			}
		}

		return nil
	}

	reverter := revert.New()
	defer reverter.Fail()
	reverter.Add(func() {
		if !init {
			slog.Error("Reverting daemon config change due to error", slog.Any("error", _err))

			// Restore the config file first: the replay of the old handlers can block, for example on OIDC discovery.
			if saved {
				err := config.SaveConfig(*oldCfg)
				if err != nil {
					slog.Error("Failed to restore the daemon config file", slog.Any("error", err))
				}
			}

			err := updateHandlers(*oldCfg, nil)
			if err != nil {
				slog.Error("Failed to revert daemon config changes", slog.Any("error", err))
			}
		}
	})

	err = updateHandlers(newCfg, newCert)
	if err != nil {
		return err
	}

	reverter.Success()

	return nil
}

// Setup OpenFGA.
func (d *Daemon) setupOpenFGA(cfg api.SystemSecurity) error {
	trustedFingerprints, err := cfg.TrustedTLSClientFingerprints()
	if err != nil {
		return err
	}

	metricsFingerprints, err := cfg.TrustedTLSMetricsClientFingerprints()
	if err != nil {
		return err
	}

	if d.authorizer != nil {
		err := d.authorizer.StopService(d.ShutdownCtx)
		if err != nil {
			slog.Error("Failed to stop authorizer service", logger.Err(err))
		}
	}

	if !config.OpenFGAConfigured(cfg) {
		if config.OIDCEnabled(cfg) {
			slog.Warn("OIDC is configured without OpenFGA: OIDC users are refused until OpenFGA is configured")
		}

		// Reset to default authorizer.
		d.authorizer, err = auth.LoadAuthorizer(d.ShutdownCtx, auth.DriverTLS, slog.Default(), trustedFingerprints, auth.WithMetricsCertificateFingerprints(metricsFingerprints))
		if err != nil {
			return err
		}

		return nil
	}

	cfgMap := map[string]any{
		"openfga.api.url":   cfg.OpenFGA.APIURL,
		"openfga.api.token": cfg.OpenFGA.APIToken,
		"openfga.store.id":  cfg.OpenFGA.StoreID,
	}

	rvt := revert.New()
	defer rvt.Fail()

	rvt.Add(func() {
		// Reset to default authorizer.
		d.authorizer, _ = auth.LoadAuthorizer(d.ShutdownCtx, auth.DriverTLS, slog.Default(), trustedFingerprints, auth.WithMetricsCertificateFingerprints(metricsFingerprints))
	})

	openfgaAuthorizer, err := auth.LoadAuthorizer(d.ShutdownCtx, auth.DriverOpenFGA, slog.Default(), trustedFingerprints, auth.WithMetricsCertificateFingerprints(metricsFingerprints), auth.WithConfig(cfgMap))
	if err != nil {
		return err
	}

	d.authorizer = openfgaAuthorizer

	rvt.Success()
	return nil
}

func (d *Daemon) createCmd(restAPI *http.ServeMux, apiVersion string, c APIEndpoint) {
	var uri string
	if c.Path == "" {
		uri = fmt.Sprintf("/%s", apiVersion)
	} else if apiVersion != "" {
		uri = fmt.Sprintf("/%s/%s", apiVersion, c.Path)
	} else {
		uri = fmt.Sprintf("/%s", c.Path)
	}

	restAPI.HandleFunc(uri, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		action, err := c.Action(r.Method)
		if err != nil {
			_ = response.NotFound(err).Render(w)
			return
		}

		// Set the default authenticator.
		authenticator := action.Authenticator
		if authenticator == nil {
			authenticator = DefaultAuthenticate
		}

		var verifier *oidc.Verifier
		authResp, err := authenticator(d, w, r)
		if err != nil {
			if !action.AllowUntrusted {
				var lookupErr *workerTokenLookupError
				if errors.As(err, &lookupErr) {
					slog.Warn("Worker token queue lookup failed",
						slog.String("instance", lookupErr.instance.String()),
						slog.String("method", r.Method),
						slog.String("route", uri),
						slog.String("err", lookupErr.logCause(r)))
					_ = response.Unavailable(nil).Render(w)
					return
				}

				slog.Warn("Rejecting request from unauthenticated client", slog.String("ip", r.RemoteAddr), slog.String("path", logsanitize.RequestURI(r.URL)), slog.String("method", r.Method))
				_ = response.Unauthorized(err).Render(w)
				return
			}

			slog.Debug("Allowing untrusted action", slog.String("method", r.Method), slog.String("url", logsanitize.URL(r.URL)), slog.String("ip", r.RemoteAddr))
		} else {
			// Add authentication/authorization context data.
			verifier = authResp.verifier
			ctx := context.WithValue(r.Context(), request.CtxUsername, authResp.username)
			ctx = context.WithValue(ctx, request.CtxProtocol, authResp.protocol)
			r = r.WithContext(ctx)
		}

		// Return Unavailable Error (503) if daemon is shutting down.
		// There are some exceptions:
		// - /1.0 endpoint
		// - GET queries
		allowedDuringShutdown := apiVersion == "internal" || c.Path == "" || r.Method == "GET"
		if d.ShutdownCtx.Err() == context.Canceled && !allowedDuringShutdown {
			_ = response.Unavailable(fmt.Errorf("Shutting down")).Render(w)
			return
		}

		slog.Debug("Handling API request", slog.String("method", r.Method), slog.String("url", logsanitize.RequestURI(r.URL)), slog.String("ip", r.RemoteAddr))
		handleRequest := func(action APIEndpointAction) response.Response {
			if action.Handler == nil {
				return response.NotImplemented(nil)
			}

			// All APIEndpointActions should have an access handler or should allow untrusted requests.
			if action.AccessHandler == nil && !action.AllowUntrusted {
				return response.InternalError(fmt.Errorf("Access handler not defined for %s %s", r.Method, logsanitize.RequestURI(r.URL)))
			}

			// Call the access handler if there is one.
			if action.AccessHandler != nil {
				resp := action.AccessHandler(d, r)
				if resp != response.EmptySyncResponse {
					return resp
				}
			}

			return action.Handler(d, r)
		}

		resp := handleRequest(*action)
		// If sending out Forbidden, make sure we have OIDC headers.
		if resp.Code() == http.StatusForbidden && verifier != nil {
			_ = verifier.WriteHeaders(w)
		}

		// Handle errors
		err = resp.Render(w)
		if err != nil {
			writeErr := response.SmartError(err).Render(w)
			if writeErr != nil {
				slog.Error("Failed writing error for HTTP response", slog.String("url", uri), logger.Err(err), slog.Any("write_err", writeErr))
			}
		}
	})
}

func (d *Daemon) getWorkerEndpoint() string {
	if d.config.Network.WorkerEndpoint != "" {
		return d.config.Network.WorkerEndpoint
	}

	return fmt.Sprintf("https://%s", d.config.Network.Address)
}

// cancelUnfinishedWork prepares a restored database: it drops every unfinished queue entry, and makes every batch that
// held one an ERROR batch, which can be started again for those instances. A FINISHED batch can hold failed or canceled
// entries (#367), so it is included.
func cancelUnfinishedWork(ctx context.Context, tx *sql.Tx) error {
	_, err := tx.ExecContext(ctx, `UPDATE batches SET status=?, status_message='Canceled by backup restore' WHERE status=? OR status=? OR (status=? AND id IN (SELECT batch_id FROM queue WHERE migration_status != ?))`,
		api.BATCHSTATUS_ERROR, api.BATCHSTATUS_RUNNING, api.BATCHSTATUS_STOPPED, api.BATCHSTATUS_FINISHED, api.MIGRATIONSTATUS_FINISHED)
	if err != nil {
		return fmt.Errorf("Failed to update 'batches' table: %w", err)
	}

	_, err = tx.ExecContext(ctx, `DELETE FROM queue WHERE migration_status != ?`, api.MIGRATIONSTATUS_FINISHED)
	if err != nil {
		return fmt.Errorf("Failed to update 'queue' table: %w", err)
	}

	return nil
}

// validateBackup validates backup files in the directory and cleans up active migrations and artifacts in the database file.
func validateBackup(ctx context.Context, dir string) (schemaChanged bool, retErr error) {
	_, err := os.Stat(dir)
	if err != nil {
		return false, err
	}

	// Validate certs.
	cert, err := os.ReadFile(filepath.Join(dir, "server.crt"))
	if err != nil {
		return false, err
	}

	key, err := os.ReadFile(filepath.Join(dir, "server.key"))
	if err != nil {
		return false, err
	}

	ca, err := os.ReadFile(filepath.Join(dir, "server.ca"))
	if err != nil && !os.IsNotExist(err) {
		return false, err
	}

	certBlock, _ := pem.Decode(cert)
	if certBlock == nil {
		return false, fmt.Errorf("Certificate must be base64 encoded PEM certificate")
	}

	keyBlock, _ := pem.Decode(key)
	if keyBlock == nil {
		return false, fmt.Errorf("Key must be base64 encoded PEM key")
	}

	if ca != nil {
		caBlock, _ := pem.Decode(ca)
		if caBlock == nil {
			return false, fmt.Errorf("CA must be base64 encoded PEM key")
		}
	}

	_, err = incusTLS.KeyPairAndCA(dir, "server", incusTLS.CertServer, true)
	if err != nil {
		return false, fmt.Errorf("Failed to load certificate data: %w", err)
	}

	// Require an existing schema before opening with updates can create one.
	dbDir := filepath.Join(dir, "database")
	probe, _, err := db.OpenDatabase(dbDir, false)
	if err != nil {
		return false, fmt.Errorf("Failed to start database: %w", err)
	}

	schemaVersion, err := probe.SchemaVersion(ctx)
	err = errors.Join(err, probe.Close())
	if err != nil {
		return false, fmt.Errorf("Failed to determine current schema version: %w", err)
	}

	maxSchema := db.MaxSupportedSchema()
	if int64(maxSchema) < schemaVersion {
		return false, fmt.Errorf("Backup cannot be applied. Schema version %d is higher than maximum supported version %d", schemaVersion, maxSchema)
	}

	// Run the startup identity check and schema updates on the staged copy.
	sqlDB, schemaChanged, err := db.OpenDatabase(dbDir, true)
	if err != nil {
		return false, fmt.Errorf("Failed to start database: %w", err)
	}

	defer func() {
		closeErr := sqlDB.Close()
		if closeErr != nil {
			schemaChanged = false
			retErr = errors.Join(retErr, fmt.Errorf("Failed to close database: %w", closeErr))
		}
	}()

	artifactDir, err := os.ReadDir(filepath.Join(dir, "artifacts"))
	if err != nil {
		return false, fmt.Errorf("Failed to determine artifacts directory: %w", err)
	}

	existingUUIDs := []any{}
	parameters := []string{}
	for _, e := range artifactDir {
		id, err := uuid.Parse(e.Name())
		if err != nil {
			return false, fmt.Errorf("Found invalid artifact entry %q: %w", e.Name(), err)
		}

		if !e.IsDir() || e.Name() != id.String() {
			return false, fmt.Errorf("Expected a canonical UUID directory for artifact %q", e.Name())
		}

		existingUUIDs = append(existingUUIDs, id.String())
		parameters = append(parameters, "?")
	}

	err = sqlDB.Transaction(ctx, func(ctx context.Context, tx *sql.Tx) error {
		err := cancelUnfinishedWork(ctx, tx)
		if err != nil {
			return err
		}

		// Remove unincluded artifact records.
		if len(existingUUIDs) == 0 {
			_, err := tx.ExecContext(ctx, `DELETE FROM artifacts`)
			if err != nil {
				return fmt.Errorf("Failed to update 'artifacts' table: %w", err)
			}
		} else {
			_, err := tx.ExecContext(ctx, fmt.Sprintf(`DELETE FROM artifacts WHERE uuid NOT IN (%s)`, strings.Join(parameters, ",")), existingUUIDs...)
			if err != nil {
				return fmt.Errorf("Failed to update 'artifacts' table: %w", err)
			}
		}

		return nil
	})
	if err != nil {
		return false, err
	}

	// Validate that the config file exists.
	_, err = config.LoadConfig(filepath.Join(dir, "config.yml"))
	if err != nil {
		return false, fmt.Errorf("Failed to load system configuration: %w", err)
	}

	return schemaChanged, nil
}

// liveQueueHasDuties reports whether the live queue still owes a target cleanup, a source restore or a worker recovery.
// A restore would lose that duty (#454). Startup has not upgraded the schema yet, so it reads only the duty columns
// that exist; a missing database or queue table holds no duty.
func liveQueueHasDuties(ctx context.Context, dir string) (bool, error) {
	_, err := os.Stat(filepath.Join(dir, "local.db"))
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}

	if err != nil {
		return false, err
	}

	live, _, err := db.OpenDatabase(dir, false)
	if err != nil {
		return false, err
	}

	defer func() {
		closeErr := live.Close()
		if closeErr != nil {
			slog.Warn("Failed to close live database after checking the queue", slog.Any("error", closeErr))
		}
	}()

	const columns = `
SELECT EXISTS (SELECT 1 FROM pragma_table_info('queue') WHERE name COLLATE NOCASE = 'obligations'),
       EXISTS (SELECT 1 FROM pragma_table_info('queue') WHERE name COLLATE NOCASE = 'worker_recovery_since')`

	var hasObligations, hasRecovery bool
	err = live.DB.QueryRowContext(ctx, columns).Scan(&hasObligations, &hasRecovery)
	if err != nil {
		return false, err
	}

	var query string

	switch {
	case hasObligations && hasRecovery:
		query = `SELECT EXISTS (SELECT 1 FROM queue WHERE obligations != 0 OR worker_recovery_since IS NOT NULL)`
	case hasObligations:
		query = `SELECT EXISTS (SELECT 1 FROM queue WHERE obligations != 0)`
	case hasRecovery:
		query = `SELECT EXISTS (SELECT 1 FROM queue WHERE worker_recovery_since IS NOT NULL)`
	default:
		return false, nil
	}

	var pending bool
	err = live.DB.QueryRowContext(ctx, query).Scan(&pending)

	return pending, err
}

func (d *Daemon) restoreBackup(ctx context.Context) (schemaChanged bool, retErr error) {
	upload, err := takeBackupUpload(filepath.Join(d.os.CacheDir, "backup.tar.gz"))
	if err != nil || upload == nil {
		return false, err
	}

	// A cancel can add a duty after the restore request was admitted: check the live queue again (#454).
	pending, err := liveQueueHasDuties(ctx, d.os.DatabaseDir)
	if err != nil {
		err = fmt.Errorf("Restore refused: the live queue could not be read (%w); the live state was kept, upload the backup again after the recovery completes", err)
	} else if pending {
		err = errors.New("Restore refused: the live queue still owes a cleanup or a source recovery; the live state was kept, upload the backup again after the recovery completes")
	}

	if err != nil {
		return false, errors.Join(err, upload.Close())
	}

	live, err := restoreDirectory(d.os.VarDir, d.os.CacheDir)
	if err != nil {
		return false, errors.Join(fmt.Errorf("Refused backup: %w", err), upload.Close())
	}

	stage, err := os.MkdirTemp(filepath.Dir(live), ".mm-restore-*")
	if err != nil {
		return false, errors.Join(fmt.Errorf("Failed to create backup stage: %w", err), upload.Close())
	}

	// The exchange commits the restore. Only the old tree remains in the stage after it.
	defer func() {
		err := os.RemoveAll(stage)
		if err == nil {
			return
		}

		if retErr != nil {
			retErr = errors.Join(retErr, fmt.Errorf("Failed to clean backup stage %q: %w", stage, err))
			return
		}

		slog.Warn("Backup restored; failed to remove the previous data", slog.String("path", stage), slog.Any("error", err))
	}()

	base := filepath.Base(live)
	err = extractBackup(ctx, upload, stage, base)
	err = errors.Join(err, upload.Close())
	if err != nil {
		return false, err
	}

	staged := filepath.Join(stage, base)
	changed, err := validateBackup(ctx, staged)
	if err != nil {
		return false, fmt.Errorf("Failed to validate staged backup: %w", err)
	}

	err = checkRestoreMounts(live)
	if err != nil {
		return false, fmt.Errorf("Refused backup: %w", err)
	}

	err = ctx.Err()
	if err != nil {
		return false, err
	}

	err = renameExchange(live, staged)
	if err != nil {
		return false, fmt.Errorf("Failed to install staged backup: %w", err)
	}

	return changed, nil
}
