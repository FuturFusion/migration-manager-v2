package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	incusTLS "github.com/lxc/incus/v7/shared/tls"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/server/response"
	"github.com/FuturFusion/migration-manager/internal/server/sys"
	"github.com/FuturFusion/migration-manager/internal/util"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// acmeCall is one call of the fake ACME acquisition.
type acmeCall struct {
	cfg   api.SystemSecurityACME
	force bool
}

// acmeResult is what a released fake ACME acquisition returns.
type acmeResult struct {
	cert *api.SystemCertificatePost
	err  error
}

// fakeACME replaces the ACME acquisition of a daemon. Each call signals entered and waits for release.
type fakeACME struct {
	entered chan acmeCall
	release chan acmeResult
	calls   atomic.Int32
}

func newFakeACME(d *Daemon) *fakeACME {
	f := &fakeACME{entered: make(chan acmeCall, 4), release: make(chan acmeResult, 1)}
	d.updateCertificate = func(_ context.Context, _ *sys.OS, cfg api.SystemSecurityACME, force bool) (*api.SystemCertificatePost, error) {
		f.calls.Add(1)
		f.entered <- acmeCall{cfg: cfg, force: force}
		select {
		case res := <-f.release:
			return res.cert, res.err
		case <-time.After(10 * time.Second):
			return nil, errors.New("fake ACME acquisition was not released")
		}
	}

	return f
}

// wait returns the next call of the fake.
func (f *fakeACME) wait(t *testing.T) acmeCall {
	t.Helper()

	select {
	case call := <-f.entered:
		return call
	case <-time.After(5 * time.Second):
		t.Fatal("The ACME acquisition did not start")
		return acmeCall{}
	}
}

// activeQueue is a queue whose GetAll returns the entries of the test.
type activeQueue struct {
	migration.QueueService
	mu      sync.Mutex
	entries migration.QueueEntries
	err     error
	calls   int
}

func (q *activeQueue) GetAll(_ context.Context) (migration.QueueEntries, error) {
	q.mu.Lock()
	defer q.mu.Unlock()

	q.calls++

	return q.entries, q.err
}

func (q *activeQueue) set(entries migration.QueueEntries) {
	q.mu.Lock()
	defer q.mu.Unlock()

	q.entries = entries
}

func (q *activeQueue) setError(err error) {
	q.mu.Lock()
	defer q.mu.Unlock()

	q.err = err
}

func (q *activeQueue) callCount() int {
	q.mu.Lock()
	defer q.mu.Unlock()

	return q.calls
}

func newCertPair(t *testing.T) api.SystemCertificatePost {
	t.Helper()

	certPEM, keyPEM, err := incusTLS.GenerateMemCert(false, false)
	require.NoError(t, err)

	return api.SystemCertificatePost{Cert: string(certPEM), Key: string(keyPEM)}
}

func testACMEConfig(address string) api.SystemSecurityACME {
	return api.SystemSecurityACME{
		AgreeTOS:  true,
		CAURL:     "https://ca.example.com/directory",
		Challenge: api.ACMEChallengeHTTP,
		Domain:    "new.example.com",
		Email:     "admin@example.com",
		Address:   address,
	}
}

// requireDone returns the result of a call that must finish within 5 seconds.
func requireDone(t *testing.T, done <-chan error) error {
	t.Helper()

	select {
	case err := <-done:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("The call did not finish")
		return nil
	}
}

// requireWaiting checks that a call has not finished yet.
func requireWaiting(t *testing.T, done <-chan error) {
	t.Helper()

	select {
	case err := <-done:
		t.Fatalf("The call did not wait: %v", err)
	case <-time.After(200 * time.Millisecond):
	}
}

// requireReadersAnswer checks that the configuration readers do not wait for configLock.
func requireReadersAnswer(t *testing.T, d *Daemon) {
	t.Helper()

	done := make(chan struct{})
	go func() {
		_ = d.Authorizer()
		_ = d.OIDCVerifier()
		_ = d.TrustedFingerprints()
		_ = d.ServerCert()
		_ = d.acmeChallengeConfig()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("A configuration reader waits for the ACME challenge")
	}
}

// handlerRequest returns a request with value as its JSON body.
func handlerRequest(t *testing.T, method string, path string, value any) *http.Request {
	t.Helper()

	body, err := json.Marshal(value)
	require.NoError(t, err)

	return httptest.NewRequest(method, path, bytes.NewReader(body))
}

// callHandler runs a handler in a goroutine and returns the HTTP status of its answer.
func callHandler(d *Daemon, handler func(d *Daemon, r *http.Request) response.Response, r *http.Request) <-chan int {
	done := make(chan int, 1)
	go func() { done <- handler(d, r).Code() }()

	return done
}

// requirePreconditionFailed checks that a handler answered 412 within 5 seconds.
func requirePreconditionFailed(t *testing.T, done <-chan int) {
	t.Helper()

	select {
	case got := <-done:
		require.Equal(t, http.StatusPreconditionFailed, got)
	case <-time.After(5 * time.Second):
		t.Fatal("The handler did not answer")
	}
}

// requireHandlerWaiting checks that a handler has not answered yet.
func requireHandlerWaiting(t *testing.T, done <-chan int) {
	t.Helper()

	select {
	case got := <-done:
		t.Fatalf("The handler did not wait: %d", got)
	case <-time.After(200 * time.Millisecond):
	}
}

func committedACME(d *Daemon) api.SystemSecurityACME {
	d.configLock.Lock()
	defer d.configLock.Unlock()

	return d.config.Security.ACME
}

func TestACMERenewalDoesNotBlockReaders(t *testing.T) {
	d := daemonSetup(t)
	f := newFakeACME(d)

	done := make(chan error, 1)
	go func() { done <- d.renewACMECertificate(d.ShutdownCtx) }()

	call := f.wait(t)
	require.False(t, call.force)
	requireReadersAnswer(t, d)

	pair := newCertPair(t)
	f.release <- acmeResult{cert: &pair}
	require.NoError(t, requireDone(t, done))
	require.Equal(t, pair.Cert, string(d.ServerCert().PublicKey()))
}

func TestACMERenewalSerialisesWriters(t *testing.T) {
	d := daemonSetup(t)
	f := newFakeACME(d)

	renewed := make(chan error, 1)
	go func() { renewed <- d.renewACMECertificate(d.ShutdownCtx) }()
	f.wait(t)

	upload := newCertPair(t)
	uploaded := make(chan error, 1)
	go func() { uploaded <- d.updateServerCert(context.Background(), upload) }()
	requireWaiting(t, uploaded)

	acmePair := newCertPair(t)
	f.release <- acmeResult{cert: &acmePair}
	require.NoError(t, requireDone(t, renewed))
	require.NoError(t, requireDone(t, uploaded))

	// The upload waited for the renewal, so it is the certificate in force.
	require.Equal(t, upload.Cert, string(d.ServerCert().PublicKey()))
}

func TestACMEConfigChangeStagesTheChallenge(t *testing.T) {
	d := daemonSetup(t)
	f := newFakeACME(d)
	oldACME := committedACME(d)
	oldCert := string(d.ServerCert().PublicKey())
	newACME := testACMEConfig("127.0.0.1:8081")

	done := make(chan error, 1)
	go func() {
		done <- d.updateConfig(context.Background(), true, func(c *api.SystemConfig) { c.Security.ACME = newACME })
	}()

	call := f.wait(t)
	require.True(t, call.force)
	require.Equal(t, newACME.Domain, call.cfg.Domain)

	// During the challenge, the committed configuration and certificate stay, and the callback serves the new one.
	requireReadersAnswer(t, d)
	require.Equal(t, oldACME, committedACME(d))
	require.Equal(t, oldCert, string(d.ServerCert().PublicKey()))
	require.Equal(t, newACME.Address, d.acmeChallengeConfig().Address)

	pair := newCertPair(t)
	f.release <- acmeResult{cert: &pair}
	require.NoError(t, requireDone(t, done))

	require.Equal(t, newACME.Domain, committedACME(d).Domain)
	require.Equal(t, pair.Cert, string(d.ServerCert().PublicKey()))
	saved, err := os.ReadFile(util.VarPath("config.yml"))
	require.NoError(t, err)
	require.Contains(t, string(saved), newACME.Domain)

	d.configLock.Lock()
	require.Nil(t, d.acmeChallenge)
	d.configLock.Unlock()
}

func TestACMEConfigChangeFailureChangesNothing(t *testing.T) {
	d := daemonSetup(t)
	f := newFakeACME(d)
	oldACME := committedACME(d)
	oldCert := string(d.ServerCert().PublicKey())
	oldVerifier := d.OIDCVerifier()
	newACME := testACMEConfig("127.0.0.1:8081")

	done := make(chan error, 1)
	go func() {
		done <- d.updateConfig(context.Background(), true, func(c *api.SystemConfig) { c.Security.ACME = newACME })
	}()

	f.wait(t)
	failure := errors.New("challenge failed")
	f.release <- acmeResult{err: failure}
	require.ErrorIs(t, requireDone(t, done), failure)

	require.Equal(t, oldACME, committedACME(d))
	require.Equal(t, oldCert, string(d.ServerCert().PublicKey()))
	require.Same(t, oldVerifier, d.OIDCVerifier())
	require.NoFileExists(t, util.VarPath("config.yml"))

	// The callback serves the committed configuration again.
	require.Equal(t, oldACME.Address, d.acmeChallengeConfig().Address)
}

func TestACMEConfigInstallFailureRevertsWithoutChallenge(t *testing.T) {
	d := daemonSetup(t)
	f := newFakeACME(d)
	oldCert := string(d.ServerCert().PublicKey())
	newACME := testACMEConfig("127.0.0.1:8081")

	done := make(chan error, 1)
	go func() {
		done <- d.updateConfig(context.Background(), true, func(c *api.SystemConfig) { c.Security.ACME = newACME })
	}()

	f.wait(t)
	f.release <- acmeResult{cert: &api.SystemCertificatePost{Cert: "abcd", Key: "abcd"}}
	require.ErrorContains(t, requireDone(t, done), "Certificate must be base64 encoded PEM certificate")

	// The revert restores the old configuration in memory and in the config file, and runs no second challenge.
	require.NotEqual(t, newACME.Domain, committedACME(d).Domain)
	saved, err := os.ReadFile(util.VarPath("config.yml"))
	require.NoError(t, err)
	require.NotContains(t, string(saved), newACME.Domain)
	require.Equal(t, oldCert, string(d.ServerCert().PublicKey()))
	require.Equal(t, int32(1), f.calls.Load())
}

func TestConfigChangeWaitsForTheChallengeBeforeItsCopy(t *testing.T) {
	d := daemonSetup(t)
	f := newFakeACME(d)
	newACME := testACMEConfig("127.0.0.1:8081")

	security := make(chan error, 1)
	go func() {
		security <- d.updateConfig(context.Background(), true, func(c *api.SystemConfig) { c.Security.ACME = newACME })
	}()
	f.wait(t)

	settings := make(chan error, 1)
	go func() {
		settings <- d.updateConfig(context.Background(), false, func(c *api.SystemConfig) { c.Settings.LogLevel = "INFO" })
	}()
	requireWaiting(t, settings)

	pair := newCertPair(t)
	f.release <- acmeResult{cert: &pair}
	require.NoError(t, requireDone(t, security))
	require.NoError(t, requireDone(t, settings))

	// The settings change copied the configuration after the security change, so both are in force.
	d.configLock.Lock()
	defer d.configLock.Unlock()
	require.Equal(t, newACME.Domain, d.config.Security.ACME.Domain)
	require.Equal(t, "INFO", d.config.Settings.LogLevel)
}

func TestCertificateUploadRechecksMigrationsAfterTheWait(t *testing.T) {
	d := daemonSetup(t)
	f := newFakeACME(d)
	queue := &activeQueue{QueueService: d.queue}
	d.queue = queue
	oldCert := string(d.ServerCert().PublicKey())

	renewed := make(chan error, 1)
	go func() { renewed <- d.renewACMECertificate(d.ShutdownCtx) }()
	f.wait(t)

	// The upload passes its early check and waits for the renewal.
	uploaded := callHandler(d, systemCertificateUpdate, handlerRequest(t, http.MethodPost, "/1.0/system/certificate", newCertPair(t)))
	requireHandlerWaiting(t, uploaded)

	// A migration starts while the upload waits, and the renewal fails.
	queue.set(migration.QueueEntries{{MigrationStatus: api.MIGRATIONSTATUS_WAITING}})
	f.release <- acmeResult{err: errors.New("challenge failed")}
	require.Error(t, requireDone(t, renewed))

	requirePreconditionFailed(t, uploaded)
	require.Equal(t, oldCert, string(d.ServerCert().PublicKey()))
}

func TestSystemWritesRefuseDuringAMigration(t *testing.T) {
	d := daemonSetup(t)
	f := newFakeACME(d)
	queue := &activeQueue{QueueService: d.queue}
	queue.set(migration.QueueEntries{{MigrationStatus: api.MIGRATIONSTATUS_WAITING}})
	d.queue = queue

	requirePreconditionFailed(t, callHandler(d, systemNetworkPut, handlerRequest(t, http.MethodPut, "/1.0/system/network", api.SystemNetwork{Address: "127.0.0.1:8443"})))
	requirePreconditionFailed(t, callHandler(d, systemSecurityPut, handlerRequest(t, http.MethodPut, "/1.0/system/security", api.SystemSecurity{ACME: testACMEConfig("127.0.0.1:8081")})))
	requirePreconditionFailed(t, callHandler(d, systemCertificateUpdate, handlerRequest(t, http.MethodPost, "/1.0/system/certificate", newCertPair(t))))
	require.Equal(t, int32(0), f.calls.Load())
}

func TestCertificateWritersStopAtShutdown(t *testing.T) {
	d := daemonSetup(t)
	f := newFakeACME(d)
	oldCert := string(d.ServerCert().PublicKey())

	renewed := make(chan error, 1)
	go func() { renewed <- d.renewACMECertificate(d.ShutdownCtx) }()
	f.wait(t)

	upload := newCertPair(t)
	uploaded := make(chan error, 1)
	go func() { uploaded <- d.updateServerCert(context.Background(), upload) }()
	requireWaiting(t, uploaded)

	// The shutdown starts, then the challenge returns a valid certificate.
	d.ShutdownCancel()
	pair := newCertPair(t)
	f.release <- acmeResult{cert: &pair}

	require.ErrorIs(t, requireDone(t, renewed), context.Canceled)
	require.ErrorIs(t, requireDone(t, uploaded), context.Canceled)
	require.Equal(t, oldCert, string(d.ServerCert().PublicKey()))
}

func TestACMEChallengeCallbackUsesTheActiveConfig(t *testing.T) {
	responder := func(body string) *httptest.Server {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.WriteString(w, body+" "+r.URL.Path)
		}))
		t.Cleanup(srv.Close)

		return srv
	}

	active := responder("active")
	committed := responder("committed")

	d := daemonSetup(t)
	d.configLock.Lock()
	d.config.Security.ACME = api.SystemSecurityACME{Challenge: api.ACMEChallengeHTTP, Domain: "old.example.com", Address: strings.TrimPrefix(committed.URL, "http://")}
	d.configLock.Unlock()

	callback := func() string {
		r := httptest.NewRequest(http.MethodGet, "/.well-known/acme-challenge/token1", nil)
		w := httptest.NewRecorder()
		require.NoError(t, acmeProvideChallenge(d, r).Render(w))

		return w.Body.String()
	}

	require.Equal(t, "committed /.well-known/acme-challenge/token1", callback())

	newACME := testACMEConfig(strings.TrimPrefix(active.URL, "http://"))
	d.configLock.Lock()
	d.acmeChallenge = &newACME
	d.configLock.Unlock()

	require.Equal(t, "active /.well-known/acme-challenge/token1", callback())
}

func TestACMEInvalidConfigGetsNoChallenge(t *testing.T) {
	d := daemonSetup(t)
	f := newFakeACME(d)

	err := d.updateConfig(context.Background(), true, func(c *api.SystemConfig) {
		c.Security.ACME = api.SystemSecurityACME{Challenge: "abcd"}
	})
	require.Error(t, err)
	require.Equal(t, int32(0), f.calls.Load())
}

func TestACMEConfigChangeRechecksMigrationsAfterTheChallenge(t *testing.T) {
	d := daemonSetup(t)
	f := newFakeACME(d)
	queue := &activeQueue{QueueService: d.queue}
	d.queue = queue
	oldACME := committedACME(d)
	oldCert := string(d.ServerCert().PublicKey())

	// The committed security section with a new ACME part: the last trusted certificate stays.
	d.configLock.Lock()
	security := d.config.Security
	d.configLock.Unlock()
	security.ACME = testACMEConfig("127.0.0.1:8081")

	changed := callHandler(d, systemSecurityPut, handlerRequest(t, http.MethodPut, "/1.0/system/security", security))
	f.wait(t)

	// A migration starts during the challenge.
	queue.set(migration.QueueEntries{{MigrationStatus: api.MIGRATIONSTATUS_WAITING}})
	pair := newCertPair(t)
	f.release <- acmeResult{cert: &pair}

	requirePreconditionFailed(t, changed)
	require.Equal(t, oldACME, committedACME(d))
	require.Equal(t, oldCert, string(d.ServerCert().PublicKey()))
	require.NoFileExists(t, util.VarPath("config.yml"))
}

func TestConfigChangeRechecksMigrationsAfterTheWait(t *testing.T) {
	d := daemonSetup(t)
	f := newFakeACME(d)
	queue := &activeQueue{QueueService: d.queue}
	d.queue = queue

	renewed := make(chan error, 1)
	go func() { renewed <- d.renewACMECertificate(d.ShutdownCtx) }()
	f.wait(t)

	// Both changes pass their early check and wait for the renewal.
	security := callHandler(d, systemSecurityPut, handlerRequest(t, http.MethodPut, "/1.0/system/security", api.SystemSecurity{TrustedHTTPSProxies: []string{"192.0.2.1"}}))
	network := callHandler(d, systemNetworkPut, handlerRequest(t, http.MethodPut, "/1.0/system/network", api.SystemNetwork{Address: "127.0.0.1:8443"}))
	requireHandlerWaiting(t, security)
	requireHandlerWaiting(t, network)

	// A migration starts while they wait, and the renewal fails.
	queue.set(migration.QueueEntries{{MigrationStatus: api.MIGRATIONSTATUS_WAITING}})
	f.release <- acmeResult{err: errors.New("challenge failed")}
	require.Error(t, requireDone(t, renewed))

	requirePreconditionFailed(t, security)
	requirePreconditionFailed(t, network)
	d.configLock.Lock()
	defer d.configLock.Unlock()
	require.Empty(t, d.config.Security.TrustedHTTPSProxies)
	require.Empty(t, d.config.Network.Address)
}

func TestACMEConfigRevertRestoresTheFileFirst(t *testing.T) {
	d := daemonSetup(t)
	f := newFakeACME(d)

	// The replay of the old configuration fails at its log target, before its own save.
	d.configLock.Lock()
	d.config.Settings.LogTargets = []api.SystemSettingsLog{{Name: "old", Type: api.LogTypeWebhook, Address: "https://192.0.2.1", CACert: "abcd"}}
	d.configLock.Unlock()

	newACME := testACMEConfig("127.0.0.1:8081")
	done := make(chan error, 1)
	go func() {
		done <- d.updateConfig(context.Background(), true, func(c *api.SystemConfig) {
			c.Settings.LogTargets = nil
			c.Security.ACME = newACME
		})
	}()

	f.wait(t)
	f.release <- acmeResult{cert: &api.SystemCertificatePost{Cert: "abcd", Key: "abcd"}}
	require.Error(t, requireDone(t, done))

	saved, err := os.ReadFile(util.VarPath("config.yml"))
	require.NoError(t, err)
	require.NotContains(t, string(saved), newACME.Domain)
}

func TestACMEConfigHandlerFailureInstallsNothing(t *testing.T) {
	d := daemonSetup(t)
	f := newFakeACME(d)
	oldCert := string(d.ServerCert().PublicKey())
	newACME := testACMEConfig("127.0.0.1:8081")

	// The new log target passes the validation but fails in its handler, before the install.
	done := make(chan error, 1)
	go func() {
		done <- d.updateConfig(context.Background(), true, func(c *api.SystemConfig) {
			c.Settings.LogTargets = []api.SystemSettingsLog{{Name: "new", Type: api.LogTypeWebhook, Address: "https://192.0.2.1", CACert: "abcd"}}
			c.Security.ACME = newACME
		})
	}()

	f.wait(t)
	pair := newCertPair(t)
	f.release <- acmeResult{cert: &pair}
	require.ErrorContains(t, requireDone(t, done), "Invalid remote certificate")

	// Neither the forward apply nor the revert installs the new certificate.
	require.Equal(t, oldCert, string(d.ServerCert().PublicKey()))
	require.NotEqual(t, newACME.Domain, committedACME(d).Domain)
	require.Equal(t, int32(1), f.calls.Load())
}

// configureACME gives the daemon a complete ACME configuration.
func configureACME(d *Daemon) {
	d.configLock.Lock()
	defer d.configLock.Unlock()

	d.config.Security.ACME = testACMEConfig("127.0.0.1:8081")
}

// logRecord is one record of the default logger, as JSON.
type logRecord struct {
	Level     string `json:"level"`
	Msg       string `json:"msg"`
	ExpiresAt string `json:"expires_at"`
}

// captureLogs sends the default logger to a buffer for one test. Tests that use it must not run in parallel.
func captureLogs(t *testing.T) *bytes.Buffer {
	t.Helper()

	var buf bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(old) })

	return &buf
}

// logRecordsWith returns the records with the level and the message.
func logRecordsWith(t *testing.T, buf *bytes.Buffer, level string, msg string) []logRecord {
	t.Helper()

	var found []logRecord
	for _, line := range bytes.Split(bytes.TrimSpace(buf.Bytes()), []byte("\n")) {
		if len(line) == 0 {
			continue
		}

		var record logRecord
		require.NoError(t, json.Unmarshal(line, &record))
		if record.Level == level && record.Msg == msg {
			found = append(found, record)
		}
	}

	return found
}

const skipRenewalWarning = "Skipping ACME certificate renewal check because migrations are active"

// requireNoRenewalInfo checks that a deferred renewal logged neither renewal INFO line.
func requireNoRenewalInfo(t *testing.T, logs *bytes.Buffer) {
	t.Helper()

	require.Empty(t, logRecordsWith(t, logs, "INFO", "Renewing server certificate"))
	require.Empty(t, logRecordsWith(t, logs, "INFO", "Completed server certificate renewal check"))
}

// certExpiry returns the expiry of the served certificate, as the renewal warning writes it.
func certExpiry(t *testing.T, d *Daemon) string {
	t.Helper()

	cert, err := d.ServerCert().PublicKeyX509()
	require.NoError(t, err)

	return cert.NotAfter.UTC().Format(time.RFC3339)
}

// renewalFixture is a daemon with a fake acquisition, a test queue and captured logs.
type renewalFixture struct {
	d       *Daemon
	f       *fakeACME
	q       *activeQueue
	logs    *bytes.Buffer
	oldCert string
	expiry  string
}

func newRenewalFixture(t *testing.T, configured bool) renewalFixture {
	t.Helper()

	d := daemonSetup(t)
	f := newFakeACME(d)
	q := &activeQueue{QueueService: d.queue}
	d.queue = q
	if configured {
		configureACME(d)
	}

	return renewalFixture{d: d, f: f, q: q, logs: captureLogs(t), oldCert: string(d.ServerCert().PublicKey()), expiry: certExpiry(t, d)}
}

// start runs the renewal in a goroutine.
func (r renewalFixture) start() <-chan error {
	done := make(chan error, 1)
	go func() { done <- r.d.renewACMECertificate(r.d.ShutdownCtx) }()

	return done
}

func TestRenewACMECertificateMigrationStatus(t *testing.T) {
	entry := func(status api.MigrationStatusType) migration.QueueEntry {
		return migration.QueueEntry{MigrationStatus: status}
	}

	permitted := []migration.QueueEntries{
		{},
		{entry(api.MIGRATIONSTATUS_FINISHED)},
		{entry(api.MIGRATIONSTATUS_ERROR)},
		{entry(api.MIGRATIONSTATUS_CANCELED)},
		{entry(api.MIGRATIONSTATUS_BLOCKED)},
		{entry(api.MIGRATIONSTATUS_FINISHED), entry(api.MIGRATIONSTATUS_ERROR), entry(api.MIGRATIONSTATUS_CANCELED), entry(api.MIGRATIONSTATUS_BLOCKED)},
	}

	blocking := []migration.QueueEntries{
		{entry(api.MIGRATIONSTATUS_WAITING)},
		{entry(api.MIGRATIONSTATUS_WAITING_IMPORT)},
		{entry(api.MIGRATIONSTATUS_CREATING)},
		{entry(api.MIGRATIONSTATUS_BACKGROUND_IMPORT)},
		{entry(api.MIGRATIONSTATUS_IDLE)},
		{entry(api.MIGRATIONSTATUS_FINAL_IMPORT)},
		{entry(api.MIGRATIONSTATUS_POST_IMPORT)},
		{entry(api.MIGRATIONSTATUS_WORKER_DONE)},
		{entry(api.MIGRATIONSTATUS_CONFLICT)},
		{entry("FUTURE_STATUS")},
		{entry("")},
		{entry(api.MIGRATIONSTATUS_FINISHED), entry(api.MIGRATIONSTATUS_CREATING), entry(api.MIGRATIONSTATUS_ERROR)},
		{entry(api.MIGRATIONSTATUS_CREATING), entry(api.MIGRATIONSTATUS_FINAL_IMPORT)},
	}

	for i, entries := range permitted {
		t.Run(fmt.Sprintf("permitted %d", i), func(t *testing.T) {
			r := newRenewalFixture(t, true)
			r.q.set(entries)
			pair := newCertPair(t)

			done := r.start()
			r.f.wait(t)
			r.f.release <- acmeResult{cert: &pair}
			require.NoError(t, requireDone(t, done))

			require.Equal(t, 2, r.q.callCount())
			require.Equal(t, int32(1), r.f.calls.Load())
			require.Equal(t, pair.Cert, string(r.d.ServerCert().PublicKey()))
			require.Empty(t, logRecordsWith(t, r.logs, "WARN", skipRenewalWarning))
		})
	}

	for i, entries := range blocking {
		t.Run(fmt.Sprintf("blocking %d", i), func(t *testing.T) {
			r := newRenewalFixture(t, true)
			r.q.set(entries)

			require.NoError(t, requireDone(t, r.start()))

			require.Equal(t, 1, r.q.callCount())
			require.Equal(t, int32(0), r.f.calls.Load())
			require.Equal(t, r.oldCert, string(r.d.ServerCert().PublicKey()))
			warnings := logRecordsWith(t, r.logs, "WARN", skipRenewalWarning)
			require.Len(t, warnings, 1)
			require.Equal(t, r.expiry, warnings[0].ExpiresAt)
			requireNoRenewalInfo(t, r.logs)
		})
	}
}

func TestRenewACMECertificateUnconfigured(t *testing.T) {
	full := testACMEConfig("127.0.0.1:8081")
	missing := map[string]func(c *api.SystemSecurityACME){
		"empty":    func(c *api.SystemSecurityACME) { *c = api.SystemSecurityACME{} },
		"domain":   func(c *api.SystemSecurityACME) { c.Domain = "" },
		"email":    func(c *api.SystemSecurityACME) { c.Email = "" },
		"caURL":    func(c *api.SystemSecurityACME) { c.CAURL = "" },
		"agreeTOS": func(c *api.SystemSecurityACME) { c.AgreeTOS = false },
	}

	for name, change := range missing {
		t.Run(name, func(t *testing.T) {
			r := newRenewalFixture(t, false)
			cfg := full
			change(&cfg)
			r.d.configLock.Lock()
			r.d.config.Security.ACME = cfg
			r.d.configLock.Unlock()
			r.q.setError(errors.New("the queue must not be read"))

			done := r.start()
			r.f.wait(t)
			r.f.release <- acmeResult{}
			require.NoError(t, requireDone(t, done))

			require.Equal(t, 0, r.q.callCount())
			require.Equal(t, int32(1), r.f.calls.Load())
			require.Empty(t, logRecordsWith(t, r.logs, "WARN", skipRenewalWarning))
		})
	}
}

func TestRenewACMECertificateMigrationStartsDuringAcquisition(t *testing.T) {
	r := newRenewalFixture(t, true)

	done := r.start()
	r.f.wait(t)
	require.Equal(t, 1, r.q.callCount())

	// A migration starts during the challenge.
	r.q.set(migration.QueueEntries{{MigrationStatus: api.MIGRATIONSTATUS_CREATING}})
	pair := newCertPair(t)
	r.f.release <- acmeResult{cert: &pair}
	require.NoError(t, requireDone(t, done))

	require.Equal(t, 2, r.q.callCount())
	require.Equal(t, r.oldCert, string(r.d.ServerCert().PublicKey()))
	warnings := logRecordsWith(t, r.logs, "WARN", skipRenewalWarning)
	require.Len(t, warnings, 1)
	require.Equal(t, r.expiry, warnings[0].ExpiresAt)
	requireNoRenewalInfo(t, r.logs)
}

func TestRenewACMECertificateQueueErrorBeforeAcquisition(t *testing.T) {
	r := newRenewalFixture(t, true)
	failure := errors.New("queue failed")
	r.q.setError(failure)

	require.ErrorIs(t, r.d.renewACMECertificate(r.d.ShutdownCtx), failure)

	require.Equal(t, 1, r.q.callCount())
	require.Equal(t, int32(0), r.f.calls.Load())
	require.Equal(t, r.oldCert, string(r.d.ServerCert().PublicKey()))
	require.Empty(t, logRecordsWith(t, r.logs, "WARN", skipRenewalWarning))
}

func TestRenewACMECertificateQueueErrorAfterAcquisition(t *testing.T) {
	r := newRenewalFixture(t, true)
	failure := errors.New("queue failed")

	done := r.start()
	r.f.wait(t)
	r.q.setError(failure)
	pair := newCertPair(t)
	r.f.release <- acmeResult{cert: &pair}
	require.ErrorIs(t, requireDone(t, done), failure)

	require.Equal(t, 2, r.q.callCount())
	require.Equal(t, int32(1), r.f.calls.Load())
	require.Equal(t, r.oldCert, string(r.d.ServerCert().PublicKey()))
	require.Empty(t, logRecordsWith(t, r.logs, "WARN", skipRenewalWarning))
}

func TestRenewACMECertificateNoCandidate(t *testing.T) {
	r := newRenewalFixture(t, true)

	done := r.start()
	r.f.wait(t)
	r.q.setError(errors.New("the queue must not be read again"))
	r.f.release <- acmeResult{}
	require.NoError(t, requireDone(t, done))

	require.Equal(t, 1, r.q.callCount())
	require.Equal(t, r.oldCert, string(r.d.ServerCert().PublicKey()))
	require.Empty(t, logRecordsWith(t, r.logs, "WARN", skipRenewalWarning))
	require.Len(t, logRecordsWith(t, r.logs, "INFO", "Completed server certificate renewal check"), 1)
}

func TestRenewACMECertificateAcquisitionError(t *testing.T) {
	for _, withCert := range []bool{false, true} {
		t.Run(fmt.Sprintf("with certificate %t", withCert), func(t *testing.T) {
			r := newRenewalFixture(t, true)
			failure := errors.New("challenge failed")
			result := acmeResult{err: failure}
			if withCert {
				pair := newCertPair(t)
				result.cert = &pair
			}

			done := r.start()
			r.f.wait(t)
			r.q.setError(errors.New("the queue must not be read again"))
			r.f.release <- result
			require.ErrorIs(t, requireDone(t, done), failure)

			require.Equal(t, 1, r.q.callCount())
			require.Equal(t, r.oldCert, string(r.d.ServerCert().PublicKey()))
			require.Empty(t, logRecordsWith(t, r.logs, "WARN", skipRenewalWarning))
		})
	}
}

func TestRenewACMECertificateRetryAfterDeferral(t *testing.T) {
	r := newRenewalFixture(t, true)

	// The first run is deferred: a migration starts during its challenge.
	done := r.start()
	r.f.wait(t)
	r.q.set(migration.QueueEntries{{MigrationStatus: api.MIGRATIONSTATUS_CREATING}})
	deferred := newCertPair(t)
	r.f.release <- acmeResult{cert: &deferred}
	require.NoError(t, requireDone(t, done))
	require.Equal(t, r.oldCert, string(r.d.ServerCert().PublicKey()))

	// The next run renews once the migration finished.
	r.q.set(migration.QueueEntries{{MigrationStatus: api.MIGRATIONSTATUS_FINISHED}})
	done = r.start()
	r.f.wait(t)
	renewed := newCertPair(t)
	r.f.release <- acmeResult{cert: &renewed}
	require.NoError(t, requireDone(t, done))

	require.Equal(t, renewed.Cert, string(r.d.ServerCert().PublicKey()))
	require.Equal(t, 4, r.q.callCount())
	require.Equal(t, int32(2), r.f.calls.Load())
	require.Len(t, logRecordsWith(t, r.logs, "WARN", skipRenewalWarning), 1)
}
