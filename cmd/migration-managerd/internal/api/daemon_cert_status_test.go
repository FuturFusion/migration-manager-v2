package api

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"math/big"
	"net/http"
	"testing"
	"time"

	incusTLS "github.com/lxc/incus/v7/shared/tls"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// certWithExpiry returns a server certificate that expires at notAfter.
func certWithExpiry(t *testing.T, notAfter time.Time) *incusTLS.CertInfo {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "migration-manager"},
		NotBefore:    notAfter.Add(-365 * 24 * time.Hour),
		NotAfter:     notAfter,
	}

	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(t, err)

	keyDER, err := x509.MarshalECPrivateKey(key)
	require.NoError(t, err)

	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	info, err := incusTLS.KeyPairFromRaw(certPEM, keyPEM)
	require.NoError(t, err)

	return info
}

// setServerCert replaces the served certificate of d.
func setServerCert(d *Daemon, cert *incusTLS.CertInfo) {
	d.configLock.Lock()
	defer d.configLock.Unlock()

	d.serverCert = cert
}

func TestServedCertificateNotAfter(t *testing.T) {
	d := daemonSetup(t)
	notAfter := time.Now().Add(48 * time.Hour).Truncate(time.Second)
	setServerCert(d, certWithExpiry(t, notAfter))

	got := d.servedCertificateNotAfter()
	require.NotNil(t, got)
	require.True(t, got.Equal(notAfter))
	require.Equal(t, time.UTC, got.Location())

	setServerCert(d, &incusTLS.CertInfo{})
	require.Nil(t, d.servedCertificateNotAfter())
	require.Equal(t, "unknown", d.servedCertificateExpiry())

	// A leaf that does not parse: KeyPair returns a copy whose certificate slice shares its storage.
	malformed := certWithExpiry(t, notAfter)
	malformed.KeyPair().Certificate[0] = []byte("not a certificate")
	setServerCert(d, malformed)
	require.Nil(t, d.servedCertificateNotAfter())
	require.Equal(t, "unknown", d.servedCertificateExpiry())
}

func TestRenewACMECertificateRecordsTheResult(t *testing.T) {
	blocking := migration.QueueEntries{{MigrationStatus: api.MIGRATIONSTATUS_WAITING}}
	queueFailure := errors.New("queue failure")
	acmeFailure := errors.New("acme failure")

	tests := []struct {
		name       string
		configured bool
		run        func(t *testing.T, r renewalFixture) error
		want       api.SystemCertificateRenewalResult
		wantErr    error
	}{
		{name: "not configured", run: func(t *testing.T, r renewalFixture) error {
			t.Helper()

			done := r.start()
			r.f.wait(t)
			r.f.release <- acmeResult{}
			return requireDone(t, done)
		}, want: api.CertificateRenewalNotConfigured},
		{name: "not due", configured: true, run: func(t *testing.T, r renewalFixture) error {
			t.Helper()

			done := r.start()
			r.f.wait(t)
			r.f.release <- acmeResult{}
			return requireDone(t, done)
		}, want: api.CertificateRenewalNotDue},
		{name: "blocked before the challenge", configured: true, run: func(t *testing.T, r renewalFixture) error {
			t.Helper()

			r.q.set(blocking)
			return requireDone(t, r.start())
		}, want: api.CertificateRenewalBlockedActiveMigrations},
		{name: "queue failure before the challenge", configured: true, run: func(t *testing.T, r renewalFixture) error {
			t.Helper()

			r.q.setError(queueFailure)
			return requireDone(t, r.start())
		}, want: api.CertificateRenewalQueueCheckFailed, wantErr: queueFailure},
		{name: "acquisition failure", configured: true, run: func(t *testing.T, r renewalFixture) error {
			t.Helper()

			done := r.start()
			r.f.wait(t)
			r.f.release <- acmeResult{err: acmeFailure}
			return requireDone(t, done)
		}, want: api.CertificateRenewalCertificateUpdateFailed, wantErr: acmeFailure},
		{name: "blocked after the challenge", configured: true, run: func(t *testing.T, r renewalFixture) error {
			t.Helper()

			pair := newCertPair(t)
			done := r.start()
			r.f.wait(t)
			r.q.set(blocking)
			r.f.release <- acmeResult{cert: &pair}
			return requireDone(t, done)
		}, want: api.CertificateRenewalBlockedActiveMigrations},
		{name: "queue failure after the challenge", configured: true, run: func(t *testing.T, r renewalFixture) error {
			t.Helper()

			pair := newCertPair(t)
			done := r.start()
			r.f.wait(t)
			r.q.setError(queueFailure)
			r.f.release <- acmeResult{cert: &pair}
			return requireDone(t, done)
		}, want: api.CertificateRenewalQueueCheckFailed, wantErr: queueFailure},
		{name: "install failure", configured: true, run: func(t *testing.T, r renewalFixture) error {
			t.Helper()

			done := r.start()
			r.f.wait(t)
			r.f.release <- acmeResult{cert: &api.SystemCertificatePost{Cert: "not a certificate", Key: "not a key"}}
			return requireDone(t, done)
		}, want: api.CertificateRenewalInstallFailed},
		{name: "canceled before the install", configured: true, run: func(t *testing.T, r renewalFixture) error {
			t.Helper()

			pair := newCertPair(t)
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan error, 1)
			go func() { done <- r.d.renewACMECertificate(ctx) }()
			r.f.wait(t)
			cancel()
			r.f.release <- acmeResult{cert: &pair}
			return requireDone(t, done)
		}, want: api.CertificateRenewalInstallFailed, wantErr: context.Canceled},
		{name: "renewed", configured: true, run: func(t *testing.T, r renewalFixture) error {
			t.Helper()

			pair := newCertPair(t)
			done := r.start()
			r.f.wait(t)
			r.f.release <- acmeResult{cert: &pair}
			return requireDone(t, done)
		}, want: api.CertificateRenewalRenewed},
		{name: "canceled at the start", configured: true, run: func(t *testing.T, r renewalFixture) error {
			t.Helper()

			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			return r.d.renewACMECertificate(ctx)
		}, want: api.CertificateRenewalCertificateUpdateFailed, wantErr: context.Canceled},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := newRenewalFixture(t, tc.configured)

			// An earlier record with another result must be replaced.
			seed := api.CertificateRenewalBlockedActiveMigrations
			if tc.want == api.CertificateRenewalBlockedActiveMigrations {
				seed = api.CertificateRenewalRenewed
			}

			r.d.recordCertificateRenewalCheck(seed)
			before := time.Now().UTC().Add(-time.Second)

			err := tc.run(t, r)
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
			} else if tc.want != api.CertificateRenewalInstallFailed {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}

			check := r.d.lastCertificateRenewalCheckSnapshot()
			require.NotNil(t, check)
			require.Equal(t, tc.want, check.Result)
			require.False(t, check.CompletedAt.Before(before))
			require.Equal(t, time.UTC, check.CompletedAt.Location())
		})
	}
}

func TestRenewACMECertificatePublishesBeforeTheCertLockIsFree(t *testing.T) {
	r := newRenewalFixture(t, true)
	done := r.start()
	r.f.wait(t)

	// The next writer waits for certLock.
	gotLock := make(chan struct{})
	go func() {
		r.d.certLock.Lock()
		close(gotLock)
		r.d.certLock.Unlock()
	}()

	// The record cannot be published yet: the renewal must keep certLock until it can.
	r.d.certificateRenewalCheckMu.Lock()
	r.f.release <- acmeResult{}
	select {
	case <-gotLock:
		r.d.certificateRenewalCheckMu.Unlock()
		t.Fatal("certLock was released before the renewal check was published")
	case <-time.After(300 * time.Millisecond):
	}

	r.d.certificateRenewalCheckMu.Unlock()
	require.NoError(t, requireDone(t, done))
	select {
	case <-gotLock:
	case <-time.After(5 * time.Second):
		t.Fatal("certLock was not released")
	}

	check := r.d.lastCertificateRenewalCheckSnapshot()
	require.NotNil(t, check)
	require.Equal(t, api.CertificateRenewalNotDue, check.Result)
}

func TestSkipACMERenewalWarnsNearTheExpiry(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	old := renewalWarningClock
	renewalWarningClock = func() time.Time { return now }
	t.Cleanup(func() { renewalWarningClock = old })

	const (
		expired = skipRenewalWarning + "; served certificate has expired"
		soon    = skipRenewalWarning + "; served certificate expires within 7 days"
	)

	tests := []struct {
		name     string
		notAfter time.Time
		msg      string
	}{
		{"expired an hour ago", now.Add(-time.Hour), expired},
		{"expires now", now, expired},
		{"expires a second from now", now.Add(time.Second), soon},
		{"expires in exactly 7 days", now.Add(7 * 24 * time.Hour), soon},
		{"expires 7 days and a second from now", now.Add(7*24*time.Hour + time.Second), skipRenewalWarning},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := newRenewalFixture(t, true)
			setServerCert(r.d, certWithExpiry(t, tc.notAfter))
			r.q.set(migration.QueueEntries{{MigrationStatus: api.MIGRATIONSTATUS_WAITING}})

			skip, err := r.d.skipACMERenewal(t.Context())
			require.NoError(t, err)
			require.True(t, skip)

			warnings := logRecordsWith(t, r.logs, "WARN", tc.msg)
			require.Len(t, warnings, 1)
			require.Equal(t, tc.notAfter.Format(time.RFC3339), warnings[0].ExpiresAt)

			// One warning per skipped run, whatever its text.
			total := 0
			for _, msg := range []string{skipRenewalWarning, expired, soon} {
				total += len(logRecordsWith(t, r.logs, "WARN", msg))
			}

			require.Equal(t, 1, total)
		})
	}

	t.Run("unknown expiry", func(t *testing.T) {
		r := newRenewalFixture(t, true)
		setServerCert(r.d, &incusTLS.CertInfo{})
		r.q.set(migration.QueueEntries{{MigrationStatus: api.MIGRATIONSTATUS_WAITING}})

		skip, err := r.d.skipACMERenewal(t.Context())
		require.NoError(t, err)
		require.True(t, skip)

		warnings := logRecordsWith(t, r.logs, "WARN", skipRenewalWarning)
		require.Len(t, warnings, 1)
		require.Equal(t, "unknown", warnings[0].ExpiresAt)
	})
}

func TestSystemCertificateGet(t *testing.T) {
	d := daemonSetup(t)
	notAfter := time.Now().Add(30 * 24 * time.Hour).Truncate(time.Second).UTC()
	// The test client authenticates with the certificate of the daemon at the start: replace it afterwards.
	client, srvURL := startTestDaemon(t, d, []APIEndpoint{systemCertificateCmd}, nil)
	setServerCert(d, certWithExpiry(t, notAfter))

	read := func() (map[string]json.RawMessage, api.SystemCertificateStatus) {
		t.Helper()

		code, body := probeAPI(t, client, http.MethodGet, srvURL+"/1.0/system/certificate", nil, nil)
		require.Equal(t, http.StatusOK, code, body)

		var envelope struct {
			Metadata json.RawMessage `json:"metadata"`
		}

		require.NoError(t, json.Unmarshal([]byte(body), &envelope))
		raw := map[string]json.RawMessage{}
		require.NoError(t, json.Unmarshal(envelope.Metadata, &raw))
		var status api.SystemCertificateStatus
		require.NoError(t, json.Unmarshal(envelope.Metadata, &status))
		return raw, status
	}

	// A fresh daemon: no check yet, ACME not configured; every key is present.
	raw, status := read()
	require.Len(t, raw, 3)
	require.JSONEq(t, `null`, string(raw["last_check"]))
	require.NotNil(t, status.ExpiresAt)
	require.True(t, status.ExpiresAt.Equal(notAfter))
	require.False(t, status.ACMEConfigured)
	require.Nil(t, status.LastCheck)

	configureACME(d)
	d.recordCertificateRenewalCheck(api.CertificateRenewalBlockedActiveMigrations)
	raw, status = read()
	require.True(t, status.ACMEConfigured)
	checkKeys := map[string]json.RawMessage{}
	require.NoError(t, json.Unmarshal(raw["last_check"], &checkKeys))
	require.Len(t, checkKeys, 2)
	require.Contains(t, checkKeys, "completed_at")
	require.Contains(t, checkKeys, "result")
	require.NotNil(t, status.LastCheck)
	require.Equal(t, api.CertificateRenewalBlockedActiveMigrations, status.LastCheck.Result)

	setServerCert(d, &incusTLS.CertInfo{})
	raw, status = read()
	require.JSONEq(t, `null`, string(raw["expires_at"]))
	require.Nil(t, status.ExpiresAt)
}

func TestSystemCertificateGetDoesNotWaitForTheRenewal(t *testing.T) {
	r := newRenewalFixture(t, true)
	done := r.start()
	r.f.wait(t)

	answered := callHandler(r.d, systemCertificateGet, handlerRequest(t, http.MethodGet, "/1.0/system/certificate", nil))
	select {
	case code := <-answered:
		// A success answer has no error code.
		require.Zero(t, code)
	case <-time.After(5 * time.Second):
		t.Fatal("The certificate status waited for the renewal")
	}

	r.f.release <- acmeResult{}
	require.NoError(t, requireDone(t, done))
}
