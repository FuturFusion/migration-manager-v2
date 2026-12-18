package source

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	incusTLS "github.com/lxc/incus/v7/shared/tls"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/shared/api"
)

// rotationFixture is a TLS server that presents certificate B; A and B are issued by a private CA that the client does
// not trust by default.
type rotationFixture struct {
	url   string
	caPEM string
	certA *x509.Certificate
	certB *x509.Certificate
}

func newRotationFixture(t *testing.T) rotationFixture {
	t.Helper()

	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	addr, ok := server.Listener.Addr().(*net.TCPAddr)
	require.True(t, ok)

	now := time.Now()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	caTemplate := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "rotation test CA"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
	}

	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	require.NoError(t, err)
	caCert, err := x509.ParseCertificate(caDER)
	require.NoError(t, err)

	leaf := func(serial int64) (*x509.Certificate, *ecdsa.PrivateKey) {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		require.NoError(t, err)

		template := &x509.Certificate{
			SerialNumber: big.NewInt(serial),
			Subject:      pkix.Name{CommonName: "vcenter.test"},
			NotBefore:    now.Add(-time.Hour),
			NotAfter:     now.Add(24 * time.Hour),
			KeyUsage:     x509.KeyUsageDigitalSignature,
			ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
			IPAddresses:  []net.IP{addr.IP},
		}

		der, err := x509.CreateCertificate(rand.Reader, template, caCert, &key.PublicKey, caKey)
		require.NoError(t, err)
		cert, err := x509.ParseCertificate(der)
		require.NoError(t, err)

		return cert, key
	}

	certA, _ := leaf(2)
	certB, keyB := leaf(3)

	server.TLS = &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{{Certificate: [][]byte{certB.Raw}, PrivateKey: keyB, Leaf: certB}},
	}

	server.StartTLS()
	t.Cleanup(server.Close)

	return rotationFixture{
		url:   server.URL,
		caPEM: string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})),
		certA: certA,
		certB: certB,
	}
}

func TestVMwareDoBasicConnectivityCheckKeepsTheApprovedCertificate(t *testing.T) {
	f := newRotationFixture(t)
	fingerprintA := incusTLS.CertFingerprint(f.certA)
	fingerprintB := incusTLS.CertFingerprint(f.certB)

	cases := []struct {
		name        string
		fingerprint string
		cas         []string
		stored      []byte
		wantStatus  api.ExternalConnectivityStatus
		wantCert    bool
		wantStored  []byte
	}{
		{name: "approved rotation replaces the older certificate", fingerprint: fingerprintB, stored: f.certA.Raw, wantStatus: api.EXTERNALCONNECTIVITYSTATUS_OK, wantCert: true, wantStored: f.certB.Raw},
		{name: "approved certificate with none stored", fingerprint: fingerprintB, wantStatus: api.EXTERNALCONNECTIVITYSTATUS_OK, wantCert: true, wantStored: f.certB.Raw},
		{name: "CA-valid server keeps the stored certificate", cas: []string{f.caPEM}, stored: f.certA.Raw, wantStatus: api.EXTERNALCONNECTIVITYSTATUS_OK, wantStored: f.certA.Raw},
		{name: "unapproved certificate keeps the stored one", fingerprint: fingerprintA, stored: f.certA.Raw, wantStatus: api.EXTERNALCONNECTIVITYSTATUS_TLS_CONFIRM_FINGERPRINT, wantCert: true, wantStored: f.certA.Raw},
		{name: "unapproved certificate is recorded when none is stored", fingerprint: fingerprintA, wantStatus: api.EXTERNALCONNECTIVITYSTATUS_TLS_CONFIRM_FINGERPRINT, wantCert: true, wantStored: f.certB.Raw},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := &InternalVMwareSource{
				InternalVMwareSourceSpecific: InternalVMwareSourceSpecific{
					VMwareProperties: api.VMwareProperties{
						Endpoint:                            f.url,
						TrustedServerCertificateFingerprint: tc.fingerprint,
						TrustedServerCACertificates:         tc.cas,
						ServerCertificate:                   tc.stored,
					},
				},
			}

			status, cert := s.DoBasicConnectivityCheck()
			require.Equal(t, tc.wantStatus, status)
			require.Equal(t, tc.wantCert, cert != nil)
			if tc.wantCert {
				require.Equal(t, f.certB.Raw, cert.Raw)
			}

			require.Equal(t, tc.wantStored, s.ServerCertificate)
		})
	}
}
