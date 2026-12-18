package api

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"strings"
	"testing"
	"time"

	incusTLS "github.com/lxc/incus/v7/shared/tls"
	"github.com/stretchr/testify/require"
	zitadeloidc "github.com/zitadel/oidc/v3/pkg/oidc"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/target"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// oidcTestCertificate returns a new self-signed certificate.
func oidcTestCertificate(t *testing.T) *x509.Certificate {
	t.Helper()

	certPEM, _, err := incusTLS.GenerateMemCert(false, true)
	require.NoError(t, err)

	block, _ := pem.Decode(certPEM)
	require.NotNil(t, block)

	cert, err := x509.ParseCertificate(block.Bytes)
	require.NoError(t, err)

	return cert
}

// oidcTestEndpoint returns an endpoint factory whose target always connects, the number of times it was used, and the
// last target that it was given.
func oidcTestEndpoint() (func(api.Target) (migration.TargetEndpoint, error), *int, *api.Target) {
	calls := 0
	var seen api.Target
	endpoint := &target.TargetMock{
		ConnectFunc: func(ctx context.Context) error { return nil },
		DoBasicConnectivityCheckFunc: func() (api.ExternalConnectivityStatus, *x509.Certificate) {
			return api.EXTERNALCONNECTIVITYSTATUS_OK, nil
		},
		IsWaitingForOIDCTokensFunc: func() bool { return false },
		DisconnectFunc:             func(ctx context.Context) error { return nil },
		TimeoutFunc:                func() time.Duration { return time.Second },
	}

	return func(t api.Target) (migration.TargetEndpoint, error) {
		calls++
		seen = t
		return endpoint, nil
	}, &calls, &seen
}

// oidcTestProperties returns the properties of an OIDC test target.
func oidcTestProperties(t *testing.T, change func(map[string]any)) json.RawMessage {
	t.Helper()

	properties := map[string]any{
		"endpoint":           "https://incus.example.test:8443",
		"connection_timeout": "10m",
		"tls_client_cert":    "client-cert",
		"tls_client_key":     "client-key",
	}

	if change != nil {
		change(properties)
	}

	data, err := json.Marshal(properties)
	require.NoError(t, err)

	return data
}

// oidcTestTarget creates the target "foo" with properties and returns it as stored.
func oidcTestTarget(t *testing.T, d *Daemon, properties json.RawMessage) *migration.Target {
	t.Helper()

	endpointFunc, _, _ := oidcTestEndpoint()
	_, err := d.target.Create(t.Context(), migration.Target{Name: "foo", TargetType: api.TARGETTYPE_INCUS, Properties: properties, EndpointFunc: endpointFunc})
	require.NoError(t, err)

	tgt, err := d.target.GetByName(t.Context(), "foo")
	require.NoError(t, err)

	return tgt
}

// oidcTestUpdate changes the stored properties of the target "foo".
func oidcTestUpdate(t *testing.T, d *Daemon, change func(map[string]any)) {
	t.Helper()

	tgt, err := d.target.GetByName(t.Context(), "foo")
	require.NoError(t, err)

	properties := map[string]any{}
	require.NoError(t, json.Unmarshal(tgt.Properties, &properties))
	change(properties)
	tgt.Properties, err = json.Marshal(properties)
	require.NoError(t, err)
	require.NoError(t, d.target.Update(t.Context(), "foo", tgt))
}

func TestOIDCLoginBindingFields(t *testing.T) {
	d := daemonSetup(t)
	cert := oidcTestCertificate(t)
	tgt := oidcTestTarget(t, d, oidcTestProperties(t, func(p map[string]any) {
		p["trusted_server_certificate"] = cert.Raw
		p["trusted_server_certificate_fingerprint"] = incusTLS.CertFingerprint(cert)
	}))

	binding, err := newOIDCLoginBinding(tgt, effectiveOIDCTrustedServerCertificate(tgt))
	require.NoError(t, err)
	require.Equal(t, oidcLoginBinding{
		targetID:                            tgt.ID,
		endpoint:                            "https://incus.example.test:8443",
		trustedServerCertificateFingerprint: incusTLS.CertFingerprint(cert),
		tlsClientCert:                       "client-cert",
		tlsClientKey:                        "client-key",
	}, binding)

	_, err = newOIDCLoginBinding(&migration.Target{Name: "bad", TargetType: api.TARGETTYPE_INCUS, Properties: json.RawMessage(`{`)}, nil)
	require.Error(t, err)
}

func TestEffectiveOIDCTrustedServerCertificate(t *testing.T) {
	cert := oidcTestCertificate(t)
	fingerprint := incusTLS.CertFingerprint(cert)
	spaced := strings.ToUpper(fingerprint[:2]) + ":" + strings.ToUpper(fingerprint[2:])

	tests := []struct {
		name        string
		certificate []byte
		fingerprint string
		want        *x509.Certificate
	}{
		{"No certificate", nil, fingerprint, nil},
		{"Malformed certificate", []byte("not a certificate"), fingerprint, nil},
		{"Trusted", cert.Raw, fingerprint, cert},
		{"Trusted, other spelling", cert.Raw, spaced, cert},
		{"Not trusted", cert.Raw, "", nil},
		{"Fingerprint with spaces", cert.Raw, " " + fingerprint + " ", nil},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			properties, err := json.Marshal(map[string]any{"trusted_server_certificate": tc.certificate, "trusted_server_certificate_fingerprint": tc.fingerprint})
			require.NoError(t, err)

			got := effectiveOIDCTrustedServerCertificate(&migration.Target{TargetType: api.TARGETTYPE_INCUS, Properties: properties})
			if tc.want == nil {
				require.Nil(t, got)
				return
			}

			require.NotNil(t, got)
			require.True(t, got.Equal(tc.want))
		})
	}
}

func TestCompleteOIDCTargetLogin(t *testing.T) {
	certA := oidcTestCertificate(t)
	certB := oidcTestCertificate(t)
	trustA := func(p map[string]any) {
		p["trusted_server_certificate"] = certA.Raw
		p["trusted_server_certificate_fingerprint"] = incusTLS.CertFingerprint(certA)
	}

	tests := []struct {
		name    string
		initial func(map[string]any)
		change  func(t *testing.T, d *Daemon)
		stored  bool
		wantErr bool
	}{
		{name: "Unchanged", change: func(*testing.T, *Daemon) {}, stored: true},
		{name: "Unchanged, trusted certificate", initial: trustA, change: func(*testing.T, *Daemon) {}, stored: true},
		{name: "Endpoint changed", change: func(t *testing.T, d *Daemon) {
			t.Helper()

			oidcTestUpdate(t, d, func(p map[string]any) { p["endpoint"] = "https://other.example.test:8443" })
		}},
		{name: "Client certificate changed", change: func(t *testing.T, d *Daemon) {
			t.Helper()

			oidcTestUpdate(t, d, func(p map[string]any) { p["tls_client_cert"] = "other-cert" })
		}},
		{name: "Client key changed", change: func(t *testing.T, d *Daemon) {
			t.Helper()

			oidcTestUpdate(t, d, func(p map[string]any) { p["tls_client_key"] = "other-key" })
		}},
		{name: "Trust changed to another certificate", initial: trustA, change: func(t *testing.T, d *Daemon) {
			t.Helper()

			oidcTestUpdate(t, d, func(p map[string]any) {
				p["trusted_server_certificate"] = certB.Raw
				p["trusted_server_certificate_fingerprint"] = incusTLS.CertFingerprint(certB)
			})
		}},
		{name: "Trust removed", initial: trustA, change: func(t *testing.T, d *Daemon) {
			t.Helper()

			oidcTestUpdate(t, d, func(p map[string]any) { p["trusted_server_certificate_fingerprint"] = "" })
		}},
		{name: "Trust added", change: func(t *testing.T, d *Daemon) {
			t.Helper()

			oidcTestUpdate(t, d, trustA)
		}},
		{name: "Same trust, other fingerprint spelling", initial: trustA, change: func(t *testing.T, d *Daemon) {
			t.Helper()

			oidcTestUpdate(t, d, func(p map[string]any) {
				p["trusted_server_certificate_fingerprint"] = strings.ToUpper(incusTLS.CertFingerprint(certA))
			})
		}, stored: true},
		{name: "Untrusted certificate changed", change: func(t *testing.T, d *Daemon) {
			t.Helper()

			oidcTestUpdate(t, d, func(p map[string]any) { p["trusted_server_certificate"] = certB.Raw })
		}, stored: true},
		{name: "Unrelated property changed", change: func(t *testing.T, d *Daemon) {
			t.Helper()

			oidcTestUpdate(t, d, func(p map[string]any) { p["import_limit"] = 7 })
		}, stored: true},
		{name: "Same values, other JSON layout", change: func(t *testing.T, d *Daemon) {
			t.Helper()

			tgt, err := d.target.GetByName(t.Context(), "foo")
			require.NoError(t, err)

			properties := map[string]any{}
			require.NoError(t, json.Unmarshal(tgt.Properties, &properties))
			tgt.Properties, err = json.MarshalIndent(properties, "", "  ")
			require.NoError(t, err)
			require.NoError(t, d.target.Update(t.Context(), "foo", tgt))
		}, stored: true},
		{name: "Name taken by another target", change: func(t *testing.T, d *Daemon) {
			t.Helper()

			original, err := d.target.GetByName(t.Context(), "foo")
			require.NoError(t, err)
			original.Name = "foo-old"
			require.NoError(t, d.target.Update(t.Context(), "foo", original))
			replacement := oidcTestTarget(t, d, oidcTestProperties(t, nil))
			require.NotEqual(t, original.ID, replacement.ID)
		}},
		{name: "Target deleted", change: func(t *testing.T, d *Daemon) {
			t.Helper()

			require.NoError(t, d.target.DeleteByName(t.Context(), "foo"))
		}, wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			d := daemonSetup(t)
			started := oidcTestTarget(t, d, oidcTestProperties(t, tc.initial))
			binding, err := newOIDCLoginBinding(started, effectiveOIDCTrustedServerCertificate(started))
			require.NoError(t, err)

			tc.change(t, d)
			before, _ := d.target.GetByName(t.Context(), "foo")

			endpointFunc, calls, seen := oidcTestEndpoint()
			tokens := &zitadeloidc.Tokens[*zitadeloidc.IDTokenClaims]{IDToken: "login-id-token"}
			err = completeOIDCTargetLogin(t.Context(), d, "foo", binding, api.EXTERNALCONNECTIVITYSTATUS_OK, tokens, endpointFunc)
			if tc.wantErr {
				require.Error(t, err)
				require.Zero(t, *calls)
				return
			}

			require.NoError(t, err)
			after, err := d.target.GetByName(t.Context(), "foo")
			require.NoError(t, err)

			var properties api.IncusProperties
			require.NoError(t, json.Unmarshal(after.Properties, &properties))
			if !tc.stored {
				// The login result is dropped before any token is set or sent.
				require.Zero(t, *calls)
				require.Nil(t, properties.OIDCTokens)
				require.Equal(t, string(before.Properties), string(after.Properties))
				return
			}

			require.Positive(t, *calls)

			// The connectivity check ran with the tokens of the login.
			var checked api.IncusProperties
			require.NoError(t, json.Unmarshal(seen.Properties, &checked))
			require.NotNil(t, checked.OIDCTokens)
			require.Equal(t, "login-id-token", checked.OIDCTokens.IDToken)

			require.NotNil(t, properties.OIDCTokens)
			require.Equal(t, "login-id-token", properties.OIDCTokens.IDToken)
			require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_OK, properties.ConnectivityStatus)
			if tc.name == "Unrelated property changed" {
				require.Equal(t, 7, properties.ImportLimit)
			}
		})
	}
}
