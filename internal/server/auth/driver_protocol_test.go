package auth

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	incusAPI "github.com/lxc/incus/v7/shared/api"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/server/request"
)

func TestTLSProtocolAuthorization(t *testing.T) {
	authorizer, err := LoadAuthorizer(t.Context(), DriverTLS, newTestLogger(), []string{"AA:BB"})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, authorizer.StopService(context.Background()))
	})

	tests := []struct {
		name        string
		protocol    string
		username    string
		entitlement Entitlement
		allowed     bool
	}{
		{"oidc can_view", "oidc", "aabb", EntitlementCanView, false},
		{"oidc can_edit", "oidc", "aabb", EntitlementCanEdit, false},
		{"oidc can_create", "oidc", "aabb", EntitlementCanCreate, false},
		{"oidc can_delete", "oidc", "aabb", EntitlementCanDelete, false},
		{"oidc can_view_metrics", "oidc", "aabb", EntitlementCanViewMetrics, false},
		{"empty protocol", "", "aabb", EntitlementCanView, false},
		{"unknown protocol", "foo", WorkerUsername, EntitlementCanView, false},
		{"unix", "unix", "untrusted", EntitlementCanDelete, true},
		{"trusted TLS", incusAPI.AuthenticationMethodTLS, "aabb", EntitlementCanDelete, true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, "/1.0", nil)
			ctx := context.WithValue(r.Context(), request.CtxUsername, tc.username)
			ctx = context.WithValue(ctx, request.CtxProtocol, tc.protocol)

			err := authorizer.CheckPermission(t.Context(), r.WithContext(ctx), ObjectServer(), tc.entitlement)
			if tc.allowed {
				require.NoError(t, err)
				return
			}

			require.Error(t, err)
			require.True(t, incusAPI.StatusErrorCheck(err, http.StatusForbidden), "expected HTTP 403, got %v", err)
			if tc.protocol == "oidc" {
				require.ErrorContains(t, err, "OIDC users need the OpenFGA authorization driver; configure OpenFGA")
			} else {
				require.ErrorContains(t, err, "Authentication protocol")
			}
		})
	}
}

func TestOpenFGAProtocolAuthorization(t *testing.T) {
	tlsAuthorizer, err := LoadAuthorizer(t.Context(), DriverTLS, newTestLogger(), []string{"AA:BB"})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, tlsAuthorizer.StopService(context.Background()))
	})

	tests := []struct {
		name        string
		protocol    string
		username    string
		entitlement Entitlement
		online      bool
		wantError   string
	}{
		{"unknown protocol", "foo", "aabb", EntitlementCanView, true, "Authentication protocol"},
		{"empty protocol", "", "aabb", EntitlementCanView, true, "Authentication protocol"},
		{"unknown protocol offline", "foo", "aabb", EntitlementCanView, false, "Authentication protocol"},
		{"empty protocol offline", "", "aabb", EntitlementCanView, false, "Authentication protocol"},
		{"unix", "unix", "untrusted", EntitlementCanDelete, false, ""},
		{"trusted TLS", incusAPI.AuthenticationMethodTLS, "aabb", EntitlementCanDelete, false, ""},
		{"untrusted TLS", incusAPI.AuthenticationMethodTLS, "untrusted", EntitlementCanView, true, "Client certificate not found"},
		{"oidc offline", "oidc", "aabb", EntitlementCanView, false, "The authorization server is currently offline"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// Keep the client nil so an unexpected OpenFGA call fails the test.
			authorizer := &FGA{
				tls:    tlsAuthorizer.(*TLS),
				online: tc.online,
			}

			require.NoError(t, authorizer.init(DriverOpenFGA, newTestLogger()))

			r := httptest.NewRequest(http.MethodGet, "/1.0", nil)
			ctx := context.WithValue(r.Context(), request.CtxUsername, tc.username)
			ctx = context.WithValue(ctx, request.CtxProtocol, tc.protocol)

			err := authorizer.CheckPermission(t.Context(), r.WithContext(ctx), ObjectServer(), tc.entitlement)
			if tc.wantError == "" {
				require.NoError(t, err)
				return
			}

			require.Error(t, err)
			require.True(t, incusAPI.StatusErrorCheck(err, http.StatusForbidden), "expected HTTP 403, got %v", err)
			require.ErrorContains(t, err, tc.wantError)
		})
	}
}
