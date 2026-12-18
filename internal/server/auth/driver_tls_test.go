package auth

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	incusAPI "github.com/lxc/incus/v7/shared/api"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/server/request"
)

func TestTLSMetricsCertificate(t *testing.T) {
	authorizer, err := LoadAuthorizer(context.Background(), DriverTLS, newTestLogger(), nil, WithMetricsCertificateFingerprints([]string{"aabb"}))
	require.NoError(t, err)

	requestWithCertificate := func() *http.Request {
		r := httptest.NewRequest(http.MethodGet, "/1.0/metrics", nil)
		ctx := context.WithValue(r.Context(), request.CtxUsername, "aabb")
		ctx = context.WithValue(ctx, request.CtxProtocol, "tls")
		return r.WithContext(ctx)
	}

	err = authorizer.CheckPermission(context.Background(), requestWithCertificate(), ObjectServer(), EntitlementCanViewMetrics)
	require.NoError(t, err)

	err = authorizer.CheckPermission(context.Background(), requestWithCertificate(), ObjectServer(), EntitlementCanView)
	require.Error(t, err)
}

func TestWorkerEntitlements(t *testing.T) {
	for _, driver := range []string{DriverTLS, DriverOpenFGA} {
		t.Run(driver, func(t *testing.T) {
			tlsAuthorizer, err := LoadAuthorizer(context.Background(), DriverTLS, newTestLogger(), nil)
			require.NoError(t, err)

			authorizer := tlsAuthorizer
			if driver == DriverOpenFGA {
				// TLS delegation needs no OpenFGA client or connection goroutine.
				shutdownCtx, shutdownCancel := context.WithCancel(context.Background())
				fga := &FGA{
					tls:            tlsAuthorizer.(*TLS),
					shutdownCtx:    shutdownCtx,
					shutdownCancel: shutdownCancel,
				}

				require.NoError(t, fga.init(DriverOpenFGA, newTestLogger()))
				authorizer = fga
			}

			t.Cleanup(func() {
				require.NoError(t, authorizer.StopService(context.Background()))
			})

			tests := []struct {
				entitlement Entitlement
				allowed     bool
			}{
				{EntitlementCanView, true},
				{EntitlementCanEdit, true},
				{EntitlementCanCreate, false},
				{EntitlementCanDelete, false},
				{EntitlementCanViewMetrics, false},
				{Entitlement("unknown"), false},
			}

			for _, tt := range tests {
				t.Run(string(tt.entitlement), func(t *testing.T) {
					r := httptest.NewRequest(http.MethodGet, "/1.0/artifacts", nil)
					ctx := context.WithValue(r.Context(), request.CtxUsername, WorkerUsername)
					ctx = context.WithValue(ctx, request.CtxProtocol, incusAPI.AuthenticationMethodTLS)
					r = r.WithContext(ctx)

					err := authorizer.CheckPermission(t.Context(), r, ObjectServer(), tt.entitlement)
					if tt.allowed {
						require.NoError(t, err)
					} else {
						require.Error(t, err)
						require.True(t, incusAPI.StatusErrorCheck(err, http.StatusForbidden), "expected HTTP 403, got %v", err)
					}
				})
			}
		})
	}
}

func newTestLogger() *slog.Logger {
	return slog.Default()
}
