package auth

import (
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	incusAPI "github.com/lxc/incus/v7/shared/api"
	"github.com/openfga/go-sdk/client"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/server/request"
)

func TestFGARequestURLSanitized(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"allowed":true}`))
	}))
	defer server.Close()
	storeID := "01ARZ3NDEKTSV4RRFFQ69G5FAV"
	fgaClient, err := client.NewSdkClient(&client.ClientConfiguration{ApiUrl: server.URL, StoreId: storeID})
	require.NoError(t, err)
	f := &FGA{online: true, client: fgaClient}

	var output bytes.Buffer
	oldLogger := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&output, &slog.HandlerOptions{Level: slog.LevelDebug})))
	defer slog.SetDefault(oldLogger)

	req := httptest.NewRequest(http.MethodGet, "/1.0/instances?secret=openfga-canary&keep=value", nil)
	ctx := context.WithValue(req.Context(), request.CtxUsername, "alice")
	ctx = context.WithValue(ctx, request.CtxProtocol, incusAPI.AuthenticationMethodOIDC)
	req = req.WithContext(ctx)
	err = f.CheckPermission(t.Context(), req, ObjectServer(), EntitlementCanView)
	require.NoError(t, err)
	require.Contains(t, output.String(), "Checking OpenFGA relation")
	require.Contains(t, output.String(), "/1.0/instances?keep=value&secret=%5Bredacted%5D")
	require.NotContains(t, output.String(), "openfga-canary")
	require.Equal(t, "secret=openfga-canary&keep=value", req.URL.RawQuery)
}
