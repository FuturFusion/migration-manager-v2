package auth

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	incusAPI "github.com/lxc/incus/v7/shared/api"
	"github.com/openfga/go-sdk/client"
	"github.com/openfga/go-sdk/credentials"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/server/request"
)

func TestOpenFGACheckPermissionConcurrentRequests(t *testing.T) {
	const storeID = "01ARZ3NDEKTSV4RRFFQ69G5FAV"
	firstStarted := make(chan struct{})
	secondStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	var releaseOnce sync.Once
	release := func() {
		releaseOnce.Do(func() { close(releaseFirst) })
	}

	var checks atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/stores/"+storeID+"/check" {
			http.NotFound(w, r)
			return
		}

		switch checks.Add(1) {
		case 1:
			close(firstStarted)
			select {
			case <-releaseFirst:
			case <-r.Context().Done():
				return
			}

		case 2:
			close(secondStarted)
		}

		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"allowed": true}`))
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(release)

	fgaClient, err := client.NewSdkClient(&client.ClientConfiguration{
		ApiUrl:  srv.URL,
		StoreId: storeID,
		Credentials: &credentials.Credentials{
			Method: credentials.CredentialsMethodApiToken,
			Config: &credentials.Config{ApiToken: "token"},
		},
	})
	require.NoError(t, err)

	tlsAuthorizer, err := LoadAuthorizer(context.Background(), DriverTLS, newTestLogger(), nil)
	require.NoError(t, err)
	fga := &FGA{tls: tlsAuthorizer.(*TLS), client: fgaClient, online: true}
	require.NoError(t, fga.init(DriverOpenFGA, newTestLogger()))

	oidcRequest := func(username string) *http.Request {
		r := httptest.NewRequest(http.MethodGet, "/1.0", nil)
		ctx := context.WithValue(r.Context(), request.CtxUsername, username)
		ctx = context.WithValue(ctx, request.CtxProtocol, incusAPI.AuthenticationMethodOIDC)
		return r.WithContext(ctx)
	}

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	firstDone := make(chan error, 1)
	go func() {
		firstDone <- fga.CheckPermission(ctx, oidcRequest("alice"), ObjectServer(), EntitlementCanView)
	}()

	select {
	case <-firstStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("first check did not reach OpenFGA")
	}

	secondDone := make(chan error, 1)
	go func() {
		secondDone <- fga.CheckPermission(ctx, oidcRequest("bob"), ObjectServer(), EntitlementCanView)
	}()

	select {
	case <-secondStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("second check did not reach OpenFGA while the first was blocked")
	}

	select {
	case err := <-secondDone:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("second check did not finish while the first was blocked")
	}

	select {
	case err := <-firstDone:
		t.Fatalf("first check finished before it was released: %v", err)
	default:
	}

	release()
	select {
	case err := <-firstDone:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("first check did not finish after it was released")
	}
}
