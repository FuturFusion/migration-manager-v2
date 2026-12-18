package auth

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	incusAPI "github.com/lxc/incus/v7/shared/api"
	"github.com/openfga/go-sdk/client"
	"github.com/openfga/go-sdk/credentials"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/server/request"
)

func TestOpenFGAUsernames(t *testing.T) {
	var mu sync.Mutex
	var checkedUsers []string
	requests := 0
	answer := `{"allowed": true}`
	status := http.StatusOK
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		requests++
		mu.Unlock()

		if r.Method != http.MethodPost || !strings.HasSuffix(r.URL.Path, "/check") {
			http.NotFound(w, r)
			return
		}

		var body struct {
			TupleKey struct {
				User string `json:"user"`
			} `json:"tuple_key"`
		}

		err := json.NewDecoder(r.Body).Decode(&body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		mu.Lock()
		checkedUsers = append(checkedUsers, body.TupleKey.User)
		reply, code := answer, status
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_, _ = w.Write([]byte(reply))
	}))
	t.Cleanup(srv.Close)

	fgaClient, err := client.NewSdkClient(&client.ClientConfiguration{
		ApiUrl:  srv.URL,
		StoreId: "01ARZ3NDEKTSV4RRFFQ69G5FAV",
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

	// Names that could alias another user object, the wildcard and the empty name are refused before OpenFGA.
	for _, username := range []string{"a%2Fb", "a%2fb", "a%25b", "a%b", "%", "%/", "*", ""} {
		err := fga.CheckPermission(context.Background(), oidcRequest(username), ObjectServer(), EntitlementCanView)
		require.Error(t, err, username)
		require.True(t, incusAPI.StatusErrorCheck(err, http.StatusForbidden), "%q: %v", username, err)
	}

	// The name check comes before the online check: an offline OpenFGA gives the same refusal.
	fga.online = false
	for _, username := range []string{"a%2Fb", "*", ""} {
		err := fga.CheckPermission(context.Background(), oidcRequest(username), ObjectServer(), EntitlementCanView)
		require.ErrorContains(t, err, "OIDC usernames", username)
		require.True(t, incusAPI.StatusErrorCheck(err, http.StatusForbidden), "%q: %v", username, err)
	}

	fga.online = true

	mu.Lock()
	require.Empty(t, checkedUsers)
	require.Equal(t, 0, requests)
	mu.Unlock()

	// Other names keep their user object.
	for username, object := range map[string]string{"alice@example.com": "user:alice@example.com", "a/b": "user:a%2Fb", "a*b": "user:a*b"} {
		mu.Lock()
		checkedUsers = nil
		mu.Unlock()

		require.NoError(t, fga.CheckPermission(context.Background(), oidcRequest(username), ObjectServer(), EntitlementCanView), username)
		mu.Lock()
		require.Equal(t, []string{object}, checkedUsers, username)
		mu.Unlock()
	}

	// OpenFGA decides for an allowed name: a denial and a backend error refuse the request.
	mu.Lock()
	answer = `{"allowed": false}`
	mu.Unlock()
	err = fga.CheckPermission(context.Background(), oidcRequest("alice@example.com"), ObjectServer(), EntitlementCanView)
	require.True(t, incusAPI.StatusErrorCheck(err, http.StatusForbidden), "%v", err)

	mu.Lock()
	answer = `{"code": "internal_error", "message": "failure"}`
	status = http.StatusInternalServerError
	mu.Unlock()
	err = fga.CheckPermission(context.Background(), oidcRequest("alice@example.com"), ObjectServer(), EntitlementCanView)
	require.Error(t, err)
}
