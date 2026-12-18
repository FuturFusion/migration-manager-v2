package oidc

import (
	"bytes"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-jose/go-jose/v4"
	"github.com/stretchr/testify/require"
)

// testIssuer is a fake OIDC issuer: it answers discovery and serves the key set of the tokens that it signs. It counts
// every request, so that a test can prove that no request reached it.
type testIssuer struct {
	url      string
	requests atomic.Int64
	signer   jose.Signer
}

func newTestIssuer(t *testing.T) *testIssuer {
	t.Helper()

	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	signer, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.RS256, Key: key}, (&jose.SignerOptions{}).WithType("JWT").WithHeader("kid", "test-key"))
	require.NoError(t, err)

	keySet := jose.JSONWebKeySet{Keys: []jose.JSONWebKey{{Key: &key.PublicKey, KeyID: "test-key", Algorithm: string(jose.RS256), Use: "sig"}}}
	issuer := &testIssuer{signer: signer}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		issuer.requests.Add(1)
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/.well-known/openid-configuration":
			_, _ = fmt.Fprintf(w, `{"issuer": %q, "authorization_endpoint": %q, "token_endpoint": %q, "jwks_uri": %q}`, issuer.url, issuer.url+"/authorize", issuer.url+"/token", issuer.url+"/keys")
		case "/keys":
			_ = json.NewEncoder(w).Encode(keySet)
		default:
			http.NotFound(w, r)
		}
	}))

	t.Cleanup(srv.Close)
	issuer.url = srv.URL

	return issuer
}

// token returns a signed access token of the issuer for the subject "user-1" with the given extra claims.
func (i *testIssuer) token(t *testing.T, claims map[string]any) string {
	t.Helper()

	payload := map[string]any{"iss": i.url, "sub": "user-1", "iat": time.Now().Unix(), "exp": time.Now().Add(time.Hour).Unix()}
	for name, value := range claims {
		payload[name] = value
	}

	data, err := json.Marshal(payload)
	require.NoError(t, err)

	signed, err := i.signer.Sign(data)
	require.NoError(t, err)

	token, err := signed.CompactSerialize()
	require.NoError(t, err)

	return token
}

func TestVerifyAccessTokenRequiresAudience(t *testing.T) {
	issuer := newTestIssuer(t)
	token := issuer.token(t, map[string]any{"aud": []string{"test-client"}})

	verifier := &Verifier{issuer: issuer.url, clientID: "test-client"}
	claims, err := verifier.VerifyAccessToken(t.Context(), token)
	require.ErrorIs(t, err, errNoAudience)
	require.EqualError(t, err, "OIDC requires a configured audience")
	require.Nil(t, claims)
	require.Zero(t, issuer.requests.Load(), "no discovery or key request without an audience")
}

func TestAuthRequiresAudience(t *testing.T) {
	tests := []struct {
		name    string
		prepare func(r *http.Request, token string)
	}{
		{"bearer token", func(r *http.Request, token string) { r.Header.Set("Authorization", "Bearer "+token) }},
		{"bearer token and refresh cookie", func(r *http.Request, token string) {
			r.Header.Set("Authorization", "Bearer "+token)
			r.AddCookie(&http.Cookie{Name: "oidc_refresh", Value: "refresh-token"})
		}},
		{"access and refresh cookies", func(r *http.Request, token string) {
			r.AddCookie(&http.Cookie{Name: "oidc_access", Value: token})
			r.AddCookie(&http.Cookie{Name: "oidc_refresh", Value: "refresh-token"})
		}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			issuer := newTestIssuer(t)
			token := issuer.token(t, map[string]any{"aud": []string{"test-client"}})
			request := httptest.NewRequest(http.MethodGet, "https://example.test/1.0", nil)
			tc.prepare(request, token)

			recorder := httptest.NewRecorder()
			verifier := &Verifier{issuer: issuer.url, clientID: "test-client", cookieKey: make([]byte, 16)}
			username, err := verifier.Auth(t.Context(), recorder, request)
			require.ErrorIs(t, err, errNoAudience)
			require.EqualError(t, err, "Failed to authenticate: OIDC requires a configured audience")

			var authErr *AuthError
			require.ErrorAs(t, err, &authErr)
			require.Empty(t, username)
			require.Zero(t, issuer.requests.Load(), "no discovery, key or refresh request without an audience")
			require.Empty(t, recorder.Result().Cookies())
		})
	}
}

func TestVerifyAccessTokenAudience(t *testing.T) {
	issuer := newTestIssuer(t)

	tests := []struct {
		name   string
		claims map[string]any
		accept bool
	}{
		{"only the audience", map[string]any{"aud": []string{"mm-api"}}, true},
		{"audience as a string", map[string]any{"aud": "mm-api"}, true},
		{"audience among others", map[string]any{"aud": []string{"other-api", "mm-api"}}, true},
		{"audience first among others", map[string]any{"aud": []string{"mm-api", "other-api"}}, true},
		{"no audience", map[string]any{}, false},
		{"other audience", map[string]any{"aud": []string{"other-api"}}, false},
		{"part of the audience", map[string]any{"aud": []string{"mm-ap"}}, false},
		{"other audience for this client", map[string]any{"aud": []string{"other-api"}, "azp": "test-client", "client_id": "test-client"}, false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			verifier := &Verifier{issuer: issuer.url, clientID: "test-client", audience: "mm-api"}
			claims, err := verifier.VerifyAccessToken(t.Context(), issuer.token(t, tc.claims))
			if !tc.accept {
				require.EqualError(t, err, "Provided OIDC token doesn't allow the configured audience")
				require.Nil(t, claims)
				return
			}

			require.NoError(t, err)
			require.Equal(t, "user-1", claims.Subject)
		})
	}
}

func TestAuthAcceptsConfiguredAudience(t *testing.T) {
	issuer := newTestIssuer(t)
	request := httptest.NewRequest(http.MethodGet, "https://example.test/1.0", nil)
	request.Header.Set("Authorization", "Bearer "+issuer.token(t, map[string]any{"aud": []string{"mm-api"}}))

	verifier := &Verifier{issuer: issuer.url, clientID: "test-client", audience: "mm-api", cookieKey: make([]byte, 16)}
	username, err := verifier.Auth(t.Context(), httptest.NewRecorder(), request)
	require.NoError(t, err)
	require.Equal(t, "user-1", username)
}

func TestNewVerifierAudienceWarning(t *testing.T) {
	issuer := newTestIssuer(t)

	tests := []struct {
		name     string
		audience string
		warn     bool
	}{
		{"without audience", "", true},
		{"with audience", "mm-api", false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			previous := slog.Default()
			slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
			t.Cleanup(func() { slog.SetDefault(previous) })

			verifier, err := NewVerifier(issuer.url, "test-client", "", tc.audience, "")
			require.NoError(t, err)
			require.NotNil(t, verifier)

			warned := bytes.Contains(buf.Bytes(), []byte(`level=WARN msg="OIDC is configured without an audience`))
			require.Equal(t, tc.warn, warned)
		})
	}

	verifier, err := NewVerifier("", "test-client", "", "", "")
	require.NoError(t, err)
	require.Nil(t, verifier)
}
