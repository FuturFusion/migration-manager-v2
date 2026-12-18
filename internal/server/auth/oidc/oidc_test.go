package oidc

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestSetTokenCookies(t *testing.T) {
	tests := []struct {
		name         string
		accessToken  string
		refreshToken string
		idToken      string
		want         map[string]string
	}{
		{
			name:         "access refresh and id",
			accessToken:  "access-token",
			refreshToken: "refresh-token",
			idToken:      "id-token",
			want: map[string]string{
				"oidc_access":  "access-token",
				"oidc_refresh": "refresh-token",
				"oidc_id":      "id-token",
			},
		},
		{
			name:        "access only",
			accessToken: "access-token",
			want:        map[string]string{"oidc_access": "access-token"},
		},
		{
			name:         "access and refresh",
			accessToken:  "access-token",
			refreshToken: "refresh-token",
			want: map[string]string{
				"oidc_access":  "access-token",
				"oidc_refresh": "refresh-token",
			},
		},
		{
			name:        "access and id",
			accessToken: "access-token",
			idToken:     "id-token",
			want: map[string]string{
				"oidc_access": "access-token",
				"oidc_id":     "id-token",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			setTokenCookies(recorder, tt.accessToken, tt.refreshToken, tt.idToken)
			assertTokenCookies(t, recorder, tt.want, false)
		})
	}
}

func TestClearTokenCookies(t *testing.T) {
	recorder := httptest.NewRecorder()
	clearTokenCookies(recorder)
	assertTokenCookies(t, recorder, map[string]string{
		"oidc_access":  "",
		"oidc_id":      "",
		"oidc_refresh": "",
	}, true)
}

func TestLogoutClearsTokenCookies(t *testing.T) {
	verifier := &Verifier{
		clientID:  "test-client",
		issuer:    "http://127.0.0.1:1",
		cookieKey: make([]byte, 32),
	}

	request := httptest.NewRequest(http.MethodGet, "https://example.test/oidc/logout", nil)
	recorder := httptest.NewRecorder()

	verifier.Logout(recorder, request)
	assertTokenCookies(t, recorder, map[string]string{
		"oidc_access":  "",
		"oidc_id":      "",
		"oidc_refresh": "",
	}, true)
}

func TestNewCookieHandler(t *testing.T) {
	recorder := httptest.NewRecorder()
	handler := newCookieHandler(make([]byte, 32))
	err := handler.SetCookie(recorder, "state", "value")
	if err != nil {
		t.Fatalf("SetCookie() failed: %v", err)
	}

	response := recorder.Result()
	defer response.Body.Close()
	cookies := response.Cookies()
	if len(cookies) != 1 {
		t.Fatalf("got %d cookies, want 1", len(cookies))
	}

	cookie := cookies[0]
	if cookie.Name != "state" {
		t.Errorf("cookie name = %q, want %q", cookie.Name, "state")
	}

	if !cookie.Secure || !cookie.HttpOnly || cookie.SameSite != http.SameSiteLaxMode || cookie.Path != "/" {
		t.Errorf("unexpected state cookie attributes: %+v", cookie)
	}
}

func TestProviderCookieHandlerIsSecure(t *testing.T) {
	// A fake issuer that answers the discovery request of the relying party.
	var issuer string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/.well-known/openid-configuration" {
			http.NotFound(w, r)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"issuer": %q, "authorization_endpoint": %q, "token_endpoint": %q, "jwks_uri": %q}`, issuer, issuer+"/authorize", issuer+"/token", issuer+"/keys")
	}))
	t.Cleanup(srv.Close)
	issuer = srv.URL

	verifier := &Verifier{issuer: issuer, clientID: "test-client", cookieKey: make([]byte, 16)}
	provider, err := verifier.getProvider(httptest.NewRequest(http.MethodGet, "https://example.test/oidc/login", nil))
	if err != nil {
		t.Fatalf("getProvider() failed: %v", err)
	}

	recorder := httptest.NewRecorder()
	err = provider.CookieHandler().SetCookie(recorder, "state", "value")
	if err != nil {
		t.Fatalf("SetCookie() failed: %v", err)
	}

	cookies := recorder.Result().Cookies()
	if len(cookies) != 1 || !cookies[0].Secure || !cookies[0].HttpOnly || cookies[0].SameSite != http.SameSiteLaxMode {
		t.Errorf("unexpected login flow cookie: %+v", cookies)
	}
}

func assertTokenCookies(t *testing.T, recorder *httptest.ResponseRecorder, want map[string]string, expired bool) {
	t.Helper()

	response := recorder.Result()
	defer response.Body.Close()
	cookies := response.Cookies()
	if len(cookies) != len(want) {
		t.Fatalf("got %d cookies, want %d", len(cookies), len(want))
	}

	seen := make(map[string]bool, len(cookies))
	for _, cookie := range cookies {
		value, ok := want[cookie.Name]
		if !ok {
			t.Errorf("unexpected cookie %q", cookie.Name)
			continue
		}

		if seen[cookie.Name] {
			t.Errorf("duplicate cookie %q", cookie.Name)
		}

		seen[cookie.Name] = true

		if cookie.Value != value {
			t.Errorf("%s value = %q, want %q", cookie.Name, cookie.Value, value)
		}

		if cookie.Path != "/" || cookie.Domain != "" || !cookie.HttpOnly || !cookie.Secure || cookie.SameSite != http.SameSiteStrictMode {
			t.Errorf("%s has unexpected attributes: %+v", cookie.Name, cookie)
		}

		if expired {
			// A positive Max-Age would win over the past Expires in the browser.
			if cookie.MaxAge > 0 || (cookie.MaxAge == 0 && (cookie.Expires.IsZero() || !cookie.Expires.Before(time.Now()))) {
				t.Errorf("%s is not expired: %+v", cookie.Name, cookie)
			}
		} else if !cookie.Expires.IsZero() || cookie.MaxAge != 0 {
			t.Errorf("%s is not a session cookie: %+v", cookie.Name, cookie)
		}
	}
}

func TestUsernameFromClaims(t *testing.T) {
	tests := []struct {
		name      string
		subject   string
		claims    map[string]any
		claimName string
		want      string
		wantErr   string
	}{
		{
			name:    "default without email",
			subject: "subject-id",
			want:    "subject-id",
		},
		{
			name:    "default with email",
			subject: "subject-id",
			claims:  map[string]any{"email": "email@example.test"},
			want:    "subject-id",
		},
		{
			name:    "default with verified email",
			subject: "subject-id",
			claims:  map[string]any{"email": "email@example.test", "email_verified": true},
			want:    "subject-id",
		},
		{
			name:    "default with unverified email",
			subject: "subject-id",
			claims:  map[string]any{"email": "email@example.test", "email_verified": false},
			want:    "subject-id",
		},
		{
			name:    "default with non-string email",
			subject: "subject-id",
			claims:  map[string]any{"email": 123},
			want:    "subject-id",
		},
		{
			name:    "default keeps the exact subject",
			subject: "User-A",
			claims:  map[string]any{"email": "user-a@example.test"},
			want:    "User-A",
		},
		{
			name:    "default with empty subject",
			wantErr: "OIDC token has no subject",
		},
		{
			name:    "default with empty subject and email",
			claims:  map[string]any{"email": "email@example.test"},
			wantErr: "OIDC token has no subject",
		},
		{
			name:      "explicit claim preserves exact value",
			subject:   "subject-id",
			claims:    map[string]any{"username": " User@Example.test ", "email": "email@example.test"},
			claimName: "username",
			want:      " User@Example.test ",
		},
		{
			name:      "explicit email without verification",
			claims:    map[string]any{"email": "email@example.test"},
			claimName: "email",
			want:      "email@example.test",
		},
		{
			name:      "explicit missing claim",
			subject:   "subject-id",
			claims:    map[string]any{"email": "email@example.test"},
			claimName: "username",
			wantErr:   `OIDC user is missing required claim "username"`,
		},
		{
			name:      "explicit nil claims map",
			subject:   "subject-id",
			claimName: "username",
			wantErr:   `OIDC user is missing required claim "username"`,
		},
		{
			name:      "explicit nil claim",
			subject:   "subject-id",
			claims:    map[string]any{"username": nil, "email": "email@example.test"},
			claimName: "username",
			wantErr:   `OIDC user is missing required claim "username"`,
		},
		{
			name:      "explicit empty claim",
			subject:   "subject-id",
			claims:    map[string]any{"username": "", "email": "email@example.test"},
			claimName: "username",
			wantErr:   `OIDC user is missing required claim "username"`,
		},
		{
			name:      "explicit non-string claim",
			subject:   "subject-id",
			claims:    map[string]any{"username": 123, "email": "email@example.test"},
			claimName: "username",
			wantErr:   `OIDC user is missing required claim "username"`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := usernameFromClaims(tt.subject, tt.claims, tt.claimName)
			if got != tt.want {
				t.Errorf("usernameFromClaims() = %q, want %q", got, tt.want)
			}

			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("usernameFromClaims() error = %v, want nil", err)
				}

				return
			}

			if err == nil {
				t.Fatalf("usernameFromClaims() error = nil, want %q", tt.wantErr)
			}

			if err.Error() != tt.wantErr {
				t.Errorf("usernameFromClaims() error = %q, want %q", err.Error(), tt.wantErr)
			}
		})
	}
}
