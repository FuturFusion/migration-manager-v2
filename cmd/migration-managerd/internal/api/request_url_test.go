package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/server/response"
)

type diagnosticBuffer struct {
	mu   sync.Mutex
	data bytes.Buffer
}

func (b *diagnosticBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.data.Write(p)
}

func (b *diagnosticBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.data.String()
}

func TestRequestURLDiagnostics(t *testing.T) {
	d := daemonSetup(t)
	close(d.migrationCh)
	cases := []struct {
		name           string
		authError      bool
		allowUntrusted bool
		missingAccess  bool
		topLevel       bool
		message        string
		status         int
	}{
		{"rejected", true, false, false, false, "Rejecting request from unauthenticated client", http.StatusUnauthorized},
		{"untrusted", true, true, false, false, "Allowing untrusted action", http.StatusOK},
		{"handled", false, false, false, false, "Handling API request", http.StatusOK},
		{"missing_access", false, false, true, false, "Handling API request", http.StatusInternalServerError},
		{"top_level_404", false, false, false, true, "Sending top level 404", http.StatusNotFound},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var output diagnosticBuffer
			oldLogger := slog.Default()
			slog.SetDefault(slog.New(slog.NewJSONHandler(&output, &slog.HandlerOptions{Level: slog.LevelDebug})))
			t.Cleanup(func() { slog.SetDefault(oldLogger) })

			action := APIEndpointAction{
				Handler: func(*Daemon, *http.Request) response.Response {
					return response.SyncResponse(true, nil)
				},
				Authenticator: func(*Daemon, http.ResponseWriter, *http.Request) (*authenticatorResponse, error) {
					if tc.authError {
						return nil, errors.New("Authentication refused")
					}

					return unixAuthResponse(), nil
				},
				AllowUntrusted: tc.allowUntrusted,
			}

			if !tc.missingAccess {
				action.AccessHandler = func(*Daemon, *http.Request) response.Response {
					return response.EmptySyncResponse
				}
			}

			mux := http.NewServeMux()
			d.createCmd(mux, "", APIEndpoint{Path: "sanitizer", Get: action})
			var handler http.Handler = mux
			if tc.topLevel {
				handler = restServer(d).Handler
			}

			raw := "/sanitizer?secret=diagnostic-canary&keep=value"
			req := httptest.NewRequest(http.MethodGet, raw, nil)
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, req)
			require.Equal(t, tc.status, recorder.Code)
			logs := output.String()
			require.Contains(t, logs, tc.message)
			require.NotContains(t, logs, "diagnostic-canary")
			require.NotContains(t, recorder.Body.String(), "diagnostic-canary")
			if tc.missingAccess {
				var body struct {
					Error string `json:"error"`
				}

				require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &body))
				require.Contains(t, body.Error, "Access handler not defined for GET /sanitizer?keep=value&secret=%5Bredacted%5D")
			} else {
				require.Contains(t, logs, "/sanitizer?keep=value&secret=%5Bredacted%5D")
			}

			require.Equal(t, raw, req.RequestURI)
			require.Equal(t, raw, req.URL.RequestURI())
		})
	}
}

// TestRequestURLDiagnosticsHash sends a query that holds a "#" before the token: the server keeps it as query data, so a
// sanitizer that parsed the serialized URL again would read the token as a fragment and leave it in the log.
func TestRequestURLDiagnosticsHash(t *testing.T) {
	d := daemonSetup(t)
	close(d.migrationCh)

	var output diagnosticBuffer
	oldLogger := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&output, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(oldLogger) })

	action := APIEndpointAction{
		Handler: func(*Daemon, *http.Request) response.Response {
			return response.SyncResponse(true, nil)
		},
		Authenticator: func(*Daemon, http.ResponseWriter, *http.Request) (*authenticatorResponse, error) {
			return nil, errors.New("Authentication refused")
		},
	}

	mux := http.NewServeMux()
	d.createCmd(mux, "", APIEndpoint{Path: "sanitizer", Get: action})
	req := httptest.NewRequest(http.MethodGet, "/sanitizer?keep=#&secret=hash-canary", nil)
	require.Equal(t, "keep=#&secret=hash-canary", req.URL.RawQuery)
	recorder := httptest.NewRecorder()
	mux.ServeHTTP(recorder, req)
	require.Equal(t, http.StatusUnauthorized, recorder.Code)
	logs := output.String()
	require.Contains(t, logs, "Rejecting request from unauthenticated client")
	require.Contains(t, logs, "/sanitizer?keep=%23\u0026secret=%5Bredacted%5D")
	require.NotContains(t, logs, "hash-canary")
}
