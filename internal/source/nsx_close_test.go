package source

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	incusTLS "github.com/lxc/incus/v7/shared/tls"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/shared/api"
)

func TestInternalNSXSourceCloseBeforeConnect(t *testing.T) {
	var absent *InternalNSXSource
	absent.Close()
	absent.Close()

	var src InternalNSXSource
	src.Close()
	src.Close()
	require.False(t, src.IsConnected())
}

func TestInternalNSXSourceCloseReleasesIdleConnection(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
	}{
		{"connected", http.StatusOK, `{"product_version":"4.1"}`},
		{"http_error", http.StatusInternalServerError, "version unavailable"},
		{"invalid_json", http.StatusOK, "{"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			type event struct {
				conn  net.Conn
				state http.ConnState
			}

			events := make(chan event, 2)
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Proto != "HTTP/1.1" || r.URL.Path != "/api/v1/node/version" {
					t.Errorf("unexpected request %s %s", r.Proto, r.URL.Path)
				}

				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))

			server.Config.ConnState = func(conn net.Conn, state http.ConnState) {
				if state != http.StateIdle && state != http.StateClosed {
					return
				}

				select {
				case events <- event{conn, state}:
				default:
					t.Errorf("unexpected extra connection event %v", state)
				}
			}

			server.StartTLS()
			defer server.Close()

			var props api.VMwareProperties
			props.Endpoint = server.URL
			props.ServerCertificate = server.Certificate().Raw
			props.TrustedServerCertificateFingerprint = incusTLS.CertFingerprint(server.Certificate())
			raw, err := json.Marshal(props)
			require.NoError(t, err)
			src, err := NewInternalNSXSourceFrom(api.Source{
				SourceType: api.SOURCETYPE_NSX_T,
				SourcePut:  api.SourcePut{Name: "nsx", Properties: raw},
			})
			require.NoError(t, err)

			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()

			err = src.Connect(ctx)
			switch tc.name {
			case "connected":
				require.NoError(t, err)
			case "http_error":
				require.ErrorContains(t, err, tc.body)
			case "invalid_json":
				var syntaxErr *json.SyntaxError
				require.ErrorAs(t, err, &syntaxErr)
			}

			require.Equal(t, tc.name == "connected", src.IsConnected())
			waitFor := func(want http.ConnState) net.Conn {
				t.Helper()

				select {
				case got := <-events:
					require.Equal(t, want, got.state)
					return got.conn
				case <-ctx.Done():
					t.Fatalf("waiting for %v: %v", want, ctx.Err())
					return nil
				}
			}

			conn := waitFor(http.StateIdle)
			src.Close()
			require.Same(t, conn, waitFor(http.StateClosed))
			require.False(t, src.IsConnected())
			src.Close()
			require.False(t, src.IsConnected())
		})
	}
}
