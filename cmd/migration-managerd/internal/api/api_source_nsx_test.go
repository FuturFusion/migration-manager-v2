package api

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	incusTLS "github.com/lxc/incus/v7/shared/tls"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/shared/api"
)

func TestFetchNSXSourcePropertiesClosesOnConnectError(t *testing.T) {
	err := fetchNSXPropertiesWithError(t, "{", 1)
	require.ErrorContains(t, err, `Failed to connect to source "nsx": `)
	var syntaxErr *json.SyntaxError
	require.ErrorAs(t, err, &syntaxErr)
}

func TestFetchNSXSourcePropertiesClosesOnFetchError(t *testing.T) {
	err := fetchNSXPropertiesWithError(t, `{"product_version":"4.1"}`, 2)
	require.ErrorContains(t, err, `Failed to get segments for source "nsx"`)
}

func fetchNSXPropertiesWithError(t *testing.T, version string, wantRequests int) error {
	t.Helper()

	type event struct {
		conn  net.Conn
		state http.ConnState
	}

	var inventoryRequests atomic.Int32
	events := make(chan event, 2*wantRequests)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Proto != "HTTP/1.1" {
			t.Errorf("unexpected protocol %s", r.Proto)
		}

		if r.URL.Path == "/api/v1/node/version" {
			_, _ = w.Write([]byte(version))
			return
		}

		inventoryRequests.Add(1)
		http.Error(w, "inventory unavailable", http.StatusInternalServerError)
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
	src := migration.Source{Name: "nsx", SourceType: api.SOURCETYPE_NSX_T, Properties: raw}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	properties, err := fetchNSXSourceProperties(ctx, src)
	require.Error(t, err)
	require.Nil(t, properties)
	require.Equal(t, wantRequests-1, int(inventoryRequests.Load()))

	// One connection may serve both requests. Observe every idle transition
	// and require a close for each distinct connection before server teardown.
	open := make(map[net.Conn]bool)
	idle := 0
	for idle < wantRequests || len(open) > 0 {
		select {
		case e := <-events:
			if e.state == http.StateIdle {
				idle++
				open[e.conn] = true
				continue
			}

			require.True(t, open[e.conn], "connection closed before it became idle")
			delete(open, e.conn)
		case <-ctx.Done():
			t.Fatalf("saw %d of %d idle events with %d connections still open", idle, wantRequests, len(open))
		}
	}

	require.Equal(t, wantRequests, idle)
	return err
}
