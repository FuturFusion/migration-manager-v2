package vmware

import (
	"context"
	"errors"
	"net"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestGetEndpointThumbprintHonoursContext(t *testing.T) {
	// A listener that accepts TCP connections but never answers the TLS handshake.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })

	accepted := make(chan net.Conn, 1)
	go func() {
		conn, err := listener.Accept()
		if err == nil {
			accepted <- conn
		}
	}()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	result := make(chan error, 1)
	go func() {
		_, err := GetEndpointThumbprint(ctx, &url.URL{Scheme: "https", Host: listener.Addr().String()})
		result <- err
	}()

	// The handshake has started when the listener accepted the connection.
	var conn net.Conn
	select {
	case conn = <-accepted:
		t.Cleanup(func() { _ = conn.Close() })
	case <-time.After(10 * time.Second):
		t.Fatal("The listener did not accept a connection")
	}

	cancel()

	select {
	case err := <-result:
		require.True(t, errors.Is(err, context.Canceled), "unexpected error: %v", err)
	case <-time.After(10 * time.Second):
		_ = conn.Close()
		t.Fatal("The thumbprint call did not end when its context was cancelled")
	}
}
