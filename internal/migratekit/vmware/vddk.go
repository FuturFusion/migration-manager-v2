package vmware

import (
	"context"
	"crypto/sha1"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strings"
)

// GetEndpointThumbprint returns the SHA-1 thumbprint of the endpoint's TLS certificate. The context limits the
// connection and the TLS handshake.
func GetEndpointThumbprint(ctx context.Context, url *url.URL) (string, error) {
	config := tls.Config{
		InsecureSkipVerify: true,
	}

	port := url.Port()
	if port == "" {
		port = "443"
	}

	dialer := tls.Dialer{Config: &config}
	netConn, err := dialer.DialContext(ctx, "tcp", net.JoinHostPort(url.Hostname(), port))
	if err != nil {
		return "", err
	}

	defer netConn.Close()

	conn, ok := netConn.(*tls.Conn)
	if !ok || len(conn.ConnectionState().PeerCertificates) == 0 {
		return "", errors.New("no certificates found")
	}

	certificate := conn.ConnectionState().PeerCertificates[0]
	sha1Bytes := sha1.Sum(certificate.Raw)

	thumbprint := make([]string, len(sha1Bytes))
	for i, b := range sha1Bytes {
		thumbprint[i] = fmt.Sprintf("%02X", b)
	}

	return strings.Join(thumbprint, ":"), nil
}
