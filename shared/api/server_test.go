package api

import (
	"bytes"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestClassifyExternalConnectivity(t *testing.T) {
	var logs bytes.Buffer
	old := slog.Default()
	t.Cleanup(func() { slog.SetDefault(old) })
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))

	refusal := errors.New("ServerFaultCode: Cannot complete login")
	for _, tc := range []struct {
		err  error
		want ExternalConnectivityStatus
	}{
		{nil, EXTERNALCONNECTIVITYSTATUS_OK},
		{fmt.Errorf("connect: %w", refusal), EXTERNALCONNECTIVITYSTATUS_AUTH_ERROR},
		{&tls.CertificateVerificationError{Err: refusal}, EXTERNALCONNECTIVITYSTATUS_TLS_ERROR},
		{&net.DNSError{Err: refusal.Error()}, EXTERNALCONNECTIVITYSTATUS_CANNOT_CONNECT},
		{&net.OpError{Op: "dial", Err: refusal}, EXTERNALCONNECTIVITYSTATUS_CANNOT_CONNECT},
		{&url.Error{Op: "Post", Err: refusal}, EXTERNALCONNECTIVITYSTATUS_CANNOT_CONNECT},
		{errors.New("unrecognized"), EXTERNALCONNECTIVITYSTATUS_UNKNOWN},
	} {
		require.Equal(t, tc.want, ClassifyExternalConnectivity(tc.err))
	}

	require.Empty(t, logs.String())
	require.Equal(t, EXTERNALCONNECTIVITYSTATUS_AUTH_ERROR, MapExternalConnectivityStatusToStatus(refusal))
	require.Contains(t, logs.String(), "External connection error")
}
