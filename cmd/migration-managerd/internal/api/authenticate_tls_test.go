package api

import (
	"context"
	"crypto/tls"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
)

type workerTokenTLSQueue struct {
	workerTokenQueue
	lookups int
}

func (q *workerTokenTLSQueue) GetByInstanceUUID(ctx context.Context, id uuid.UUID) (*migration.QueueEntry, error) {
	q.lookups++
	return q.workerTokenQueue.GetByInstanceUUID(ctx, id)
}

func TestWorkerTokenAuthenticationTLS(t *testing.T) {
	d := daemonSetup(t)
	close(d.migrationCh)

	instanceID := uuid.MustParse("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa")
	token := uuid.New()
	query := url.Values{
		"instance": {instanceID.String()},
		"secret":   {token.String()},
	}.Encode()

	authenticators := []struct {
		name         string
		authenticate Authenticator
	}{
		{name: "path", authenticate: workerPathAuthenticate},
		{name: "query", authenticate: workerQueryAuthenticate},
		{name: "logs", authenticate: workerLogsAuthenticate},
	}

	transports := []struct {
		name         string
		remoteAddr   string
		tlsState     *tls.ConnectionState
		wantResponse *authenticatorResponse
		wantLookups  int
	}{
		{
			name:       "network_without_tls",
			remoteAddr: "192.0.2.1:1234",
		},
		{
			name:         "network_with_tls",
			remoteAddr:   "192.0.2.1:1234",
			tlsState:     &tls.ConnectionState{},
			wantResponse: workerAuthResponse(),
			wantLookups:  1,
		},
		{
			name:         "unix",
			remoteAddr:   "@",
			wantResponse: unixAuthResponse(),
		},
	}

	for _, authenticator := range authenticators {
		t.Run(authenticator.name, func(t *testing.T) {
			for _, transport := range transports {
				t.Run(transport.name, func(t *testing.T) {
					queue := &workerTokenTLSQueue{
						workerTokenQueue: workerTokenQueue{
							entries: map[uuid.UUID]migration.QueueEntry{
								instanceID: {InstanceUUID: instanceID, SecretToken: token},
							},
						},
					}

					d.queue = queue

					req := httptest.NewRequest(http.MethodPost, "/?"+query, nil)
					req.SetPathValue("uuid", instanceID.String())
					req.RemoteAddr = transport.remoteAddr
					req.TLS = transport.tlsState

					response, err := authenticator.authenticate(d, httptest.NewRecorder(), req)
					require.Equal(t, transport.wantLookups, queue.lookups)
					if transport.wantResponse == nil {
						require.EqualError(t, err, "Bad/missing TLS on network query")
						require.Nil(t, response)
						return
					}

					require.NoError(t, err)
					require.Equal(t, transport.wantResponse, response)
				})
			}
		})
	}

	// Without TLS, invalid credentials give the same TLS error: the gate runs before any credential parsing.
	for _, authenticator := range authenticators {
		t.Run(authenticator.name+"/network_without_tls_invalid_credentials", func(t *testing.T) {
			queue := &workerTokenTLSQueue{workerTokenQueue: workerTokenQueue{entries: map[uuid.UUID]migration.QueueEntry{}}}
			d.queue = queue

			req := httptest.NewRequest(http.MethodPost, "/?secret=invalid&instance=invalid", nil)
			req.SetPathValue("uuid", "invalid")
			req.RemoteAddr = "192.0.2.1:1234"
			req.TLS = nil

			response, err := authenticator.authenticate(d, httptest.NewRecorder(), req)
			require.EqualError(t, err, "Bad/missing TLS on network query")
			require.Nil(t, response)
			require.Equal(t, 0, queue.lookups)
		})
	}
}
