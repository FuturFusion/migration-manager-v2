package api

import (
	"crypto/tls"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/workertoken"
)

func TestWorkerTokenSources(t *testing.T) {
	d := daemonSetup(t)
	close(d.migrationCh)
	instance := uuid.MustParse("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa")
	other := uuid.MustParse("bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb")
	token := uuid.MustParse("cccccccc-cccc-4ccc-8ccc-cccccccccccc")
	otherToken := uuid.MustParse("dddddddd-dddd-4ddd-8ddd-dddddddddddd")
	authenticators := []struct {
		name         string
		authenticate Authenticator
	}{
		{"path", workerPathAuthenticate},
		{"query", workerQueryAuthenticate},
		{"logs", workerLogsAuthenticate},
	}

	cases := []struct {
		name    string
		header  []string
		query   string
		allowed bool
		lookups int
	}{
		{"header_only", []string{token.String()}, "", true, 1},
		{"query_only", nil, "secret=" + token.String(), true, 1},
		{"both_equal", []string{token.String()}, "secret=" + token.String(), true, 1},
		{"equivalent_query", []string{token.String()}, "secret=" + strings.ToUpper(token.String()), true, 1},
		{"equivalent_header", []string{"urn:uuid:" + token.String()}, "secret=" + token.String(), true, 1},
		{"different", []string{otherToken.String()}, "secret=" + token.String(), false, 0},
		{"missing", nil, "", false, 0},
		{"empty_header_values", []string{}, "secret=" + token.String(), false, 0},
		{"empty_header", []string{""}, "", false, 0},
		{"empty_header_with_query", []string{""}, "secret=" + token.String(), false, 0},
		{"invalid_header", []string{"invalid-canary"}, "", false, 0},
		{"invalid_header_with_query", []string{"invalid-canary"}, "secret=" + token.String(), false, 0},
		{"nil_header", []string{uuid.Nil.String()}, "", false, 0},
		{"nil_header_with_query", []string{uuid.Nil.String()}, "secret=" + token.String(), false, 0},
		{"duplicate_header", []string{token.String(), token.String()}, "", false, 0},
		{"duplicate_header_with_query", []string{token.String(), token.String()}, "secret=" + token.String(), false, 0},
		{"different_header_values", []string{token.String(), otherToken.String()}, "", false, 0},
		{"comma_header", []string{token.String() + "," + token.String()}, "", false, 0},
		{"comma_wrapped_header", []string{"," + token.String() + ","}, "", false, 0},
		{"comma_header_with_query", []string{token.String() + "," + token.String()}, "secret=" + token.String(), false, 0},
		{"duplicate_query", nil, "secret=" + token.String() + "&secret=" + token.String(), false, 0},
		{"duplicate_query_with_header", []string{token.String()}, "secret=" + token.String() + "&secret=" + token.String(), false, 0},
		{"empty_query", nil, "secret=", false, 0},
		{"empty_query_with_header", []string{token.String()}, "secret=", false, 0},
		{"bare_query_with_header", []string{token.String()}, "secret", false, 0},
		{"invalid_query", nil, "secret=invalid-canary", false, 0},
		{"invalid_query_with_header", []string{token.String()}, "secret=invalid-canary", false, 0},
		{"nil_query", nil, "secret=" + uuid.Nil.String(), false, 0},
		{"nil_query_with_header", []string{token.String()}, "secret=" + uuid.Nil.String(), false, 0},
		{"malformed_query", []string{token.String()}, "ignored=%zz", false, 0},
		{"semicolon_query", []string{token.String()}, "ignored=x;y", false, 0},
		{"wrong_instance", []string{otherToken.String()}, "", false, 1},
	}

	for _, authenticator := range authenticators {
		for _, tc := range cases {
			t.Run(authenticator.name+"/"+tc.name, func(t *testing.T) {
				queue := &workerTokenTLSQueue{
					workerTokenQueue: workerTokenQueue{
						entries: map[uuid.UUID]migration.QueueEntry{
							instance: {InstanceUUID: instance, SecretToken: token},
							other:    {InstanceUUID: other, SecretToken: otherToken},
						},
					},
				}

				d.queue = queue
				req := httptest.NewRequest(http.MethodPost, "/?instance="+instance.String()+"&"+tc.query, nil)
				req.SetPathValue("uuid", instance.String())
				req.RemoteAddr = "192.0.2.1:1234"
				req.TLS = &tls.ConnectionState{}
				if tc.header != nil {
					req.Header[http.CanonicalHeaderKey(workertoken.Header)] = tc.header
				}

				resp, err := authenticator.authenticate(d, httptest.NewRecorder(), req)
				require.Equal(t, tc.lookups, queue.lookups)
				if tc.allowed {
					require.NoError(t, err)
					require.Equal(t, workerAuthResponse(), resp)
					return
				}

				require.Error(t, err)
				require.Nil(t, resp)
				require.NotContains(t, err.Error(), token.String())
				require.NotContains(t, err.Error(), otherToken.String())
				require.NotContains(t, err.Error(), "invalid-canary")
			})
		}

		t.Run(authenticator.name+"/header_requires_tls", func(t *testing.T) {
			queue := &workerTokenTLSQueue{}
			d.queue = queue
			req := httptest.NewRequest(http.MethodPost, "/?instance="+instance.String(), nil)
			req.SetPathValue("uuid", instance.String())
			req.RemoteAddr = "192.0.2.1:1234"
			req.Header.Set(workertoken.Header, token.String())
			resp, err := authenticator.authenticate(d, httptest.NewRecorder(), req)
			require.EqualError(t, err, "Bad/missing TLS on network query")
			require.Nil(t, resp)
			require.Zero(t, queue.lookups)
		})

		t.Run(authenticator.name+"/unix_precedence", func(t *testing.T) {
			queue := &workerTokenTLSQueue{}
			d.queue = queue
			req := httptest.NewRequest(http.MethodPost, "/?secret=invalid-canary&instance=invalid", nil)
			req.SetPathValue("uuid", "invalid")
			req.RemoteAddr = "@"
			req.Header[http.CanonicalHeaderKey(workertoken.Header)] = []string{"invalid-canary", ""}
			resp, err := authenticator.authenticate(d, httptest.NewRecorder(), req)
			require.NoError(t, err)
			require.Equal(t, unixAuthResponse(), resp)
			require.Zero(t, queue.lookups)
		})
	}
}
