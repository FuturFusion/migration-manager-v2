package auth

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestOpenFGAConnectAttemptLifecycle(t *testing.T) {
	previousAttemptTimeout := connectAttemptTimeout
	previousRetryInterval := connectRetryInterval
	connectAttemptTimeout = 200 * time.Millisecond
	connectRetryInterval = 50 * time.Millisecond
	t.Cleanup(func() {
		connectAttemptTimeout = previousAttemptTimeout
		connectRetryInterval = previousRetryInterval
	})

	for _, tt := range []struct {
		name           string
		stop           bool
		attemptTimeout time.Duration
	}{
		{name: "retry after timeout", attemptTimeout: 200 * time.Millisecond},
		// A long attempt timeout: only the shutdown can end the blocked read in time.
		{name: "stop during blocked attempt", stop: true, attemptTimeout: time.Minute},
	} {
		t.Run(tt.name, func(t *testing.T) {
			connectAttemptTimeout = tt.attemptTimeout

			const storeID = "01ARZ3NDEKTSV4RRFFQ69G5FAV"
			var reads atomic.Int32
			firstStarted := make(chan struct{})
			firstCanceled := make(chan struct{})
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet || r.URL.Path != "/stores/"+storeID+"/authorization-models" || r.URL.Query().Get("page_size") != "1" {
					http.NotFound(w, r)
					return
				}

				if reads.Add(1) == 1 {
					close(firstStarted)
					<-r.Context().Done()
					close(firstCanceled)
					return
				}

				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"authorization_models":[{"id":"01ARZ3NDEKTSV4RRFFQ69G5FAW","schema_version":"1.1","type_definitions":[{"type":"user"}]}]}`))
			}))
			t.Cleanup(srv.Close)

			authorizer, err := LoadAuthorizer(context.Background(), DriverOpenFGA, newTestLogger(), nil, WithConfig(map[string]any{
				"openfga.api.url":   srv.URL,
				"openfga.api.token": "token",
				"openfga.store.id":  storeID,
			}))
			require.NoError(t, err)
			fga, ok := authorizer.(*FGA)
			require.True(t, ok)
			t.Cleanup(func() {
				require.NoError(t, fga.StopService(context.Background()))
			})

			select {
			case <-firstStarted:
			case <-time.After(2 * time.Second):
				t.Fatal("first model read did not reach OpenFGA")
			}

			if tt.stop {
				select {
				case <-firstCanceled:
					t.Fatal("first model read ended before StopService")
				default:
				}

				require.NoError(t, fga.StopService(context.Background()))
			}

			select {
			case <-firstCanceled:
			case <-time.After(2 * time.Second):
				t.Fatal("blocked model read was not canceled")
			}

			if tt.stop {
				require.Never(t, func() bool {
					return reads.Load() > 1
				}, 5*connectRetryInterval, 10*time.Millisecond, "model read retried after StopService")
				fga.onlineMu.Lock()
				online := fga.online
				fga.onlineMu.Unlock()
				require.False(t, online)
				require.Equal(t, int32(1), reads.Load())
				return
			}

			require.Eventually(t, func() bool {
				fga.onlineMu.Lock()
				defer fga.onlineMu.Unlock()
				return fga.online
			}, 2*time.Second, 10*time.Millisecond, "OpenFGA did not become online after retry")
			require.GreaterOrEqual(t, reads.Load(), int32(2))
		})
	}
}
