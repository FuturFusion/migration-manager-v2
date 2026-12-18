package main

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRunWorker(t *testing.T) {
	tests := []struct {
		name        string
		signal      bool
		interrupted bool
		wantErr     bool
	}{
		{name: "signal during an import", signal: true, interrupted: true, wantErr: true},
		{name: "signal while idle", signal: true},
		{name: "worker ends after an interrupted import", interrupted: true, wantErr: true},
		{name: "worker ends", wantErr: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rootCtx, sendSignal := context.WithCancel(context.Background())
			defer sendSignal()

			// The worker context is not a child of rootCtx: run ends only when runWorker calls shutdown.
			ctx, shutdown := context.WithCancel(context.Background())
			defer shutdown()

			var marked, joined atomic.Bool
			run := func() {
				if tc.signal {
					<-ctx.Done()
				}

				marked.Store(tc.interrupted)
				joined.Store(true)
			}

			if tc.signal {
				sendSignal()
			}

			err := runWorker(rootCtx, shutdown, run, marked.Load)
			require.True(t, joined.Load(), "runWorker must wait for the worker")
			if tc.wantErr {
				require.ErrorContains(t, err, "stopped during an import")
			} else {
				require.NoError(t, err)
			}
		})
	}
}
