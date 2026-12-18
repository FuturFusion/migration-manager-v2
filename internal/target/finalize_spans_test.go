package target

import (
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestFinalizeSpans(t *testing.T) {
	errStart := errors.New("start failed")
	tests := []struct {
		name     string
		running  bool
		status   string
		startErr error
		want     []string
	}{
		{name: "started", running: true, status: "Running", want: []string{"target_stop:start", "target_stop:end:ok", "target_update:start", "target_update:end:ok", "target_start:start", "target_start:end:ok"}},
		{name: "start failed", running: true, status: "Running", startErr: errStart, want: []string{"target_stop:start", "target_stop:end:ok", "target_update:start", "target_update:end:ok", "target_start:start", "target_start:end:error"}},
		{name: "not started", running: false, status: "Stopped", want: []string{"target_update:start", "target_update:end:ok", "target_start_skipped:start", "target_start_skipped:end:ok"}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tgt, c, q, _ := newOwnerTest(t)
			inst := ownerTestInstance(q)
			c.vm.Name = inst.GetName()
			c.vm.Status = tc.status
			c.startErr = tc.startErr
			q.Placement.Running = tc.running

			var logs bytes.Buffer
			old := slog.Default()
			slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
			defer slog.SetDefault(old)

			err := tgt.SetPostMigrationVMConfig(t.Context(), inst, q)
			require.ErrorIs(t, err, tc.startErr)

			var stages []string
			for _, line := range strings.Split(logs.String(), "\n") {
				if line == "" {
					continue
				}

				var event struct {
					Msg     string `json:"msg"`
					Stage   string `json:"stage"`
					Phase   string `json:"phase"`
					Outcome string `json:"outcome"`
					ID      string `json:"migration_id"`
					Nanos   int64  `json:"duration_ns"`
				}

				require.NoError(t, json.Unmarshal([]byte(line), &event))
				if event.Msg == "migration_stage" {
					require.Equal(t, inst.UUID.String(), event.ID)
					if event.Stage == "target_start_skipped" {
						require.Zero(t, event.Nanos)
					}

					stages = append(stages, strings.TrimSuffix(event.Stage+":"+event.Phase+":"+event.Outcome, ":"))
				}
			}

			require.Equal(t, tc.want, stages)
		})
	}
}
