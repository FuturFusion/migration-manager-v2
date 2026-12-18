package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestWaitWindowsMounts(t *testing.T) {
	var buf bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	tests := []struct {
		name string
		// A negative readyAfter means that the mounts never show their content.
		readyAfter int
		dryRun     bool

		wantSleeps int
		wantSlept  time.Duration
		wantEnds   []string
		wantErr    bool
	}{
		{name: "preview ready at once", dryRun: true, wantSleeps: 0, wantSlept: 0, wantEnds: []string{"mount_wait:ok"}},
		{name: "preview ready late", dryRun: true, readyAfter: 2, wantSleeps: 2, wantSlept: 10 * time.Second, wantEnds: []string{"mount_wait:ok"}},
		{name: "preview never ready", dryRun: true, readyAfter: -1, wantSleeps: 11, wantSlept: 55 * time.Second, wantEnds: []string{"mount_wait:error"}, wantErr: true},
		{name: "conversion ready late", readyAfter: 2, wantSleeps: 2, wantSlept: 200 * time.Millisecond, wantEnds: []string{"mount_wait:ok"}},
		{name: "conversion never ready", readyAfter: -1, wantSleeps: 101, wantSlept: 10100 * time.Millisecond, wantEnds: []string{"mount_wait:error"}, wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			buf.Reset()
			checks := 0
			mounted := func(context.Context) (bool, error) {
				checks++
				return tc.readyAfter >= 0 && checks > tc.readyAfter, nil
			}

			sleeps := 0
			var slept time.Duration
			sleep := func(_ context.Context, d time.Duration) error {
				// Every sleep follows a check that was not ready, inside the mount_wait span: started, not yet ended.
				require.Equal(t, sleeps+1, checks)
				require.Equal(t, 1, bytes.Count(buf.Bytes(), []byte(`"phase":"start"`)))
				require.Zero(t, bytes.Count(buf.Bytes(), []byte(`"phase":"end"`)))
				if tc.dryRun {
					require.Equal(t, 5*time.Second, d)
				} else {
					require.Equal(t, 100*time.Millisecond, d)
				}

				sleeps++
				slept += d
				return nil
			}

			err := waitWindowsMounts(context.Background(), tc.dryRun, mounted, sleep)
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			require.Equal(t, tc.wantSleeps+1, checks)
			require.Equal(t, tc.wantSleeps, sleeps)
			require.Equal(t, tc.wantSlept, slept)

			ends := []string{}
			starts, waits := 0, 0
			for _, line := range bytes.Split(bytes.TrimSpace(buf.Bytes()), []byte("\n")) {
				var event struct {
					Message string `json:"msg"`
					Phase   string `json:"phase"`
					Stage   string `json:"stage"`
					Outcome string `json:"outcome"`
					DryRun  *bool  `json:"dry_run"`
					Tries   *int   `json:"tries"`
					Ready   *bool  `json:"ready"`
				}

				require.NoError(t, json.Unmarshal(line, &event))
				if event.Message == "Windows mount wait ended" {
					require.NotNil(t, event.Tries)
					require.NotNil(t, event.Ready)
					require.Equal(t, tc.wantSleeps, *event.Tries)
					require.Equal(t, !tc.wantErr, *event.Ready)
					waits++
				}

				if event.Message != "migration_stage" {
					continue
				}

				if event.Phase == "end" {
					ends = append(ends, fmt.Sprintf("%s:%s", event.Stage, event.Outcome))
				} else if event.Stage == "mount_wait" {
					require.Equal(t, "start", event.Phase)
					require.NotNil(t, event.DryRun)
					require.Equal(t, tc.dryRun, *event.DryRun)
					starts++
				}
			}

			require.Equal(t, tc.wantEnds, ends)
			require.Equal(t, 1, starts)
			require.Equal(t, btoi(tc.dryRun), waits)
		})
	}
}

func TestWindowsWaitCancellation(t *testing.T) {
	var buf bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	for _, tc := range []struct {
		name     string
		checks   int
		sleeps   int
		want     error
		wantText string
		outcome  string
	}{
		{"preview poll", 1, 1, context.Canceled, "", "canceled"},
		{"poll", 1, 1, context.Canceled, "", "canceled"},
		{"ready after cancel", 1, 0, context.Canceled, "", "canceled"},
		{"cancelled probe", 1, 0, context.Canceled, "", "canceled"},
		{"probe timeout", 2, 1, nil, "", "ok"},
		// Timed-out checks mean "not ready yet"; at the end of the schedule that is a mount failure, not a stop.
		{"all probes time out", 102, 101, nil, "Windows partitions failed to mount properly", "error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			buf.Reset()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			checks, sleeps := 0, 0
			mounted := func(op context.Context) (bool, error) {
				require.Equal(t, ctx, op)
				checks++
				switch tc.name {
				case "ready after cancel":
					cancel()
					return true, nil
				case "cancelled probe":
					return false, context.Canceled
				case "probe timeout", "all probes time out":
					if checks == 1 || tc.name == "all probes time out" {
						return true, fmt.Errorf("probe: %w", context.DeadlineExceeded)
					}

					return true, nil
				}

				return false, nil
			}

			sleep := func(op context.Context, _ time.Duration) error {
				require.Equal(t, ctx, op)
				sleeps++
				if tc.name == "preview poll" || tc.name == "poll" {
					cancel()
				}

				return op.Err()
			}

			dryRun := tc.name == "preview poll"
			err := waitWindowsMounts(ctx, dryRun, mounted, sleep)
			switch {
			case tc.want != nil:
				require.ErrorIs(t, err, tc.want)
			case tc.wantText != "":
				require.ErrorContains(t, err, tc.wantText)
				require.False(t, isContextError(err))
			default:
				require.NoError(t, err)
			}

			require.Equal(t, tc.checks, checks)
			require.Equal(t, tc.sleeps, sleeps)
			require.Equal(t, 1, bytes.Count(buf.Bytes(), []byte(`"phase":"start"`)))
			require.Equal(t, 1, bytes.Count(buf.Bytes(), []byte(`"phase":"end"`)))
			require.Contains(t, buf.String(), `"outcome":"`+tc.outcome+`"`)
			if dryRun {
				require.Contains(t, buf.String(), `"msg":"Windows mount wait ended","tries":0,"ready":false`)
			}
		})
	}
}

func btoi(b bool) int {
	if b {
		return 1
	}

	return 0
}
