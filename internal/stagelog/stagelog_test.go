package stagelog_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/stagelog"
)

func TestSpan(t *testing.T) {
	var buf bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	var missing *stagelog.Span
	missing.End(nil)
	require.Empty(t, buf.String())

	cases := []struct {
		name    string
		err     error
		outcome string
	}{
		{name: "success", outcome: "ok"},
		{name: "failure", err: errors.New("private failure"), outcome: "error"},
		{name: "canceled", err: fmt.Errorf("private failure: %w", context.Canceled), outcome: "canceled"},
		{name: "deadline", err: context.DeadlineExceeded, outcome: "canceled"},
	}

	var lastSeq uint64
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			buf.Reset()
			attrs := []slog.Attr{slog.String("run_id", "worker"), slog.String("secret", "sensitive"), slog.String("phase", "sensitive")}
			ctx := stagelog.With(context.Background(), attrs...)
			attrs[0] = slog.String("run_id", "overwritten")
			ctx = stagelog.With(ctx, slog.Int("attempt", 2))

			attrs[0] = slog.String("copy_mode", "full")
			span := stagelog.Begin(ctx, stagelog.DiskCopy, attrs...)
			attrs[0] = slog.String("copy_mode", "overwritten")
			span.End(tc.err, slog.String("bytes_state", "unknown"), slog.String("token", "sensitive"))

			require.NotContains(t, buf.String(), "sensitive")
			require.NotContains(t, buf.String(), "private failure")
			require.NotContains(t, buf.String(), context.DeadlineExceeded.Error())
			lines := bytes.Split(bytes.TrimSpace(buf.Bytes()), []byte("\n"))
			require.Len(t, lines, 2)
			var events [2]struct {
				Message  string `json:"msg"`
				Level    string `json:"level"`
				Version  int    `json:"event_version"`
				Phase    string `json:"phase"`
				Stage    string `json:"stage"`
				SpanID   uint64 `json:"span_id"`
				Seq      uint64 `json:"seq"`
				Elapsed  *int64 `json:"run_elapsed_ns"`
				RunID    string `json:"run_id"`
				Attempt  int    `json:"attempt"`
				Mode     string `json:"copy_mode"`
				State    string `json:"bytes_state"`
				Outcome  string `json:"outcome"`
				Duration *int64 `json:"duration_ns"`
			}

			for i, line := range lines {
				event := &events[i]
				require.NoError(t, json.Unmarshal(line, event))
				require.Equal(t, "migration_stage", event.Message)
				require.Equal(t, "INFO", event.Level)
				require.Equal(t, 1, event.Version)
				require.Equal(t, "disk_copy", event.Stage)
				require.Equal(t, "worker", event.RunID)
				require.Equal(t, 2, event.Attempt)
				require.NotNil(t, event.Elapsed)
				require.GreaterOrEqual(t, *event.Elapsed, int64(0))
				require.Greater(t, event.Seq, lastSeq)
				lastSeq = event.Seq
			}

			start, end := events[0], events[1]
			require.Equal(t, "start", start.Phase)
			require.Equal(t, start.Seq, start.SpanID)
			require.Equal(t, "full", start.Mode)
			require.Empty(t, start.State)
			require.Nil(t, start.Duration)
			require.Equal(t, "end", end.Phase)
			require.Equal(t, start.SpanID, end.SpanID)
			require.Empty(t, end.Mode)
			require.Equal(t, "unknown", end.State)
			require.Equal(t, tc.outcome, end.Outcome)
			require.NotNil(t, end.Duration)
			require.GreaterOrEqual(t, *end.Duration, int64(0))
		})
	}
}
