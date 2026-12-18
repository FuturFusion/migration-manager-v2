package stagelog

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"
)

// Stage names one measured step of a migration pass.
type Stage string

// Stages of a worker command; nested stage durations must not be summed.
const (
	Pass             Stage = "pass"
	ConnectSource    Stage = "connect_source"
	PowerOff         Stage = "power_off"
	SnapshotPreclean Stage = "snapshot_preclean"
	SDKArtifact      Stage = "sdk_artifact"
	Import           Stage = "import"
	Attempt          Stage = "attempt"
	RetryWait        Stage = "retry_wait"
	SnapshotCreate   Stage = "snapshot_create"
	NbdkitStart      Stage = "nbdkit_start"
	DiskSync         Stage = "disk_sync"
	DiskCopy         Stage = "disk_copy"
	Cleanup          Stage = "cleanup"
	SnapshotRemove   Stage = "snapshot_remove"
	DryRun           Stage = "dry_run"
	Conversion       Stage = "conversion"
	ConversionAck    Stage = "conversion_ack"
	OSPrepare        Stage = "os_prepare"
	FSSync           Stage = "fs_sync"
	Report           Stage = "report"
	ReportRequest    Stage = "report_request"
	InstanceGet      Stage = "instance_get"
	Artifact         Stage = "artifact"
	MountWait        Stage = "mount_wait"
	WinREInject      Stage = "winre_inject"
	DriverInject     Stage = "driver_inject"
)

// Stages of the daemon finalizer; the outage ends at the end of target_start with outcome ok.
const (
	FinalChecks        Stage = "final_checks"
	TargetStop         Stage = "target_stop"
	TargetUpdate       Stage = "target_update"
	TargetStart        Stage = "target_start"
	TargetStartSkipped Stage = "target_start_skipped"
)

const eventVersion = 1

var (
	seq          atomic.Uint64
	processStart = time.Now()
)

// allowed lists the only caller attribute keys that reach the log; others are dropped so no secret can slip in.
var allowed = map[string]bool{
	"run_id":         true,
	"migration_id":   true,
	"pass_id":        true,
	"command":        true,
	"attempt":        true,
	"device_key":     true,
	"capacity_bytes": true,
	"disks":          true,
	"copy_mode":      true,
	"changed_bytes":  true,
	"written_bytes":  true,
	"bytes_state":    true,
	"inflight":       true,
	"request_bytes":  true,
	"slot_wait_ns":   true,
	"writer_idle_ns": true,
	"dry_run":        true,
}

type ctxKey struct{}

// With returns a context whose stage events also carry the given attributes.
func With(ctx context.Context, attrs ...slog.Attr) context.Context {
	prev := ctxAttrs(ctx)
	all := make([]slog.Attr, 0, len(prev)+len(attrs))
	all = append(all, prev...)
	all = append(all, attrs...)

	return context.WithValue(ctx, ctxKey{}, all)
}

// Span is a started stage.
type Span struct {
	ctx   context.Context
	stage Stage
	id    uint64
	begin time.Time
}

// Begin logs the start of a stage.
func Begin(ctx context.Context, stage Stage, attrs ...slog.Attr) *Span {
	id := seq.Add(1)
	s := &Span{ctx: ctx, stage: stage, id: id, begin: time.Now()}
	s.emit(id, "start", attrs)

	return s
}

// Point logs a stage that takes no time, such as a skipped step.
func Point(ctx context.Context, stage Stage) {
	s := Begin(ctx, stage)
	s.emit(seq.Add(1), "end", nil, slog.String("outcome", "ok"), slog.Int64("duration_ns", 0))
}

// End logs the end of a stage; the error only decides the outcome, its text is never logged. A nil span is a no-op.
func (s *Span) End(err error, attrs ...slog.Attr) {
	if s == nil {
		return
	}

	outcome := "ok"
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		outcome = "canceled"
	} else if err != nil {
		outcome = "error"
	}

	s.emit(seq.Add(1), "end", attrs, slog.String("outcome", outcome), slog.Int64("duration_ns", int64(time.Since(s.begin))))
}

func (s *Span) emit(n uint64, phase string, attrs []slog.Attr, fixed ...slog.Attr) {
	inherited := ctxAttrs(s.ctx)
	all := make([]slog.Attr, 0, len(inherited)+len(attrs)+len(fixed)+6)
	all = append(all,
		slog.Int("event_version", eventVersion),
		slog.String("phase", phase),
		slog.String("stage", string(s.stage)),
		slog.Uint64("span_id", s.id),
		slog.Uint64("seq", n),
		slog.Int64("run_elapsed_ns", int64(time.Since(processStart))),
	)

	all = append(all, fixed...)
	for _, list := range [][]slog.Attr{inherited, attrs} {
		for _, a := range list {
			if allowed[a.Key] {
				all = append(all, a)
			}
		}
	}

	slog.Default().LogAttrs(s.ctx, slog.LevelInfo, "migration_stage", all...)
}

func ctxAttrs(ctx context.Context) []slog.Attr {
	attrs, ok := ctx.Value(ctxKey{}).([]slog.Attr)
	if !ok {
		return nil
	}

	return attrs
}
