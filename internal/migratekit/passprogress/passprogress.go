// Package passprogress tracks the progress of one worker execution for the stall rule of the worker watchdog (#266).
// The worker puts a Tracker into the context of an execution; the copy callbacks tick it, and the code before each
// step that can block enters that step. The heartbeat reads one coherent (stage, sequence) pair at each tick.
package passprogress

import (
	"context"
	"sync"
	"sync/atomic"
)

type ctxKey struct{}

// Snapshot is one coherent state of a Tracker.
type Snapshot struct {
	// Stage is the step that the execution runs.
	Stage string

	// Sequence counts the progress events of the execution. It only grows.
	Sequence uint64
}

// Tracker counts the progress events of one execution. It is safe for concurrent use, it never waits for a lock that
// a step holds across I/O, and every method of a nil Tracker does nothing.
type Tracker struct {
	state atomic.Pointer[Snapshot]

	mu         sync.Mutex
	milestones map[string]bool
}

// New returns a Tracker that starts in stage with sequence 0.
func New(stage string) *Tracker {
	t := &Tracker{milestones: map[string]bool{}}
	t.state.Store(&Snapshot{Stage: stage})

	return t
}

// With returns a context that carries t.
func With(ctx context.Context, t *Tracker) context.Context {
	return context.WithValue(ctx, ctxKey{}, t)
}

// From returns the Tracker of the context, or nil.
func From(ctx context.Context) *Tracker {
	t, _ := ctx.Value(ctxKey{}).(*Tracker)
	return t
}

// Enter records that the execution starts a step, also a step that it ran before: a new step is progress.
func Enter(ctx context.Context, stage string) {
	From(ctx).Enter(stage)
}

// Snapshot returns the current stage and sequence.
func (t *Tracker) Snapshot() Snapshot {
	if t == nil {
		return Snapshot{}
	}

	return *t.state.Load()
}

// Tick records one progress event of the current stage.
func (t *Tracker) Tick() {
	t.update(func(s Snapshot) string { return s.Stage })
}

// Enter records that the execution starts stage. The stage and the next sequence are published together.
func (t *Tracker) Enter(stage string) {
	t.update(func(Snapshot) string { return stage })
}

// Milestone records the progress event of a named milestone once per execution, and reports whether it was new.
func (t *Tracker) Milestone(name string) bool {
	if t == nil {
		return false
	}

	t.mu.Lock()
	seen := t.milestones[name]
	t.milestones[name] = true
	t.mu.Unlock()

	if !seen {
		t.Tick()
	}

	return !seen
}

func (t *Tracker) update(stage func(Snapshot) string) {
	if t == nil {
		return
	}

	for {
		old := t.state.Load()
		next := &Snapshot{Stage: stage(*old), Sequence: old.Sequence + 1}
		if t.state.CompareAndSwap(old, next) {
			return
		}
	}
}
