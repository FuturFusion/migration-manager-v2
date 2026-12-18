// Package passbytes counts the bytes that changed at the source during one import pass, for the daemon's top-up
// stopping rule. The worker puts a Counter into the context of a pass; each disk copy records itself when its data is
// copied, before its change ID is written.
package passbytes

import (
	"context"
	"math"
	"sync"
)

type ctxKey struct{}

// Counter sums the changed bytes of the incremental copies of one pass. It is safe for concurrent use, and every
// method of a nil Counter does nothing.
type Counter struct {
	mu       sync.Mutex
	total    int64
	recorded bool
	unknown  bool
}

// With returns a context that carries a new Counter, and the Counter.
func With(ctx context.Context) (context.Context, *Counter) {
	c := &Counter{}
	return context.WithValue(ctx, ctxKey{}, c), c
}

// From returns the Counter of the context, or nil.
func From(ctx context.Context) *Counter {
	c, _ := ctx.Value(ctxKey{}).(*Counter)
	return c
}

// Incremental records a completed incremental copy with the bytes that change tracking reported as changed. A
// negative count or an overflow makes the pass total unknown.
func (c *Counter) Incremental(changed int64) {
	if c == nil {
		return
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	c.recorded = true
	if changed < 0 || c.total > math.MaxInt64-changed {
		c.unknown = true
		return
	}

	c.total += changed
}

// Unknown records a completed copy whose changed bytes are not known, such as a full copy: the pass total becomes
// unknown.
func (c *Counter) Unknown() {
	if c == nil {
		return
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	c.recorded = true
	c.unknown = true
}

// Value returns the total, or nil when it is unknown or when no copy was recorded.
func (c *Counter) Value() *int64 {
	if c == nil {
		return nil
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.unknown || !c.recorded {
		return nil
	}

	v := c.total
	return &v
}
