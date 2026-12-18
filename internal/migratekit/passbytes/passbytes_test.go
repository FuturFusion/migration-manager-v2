package passbytes

import (
	"context"
	"math"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

func ptr(v int64) *int64 {
	return &v
}

func TestCounter(t *testing.T) {
	tests := []struct {
		name   string
		record func(c *Counter)
		want   *int64
	}{
		{name: "nothing recorded", record: func(*Counter) {}, want: nil},
		{name: "one incremental copy", record: func(c *Counter) { c.Incremental(100) }, want: ptr(100)},
		{name: "incremental copies are summed", record: func(c *Counter) { c.Incremental(100); c.Incremental(23) }, want: ptr(123)},
		{name: "no change is zero, not unknown", record: func(c *Counter) { c.Incremental(0) }, want: ptr(0)},
		{name: "a full copy makes the pass unknown", record: func(c *Counter) { c.Incremental(100); c.Unknown() }, want: nil},
		{name: "a negative count makes the pass unknown", record: func(c *Counter) { c.Incremental(-1); c.Incremental(5) }, want: nil},
		{name: "unknown stays unknown after a zero", record: func(c *Counter) { c.Unknown(); c.Incremental(0) }, want: nil},
		{name: "an overflow makes the pass unknown", record: func(c *Counter) { c.Incremental(math.MaxInt64); c.Incremental(1) }, want: nil},
		{name: "the largest sum is known", record: func(c *Counter) { c.Incremental(math.MaxInt64 - 1); c.Incremental(1) }, want: ptr(math.MaxInt64)},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx, c := With(context.Background())
			require.Same(t, c, From(ctx))
			tc.record(c)
			require.Equal(t, tc.want, c.Value())
		})
	}
}

func TestCounterNil(t *testing.T) {
	c := From(context.Background())
	require.Nil(t, c)

	// Every method of a nil Counter does nothing.
	c.Incremental(5)
	c.Unknown()
	require.Nil(t, c.Value())
}

func TestCounterConcurrent(t *testing.T) {
	_, c := With(context.Background())

	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 100 {
				c.Incremental(1)
			}
		}()
	}

	wg.Wait()
	require.Equal(t, ptr(800), c.Value())
}
