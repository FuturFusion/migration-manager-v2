package passprogress

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestTracker(t *testing.T) {
	tracker := New("prepare")
	require.Equal(t, Snapshot{Stage: "prepare"}, tracker.Snapshot())

	// A tick and a stage entry are progress; a stage entered again is progress too.
	tracker.Tick()
	require.Equal(t, Snapshot{Stage: "prepare", Sequence: 1}, tracker.Snapshot())
	tracker.Enter("copy")
	require.Equal(t, Snapshot{Stage: "copy", Sequence: 2}, tracker.Snapshot())
	tracker.Enter("copy")
	require.Equal(t, Snapshot{Stage: "copy", Sequence: 3}, tracker.Snapshot())

	// A milestone counts once per execution.
	require.True(t, tracker.Milestone("publish disk1"))
	require.False(t, tracker.Milestone("publish disk1"))
	require.True(t, tracker.Milestone("publish disk2"))
	require.Equal(t, Snapshot{Stage: "copy", Sequence: 5}, tracker.Snapshot())
}

func TestTrackerContext(t *testing.T) {
	// No tracker in the context: every call does nothing.
	ctx := context.Background()
	require.Nil(t, From(ctx))
	Enter(ctx, "copy")
	From(ctx).Tick()
	require.False(t, From(ctx).Milestone("x"))
	require.Equal(t, Snapshot{}, From(ctx).Snapshot())

	tracker := New("prepare")
	ctx = With(ctx, tracker)
	require.Same(t, tracker, From(ctx))
	Enter(ctx, "vcenter_task")
	require.Equal(t, Snapshot{Stage: "vcenter_task", Sequence: 1}, tracker.Snapshot())
}

func TestTrackerConcurrent(t *testing.T) {
	// Ticks of parallel disks and stage entries are all counted, and a snapshot is always one coherent pair.
	tracker := New("copy")
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 1000 {
				tracker.Tick()
			}
		})
	}

	wg.Go(func() {
		for range 1000 {
			tracker.Enter("copy")
			if tracker.Snapshot().Stage != "copy" {
				t.Error("A snapshot showed another stage")
			}
		}
	})

	wg.Wait()
	require.Equal(t, Snapshot{Stage: "copy", Sequence: 9000}, tracker.Snapshot())
}
