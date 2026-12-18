package rangecopy

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const testBlock = 512

// testClock is a clock that only the test moves.
type testClock struct {
	mu    sync.Mutex
	at    time.Time
	calls int
}

func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls++
	return c.at
}

func (c *testClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.at = c.at.Add(d)
}

func (c *testClock) Calls() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.calls
}

// sentinelLookalike claims, through its Is method, to be any error with the text of the cancellation sentinel.
type sentinelLookalike struct{}

func (sentinelLookalike) Error() string {
	return errBatchCancelled.Error()
}

func (sentinelLookalike) Is(target error) bool {
	return target.Error() == errBatchCancelled.Error()
}

// uncomparableError is an error value whose comparison panics.
type uncomparableError struct {
	detail any
}

func (e uncomparableError) Error() string {
	return "stopped"
}

// events records the order of the calls that matter for the commit sequence.
type events struct {
	mu   sync.Mutex
	list []string
}

func (e *events) add(name string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.list = append(e.list, name)
}

func (e *events) tail(n int) []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string{}, e.list[max(0, len(e.list)-n):]...)
}

func (e *events) count(name string) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	n := 0
	for _, event := range e.list {
		if event == name {
			n++
		}
	}

	return n
}

type pendingRead struct {
	slot   int
	buf    []byte
	offset int64
}

// fakeReader completes one pending read per Poll, the newest first, so writes arrive out of submission order.
type fakeReader struct {
	t      *testing.T
	events *events
	source []byte
	busy   *sync.Map

	pending []pendingRead
	done    []Completion

	submitted atomic.Int32
	peak      int
	hold      bool
	inSubmit  bool
	submitErr map[int64]error
	readErr   map[int64]error
	pollErr   error
	closeErr  error
	pollAll   bool
	pollFail  func() error

	// completeOnSubmitErr makes a failing Submit first complete the newest pending read, as a real handle can.
	completeOnSubmitErr bool

	// onCompletions runs at the start of every Completions call.
	onCompletions func()
}

func (r *fakeReader) Submit(slot int, buf []byte, offset int64) error {
	err := r.submitErr[offset]
	if err != nil {
		if r.completeOnSubmitErr && len(r.pending) > 0 {
			r.complete()
		}

		return err
	}

	// A slot must not come back before its write was acknowledged.
	_, loaded := r.busy.LoadOrStore(&buf[0], true)
	require.False(r.t, loaded, "buffer reused before its write ended")

	r.submitted.Add(1)
	r.pending = append(r.pending, pendingRead{slot: slot, buf: buf, offset: offset})
	r.peak = max(r.peak, len(r.pending))
	if r.inSubmit {
		r.complete()
	}

	return nil
}

func (r *fakeReader) complete() {
	last := r.pending[len(r.pending)-1]
	r.pending = r.pending[:len(r.pending)-1]
	err := r.readErr[last.offset]
	if err == nil {
		copy(last.buf, r.source[last.offset:])
	}

	r.done = append(r.done, Completion{Slot: last.slot, Err: err})
}

func (r *fakeReader) Poll(timeout time.Duration) error {
	require.NotEmpty(r.t, r.pending, "Poll with nothing in flight")
	if r.pollErr != nil {
		return r.pollErr
	}

	if r.pollFail != nil {
		err := r.pollFail()
		if err != nil {
			return err
		}
	}

	if r.pollAll {
		for len(r.pending) > 0 {
			r.complete()
		}

		return nil
	}

	if r.hold {
		time.Sleep(time.Millisecond)
		return nil
	}

	r.complete()
	return nil
}

func (r *fakeReader) Completions() []Completion {
	if r.onCompletions != nil {
		r.onCompletions()
	}

	done := r.done
	r.done = nil
	return done
}

func (r *fakeReader) Close() error {
	r.events.add("reader-close")
	return r.closeErr
}

type write struct {
	offset int64
	length int
}

type fakeTarget struct {
	events *events
	busy   *sync.Map

	mu     sync.Mutex
	data   []byte
	writes []write

	entered  chan struct{}
	release  chan struct{}
	writeErr map[int64]error
	short    map[int64]int
	syncErr  error
	closeErr error
}

func (w *fakeTarget) WriteAt(p []byte, offset int64) (int, error) {
	if w.entered != nil {
		w.entered <- struct{}{}
		<-w.release
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	w.events.add("write")
	n := len(p)
	short, ok := w.short[offset]
	if ok {
		n = short
	}

	copy(w.data[offset:], p[:n])
	w.writes = append(w.writes, write{offset: offset, length: n})
	w.busy.Delete(&p[0])
	return n, w.writeErr[offset]
}

func (w *fakeTarget) Sync() error {
	w.events.add("sync")
	return w.syncErr
}

func (w *fakeTarget) Close() error {
	w.events.add("target-close")
	return w.closeErr
}

func (w *fakeTarget) written() []write {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]write{}, w.writes...)
}

type fixture struct {
	reader *fakeReader
	target *fakeTarget
	events *events
	copier *Copier
	source []byte
}

// newFixture builds a copier over 64 blocks with requests of 2 blocks.
func newFixture(t *testing.T, inflight int) *fixture {
	t.Helper()
	source := make([]byte, 64*testBlock)
	for i := range source {
		source[i] = byte(i/testBlock + i%251 + 1)
	}

	log := &events{}
	busy := &sync.Map{}
	f := &fixture{
		reader: &fakeReader{t: t, events: log, source: source, busy: busy},
		target: &fakeTarget{events: log, busy: busy, data: make([]byte, len(source))},
		events: log,
		source: source,
	}

	pool := Pool{Release: func() error {
		log.add("release")
		return nil
	}}
	for range inflight + 1 {
		pool.Slots = append(pool.Slots, make([]byte, 2*testBlock))
	}

	copier, err := New(Config{Reader: f.reader, Target: f.target, Pool: pool, Inflight: inflight, Request: 2 * testBlock, Quantum: testBlock, Capacity: int64(len(source))})
	require.NoError(t, err)
	f.copier = copier
	return f
}

// requireCopied checks that exactly the given ranges hold source data and the rest is untouched.
func (f *fixture) requireCopied(t *testing.T, ranges []Range) {
	t.Helper()
	want := make([]byte, len(f.source))
	for _, r := range ranges {
		copy(want[r.Offset:r.Offset+r.Length], f.source[r.Offset:])
	}

	require.Equal(t, want, f.target.data)
}

func blocks(offset int64, length int64) Range {
	return Range{Offset: offset * testBlock, Length: length * testBlock}
}

func TestCopyRanges(t *testing.T) {
	ranges := []Range{blocks(1, 7), blocks(8, 1), blocks(20, 16), blocks(63, 1)}
	ctx := context.Background()

	for _, inflight := range []int{1, 2, 4, 16} {
		f := newFixture(t, inflight)
		var acknowledged int64
		require.NoError(t, f.copier.Copy(ctx, ranges, func(n int64) { acknowledged += n }))
		require.NoError(t, f.copier.Copy(ctx, nil, nil))
		f.requireCopied(t, ranges)
		require.Equal(t, int64(25*testBlock), acknowledged)
		require.Equal(t, min(inflight, 14), f.reader.peak)

		writes := f.target.written()
		require.Len(t, writes, 14)
		if inflight > 1 {
			// The newest read completes first, so the first write is not the first request.
			require.NotEqual(t, int64(testBlock), writes[0].offset)
		}

		require.NoError(t, f.copier.Commit(ctx))
		require.Equal(t, []string{"write", "sync", "reader-close", "target-close", "release"}, f.events.tail(5))
		require.Equal(t, int64(25*testBlock), f.copier.Stats().WrittenBytes)
		require.NoError(t, f.copier.Abort())
		require.Error(t, f.copier.Commit(ctx))
		require.Error(t, f.copier.Copy(ctx, ranges, nil))
		require.Equal(t, 1, f.events.count("reader-close"))
		require.Equal(t, 1, f.events.count("target-close"))
		require.Equal(t, 1, f.events.count("release"))
	}

	t.Run("a read that completes inside Submit", func(t *testing.T) {
		f := newFixture(t, 2)
		f.reader.inSubmit = true
		require.NoError(t, f.copier.Copy(ctx, ranges, nil))
		f.requireCopied(t, ranges)
	})

	t.Run("invalid batches", func(t *testing.T) {
		for _, bad := range [][]Range{
			{blocks(4, 2), blocks(5, 2)},
			{blocks(4, 2), blocks(0, 2)},
			{{Offset: 1, Length: testBlock}},
			{{Offset: 0, Length: testBlock + 1}},
			{blocks(4, 0)},
			{blocks(-1, 2)},
			{blocks(63, 2)},
		} {
			f := newFixture(t, 2)
			require.ErrorContains(t, f.copier.Copy(ctx, bad, nil), "Invalid copy range")
			require.Empty(t, f.target.written())
		}
	})

	t.Run("the depth limit holds while the reads stay in flight", func(t *testing.T) {
		// The first Polls complete nothing, so a free buffer waits while K reads are in flight.
		f := newFixture(t, 2)
		f.reader.hold = true
		polls := 0
		f.reader.pollFail = func() error {
			polls++
			if polls == 3 {
				f.reader.hold = false
			}

			return nil
		}

		require.NoError(t, f.copier.Copy(ctx, ranges, nil))
		f.requireCopied(t, ranges)
		require.Equal(t, 2, f.reader.peak)
	})

	t.Run("a blocked writer stops the admission", func(t *testing.T) {
		f := newFixture(t, 2)
		f.target.entered = make(chan struct{})
		f.target.release = make(chan struct{})
		result := make(chan error, 1)
		go func() { result <- f.copier.Copy(ctx, ranges, nil) }()

		// One buffer is in the blocked write and two wait for the writer; no fourth read can start.
		<-f.target.entered
		require.Eventually(t, func() bool { return f.reader.submitted.Load() == 3 }, 5*time.Second, time.Millisecond)
		require.Never(t, func() bool { return f.reader.submitted.Load() != 3 }, 50*time.Millisecond, time.Millisecond)

		go func() {
			for range f.target.entered {
			}
		}()

		close(f.target.release)
		require.NoError(t, <-result)
		close(f.target.entered)
		f.requireCopied(t, ranges)
		require.Positive(t, f.copier.Stats().SlotWait)
	})

	t.Run("the slot wait ends at the acknowledgement that frees a buffer", func(t *testing.T) {
		f := newFixture(t, 2)
		f.target.entered = make(chan struct{})
		f.target.release = make(chan struct{})
		go func() {
			for range f.target.entered {
			}
		}()

		clock := &testClock{at: time.Unix(1000, 0)}
		f.copier.now = clock.Now

		// Two buffers wait for the blocked writer and the third holds the last read in flight: the owner has no free
		// buffer. In that Poll the writer is released and acknowledges at once, and then the read takes a minute.
		released := false
		f.reader.pollFail = func() error {
			if released || len(f.reader.pending) != 1 || f.reader.submitted.Load() != 3 {
				return nil
			}

			released = true
			close(f.target.release)
			require.Eventually(t, func() bool { return f.events.count("write") >= 2 }, 5*time.Second, time.Millisecond)
			clock.Advance(time.Minute)
			return nil
		}

		require.NoError(t, f.copier.Copy(ctx, []Range{{Offset: 0, Length: 16 * testBlock}}, nil))
		close(f.target.entered)
		require.True(t, released)
		require.Zero(t, f.copier.Stats().SlotWait, "the slow read is not a wait for the writer")
	})

	t.Run("a wait for a free buffer spans several Polls", func(t *testing.T) {
		f := newFixture(t, 2)
		f.target.entered = make(chan struct{})
		f.target.release = make(chan struct{})
		go func() {
			for range f.target.entered {
			}
		}()

		clock := &testClock{at: time.Unix(1000, 0)}
		f.copier.now = clock.Now

		// Two buffers wait for the blocked writer and the third holds a read in flight. Three Polls of ten seconds each
		// complete nothing; then the writer is released.
		starvedPolls := 0
		f.reader.pollFail = func() error {
			if starvedPolls > 3 || len(f.reader.pending) != 1 || f.reader.submitted.Load() != 3 {
				return nil
			}

			starvedPolls++
			if starvedPolls <= 3 {
				f.reader.hold = true
				clock.Advance(10 * time.Second)
				return nil
			}

			f.reader.hold = false
			close(f.target.release)
			require.Eventually(t, func() bool { return f.events.count("write") >= 2 }, 5*time.Second, time.Millisecond)
			return nil
		}

		require.NoError(t, f.copier.Copy(ctx, []Range{{Offset: 0, Length: 16 * testBlock}}, nil))
		close(f.target.entered)
		require.Equal(t, 4, starvedPolls)
		require.Equal(t, 30*time.Second, f.copier.Stats().SlotWait)
	})

	t.Run("a failure ends a wait for a free buffer", func(t *testing.T) {
		errWrite := errors.New("write failed")
		f := newFixture(t, 1)
		f.target.writeErr = map[int64]error{0: errWrite}
		f.target.entered = make(chan struct{})
		f.target.release = make(chan struct{})
		go func() {
			for range f.target.entered {
			}
		}()

		clock := &testClock{at: time.Unix(1000, 0)}
		f.copier.now = clock.Now
		result := make(chan error, 1)
		go func() { result <- f.copier.Copy(ctx, []Range{{Offset: 0, Length: 8 * testBlock}}, nil) }()

		// The first read is in the blocked write and the second waits for it: the owner waits for a free buffer.
		require.Eventually(t, func() bool { return clock.Calls() >= 1 }, 5*time.Second, time.Millisecond)
		clock.Advance(50 * time.Second)
		close(f.target.release)
		require.ErrorIs(t, <-result, errWrite)
		close(f.target.entered)
		require.Equal(t, 50*time.Second, f.copier.Stats().SlotWait)
	})

	t.Run("a reader error that claims to be the cancellation sentinel stays the result", func(t *testing.T) {
		f := newFixture(t, 1)
		f.reader.pollErr = sentinelLookalike{}
		err := f.copier.Copy(ctx, []Range{{Offset: 0, Length: 8 * testBlock}}, nil)
		require.ErrorIs(t, err, sentinelLookalike{})
		require.ErrorContains(t, err, "Failed to poll the reader")
	})

	t.Run("an uncomparable cancellation cause in a Poll is returned without a comparison", func(t *testing.T) {
		f := newFixture(t, 1)
		cancelCtx, cancel := context.WithCancelCause(ctx)
		defer cancel(nil)
		f.reader.pollFail = func() error {
			cancel(uncomparableError{detail: []int{1}})
			return nil
		}

		err := f.copier.Copy(cancelCtx, []Range{{Offset: 0, Length: 8 * testBlock}}, nil)
		var stop uncomparableError
		require.ErrorAs(t, err, &stop)
		require.NotErrorIs(t, err, errBatchCancelled)
	})

	t.Run("an uncomparable cancellation cause is returned without a comparison", func(t *testing.T) {
		f := newFixture(t, 1)
		f.target.entered = make(chan struct{})
		f.target.release = make(chan struct{})
		cancelCtx, cancel := context.WithCancelCause(ctx)
		defer cancel(nil)
		result := make(chan error, 1)
		go func() { result <- f.copier.Copy(cancelCtx, []Range{{Offset: 0, Length: 8 * testBlock}}, nil) }()

		<-f.target.entered
		cancel(uncomparableError{detail: []int{1}})
		close(f.target.release)
		err := <-result
		var stop uncomparableError
		require.ErrorAs(t, err, &stop)
		require.NotErrorIs(t, err, errBatchCancelled)
		close(f.target.entered)
	})

	errInjected := errors.New("injected")
	failures := []struct {
		name    string
		arm     func(*fixture)
		wantErr string
		is      error
		written int64
	}{
		{name: "submit failure", arm: func(f *fixture) { f.reader.submitErr = map[int64]error{3 * testBlock: errInjected} }, wantErr: "Failed to submit a read of 1024 bytes at offset 1536", is: errInjected, written: -1},
		{name: "read failure", arm: func(f *fixture) { f.reader.readErr = map[int64]error{3 * testBlock: errInjected} }, wantErr: "Failed to read 1024 bytes at offset 1536", is: errInjected, written: -1},
		{name: "poll failure", arm: func(f *fixture) { f.reader.pollErr = errInjected }, wantErr: "Failed to poll the reader", is: errInjected},
		{name: "write failure", arm: func(f *fixture) {
			f.reader.inSubmit = true
			f.target.writeErr = map[int64]error{3 * testBlock: errInjected}
			f.target.short = map[int64]int{3 * testBlock: 0}
		}, wantErr: "Failed to write 1024 bytes at offset 1536", is: errInjected, written: 2 * testBlock},
		{name: "short write with an error", arm: func(f *fixture) {
			f.reader.inSubmit = true
			f.target.writeErr = map[int64]error{3 * testBlock: errInjected}
			f.target.short = map[int64]int{3 * testBlock: 100}
		}, wantErr: "Failed to write", is: errInjected, written: 2*testBlock + 100},
		{name: "short write without an error", arm: func(f *fixture) {
			f.reader.inSubmit = true
			f.target.short = map[int64]int{3 * testBlock: testBlock}
		}, wantErr: "Failed to write", is: io.ErrShortWrite, written: 3 * testBlock},
	}

	for _, tc := range failures {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t, 2)
			tc.arm(f)
			err := f.copier.Copy(ctx, ranges, nil)
			require.ErrorContains(t, err, tc.wantErr)
			require.ErrorIs(t, err, tc.is)
			if tc.written >= 0 {
				require.Equal(t, tc.written, f.copier.Stats().WrittenBytes)
			}

			// The failed request never reaches the target as a full write.
			for _, w := range f.target.written() {
				require.False(t, w.offset == 3*testBlock && w.length == 2*testBlock)
			}

			// A failed copier takes no batch and cannot commit; the cleanup runs once and releases last.
			require.Error(t, f.copier.Copy(ctx, ranges, nil))
			require.ErrorIs(t, f.copier.Commit(ctx), tc.is)
			require.NoError(t, f.copier.Abort())
			require.Zero(t, f.events.count("sync"))
			require.Equal(t, []string{"reader-close", "target-close", "release"}, f.events.tail(3))
			require.Equal(t, 1, f.events.count("release"))
		})
	}

	t.Run("cancellation with reads in flight", func(t *testing.T) {
		f := newFixture(t, 4)
		f.reader.hold = true
		errStop := errors.New("sibling failed")
		cancelCtx, cancel := context.WithCancelCause(ctx)
		result := make(chan error, 1)
		go func() { result <- f.copier.Copy(cancelCtx, ranges, nil) }()

		require.Eventually(t, func() bool { return f.reader.submitted.Load() == 4 }, 5*time.Second, time.Millisecond)
		cancel(errStop)
		require.ErrorIs(t, <-result, errStop)
		require.Len(t, f.reader.pending, 4)
		require.Empty(t, f.target.written())
		require.ErrorIs(t, f.copier.Commit(cancelCtx), errStop)
		require.Equal(t, []string{"reader-close", "target-close", "release"}, f.events.tail(3))
	})

	t.Run("cancellation during a blocked write", func(t *testing.T) {
		// The writer picks between the queue and the stop signal at random, so the case runs several times.
		for range 10 {
			f := newFixture(t, 1)
			f.target.entered = make(chan struct{}, 1)
			f.target.release = make(chan struct{})
			errStop := errors.New("worker shutdown")
			cancelCtx, cancel := context.WithCancelCause(ctx)
			result := make(chan error, 1)
			go func() { result <- f.copier.Copy(cancelCtx, []Range{blocks(0, 2), blocks(4, 2)}, nil) }()

			// Both buffers are with the writer and nothing is in flight; the copy still sees the cancellation.
			<-f.target.entered
			require.Eventually(t, func() bool { return f.reader.submitted.Load() == 2 }, 5*time.Second, time.Millisecond)
			cancel(errStop)

			// The copy returns only after the active write returned; the queued read is discarded.
			require.Never(t, func() bool { return len(result) != 0 }, 10*time.Millisecond, time.Millisecond)
			close(f.target.release)
			require.ErrorIs(t, <-result, errStop)
			require.Len(t, f.target.written(), 1)
			require.Equal(t, int64(2*testBlock), f.copier.Stats().WrittenBytes)
			require.NoError(t, f.copier.Abort())
		}
	})

	commits := []struct {
		name string
		arm  func(*fixture, context.CancelCauseFunc)
		tail []string
	}{
		{name: "flush failure", arm: func(f *fixture, _ context.CancelCauseFunc) { f.target.syncErr = errInjected }, tail: []string{"sync", "reader-close", "target-close", "release"}},
		{name: "target close failure", arm: func(f *fixture, _ context.CancelCauseFunc) { f.target.closeErr = errInjected }, tail: []string{"sync", "reader-close", "target-close", "release"}},
		{name: "reader close failure", arm: func(f *fixture, _ context.CancelCauseFunc) { f.reader.closeErr = errInjected }, tail: []string{"sync", "reader-close", "target-close", "release"}},
		{name: "release failure", arm: func(f *fixture, _ context.CancelCauseFunc) {
			f.copier.pool.Release = func() error {
				f.events.add("release")
				return errInjected
			}
		}, tail: []string{"sync", "reader-close", "target-close", "release"}},
		{name: "cancellation before the flush", arm: func(_ *fixture, cancel context.CancelCauseFunc) { cancel(errInjected) }, tail: []string{"write", "reader-close", "target-close", "release"}},
	}

	for _, tc := range commits {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t, 2)
			cancelCtx, cancel := context.WithCancelCause(ctx)
			defer cancel(nil)
			require.NoError(t, f.copier.Copy(cancelCtx, ranges, nil))
			tc.arm(f, cancel)
			require.ErrorIs(t, f.copier.Commit(cancelCtx), errInjected)
			require.Equal(t, tc.tail, f.events.tail(4))
			require.NoError(t, f.copier.Abort())
			require.Equal(t, 1, f.events.count("release"))
		})
	}
}

func TestCopyFirstCause(t *testing.T) {
	ctx := context.Background()
	ranges := []Range{blocks(1, 7)}

	t.Run("a read that fails inside Submit is the cause, not the next Submit", func(t *testing.T) {
		errRead := errors.New("read failed")
		errSubmit := errors.New("submit failed")
		f := newFixture(t, 2)
		f.reader.inSubmit = true
		f.reader.readErr = map[int64]error{testBlock: errRead}
		f.reader.submitErr = map[int64]error{3 * testBlock: errSubmit}

		err := f.copier.Copy(ctx, ranges, nil)
		require.ErrorIs(t, err, errRead)
		require.NotErrorIs(t, err, errSubmit)
		require.Empty(t, f.target.written())
	})

	t.Run("a write failure stays the cause when Poll fails after it", func(t *testing.T) {
		errWrite := errors.New("write failed")
		errPoll := errors.New("poll failed")
		f := newFixture(t, 2)
		f.target.writeErr = map[int64]error{3 * testBlock: errWrite}
		f.target.entered = make(chan struct{})
		f.target.release = make(chan struct{})
		writerFailed := make(chan struct{})
		f.copier.writerFailed = func() { close(writerFailed) }
		polls := 0
		f.reader.pollFail = func() error {
			polls++
			if polls == 1 {
				// The newest read completes and goes to the writer, which blocks in its write.
				return nil
			}

			// The other reads stay in flight, so the owner keeps polling until the write is entered. The owner is
			// inside Poll: only now the blocked write may fail, and this Poll fails after it.
			f.reader.hold = true
			select {
			case <-f.target.entered:
				close(f.target.release)
				select {
				case <-writerFailed:
				case <-time.After(5 * time.Second):
					t.Error("the writer did not report its failure")
				}

				return errPoll
			default:
				return nil
			}
		}

		err := f.copier.Copy(ctx, ranges, nil)
		require.ErrorIs(t, err, errWrite)
		require.ErrorIs(t, err, errPoll)
		require.Less(t, strings.Index(err.Error(), errWrite.Error()), strings.Index(err.Error(), errPoll.Error()), "the write failure cancelled the batch first")
	})

	t.Run("a Poll failure stays in the result when the writer fails before the owner records it", func(t *testing.T) {
		errWrite := errors.New("write failed")
		errPoll := errors.New("poll failed")
		f := newFixture(t, 2)
		f.target.writeErr = map[int64]error{3 * testBlock: errWrite}
		f.target.entered = make(chan struct{})
		f.target.release = make(chan struct{})
		writerFailed := make(chan struct{})
		f.copier.writerFailed = func() { close(writerFailed) }
		polls := 0
		pollFailed := false
		f.reader.pollFail = func() error {
			polls++
			if polls == 1 {
				return nil
			}

			f.reader.hold = true
			select {
			case <-f.target.entered:
				pollFailed = true
				return errPoll
			default:
				return nil
			}
		}

		// The Poll failed; the write fails while the owner reads the completions, before it records its failure.
		released := false
		f.reader.onCompletions = func() {
			if !pollFailed || released {
				return
			}

			released = true
			close(f.target.release)
			select {
			case <-writerFailed:
			case <-time.After(5 * time.Second):
				t.Error("the writer did not report its failure")
			}
		}

		err := f.copier.Copy(ctx, ranges, nil)
		require.ErrorIs(t, err, errPoll)
		require.ErrorIs(t, err, errWrite)
	})

	for _, failPoll := range []bool{true, false} {
		t.Run(fmt.Sprintf("a read failure seen after a write failure stays in the result (Poll fails: %t)", failPoll), func(t *testing.T) {
			errRead := errors.New("read failed")
			errWrite := errors.New("write failed")
			errPoll := errors.New("poll failed")
			f := newFixture(t, 2)
			f.reader.readErr = map[int64]error{5 * testBlock: errRead}
			f.target.writeErr = map[int64]error{3 * testBlock: errWrite}
			f.target.entered = make(chan struct{})
			f.target.release = make(chan struct{})
			writerFailed := make(chan struct{})
			f.copier.writerFailed = func() { close(writerFailed) }
			polls := 0
			f.reader.pollFail = func() error {
				polls++
				if polls == 1 {
					return nil
				}

				// In one Poll the read at block 5 fails, then the blocked write fails; then Poll fails or returns.
				f.reader.hold = true
				select {
				case <-f.target.entered:
					f.reader.complete()
					close(f.target.release)
					select {
					case <-writerFailed:
					case <-time.After(5 * time.Second):
						t.Error("the writer did not report its failure")
					}

					if failPoll {
						return errPoll
					}

					return nil
				default:
					return nil
				}
			}

			err := f.copier.Copy(ctx, ranges, nil)
			require.ErrorIs(t, err, errRead)
			require.ErrorIs(t, err, errWrite)
			require.NotErrorIs(t, err, errPoll)
		})
	}

	t.Run("a read failure recorded during a failing Poll is the cause", func(t *testing.T) {
		errRead := errors.New("read failed")
		errPoll := errors.New("poll failed")
		f := newFixture(t, 1)
		f.reader.readErr = map[int64]error{testBlock: errRead}
		f.reader.pollFail = func() error {
			f.reader.complete()
			return errPoll
		}

		err := f.copier.Copy(ctx, []Range{blocks(1, 2)}, nil)
		require.ErrorIs(t, err, errRead)
		require.NotErrorIs(t, err, errPoll)
		require.Equal(t, 1, strings.Count(err.Error(), errRead.Error()), "the read failure is reported once")
		require.Empty(t, f.target.written())
	})

	t.Run("a read failure in a completion batch after a write failure stays in the result", func(t *testing.T) {
		errRead := errors.New("read failed")
		errWrite := errors.New("write failed")
		f := newFixture(t, 2)
		f.reader.readErr = map[int64]error{5 * testBlock: errRead}
		f.target.writeErr = map[int64]error{3 * testBlock: errWrite}
		f.target.entered = make(chan struct{})
		f.target.release = make(chan struct{})
		writerFailed := make(chan struct{})
		f.copier.writerFailed = func() { close(writerFailed) }
		polls := 0
		completed := false
		f.reader.pollFail = func() error {
			polls++
			if polls == 1 || completed {
				return nil
			}

			// The read at block 5 fails in this Poll while the write is still blocked.
			f.reader.hold = true
			select {
			case <-f.target.entered:
				f.reader.complete()
				completed = true
				return nil
			default:
				return nil
			}
		}

		// The write fails after the owner checked the cancellation and before it reads the batch.
		released := false
		f.reader.onCompletions = func() {
			if !completed || released {
				return
			}

			released = true
			close(f.target.release)
			select {
			case <-writerFailed:
			case <-time.After(5 * time.Second):
				t.Error("the writer did not report its failure")
			}
		}

		err := f.copier.Copy(ctx, ranges, nil)
		require.ErrorIs(t, err, errRead)
		require.ErrorIs(t, err, errWrite)
		require.Equal(t, 1, strings.Count(err.Error(), errRead.Error()), "the read failure is reported once")
	})

	t.Run("a read failure recorded during a failing Submit is the cause", func(t *testing.T) {
		errRead := errors.New("read failed")
		errSubmit := errors.New("submit failed")
		f := newFixture(t, 2)
		f.reader.completeOnSubmitErr = true
		f.reader.readErr = map[int64]error{testBlock: errRead}
		f.reader.submitErr = map[int64]error{3 * testBlock: errSubmit}

		err := f.copier.Copy(ctx, ranges, nil)
		require.ErrorIs(t, err, errRead)
		require.NotErrorIs(t, err, errSubmit)
		require.Empty(t, f.target.written())
	})

	t.Run("a failed read in a completion batch stops the batch before any write", func(t *testing.T) {
		errRead := errors.New("read failed")
		for range 20 {
			f := newFixture(t, 2)
			f.reader.pollAll = true
			f.reader.readErr = map[int64]error{testBlock: errRead}

			// Both reads complete in one Poll, the newest first: a good read, then the failed one.
			err := f.copier.Copy(ctx, ranges, nil)
			require.ErrorIs(t, err, errRead)
			require.Empty(t, f.target.written())
		}
	})

	t.Run("the written byte count cannot overflow", func(t *testing.T) {
		f := newFixture(t, 2)
		f.copier.written.Store(math.MaxInt64 - testBlock)
		require.ErrorContains(t, f.copier.Copy(ctx, []Range{blocks(0, 2)}, nil), "would overflow")
		require.Empty(t, f.target.written())
	})
}

func TestCopyPages(t *testing.T) {
	ctx := context.Background()
	capacity := int64(64 * testBlock)

	// pager answers the scan from a list of pages and records the requested offsets.
	pager := func(pages []Page, asked *[]int64) func(context.Context, int64) (Page, error) {
		return func(_ context.Context, offset int64) (Page, error) {
			*asked = append(*asked, offset)
			if len(*asked) > len(pages) {
				return Page{}, errors.New("no more pages")
			}

			return pages[len(*asked)-1], nil
		}
	}

	t.Run("a delta over several pages", func(t *testing.T) {
		f := newFixture(t, 4)
		var asked, positions []int64
		var warnings []string
		pages := []Page{
			{Start: 0, Length: 8 * testBlock, Areas: []Range{{Offset: 10 * testBlock, Length: 2 * testBlock}}},
			{Start: 8 * testBlock, Length: 8 * testBlock, Areas: []Range{{Offset: 8 * testBlock, Length: 3 * testBlock}}},
			{Start: 16 * testBlock, Length: 16 * testBlock},
			{Start: 30 * testBlock, Length: 34 * testBlock, Areas: []Range{{Offset: 63*testBlock + 1, Length: 10}, {Offset: 40 * testBlock, Length: 9 * testBlock}}},
		}

		changed, err := f.copier.CopyPages(ctx, Scan{
			Capacity: capacity,
			Query:    pager(pages, &asked),
			Progress: func(position int64) { positions = append(positions, position) },
			Warn:     func(message string) { warnings = append(warnings, message) },
		})
		require.NoError(t, err)
		require.Equal(t, []int64{0, 8 * testBlock, 16 * testBlock, 32 * testBlock}, asked)
		require.Equal(t, int64(14*testBlock+10), changed)
		require.Len(t, warnings, 2)

		// The range 10-12 is written by both pages and 8-12 is complete; a repeated write only costs bytes.
		f.requireCopied(t, []Range{blocks(8, 4), blocks(40, 9), blocks(63, 1)})
		require.Equal(t, int64(15*testBlock), f.copier.Stats().WrittenBytes)

		require.Equal(t, capacity, positions[len(positions)-1])
		ends := 0
		for i, position := range positions {
			if position == capacity {
				ends++
			}

			if i > 0 {
				require.GreaterOrEqual(t, position, positions[i-1])
			}
		}

		require.Equal(t, 1, ends, "the end of the disk is reported once")

		require.NoError(t, f.copier.Commit(ctx))
		require.Equal(t, []string{"write", "sync", "reader-close", "target-close", "release"}, f.events.tail(5))
	})

	t.Run("an empty delta still commits", func(t *testing.T) {
		f := newFixture(t, 4)
		var asked []int64
		changed, err := f.copier.CopyPages(ctx, Scan{Capacity: capacity, Query: pager([]Page{{Start: 0, Length: capacity}}, &asked)})
		require.NoError(t, err)
		require.Zero(t, changed)
		require.NoError(t, f.copier.Commit(ctx))
		require.Equal(t, []string{"sync", "reader-close", "target-close", "release"}, f.events.tail(5))
	})

	failures := []struct {
		name    string
		pages   []Page
		arm     func(*fixture)
		wantErr string
		asked   int
		changed int64
		written int64
	}{
		{name: "query failure", pages: []Page{{Start: 0, Length: 8 * testBlock}}, wantErr: "no more pages", asked: 2},
		{name: "page with a gap", pages: []Page{{Start: 0, Length: 8 * testBlock}, {Start: 9 * testBlock, Length: testBlock}}, wantErr: "after the requested offset", asked: 2},
		{name: "page that does not advance", pages: []Page{{Start: 0, Length: 8 * testBlock}, {Start: 0, Length: 8 * testBlock}}, wantErr: "does not advance", asked: 2},
		{
			name: "write failure after partial writes",
			pages: []Page{
				{Start: 0, Length: 8 * testBlock, Areas: []Range{blocks(0, 2)}},
				{Start: 8 * testBlock, Length: 8 * testBlock, Areas: []Range{blocks(8, 2)}},
				{Start: 16 * testBlock, Length: 48 * testBlock},
			},
			arm: func(f *fixture) {
				f.target.writeErr = map[int64]error{8 * testBlock: errors.New("target failed")}
				f.target.short = map[int64]int{8 * testBlock: testBlock}
			},
			wantErr: "target failed",
			asked:   2,
			changed: 4 * testBlock,
			written: 3 * testBlock,
		},
	}

	for _, tc := range failures {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t, 4)
			if tc.arm != nil {
				tc.arm(f)
			}

			var asked []int64
			changed, err := f.copier.CopyPages(ctx, Scan{Capacity: capacity, Query: pager(tc.pages, &asked)})
			require.ErrorContains(t, err, tc.wantErr)
			require.Len(t, asked, tc.asked)
			require.Equal(t, tc.changed, changed)
			require.NoError(t, f.copier.Abort())
			require.Equal(t, tc.written, f.copier.Stats().WrittenBytes)
			require.Zero(t, f.events.count("sync"))
		})
	}

	t.Run("cancellation between pages", func(t *testing.T) {
		f := newFixture(t, 4)
		errStop := errors.New("stopped")
		cancelCtx, cancel := context.WithCancelCause(ctx)
		var asked int
		_, err := f.copier.CopyPages(cancelCtx, Scan{Capacity: capacity, Query: func(context.Context, int64) (Page, error) {
			asked++
			cancel(errStop)
			return Page{Start: 0, Length: 8 * testBlock, Areas: []Range{blocks(0, 2)}}, nil
		}})
		require.ErrorIs(t, err, errStop)
		require.Equal(t, 1, asked)
		require.Empty(t, f.target.written())
	})
}
