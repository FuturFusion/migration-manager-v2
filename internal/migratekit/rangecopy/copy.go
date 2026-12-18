package rangecopy

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"math/bits"
	"sync/atomic"
	"time"
)

// pollInterval bounds one Poll, so a writer failure and a cancellation are seen in time.
const pollInterval = 20 * time.Millisecond

// errBatchCancelled marks a step that ended only because the batch was cancelled: the cause is the result, and no
// error value of a caller is compared.
var errBatchCancelled = errors.New("The batch was cancelled")

// Completion reports the end of one submitted read.
type Completion struct {
	Slot int
	Err  error
}

// Reader reads asynchronously. One goroutine, the owner of the copy, makes every call.
type Reader interface {
	// Submit starts a read of len(buf) bytes at offset into buf. After an error the reader holds no reference to buf.
	Submit(slot int, buf []byte, offset int64) error

	// Poll drives the reads in flight for at most timeout. It is called only while a read is in flight.
	Poll(timeout time.Duration) error

	// Completions returns the reads that ended since the last call, also those that ended inside Submit.
	Completions() []Completion

	// Close ends the reader without waiting for reads in flight. When it returns, the reader runs no completion
	// and accesses no buffer any more. It is called exactly once.
	Close() error
}

// Target is the destination of a copy.
type Target interface {
	io.WriterAt
	Sync() error
	Close() error
}

// Pool holds the buffers of a copy; Release frees them and runs after the reader closed and the writer ended.
type Pool struct {
	Slots   [][]byte
	Release func() error
}

// Config describes one copier. The copier owns Reader, Target and Pool once New returned without error.
type Config struct {
	Reader Reader
	Target Target
	Pool   Pool

	// Inflight is the number of reads in flight; the pool needs at least one slot more.
	Inflight int

	// Request is the size of a full request; every slot holds at least that many bytes.
	Request int64

	// Quantum divides every offset and length; 0 means no alignment rule.
	Quantum int64

	// Capacity is the size of the disk; every range must end within it. 0 means no bound.
	Capacity int64
}

// Stats are the counters of a copier.
type Stats struct {
	// WrittenBytes is the sum of the byte counts that the target reported, partial writes included.
	WrittenBytes int64

	// SlotWait is the time the owner had a request ready and waited for a free slot.
	SlotWait time.Duration

	// WriterIdle is the time the writer waited for a completed read during a batch.
	WriterIdle time.Duration
}

const (
	slotFree = iota
	slotReading
	slotQueued
)

type job struct {
	slot   int
	offset int64
	length int
}

type ack struct {
	slot int
	n    int

	// at is the time of the acknowledgement; it ends a wait for a free buffer.
	at time.Time
}

// Copier copies range lists with one reader, one writer goroutine and a fixed slot pool. One goroutine uses it.
type Copier struct {
	reader   Reader
	target   Target
	pool     Pool
	inflight int
	request  int64
	quantum  int64
	capacity int64

	jobs  []job
	state []uint8
	free  []int

	written    atomic.Int64
	slotWait   time.Duration
	writerIdle time.Duration

	failed error
	closed bool

	// writerFailed, if set, runs after the writer reported its failure; tests use it to order events.
	writerFailed func()

	// now is the clock of the wait counters; tests replace it.
	now func() time.Time
}

// New validates the configuration and returns a copier. On error the caller still owns the reader, target and pool.
func New(cfg Config) (*Copier, error) {
	if cfg.Reader == nil || cfg.Target == nil {
		return nil, errors.New("Range copier needs a reader and a target")
	}

	if cfg.Inflight < 1 || cfg.Inflight > MaxInflight {
		return nil, fmt.Errorf("Range copier supports 1 to %d reads in flight, not %d", MaxInflight, cfg.Inflight)
	}

	if cfg.Quantum == 0 {
		cfg.Quantum = 1
	}

	if cfg.Request < 1 || cfg.Request > math.MaxInt32 || cfg.Quantum < 1 || cfg.Request%cfg.Quantum != 0 {
		return nil, fmt.Errorf("Invalid request size %d for the quantum %d", cfg.Request, cfg.Quantum)
	}

	if cfg.Capacity < 0 || cfg.Capacity%cfg.Quantum != 0 {
		return nil, fmt.Errorf("Invalid capacity %d for the quantum %d", cfg.Capacity, cfg.Quantum)
	}

	if len(cfg.Pool.Slots) < cfg.Inflight+1 {
		return nil, fmt.Errorf("Range copier needs %d buffers, not %d", cfg.Inflight+1, len(cfg.Pool.Slots))
	}

	c := &Copier{
		reader:   cfg.Reader,
		target:   cfg.Target,
		pool:     cfg.Pool,
		inflight: cfg.Inflight,
		request:  cfg.Request,
		quantum:  cfg.Quantum,
		capacity: cfg.Capacity,
		jobs:     make([]job, len(cfg.Pool.Slots)),
		state:    make([]uint8, len(cfg.Pool.Slots)),
		free:     make([]int, 0, len(cfg.Pool.Slots)),
		now:      time.Now,
	}

	for i, slot := range cfg.Pool.Slots {
		if int64(len(slot)) < cfg.Request {
			return nil, fmt.Errorf("Buffer %d holds %d bytes, less than the request size %d", i, len(slot), cfg.Request)
		}

		c.free = append(c.free, i)
	}

	return c, nil
}

// Stats returns the counters; the values are final after Commit or Abort.
func (c *Copier) Stats() Stats {
	return Stats{WrittenBytes: c.written.Load(), SlotWait: c.slotWait, WriterIdle: c.writerIdle}
}

// Copy copies one batch of sorted, non-overlapping ranges and returns when every write is acknowledged.
// Writes happen in completion order. onWritten runs on the calling goroutine for each acknowledged write.
// After an error the copier accepts no further batch and must be ended with Abort.
func (c *Copier) Copy(ctx context.Context, ranges []Range, onWritten func(int64)) error {
	if c.closed {
		return errors.New("Range copier is closed")
	}

	if c.failed != nil {
		return fmt.Errorf("Range copier failed earlier: %w", c.failed)
	}

	expected, err := c.check(ranges)
	if err == nil && expected > math.MaxInt64-c.written.Load() {
		err = errors.New("The written byte count of the copy would overflow")
	}

	if err == nil && ctx.Err() != nil {
		err = context.Cause(ctx)
	}

	if err == nil && expected > 0 {
		err = c.run(ctx, ranges, expected, onWritten)
	}

	if err != nil {
		c.failed = err
	}

	return err
}

// check validates a batch and returns its byte count.
func (c *Copier) check(ranges []Range) (int64, error) {
	var total, end int64
	for _, r := range ranges {
		if r.Offset < end || r.Length <= 0 || r.Length > math.MaxInt64-r.Offset || r.Offset%c.quantum != 0 || r.Length%c.quantum != 0 {
			return 0, fmt.Errorf("Invalid copy range at %d with length %d", r.Offset, r.Length)
		}

		if c.capacity > 0 && r.Length > c.capacity-r.Offset {
			return 0, fmt.Errorf("Invalid copy range at %d with length %d: outside the capacity %d", r.Offset, r.Length, c.capacity)
		}

		// Ranges are disjoint and end below MaxInt64, so the total cannot overflow.
		end = r.Offset + r.Length
		total += r.Length
	}

	return total, nil
}

// run is the owner loop of one batch: it submits reads, hands completed reads to the writer and frees acknowledged slots.
func (c *Copier) run(ctx context.Context, ranges []Range, expected int64, onWritten func(int64)) error {
	// The first failure of the owner or of the writer cancels this context; its cause is the error of the batch.
	ctx, fail := context.WithCancelCause(ctx)
	defer fail(nil)

	work := make(chan job, len(c.state))
	acks := make(chan ack, len(c.state))
	stop := make(chan struct{})
	done := make(chan time.Duration, 1)
	go c.write(ctx, fail, work, acks, stop, done)

	var index, reading, queued int
	var consumed, acked int64

	// starvedSince is the start of a wait for a free buffer; the acknowledgement that frees one ends it.
	var starvedSince time.Time

	// acknowledge frees the slot of a finished write.
	acknowledge := func(a ack) {
		if !starvedSince.IsZero() {
			c.slotWait += max(a.at.Sub(starvedSince), 0)
			starvedSince = time.Time{}
		}

		queued--
		c.state[a.slot] = slotFree
		c.free = append(c.free, a.slot)
		acked += int64(a.n)
		if onWritten != nil {
			onWritten(int64(a.n))
		}
	}

	readFailed := func(slot int, err error) error {
		finished := c.jobs[slot]
		return fmt.Errorf("Failed to read %d bytes at offset %d: %w", finished.length, finished.offset, err)
	}

	// recorded returns the first failed read that the reader recorded before err happened, or err: a Submit or Poll
	// that fails right after a failed read must not hide that read.
	recorded := func(err error) error {
		for _, completion := range c.reader.Completions() {
			if completion.Err == nil || completion.Slot < 0 || completion.Slot >= len(c.jobs) {
				continue
			}

			return readFailed(completion.Slot, completion.Err)
		}

		return err
	}

	// step does one round of admission, completion handling and waiting; it reports the end of the batch.
	step := func() (bool, error) {
		// A read that failed in the Poll before the cancellation is still recorded: it stays in the result.
		if ctx.Err() != nil {
			return false, recorded(errBatchCancelled)
		}

		if reading < c.inflight && len(c.free) > 0 && index < len(ranges) {
			r := ranges[index]
			next := job{slot: c.free[len(c.free)-1], offset: r.Offset + consumed, length: int(min(c.request, r.Length-consumed))}
			consumed += int64(next.length)
			if consumed == r.Length {
				index++
				consumed = 0
			}

			c.free = c.free[:len(c.free)-1]
			c.jobs[next.slot] = next
			c.state[next.slot] = slotReading
			reading++
			err := c.reader.Submit(next.slot, c.pool.Slots[next.slot][:next.length], next.offset)
			if err != nil {
				return false, recorded(fmt.Errorf("Failed to submit a read of %d bytes at offset %d: %w", next.length, next.offset, err))
			}
		}

		// The whole batch is checked first, so a failed read stops the batch before any of its reads is written.
		batch := c.reader.Completions()
		for _, completion := range batch {
			if completion.Slot < 0 || completion.Slot >= len(c.state) || c.state[completion.Slot] != slotReading {
				return false, fmt.Errorf("Reader completed the unknown read %d", completion.Slot)
			}

			reading--
			c.state[completion.Slot] = slotQueued
			if completion.Err != nil {
				return false, readFailed(completion.Slot, completion.Err)
			}
		}

		for _, completion := range batch {
			// The channel holds every slot, so this send never blocks.
			queued++
			work <- c.jobs[completion.Slot]
		}

		for drained := false; !drained; {
			select {
			case a := <-acks:
				acknowledge(a)

			default:
				drained = true
			}
		}

		if index == len(ranges) && reading == 0 && queued == 0 {
			return true, nil
		}

		// A completion or an acknowledgement made room for a further read.
		if reading < c.inflight && len(c.free) > 0 && index < len(ranges) {
			return false, nil
		}

		starved := index < len(ranges) && reading < c.inflight && len(c.free) == 0
		if starved && starvedSince.IsZero() {
			starvedSince = c.now()
		}

		if reading > 0 {
			err := c.reader.Poll(pollInterval)
			if err != nil {
				return false, recorded(fmt.Errorf("Failed to poll the reader: %w", err))
			}

			return false, nil
		}

		// Nothing is in flight, so the next event is a write acknowledgement or the cancellation.
		select {
		case a := <-acks:
			acknowledge(a)
			return false, nil
		case <-ctx.Done():
			return false, errBatchCancelled
		}
	}

	var err error
	for finished := false; !finished && err == nil; {
		finished, err = step()
	}

	stopped := c.now()

	// Join the writer: on success it drained the queue, on failure it stops after the write it is in.
	if err != nil {
		// The cause that cancelled the batch comes first; a failure that the owner saw itself stays in the result when
		// another failure cancelled the batch before it. The owner's own failures are errors of this package. Only the
		// sentinel itself marks a cancellation-only exit: errors.Is would also ask the Is method of a wrapped error.
		if err == errBatchCancelled {
			err = context.Cause(ctx)
		} else {
			fail(err)
			cause := context.Cause(ctx)
			if !errors.Is(cause, err) {
				err = errors.Join(cause, err)
			}
		}

		close(stop)
	} else {
		close(work)
	}

	c.writerIdle += <-done

	// A wait for a free buffer that the end of a failed batch interrupted lasts until its first acknowledgement, or
	// until the owner stopped.
	if !starvedSince.IsZero() {
		end := stopped
		select {
		case a := <-acks:
			if a.at.Before(end) {
				end = a.at
			}
		default:
		}

		c.slotWait += max(end.Sub(starvedSince), 0)
	}
	if err == nil && acked != expected {
		err = fmt.Errorf("Wrote %d bytes of a batch of %d bytes", acked, expected)
	}

	return err
}

// write is the writer goroutine of one batch; it writes completed reads in the order of their completion.
func (c *Copier) write(ctx context.Context, fail context.CancelCauseFunc, work <-chan job, acks chan<- ack, stop <-chan struct{}, done chan<- time.Duration) {
	var idle time.Duration
	defer func() { done <- idle }()

	for {
		begin := time.Now()
		var next job
		var ok bool
		select {
		case next, ok = <-work:
		case <-stop:
			return
		}

		if !ok {
			return
		}

		idle += time.Since(begin)

		// A completed read that did not start its write is discarded after a failure.
		select {
		case <-stop:
			return
		default:
		}

		if ctx.Err() != nil {
			return
		}

		n, err := c.target.WriteAt(c.pool.Slots[next.slot][:next.length], next.offset)
		c.written.Add(int64(n))
		if err == nil && n != next.length {
			err = io.ErrShortWrite
		}

		if err != nil {
			fail(fmt.Errorf("Failed to write %d bytes at offset %d: %w", next.length, next.offset, err))
			if c.writerFailed != nil {
				c.writerFailed()
			}

			return
		}

		// The channel holds every slot, so this send never blocks.
		acks <- ack{slot: next.slot, n: n, at: c.now()}
	}
}

// Commit makes the copied data durable and closes everything. Only a nil result permits the caller to record
// the copy as complete. The copier is closed in every case.
func (c *Copier) Commit(ctx context.Context) error {
	if c.closed {
		return errors.New("Range copier is closed")
	}

	err := c.failed
	if err == nil && ctx.Err() != nil {
		err = context.Cause(ctx)
	}

	if err == nil {
		err = c.target.Sync()
		if err != nil {
			err = fmt.Errorf("Failed to flush the target: %w", err)
		}
	}

	return errors.Join(err, c.Abort())
}

// Abort closes the reader without waiting for reads in flight, closes the target and then releases the pool.
// It returns the cleanup errors and does nothing after the first call.
func (c *Copier) Abort() error {
	if c.closed {
		return nil
	}

	c.closed = true
	var errs []error

	// No writer runs outside Copy, so the pool is unused once the reader let go of it.
	err := c.reader.Close()
	if err != nil {
		errs = append(errs, fmt.Errorf("Failed to close the reader: %w", err))
	}

	err = c.target.Close()
	if err != nil {
		errs = append(errs, fmt.Errorf("Failed to close the target: %w", err))
	}

	if c.pool.Release != nil {
		err = c.pool.Release()
		if err != nil {
			errs = append(errs, fmt.Errorf("Failed to release the buffers: %w", err))
		}
	}

	return errors.Join(errs...)
}

// Scan describes a paged scan of a disk for CopyPages.
type Scan struct {
	// Capacity is the size of the disk; the scan ends when a page ends there.
	Capacity int64

	// Query returns the page that starts at the given offset.
	Query func(ctx context.Context, offset int64) (Page, error)

	// Progress receives the scan position, which never moves backwards. It may be nil.
	Progress func(position int64)

	// Warn receives the accepted deviations of a page. It may be nil.
	Warn func(message string)
}

// CopyPages scans the disk page by page. It copies the batch of a page completely before it asks for the next
// page, so a range that two pages report is written twice, one write after the other, and never concurrently.
// It returns the sum of the original changed-area lengths.
func (c *Copier) CopyPages(ctx context.Context, scan Scan) (int64, error) {
	if scan.Capacity <= 0 || scan.Query == nil {
		return 0, fmt.Errorf("Invalid scan: capacity %d", scan.Capacity)
	}

	progress := func(position int64) {
		if scan.Progress != nil {
			scan.Progress(position)
		}
	}

	var changed int64
	for offset := int64(0); offset < scan.Capacity; {
		if ctx.Err() != nil {
			return changed, context.Cause(ctx)
		}

		page, err := scan.Query(ctx, offset)
		if err != nil {
			return changed, err
		}

		plan, err := PlanPage(page, offset, scan.Capacity, c.quantum)
		if err != nil {
			return changed, err
		}

		if scan.Warn != nil {
			for _, warning := range plan.Warnings {
				scan.Warn(warning)
			}
		}

		if plan.ChangedBytes > math.MaxInt64-changed {
			return changed, errors.New("Changed areas of the disk overflow the byte count")
		}

		changed += plan.ChangedBytes

		// Map the acknowledged bytes into the scan interval of the page; the page end is reported once, below.
		var acked int64
		span := uint64(plan.Next - plan.ScanStart)
		err = c.Copy(ctx, plan.Ranges, func(n int64) {
			acked += n
			if acked < plan.PlannedBytes {
				hi, lo := bits.Mul64(span, uint64(acked))
				delta, _ := bits.Div64(hi, lo, uint64(plan.PlannedBytes))
				progress(plan.ScanStart + int64(delta))
			}
		})
		if err != nil {
			return changed, err
		}

		offset = plan.Next
		progress(offset)
	}

	return changed, nil
}
