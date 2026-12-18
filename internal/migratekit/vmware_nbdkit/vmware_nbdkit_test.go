package vmware_nbdkit

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi/object"
	"github.com/vmware/govmomi/vim25/types"
	"libguestfs.org/libnbd"

	"github.com/FuturFusion/migration-manager/internal/migratekit/importerr"
	"github.com/FuturFusion/migration-manager/internal/migratekit/logingate"
	"github.com/FuturFusion/migration-manager/internal/migratekit/nbdkit"
	"github.com/FuturFusion/migration-manager/internal/migratekit/passbytes"
	"github.com/FuturFusion/migration-manager/internal/migratekit/rangecopy"
	"github.com/FuturFusion/migration-manager/internal/migratekit/target"
	"github.com/FuturFusion/migration-manager/internal/migratekit/vmware"
	"github.com/FuturFusion/migration-manager/internal/worker"
	"github.com/FuturFusion/migration-manager/shared/api"
)

func testJobs(n int) ([]diskJob, map[*NbdkitServer]int) {
	jobs := make([]diskJob, n)
	index := map[*NbdkitServer]int{}
	for i := range jobs {
		server := &NbdkitServer{Disk: &types.VirtualDisk{}}
		jobs[i] = diskJob{server: server}
		index[server] = i
	}

	return jobs, index
}

func TestRunDisksLimit(t *testing.T) {
	jobs, _ := testJobs(4)
	var running, peak atomic.Int32
	release := make(chan struct{})
	var interrupts atomic.Int32

	result := make(chan error, 1)
	go func() {
		result <- runDisks(context.Background(), jobs, 2, func() { interrupts.Add(1) }, func(ctx context.Context, job diskJob) error {
			n := running.Add(1)
			for {
				p := peak.Load()
				if n <= p || peak.CompareAndSwap(p, n) {
					break
				}
			}

			<-release
			running.Add(-1)
			return nil
		})
	}()

	for remaining := len(jobs); remaining > 0; remaining-- {
		want := int32(min(2, remaining))
		require.Eventually(t, func() bool { return running.Load() == want }, 5*time.Second, time.Millisecond)
		release <- struct{}{}
	}

	require.NoError(t, <-result)
	require.Equal(t, int32(2), peak.Load())
	require.Equal(t, int32(0), interrupts.Load())
}

func TestRunDisksSerialOrder(t *testing.T) {
	jobs, index := testJobs(3)
	var mu sync.Mutex
	order := []int{}
	err := runDisks(context.Background(), jobs, 1, func() {}, func(ctx context.Context, job diskJob) error {
		mu.Lock()
		defer mu.Unlock()
		order = append(order, index[job.server])
		return nil
	})

	require.NoError(t, err)
	require.Equal(t, []int{0, 1, 2}, order)
}

func TestRunDisksFirstError(t *testing.T) {
	jobs, index := testJobs(3)
	errDisk := errors.New("disk 0 failed")
	siblingStarted := make(chan struct{})
	var siblingDone, waitingRan atomic.Bool
	var interrupts atomic.Int32
	interruptDone := atomic.Bool{}

	err := runDisks(context.Background(), jobs, 2, func() {
		interrupts.Add(1)
		time.Sleep(200 * time.Millisecond)
		interruptDone.Store(true)
	}, func(ctx context.Context, job diskJob) error {
		switch index[job.server] {
		case 0:
			<-siblingStarted

			// Let the third submission reach its wait for a free slot.
			time.Sleep(50 * time.Millisecond)
			return errDisk
		case 1:
			close(siblingStarted)
			<-ctx.Done()
			time.Sleep(20 * time.Millisecond)
			siblingDone.Store(true)
			return ctx.Err()
		default:
			waitingRan.Store(true)
			return nil
		}
	})

	require.ErrorIs(t, err, errDisk)
	require.True(t, siblingDone.Load(), "returned before the sibling finished")
	require.False(t, waitingRan.Load(), "a job waiting for a slot ran after the failure")
	require.Equal(t, int32(1), interrupts.Load())
	require.True(t, interruptDone.Load(), "returned before the interrupt finished")
}

func TestRunDisksInterruptReleasesBlockedRead(t *testing.T) {
	jobs, index := testJobs(2)
	errDisk := errors.New("disk 0 failed")
	blocked := make(chan struct{})
	readerStarted := make(chan struct{})

	err := runDisks(context.Background(), jobs, 2, func() { close(blocked) }, func(ctx context.Context, job diskJob) error {
		if index[job.server] == 0 {
			<-readerStarted
			return errDisk
		}

		// A blocked read ignores ctx and returns only when the server is killed.
		close(readerStarted)
		<-blocked
		return errors.New("connection closed")
	})

	require.ErrorIs(t, err, errDisk)
}

func TestRunDisksParentCancelAfterSuccess(t *testing.T) {
	jobs, _ := testJobs(1)
	errParent := errors.New("worker shutdown")
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	var interrupts atomic.Int32

	err := runDisks(ctx, jobs, 2, func() { interrupts.Add(1) }, func(context.Context, diskJob) error {
		cancel(errParent)
		return nil
	})

	require.ErrorIs(t, err, errParent)
	require.Equal(t, int32(1), interrupts.Load())
}

func TestRunJob(t *testing.T) {
	jobs, _ := testJobs(1)
	errCause := errors.New("sibling failed")
	ctx, cancel := context.WithCancelCause(context.Background())
	cancel(errCause)

	// A job admitted after the cancellation returns the cause and does no work.
	called := false
	err := runJob(ctx, cancel, jobs[0], func(context.Context, diskJob) error {
		called = true
		return nil
	})
	require.ErrorIs(t, err, errCause)
	require.False(t, called)

	// A failing job cancels the attempt with its own error.
	errDisk := errors.New("disk failed")
	live, cancelLive := context.WithCancelCause(context.Background())
	defer cancelLive(nil)
	err = runJob(live, cancelLive, jobs[0], func(context.Context, diskJob) error { return errDisk })
	require.ErrorIs(t, err, errDisk)
	require.ErrorIs(t, context.Cause(live), errDisk)
}

func TestCheckDistinct(t *testing.T) {
	tests := []struct {
		name         string
		destinations []diskDestination
		wantErr      bool
	}{
		{name: "distinct", destinations: []diskDestination{{"/dev/sda", "/tmp/a.cid", 1}, {"/dev/sdb", "/tmp/b.cid", 2}}},
		{name: "same path", destinations: []diskDestination{{"/dev/sda", "/tmp/a.cid", 1}, {"/dev/sda", "/tmp/b.cid", 2}}, wantErr: true},
		{name: "same cursor", destinations: []diskDestination{{"/dev/sda", "/tmp/a.cid", 1}, {"/dev/sdb", "/tmp/a.cid", 2}}, wantErr: true},
		{name: "same device", destinations: []diskDestination{{"/dev/sda", "/tmp/a.cid", 1}, {"/dev/sdb", "/tmp/b.cid", 1}}, wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := checkDistinct(tc.destinations)
			if tc.wantErr {
				require.Error(t, err)
				require.Equal(t, importerr.Terminal, importerr.Classify(err))
				return
			}

			require.NoError(t, err)
		})
	}
}

func TestBlockDevice(t *testing.T) {
	file := filepath.Join(t.TempDir(), "disk")
	err := os.WriteFile(file, nil, 0o600)
	require.NoError(t, err)

	// A path that is no block device stays none: the error is terminal. A device that is not there yet can appear.
	_, err = blockDevice(file)
	require.ErrorContains(t, err, "is not a block device")
	require.Equal(t, importerr.Terminal, importerr.Classify(err))

	_, err = blockDevice(filepath.Join(t.TempDir(), "missing"))
	require.ErrorContains(t, err, "Failed to inspect target disk")
	require.Equal(t, importerr.Unknown, importerr.Classify(err))
}

func testServer(file string) *NbdkitServer {
	return &NbdkitServer{Disk: &types.VirtualDisk{
		VirtualDevice: types.VirtualDevice{Backing: &types.VirtualDiskFlatVer2BackingInfo{
			VirtualDeviceFileBackingInfo: types.VirtualDeviceFileBackingInfo{FileName: file},
			DiskMode:                     string(types.VirtualDiskModePersistent),
		}},
	}}
}

func TestPlanJobs(t *testing.T) {
	servers := &NbdkitServers{Servers: []*NbdkitServer{testServer("[ds] a.vmdk"), testServer("[ds] b.vmdk")}}
	device := func(path string) (uint64, error) { return uint64(len(path)), nil }

	// Two disks that resolve to one device are refused before any job exists.
	jobs, err := servers.planJobs(false, func(string) (string, bool, error) { return "/dev/sdx", false, nil }, device)
	require.ErrorContains(t, err, "resolve to the same target disk")
	require.Equal(t, importerr.Terminal, importerr.Classify(err))
	require.Nil(t, jobs)

	// A source disk with no device yet is retried, and so is a device that cannot be inspected.
	_, err = servers.planJobs(false, diskResolver(nil), device)
	require.ErrorContains(t, err, "Failed to find any disk with migration source")
	require.Equal(t, importerr.Unknown, importerr.Classify(err))
	missing := filepath.Join(t.TempDir(), "missing")
	_, err = servers.planJobs(false, func(string) (string, bool, error) { return missing, false, nil }, blockDevice)
	require.ErrorContains(t, err, "Failed to inspect target disk")
	require.Equal(t, importerr.Unknown, importerr.Classify(err))

	paths := map[string]string{"[ds] a.vmdk": "/dev/sda", "[ds] b.vmdk": "/dev/sdbb"}
	jobs, err = servers.planJobs(false, func(name string) (string, bool, error) { return paths[name], false, nil }, device)
	require.NoError(t, err)
	require.Len(t, jobs, 2)
	require.Equal(t, "/dev/sda", jobs[0].target.DeviceTarget)
	require.Equal(t, "/dev/sdbb", jobs[1].target.DeviceTarget)
}

func TestPlanDisks(t *testing.T) {
	disks := []worker.ImportedDisk{
		{Source: "[ds] a.vmdk", Device: "disk1", Path: "/dev/sda"},
		{Source: "[ds] b.vmdk", Device: "root", Path: "/dev/sdbb"},
	}

	// The copy writes the device that the guard rule gives for the source disk, and names its cursor after it.
	servers := &NbdkitServers{Servers: []*NbdkitServer{testServer("[ds] a.vmdk"), testServer("[ds] b.vmdk")}}
	device := func(path string) (uint64, error) { return uint64(len(path)), nil }
	jobs, err := servers.planJobs(true, diskResolver(disks), device)
	require.NoError(t, err)
	require.Len(t, jobs, 2)
	for i, job := range jobs {
		require.Equal(t, disks[i].Path, job.target.DeviceTarget)
		require.Equal(t, target.ChangeIDPathForDevice(disks[i].Path), job.target.ChangeIDPath())
	}

	// Only the device with the name root is the root disk.
	require.True(t, jobs[0].runV2V)
	require.False(t, jobs[1].runV2V)

	// An empty or unknown source disk matches no device, also not a device without a migration source.
	resolve := diskResolver(append(disks, worker.ImportedDisk{Device: "worker", Path: "/dev/sdc"}))
	_, _, err = resolve("")
	require.EqualError(t, err, "Source disk has no name")
	_, _, err = resolve("[ds] c.vmdk")
	require.EqualError(t, err, `Failed to find any disk with migration source "[ds] c.vmdk"`)

	// planDisks asks the shared resolver once per pass and plans with its answer.
	oldDisks := importedDisks
	t.Cleanup(func() { importedDisks = oldDisks })

	calls := 0
	missing := filepath.Join(t.TempDir(), "missing")
	importedDisks = func(context.Context) ([]worker.ImportedDisk, error) {
		calls++
		return []worker.ImportedDisk{{Source: "[ds] a.vmdk", Device: "root", Path: missing}, {Source: "[ds] b.vmdk", Device: "disk1", Path: missing}}, nil
	}

	_, err = servers.planDisks(context.Background(), false)
	require.ErrorContains(t, err, fmt.Sprintf("Failed to inspect target disk %q", missing))
	require.Equal(t, 1, calls)

	errResolve := errors.New("no devices")
	importedDisks = func(context.Context) ([]worker.ImportedDisk, error) { return nil, errResolve }
	_, err = servers.planDisks(context.Background(), false)
	require.ErrorIs(t, err, errResolve)
}

func TestCleanupContext(t *testing.T) {
	old := cleanupGrace
	cleanupGrace = 50 * time.Millisecond
	defer func() { cleanupGrace = old }()

	parent, cancelParent := context.WithCancel(context.Background())
	cleanup, cancel := cleanupContext(parent)
	defer cancel()

	// A cancellation during cleanup starts the grace period instead of ending the cleanup.
	cancelParent()
	require.NoError(t, cleanup.Err())
	require.Eventually(t, func() bool { return cleanup.Err() != nil }, 5*time.Second, time.Millisecond)

	healthy, cancelHealthy := cleanupContext(context.Background())
	time.Sleep(100 * time.Millisecond)
	require.NoError(t, healthy.Err())
	cancelHealthy()
	require.Error(t, healthy.Err())
}

func TestLargestFirst(t *testing.T) {
	jobs, index := testJobs(4)
	for i, size := range []int64{10, 30, 10, 20} {
		jobs[i].server.Disk.CapacityInBytes = size
	}

	largestFirst(jobs)
	order := []int{}
	for _, job := range jobs {
		order = append(order, index[job.server])
	}

	require.Equal(t, []int{1, 3, 0, 2}, order)
}

// deltaLog records the calls of a fake incremental copy together with the cursor that was live at that moment.
type deltaLog struct {
	mu     sync.Mutex
	cursor string
	calls  []string
	seen   map[string]bool
}

func (l *deltaLog) add(call string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	data, _ := os.ReadFile(l.cursor)
	l.calls = append(l.calls, call)
	l.seen[string(data)] = true
}

// deltaReader completes every read inside Submit.
type deltaReader struct {
	log      *deltaLog
	source   []byte
	done     []rangecopy.Completion
	closeErr error
}

func (r *deltaReader) Submit(slot int, buf []byte, offset int64) error {
	copy(buf, r.source[offset:])
	r.done = append(r.done, rangecopy.Completion{Slot: slot})
	return nil
}

func (r *deltaReader) Poll(time.Duration) error {
	return errors.New("no read is in flight")
}

func (r *deltaReader) Completions() []rangecopy.Completion {
	done := r.done
	r.done = nil
	return done
}

func (r *deltaReader) Close() error {
	r.log.add("reader-close")
	return r.closeErr
}

type deltaTarget struct {
	log      *deltaLog
	data     []byte
	writeErr error
	syncErr  error
	closeErr error
	onClose  func()
}

func (w *deltaTarget) WriteAt(p []byte, offset int64) (int, error) {
	w.log.add("write")
	if w.writeErr != nil && offset != 0 {
		return 0, w.writeErr
	}

	copy(w.data[offset:], p)
	return len(p), nil
}

func (w *deltaTarget) Sync() error {
	w.log.add("sync")
	return w.syncErr
}

func (w *deltaTarget) Close() error {
	w.log.add("target-close")
	if w.onClose != nil {
		w.onClose()
	}

	return w.closeErr
}

// publishCounter counts the change ID writes of a target.
type publishCounter struct {
	target.Target
	writes int
}

func (p *publishCounter) WriteChangeID(ctx context.Context, changeID *vmware.ChangeID) error {
	p.writes++
	return p.Target.WriteChangeID(ctx, changeID)
}

func TestIncrementalCommit(t *testing.T) {
	const block = 512
	const capacity = 16 * block
	errInjected := errors.New("injected")
	source := make([]byte, capacity)
	for i := range source {
		source[i] = byte(i%251 + 1)
	}

	delta := []rangecopy.Page{
		{Start: 0, Length: 8 * block, Areas: []rangecopy.Range{{Offset: 0, Length: 2 * block}, {Offset: 5*block + 1, Length: 10}}},
		{Start: 8 * block, Length: 8 * block, Areas: []rangecopy.Range{{Offset: 15 * block, Length: block}}},
	}

	tests := []struct {
		name       string
		pages      []rangecopy.Page
		arm        func(*deltaReader, *deltaTarget, context.CancelCauseFunc)
		wantErr    error
		wantText   string
		wantCursor string
		wantCalls  []string
		copied     []int
		recorded   bool
		noPublish  bool
	}{
		{name: "delta", pages: delta, wantCursor: "uuid/2", wantCalls: []string{"write", "write", "write", "sync", "reader-close", "target-close", "release"}, copied: []int{0, 1, 5, 15}, recorded: true},
		{name: "empty delta", pages: []rangecopy.Page{{Start: 0, Length: capacity}}, wantCursor: "uuid/2", wantCalls: []string{"sync", "reader-close", "target-close", "release"}, recorded: true},
		{
			name:       "write failure after partial writes",
			pages:      delta,
			arm:        func(_ *deltaReader, w *deltaTarget, _ context.CancelCauseFunc) { w.writeErr = errInjected },
			wantErr:    errInjected,
			wantCursor: "uuid/1",
			wantCalls:  []string{"write", "write", "reader-close", "target-close", "release"},
			copied:     []int{0, 1},
		},
		{
			name:       "flush failure",
			pages:      delta,
			arm:        func(_ *deltaReader, w *deltaTarget, _ context.CancelCauseFunc) { w.syncErr = errInjected },
			wantErr:    errInjected,
			wantCursor: "uuid/1",
			wantCalls:  []string{"write", "write", "write", "sync", "reader-close", "target-close", "release"},
			copied:     []int{0, 1, 5, 15},
		},
		{
			name:       "target close failure",
			pages:      delta,
			arm:        func(_ *deltaReader, w *deltaTarget, _ context.CancelCauseFunc) { w.closeErr = errInjected },
			wantErr:    errInjected,
			wantCursor: "uuid/1",
			wantCalls:  []string{"write", "write", "write", "sync", "reader-close", "target-close", "release"},
			copied:     []int{0, 1, 5, 15},
		},
		{
			name:       "reader close failure",
			pages:      delta,
			arm:        func(r *deltaReader, _ *deltaTarget, _ context.CancelCauseFunc) { r.closeErr = errInjected },
			wantErr:    errInjected,
			wantCursor: "uuid/1",
			wantCalls:  []string{"write", "write", "write", "sync", "reader-close", "target-close", "release"},
			copied:     []int{0, 1, 5, 15},
		},
		{
			// The copy is complete and durable, but the attempt was cancelled before the cursor was published.
			name:      "cancellation before publication",
			pages:     delta,
			recorded:  true,
			noPublish: true,
			arm: func(_ *deltaReader, w *deltaTarget, cancel context.CancelCauseFunc) {
				w.onClose = func() { cancel(errInjected) }
			},
			wantErr:    errInjected,
			wantCursor: "uuid/1",
			wantCalls:  []string{"write", "write", "write", "sync", "reader-close", "target-close", "release"},
			copied:     []int{0, 1, 5, 15},
		},
		{
			name:       "page with a gap",
			pages:      []rangecopy.Page{delta[0], {Start: 9 * block, Length: 7 * block}},
			wantText:   "after the requested offset",
			wantCursor: "uuid/1",
			wantCalls:  []string{"write", "write", "reader-close", "target-close", "release"},
			copied:     []int{0, 1, 5},
		},
		{
			name:       "query failure",
			pages:      delta[:1],
			wantText:   "no more pages",
			wantCursor: "uuid/1",
			wantCalls:  []string{"write", "write", "reader-close", "target-close", "release"},
			copied:     []int{0, 1, 5},
		},
	}

	oldOpen, oldQuery := openDeltaCopier, queryChangedAreas
	t.Cleanup(func() { openDeltaCopier, queryChangedAreas = oldOpen, oldQuery })

	for i, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			vm := object.NewVirtualMachine(nil, types.ManagedObjectReference{Type: "VirtualMachine", Value: "vm-1"})
			server := testServer("[ds] a.vmdk")
			server.Disk.CapacityInBytes = capacity
			server.Disk.Backing.(*types.VirtualDiskFlatVer2BackingInfo).ChangeId = "uuid/2"
			server.Nbdkit = &nbdkit.NbdkitServer{}
			server.Servers = &NbdkitServers{VirtualMachine: vm, Servers: []*NbdkitServer{server}}

			// The cursor path follows from the device name, so each case gets its own device name.
			device := filepath.Join(t.TempDir(), fmt.Sprintf("mmv2-commit-%d-%d", os.Getpid(), i))
			require.NoError(t, os.WriteFile(device, nil, 0o600))
			diskTarget, err := target.NewDiskTarget(vm, server.Disk, device)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(diskTarget.ChangeIDPath(), []byte("uuid/1"), 0o644))
			t.Cleanup(func() { _ = os.Remove(diskTarget.ChangeIDPath()) })

			passCtx, counter := passbytes.With(context.Background())
			ctx, cancel := context.WithCancelCause(passCtx)
			defer cancel(nil)
			log := &deltaLog{cursor: diskTarget.ChangeIDPath(), seen: map[string]bool{}}
			reader := &deltaReader{log: log, source: source}
			writer := &deltaTarget{log: log, data: make([]byte, capacity)}
			if tc.arm != nil {
				tc.arm(reader, writer, cancel)
			}

			var calls []string
			ctx = logingate.With(ctx, recordingGate{calls: &calls})
			openDeltaCopier = func(_ string, path string, size int64, want rangecopy.Settings) (*rangecopy.Copier, rangecopy.Limits, error) {
				require.Equal(t, []string{"authorize"}, calls)
				require.Equal(t, device, path)
				require.Equal(t, int64(capacity), size)
				limits := rangecopy.Limits{Quantum: block, Request: 2 * block, Inflight: 2, Slots: 3}
				pool := rangecopy.Pool{Release: func() error {
					log.add("release")
					return nil
				}}
				for range limits.Slots {
					pool.Slots = append(pool.Slots, make([]byte, limits.Request))
				}

				copier, err := rangecopy.New(rangecopy.Config{Reader: reader, Target: writer, Pool: pool, Inflight: limits.Inflight, Request: limits.Request, Quantum: limits.Quantum})
				return copier, limits, err
			}

			asked := 0
			queryChangedAreas = func(_ context.Context, _ *NbdkitServer, changeID string, _ int64) (rangecopy.Page, error) {
				require.Equal(t, "uuid/1", changeID)
				asked++
				if asked > len(tc.pages) {
					return rangecopy.Page{}, errors.New("no more pages")
				}

				return tc.pages[asked-1], nil
			}

			published := &publishCounter{Target: diskTarget}
			err = server.SyncToTarget(ctx, published, false, func(string, bool) {})
			switch {
			case tc.wantErr != nil:
				require.ErrorIs(t, err, tc.wantErr)
			case tc.wantText != "":
				require.ErrorContains(t, err, tc.wantText)
			default:
				require.NoError(t, err)
			}

			// A cancelled attempt does not even try to publish the cursor; a complete copy publishes it once.
			if tc.noPublish {
				require.Zero(t, published.writes)
			}

			if tc.wantCursor == "uuid/2" {
				require.Equal(t, 1, published.writes)
			}

			// Every write, the flush and every close happened while the old cursor was still live.
			require.Equal(t, tc.wantCalls, log.calls)
			require.Equal(t, map[string]bool{"uuid/1": true}, log.seen)
			cursor, err := os.ReadFile(diskTarget.ChangeIDPath())
			require.NoError(t, err)
			require.Equal(t, tc.wantCursor, string(cursor))

			// The pass counter holds the reported changed bytes of a completed copy only, also when the cursor write is refused.
			if tc.recorded {
				var reported int64
				for _, page := range tc.pages {
					for _, area := range page.Areas {
						reported += area.Length
					}
				}

				require.NotNil(t, counter.Value())
				require.Equal(t, reported, *counter.Value())
			} else {
				require.Nil(t, counter.Value())
			}

			want := make([]byte, capacity)
			for _, b := range tc.copied {
				copy(want[b*block:(b+1)*block], source[b*block:])
			}

			require.Equal(t, want, writer.data)
		})
	}
}

func TestFullCopyPublish(t *testing.T) {
	const capacity = 8192
	errInjected := errors.New("injected")
	tests := []struct {
		name       string
		cancel     bool
		wantWrites int
		wantCursor string
	}{
		{name: "complete copy", wantWrites: 1, wantCursor: "uuid/2"},
		{name: "cancellation after the copy", cancel: true, wantCursor: "old/7"},
	}

	oldCopy := runFullCopy
	t.Cleanup(func() { runFullCopy = oldCopy })

	for i, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			vm := object.NewVirtualMachine(nil, types.ManagedObjectReference{Type: "VirtualMachine", Value: "vm-1"})
			server := testServer("[ds] a.vmdk")
			server.Disk.CapacityInBytes = capacity
			server.Disk.Backing.(*types.VirtualDiskFlatVer2BackingInfo).ChangeId = "uuid/2"
			server.Nbdkit = &nbdkit.NbdkitServer{}
			server.Servers = &NbdkitServers{VirtualMachine: vm, Servers: []*NbdkitServer{server}}

			// The cursor of another change ID lineage selects the full copy.
			device := filepath.Join(t.TempDir(), fmt.Sprintf("mmv2-full-%d-%d", os.Getpid(), i))
			require.NoError(t, os.WriteFile(device, nil, 0o600))
			diskTarget, err := target.NewDiskTarget(vm, server.Disk, device)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(diskTarget.ChangeIDPath(), []byte("old/7"), 0o644))
			t.Cleanup(func() { _ = os.Remove(diskTarget.ChangeIDPath()) })

			passCtx, _ := passbytes.With(context.Background())
			ctx, cancel := context.WithCancelCause(passCtx)
			defer cancel(nil)

			copies := 0
			runFullCopy = func(_ context.Context, _ string, _ string, destination string, size int64, requestSize int64, targetIsClean bool, _ string, _ func(string, bool)) error {
				copies++
				require.Zero(t, requestSize)
				require.Equal(t, device, destination)
				require.Equal(t, int64(capacity), size)
				require.False(t, targetIsClean)

				// The copy is complete and flushed; the attempt is cancelled before the cursor is published.
				if tc.cancel {
					cancel(errInjected)
				}

				return nil
			}

			published := &publishCounter{Target: diskTarget}
			err = server.SyncToTarget(ctx, published, false, func(string, bool) {})
			if tc.cancel {
				require.ErrorIs(t, err, errInjected)
			} else {
				require.NoError(t, err)
			}

			// A cancelled attempt does not even try to publish the cursor; a complete copy publishes it once.
			require.Equal(t, 1, copies)
			require.Equal(t, tc.wantWrites, published.writes)
			cursor, err := os.ReadFile(diskTarget.ChangeIDPath())
			require.NoError(t, err)
			require.Equal(t, tc.wantCursor, string(cursor))
		})
	}
}

func TestDeviceGeometryNotBlock(t *testing.T) {
	file, err := os.Open(t.TempDir())
	require.NoError(t, err)
	defer file.Close()

	// The opened descriptor is no block device: no retry can change that.
	err = deviceGeometry(int(file.Fd()), &rangecopy.Geometry{})
	require.ErrorContains(t, err, "Target disk is not a block device")
	require.Equal(t, importerr.Terminal, importerr.Classify(err))
}

func TestSourceAndTargetErrors(t *testing.T) {
	require.NoError(t, readError(0))
	err := readError(int(syscall.EIO))
	require.ErrorIs(t, err, syscall.EIO)
	require.Equal(t, importerr.Unknown, importerr.Classify(err))
	var read *importerr.Error
	require.ErrorAs(t, err, &read)
	require.Equal(t, importerr.StageRead, read.Stage)

	// A handle with no connection fails every call: the reader marks the submit and the poll with the read stage.
	reader := &aioReader{handle: &libnbd.Libnbd{}}
	require.ErrorAs(t, reader.Submit(0, make([]byte, 512), 0), &read)
	require.Equal(t, importerr.StageRead, read.Stage)
	require.ErrorAs(t, reader.Poll(time.Millisecond), &read)
	require.Equal(t, importerr.StageRead, read.Stage)

	// Only a full target is terminal; any other write error stays unknown.
	require.NoError(t, targetError(nil))
	full := targetError(&os.PathError{Op: "write", Path: "/dev/sdx", Err: syscall.ENOSPC})
	require.ErrorIs(t, full, syscall.ENOSPC)
	require.Equal(t, importerr.Terminal, importerr.Classify(full))
	require.Equal(t, importerr.Unknown, importerr.Classify(targetError(&os.PathError{Op: "write", Path: "/dev/sdx", Err: syscall.EIO})))

	path := filepath.Join(t.TempDir(), "disk")
	require.NoError(t, os.WriteFile(path, make([]byte, 8), 0o600))
	file, err := os.OpenFile(path, os.O_RDWR, 0o600)
	require.NoError(t, err)
	n, err := markedTarget{file}.WriteAt([]byte("abcd"), 4)
	require.NoError(t, err)
	require.Equal(t, 4, n)
	require.NoError(t, file.Close())

	readOnly, err := os.Open(path)
	require.NoError(t, err)
	defer readOnly.Close()
	_, err = markedTarget{readOnly}.WriteAt([]byte("abcd"), 0)
	var marked *importerr.Error
	require.ErrorAs(t, err, &marked)
	require.Equal(t, importerr.StageTarget, marked.Stage)
	require.Equal(t, importerr.Unknown, importerr.Classify(err))
}

// A failed first connection of the incremental copy is marked as the connect stage: the library opens the disk for it.
func TestDeltaConnectFailure(t *testing.T) {
	device := filepath.Join(t.TempDir(), "disk")
	require.NoError(t, os.WriteFile(device, nil, 0o600))
	_, _, err := openDeltaCopier("nbd+unix:///?socket="+filepath.Join(t.TempDir(), "missing.sock"), device, 512, rangecopy.DefaultSettings())
	require.Error(t, err)
	require.Equal(t, importerr.Unknown, importerr.Classify(err))

	failed := diskError(testServer("[ds] a.vmdk").Disk, fmt.Errorf("Failed to open the incremental copy: %w", err))
	importerr.Fill(failed, func(string) *importerr.Diagnosis { return &importerr.Diagnosis{} })
	require.True(t, importerr.OpenFailure(failed))
}

func TestDiagnoseDisk(t *testing.T) {
	a, b := testServer("[ds] a.vmdk"), testServer("[ds] b.vmdk")
	pids := map[*NbdkitServer]int{a: 11, b: 22}
	diagnose := diagnoseDisk([]*NbdkitServer{a, b}, func(server *NbdkitServer) importerr.Diagnosis {
		return importerr.Diagnosis{PID: pids[server], Class: importerr.Capacity}
	})

	// The error of disk b gets the diagnosis of the server of disk b, also behind the join with a cleanup error.
	failed := diskError(b.Disk, errors.New("copy failed"))
	err := errors.Join(failed, errors.New("cleanup failed"))
	require.Equal(t, importerr.Unknown, importerr.Classify(err))
	importerr.Fill(err, diagnose)
	require.Equal(t, 22, importerr.Disk(err).Diagnosis.PID)
	require.Equal(t, "[ds] b.vmdk", importerr.Disk(err).Disk)
	require.Equal(t, importerr.Capacity, importerr.Classify(err))
	require.Equal(t, 11, diagnose("[ds] a.vmdk").PID)
	require.Nil(t, diagnose("[ds] c.vmdk"))
	require.NoError(t, diskError(b.Disk, nil))

	// A server with no process still answers.
	a.Nbdkit = &nbdkit.NbdkitServer{}
	require.Equal(t, importerr.Diagnosis{Complete: true}, serverDiagnosis(a))
}

// A failed disk job names its disk, and a failed full copy is marked as the copy path.
func TestSyncDiskMarksFailure(t *testing.T) {
	errInjected := errors.New("injected")
	oldCopy := runFullCopy
	t.Cleanup(func() { runFullCopy = oldCopy })

	for i, copyErr := range []error{errInjected, nil} {
		vm := object.NewVirtualMachine(nil, types.ManagedObjectReference{Type: "VirtualMachine", Value: "vm-1"})
		server := testServer("[ds] a.vmdk")
		server.Disk.Backing.(*types.VirtualDiskFlatVer2BackingInfo).ChangeId = "uuid/2"
		server.Nbdkit = &nbdkit.NbdkitServer{}
		server.Servers = &NbdkitServers{VirtualMachine: vm, Servers: []*NbdkitServer{server}}

		// The cursor of another change ID lineage selects the full copy.
		device := filepath.Join(t.TempDir(), fmt.Sprintf("mmv2-syncdisk-%d-%d", os.Getpid(), i))
		require.NoError(t, os.WriteFile(device, nil, 0o600))
		diskTarget, err := target.NewDiskTarget(vm, server.Disk, device)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(diskTarget.ChangeIDPath(), []byte("old/7"), 0o644))
		t.Cleanup(func() { _ = os.Remove(diskTarget.ChangeIDPath()) })

		runFullCopy = func(context.Context, string, string, string, int64, int64, bool, string, func(string, bool)) error {
			return copyErr
		}

		ctx, _ := passbytes.With(context.Background())
		err = syncDisk(ctx, diskJob{server: server, target: diskTarget}, func(string, bool) {})
		if copyErr == nil {
			require.NoError(t, err)
			continue
		}

		require.ErrorIs(t, err, errInjected)
		require.EqualError(t, err, `Failed full copy of disk "[ds] a.vmdk": injected`)
		failed := importerr.Disk(err)
		require.Same(t, failed, err)
		require.Equal(t, importerr.StageDisk, failed.Stage)
		require.Equal(t, "[ds] a.vmdk", failed.Disk)
		require.Nil(t, failed.Diagnosis)
		require.Equal(t, importerr.Unknown, importerr.Classify(err))
		require.False(t, importerr.OpenFailure(err))

		// With the diagnosis of a server that never opened the disk, the failure counts as a failed open.
		importerr.Fill(err, diagnoseDisk(server.Servers.Servers, serverDiagnosis))
		require.Equal(t, &importerr.Diagnosis{Complete: true}, failed.Diagnosis)
		require.True(t, importerr.OpenFailure(err))
		failed.Diagnosis.Opened = true
		require.False(t, importerr.OpenFailure(err))
	}

	// A failure before the copy is no failed open.
	early := diskError(testServer("[ds] a.vmdk").Disk, errors.New("Failed to read the cursor"))
	importerr.Fill(early, func(string) *importerr.Diagnosis { return &importerr.Diagnosis{} })
	require.False(t, importerr.OpenFailure(early))
}

// A failed nbdkit start is marked as the start stage of its disk and gets the diagnosis of its server: it is no failed open.
func TestStartServersMarksFailure(t *testing.T) {
	// No nbdkit can be found, so the start of the first server fails at once.
	t.Setenv("PATH", t.TempDir())
	s := &NbdkitServers{
		VddkConfig:     &VddkConfig{Endpoint: &url.URL{Host: "vcenter.example"}},
		VirtualMachine: object.NewVirtualMachine(nil, types.ManagedObjectReference{Type: "VirtualMachine", Value: "vm-1"}),
		Library:        nbdkit.DiskLibrary{Provider: api.DISKLIBRARY_OPENVDDK},
	}

	// The disk keeps the name of its base file, also when the server reads the snapshot file.
	disk := testServer("[ds] a-000001.vmdk").Disk
	base := &types.VirtualDiskFlatVer2BackingInfo{DiskMode: string(types.VirtualDiskModePersistent)}
	base.FileName = "[ds] a.vmdk"
	disk.Backing.(*types.VirtualDiskFlatVer2BackingInfo).Parent = base

	err := s.startServers([]*types.VirtualDisk{disk, testServer("[ds] b.vmdk").Disk})
	require.ErrorContains(t, err, "failed to start nbdkit server")
	failed := importerr.Disk(err)
	require.NotNil(t, failed)
	require.Equal(t, importerr.StageStart, failed.Stage)
	require.Equal(t, "[ds] a.vmdk", failed.Disk)
	require.Equal(t, &importerr.Diagnosis{Provider: "openvddk", Complete: true}, failed.Diagnosis)
	require.Equal(t, importerr.Unknown, importerr.Classify(err))
	require.False(t, importerr.OpenFailure(err))
	require.Nil(t, s.Servers)
}

// A full copy from a server behind the retry filter asks nbdcopy for 4 MiB requests; other servers keep the default.
func TestFullCopyToTargetRequestSize(t *testing.T) {
	oldCopy := runFullCopy
	t.Cleanup(func() { runFullCopy = oldCopy })

	openVDDK, err := nbdkit.NewNbdkitBuilder().Filename("[ds] a.vmdk").Build()
	require.NoError(t, err)
	t.Cleanup(func() { _ = openVDDK.Stop() })

	tests := []struct {
		name   string
		server *nbdkit.NbdkitServer
		want   int64
	}{
		{name: "OpenVDDK behind the retry filter", server: openVDDK, want: 4 << 20},
		{name: "no filter", server: &nbdkit.NbdkitServer{}, want: 0},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			vm := object.NewVirtualMachine(nil, types.ManagedObjectReference{Type: "VirtualMachine", Value: "vm-1"})
			server := testServer("[ds] a.vmdk")
			server.Nbdkit = tc.server
			server.Servers = &NbdkitServers{VirtualMachine: vm, Servers: []*NbdkitServer{server}}

			got := int64(-1)
			runFullCopy = func(_ context.Context, _ string, _ string, _ string, _ int64, requestSize int64, _ bool, _ string, _ func(string, bool)) error {
				got = requestSize
				return nil
			}

			require.NoError(t, server.FullCopyToTarget(context.Background(), nil, "/dev/null", false, func(string, bool) {}))
			require.Equal(t, tc.want, got)
		})
	}
}
