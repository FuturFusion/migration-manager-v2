package vmware_nbdkit

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"sync"
	"syscall"
	"time"
	"unsafe"

	"github.com/vmware/govmomi/vim25/methods"
	"github.com/vmware/govmomi/vim25/types"
	"golang.org/x/sys/unix"
	"libguestfs.org/libnbd"

	"github.com/FuturFusion/migration-manager/internal/migratekit/importerr"
	"github.com/FuturFusion/migration-manager/internal/migratekit/progress"
	"github.com/FuturFusion/migration-manager/internal/migratekit/rangecopy"
	"github.com/FuturFusion/migration-manager/internal/migratekit/target"
	"github.com/FuturFusion/migration-manager/internal/migratekit/vmware"
)

// progressInterval limits the progress reports of one disk copy.
const progressInterval = 500 * time.Millisecond

// copySettings reads the lab override once per process; the defaults stay unless a valid lab value is set.
var copySettings = sync.OnceValue(func() rangecopy.Settings {
	settings, warnings := rangecopy.SettingsFromEnv(os.Getenv)
	for _, warning := range warnings {
		slog.Warn("Ignored a lab copy setting", slog.String("reason", warning))
	}

	if settings != rangecopy.DefaultSettings() {
		slog.Warn("Lab copy settings are active", slog.Int("inflight", settings.Inflight), slog.Int64("request_bytes", settings.Request))
	}

	return settings
})

// deltaStats are the counters of one incremental copy for the disk_copy event.
type deltaStats struct {
	changed    int64
	written    int64
	inflight   int
	request    int64
	slotWait   time.Duration
	writerIdle time.Duration
}

// aioReader issues asynchronous reads on one libnbd handle. Only the goroutine that owns the copy calls it,
// and libnbd runs the completion callbacks on that goroutine, inside AioPread or Poll.
type aioReader struct {
	handle *libnbd.Libnbd
	done   []rangecopy.Completion
}

func (r *aioReader) Submit(slot int, buf []byte, offset int64) error {
	// The view points into the pool mapping, which is not C heap memory: never call Free on it.
	view := libnbd.AioBuffer{P: unsafe.Pointer(unsafe.SliceData(buf)), Size: uint(len(buf))}
	optargs := libnbd.AioPreadOptargs{CompletionCallbackSet: true}

	// The callback only records the result and returns 1, which retires the command.
	optargs.CompletionCallback = func(status *int) int {
		r.done = append(r.done, rangecopy.Completion{Slot: slot, Err: readError(*status)})
		return 1
	}

	_, err := r.handle.AioPread(view, uint64(offset), &optargs)
	return sourceError(err)
}

func (r *aioReader) Poll(timeout time.Duration) error {
	_, err := r.handle.Poll(int(max(timeout.Milliseconds(), 1)))
	return sourceError(err)
}

// readError turns the status of a completed read into its error.
func readError(status int) error {
	if status == 0 {
		return nil
	}

	return sourceError(syscall.Errno(status))
}

// sourceError marks a failed read from the local nbdkit server; the diagnosis of that server gives its class.
func sourceError(err error) error {
	return importerr.Mark(importerr.StageRead, importerr.Unknown, err)
}

// markedTarget marks the write errors of the target device.
type markedTarget struct {
	*os.File
}

func (t markedTarget) WriteAt(p []byte, offset int64) (int, error) {
	n, err := t.File.WriteAt(p, offset)
	return n, targetError(err)
}

// targetError marks a failed write: a full target stays full, any other write error can pass.
func targetError(err error) error {
	if errors.Is(err, syscall.ENOSPC) {
		return importerr.Mark(importerr.StageTarget, importerr.Terminal, err)
	}

	return importerr.Mark(importerr.StageTarget, importerr.Unknown, err)
}

func (r *aioReader) Completions() []rangecopy.Completion {
	done := r.done
	r.done = nil
	return done
}

// Close frees the handle; libnbd then drops the commands in flight and holds no buffer and no callback.
func (r *aioReader) Close() error {
	err := r.handle.Close()
	r.done = nil
	if err != nil {
		return err
	}

	return nil
}

// openDeltaCopier connects to the export, opens the target device and builds the copier; tests replace it.
var openDeltaCopier = func(uri string, path string, capacity int64, want rangecopy.Settings) (*rangecopy.Copier, rangecopy.Limits, error) {
	handle, err := libnbd.Create()
	if err != nil {
		return nil, rangecopy.Limits{}, err
	}

	reader := &aioReader{handle: handle}
	cleanup := []func() error{reader.Close}
	fail := func(err error) (*rangecopy.Copier, rangecopy.Limits, error) {
		// The reader closes first, so the buffers are released only after libnbd let go of them.
		for _, undo := range cleanup {
			err = errors.Join(err, undo())
		}

		return nil, rangecopy.Limits{}, err
	}

	err = handle.ConnectUri(uri)
	if err != nil {
		// The library opens the disk for this connection.
		return fail(importerr.Mark(importerr.StageConnect, importerr.Unknown, redactConnectError(err)))
	}

	// We have removed os.O_EXCL, as it was causing some weird failure when attempting to perform followup incremental disk syncs.
	// For our use, we know nothing else in the migration environment will be doing anything with the raw disk device.
	fd, err := os.OpenFile(path, os.O_WRONLY|syscall.O_DIRECT, 0o644)
	if err != nil {
		return fail(err)
	}

	cleanup = append(cleanup, fd.Close)
	geometry := rangecopy.Geometry{Capacity: capacity}
	err = exportGeometry(handle, &geometry)
	if err != nil {
		return fail(err)
	}

	err = targetGeometry(fd, &geometry)
	if err != nil {
		return fail(err)
	}

	limits, err := negotiateDelta(geometry, want)
	if err != nil {
		return fail(err)
	}

	pool, err := rangecopy.NewPool(limits)
	if err != nil {
		return fail(err)
	}

	cleanup = append(cleanup, pool.Release)
	copier, err := rangecopy.New(rangecopy.Config{
		Reader:   reader,
		Target:   markedTarget{fd},
		Pool:     pool,
		Inflight: limits.Inflight,
		Request:  limits.Request,
		Quantum:  limits.Quantum,
		Capacity: capacity,
	})
	if err != nil {
		return fail(err)
	}

	return copier, limits, nil
}

// negotiateDelta marks a source size refusal before the caller closes the reader and target.
func negotiateDelta(geometry rangecopy.Geometry, want rangecopy.Settings) (rangecopy.Limits, error) {
	limits, err := rangecopy.Negotiate(geometry, want)
	return limits, markExportSizeError(err)
}

// exportGeometry reads the size and the block size constraints of the connected export.
func exportGeometry(handle *libnbd.Libnbd, geometry *rangecopy.Geometry) error {
	size, err := handle.GetSize()
	if err != nil {
		return fmt.Errorf("Failed to get the export size: %w", err)
	}

	// A block size of zero means that the server advertised no constraint; a query error is an error.
	minimum, err := handle.GetBlockSize(libnbd.SIZE_MINIMUM)
	if err != nil {
		return fmt.Errorf("Failed to get the minimum block size of the export: %w", err)
	}

	maximum, err := handle.GetBlockSize(libnbd.SIZE_MAXIMUM)
	if err != nil {
		return fmt.Errorf("Failed to get the maximum block size of the export: %w", err)
	}

	if size > math.MaxInt64 || minimum > math.MaxInt64 || maximum > math.MaxInt64 {
		return fmt.Errorf("Export geometry is out of range: size %d, block size %d to %d", size, minimum, maximum)
	}

	geometry.ExportSize = int64(size)
	geometry.SourceMin = int64(minimum)
	geometry.SourceMax = int64(maximum)
	return nil
}

// targetGeometry measures the opened target descriptor, not the path.
func targetGeometry(fd *os.File, geometry *rangecopy.Geometry) error {
	conn, err := fd.SyscallConn()
	if err != nil {
		return err
	}

	var deviceErr error
	err = conn.Control(func(raw uintptr) {
		deviceErr = deviceGeometry(int(raw), geometry)
	})
	if err != nil {
		return err
	}

	return deviceErr
}

func deviceGeometry(fd int, geometry *rangecopy.Geometry) error {
	var st unix.Stat_t
	err := unix.Fstat(fd, &st)
	if err != nil {
		return fmt.Errorf("Failed to inspect the target disk: %w", err)
	}

	if st.Mode&unix.S_IFMT != unix.S_IFBLK {
		return importerr.Mark(importerr.StageTarget, importerr.Terminal, errors.New("Target disk is not a block device"))
	}

	var size uint64
	_, _, errno := unix.Syscall(unix.SYS_IOCTL, uintptr(fd), unix.BLKGETSIZE64, uintptr(unsafe.Pointer(&size)))
	if errno != 0 {
		return fmt.Errorf("Failed to get the size of the target disk: %w", errno)
	}

	if size > math.MaxInt64 {
		return fmt.Errorf("Target disk size %d is out of range", size)
	}

	logical, err := unix.IoctlGetInt(fd, unix.BLKSSZGET)
	if err != nil {
		return fmt.Errorf("Failed to get the logical block size of the target disk: %w", err)
	}

	geometry.TargetSize = int64(size)
	geometry.LogicalBlock = int64(logical)
	geometry.PageSize = int64(unix.Getpagesize())

	var stx unix.Statx_t
	err = unix.Statx(fd, "", unix.AT_EMPTY_PATH, unix.STATX_DIOALIGN, &stx)
	geometry.DIOOffsetAlign, geometry.DIOMemAlign = directIOAlignment(err, &stx)

	return nil
}

// directIOAlignment returns the direct I/O offset and memory alignment that statx reported. Without them (an error, no
// STATX_DIOALIGN or a zero value), the logical block size rules offsets (0 here) and one page rules memory.
func directIOAlignment(statxErr error, stx *unix.Statx_t) (int64, int64) {
	if statxErr == nil && stx.Mask&unix.STATX_DIOALIGN != 0 && stx.Dio_offset_align != 0 && stx.Dio_mem_align != 0 {
		return int64(stx.Dio_offset_align), int64(stx.Dio_mem_align)
	}

	return 0, 4096
}

// queryChangedAreas returns one page of the areas that changed since changeID; tests replace it.
var queryChangedAreas = func(ctx context.Context, s *NbdkitServer, changeID string, offset int64) (rangecopy.Page, error) {
	req := types.QueryChangedDiskAreas{
		This:        s.Servers.VirtualMachine.Reference(),
		Snapshot:    &s.Servers.SnapshotRef,
		DeviceKey:   s.Disk.Key,
		StartOffset: offset,
		ChangeId:    changeID,
	}

	res, err := methods.QueryChangedDiskAreas(ctx, s.Servers.VirtualMachine.Client(), &req)
	if err != nil {
		return rangecopy.Page{}, fmt.Errorf("Failed to query disk changes: %w", err)
	}

	// The areas get their exact size at once, so the conversion makes no growth copies of a large answer.
	page := rangecopy.Page{Start: res.Returnval.StartOffset, Length: res.Returnval.Length}
	page.Areas = make([]rangecopy.Range, 0, len(res.Returnval.ChangedArea))
	for _, area := range res.Returnval.ChangedArea {
		page.Areas = append(page.Areas, rangecopy.Range{Offset: area.Start, Length: area.Length})
	}

	return page, nil
}

// incrementalCopy copies the areas that changed since the cursor of the target and makes them durable.
// The cursor is not touched here: only a nil error permits the caller to publish the new change ID.
func (s *NbdkitServer) incrementalCopy(ctx context.Context, t target.Target, path string, statusCallback func(string, bool)) (stats deltaStats, err error) {
	diskName, _, err := vmware.IsSupportedDisk(s.Disk)
	if err != nil {
		return stats, err
	}

	index := 1
	for i, server := range s.Servers.Servers {
		serverDiskName, _, err := vmware.IsSupportedDisk(server.Disk)
		if err != nil {
			return stats, err
		}

		if serverDiskName == diskName {
			index = i + 1
			break
		}
	}

	log := slog.With(
		slog.String("vm", s.Servers.VirtualMachine.Name()),
		slog.String("disk", diskName),
	)

	log.Info("Starting incremental copy")

	currentChangeId, err := t.GetCurrentChangeID(ctx)
	if err != nil {
		return stats, err
	}

	capacity := s.Disk.CapacityInBytes
	err = s.authorizeLogin(ctx)
	if err != nil {
		return stats, err
	}

	copier, limits, err := openDeltaCopier(s.Nbdkit.LibNBDExportName(), path, capacity, copySettings())
	if err != nil {
		return stats, fmt.Errorf("Failed to open the incremental copy of disk %q: %w", diskName, err)
	}

	stats.inflight = limits.Inflight
	stats.request = limits.Request

	// One exit path closes the reader, the target and the buffers; it does not wait for the attempt to be cancelled.
	defer func() {
		err = errors.Join(err, copier.Abort())
		counters := copier.Stats()
		stats.written = counters.WrittenBytes
		stats.slotWait = counters.SlotWait
		stats.writerIdle = counters.WriterIdle
	}()

	bar := progress.DataProgressBar("Incremental copy", capacity)
	var reported time.Time
	normalized := 0
	stats.changed, err = copier.CopyPages(ctx, rangecopy.Scan{
		Capacity: capacity,
		Query: func(ctx context.Context, offset int64) (rangecopy.Page, error) {
			return queryChangedAreas(ctx, s, currentChangeId.Value, offset)
		},
		Progress: func(position int64) {
			if position < capacity && time.Since(reported) < progressInterval {
				return
			}

			reported = time.Now()
			_ = bar.Set64(position)
			statusCallback(fmt.Sprintf("Importing disk (%d/%d) %q: %02.2f%% complete", index, len(s.Servers.Servers), diskName, float64(position)/float64(capacity)*100.0), false)
		},
		Warn: func(message string) {
			normalized++
			if normalized == 1 {
				log.Warn("Changed-area page deviates from the request and was normalized", slog.String("reason", message))
			}
		},
	})
	if normalized > 1 {
		log.Warn("Further changed-area pages were normalized", slog.Int("count", normalized-1))
	}

	if err != nil {
		return stats, err
	}

	err = copier.Commit(ctx)
	if err != nil {
		return stats, fmt.Errorf("Failed to complete the incremental copy of disk %q: %w", diskName, err)
	}

	return stats, nil
}
