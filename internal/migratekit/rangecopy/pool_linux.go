//go:build linux

package rangecopy

import (
	"fmt"
	"unsafe"

	"golang.org/x/sys/unix"
)

// NewPool maps one anonymous memory region and cuts it into the slots of the limits.
// The memory is not Go heap memory, so a C library may keep a pointer into it while a read is in flight.
func NewPool(limits Limits) (Pool, error) {
	if limits.Slots < 2 || limits.Request < 1 || limits.Stride < limits.Request || limits.MemAlign < 1 || limits.Stride > MaxPoolBytes/int64(limits.Slots) {
		return Pool{}, fmt.Errorf("Invalid buffer pool layout: %+v", limits)
	}

	size := limits.PoolBytes()

	mem, err := unix.Mmap(-1, 0, int(size), unix.PROT_READ|unix.PROT_WRITE, unix.MAP_PRIVATE|unix.MAP_ANON)
	if err != nil {
		return Pool{}, fmt.Errorf("Failed to map %d bytes for the buffer pool: %w", size, err)
	}

	slots := make([][]byte, 0, limits.Slots)
	for i := range limits.Slots {
		start := int64(i) * limits.Stride
		slot := mem[start : start+limits.Request : start+limits.Request]
		if uintptr(unsafe.Pointer(unsafe.SliceData(slot)))%uintptr(limits.MemAlign) != 0 {
			_ = unix.Munmap(mem)
			return Pool{}, fmt.Errorf("Buffer %d is not aligned to %d bytes", i, limits.MemAlign)
		}

		slots = append(slots, slot)
	}

	return Pool{Slots: slots, Release: func() error { return unix.Munmap(mem) }}, nil
}
