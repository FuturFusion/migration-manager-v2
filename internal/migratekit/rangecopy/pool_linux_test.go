//go:build linux

package rangecopy

import (
	"testing"
	"unsafe"

	"github.com/stretchr/testify/require"
)

func TestNewPool(t *testing.T) {
	limits := Limits{Quantum: 512, Request: 4096 + 512, MemAlign: 4096, Stride: 8192, Inflight: 2, Slots: 3}
	pool, err := NewPool(limits)
	require.NoError(t, err)
	require.Len(t, pool.Slots, 3)
	for i, slot := range pool.Slots {
		require.Len(t, slot, int(limits.Request))
		require.Zero(t, uintptr(unsafe.Pointer(unsafe.SliceData(slot)))%4096)
		slot[len(slot)-1] = byte(i + 1)
	}

	require.NoError(t, pool.Release())

	limits.Slots = MaxPoolBytes/8192 + 1
	_, err = NewPool(limits)
	require.Error(t, err)

	// A stride whose product with the slot count would overflow is refused before the multiplication.
	_, err = NewPool(Limits{Quantum: 4096, Request: 4096, MemAlign: 4096, Stride: (1 << 62) + 4096, Inflight: 3, Slots: 4})
	require.ErrorContains(t, err, "Invalid buffer pool layout")
}
