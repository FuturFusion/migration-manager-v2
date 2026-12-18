package vmware_nbdkit

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func TestDirectIOAlignment(t *testing.T) {
	reported := unix.Statx_t{Mask: unix.STATX_DIOALIGN, Dio_offset_align: 512, Dio_mem_align: 4}

	tests := []struct {
		name       string
		err        error
		stx        unix.Statx_t
		wantOffset int64
		wantMem    int64
	}{
		{name: "reported alignment", stx: reported, wantOffset: 512, wantMem: 4},
		{name: "statx failed", err: errors.New("no statx"), stx: reported, wantOffset: 0, wantMem: 4096},
		{name: "older kernel without the mask bit", stx: unix.Statx_t{Dio_offset_align: 512, Dio_mem_align: 4}, wantOffset: 0, wantMem: 4096},
		{name: "zero offset alignment", stx: unix.Statx_t{Mask: unix.STATX_DIOALIGN, Dio_mem_align: 4}, wantOffset: 0, wantMem: 4096},
		{name: "zero memory alignment", stx: unix.Statx_t{Mask: unix.STATX_DIOALIGN, Dio_offset_align: 512}, wantOffset: 0, wantMem: 4096},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			offset, mem := directIOAlignment(tc.err, &tc.stx)
			require.Equal(t, tc.wantOffset, offset)
			require.Equal(t, tc.wantMem, mem)
		})
	}
}
