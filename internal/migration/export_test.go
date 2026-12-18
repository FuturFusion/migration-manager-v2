package migration

import (
	"testing"
)

// SetLightVMMaxDiskBytes sets the size limit of the light copy profile for the test and restores it at its end. Tests
// that call it must not run in parallel.
func SetLightVMMaxDiskBytes(tb testing.TB, value int64) {
	tb.Helper()

	old := lightVMMaxDiskBytes
	lightVMMaxDiskBytes = value
	tb.Cleanup(func() { lightVMMaxDiskBytes = old })
}
