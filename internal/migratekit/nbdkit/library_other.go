//go:build !linux

package nbdkit

import (
	"fmt"
	"runtime"
)

// LoadedLibrary is only available on Linux.
func (s *NbdkitServer) LoadedLibrary() (MappedLibrary, error) {
	return MappedLibrary{}, fmt.Errorf("%w: not supported on %s", ErrLibraryIdentity, runtime.GOOS)
}
