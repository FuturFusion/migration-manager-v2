package api

import (
	"crypto/sha256"
	"sync"

	"github.com/FuturFusion/migration-manager/internal/server/sys"
	"github.com/FuturFusion/migration-manager/internal/util"
)

// workerDigest returns the worker digest of an architecture. Tests replace it.
var workerDigest = func(o *sys.OS, arch string) ([sha256.Size]byte, error) {
	return o.WorkerDigest(arch)
}

// workerIdentity is the worker volume that one import pass uses for one architecture.
type workerIdentity struct {
	digest [sha256.Size]byte
	volume string
	err    error
}

// workerVolumes resolves the worker volume of each architecture once per import pass, so that the preparation of the
// storage pools and the creation of the VMs use the same volume. Errors are kept too.
type workerVolumes struct {
	digest func(arch string) ([sha256.Size]byte, error)

	mu     sync.Mutex
	byArch map[string]workerIdentity
}

func newWorkerVolumes(digest func(arch string) ([sha256.Size]byte, error)) *workerVolumes {
	return &workerVolumes{digest: digest, byArch: map[string]workerIdentity{}}
}

// resolve returns the worker volume of the architecture for this pass.
func (w *workerVolumes) resolve(arch string) (workerIdentity, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	id, ok := w.byArch[arch]
	if !ok {
		digest, err := w.digest(arch)
		id = workerIdentity{err: err}
		if err == nil {
			id = workerIdentity{digest: digest, volume: util.WorkerVolume(arch, digest)}
		}

		w.byArch[arch] = id
	}

	return id, id.err
}
