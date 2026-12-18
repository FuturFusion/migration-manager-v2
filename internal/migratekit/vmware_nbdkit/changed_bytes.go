package vmware_nbdkit

import (
	"context"

	"github.com/FuturFusion/migration-manager/internal/migratekit/passbytes"
)

// recordCompletedCopy records a completed disk copy in the pass counter: an incremental copy adds its changed bytes,
// a full copy or a conversion copy makes the pass total unknown.
func recordCompletedCopy(ctx context.Context, fullCopy bool, runV2V bool, changed int64) {
	changes := passbytes.From(ctx)
	if fullCopy || runV2V {
		changes.Unknown()
		return
	}

	changes.Incremental(changed)
}
