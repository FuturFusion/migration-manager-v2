package internal

import (
	"github.com/FuturFusion/migration-manager/shared/api"
)

const IncusSnapshotName string = "incusMigration"

// MaxParallelDisks is the number of disks of one VM that a worker copies at the same time. The shared API defines it,
// because the disk policy of a source needs it too.
const MaxParallelDisks = api.MaxParallelDisks
