package target

import (
	"context"
	"fmt"

	"github.com/FuturFusion/migration-manager/internal/migratekit/vmware"
)

// Reasons for a full copy, as FinalFullCopyError reports them.
const (
	ReasonNoTargetData = "the target disk has no data"
	ReasonNoCursor     = "no valid cursor"
	ReasonNoCBT        = "the change tracking (CBT) of the source disk is off or cannot be read"
	ReasonCBTReset     = "the change tracking (CBT) of the source disk was reset"
)

type fullCopyForbiddenKey struct{}

// WithFullCopyForbidden marks a pass whose disks must not start a full copy.
func WithFullCopyForbidden(ctx context.Context) context.Context {
	return context.WithValue(ctx, fullCopyForbiddenKey{}, true)
}

// FullCopyForbidden reports whether the pass forbids a full copy of any disk.
func FullCopyForbidden(ctx context.Context) bool {
	forbidden, _ := ctx.Value(fullCopyForbiddenKey{}).(bool)
	return forbidden
}

// FinalFullCopyError refuses a full copy in a pass that forbids it; an empty Disk means every disk of the pass.
type FinalFullCopyError struct {
	Disk   string
	Reason string
}

func (e *FinalFullCopyError) Error() string {
	disk := "the disks"
	if e.Disk != "" {
		disk = fmt.Sprintf("disk %q", e.Disk)
	}

	return fmt.Sprintf("Final import stopped before a full copy of %s (%s)", disk, e.Reason)
}

func diskName(t Target) string {
	name, _, _ := vmware.IsSupportedDisk(t.GetDisk())
	return name
}
