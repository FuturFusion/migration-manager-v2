package target

import (
	"context"
	"errors"
	"log/slog"
	"strconv"

	"github.com/gosimple/slug"
	"github.com/vmware/govmomi/object"
	"github.com/vmware/govmomi/vim25/types"

	"github.com/FuturFusion/migration-manager/internal/migratekit/vmware"
)

func DiskLabel(vm *object.VirtualMachine, disk *types.VirtualDisk) string {
	return slug.Make(vm.Name() + "-" + strconv.Itoa(int(disk.Key)))
}

// NeedsFullCopy decides whether the disk needs a full copy and whether the target is clean, or refuses a forbidden one.
func NeedsFullCopy(ctx context.Context, t Target) (bool, bool, error) {
	needFull, clean, reason, err := fullCopyDecision(ctx, t)
	if err != nil {
		return false, false, err
	}

	if needFull && FullCopyForbidden(ctx) {
		return false, false, &FinalFullCopyError{Disk: diskName(t), Reason: reason}
	}

	return needFull, clean, nil
}

// fullCopyDecision decides whether the disk needs a full copy, whether the target is clean, and why.
func fullCopyDecision(ctx context.Context, t Target) (bool, bool, string, error) {
	exists, err := t.Exists(ctx)
	if err != nil {
		return false, false, "", err
	}

	if !exists {
		slog.Info("Data does not exist, full copy needed")

		return true, true, ReasonNoTargetData, nil
	}

	currentChangeId, err := t.GetCurrentChangeID(ctx)
	if err != nil && !errors.Is(err, vmware.ErrInvalidChangeID) {
		return false, false, "", err
	}

	if currentChangeId == nil {
		slog.Info("No or invalid change ID found, assuming full copy is needed")

		return true, false, ReasonNoCursor, nil
	}

	snapshotChangeId, err := vmware.GetChangeID(t.GetDisk())
	if err != nil {
		// A saved cursor gives no delta without a readable source change ID; a pass that forbids a full copy refuses it.
		slog.Warn("Source change ID unavailable, full copy needed", slog.Any("error", err))

		return true, false, ReasonNoCBT, nil
	}

	if currentChangeId.UUID != snapshotChangeId.UUID {
		slog.Warn("Change ID mismatch, full copy needed", slog.String("currentChangeID", currentChangeId.Value), slog.String("snapshotChangeId", snapshotChangeId.Value))
		return true, false, ReasonCBTReset, nil
	}

	slog.Info("Starting incremental copy")

	return false, false, "", nil
}
