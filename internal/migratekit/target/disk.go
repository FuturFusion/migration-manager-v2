package target

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/vmware/govmomi/object"
	"github.com/vmware/govmomi/vim25/types"

	"github.com/FuturFusion/migration-manager/internal/migratekit/vmware"
	"github.com/FuturFusion/migration-manager/shared/api"
)

type DiskTarget struct {
	VirtualMachine *object.VirtualMachine
	Disk           *types.VirtualDisk
	DeviceTarget   string
}

func NewDiskTarget(vm *object.VirtualMachine, disk *types.VirtualDisk, deviceTarget string) (*DiskTarget, error) {
	return &DiskTarget{
		VirtualMachine: vm,
		Disk:           disk,
		DeviceTarget:   deviceTarget,
	}, nil
}

func (t *DiskTarget) GetDisk() *types.VirtualDisk {
	return t.Disk
}

func (t *DiskTarget) Connect(ctx context.Context) error {
	return nil
}

func (t *DiskTarget) GetPath(ctx context.Context) (string, error) {
	return t.DeviceTarget, nil
}

func (t *DiskTarget) Disconnect(ctx context.Context) error {
	return nil
}

func (t *DiskTarget) Exists(ctx context.Context) (bool, error) {
	_, err := os.Stat(t.DeviceTarget)
	if err != nil {
		return false, err
	}
	return true, nil
}

// ChangeIDPath returns the file that holds the change ID cursor of the target disk.
func (t *DiskTarget) ChangeIDPath() string {
	return ChangeIDPathForDevice(t.DeviceTarget)
}

// ChangeIDPathForDevice returns the file that holds the change ID cursor of a worker device.
func ChangeIDPathForDevice(device string) string {
	diskParts := strings.Split(device, "/")
	return fmt.Sprintf("/tmp/migration-manager_%s.cid", diskParts[len(diskParts)-1])
}

// InvalidateChangeIDs makes the cursor of every device invalid, so the next copy of each disk is a full copy.
// It tries every device and does not depend on a cancellation.
func InvalidateChangeIDs(devices []string) error {
	var errs []error
	for _, device := range devices {
		err := invalidateCursor(ChangeIDPathForDevice(device))
		if err != nil {
			errs = append(errs, fmt.Errorf("Failed to invalidate the change ID of %q: %w", device, err))
		}
	}

	return errors.Join(errs...)
}

// invalidateCursor writes the empty value; when that fails, a removed or missing file is no cursor either.
func invalidateCursor(path string) error {
	err := writeCursor(context.Background(), path, "")
	if err == nil {
		return nil
	}

	removeErr := os.Remove(path)
	if removeErr == nil || errors.Is(removeErr, fs.ErrNotExist) {
		return nil
	}

	return errors.Join(err, removeErr)
}

type cursorKey struct{}

type diskCursors struct {
	mu      sync.Mutex
	ids     map[string]string
	publish func(context.Context, string, string) error
	failure error
}

// WithCursors shares the command's acknowledged change IDs across all disk jobs and attempts.
func WithCursors(ctx context.Context, disks map[string]api.CursorDisk, publish func(context.Context, string, string) error) context.Context {
	c := &diskCursors{ids: make(map[string]string, len(disks)), publish: publish}
	for name, disk := range disks {
		if disk.State == api.CursorComplete {
			c.ids[name] = disk.ChangeID
		}
	}

	return context.WithValue(ctx, cursorKey{}, c)
}

func cursorsFrom(ctx context.Context) *diskCursors {
	c, _ := ctx.Value(cursorKey{}).(*diskCursors)
	return c
}

// CursorError preserves a failed publish even when another disk cancelled the attempt first.
func CursorError(ctx context.Context) error {
	c := cursorsFrom(ctx)
	if c == nil {
		return nil
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	return c.failure
}

func (t *DiskTarget) GetCurrentChangeID(ctx context.Context) (*vmware.ChangeID, error) {
	c := cursorsFrom(ctx)
	if c != nil {
		name, _, err := vmware.IsSupportedDisk(t.Disk)
		if err != nil {
			return nil, err
		}

		c.mu.Lock()
		value := c.ids[name]
		c.mu.Unlock()
		id, err := vmware.ParseChangeID(value)
		if err != nil || id.UUID == "" || id.Number == "" {
			return nil, vmware.ErrInvalidChangeID
		}

		return id, nil
	}

	data, err := os.ReadFile(t.ChangeIDPath())
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}

	return vmware.ParseChangeID(string(data))
}

func (t *DiskTarget) WriteChangeID(ctx context.Context, changeID *vmware.ChangeID) error {
	c := cursorsFrom(ctx)
	if c != nil {
		name, _, err := vmware.IsSupportedDisk(t.Disk)
		if err != nil {
			return err
		}

		if ctx.Err() != nil {
			return context.Cause(ctx)
		}

		err = c.publish(ctx, name, changeID.Value)
		c.mu.Lock()
		defer c.mu.Unlock()
		if err != nil {
			err = fmt.Errorf("Failed to publish the change ID of %q: %w", name, err)
			if c.failure == nil {
				c.failure = err
			}

			return err
		}

		c.ids[name] = changeID.Value
		return nil
	}

	return writeCursor(ctx, t.ChangeIDPath(), changeID.Value)
}

// writeCursor replaces the cursor file in one step, so a reader sees the old or the new value and never a part.
// After a cancellation the old cursor stays; only the empty value, which invalidates the cursor, is still written.
func writeCursor(ctx context.Context, path string, value string) error {
	temp, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+".tmp-*")
	if err != nil {
		return fmt.Errorf("Failed to create the change ID file: %w", err)
	}

	n, err := temp.WriteString(value)
	if err == nil && n != len(value) {
		err = io.ErrShortWrite
	}

	if err == nil {
		err = temp.Chmod(0o644)
	}

	closeErr := temp.Close()
	if err == nil {
		err = closeErr
	}

	if err == nil && value != "" && ctx.Err() != nil {
		err = context.Cause(ctx)
	}

	if err == nil {
		err = os.Rename(temp.Name(), path)
	}

	if err != nil {
		_ = os.Remove(temp.Name())
		return fmt.Errorf("Failed to write the change ID file %q: %w", path, err)
	}

	return nil
}
