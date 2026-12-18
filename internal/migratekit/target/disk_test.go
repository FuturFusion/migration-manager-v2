package target

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestWriteCursor(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "migration-manager_sda.cid")
	ctx := context.Background()

	// requireCursor checks the live cursor and that no temporary file stays behind.
	requireCursor := func(want string) {
		t.Helper()
		data, err := os.ReadFile(path)
		require.NoError(t, err)
		require.Equal(t, want, string(data))
		entries, err := os.ReadDir(dir)
		require.NoError(t, err)
		require.Len(t, entries, 1)
	}

	require.NoError(t, writeCursor(ctx, path, "uuid/1"))
	requireCursor("uuid/1")
	require.NoError(t, writeCursor(ctx, path, "uuid/2"))
	requireCursor("uuid/2")
	if runtime.GOOS != "windows" {
		info, err := os.Stat(path)
		require.NoError(t, err)
		require.Equal(t, os.FileMode(0o644), info.Mode().Perm())
	}

	// A cancelled copy keeps its old cursor, but an invalidation is still written.
	errStop := errors.New("sibling failed")
	cancelled, cancel := context.WithCancelCause(ctx)
	cancel(errStop)
	require.ErrorIs(t, writeCursor(cancelled, path, "uuid/3"), errStop)
	requireCursor("uuid/2")
	require.NoError(t, writeCursor(cancelled, path, ""))
	requireCursor("")

	// A failed replacement keeps the live cursor and removes the temporary file.
	blocked := filepath.Join(dir, "blocked.cid")
	require.NoError(t, os.Mkdir(blocked, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(blocked, "keep"), nil, 0o600))
	require.Error(t, writeCursor(ctx, blocked, "uuid/4"))
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(t, entries, 2)

	require.Error(t, writeCursor(ctx, filepath.Join(dir, "missing", "disk.cid"), "uuid/5"))
}

func TestInvalidateChangeIDs(t *testing.T) {
	// The cursor file of a device has one rule, for the copy and for the invalidation.
	require.Equal(t, "/tmp/migration-manager_sdb.cid", ChangeIDPathForDevice("/dev/sdb"))
	require.Equal(t, ChangeIDPathForDevice("/dev/sdc"), (&DiskTarget{DeviceTarget: "/dev/sdc"}).ChangeIDPath())

	dir := t.TempDir()
	devices := make([]string, 0, 2)
	cursors := make([]string, 0, 2)
	for _, name := range []string{"a", "b"} {
		device := filepath.Join(dir, fmt.Sprintf("mmv2-invalidate-%d-%s", os.Getpid(), name))
		require.NoError(t, os.WriteFile(device, nil, 0o600))
		cursor := ChangeIDPathForDevice(device)
		t.Cleanup(func() { _ = os.RemoveAll(cursor) })
		devices = append(devices, device)
		cursors = append(cursors, cursor)
	}

	// arm gives the second device a valid cursor again and returns its content after the invalidation.
	arm := func() func() string {
		require.NoError(t, os.WriteFile(cursors[1], []byte("uuid/2"), 0o644))
		return func() string {
			data, err := os.ReadFile(cursors[1])
			require.NoError(t, err)
			return string(data)
		}
	}

	// Two valid cursors become invalid: the next copy of each disk is a full copy.
	require.NoError(t, os.WriteFile(cursors[0], []byte("uuid/1"), 0o644))
	second := arm()
	require.NoError(t, InvalidateChangeIDs(devices))
	require.Empty(t, second())
	for _, device := range devices {
		full, clean, err := NeedsFullCopy(context.Background(), &DiskTarget{DeviceTarget: device})
		require.NoError(t, err)
		require.True(t, full)
		require.False(t, clean)
	}

	// A cursor that cannot be replaced is removed: a missing file is no cursor.
	require.NoError(t, os.Remove(cursors[0]))
	require.NoError(t, os.Mkdir(cursors[0], 0o755))
	second = arm()
	require.NoError(t, InvalidateChangeIDs(devices))
	require.NoDirExists(t, cursors[0])
	require.Empty(t, second())

	// A cursor that can be neither replaced nor removed is an error that names its device; the other device is
	// still invalidated.
	require.NoError(t, os.Mkdir(cursors[0], 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(cursors[0], "keep"), nil, 0o600))
	second = arm()
	err := InvalidateChangeIDs(devices)
	require.ErrorContains(t, err, fmt.Sprintf("Failed to invalidate the change ID of %q", devices[0]))
	require.NotContains(t, err.Error(), devices[1])
	require.DirExists(t, cursors[0])
	require.Empty(t, second())
}
