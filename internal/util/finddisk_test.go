package util

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestFindDiskDevicePathOnly(t *testing.T) {
	// A device path names one device: another device whose name, UUID or label equals the path is not it.
	lsblk := LSBLKOutput{BlockDevices: []LSBLKFields{
		{Path: "/dev/zero", Name: "/dev/null", UUID: "/dev/null", Label: "/dev/null"},
		{Path: "/dev/null"},
	}}

	parent, path, err := lsblk.FindDisk(t.Context(), "/dev/null")
	require.NoError(t, err)
	require.Equal(t, "/dev/null", parent)
	require.Equal(t, "/dev/null", path)
}

func TestFstabIdentity(t *testing.T) {
	dir := t.TempDir()
	part := filepath.Join(dir, "part")
	require.NoError(t, os.WriteFile(part, nil, 0o600))
	alias := filepath.Join(dir, "alias")
	require.NoError(t, os.Symlink(part, alias))

	// An absolute source matches its resolved device only, not a name, UUID or label equal to it.
	disk := LSBLKFields{Path: dir, Label: alias, UUID: alias, Name: alias, Children: []LSBLKFields{{Path: part}}}
	tree := LSBLKOutput{BlockDevices: []LSBLKFields{disk}}
	_, path, err := tree.FindFstabDevice(t.Context(), alias)
	require.NoError(t, err)
	require.Equal(t, part, path)

	// A bare word is no fstab source.
	_, _, err = tree.FindFstabDevice(t.Context(), "data")
	require.ErrorContains(t, err, `Unsupported fstab source "data"`)

	// A mapper match must translate to the same device.
	tree.BlockDevices[0].Children[0].Path = "/dev/mapper/vg-lv"
	match := func(c LSBLKFields, _ string) bool { return c.Path != dir }
	info := func(context.Context, string) (string, error) { return "vg/lv", nil }
	for _, same := range []bool{true, false} {
		resolve := func(name string) (string, error) {
			if same || name == "/dev/mapper/vg-lv" {
				return "/dev/dm-1", nil
			}

			return "/dev/dm-2", nil
		}

		_, path, err = tree.findDeviceWith(t.Context(), alias, match, resolve, info)
		if same {
			require.NoError(t, err)
			require.Equal(t, "/dev/vg/lv", path)
		} else {
			require.ErrorContains(t, err, "does not match")
		}
	}

	// A mapper that cannot be inspected is an error, not a non-match.
	failing := func(context.Context, string) (string, error) { return "", os.ErrPermission }
	_, _, err = tree.findDeviceWith(t.Context(), alias, match, func(string) (string, error) { return "/dev/dm-1", nil }, failing)
	require.ErrorIs(t, err, os.ErrPermission)
	require.ErrorContains(t, err, `Failed to inspect mapper "/dev/mapper/vg-lv"`)
}
