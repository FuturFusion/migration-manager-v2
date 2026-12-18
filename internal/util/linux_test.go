package util

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestFindFstabDevice(t *testing.T) {
	// The lookup only compares devices whose path resolves, so the test uses real files as device paths.
	dir := t.TempDir()
	disk := filepath.Join(dir, "sda")
	data := filepath.Join(dir, "sda1")
	efi := filepath.Join(dir, "sda2")
	labelled := filepath.Join(dir, "sda3")
	for _, p := range []string{disk, data, efi, labelled} {
		require.NoError(t, os.WriteFile(p, nil, 0o600))
	}

	lsblk := LSBLKOutput{BlockDevices: []LSBLKFields{{
		Path: disk,
		Children: []LSBLKFields{
			{Path: data, UUID: "1111", PartUUID: "aaaa-01", PartLabel: "data"},
			{Path: efi, UUID: "2222", PartUUID: "c3d4e5f6-02", PartLabel: "EFI system"},
			{Path: labelled, UUID: "3333", Label: "data", PartLabel: "other"},
		},
	}}}

	cases := map[string]string{
		"PARTUUID=c3d4e5f6-02":   efi,
		"PARTUUID=C3D4E5F6-02":   efi,
		`PARTLABEL="EFI system"`: efi,
		"PARTLABEL=data":         data,
		"LABEL=data":             labelled,
		`LABEL="data"`:           labelled,
		"LABEL='data'":           labelled,
		"UUID=2222":              efi,
		efi:                      efi,
	}

	for source, want := range cases {
		parent, path, err := lsblk.FindFstabDevice(t.Context(), source)
		require.NoError(t, err, source)
		require.Equal(t, disk, parent, source)
		require.Equal(t, want, path, source)
	}

	for _, source := range []string{"PARTUUID=ffff-09", "LABEL=other", "UUID=data", "PARTLABEL=2222", "SERIAL=x", "LABEL=", "UUID=", "PARTUUID=''", `PARTLABEL=""`, "uuid=3333", "ID="} {
		_, _, err := lsblk.FindFstabDevice(t.Context(), source)
		require.Error(t, err, source)
	}
}

func TestFindFstabDeviceAmbiguous(t *testing.T) {
	dir := t.TempDir()
	disk := filepath.Join(dir, "sda")
	other := filepath.Join(dir, "sdb")
	esp1 := filepath.Join(dir, "sda1")
	esp2 := filepath.Join(dir, "sdb1")
	lv := filepath.Join(dir, "dm-0")
	for _, p := range []string{disk, other, esp1, esp2, lv} {
		require.NoError(t, os.WriteFile(p, nil, 0o600))
	}

	// Two disks with one partition label; one logical volume listed below both of its physical volumes.
	lsblk := LSBLKOutput{BlockDevices: []LSBLKFields{
		{Path: disk, Children: []LSBLKFields{{Path: esp1, PartLabel: "EFI", Children: []LSBLKFields{{Path: lv, UUID: "lvfs"}}}}},
		{Path: other, Children: []LSBLKFields{{Path: esp2, PartLabel: "EFI", Children: []LSBLKFields{{Path: lv, UUID: "lvfs"}}}}},
	}}

	_, _, err := lsblk.FindFstabDevice(t.Context(), "PARTLABEL=EFI")
	require.ErrorContains(t, err, "Ambiguous fstab source")

	_, path, err := lsblk.FindFstabDevice(t.Context(), "UUID=lvfs")
	require.NoError(t, err)
	require.Equal(t, lv, path)
}

func TestFindFstabDeviceID(t *testing.T) {
	dir := t.TempDir()
	disk := filepath.Join(dir, "sda")
	part := filepath.Join(dir, "sda1")
	for _, p := range []string{disk, part} {
		require.NoError(t, os.WriteFile(p, nil, 0o600))
	}

	// The parent's label equals the resolved path: only the real path may match.
	lsblk := LSBLKOutput{BlockDevices: []LSBLKFields{{Path: disk, Label: part, Children: []LSBLKFields{{Path: part}}}}}
	saved := findTag
	t.Cleanup(func() { findTag = saved })

	var asked string
	findTag = func(_ context.Context, tag string) (string, error) {
		asked = tag
		if tag == "ID=scsi-0QEMU_disk-part1" {
			return part, nil
		}

		return "", os.ErrNotExist
	}

	parent, path, err := lsblk.FindFstabDevice(t.Context(), `ID="scsi-0QEMU_disk-part1"`)
	require.NoError(t, err)
	require.Equal(t, "ID=scsi-0QEMU_disk-part1", asked)
	require.Equal(t, disk, parent)
	require.Equal(t, part, path)

	_, _, err = lsblk.FindFstabDevice(t.Context(), "ID=other")
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestFindDeviceCancellation(t *testing.T) {
	mapper := LSBLKFields{Path: "/dev/mapper/vg-lv"}
	parent := LSBLKFields{Path: "pv", Children: []LSBLKFields{mapper}}
	disks := LSBLKOutput{BlockDevices: []LSBLKFields{
		{Path: "disk", Children: []LSBLKFields{parent, {Path: "fallback"}}},
	}}
	resolve := func(path string) (string, error) { return path, nil }
	for _, cause := range []error{context.Canceled, context.DeadlineExceeded, nil} {
		ctx, cancel := context.WithCancel(t.Context())
		match := func(_ LSBLKFields, path string) bool {
			require.NotEqual(t, "fallback", path)
			return path == mapper.Path
		}

		_, _, err := disks.findDeviceWith(ctx, "lv", match, resolve, func(context.Context, string) (string, error) {
			if cause == nil {
				cancel()
			}

			return "", errors.Join(os.ErrPermission, cause)
		})
		cancel()
		require.ErrorIs(t, err, os.ErrPermission)
		if cause == nil {
			require.ErrorIs(t, err, context.Canceled)
		} else {
			require.ErrorIs(t, err, cause)
		}
	}
}
