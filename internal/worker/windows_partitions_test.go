package worker

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	internalUtil "github.com/FuturFusion/migration-manager/internal/util"
)

// fakePartition is what the fake probes of a test return for one partition.
type fakePartition struct {
	oemID      string
	oemErrs    int
	state      BitLockerState
	stateErr   error
	viewErr    error
	listings   map[string][]string
	listErrs   map[string]int
	teardownFn bool
}

// fakeWindowsOps returns probes for the given partitions and the number of clear-key views opened.
func fakeWindowsOps(t *testing.T, parts map[string]*fakePartition) (windowsPartitionOps, *int) {
	t.Helper()

	views := 0
	ops := windowsPartitionOps{
		oemID: func(device string) (string, error) {
			p := parts[device]
			if p == nil {
				return "\x00\x00\x00\x00\x00\x00\x00\x00", nil
			}

			if p.oemErrs > 0 {
				p.oemErrs--
				return "", errors.New("read error")
			}

			return p.oemID, nil
		},
		list: func(_ context.Context, device string, dir string) ([]string, error) {
			device = strings.TrimPrefix(device, "/view")
			device = strings.TrimSuffix(device, "/dislocker-file")
			p := parts[device]
			if p == nil {
				return nil, errors.New("not NTFS")
			}

			if p.listErrs[dir] > 0 {
				p.listErrs[dir]--
				return nil, errors.New("list error")
			}

			entries, ok := p.listings[dir]
			if !ok {
				return nil, errors.New("no such directory")
			}

			return entries, nil
		},
		bitLocker: func(_ context.Context, device string) (BitLockerState, error) {
			return parts[device].state, parts[device].stateErr
		},
		clearKey: func(_ context.Context, device string, inspect func(file string) error) error {
			views++
			p := parts[device]
			if p.viewErr != nil {
				return p.viewErr
			}

			err := inspect("/view" + device + "/dislocker-file")
			if p.teardownFn {
				return errors.Join(err, errClearKeyTeardown)
			}

			return err
		},
	}

	return ops, &views
}

func rootDisk(children ...internalUtil.LSBLKFields) internalUtil.LSBLKOutput {
	for i := range children {
		children[i].PKName = "sda"
	}

	return internalUtil.LSBLKOutput{BlockDevices: []internalUtil.LSBLKFields{{Name: "sda", Serial: "incus_root", Children: children}}}
}

func windowsRootListing() map[string][]string {
	return map[string][]string{"/": {"Program Files/", "Program Files (x86)/", "Users/", "Windows/", "pagefile.sys"}}
}

func winREListing(wim string) map[string][]string {
	return map[string][]string{
		"/":                   {"Recovery/"},
		"/Recovery":           {"WindowsRE/"},
		"/Recovery/WindowsRE": {wim},
	}
}

const (
	gptData    = "Microsoft basic data"
	gptWinRE   = "Windows recovery environment"
	mbrNTFS    = "HPFS/NTFS/exFAT"
	mbrWinRE   = "Hidden NTFS WinRE"
	oemFAT     = "MSDOS5.0"
	stateClear = BITLOCKERSTATE_CLEARKEY
)

func TestSelectWindowsPartitions(t *testing.T) {
	tests := []struct {
		name      string
		code      string
		disks     internalUtil.LSBLKOutput
		parts     map[string]*fakePartition
		wantMain  string
		wantRec   string
		wantNote  string
		wantLock  []string
		wantViews int
		wantErr   string
	}{
		{
			name:  "GPT with the default partition name",
			disks: rootDisk(internalUtil.LSBLKFields{Name: "sda1", PartTypeName: "EFI System"}, internalUtil.LSBLKFields{Name: "sda2", PartTypeName: "Microsoft reserved"}, internalUtil.LSBLKFields{Name: "sda3", PartLabel: "Basic data partition", PartTypeName: gptData}, internalUtil.LSBLKFields{Name: "sda4", PartTypeName: gptWinRE}),
			parts: map[string]*fakePartition{
				"/dev/sda1": {oemID: oemFAT},
				"/dev/sda3": {oemID: oemIDNTFS, listings: windowsRootListing()},
				"/dev/sda4": {oemID: oemIDNTFS, listings: winREListing("Winre.wim")},
			},
			wantMain: "sda3", wantRec: "sda4",
		},
		{
			name:  "GPT with a custom partition name",
			disks: rootDisk(internalUtil.LSBLKFields{Name: "sda1", PartLabel: "OS", PartTypeName: gptData}, internalUtil.LSBLKFields{Name: "sda2", PartLabel: "Recovery", PartTypeName: gptWinRE}),
			parts: map[string]*fakePartition{
				"/dev/sda1": {oemID: oemIDNTFS, listings: windowsRootListing()},
				"/dev/sda2": {oemID: oemIDNTFS, listings: winREListing("winre.wim")},
			},
			wantMain: "sda1", wantRec: "sda2",
		},
		{
			name:  "MBR with a hidden recovery partition",
			disks: rootDisk(internalUtil.LSBLKFields{Name: "sda1", PartTypeName: mbrNTFS}, internalUtil.LSBLKFields{Name: "sda2", PartTypeName: mbrNTFS}, internalUtil.LSBLKFields{Name: "sda3", PartTypeName: mbrWinRE}),
			parts: map[string]*fakePartition{
				"/dev/sda1": {oemID: oemIDNTFS, listings: map[string][]string{"/": {"Boot/", "bootmgr"}}},
				"/dev/sda2": {oemID: oemIDNTFS, listings: windowsRootListing()},
				"/dev/sda3": {oemID: oemIDNTFS, listings: winREListing("Winre.wim")},
			},
			wantMain: "sda2", wantRec: "sda3",
		},
		{
			name:  "Windows Server 2003 directory name",
			code:  "2k3",
			disks: rootDisk(internalUtil.LSBLKFields{Name: "sda1", PartTypeName: mbrNTFS}, internalUtil.LSBLKFields{Name: "sda2", PartTypeName: mbrNTFS}),
			parts: map[string]*fakePartition{
				"/dev/sda1": {oemID: oemIDNTFS, listings: windowsRootListing()},
				"/dev/sda2": {oemID: oemIDNTFS, listings: map[string][]string{"/": {"Program Files/", "WINDOWS/"}}},
			},
			wantMain: "sda2", wantNote: "none",
		},
		{
			name:  "Files named like the directories do not count",
			disks: rootDisk(internalUtil.LSBLKFields{Name: "sda1", PartTypeName: gptData}, internalUtil.LSBLKFields{Name: "sda2", PartTypeName: gptData}),
			parts: map[string]*fakePartition{
				"/dev/sda1": {oemID: oemIDNTFS, listings: map[string][]string{"/": {"Program Files", "Windows"}}},
				"/dev/sda2": {oemID: oemIDNTFS, listings: windowsRootListing()},
			},
			wantMain: "sda2", wantNote: "none",
		},
		{
			name:  "Three Windows installations",
			disks: rootDisk(internalUtil.LSBLKFields{Name: "sda3", PartTypeName: gptData}, internalUtil.LSBLKFields{Name: "sda2", PartTypeName: gptData}, internalUtil.LSBLKFields{Name: "sda1", PartTypeName: gptData}),
			parts: map[string]*fakePartition{
				"/dev/sda1": {oemID: oemIDNTFS, listings: windowsRootListing()},
				"/dev/sda2": {oemID: oemIDNTFS, listings: windowsRootListing()},
				"/dev/sda3": {oemID: oemIDNTFS, listings: windowsRootListing()},
			},
			wantErr: "Found more than one candidate Windows installation on the root disk: /dev/sda1, /dev/sda2, /dev/sda3",
		},
		{
			name: "Two root disks",
			disks: internalUtil.LSBLKOutput{BlockDevices: []internalUtil.LSBLKFields{
				{Name: "sdb", Serial: "incus_root", Children: []internalUtil.LSBLKFields{{Name: "sdb1", PKName: "sdb"}}},
				{Name: "sda", Serial: "incus_root", Children: []internalUtil.LSBLKFields{{Name: "sda1", PKName: "sda"}}},
			}},
			parts: map[string]*fakePartition{
				"/dev/sda1": {oemID: oemIDNTFS, listings: windowsRootListing()},
				"/dev/sdb1": {oemID: oemIDNTFS, listings: winREListing("Winre.wim")},
			},
			wantErr: "Found 2 disks with serial incus_root",
		},
		{
			name:  "A recovery-type partition with Windows content counts as an installation",
			disks: rootDisk(internalUtil.LSBLKFields{Name: "sda1", PartTypeName: gptData}, internalUtil.LSBLKFields{Name: "sda2", PartTypeName: gptWinRE}),
			parts: map[string]*fakePartition{
				"/dev/sda1": {oemID: oemIDNTFS, listings: windowsRootListing()},
				"/dev/sda2": {oemID: oemIDNTFS, listings: windowsRootListing()},
			},
			wantErr: "Found more than one candidate Windows installation on the root disk: /dev/sda1, /dev/sda2",
		},
		{
			name:  "Clear-key BitLocker installation",
			disks: rootDisk(internalUtil.LSBLKFields{Name: "sda1", PartTypeName: gptData}, internalUtil.LSBLKFields{Name: "sda2", PartTypeName: gptWinRE}),
			parts: map[string]*fakePartition{
				"/dev/sda1": {oemID: oemIDBitLocker, state: stateClear, listings: windowsRootListing()},
				"/dev/sda2": {oemID: oemIDNTFS, listings: winREListing("Winre.wim")},
			},
			wantMain: "sda1", wantRec: "sda2", wantViews: 1,
		},
		{
			name:  "Locked BitLocker data partition next to the installation",
			disks: rootDisk(internalUtil.LSBLKFields{Name: "sda1", PartTypeName: gptData}, internalUtil.LSBLKFields{Name: "sda2", PartTypeName: gptData}),
			parts: map[string]*fakePartition{
				"/dev/sda1": {oemID: oemIDNTFS, listings: windowsRootListing()},
				"/dev/sda2": {oemID: oemIDBitLocker, state: BITLOCKERSTATE_ENCRYPTED},
			},
			wantMain: "sda1", wantNote: "none", wantLock: []string{"/dev/sda2"},
		},
		{
			name:  "Only a locked BitLocker partition",
			disks: rootDisk(internalUtil.LSBLKFields{Name: "sda1", PartTypeName: gptData}, internalUtil.LSBLKFields{Name: "sda2", PartTypeName: "EFI System"}),
			parts: map[string]*fakePartition{
				"/dev/sda1": {oemID: oemIDBitLocker, state: BITLOCKERSTATE_ENCRYPTED},
				"/dev/sda2": {oemID: oemFAT},
			},
			wantErr: "No Windows installation identified on the root disk. BitLocker without a clear key detected on /dev/sda1. Partition results: /dev/sda1: BitLocker without a clear key, /dev/sda2: unsupported signature",
		},
		{
			name:  "No Windows installation",
			disks: rootDisk(internalUtil.LSBLKFields{Name: "sda1", PartTypeName: gptData}),
			parts: map[string]*fakePartition{
				"/dev/sda1": {oemID: oemIDNTFS, listings: map[string][]string{"/": {"Data/"}}},
			},
			wantErr: "Could not find a Windows installation on the root disk: /dev/sda1: no Windows installation",
		},
		{
			name:  "Unknown BitLocker state next to the installation",
			disks: rootDisk(internalUtil.LSBLKFields{Name: "sda1", PartTypeName: gptData}, internalUtil.LSBLKFields{Name: "sda2", PartTypeName: gptData}),
			parts: map[string]*fakePartition{
				"/dev/sda1": {oemID: oemIDNTFS, listings: windowsRootListing()},
				"/dev/sda2": {oemID: oemIDBitLocker, state: BITLOCKERSTATE_UNKNOWN, stateErr: errors.New("dislocker failed")},
			},
			wantErr: "Cannot establish a unique Windows installation on the root disk: /dev/sda1: Windows installation, /dev/sda2: BitLocker state unknown",
		},
		{
			name:  "BitLocker signature reported as unencrypted",
			disks: rootDisk(internalUtil.LSBLKFields{Name: "sda1", PartTypeName: gptData}, internalUtil.LSBLKFields{Name: "sda2", PartTypeName: gptData}),
			parts: map[string]*fakePartition{
				"/dev/sda1": {oemID: oemIDNTFS, listings: windowsRootListing()},
				"/dev/sda2": {oemID: oemIDBitLocker, state: BITLOCKERSTATE_UNENCRYPTED},
			},
			wantErr: "Cannot establish a unique Windows installation on the root disk: /dev/sda1: Windows installation, /dev/sda2: BitLocker state unknown",
		},
		{
			name:  "Clear-key view that cannot open",
			disks: rootDisk(internalUtil.LSBLKFields{Name: "sda1", PartTypeName: gptData}, internalUtil.LSBLKFields{Name: "sda2", PartTypeName: gptData}),
			parts: map[string]*fakePartition{
				"/dev/sda1": {oemID: oemIDNTFS, listings: windowsRootListing()},
				"/dev/sda2": {oemID: oemIDBitLocker, state: stateClear, viewErr: errors.New("fuse failed")},
			},
			wantViews: 2,
			wantErr:   "Cannot establish a unique Windows installation on the root disk: /dev/sda1: Windows installation, /dev/sda2: clear-key BitLocker view unreadable",
		},
		{
			name:  "Clear-key view that cannot be removed",
			disks: rootDisk(internalUtil.LSBLKFields{Name: "sda1", PartTypeName: gptData}, internalUtil.LSBLKFields{Name: "sda2", PartTypeName: gptData}),
			parts: map[string]*fakePartition{
				"/dev/sda1": {oemID: oemIDNTFS, listings: windowsRootListing()},
				"/dev/sda2": {oemID: oemIDBitLocker, state: stateClear, listings: windowsRootListing(), teardownFn: true},
			},
			wantViews: 1,
			wantErr:   "Failed to remove a read-only BitLocker view",
		},
		{
			name:  "Unreadable boot sector next to the installation",
			disks: rootDisk(internalUtil.LSBLKFields{Name: "sda1", PartTypeName: gptData}, internalUtil.LSBLKFields{Name: "sda2", PartTypeName: gptData}),
			parts: map[string]*fakePartition{
				"/dev/sda1": {oemID: oemIDNTFS, listings: windowsRootListing()},
				"/dev/sda2": {oemID: oemIDNTFS, oemErrs: 2},
			},
			wantErr: "Cannot establish a unique Windows installation on the root disk: /dev/sda1: Windows installation, /dev/sda2: boot sector unreadable",
		},
		{
			name:  "Unreadable NTFS partition next to the installation",
			disks: rootDisk(internalUtil.LSBLKFields{Name: "sda1", PartTypeName: gptData}, internalUtil.LSBLKFields{Name: "sda2", PartTypeName: gptData}),
			parts: map[string]*fakePartition{
				"/dev/sda1": {oemID: oemIDNTFS, listings: windowsRootListing()},
				"/dev/sda2": {oemID: oemIDNTFS, listErrs: map[string]int{"/": 2}},
			},
			wantErr: "Cannot establish a unique Windows installation on the root disk: /dev/sda1: Windows installation, /dev/sda2: NTFS root directory unreadable",
		},
		{
			name:  "One failed read is retried",
			disks: rootDisk(internalUtil.LSBLKFields{Name: "sda1", PartTypeName: gptData}),
			parts: map[string]*fakePartition{
				"/dev/sda1": {oemID: oemIDNTFS, oemErrs: 1, listings: windowsRootListing(), listErrs: map[string]int{"/": 1}},
			},
			wantMain: "sda1", wantNote: "none",
		},
		{
			name:  "Recovery partition without a recovery image",
			disks: rootDisk(internalUtil.LSBLKFields{Name: "sda1", PartTypeName: gptData}, internalUtil.LSBLKFields{Name: "sda2", PartTypeName: gptWinRE}),
			parts: map[string]*fakePartition{
				"/dev/sda1": {oemID: oemIDNTFS, listings: windowsRootListing()},
				"/dev/sda2": {oemID: oemIDNTFS, listings: map[string][]string{"/": {"Recovery/"}, "/Recovery": {"WindowsRE/"}, "/Recovery/WindowsRE": {"boot.sdi", "winre.wim/"}}},
			},
			wantMain: "sda1", wantNote: "none",
		},
		{
			name:  "Recovery directory in another case",
			disks: rootDisk(internalUtil.LSBLKFields{Name: "sda1", PartTypeName: gptData}, internalUtil.LSBLKFields{Name: "sda2", PartTypeName: gptWinRE}),
			parts: map[string]*fakePartition{
				"/dev/sda1": {oemID: oemIDNTFS, listings: windowsRootListing()},
				"/dev/sda2": {oemID: oemIDNTFS, listings: map[string][]string{"/": {"RECOVERY/"}, "/RECOVERY": {"WindowsRE/"}, "/RECOVERY/WindowsRE": {"winre.wim"}}},
			},
			wantMain: "sda1", wantNote: "none",
		},
		{
			name:  "Image names in another case",
			disks: rootDisk(internalUtil.LSBLKFields{Name: "sda1", PartTypeName: gptData}, internalUtil.LSBLKFields{Name: "sda2", PartTypeName: gptWinRE}),
			parts: map[string]*fakePartition{
				"/dev/sda1": {oemID: oemIDNTFS, listings: windowsRootListing()},
				"/dev/sda2": {oemID: oemIDNTFS, listings: map[string][]string{"/": {"Recovery/"}, "/Recovery": {"windowsre/"}, "/Recovery/windowsre": {"WINRE.WIM"}}},
			},
			wantMain: "sda1", wantRec: "sda2",
		},
		{
			name:  "Two recovery images",
			disks: rootDisk(internalUtil.LSBLKFields{Name: "sda1", PartTypeName: gptWinRE}, internalUtil.LSBLKFields{Name: "sda2", PartTypeName: gptData}, internalUtil.LSBLKFields{Name: "sda3", PartTypeName: gptWinRE}),
			parts: map[string]*fakePartition{
				"/dev/sda1": {oemID: oemIDNTFS, listings: winREListing("Winre.wim")},
				"/dev/sda2": {oemID: oemIDNTFS, listings: windowsRootListing()},
				"/dev/sda3": {oemID: oemIDNTFS, listings: winREListing("Winre.wim")},
			},
			wantMain: "sda2", wantNote: "several",
		},
		{
			name:  "Recovery image that cannot be inspected",
			disks: rootDisk(internalUtil.LSBLKFields{Name: "sda1", PartTypeName: gptData}, internalUtil.LSBLKFields{Name: "sda2", PartTypeName: gptWinRE}, internalUtil.LSBLKFields{Name: "sda3", PartTypeName: gptWinRE}),
			parts: map[string]*fakePartition{
				"/dev/sda1": {oemID: oemIDNTFS, listings: windowsRootListing()},
				"/dev/sda2": {oemID: oemIDNTFS, listings: winREListing("Winre.wim"), listErrs: map[string]int{"/Recovery": 2}},
				"/dev/sda3": {oemID: oemIDNTFS, listings: winREListing("Winre.wim")},
			},
			wantMain: "sda1", wantNote: "uncertain",
		},
		{
			name:  "Encrypted recovery partition",
			disks: rootDisk(internalUtil.LSBLKFields{Name: "sda1", PartTypeName: gptData}, internalUtil.LSBLKFields{Name: "sda2", PartTypeName: gptWinRE}, internalUtil.LSBLKFields{Name: "sda3", PartTypeName: gptWinRE}),
			parts: map[string]*fakePartition{
				"/dev/sda1": {oemID: oemIDNTFS, listings: windowsRootListing()},
				"/dev/sda2": {oemID: oemIDBitLocker, state: BITLOCKERSTATE_ENCRYPTED},
				"/dev/sda3": {oemID: oemIDNTFS, listings: winREListing("Winre.wim")},
			},
			wantMain: "sda1", wantNote: "uncertain", wantLock: []string{"/dev/sda2"},
		},
		{
			name: "Partitions of other disks are ignored",
			disks: internalUtil.LSBLKOutput{BlockDevices: []internalUtil.LSBLKFields{
				{Name: "sdb", Serial: "incus_disk1", Children: []internalUtil.LSBLKFields{{Name: "sdb1", PKName: "sdb", PartTypeName: gptData}}},
				{Name: "sda", Serial: "incus_root", Children: []internalUtil.LSBLKFields{{Name: "sda1", PKName: "sda", PartTypeName: gptData}}},
			}},
			parts: map[string]*fakePartition{
				"/dev/sda1": {oemID: oemIDNTFS, listings: windowsRootListing()},
				"/dev/sdb1": {oemID: oemIDNTFS, listings: windowsRootListing()},
			},
			wantMain: "sda1", wantNote: "none",
		},
		{
			name:    "No root disk",
			disks:   internalUtil.LSBLKOutput{BlockDevices: []internalUtil.LSBLKFields{{Name: "sdb", Serial: "incus_disk1"}}},
			wantErr: "No disk with serial incus_root found",
		},
		{
			name:    "Partition without a parent",
			disks:   internalUtil.LSBLKOutput{BlockDevices: []internalUtil.LSBLKFields{{Name: "sda", Serial: "incus_root", Children: []internalUtil.LSBLKFields{{Name: "sda1"}}}}},
			wantErr: `Invalid Windows partition identity (name="sda1", parent="")`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ops, views := fakeWindowsOps(t, tc.parts)
			code := tc.code
			if code == "" {
				code = "2k22"
			}

			selection, err := selectWindowsPartitions(t.Context(), code, tc.disks, ops)
			require.Equal(t, tc.wantViews, *views)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				if strings.Contains(tc.wantErr, "remove a read-only") {
					require.ErrorIs(t, err, errClearKeyTeardown)
				}

				return
			}

			require.NoError(t, err)
			require.Equal(t, tc.wantMain, selection.main)
			require.Equal(t, "sda", selection.mainParent)
			require.Equal(t, tc.wantRec, selection.recovery)
			if tc.wantRec != "" {
				require.Equal(t, "sda", selection.recoveryParent)
			}

			require.Equal(t, tc.wantNote, selection.recoveryNote)
			require.Equal(t, tc.wantLock, selection.locked)
		})
	}
}

func TestClearKeyView(t *testing.T) {
	tests := []struct {
		name        string
		launchErr   error
		readyAfter  int
		inspectErr  error
		mounted     bool
		mountedErr  error
		unmountErrs int
		wantErr     string
		wantTeardwn bool
		wantSleeps  int
		wantUmounts int
	}{
		{name: "View opens, is read and is removed", readyAfter: 2, mounted: true, wantSleeps: 2, wantUmounts: 1},
		{name: "Launch fails without a mount", launchErr: errors.New("fuse"), wantErr: `Failed to open a read-only BitLocker view of "/dev/sda2"`},
		{name: "Launch fails after a mount", launchErr: errors.New("fuse"), mounted: true, wantErr: `Failed to open a read-only BitLocker view of "/dev/sda2"`, wantUmounts: 1},
		{name: "View never becomes ready", readyAfter: -1, mounted: true, wantErr: "did not become ready", wantSleeps: 100, wantUmounts: 1},
		{name: "Inspection fails", inspectErr: errors.New("list"), mounted: true, wantErr: "list", wantUmounts: 1},
		{name: "Unmount fails", mounted: true, unmountErrs: 10, wantErr: "Failed to remove a read-only BitLocker view", wantTeardwn: true, wantSleeps: 10, wantUmounts: 10},
		{name: "Unmount succeeds on retry", mounted: true, unmountErrs: 3, wantSleeps: 3, wantUmounts: 4},
		{name: "Mount state unknown", mountedErr: errors.New("stat"), wantErr: "Failed to remove a read-only BitLocker view", wantTeardwn: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			base := t.TempDir()
			write := useWindowsTable(t)
			protected := false
			var launches [][]string
			sleeps, umounts, checks := 0, 0, 0
			unmountErrs := tc.unmountErrs
			view := clearKeyView{
				base: base,
				run: func(ctx context.Context, name string, args ...string) error {
					_, ok := ctx.Deadline()
					require.True(t, ok)
					if name == "umount" {
						umounts++
						if unmountErrs > 0 {
							unmountErrs--
							return errors.New("busy")
						}

						write()
						return nil
					}

					dir := args[len(args)-1]
					if name == "mount" {
						require.Equal(t, []string{"-o", "remount,bind,ro,nosymfollow,nodev,nosuid", dir}, args)
						protected = true
						write(winRecord("3", dir, "ro,nodev,nosuid,nosymfollow"))
						return nil
					}

					if tc.mountedErr != nil {
						write("bad")
					} else if tc.mounted {
						write(winRecord("3", dir, "ro,nodev,nosuid"))
					}

					launches = append(launches, append([]string{name}, args...))
					return tc.launchErr
				},
				exists: func(ctx context.Context, path string) (bool, error) {
					require.True(t, protected)
					_, ok := ctx.Deadline()
					require.True(t, ok)
					if filepath.Base(path) != "dislocker-file" {
						t.Errorf("Unexpected readiness path %q", path)
					}

					checks++
					return tc.readyAfter >= 0 && checks > tc.readyAfter, nil
				},
				sleep: func(_ context.Context, d time.Duration) error {
					require.Equal(t, 100*time.Millisecond, d)
					sleeps++
					return nil
				},
			}

			var inspected string
			err := view.inspect(t.Context(), "/dev/sda2", func(file string) error {
				require.True(t, protected)
				inspected = file
				return tc.inspectErr
			})

			if tc.wantErr == "" {
				require.NoError(t, err)
				require.Equal(t, "dislocker-file", filepath.Base(inspected))
			} else {
				require.ErrorContains(t, err, tc.wantErr)
			}

			require.Equal(t, tc.wantTeardwn, errors.Is(err, errClearKeyTeardown))
			require.Len(t, launches, 1)
			require.Equal(t, []string{"dislocker-fuse", "-r", "-V", "/dev/sda2", "--clearkey", "--", "-o", "ro,nodev,nosuid"}, launches[0][:8])
			require.Equal(t, base, filepath.Dir(launches[0][8]))
			require.Equal(t, tc.wantSleeps, sleeps)
			require.Equal(t, tc.wantUmounts, umounts)

			entries, err := os.ReadDir(base)
			require.NoError(t, err)
			if tc.wantTeardwn {
				require.Len(t, entries, 1)
			} else {
				require.Empty(t, entries)
			}
		})
	}
}

func TestWindowsRootRequiresDistinctDirectories(t *testing.T) {
	require.False(t, isWindowsRoot([]string{"Windows/", "Windows/"}, "2k22"))
	require.False(t, isWindowsRoot([]string{"Program Files/", "Program Files/"}, "2k22"))
}

func TestClearKeyProbeRetries(t *testing.T) {
	states, views, lists := 0, 0, 0
	ops := windowsPartitionOps{
		oemID: func(string) (string, error) { return oemIDBitLocker, nil },
		bitLocker: func(context.Context, string) (BitLockerState, error) {
			states++
			if states == 1 {
				return BITLOCKERSTATE_UNENCRYPTED, nil
			}

			return stateClear, nil
		},
		clearKey: func(_ context.Context, _ string, inspect func(string) error) error {
			views++
			if views == 1 {
				return errors.New("open")
			}

			return inspect("/view/dislocker-file")
		},
		list: func(_ context.Context, device string, dir string) ([]string, error) {
			require.Equal(t, "/view/dislocker-file", device)
			require.Equal(t, "/", dir)
			lists++
			if lists == 1 {
				return nil, errors.New("list")
			}

			return windowsRootListing()["/"], nil
		},
	}

	result, err := examineWindowsPartition(t.Context(), "2k22", internalUtil.LSBLKFields{Name: "sda1"}, ops)
	require.NoError(t, err)
	require.True(t, result.main)
	require.Equal(t, []int{2, 2, 2}, []int{states, views, lists})
}

func TestClearKeyViewNotReopenedAfterInspection(t *testing.T) {
	views, lists := 0, 0
	ops := windowsPartitionOps{
		oemID:     func(string) (string, error) { return oemIDBitLocker, nil },
		bitLocker: func(context.Context, string) (BitLockerState, error) { return stateClear, nil },
		clearKey: func(_ context.Context, _ string, inspect func(string) error) error {
			views++
			return inspect("/view/dislocker-file")
		},
		list: func(context.Context, string, string) ([]string, error) {
			lists++
			return nil, errors.New("list")
		},
	}

	// The listing failed inside an opened view, after its own retry: the view is not opened again.
	result, err := examineWindowsPartition(t.Context(), "2k22", internalUtil.LSBLKFields{Name: "sda1"}, ops)
	require.NoError(t, err)
	require.True(t, result.failed)
	require.Equal(t, []int{1, 2}, []int{views, lists})
}

func TestLiveClearKeyCommands(t *testing.T) {
	bin := t.TempDir()
	trace := filepath.Join(bin, "trace")
	t.Setenv("PATH", bin)
	t.Setenv("TRACE", trace)
	useWindowsTable(t)
	t.Setenv("TABLE", mountInfoPath)
	t.Setenv("BASE", strings.TrimSpace(testMountRoot))
	const launch = `#!/bin/bash
printf '%s\n' "$@" > "$TRACE"
: > "$8/dislocker-file"
printf '3 1 8:2 / %s ro,nodev,nosuid - fuse view ro\n' "${8// /\\040}" >> "$TABLE"
`
	const remount = `#!/bin/bash
printf '%s\n' "$@" >> "$TRACE"
printf '%s\n3 1 8:2 / %s ro,nodev,nosuid,nosymfollow - fuse view ro\n' "$BASE" "${3// /\\040}" > "$TABLE"
`
	const unmount = `#!/bin/sh
printf '%s\n' "$@" >> "$TRACE"
printf '%s\n' "$BASE" > "$TABLE"
`
	require.NoError(t, os.WriteFile(filepath.Join(bin, "dislocker-fuse"), []byte(launch), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(bin, "mount"), []byte(remount), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(bin, "umount"), []byte(unmount), 0o700))

	view := liveClearKeyView()
	// A mount point with a space is written to mountinfo as \040.
	view.base = filepath.Join(t.TempDir(), "a b")
	require.NoError(t, os.Mkdir(view.base, 0o700))
	view.exists = func(context.Context, string) (bool, error) { return true, nil }
	inspection := errors.New("inspection")
	var file string
	err := view.inspect(t.Context(), "/dev/sda2", func(path string) error {
		file = path
		return inspection
	})
	require.ErrorIs(t, err, inspection)
	require.ErrorIs(t, err, errClearKeyTeardown)
	require.FileExists(t, file)

	dir := filepath.Dir(file)
	got, err := os.ReadFile(trace)
	require.NoError(t, err)
	want := []string{"-r", "-V", "/dev/sda2", "--clearkey", "--", "-o", "ro,nodev,nosuid", dir, "-o", "remount,bind,ro,nosymfollow,nodev,nosuid", dir, dir, ""}
	require.Equal(t, want, strings.Split(string(got), "\n"))
}

func TestWindowsOEMID(t *testing.T) {
	dir := t.TempDir()
	ntfs := filepath.Join(dir, "ntfs")
	require.NoError(t, os.WriteFile(ntfs, []byte("\xebR\x90NTFS    \x00\x02"), 0o600))
	bitLocker := filepath.Join(dir, "bitlocker")
	require.NoError(t, os.WriteFile(bitLocker, []byte("\xebX\x90-FVE-FS-\x00\x02"), 0o600))
	short := filepath.Join(dir, "short")
	require.NoError(t, os.WriteFile(short, []byte("\xebR\x90NTFS"), 0o600))

	got, err := windowsOEMID(ntfs)
	require.NoError(t, err)
	require.Equal(t, oemIDNTFS, got)

	got, err = windowsOEMID(bitLocker)
	require.NoError(t, err)
	require.Equal(t, oemIDBitLocker, got)

	_, err = windowsOEMID(short)
	require.Error(t, err)

	_, err = windowsOEMID(filepath.Join(dir, "missing"))
	require.Error(t, err)
}

func TestListNTFSDirectory(t *testing.T) {
	dir := t.TempDir()
	args := filepath.Join(dir, "args")
	t.Setenv("NTFSLS_ARGS", args)
	stub := "#!/bin/sh\nprintf '%s\\n' \"$@\" > \"$NTFSLS_ARGS\"\nprintf './\\r\\n../\\nProgram Files/\\nWindows/\\npagefile.sys\\n'\n"
	require.NoError(t, os.WriteFile(filepath.Join(dir, "ntfsls"), []byte(stub), 0o700))
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))

	entries, err := listNTFSDirectory(t.Context(), "/dev/sda3", "/Recovery")
	require.NoError(t, err)
	require.Equal(t, []string{"Program Files/", "Windows/", "pagefile.sys"}, entries)

	got, err := os.ReadFile(args)
	require.NoError(t, err)
	require.Equal(t, "-a\n-F\n-p\n/Recovery\n/dev/sda3\n", string(got))

	require.NoError(t, os.WriteFile(filepath.Join(dir, "ntfsls"), []byte("#!/bin/sh\necho 'NTFS signature is missing.' >&2\nexit 2\n"), 0o700))
	_, err = listNTFSDirectory(t.Context(), "/dev/sda3", "/")
	require.Error(t, err)
}

func TestIsMountPoint(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "view")
	require.NoError(t, os.Mkdir(dir, 0o700))

	mounted, err := isMountPoint(dir)
	require.NoError(t, err)
	require.False(t, mounted)

	mounted, err = isMountPoint("/proc")
	require.NoError(t, err)
	require.True(t, mounted)

	// Escaped mount points, and a mount table that cannot be read.
	table := filepath.Join(t.TempDir(), "mountinfo")
	require.NoError(t, os.WriteFile(table, []byte("36 35 98:0 / /run/a\\040b rw - fuse.dislocker dislocker rw\n"), 0o600))
	mounted, err = mountTableHas(table, "/run/a b")
	require.NoError(t, err)
	require.True(t, mounted)

	mounted, err = mountTableHas(table, "/run/a")
	require.NoError(t, err)
	require.False(t, mounted)

	_, err = mountTableHas(filepath.Join(t.TempDir(), "missing"), "/run/a")
	require.Error(t, err)
}

func TestWindowsDiscoveryCancellation(t *testing.T) {
	for _, stage := range []string{"OEM", "/", "/Recovery", "/Recovery/WindowsRE", "metadata", "open", "retry", "decrypted"} {
		t.Run(stage, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			probeErr := errors.New("probe failed")
			cause := context.DeadlineExceeded
			if stage == "open" || stage == "/" {
				cause = context.Canceled
			}

			stop := errors.Join(probeErr, cause)
			calls, opens := 0, 0
			failure := func(name string) error {
				require.Zero(t, calls, "probe after interruption: %s", name)
				if name != stage {
					return nil
				}

				calls++
				return stop
			}

			ops := windowsPartitionOps{
				oemID: func(device string) (string, error) {
					require.Equal(t, "/dev/sda1", device)
					if stage == "metadata" || stage == "open" || stage == "retry" || stage == "decrypted" {
						return oemIDBitLocker, nil
					}

					return oemIDNTFS, failure("OEM")
				},
				list: func(got context.Context, device string, dir string) ([]string, error) {
					require.Equal(t, ctx, got)
					if device == "view" {
						return nil, failure("decrypted")
					}

					return winREListing("winre.wim")[dir], failure(dir)
				},
				bitLocker: func(got context.Context, _ string) (BitLockerState, error) {
					require.Equal(t, ctx, got)
					return stateClear, failure("metadata")
				},
				clearKey: func(got context.Context, _ string, inspect func(string) error) error {
					require.Equal(t, ctx, got)
					opens++
					if stage == "retry" {
						if opens == 1 {
							return errors.New("transient")
						}

						return failure("retry")
					}

					if stage == "open" {
						return failure("open")
					}

					return errors.Join(inspect("view"), errClearKeyTeardown)
				},
			}

			disk := rootDisk(internalUtil.LSBLKFields{Name: "sda1", PartTypeName: gptWinRE}, internalUtil.LSBLKFields{Name: "sda2"})
			_, err := selectWindowsPartitions(ctx, "2k22", disk, ops)
			require.ErrorIs(t, err, cause)
			require.ErrorIs(t, err, probeErr)
			require.Equal(t, 1, calls)
			require.Equal(t, stage == "decrypted", errors.Is(err, errClearKeyTeardown))
		})
	}

	t.Run("teardown is terminal", func(t *testing.T) {
		calls := 0
		err := retryOnce(t.Context(), func() error {
			calls++
			return errors.Join(errors.New("view failed"), errClearKeyTeardown)
		})
		require.ErrorIs(t, err, errClearKeyTeardown)
		require.Equal(t, 1, calls)
	})

	t.Run("cancelled metadata cannot classify a locked partition", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		ops := windowsPartitionOps{
			oemID: func(string) (string, error) { return oemIDBitLocker, nil },
			bitLocker: func(context.Context, string) (BitLockerState, error) {
				cancel()
				return BITLOCKERSTATE_ENCRYPTED, nil
			},
		}

		result, err := examineWindowsPartition(ctx, "2k22", internalUtil.LSBLKFields{Name: "sda1", PartTypeName: gptWinRE}, ops)
		require.ErrorIs(t, err, context.Canceled)
		require.False(t, result.locked || result.failed || result.reFailed)
		_, err = selectWindowsPartitions(ctx, "2k22", rootDisk(), ops)
		require.ErrorIs(t, err, context.Canceled)
	})

	t.Run("readiness and teardown", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		busy := errors.New("busy")
		attempts := 0
		write := useWindowsTable(t)
		view := clearKeyView{
			base: t.TempDir(),
			run: func(op context.Context, name string, args ...string) error {
				require.NoError(t, op.Err())
				_, ok := op.Deadline()
				require.True(t, ok)
				if name == "umount" {
					attempts++
					return busy
				}

				fakeViewCommand(write, name, args)
				return nil
			},
			exists: func(ready context.Context, _ string) (bool, error) {
				cancel()
				require.ErrorIs(t, ready.Err(), context.Canceled)
				return true, context.DeadlineExceeded
			},
			sleep: func(op context.Context, _ time.Duration) error { return op.Err() },
		}

		err := view.inspect(ctx, "/dev/sda1", func(string) error {
			t.Fatal("Inspected a stopped view")
			return nil
		})
		require.Equal(t, 10, attempts)
		for _, cause := range []error{context.Canceled, context.DeadlineExceeded, busy, errClearKeyTeardown} {
			require.ErrorIs(t, err, cause)
		}
	})
}

func TestWindowsReleaseOrder(t *testing.T) {
	drivers := driversMountPath
	backing := bitLockerMountPath
	main := windowsMainMountPath
	recovery := windowsRecoveryMountPath
	for _, tc := range []struct {
		name  string
		state BitLockerState
		stop  string
		want  []string
	}{
		{"drivers", stateClear, drivers, []string{drivers}},
		{"plain", BITLOCKERSTATE_UNENCRYPTED, main, []string{main, drivers}},
		{"backing", stateClear, backing, []string{backing, drivers}},
		{"decrypted", stateClear, main, []string{main, backing, drivers}},
		{"recovery", stateClear, recovery, []string{recovery, main, backing, drivers}},
		{"owned", stateClear, "", []string{drivers}},
		{"release errors", stateClear, "", nil},
		{"success", stateClear, "", []string{recovery, main, backing, drivers}},
	} {
		for _, failure := range []string{"cancel", "policy"} {
			if tc.stop == "" && failure == "policy" {
				continue
			}

			t.Run(tc.name+"/"+failure, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()

				write := useWindowsTable(t)
				active := map[string]string{}
				ids := map[string]string{drivers: "2", backing: "3", main: "4", recovery: "5"}
				update := func() { write(active[drivers], active[backing], active[main], active[recovery]) }
				if tc.name == "owned" {
					active[backing] = winRecord("9", backing, "rw")
					update()
				}

				acquire := func(path string) {
					require.NoError(t, ctx.Err())
					flags := "rw,nodev,nosuid"
					if path == drivers {
						flags = "ro,nodev,nosuid"
					}

					if path == tc.stop {
						if failure == "cancel" {
							cancel()
						} else {
							flags = "rw"
						}
					}

					active[path] = winRecord(ids[path], path, flags)
					update()
				}

				var released []string
				ops := windowsMountOps{
					mkdir:  func(string, os.FileMode) error { return nil },
					status: func(context.Context, string) (BitLockerState, error) { return tc.state, nil },
					open: func(_ context.Context, device, key string) error {
						require.Equal(t, "main", device)
						require.Empty(t, key)
						acquire(backing)
						return nil
					},
				}

				ops.run = func(op context.Context, name string, args ...string) (string, error) {
					path := args[len(args)-1]
					require.NoError(t, op.Err())
					switch {
					case name == "umount":
						_, bounded := op.Deadline()
						require.True(t, bounded)
						released = append(released, path)
						delete(active, path)
						update()
					case args[1] == "remount,bind,nosymfollow,nodev,nosuid":
						require.NotEqual(t, drivers, path)
						active[path] = winRecord(ids[path], path, "rw,nodev,nosuid,nosymfollow")
						update()
					default:
						require.Equal(t, "mount", name)
						if path == drivers {
							require.Equal(t, []string{"-o", "loop,ro,nodev,nosuid", "iso", drivers}, args)
						}

						if path == main && tc.state == stateClear {
							require.Contains(t, active[backing], "nosymfollow")
							source := filepath.Join(backing, "dislocker-file")
							require.Equal(t, []string{"-t", "ntfs-3g", "-o", "loop,nodev,nosuid", source, main}, args)
						}

						acquire(path)
					}

					return "", nil
				}

				primary := errors.New("injection failed")
				called := false
				err := ops.withMounts(ctx, "iso", "main", "recovery", func() error {
					called = true
					for _, path := range []string{main, backing, recovery} {
						require.Contains(t, active[path], "nosymfollow")
					}

					if tc.name == "success" {
						return nil
					}

					require.NoError(t, os.Remove(mountInfoPath))
					return primary
				})
				require.Equal(t, tc.name == "success" || tc.name == "release errors", called)
				switch tc.name {
				case "success":
					require.NoError(t, err)
				case "owned":
					require.ErrorContains(t, err, backing)
					require.ErrorContains(t, err, "attempt 1")
				case "release errors":
					require.ErrorIs(t, err, primary)
					require.ErrorIs(t, err, os.ErrNotExist)
					for path := range ids {
						require.ErrorContains(t, err, path)
					}

				default:
					if failure == "cancel" {
						require.ErrorIs(t, err, context.Canceled)
					} else {
						require.ErrorIs(t, err, errWindowsMountPolicy)
					}
				}

				require.Equal(t, tc.want, released)
			})
		}
	}
}

func TestClearKeyViewReadinessLimit(t *testing.T) {
	for _, tc := range []struct {
		name   string
		exists error
		sleep  error
		sleeps int
	}{
		// A timed-out check says "ready" here: it must still count as not ready.
		{"checks time out", errors.Join(errors.New("probe"), context.DeadlineExceeded), nil, 100},
		{"readiness limit ends", nil, context.DeadlineExceeded, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sleeps, umounts := 0, 0
			write := useWindowsTable(t)
			view := clearKeyView{
				base: t.TempDir(),
				run: func(_ context.Context, name string, args ...string) error {
					if name == "umount" {
						umounts++
					}

					fakeViewCommand(write, name, args)
					return nil
				},
				exists: func(context.Context, string) (bool, error) {
					return tc.exists != nil, tc.exists
				},
				sleep: func(context.Context, time.Duration) error {
					sleeps++
					return tc.sleep
				},
			}

			opens := 0
			ops := windowsPartitionOps{
				oemID:     func(string) (string, error) { return oemIDBitLocker, nil },
				bitLocker: func(context.Context, string) (BitLockerState, error) { return stateClear, nil },
				clearKey: func(ctx context.Context, device string, inspect func(string) error) error {
					opens++
					return view.inspect(ctx, device, inspect)
				},
				list: func(context.Context, string, string) ([]string, error) {
					t.Fatal("Inspected a view that never became ready")
					return nil, nil
				},
			}

			// The readiness limit is an ordinary failure: one more open, then the partition is unreadable.
			result, err := examineWindowsPartition(t.Context(), "2k22", internalUtil.LSBLKFields{Name: "sda1"}, ops)
			require.NoError(t, err)
			require.True(t, result.failed)
			require.Equal(t, "clear-key BitLocker view unreadable", result.outcome)
			require.Equal(t, []int{2, 2 * tc.sleeps, 2}, []int{opens, sleeps, umounts})
		})
	}
}

func TestWindowsPathExists(t *testing.T) {
	dir := t.TempDir()
	ready, err := windowsPathExists(t.Context(), dir)
	require.NoError(t, err)
	require.True(t, ready)

	// A path that does not exist yet is "not ready", not an error.
	ready, err = windowsPathExists(t.Context(), filepath.Join(dir, "missing"))
	require.NoError(t, err)
	require.False(t, ready)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	ready, err = windowsPathExists(ctx, dir)
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, ready)
}

func TestClearKeyTeardownRechecksMount(t *testing.T) {
	for name, gone := range map[string]bool{"unmounted": true, "still mounted": false} {
		t.Run(name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "view")
			require.NoError(t, os.Mkdir(dir, 0o700))
			write := useWindowsTable(t)
			write(winRecord("2", dir, "ro"))
			umounts := 0
			view := clearKeyView{
				// The unmount takes effect (or not), but its limit ends before it reports.
				run: func(context.Context, string, ...string) error {
					umounts++
					if gone {
						write()
					}

					return context.DeadlineExceeded
				},
				sleep: func(context.Context, time.Duration) error { return context.DeadlineExceeded },
			}

			m := &windowsMount{target: dir, id: "2", armed: true}
			err := view.teardown(t.Context(), m)
			require.Equal(t, 1, umounts)
			if gone {
				require.NoError(t, err)
				require.NoDirExists(t, dir)
			} else {
				require.ErrorIs(t, err, context.DeadlineExceeded)
				require.DirExists(t, dir)
			}
		})
	}
}
