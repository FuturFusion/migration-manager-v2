package worker

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestReadOnlyOptions(t *testing.T) {
	require.Equal(t, []string{"-o", "ro,nodev,nosuid"}, readOnlyOptions(nil))
	require.Equal(t, []string{"-o", "ro,nodev,nosuid"}, readOnlyOptions([]string{}))
	require.Equal(t, []string{"-o", "ro,subvol=@,nodev,nosuid"}, readOnlyOptions([]string{"-o", "subvol=@"}))
	require.Equal(t, []string{"-o", "ro,subvolid=5,nodev,nosuid"}, readOnlyOptions([]string{"-o", "subvolid=5"}))
}

func TestCheckCloneAncestry(t *testing.T) {
	clones := map[string]bool{"/dev/loop2": true, "/dev/loop5": true}
	cloneLoop := func(loop string) (bool, error) {
		if loop == "/dev/loop9" {
			return false, errors.New("Unreadable backing file")
		}

		return clones[loop], nil
	}

	tests := []struct {
		name    string
		output  string
		wantErr string
	}{
		{
			// Measured: util-linux 2.41.5 for an LV of a VG activated from the clone (flat list).
			name:   "LV on a clone loop partition",
			output: `{"blockdevices":[{"path":"/dev/loop2","type":"loop"},{"path":"/dev/mapper/gvg-root","type":"lvm"},{"path":"/dev/loop2p2","type":"part"}]}`,
		},
		{
			name:   "plain clone loop partition",
			output: `{"blockdevices":[{"path":"/dev/loop2","type":"loop"},{"path":"/dev/loop2p1","type":"part"}]}`,
		},
		{
			name:   "clone loop itself",
			output: `{"blockdevices":[{"path":"/dev/loop5","type":"loop"}]}`,
		},
		{
			name:   "LV on two clone loops",
			output: `{"blockdevices":[{"path":"/dev/loop2","type":"loop"},{"path":"/dev/loop5","type":"loop"},{"path":"/dev/mapper/gvg-var","type":"lvm"},{"path":"/dev/loop2p2","type":"part"},{"path":"/dev/loop5p1","type":"part"}]}`,
		},
		{
			name:   "nested stack (other lsblk versions)",
			output: `{"blockdevices":[{"path":"/dev/mapper/gvg-root","type":"lvm","children":[{"path":"/dev/loop2p2","type":"part","children":[{"path":"/dev/loop2","type":"loop"}]}]}]}`,
		},
		{
			// Measured: util-linux 2.41.5 for a partition of the imported disk.
			name:    "partition of the imported disk",
			output:  `{"blockdevices":[{"path":"/dev/sdb","type":"disk"},{"path":"/dev/sdb1","type":"part"}]}`,
			wantErr: `Device "/dev/sdb" (disk) is not a dry-run clone`,
		},
		{
			name:    "LV with one PV on the imported disk",
			output:  `{"blockdevices":[{"path":"/dev/loop2","type":"loop"},{"path":"/dev/sdc","type":"disk"},{"path":"/dev/mapper/gvg-var","type":"lvm"},{"path":"/dev/loop2p2","type":"part"},{"path":"/dev/sdc1","type":"part"}]}`,
			wantErr: `Device "/dev/sdc" (disk) is not a dry-run clone`,
		},
		{
			name:    "imported disk nested",
			output:  `{"blockdevices":[{"path":"/dev/mapper/gvg-var","type":"lvm","children":[{"path":"/dev/sdc1","type":"part","children":[{"path":"/dev/sdc","type":"disk"}]}]}]}`,
			wantErr: `Device "/dev/sdc" (disk) is not a dry-run clone`,
		},
		{
			name:    "nested stack with a branch that ends in a partition",
			output:  `{"blockdevices":[{"path":"/dev/mapper/gvg-var","type":"lvm","children":[{"path":"/dev/loop2p2","type":"part","children":[{"path":"/dev/loop2","type":"loop"}]},{"path":"/dev/sdc1","type":"part"}]}]}`,
			wantErr: `Missing dependencies for "/dev/sdc1"`,
		},
		{
			name:    "loop with dependencies",
			output:  `{"blockdevices":[{"path":"/dev/loop2","type":"loop","children":[{"path":"/dev/sdb","type":"disk"}]}]}`,
			wantErr: `Unexpected dependencies of loop device "/dev/loop2"`,
		},
		{
			name:    "empty device path",
			output:  `{"blockdevices":[{"path":"","type":"loop"}]}`,
			wantErr: "Missing device path in the device stack",
		},
		{
			name:    "loop that is not a clone",
			output:  `{"blockdevices":[{"path":"/dev/loop7","type":"loop"},{"path":"/dev/loop7p1","type":"part"}]}`,
			wantErr: `Loop device "/dev/loop7" is not backed by a dry-run clone`,
		},
		{
			name:    "loop whose backing cannot be read",
			output:  `{"blockdevices":[{"path":"/dev/loop9","type":"loop"}]}`,
			wantErr: "Unreadable backing file",
		},
		{
			name:    "other device type",
			output:  `{"blockdevices":[{"path":"/dev/sr0","type":"rom"}]}`,
			wantErr: `Device "/dev/sr0" (rom) is not a dry-run clone`,
		},
		{
			name:    "partition only",
			output:  `{"blockdevices":[{"path":"/dev/loop2p1","type":"part"}]}`,
			wantErr: "No dry-run clone found under the device",
		},
		{
			name:    "no devices",
			output:  `{"blockdevices":[]}`,
			wantErr: "No dry-run clone found under the device",
		},
		{
			name:    "not JSON",
			output:  `lsblk: /dev/x: not a block device`,
			wantErr: "Failed to parse the device stack",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := checkCloneAncestry([]byte(tc.output), cloneLoop)
			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}

			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}
