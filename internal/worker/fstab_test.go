package worker

import (
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/stretchr/testify/require"
)

func TestParseFstab(t *testing.T) {
	tests := []struct {
		name    string
		input   string
		want    []map[string]string
		wantErr string
	}{
		{
			name:  "comments, short lines and optional options",
			input: "\n  # comment\ninvalid\na /home\nb\t/usr\text4\n",
			want: []map[string]string{
				{"device": "b", "path": "/usr", "type": "ext4", "options": "", "line": "5"},
			},
		},
		{
			name:    "missing type for selected target",
			input:   "a /boot ext4\n# comment\nb /var/lib\n",
			wantErr: "line 3",
		},
		{
			name:  "octal escapes",
			input: `LABEL=my\040disk /var/a\011b\012c btrfs subvol=my\040dir\134data 0 0`,
			want: []map[string]string{
				{"device": "LABEL=my disk", "path": "/var/a\tb\nc", "type": "btrfs", "options": "subvol=my dir\\data", "line": "1"},
			},
		},
		{
			name:  "only a space or a tab separates fields",
			input: "LABEL=Data\u00a0Disk /var/my\u00a0dir ext4 defaults\n",
			want: []map[string]string{
				{"device": "LABEL=Data\u00a0Disk", "path": "/var/my\u00a0dir", "type": "ext4", "options": "defaults", "line": "1"},
			},
		},
		{
			name: "file systems without a guest block device",
			input: "tmpfs /var/tmp tmpfs defaults 0 0\nserver:/x /var/nfs nfs4 defaults\nu@h:/ /usr/s fuse.sshfs ro\n" +
				"proc /var/proc proc defaults\noverlay /var/o overlay lowerdir=/a\nUUID=b /boot ext4 defaults\n" +
				"UUID=n /var/ntfs fuseblk defaults\n",
			want: []map[string]string{
				{"device": "UUID=b", "path": "/boot", "type": "ext4", "options": "defaults", "line": "6"},
				{"device": "UUID=n", "path": "/var/ntfs", "type": "fuseblk", "options": "defaults", "line": "7"},
			},
		},
		{
			name:  "component boundaries, relative targets and swap",
			input: "a /bootleg ext4\nb /variable ext4\nc /usr2 ext4\nd var/log ext4\ne none swap sw\nf swap swap sw\n",
		},
		{
			name:  "clean paths, parents first and stable duplicates",
			input: "esp /boot//efi vfat\na /var/log xfs\nb /boot/ ext4\nc /var/. xfs\nd /boot/efi vfat noauto\n",
			want: []map[string]string{
				{"device": "b", "path": "/boot", "type": "ext4", "options": "", "line": "3"},
				{"device": "c", "path": "/var", "type": "xfs", "options": "", "line": "4"},
				{"device": "esp", "path": "/boot/efi", "type": "vfat", "options": "", "line": "1"},
				{"device": "a", "path": "/var/log", "type": "xfs", "options": "", "line": "2"},
				{"device": "d", "path": "/boot/efi", "type": "vfat", "options": "noauto", "line": "5"},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseFstab(strings.NewReader(tt.input))
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				require.Nil(t, got)
				return
			}

			require.NoError(t, err)
			require.Equal(t, tt.want, got)
		})
	}
}

func TestParseFstabReadError(t *testing.T) {
	r := io.MultiReader(strings.NewReader("a /var ext4\n"), iotest.ErrReader(io.ErrUnexpectedEOF))
	mounts, err := parseFstab(r)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.Nil(t, mounts)
}

func TestGetAdditionalMountsAtTheLimit(t *testing.T) {
	// One unterminated line of exactly the size limit passes the reader and the parser together.
	root := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(root, "etc"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(root, "etc", "fstab"), []byte("#"+strings.Repeat("x", maxFstabBytes-1)), 0o600))
	mounts, err := getAdditionalMounts(root)
	require.NoError(t, err)
	require.Empty(t, mounts)
}

func TestGetAdditionalMountsOpen(t *testing.T) {
	root := t.TempDir()
	mounts, err := getAdditionalMounts(root)
	require.NoError(t, err)
	require.Nil(t, mounts)

	// A regular file in place of /etc makes opening /etc/fstab fail even as root.
	require.NoError(t, os.WriteFile(filepath.Join(root, "etc"), nil, 0o600))
	_, err = getAdditionalMounts(root)
	require.Error(t, err)
}

func TestMountPlanVGs(t *testing.T) {
	plan := map[string]mountInfo{
		"/dev/vda1": {Path: "/dev/vda1", Type: PARTITION_TYPE_PLAIN, Root: true},
	}

	names, err := mountPlanVGs(plan)
	require.NoError(t, err)
	require.Empty(t, names)

	plan["UUID=var"] = mountInfo{Path: "/dev/vgdata/var", Type: PARTITION_TYPE_LVM}
	plan["UUID=log"] = mountInfo{Path: "/dev/vgdata/log", Type: PARTITION_TYPE_LVM}
	names, err = mountPlanVGs(plan)
	require.NoError(t, err)
	require.Equal(t, []string{"vgdata"}, names)

	delete(plan, "/dev/vda1")
	plan["/dev/vgroot/root"] = mountInfo{Path: "/dev/vgroot/root", Type: PARTITION_TYPE_LVM, Root: true}
	names, err = mountPlanVGs(plan)
	require.NoError(t, err)
	require.Equal(t, []string{"vgdata", "vgroot"}, names)

	plan["bad"] = mountInfo{Path: "/dev/incomplete", Type: PARTITION_TYPE_LVM}
	_, err = mountPlanVGs(plan)
	require.Error(t, err)
}

func TestParseFstabLongComment(t *testing.T) {
	input := "#" + strings.Repeat("x", 70*1024) + "\nUUID=b /boot ext4 defaults\n"
	got, err := parseFstab(strings.NewReader(input))
	require.NoError(t, err)
	require.Equal(t, []map[string]string{{"device": "UUID=b", "path": "/boot", "type": "ext4", "options": "defaults", "line": "2"}}, got)
}
