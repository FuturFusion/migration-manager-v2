package worker

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestFstabMountOptions(t *testing.T) {
	tests := []struct {
		name    string
		fsType  string
		options string
		want    []string
		wantErr string
	}{
		{name: "empty", fsType: "ext4"},
		{name: "debian ext4", fsType: "ext4", options: "errors=remount-ro"},
		{name: "ext4 runtime options dropped", fsType: "ext4", options: "defaults,noatime,data=ordered,commit=60,barrier=0,usrquota,discard,nofail,x-systemd.requires=a.mount,x-gvfs-show,x-initrd.mount,comment=x,_netdev"},
		{name: "ext4 bare and value forms dropped", fsType: "ext4", options: "barrier,auto_da_alloc=0,usrjquota=aquota.user,jqfmt=vfsv1,errors=continue"},
		{name: "btrfs bare and value forms dropped", fsType: "btrfs", options: "compress,compress=zstd,compress-force=lzo,space_cache,space_cache=v2,discard=async,commit=120,thread_pool=4"},
		{name: "value of a bare option refused", fsType: "ext4", options: "defaults=bad", wantErr: `Unsupported fstab option "defaults=..."`},
		{name: "value of ro refused", fsType: "ext4", options: "ro=bad", wantErr: `Unsupported fstab option "ro=..."`},
		{name: "empty value refused", fsType: "ext4", options: "data=", wantErr: `Unsupported fstab option "data=..."`},
		{name: "bare data refused", fsType: "ext4", options: "data", wantErr: `Unsupported fstab option "data"`},
		{name: "bare commit refused", fsType: "ext4", options: "commit", wantErr: `Unsupported fstab option "commit"`},
		{name: "unknown quota option refused", fsType: "ext4", options: "prjjquota=aquota.project", wantErr: `Unsupported fstab option "prjjquota=..."`},
		{name: "rhel esp", fsType: "vfat", options: "umask=0077,shortname=winnt", want: []string{"umask=0077", "shortname=winnt"}},
		{name: "ubuntu esp", fsType: "vfat", options: "umask=0077", want: []string{"umask=0077"}},
		{name: "full esp", fsType: "vfat", options: "uid=0,gid=0,fmask=0077,dmask=0077,codepage=437,iocharset=iso8859-1,utf8,flush,errors=remount-ro", want: []string{"uid=0", "gid=0", "fmask=0077", "dmask=0077", "codepage=437", "iocharset=iso8859-1", "utf8"}},
		{name: "btrfs subvol kept", fsType: "btrfs", options: "subvol=@var,compress=zstd:1,space_cache=v2,ssd,noatime", want: []string{"subvol=@var"}},
		{name: "btrfs subvolid kept", fsType: "btrfs", options: "subvolid=256", want: []string{"subvolid=256"}},
		{name: "xfs nouuid kept", fsType: "xfs", options: "defaults,nouuid,inode64", want: []string{"nouuid"}},
		{name: "suid refused", fsType: "ext4", options: "defaults,suid", wantErr: `Refusing fstab option "suid"`},
		{name: "dev refused", fsType: "ext4", options: "dev", wantErr: `Refusing fstab option "dev"`},
		{name: "loop refused", fsType: "ext4", options: "loop=/dev/loop7", wantErr: `Refusing fstab option "loop=..."`},
		{name: "offset refused", fsType: "ext4", options: "offset=4096", wantErr: `Refusing fstab option "offset=..."`},
		{name: "helper refused", fsType: "ext4", options: "helper=udisks2", wantErr: `Refusing fstab option "helper=..."`},
		{name: "mkdir refused", fsType: "ext4", options: "X-mount.mkdir=0755", wantErr: `Refusing fstab option "X-mount.mkdir=..."`},
		{name: "lower mkdir refused", fsType: "ext4", options: "x-mount.mkdir", wantErr: `Refusing fstab option "x-mount.mkdir"`},
		{name: "bind refused", fsType: "ext4", options: "bind", wantErr: `Refusing fstab option "bind"`},
		{name: "propagation refused", fsType: "ext4", options: "make-shared", wantErr: `Refusing fstab option "make-shared"`},
		{name: "selinux refused", fsType: "ext4", options: "context=system_u:object_r:a_t:s0", wantErr: `Refusing fstab option "context=..."`},
		{name: "journal device refused", fsType: "ext4", options: "journal_path=/dev/sdz", wantErr: `Refusing fstab option "journal_path=..."`},
		{name: "xfs log device refused", fsType: "xfs", options: "logdev=/dev/sdz", wantErr: `Refusing fstab option "logdev=..."`},
		{name: "norecovery refused", fsType: "xfs", options: "norecovery", wantErr: `Refusing fstab option "norecovery"`},
		{name: "unknown refused", fsType: "ext4", options: "frobnicate", wantErr: `Unsupported fstab option "frobnicate"`},
		{name: "empty item", fsType: "ext4", options: "defaults,,noatime", wantErr: `Unsupported fstab option ""`},
		{name: "quote", fsType: "ext4", options: `defaults,comment="x"`, wantErr: `Unsupported fstab option "comment=..."`},
		{name: "control character", fsType: "ext4", options: "defaults,no\natime", wantErr: "Unsupported fstab option"},
		{name: "selector on ext4", fsType: "ext4", options: "subvol=@", wantErr: `Unsupported fstab option "subvol=..."`},
		{name: "fat mask on ext4", fsType: "ext4", options: "umask=0077", wantErr: `Unsupported fstab option "umask=..."`},
		{name: "nouuid on ext4", fsType: "ext4", options: "nouuid", wantErr: `Unsupported fstab option "nouuid"`},
		{name: "bad fat value", fsType: "vfat", options: "uid=root", wantErr: `Unsupported fstab option "uid=..."`},
		{name: "bad fat mask", fsType: "vfat", options: "umask=0x77", wantErr: `Unsupported fstab option "umask=..."`},
		{name: "fat values with leading zeros", fsType: "vfat", options: "dmask=00077,codepage=000437", want: []string{"dmask=00077", "codepage=000437"}},
		{name: "fat mask overflow", fsType: "vfat", options: "umask=77777777777", wantErr: `Unsupported fstab option "umask=..."`},
		{name: "fat codepage overflow", fsType: "vfat", options: "codepage=99999999999", wantErr: `Unsupported fstab option "codepage=..."`},
		{name: "bad fat codepage", fsType: "vfat", options: "codepage=cp437", wantErr: `Unsupported fstab option "codepage=..."`},
		{name: "bad shortname", fsType: "vfat", options: "shortname=long", wantErr: `Unsupported fstab option "shortname=..."`},
		{name: "two selectors", fsType: "btrfs", options: "subvol=@,subvolid=5", wantErr: "More than one btrfs subvolume selector"},
		{name: "bad selector", fsType: "btrfs", options: "subvol=../x", wantErr: `Invalid btrfs subvolume selector "subvol=..."`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := fstabMountOptions(tt.fsType, tt.options)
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

func TestValidateBTRFSSelector(t *testing.T) {
	for _, valid := range []string{"subvol=/", "subvol=@", "subvol=/@", "subvol=@/.snapshots/1/snapshot", "subvol=root", "subvol=Project Data", "subvol=données", "subvolid=5", "subvolid=256"} {
		require.NoError(t, validateBTRFSSelector(valid), valid)
	}

	for _, invalid := range []string{"", "subvol", "subvol=", "subvol=a,b", "subvol=a\"b", "subvol=a'b", "subvol=a\\b", "subvol=../x", "subvol=a/../b", "subvol=./a", "subvol=a//b", "subvol=a/", "subvolid=0", "subvolid=-1", "subvolid=1x", "subvolid=", "subvolid=99999999999999999999", "compress=zstd", "subvol=a\tb"} {
		require.Error(t, validateBTRFSSelector(invalid), invalid)
	}
}

func TestGuestMountOptions(t *testing.T) {
	require.Equal(t, []string{"-o", "nodev,nosuid"}, guestMountOptions(nil))
	require.Equal(t, []string{"-o", "umask=0077,nodev,nosuid"}, guestMountOptions([]string{"umask=0077"}))
	require.Equal(t, []string{"-o", "ro,subvol=@,nodev,nosuid"}, guestMountOptions(nil, "ro", "subvol=@"))
	require.Equal(t, []string{"subvol=@", "subvolid=5"}, optionTokens([]string{"-o", "subvol=@,subvolid=5"}))
	require.Nil(t, optionTokens(nil))
	require.Nil(t, optionTokens([]string{"subvol=@"}))
}

func TestCheckSelectorOptions(t *testing.T) {
	// A C1 control character is a control character too.
	require.Error(t, validateBTRFSSelector("subvol=a"+string(rune(0x80))+"b"))
	require.Error(t, validateBTRFSSelector("subvol=a"+string(rune(0x9f))+"b"))
	require.NoError(t, validateBTRFSSelector("subvol=a"+string(rune(0xa0))+"b"))
	_, err := fstabMountOptions("ext4", "noatime"+string(rune(0x85)))
	require.ErrorContains(t, err, "Unsupported fstab option")

	require.NoError(t, checkSelectorOptions(nil))
	require.NoError(t, checkSelectorOptions([]string{"-o", "subvol=@"}))
	for _, invalid := range [][]string{{"-o"}, {"subvol=@"}, {"-o", "subvol=@,nodev"}, {"-o", "subvol=@", "x"}, {"-x", "subvol=@"}} {
		require.ErrorContains(t, checkSelectorOptions(invalid), "Invalid discovery mount options", invalid)
	}
}
