package nbdkit

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/shared/api"
)

// setTempDir makes os.MkdirTemp use dir on every system.
func setTempDir(t *testing.T, dir string) {
	t.Helper()
	t.Setenv("TMPDIR", dir)
	t.Setenv("TMP", dir)
	t.Setenv("TEMP", dir)
}

func TestBuilderDiskPolicy(t *testing.T) {
	defaultSessions := fmt.Sprintf("OpenVDDK.nbd.sessions = \"%d\"\n", api.DefaultOpenVDDKNFCSessions)
	tests := []struct {
		name       string
		provider   api.DiskLibrary
		policy     api.VMwareDiskPolicy
		transports string
		config     string
	}{
		{
			// OpenVDDK reads with the MMv2 default sessions per disk (#463), written explicitly.
			name:       "Default",
			transports: "nbdssl",
			config:     defaultSessions,
		},
		{
			name:     "OpenVDDK",
			provider: api.DISKLIBRARY_OPENVDDK,
			policy: api.VMwareDiskPolicy{
				Transports:          []string{"nbdssl", "nbd"},
				NFCSessions:         2,
				NFCRequestsInFlight: 17,
				NFCBufferSizeIn64KB: 4,
				NFCBufferCount:      5,
				NFCReadAheadKB:      -1,
				NFCReadAheadDepth:   16,
			},
			transports: "nbdssl:nbd",
			config: "OpenVDDK.nbd.sessions = \"2\"\n" +
				"OpenVDDK.nbd.inFlight = \"17\"\n" +
				"vixDiskLib.nfcAio.Session.BufSizeIn64KB = \"4\"\n" +
				"vixDiskLib.nfcAio.Session.BufCount = \"5\"\n" +
				"OpenVDDK.nbd.readAheadKB = \"0\"\n" +
				"OpenVDDK.nbd.readAheadDepth = \"16\"\n",
		},
		{
			name:       "Read-ahead size",
			provider:   api.DISKLIBRARY_OPENVDDK,
			policy:     api.VMwareDiskPolicy{NFCReadAheadKB: 4096},
			transports: "nbdssl",
			config:     defaultSessions + "OpenVDDK.nbd.readAheadKB = \"4096\"\n",
		},
		{
			name:     "VMware",
			provider: api.DISKLIBRARY_VMWARE,
			policy: api.VMwareDiskPolicy{
				Transports:     []string{"nbd"},
				NFCBufferCount: 16,
			},
			transports: "nbd",
			config: "vixDiskLib.nfcAio.Session.BufCount = \"16\"\n" +
				"tmpDirectory = \"{vddk-tmp}\"\n",
		},
		{
			name:       "VMware default",
			provider:   api.DISKLIBRARY_VMWARE,
			transports: "nbdssl",
			config:     "tmpDirectory = \"{vddk-tmp}\"\n",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			setTempDir(t, t.TempDir())
			const disk = "[store] a vm/disk.vmdk"
			b := NewNbdkitBuilder().
				Server("example.test").
				Username("user").
				Password("placeholder").
				Thumbprint("AA:BB").
				VirtualMachine("vm-42").
				Snapshot("snapshot-8").
				Compression(ZlibCompression).
				SDK("/opt/disk library").
				Filename(disk)
			if tt.provider != "" {
				b.DiskPolicy(tt.policy, tt.provider)
			}

			s, err := b.Build()
			require.NoError(t, err)
			if tt.provider == "" {
				require.Equal(t, api.DISKLIBRARY_OPENVDDK, s.provider)
			} else {
				require.Equal(t, tt.provider, s.provider)
			}

			password := filepath.Join(s.cacheDir, "password")
			config := filepath.Join(s.cacheDir, "vddk.conf")
			// OpenVDDK, also by default, runs behind the retry filter; the VMware library does not (#183).
			retry := tt.provider != api.DISKLIBRARY_VMWARE
			want := []string{
				"nbdkit", "--exit-with-parent", "--readonly", "--foreground",
				"--unix=" + s.cacheDir + "/nbdkit.sock",
				"--pidfile=" + s.cacheDir + "/nbdkit.pid",
				"-v", "-D", "nbdkit.backend.datapath=0", "-D", "vddk.datapath=0",
			}
			if retry {
				want = append(want, "--filter=retry")
			}

			want = append(want,
				"vddk", "server=example.test", "user=user", "password=+"+password,
				"thumbprint=AA:BB", "compression=zlib", "vm=moref=vm-42",
				"snapshot=snapshot-8", "libdir=/opt/disk library",
				"transports="+tt.transports,
			)
			if retry {
				want = append(want, "retries=3", "retry-delay=2", "retry-exponential=yes")
				require.Equal(t, int64(4194304), s.CopyRequestSize())
			} else {
				require.Zero(t, s.CopyRequestSize())
			}

			require.Equal(t, retry, s.stderr.retry)
			requireBuilderFile(t, password, "placeholder")
			vddkTmp, err := filepath.Abs(filepath.Join(s.cacheDir, "vddk-tmp"))
			require.NoError(t, err)
			if tt.provider == api.DISKLIBRARY_VMWARE {
				info, err := os.Stat(vddkTmp)
				require.NoError(t, err)
				require.True(t, info.IsDir())
				if runtime.GOOS != "windows" {
					require.Equal(t, os.FileMode(0o700), info.Mode().Perm())
				}
			} else {
				_, err := os.Stat(vddkTmp)
				require.ErrorIs(t, err, os.ErrNotExist)
			}

			if tt.config == "" {
				_, err := os.Stat(config)
				require.ErrorIs(t, err, os.ErrNotExist)
			} else {
				requireBuilderFile(t, config, strings.ReplaceAll(tt.config, "{vddk-tmp}", vddkTmp))
				want = append(want, "config="+config)
			}
			require.Equal(t, append(want, disk), s.cmd.Args)
		})
	}
}

func requireBuilderFile(t *testing.T, path, want string) {
	t.Helper()
	info, err := os.Stat(path)
	require.NoError(t, err)
	if runtime.GOOS != "windows" {
		require.Equal(t, os.FileMode(0o600), info.Mode().Perm())
	}

	got, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, []byte(want), got)
}

func TestBuilderResolvesBeforeMkdirTemp(t *testing.T) {
	setTempDir(t, filepath.Join(t.TempDir(), "missing"))
	b := NewNbdkitBuilder().DiskPolicy(api.VMwareDiskPolicy{NFCSessions: 1}, api.DISKLIBRARY_VMWARE)
	s, err := b.Build()
	require.Nil(t, s)
	require.EqualError(t, err, `nfc_sessions requires disk library "openvddk" (got "vmware")`)
}

func TestBuilderWriteFailureCleanup(t *testing.T) {
	for _, tc := range []struct {
		file     string
		provider api.DiskLibrary
		policy   api.VMwareDiskPolicy
	}{
		{file: "password", provider: api.DISKLIBRARY_OPENVDDK, policy: api.VMwareDiskPolicy{NFCSessions: 2}},
		{file: "vddk.conf", provider: api.DISKLIBRARY_OPENVDDK, policy: api.VMwareDiskPolicy{NFCSessions: 2}},
		{file: "vddk.conf", provider: api.DISKLIBRARY_VMWARE},
	} {
		t.Run(string(tc.provider)+"/"+tc.file, func(t *testing.T) {
			setTempDir(t, t.TempDir())
			b := NewNbdkitBuilder().DiskPolicy(tc.policy, tc.provider)
			failure := errors.New("Write failed")
			var dir string
			s, err := b.build(func(path string, data []byte, mode os.FileMode) error {
				require.Equal(t, os.FileMode(0o600), mode)
				require.NoError(t, os.WriteFile(path, data, mode))
				if filepath.Base(path) == tc.file {
					dir = filepath.Dir(path)
					if tc.provider == api.DISKLIBRARY_VMWARE {
						require.DirExists(t, filepath.Join(dir, "vddk-tmp"))
					}

					return failure
				}

				return nil
			})
			require.Nil(t, s)
			require.ErrorIs(t, err, failure)
			require.NotEmpty(t, dir)
			_, err = os.Stat(dir)
			require.ErrorIs(t, err, os.ErrNotExist)
		})
	}

	t.Run("vmware/vddk-tmp exists", func(t *testing.T) {
		setTempDir(t, t.TempDir())
		var dir string
		b := NewNbdkitBuilder().DiskPolicy(api.VMwareDiskPolicy{}, api.DISKLIBRARY_VMWARE)
		s, err := b.build(func(path string, data []byte, mode os.FileMode) error {
			require.Equal(t, "password", filepath.Base(path))
			require.NoError(t, os.WriteFile(path, data, mode))
			dir = filepath.Dir(path)
			require.NoError(t, os.Mkdir(filepath.Join(dir, "vddk-tmp"), 0o700))
			return nil
		})
		require.Nil(t, s)
		require.ErrorIs(t, err, os.ErrExist)
		require.NotEmpty(t, dir)
		require.NoDirExists(t, dir)
	})

	if runtime.GOOS == "windows" {
		return
	}

	for name, root := range map[string]string{"quote": "a\"b", "cr": "a\rb", "lf": "a\nb"} {
		t.Run("vmware/temporary root with "+name, func(t *testing.T) {
			parent := filepath.Join(t.TempDir(), root)
			require.NoError(t, os.Mkdir(parent, 0o700))
			setTempDir(t, parent)
			s, err := NewNbdkitBuilder().DiskPolicy(api.VMwareDiskPolicy{}, api.DISKLIBRARY_VMWARE).Build()
			require.Nil(t, s)
			require.EqualError(t, err, "VDDK temporary directory path contains a double quote or line break")
			entries, err := os.ReadDir(parent)
			require.NoError(t, err)
			require.Empty(t, entries)
		})
	}
}

func TestBuilderVMwareTempDirPerStart(t *testing.T) {
	setTempDir(t, t.TempDir())
	build := func() *NbdkitServer {
		s, err := NewNbdkitBuilder().
			VirtualMachine("vm-42").
			Snapshot("snapshot-8").
			Filename("[store] a vm/disk.vmdk").
			DiskPolicy(api.VMwareDiskPolicy{}, api.DISKLIBRARY_VMWARE).
			Build()
		require.NoError(t, err)
		return s
	}

	// Two readers of the same VM and snapshot get their own directories; a stop removes only its own.
	first, second := build(), build()
	require.NotEqual(t, first.cacheDir, second.cacheDir)
	require.DirExists(t, filepath.Join(first.cacheDir, "vddk-tmp"))
	require.DirExists(t, filepath.Join(second.cacheDir, "vddk-tmp"))
	require.NoError(t, first.Stop())
	require.NoDirExists(t, first.cacheDir)
	require.DirExists(t, filepath.Join(second.cacheDir, "vddk-tmp"))
	require.NoError(t, second.Stop())
	require.NoDirExists(t, second.cacheDir)
}
