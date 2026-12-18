package cmds

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/shared/api"
)

func TestSourceAddDiskFlags(t *testing.T) {
	add := cmdSourceAdd{}
	cmd := add.Command()
	require.NoError(t, cmd.Flags().Parse([]string{
		"--transports=nbdssl,nbd",
		"--nfc-sessions=2",
		"--nfc-requests-in-flight=8",
		"--nfc-buffer-size-64kb=4",
		"--nfc-buffer-count=3",
		"--nfc-read-ahead-kb=-1",
		"--nfc-read-ahead-depth=16",
	}))

	var p api.VMwareProperties
	require.NoError(t, add.diskFlags.apply(cmd, api.SOURCETYPE_VMWARE, &p))
	require.Equal(t, api.VMwareProperties{
		Transports:          []string{"nbdssl", "nbd"},
		NFCSessions:         2,
		NFCRequestsInFlight: 8,
		NFCBufferSizeIn64KB: 4,
		NFCBufferCount:      3,
		NFCReadAheadKB:      -1,
		NFCReadAheadDepth:   16,
	}, p)
}

func TestSourceAddInvalidDiskFlags(t *testing.T) {
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"--transports="}, `transports must be ["nbdssl"], ["nbdssl","nbd"] or ["nbd"]`},
		{[]string{"--transports=nbdssl, nbd"}, `transports must be ["nbdssl"], ["nbdssl","nbd"] or ["nbd"]`},
		{[]string{"--disk-library=vmware", "--nfc-sessions=1"}, `nfc_sessions requires disk library "openvddk" (got "vmware")`},
		{[]string{"--disk-library="}, `Invalid disk library "", expected "openvddk" or "vmware"`},
	} {
		add := cmdSourceAdd{}
		cmd := add.Command()
		require.NoError(t, cmd.Flags().Parse(tc.args))

		var p api.VMwareProperties
		require.EqualError(t, add.diskFlags.apply(cmd, api.SOURCETYPE_VMWARE, &p), tc.want)
	}
}

func TestSourceUpdateDiskFlags(t *testing.T) {
	original := api.VMwareProperties{
		Endpoint:            "vcenter.example",
		DiskLibrary:         api.DISKLIBRARY_OPENVDDK,
		Transports:          []string{"nbd"},
		NFCSessions:         2,
		NFCRequestsInFlight: 8,
		NFCBufferSizeIn64KB: 4,
		NFCBufferCount:      3,
		NFCReadAheadKB:      -1,
		NFCReadAheadDepth:   16,
	}

	t.Run("preserve unchanged settings", func(t *testing.T) {
		update := cmdSourceUpdate{}
		cmd := update.Command()
		require.NoError(t, cmd.Flags().Parse([]string{"--nfc-buffer-size-64kb=0", "--nfc-buffer-count=5"}))

		p := original
		require.NoError(t, update.diskFlags.apply(cmd, api.SOURCETYPE_VMWARE, &p))
		want := original
		want.NFCBufferSizeIn64KB = 0
		want.NFCBufferCount = 5
		require.Equal(t, want, p)
	})

	t.Run("incompatible library switch", func(t *testing.T) {
		update := cmdSourceUpdate{}
		cmd := update.Command()
		require.NoError(t, cmd.Flags().Parse([]string{"--disk-library=vmware"}))

		p := original
		err := update.diskFlags.apply(cmd, api.SOURCETYPE_VMWARE, &p)
		require.EqualError(t, err, `nfc_sessions requires disk library "openvddk" (got "vmware")`)
		require.Equal(t, original, p)
	})

	t.Run("buffers over 16 MiB with a stored size", func(t *testing.T) {
		update := cmdSourceUpdate{}
		cmd := update.Command()
		require.NoError(t, cmd.Flags().Parse([]string{"--nfc-buffer-count=9"}))

		stored := original
		stored.NFCBufferSizeIn64KB = 32
		p := stored
		err := update.diskFlags.apply(cmd, api.SOURCETYPE_VMWARE, &p)
		require.EqualError(t, err, "nfc_buffer_size_64kb x nfc_buffer_count must be at most 16 MiB per NFC session, because the ESXi host refuses a larger disk open (a value that is not set counts as its default)")
		require.Equal(t, stored, p)
	})

	t.Run("clear overrides while switching libraries", func(t *testing.T) {
		update := cmdSourceUpdate{}
		cmd := update.Command()
		require.NoError(t, cmd.Flags().Parse([]string{
			"--disk-library=vmware", "--transports=nbdssl", "--nfc-sessions=0", "--nfc-requests-in-flight=0",
			"--nfc-read-ahead-kb=0", "--nfc-read-ahead-depth=0",
		}))

		p := original
		require.NoError(t, update.diskFlags.apply(cmd, api.SOURCETYPE_VMWARE, &p))
		want := original
		want.DiskLibrary = api.DISKLIBRARY_VMWARE
		want.Transports = []string{"nbdssl"}
		want.NFCSessions = 0
		want.NFCRequestsInFlight = 0
		want.NFCReadAheadKB = 0
		want.NFCReadAheadDepth = 0
		require.Equal(t, want, p)
	})
}

func TestSourceDiskFlagsNonVMware(t *testing.T) {
	for name, value := range map[string]string{
		"disk-library":           "vmware",
		"transports":             "nbd",
		"nfc-sessions":           "0",
		"nfc-requests-in-flight": "0",
		"nfc-buffer-size-64kb":   "0",
		"nfc-buffer-count":       "0",
		"nfc-read-ahead-kb":      "0",
		"nfc-read-ahead-depth":   "0",
	} {
		t.Run(name, func(t *testing.T) {
			add := cmdSourceAdd{}
			update := cmdSourceUpdate{}
			addCmd := add.Command()
			updateCmd := update.Command()
			require.NoError(t, addCmd.Flags().Set(name, value))
			require.NoError(t, updateCmd.Flags().Set(name, value))

			for _, kind := range []api.SourceType{api.SOURCETYPE_NSX_T, api.SOURCETYPE_VROPS} {
				var p api.VMwareProperties
				want := "--" + name + " is only valid for VMware sources"
				require.EqualError(t, add.diskFlags.apply(addCmd, kind, &p), want)
				require.EqualError(t, update.diskFlags.apply(updateCmd, kind, &p), want)
				require.Equal(t, api.VMwareProperties{}, p)
			}
		})
	}
}

func TestSourceDiskFlagsOmitted(t *testing.T) {
	update := cmdSourceUpdate{}
	cmd := update.Command()
	for _, kind := range []api.SourceType{api.SOURCETYPE_VMWARE, api.SOURCETYPE_NSX_T, api.SOURCETYPE_VROPS} {
		var p api.VMwareProperties
		require.NoError(t, update.diskFlags.apply(cmd, kind, &p))
		require.Equal(t, api.VMwareProperties{}, p)
	}
}
