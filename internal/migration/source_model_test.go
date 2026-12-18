package migration_test

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/shared/api"
)

func TestSource_HostSessionLimit(t *testing.T) {
	tests := []struct {
		name       string
		properties string

		assertErr   require.ErrorAssertionFunc
		wantStored  int
		wantLimit   int
		wantLimited bool
	}{
		{
			name:        "not set - default of 16, not stored",
			properties:  `{"endpoint": "vc.local", "username": "u", "password": "p"}`,
			assertErr:   require.NoError,
			wantLimit:   16,
			wantLimited: true,
		},
		{
			name:        "zero - default of 16",
			properties:  `{"endpoint": "vc.local", "username": "u", "password": "p", "host_session_limit": 0}`,
			assertErr:   require.NoError,
			wantLimit:   16,
			wantLimited: true,
		},
		{
			name:        "own limit",
			properties:  `{"endpoint": "vc.local", "username": "u", "password": "p", "host_session_limit": 8}`,
			assertErr:   require.NoError,
			wantStored:  8,
			wantLimit:   8,
			wantLimited: true,
		},
		{
			name:       "no host limit",
			properties: `{"endpoint": "vc.local", "username": "u", "password": "p", "host_session_limit": -1}`,
			assertErr:  require.NoError,
			wantStored: -1,
		},
		{
			name:       "error - below -1",
			properties: `{"endpoint": "vc.local", "username": "u", "password": "p", "host_session_limit": -2}`,
			assertErr: func(tt require.TestingT, err error, a ...any) {
				var verr migration.ErrValidation
				require.ErrorAs(tt, err, &verr, a...)
				require.ErrorContains(tt, err, "host session limit", a...)
			},
			wantStored: -2,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			src := migration.Source{Name: "one", SourceType: api.SOURCETYPE_VMWARE, Properties: json.RawMessage(tc.properties)}
			require.NoError(t, src.SetDefaults())

			tc.assertErr(t, src.Validate())

			var props api.VMwareProperties
			require.NoError(t, json.Unmarshal(src.Properties, &props))
			require.Equal(t, tc.wantStored, props.HostSessionLimit)

			limit, limited := props.GetHostSessionLimit()
			require.Equal(t, tc.wantLimit, limit)
			require.Equal(t, tc.wantLimited, limited)
		})
	}
}

func TestSource_HostNFCMemoryLimit(t *testing.T) {
	const base = `"endpoint": "vc.local", "username": "u", "password": "p"`
	refused := func(text string) require.ErrorAssertionFunc {
		return func(tt require.TestingT, err error, a ...any) {
			var verr migration.ErrValidation
			require.ErrorAs(tt, err, &verr, a...)
			require.ErrorContains(tt, err, text, a...)
		}
	}

	tests := []struct {
		name       string
		properties string

		assertErr    require.ErrorAssertionFunc
		wantBytes    int64
		wantBudgeted bool
	}{
		{name: "not set - default of 48 MiB", properties: `{` + base + `}`, assertErr: require.NoError, wantBytes: 48 << 20, wantBudgeted: true},
		{name: "zero - default of 48 MiB", properties: `{` + base + `, "host_nfc_memory_limit_mib": 0}`, assertErr: require.NoError, wantBytes: 48 << 20, wantBudgeted: true},
		{name: "own budget", properties: `{` + base + `, "host_nfc_memory_limit_mib": 96}`, assertErr: require.NoError, wantBytes: 96 << 20, wantBudgeted: true},
		{name: "one MiB", properties: `{` + base + `, "host_nfc_memory_limit_mib": 1}`, assertErr: require.NoError, wantBytes: 1 << 20, wantBudgeted: true},
		{name: "the configuration maximum", properties: `{` + base + `, "host_nfc_memory_limit_mib": 4096}`, assertErr: require.NoError, wantBytes: 4096 << 20, wantBudgeted: true},
		{name: "no memory budget", properties: `{` + base + `, "host_nfc_memory_limit_mib": -1}`, assertErr: require.NoError},
		{name: "error - below -1", properties: `{` + base + `, "host_nfc_memory_limit_mib": -2}`, assertErr: refused("host_nfc_memory_limit_mib must be -1 (no budget), 0 (default of 48) or between 1 and 4096")},
		{name: "error - above the maximum", properties: `{` + base + `, "host_nfc_memory_limit_mib": 4097}`, assertErr: refused("host_nfc_memory_limit_mib must be -1 (no budget), 0 (default of 48) or between 1 and 4096"), wantBytes: 4097 << 20, wantBudgeted: true},

		// One disk copy with one NFC session must fit: 16 MiB for OpenVDDK with 16 MiB buffers, twice that for the
		// VMware library, which opens a query session per disk.
		{name: "16 MiB buffers fit 16 MiB with openvddk", properties: `{` + base + `, "nfc_buffer_size_64kb": 32, "nfc_buffer_count": 8, "host_nfc_memory_limit_mib": 16}`, assertErr: require.NoError, wantBytes: 16 << 20, wantBudgeted: true},
		{name: "error - 16 MiB buffers exceed 15 MiB with openvddk", properties: `{` + base + `, "nfc_buffer_size_64kb": 32, "nfc_buffer_count": 8, "host_nfc_memory_limit_mib": 15}`, assertErr: refused(`host_nfc_memory_limit_mib must be at least 16: one disk copy with one NFC session needs 16384 KiB of NFC memory with this buffer profile and disk library "openvddk"`), wantBytes: 15 << 20, wantBudgeted: true},
		{name: "16 MiB buffers fit 32 MiB with vmware", properties: `{` + base + `, "disk_library": "vmware", "nfc_buffer_size_64kb": 32, "nfc_buffer_count": 8, "host_nfc_memory_limit_mib": 32}`, assertErr: require.NoError, wantBytes: 32 << 20, wantBudgeted: true},
		{name: "error - 16 MiB buffers exceed 31 MiB with vmware", properties: `{` + base + `, "disk_library": "vmware", "nfc_buffer_size_64kb": 32, "nfc_buffer_count": 8, "host_nfc_memory_limit_mib": 31}`, assertErr: refused(`host_nfc_memory_limit_mib must be at least 32: one disk copy with one NFC session needs 32768 KiB of NFC memory with this buffer profile and disk library "vmware"`), wantBytes: 31 << 20, wantBudgeted: true},
		{name: "16 MiB buffers without a memory budget", properties: `{` + base + `, "nfc_buffer_size_64kb": 32, "nfc_buffer_count": 8, "host_nfc_memory_limit_mib": -1}`, assertErr: require.NoError},

		// The defaults fit the smallest budget.
		{name: "default buffers fit 1 MiB with vmware", properties: `{` + base + `, "disk_library": "vmware", "host_nfc_memory_limit_mib": 1}`, assertErr: require.NoError, wantBytes: 1 << 20, wantBudgeted: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			src := migration.Source{Name: "one", SourceType: api.SOURCETYPE_VMWARE, Properties: json.RawMessage(tc.properties)}
			require.NoError(t, src.SetDefaults())

			tc.assertErr(t, src.Validate())

			var props api.VMwareProperties
			require.NoError(t, json.Unmarshal(src.Properties, &props))

			budget, budgeted := props.GetHostNFCMemoryLimitBytes()
			require.Equal(t, tc.wantBytes, budget)
			require.Equal(t, tc.wantBudgeted, budgeted)
		})
	}
}
