package migration

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/shared/api"
)

func TestSourceSetDefaultsDiskPolicy(t *testing.T) {
	t.Run("legacy VMware", func(t *testing.T) {
		s := Source{SourceType: api.SOURCETYPE_VMWARE, Properties: json.RawMessage(`{}`)}
		require.NoError(t, s.SetDefaults())

		var p api.VMwareProperties
		require.NoError(t, json.Unmarshal(s.Properties, &p))
		require.Equal(t, api.DISKLIBRARY_OPENVDDK, p.DiskLibrary)
		require.Equal(t, []string{"nbdssl"}, p.Transports)
	})

	t.Run("explicit empty transports", func(t *testing.T) {
		s := Source{SourceType: api.SOURCETYPE_VMWARE, Properties: json.RawMessage(`{"transports":[]}`)}
		err := s.SetDefaults()
		var validationErr ErrValidation
		require.ErrorAs(t, err, &validationErr)
		require.ErrorContains(t, err, `Invalid source, transports must be ["nbdssl"], ["nbdssl","nbd"] or ["nbd"]`)
		require.JSONEq(t, `{"transports":[]}`, string(s.Properties))
	})

	t.Run("read-ahead off", func(t *testing.T) {
		s := Source{
			SourceType: api.SOURCETYPE_VMWARE,
			Properties: json.RawMessage(`{"endpoint":"https://vcenter.example","username":"user","password":"placeholder","nfc_read_ahead_kb":-1}`),
		}

		require.NoError(t, s.SetDefaults())

		var p api.VMwareProperties
		require.NoError(t, json.Unmarshal(s.Properties, &p))
		require.Equal(t, -1, p.NFCReadAheadKB)
		require.NoError(t, s.validateSourceTypeVMware())
	})

	t.Run("NSX", func(t *testing.T) {
		s := Source{SourceType: api.SOURCETYPE_NSX_T, Properties: json.RawMessage(`{}`)}
		require.NoError(t, s.SetDefaults())

		var p map[string]json.RawMessage
		require.NoError(t, json.Unmarshal(s.Properties, &p))
		require.NotContains(t, p, "disk_library")
		require.NotContains(t, p, "transports")
	})
}

func TestSourceValidateVMwareDiskPolicy(t *testing.T) {
	s := Source{
		SourceType: api.SOURCETYPE_VMWARE,
		Properties: json.RawMessage(`{"endpoint":"https://vcenter.example","username":"user","password":"placeholder","disk_library":"vmware","transports":["nbd"],"nfc_sessions":1}`),
	}

	require.NoError(t, s.SetDefaults())
	err := s.validateSourceTypeVMware()
	require.ErrorContains(t, err, `Invalid source, nfc_sessions requires disk library "openvddk" (got "vmware")`)
}
