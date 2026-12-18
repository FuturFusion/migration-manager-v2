package migration

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/shared/api"
)

func TestCopyFitCommand(t *testing.T) {
	SetLightVMMaxDiskBytes(t, 0)
	inst := copyPlanInstance(1, 1)
	tests := []struct {
		name    string
		library api.DiskLibrary
		stored  string
		golden  string
		cost    CopyCost
		running int64
	}{
		{
			name:    "unchanged OpenVDDK command",
			library: api.DISKLIBRARY_OPENVDDK,
			stored:  `{"extra":[1, 2],"transports":["nbdssl"],"nfc_sessions":3,"nfc_buffer_size_64kb":32}`,
			golden:  `{"extra":[1, 2],"nfc_buffer_count":0,"nfc_buffer_size_64kb":32,"nfc_read_ahead_depth":0,"nfc_read_ahead_kb":0,"nfc_requests_in_flight":0,"nfc_sessions":3,"transports":["nbdssl"]}`,
			cost:    CopyCost{Sessions: 6, MemoryBytes: 48 << 20},
			running: 48 << 20,
		},
		{
			name:    "unchanged VMware command",
			library: api.DISKLIBRARY_VMWARE,
			stored:  `{"transports":["nbdssl"]}`,
			golden:  `{"nfc_buffer_count":0,"nfc_buffer_size_64kb":0,"nfc_read_ahead_depth":0,"nfc_read_ahead_kb":0,"nfc_requests_in_flight":0,"nfc_sessions":0,"transports":["nbdssl"]}`,
			cost:    CopyCost{Sessions: 2, MemoryBytes: 1 << 20},
			running: 1 << 20,
		},
		{
			name:    "session fit",
			library: api.DISKLIBRARY_OPENVDDK,
			stored:  `{"nfc_sessions":4,"nfc_buffer_size_64kb":32}`,
			golden:  `{"nfc_buffer_count":0,"nfc_buffer_size_64kb":32,"nfc_read_ahead_depth":0,"nfc_read_ahead_kb":0,"nfc_requests_in_flight":0,"nfc_sessions":3,"transports":["nbdssl"]}`,
			cost:    CopyCost{Sessions: 6, MemoryBytes: 48 << 20},
			running: 48 << 20,
		},
		{
			name:    "buffer fit",
			library: api.DISKLIBRARY_OPENVDDK,
			stored:  `{"host_nfc_memory_limit_mib":24,"nfc_sessions":1,"nfc_buffer_size_64kb":32,"nfc_buffer_count":8}`,
			golden:  `{"host_nfc_memory_limit_mib":24,"nfc_buffer_count":6,"nfc_buffer_size_64kb":32,"nfc_read_ahead_depth":0,"nfc_read_ahead_kb":0,"nfc_requests_in_flight":0,"nfc_sessions":1,"transports":["nbdssl"]}`,
			cost:    CopyCost{Sessions: 2, MemoryBytes: 24 << 20},
			running: 32 << 20,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			source := Source{Name: "src", SourceType: api.SOURCETYPE_VMWARE, Properties: json.RawMessage(tc.stored)}
			var props api.VMwareProperties
			require.NoError(t, json.Unmarshal(source.Properties, &props))
			old, err := props.DiskPolicy(tc.library)
			require.NoError(t, err)
			sent, err := commandSource(source, inst, tc.library)
			require.NoError(t, err)
			require.Equal(t, tc.golden, string(sent.Properties))
			require.Equal(t, tc.stored, string(source.Properties))

			var worker api.VMwareProperties
			require.NoError(t, json.Unmarshal(sent.Properties, &worker))
			policy, err := worker.DiskPolicy(tc.library)
			require.NoError(t, err)
			profile, err := SelectVMCopyProfile(props, tc.library, inst)
			require.NoError(t, err)
			require.Equal(t, profile.Policy, policy)
			require.Equal(t, tc.cost, CopyCostOf(inst, profile, tc.library))
			entry := QueueEntry{DiskLibrary: tc.library}
			require.Equal(t, tc.running, runningHostMemory(entry, inst, tc.cost.Sessions, props))

			// A worker that already has the old source keeps its original policy and charge.
			original, err := SelectCopyProfile(props, tc.library)
			require.NoError(t, err)
			require.Equal(t, old, original.Policy)
			cost := CopyCostOf(inst, original, tc.library)
			require.Equal(t, cost.MemoryBytes, runningHostMemory(entry, inst, cost.Sessions, props))
		})
	}
}

func TestCommandSource(t *testing.T) {
	SetLightVMMaxDiskBytes(t, 100<<30)

	small := copyPlanInstance(50<<30, 60<<30)
	big := copyPlanInstance(50<<30, 200<<30)
	const stored = `{"endpoint": "vc.local", "username": "u", "password": "secret <&> value", "connection_timeout": "10m", "extra_key": [1, 2], "host_session_limit": 16, "nfc_buffer_size_64kb": 32}`

	tests := []struct {
		name     string
		props    string
		library  api.DiskLibrary
		instance Instance
		sessions int
	}{
		{name: "openvddk default with 8 MiB buffers, big VM: at most 3 sessions fit 48 MiB", props: stored, library: api.DISKLIBRARY_OPENVDDK, instance: big, sessions: min(api.DefaultOpenVDDKNFCSessions, 3)},
		{name: "openvddk default, small VM gets the light profile", props: stored, library: api.DISKLIBRARY_OPENVDDK, instance: small, sessions: 1},
		{name: "explicit nfc_sessions is kept for a small VM", props: `{"endpoint": "vc.local", "nfc_sessions": 3}`, library: api.DISKLIBRARY_OPENVDDK, instance: small, sessions: 3},
		{name: "vmware library", props: stored, library: api.DISKLIBRARY_VMWARE, instance: small, sessions: 0},
		{name: "host limit caps the default of a big VM at 2", props: `{"endpoint": "vc.local", "host_session_limit": 4}`, library: api.DISKLIBRARY_OPENVDDK, instance: big, sessions: min(api.DefaultOpenVDDKNFCSessions, 2)},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			src := Source{Name: "src", SourceType: api.SOURCETYPE_VMWARE, Properties: json.RawMessage(tc.props)}
			original := string(src.Properties)

			got, err := commandSource(src, tc.instance, tc.library)
			require.NoError(t, err)

			// The stored source is not changed.
			require.Equal(t, original, string(src.Properties))

			// The worker resolves exactly the policy that the daemon charges.
			var sentProps api.VMwareProperties
			require.NoError(t, json.Unmarshal(got.Properties, &sentProps))
			sent, err := sentProps.DiskPolicy(tc.library)
			require.NoError(t, err)

			var storedProps api.VMwareProperties
			require.NoError(t, json.Unmarshal(src.Properties, &storedProps))
			profile, err := SelectVMCopyProfile(storedProps, tc.library, tc.instance)
			require.NoError(t, err)
			require.Equal(t, profile.Policy, sent)
			require.Equal(t, tc.sessions, sentProps.NFCSessions)

			// Every other property keeps its stored value.
			before := map[string]json.RawMessage{}
			require.NoError(t, json.Unmarshal(src.Properties, &before))
			after := map[string]json.RawMessage{}
			require.NoError(t, json.Unmarshal(got.Properties, &after))
			for _, key := range []string{"transports", "nfc_sessions", "nfc_requests_in_flight", "nfc_buffer_size_64kb", "nfc_buffer_count", "nfc_read_ahead_kb", "nfc_read_ahead_depth"} {
				require.Contains(t, after, key)
				delete(before, key)
				delete(after, key)
			}

			// The other properties keep their stored bytes, credentials included.
			require.Equal(t, before, after)
		})
	}

	t.Run("the policy survives the API layer: ToAPI and the added CA certificates", func(t *testing.T) {
		for _, tc := range tests {
			src := Source{Name: "src", SourceType: api.SOURCETYPE_VMWARE, Properties: json.RawMessage(tc.props)}
			got, err := commandSource(src, tc.instance, tc.library)
			require.NoError(t, err)

			// The daemon adds the system CA certificates by writing the properties again (omitempty fields drop out).
			require.NoError(t, got.AddCACertificates([]string{"-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n"}))
			wire, err := json.Marshal(got.ToAPI())
			require.NoError(t, err)

			var apiSource api.Source
			require.NoError(t, json.Unmarshal(wire, &apiSource))
			var props api.VMwareProperties
			require.NoError(t, json.Unmarshal(apiSource.Properties, &props))
			sent, err := props.DiskPolicy(tc.library)
			require.NoError(t, err, tc.name)

			var storedProps api.VMwareProperties
			require.NoError(t, json.Unmarshal(src.Properties, &storedProps))
			profile, err := SelectVMCopyProfile(storedProps, tc.library, tc.instance)
			require.NoError(t, err)
			require.Equal(t, profile.Policy, sent, tc.name)
		}
	})

	t.Run("a policy that does not resolve leaves the stored source", func(t *testing.T) {
		src := Source{Name: "src", SourceType: api.SOURCETYPE_VMWARE, Properties: json.RawMessage(`{"nfc_sessions": 4}`)}
		got, err := commandSource(src, small, api.DISKLIBRARY_VMWARE)
		require.Error(t, err)
		require.Equal(t, src, got)
	})

	t.Run("other source types are not changed", func(t *testing.T) {
		src := Source{Name: "nsx", SourceType: api.SOURCETYPE_NSX_T, Properties: json.RawMessage(`{"endpoint": "nsx"}`)}
		got, err := commandSource(src, small, api.DISKLIBRARY_OPENVDDK)
		require.NoError(t, err)
		require.Equal(t, src, got)
	})
}
