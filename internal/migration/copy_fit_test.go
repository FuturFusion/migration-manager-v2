package migration

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/shared/api"
)

// TestFitCopyProfileLimits checks the reductions made by SelectVMCopyProfile (#592).
// A copy that already fits or cannot fit keeps its original profile.
func TestFitCopyProfileLimits(t *testing.T) {
	const gib = int64(1) << 30
	two := copyPlanInstance(100*gib, 100*gib)
	one := copyPlanInstance(100 * gib)
	three := copyPlanInstance(100*gib, 100*gib, 100*gib)

	tests := []struct {
		name     string
		props    api.VMwareProperties
		library  api.DiskLibrary
		instance Instance

		// Expected raw policy fields and adjustment text. An empty note means no reduction.
		sessions int
		size     int
		count    int
		note     string
	}{
		{name: "two-disk Windows VM: explicit 4 x 8 MiB, two disks, 48 MiB", props: api.VMwareProperties{NFCSessions: 4, NFCBufferSizeIn64KB: 32}, library: api.DISKLIBRARY_OPENVDDK, instance: two, sessions: 3, size: 32, note: "NFC sessions per disk lowered from 4 to 3 to fit the 48 MiB host NFC memory limit"},
		{name: "the same with three disks: two copy at the same time", props: api.VMwareProperties{NFCSessions: 4, NFCBufferSizeIn64KB: 32}, library: api.DISKLIBRARY_OPENVDDK, instance: three, sessions: 3, size: 32, note: "NFC sessions per disk lowered from 4 to 3 to fit the 48 MiB host NFC memory limit"},
		{name: "the same with one disk fits unchanged", props: api.VMwareProperties{NFCSessions: 4, NFCBufferSizeIn64KB: 32}, library: api.DISKLIBRARY_OPENVDDK, instance: one, sessions: 4, size: 32},
		{name: "exact fit is unchanged", props: api.VMwareProperties{NFCSessions: 3, NFCBufferSizeIn64KB: 32}, library: api.DISKLIBRARY_OPENVDDK, instance: two, sessions: 3, size: 32},
		{name: "one MiB over is lowered by one session", props: api.VMwareProperties{NFCSessions: 3, NFCBufferSizeIn64KB: 32, HostNFCMemoryLimitMiB: 47}, library: api.DISKLIBRARY_OPENVDDK, instance: two, sessions: 2, size: 32, note: "NFC sessions per disk lowered from 3 to 2 to fit the 47 MiB host NFC memory limit"},
		{name: "session limit", props: api.VMwareProperties{NFCSessions: 8, HostSessionLimit: 6}, library: api.DISKLIBRARY_OPENVDDK, instance: two, sessions: 3, note: "NFC sessions per disk lowered from 8 to 3 to fit the host session limit of 6"},
		{name: "both limits", props: api.VMwareProperties{NFCSessions: 16, NFCBufferSizeIn64KB: 32}, library: api.DISKLIBRARY_OPENVDDK, instance: two, sessions: 3, size: 32, note: "NFC sessions per disk lowered from 16 to 3 to fit the host session limit of 16 and the 48 MiB host NFC memory limit"},
		{name: "default sessions at their floor: the buffer count is lowered", props: api.VMwareProperties{NFCBufferSizeIn64KB: 32, HostNFCMemoryLimitMiB: 8}, library: api.DISKLIBRARY_OPENVDDK, instance: two, sessions: 1, size: 32, count: 2, note: "NFC buffers lowered from 2048 KiB x 4 to 2048 KiB x 2 to fit the 8 MiB host NFC memory limit"},
		{name: "sessions and buffers", props: api.VMwareProperties{NFCSessions: 2, NFCBufferSizeIn64KB: 32, NFCBufferCount: 8, HostNFCMemoryLimitMiB: 24}, library: api.DISKLIBRARY_OPENVDDK, instance: two, sessions: 1, size: 32, count: 6, note: "NFC sessions per disk lowered from 2 to 1 and NFC buffers lowered from 2048 KiB x 8 to 2048 KiB x 6 to fit the 24 MiB host NFC memory limit"},
		{name: "VMware library: the buffer count, never nfc_sessions", props: api.VMwareProperties{NFCBufferSizeIn64KB: 32, NFCBufferCount: 8}, library: api.DISKLIBRARY_VMWARE, instance: two, size: 32, count: 6, note: "NFC buffers lowered from 2048 KiB x 8 to 2048 KiB x 6 to fit the 48 MiB host NFC memory limit"},
		{name: "VMware library: the buffer size when the count is 1", props: api.VMwareProperties{NFCBufferSizeIn64KB: 8, NFCBufferCount: 1, HostNFCMemoryLimitMiB: 1}, library: api.DISKLIBRARY_VMWARE, instance: two, size: 4, count: 1, note: "NFC buffers lowered from 512 KiB x 1 to 256 KiB x 1 to fit the 1 MiB host NFC memory limit"},
		{name: "a session limit below the parallel disks cannot be met", props: api.VMwareProperties{NFCSessions: 4, HostSessionLimit: 1}, library: api.DISKLIBRARY_OPENVDDK, instance: two, sessions: 4},
		{name: "a session limit of 1 fits one disk", props: api.VMwareProperties{NFCSessions: 4, HostSessionLimit: 1}, library: api.DISKLIBRARY_OPENVDDK, instance: one, sessions: 1, note: "NFC sessions per disk lowered from 4 to 1 to fit the host session limit of 1"},
		{name: "both limits off", props: api.VMwareProperties{NFCSessions: 16, NFCBufferSizeIn64KB: 32, HostSessionLimit: -1, HostNFCMemoryLimitMiB: -1}, library: api.DISKLIBRARY_OPENVDDK, instance: two, sessions: 16, size: 32},
		{name: "memory budget off, session limit applies", props: api.VMwareProperties{NFCSessions: 16, NFCBufferSizeIn64KB: 32, HostNFCMemoryLimitMiB: -1}, library: api.DISKLIBRARY_OPENVDDK, instance: two, sessions: 8, size: 32, note: "NFC sessions per disk lowered from 16 to 8 to fit the host session limit of 16"},
		{name: "session limit off, memory budget applies", props: api.VMwareProperties{NFCSessions: 16, NFCBufferSizeIn64KB: 32, HostSessionLimit: -1}, library: api.DISKLIBRARY_OPENVDDK, instance: two, sessions: 3, size: 32, note: "NFC sessions per disk lowered from 16 to 3 to fit the 48 MiB host NFC memory limit"},
		{name: "empty NFC fields: the default is unchanged", props: api.VMwareProperties{}, library: api.DISKLIBRARY_OPENVDDK, instance: two, sessions: api.DefaultOpenVDDKNFCSessions},
		{name: "a VM without disks", props: api.VMwareProperties{NFCSessions: 16, NFCBufferSizeIn64KB: 32}, library: api.DISKLIBRARY_OPENVDDK, instance: copyPlanInstance(), sessions: 16, size: 32},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			profile, err := SelectVMCopyProfile(tc.props, tc.library, tc.instance)
			require.NoError(t, err)
			require.Equal(t, tc.sessions, profile.Policy.NFCSessions)
			require.Equal(t, tc.size, profile.Policy.NFCBufferSizeIn64KB)
			require.Equal(t, tc.count, profile.Policy.NFCBufferCount)
			base, err := SelectCopyProfile(tc.props, tc.library)
			require.NoError(t, err)
			_, err = profile.Policy.Resolve(tc.library)
			require.NoError(t, err)
			cost := CopyCostOf(tc.instance, profile, tc.library)
			limit, limited := tc.props.GetHostSessionLimit()
			budget, budgeted := tc.props.GetHostNFCMemoryLimitBytes()
			if limited && limit < hostParallelDisks(tc.instance) {
				require.Greater(t, cost.Sessions, limit)
				require.Equal(t, base, profile)
				require.Empty(t, tc.note)
				return
			}

			require.True(t, !limited || cost.Sessions <= limit)
			require.True(t, !budgeted || cost.MemoryBytes <= budget)
			if tc.note == "" {
				require.Equal(t, base, profile)
				return
			}

			require.NotNil(t, profile.fit)
			require.Equal(t, tc.note, profile.fit.note())
			from := profile.fit.original
			require.Equal(t, base.Policy, from)
			require.Equal(t, base.Class, profile.Class)

			// No value is raised, and the fields that the fit does not lower keep their value.
			require.LessOrEqual(t, profile.Policy.SessionsPerDisk(), from.SessionsPerDisk())
			require.LessOrEqual(t, profile.Policy.EffectiveNFCBufferCount(), from.EffectiveNFCBufferCount())
			require.LessOrEqual(t, profile.Policy.EffectiveNFCBufferSizeBytes(), from.EffectiveNFCBufferSizeBytes())
			require.Equal(t, from.Transports, profile.Policy.Transports)
			require.Equal(t, from.NFCRequestsInFlight, profile.Policy.NFCRequestsInFlight)
			require.Equal(t, from.NFCReadAheadKB, profile.Policy.NFCReadAheadKB)
			require.Equal(t, from.NFCReadAheadDepth, profile.Policy.NFCReadAheadDepth)

			// A fitted policy fits: the fit keeps it, with no note.
			again := fitCopyProfile(tc.props, tc.library, tc.instance, CopyProfile{Class: profile.Class, Policy: profile.Policy})
			require.Equal(t, profile.Policy, again.Policy)
			require.Nil(t, again.fit)
		})
	}
}

// TestFitCopyProfileFirstStep pins that the fit stops at the first step that fits: one session more, or one buffer
// more, does not fit.
func TestFitCopyProfileFirstStep(t *testing.T) {
	instance := copyPlanInstance(1<<30, 1<<30)
	fits := func(props api.VMwareProperties, library api.DiskLibrary, policy api.VMwareDiskPolicy) bool {
		cost := CopyCostOf(instance, CopyProfile{Policy: policy}, library)
		limit, limited := props.GetHostSessionLimit()
		budget, budgeted := props.GetHostNFCMemoryLimitBytes()
		return (!limited || cost.Sessions <= limit) && (!budgeted || cost.MemoryBytes <= budget)
	}

	sessions := api.VMwareProperties{NFCSessions: 4, NFCBufferSizeIn64KB: 32}
	profile, err := SelectVMCopyProfile(sessions, api.DISKLIBRARY_OPENVDDK, instance)
	require.NoError(t, err)
	larger := profile.Policy
	larger.NFCSessions++
	require.True(t, fits(sessions, api.DISKLIBRARY_OPENVDDK, profile.Policy))
	require.False(t, fits(sessions, api.DISKLIBRARY_OPENVDDK, larger))

	buffers := api.VMwareProperties{NFCBufferSizeIn64KB: 32, NFCBufferCount: 8}
	profile, err = SelectVMCopyProfile(buffers, api.DISKLIBRARY_VMWARE, instance)
	require.NoError(t, err)
	larger = profile.Policy
	larger.NFCBufferCount++
	require.True(t, fits(buffers, api.DISKLIBRARY_VMWARE, profile.Policy))
	require.False(t, fits(buffers, api.DISKLIBRARY_VMWARE, larger))
}
