package api

import (
	"encoding/json"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestVMwareDiskPolicyTransports(t *testing.T) {
	defaults := DefaultDiskTransports()
	require.Equal(t, []string{"nbdssl"}, defaults)
	defaults[0] = "nbd"
	require.Equal(t, []string{"nbdssl"}, DefaultDiskTransports())

	for _, library := range []DiskLibrary{DISKLIBRARY_OPENVDDK, DISKLIBRARY_VMWARE} {
		t.Run(string(library), func(t *testing.T) {
			// OpenVDDK fills its default sessions; the VMware library has no NFC default.
			sessions := 0
			if library == DISKLIBRARY_OPENVDDK {
				sessions = DefaultOpenVDDKNFCSessions
			}

			var legacy VMwareDiskPolicy
			got, err := legacy.Resolve(library)
			require.NoError(t, err)
			require.Equal(t, VMwareDiskPolicy{Transports: []string{"nbdssl"}, NFCSessions: sessions}, got)
			require.Nil(t, legacy.Transports)

			for _, transports := range [][]string{{"nbdssl"}, {"nbdssl", "nbd"}, {"nbd"}} {
				policy := VMwareDiskPolicy{Transports: transports}
				got, err := policy.Resolve(library)
				require.NoError(t, err)
				want := policy
				want.NFCSessions = sessions
				require.Equal(t, want, got)
				got.Transports[0] = "changed"
				require.NotEqual(t, "changed", policy.Transports[0])
			}

			for _, transports := range [][]string{
				{},
				{""},
				{"NBDSSL"},
				{"nbd "},
				{"san"},
				{"nbdssl,nbd"},
				{"nbdssl:nbd"},
				{"nbd", "nbdssl"},
				{"nbdssl", " nbd"},
				{"nbdssl", ""},
				{"nbdssl", "nbdssl"},
				{"nbd", "nbd"},
				{"nbdssl", "nbd", "nbd"},
			} {
				policy := VMwareDiskPolicy{Transports: transports, NFCSessions: -1}
				got, err := policy.Resolve(library)
				require.EqualError(t, err, `transports must be ["nbdssl"], ["nbdssl","nbd"] or ["nbd"]`, "Transports %q", transports)
				require.Equal(t, VMwareDiskPolicy{}, got)
			}
		})
	}
}

func TestVMwareDiskPolicyNFC(t *testing.T) {
	for _, tc := range []struct {
		name     string
		max      int
		openOnly bool
		set      func(*VMwareDiskPolicy, int)
	}{
		{"nfc_sessions", 16, true, func(p *VMwareDiskPolicy, n int) { p.NFCSessions = n }},
		{"nfc_requests_in_flight", 64, true, func(p *VMwareDiskPolicy, n int) { p.NFCRequestsInFlight = n }},
		{"nfc_buffer_size_64kb", 32, false, func(p *VMwareDiskPolicy, n int) { p.NFCBufferSizeIn64KB = n }},
		{"nfc_buffer_count", 16, false, func(p *VMwareDiskPolicy, n int) { p.NFCBufferCount = n }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, library := range []DiskLibrary{DISKLIBRARY_OPENVDDK, DISKLIBRARY_VMWARE} {
				for _, value := range []int{-1, 0, 1, tc.max, tc.max + 1} {
					policy := VMwareDiskPolicy{Transports: []string{"nbd"}}
					tc.set(&policy, value)
					got, err := policy.Resolve(library)

					switch {
					case value < 0 || value > tc.max:
						require.EqualError(t, err, fmt.Sprintf("%s must be 0 or between 1 and %d", tc.name, tc.max))
					case tc.openOnly && value != 0 && library == DISKLIBRARY_VMWARE:
						require.EqualError(t, err, tc.name+` requires disk library "openvddk" (got "vmware")`)
					default:
						// An OpenVDDK policy without nfc_sessions gets the OpenVDDK default.
						want := policy
						if library == DISKLIBRARY_OPENVDDK && want.NFCSessions == 0 {
							want.NFCSessions = DefaultOpenVDDKNFCSessions
						}

						require.NoError(t, err)
						require.Equal(t, want, got)
						continue
					}

					require.Equal(t, VMwareDiskPolicy{}, got)
				}
			}
		})
	}
}

func TestVMwarePropertiesDiskPolicy(t *testing.T) {
	p := VMwareProperties{
		DiskLibrary:         DISKLIBRARY_VMWARE,
		Transports:          []string{"nbdssl", "nbd"},
		NFCSessions:         2,
		NFCRequestsInFlight: 3,
		NFCBufferSizeIn64KB: 4,
		NFCBufferCount:      5,
	}

	got, err := p.DiskPolicy(DISKLIBRARY_OPENVDDK)
	require.NoError(t, err)
	require.Equal(t, VMwareDiskPolicy{
		Transports:          []string{"nbdssl", "nbd"},
		NFCSessions:         2,
		NFCRequestsInFlight: 3,
		NFCBufferSizeIn64KB: 4,
		NFCBufferCount:      5,
	}, got)
	got.Transports[0] = "changed"
	require.Equal(t, "nbdssl", p.Transports[0])

	p.NFCRequestsInFlight = 65
	got, err = p.DiskPolicy(DISKLIBRARY_VMWARE)
	require.EqualError(t, err, `nfc_sessions requires disk library "openvddk" (got "vmware")`)
	require.Equal(t, VMwareDiskPolicy{}, got)

	p.Transports = []string{}
	got, err = p.DiskPolicy("unknown")
	require.EqualError(t, err, `Invalid disk library "unknown", expected "openvddk" or "vmware"`)
	require.Equal(t, VMwareDiskPolicy{}, got)
}

func TestDiskLibraryValidate(t *testing.T) {
	tests := []struct {
		value     DiskLibrary
		assertErr require.ErrorAssertionFunc
	}{
		{value: DISKLIBRARY_OPENVDDK, assertErr: require.NoError},
		{value: DISKLIBRARY_VMWARE, assertErr: require.NoError},
		{value: "", assertErr: require.Error},
		{value: "VMware", assertErr: require.Error},
	}

	for _, tc := range tests {
		t.Run(string(tc.value), func(t *testing.T) {
			tc.assertErr(t, tc.value.Validate())
		})
	}
}

func TestVMwarePropertiesGetHostSessionLimit(t *testing.T) {
	tests := []struct {
		name        string
		value       int
		wantLimit   int
		wantLimited bool
	}{
		{name: "not set uses the default", value: 0, wantLimit: 16, wantLimited: true},
		{name: "own value", value: 4, wantLimit: 4, wantLimited: true},
		{name: "above the default", value: 40, wantLimit: 40, wantLimited: true},
		{name: "no host limit", value: -1, wantLimit: 0, wantLimited: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			limit, limited := VMwareProperties{HostSessionLimit: tc.value}.GetHostSessionLimit()
			require.Equal(t, tc.wantLimit, limit)
			require.Equal(t, tc.wantLimited, limited)
		})
	}
}

func TestVMwareDiskPolicyResolve(t *testing.T) {
	bufferLimit := "nfc_buffer_size_64kb x nfc_buffer_count must be at most 16 MiB per NFC session, because the ESXi host refuses a larger disk open (a value that is not set counts as its default)"
	readAheadLimit := "nfc_read_ahead_kb x nfc_read_ahead_depth must be at most 128 MiB per disk (a value that is not set counts as its default)"
	tests := []struct {
		name    string
		policy  VMwareDiskPolicy
		library DiskLibrary
		want    []string
		err     string
	}{
		{name: "default", library: DISKLIBRARY_OPENVDDK, want: []string{"nbdssl"}},
		{name: "nbdssl", policy: VMwareDiskPolicy{Transports: []string{"nbdssl"}}, library: DISKLIBRARY_VMWARE, want: []string{"nbdssl"}},
		{name: "nbdssl then nbd", policy: VMwareDiskPolicy{Transports: []string{"nbdssl", "nbd"}}, library: DISKLIBRARY_OPENVDDK, want: []string{"nbdssl", "nbd"}},
		{name: "nbd", policy: VMwareDiskPolicy{Transports: []string{"nbd"}}, library: DISKLIBRARY_OPENVDDK, want: []string{"nbd"}},
		{name: "empty", policy: VMwareDiskPolicy{Transports: []string{}}, library: DISKLIBRARY_OPENVDDK, err: invalidTransports},
		{name: "reversed", policy: VMwareDiskPolicy{Transports: []string{"nbd", "nbdssl"}}, library: DISKLIBRARY_OPENVDDK, err: invalidTransports},
		{name: "duplicate", policy: VMwareDiskPolicy{Transports: []string{"nbdssl", "nbdssl"}}, library: DISKLIBRARY_OPENVDDK, err: invalidTransports},
		{name: "file", policy: VMwareDiskPolicy{Transports: []string{"file", "nbdssl"}}, library: DISKLIBRARY_OPENVDDK, err: invalidTransports},
		{name: "space", policy: VMwareDiskPolicy{Transports: []string{" nbdssl"}}, library: DISKLIBRARY_OPENVDDK, err: invalidTransports},
		{name: "case", policy: VMwareDiskPolicy{Transports: []string{"NBDSSL"}}, library: DISKLIBRARY_OPENVDDK, err: invalidTransports},
		{name: "bad library", library: "", err: `Invalid disk library "", expected "openvddk" or "vmware"`},
		{name: "sessions max", policy: VMwareDiskPolicy{NFCSessions: 16}, library: DISKLIBRARY_OPENVDDK, want: []string{"nbdssl"}},
		{name: "sessions too high", policy: VMwareDiskPolicy{NFCSessions: 17}, library: DISKLIBRARY_OPENVDDK, err: "nfc_sessions must be 0 or between 1 and 16"},
		{name: "sessions negative", policy: VMwareDiskPolicy{NFCSessions: -1}, library: DISKLIBRARY_OPENVDDK, err: "nfc_sessions must be 0 or between 1 and 16"},
		{name: "sessions with vmware", policy: VMwareDiskPolicy{NFCSessions: 1}, library: DISKLIBRARY_VMWARE, err: `nfc_sessions requires disk library "openvddk" (got "vmware")`},
		{name: "in flight max", policy: VMwareDiskPolicy{NFCRequestsInFlight: 64}, library: DISKLIBRARY_OPENVDDK, want: []string{"nbdssl"}},
		{name: "in flight too high", policy: VMwareDiskPolicy{NFCRequestsInFlight: 65}, library: DISKLIBRARY_OPENVDDK, err: "nfc_requests_in_flight must be 0 or between 1 and 64"},
		{name: "in flight with vmware", policy: VMwareDiskPolicy{NFCRequestsInFlight: 1}, library: DISKLIBRARY_VMWARE, err: `nfc_requests_in_flight requires disk library "openvddk" (got "vmware")`},
		{name: "range before library", policy: VMwareDiskPolicy{NFCSessions: 17}, library: DISKLIBRARY_VMWARE, err: "nfc_sessions must be 0 or between 1 and 16"},
		{name: "buffer size with vmware", policy: VMwareDiskPolicy{NFCBufferSizeIn64KB: 32}, library: DISKLIBRARY_VMWARE, want: []string{"nbdssl"}},
		{name: "buffer size too high", policy: VMwareDiskPolicy{NFCBufferSizeIn64KB: 33}, library: DISKLIBRARY_VMWARE, err: "nfc_buffer_size_64kb must be 0 or between 1 and 32"},
		{name: "buffer count max", policy: VMwareDiskPolicy{NFCBufferCount: 16}, library: DISKLIBRARY_VMWARE, want: []string{"nbdssl"}},
		{name: "buffer count too high", policy: VMwareDiskPolicy{NFCBufferCount: 17}, library: DISKLIBRARY_VMWARE, err: "nfc_buffer_count must be 0 or between 1 and 16"},
		{name: "buffers 16 MiB", policy: VMwareDiskPolicy{NFCBufferSizeIn64KB: 32, NFCBufferCount: 8}, library: DISKLIBRARY_VMWARE, want: []string{"nbdssl"}},
		{name: "buffers over 16 MiB", policy: VMwareDiskPolicy{NFCBufferSizeIn64KB: 32, NFCBufferCount: 9}, library: DISKLIBRARY_VMWARE, err: bufferLimit},
		{name: "buffers 2 MiB x 16", policy: VMwareDiskPolicy{NFCBufferSizeIn64KB: 32, NFCBufferCount: 16}, library: DISKLIBRARY_OPENVDDK, err: bufferLimit},
		{name: "read-ahead off", policy: VMwareDiskPolicy{NFCReadAheadKB: -1}, library: DISKLIBRARY_OPENVDDK, want: []string{"nbdssl"}},
		{name: "read-ahead too high", policy: VMwareDiskPolicy{NFCReadAheadKB: 65537}, library: DISKLIBRARY_OPENVDDK, err: "nfc_read_ahead_kb must be -1, 0 or between 1 and 65536"},
		{name: "read-ahead below off", policy: VMwareDiskPolicy{NFCReadAheadKB: -2}, library: DISKLIBRARY_OPENVDDK, err: "nfc_read_ahead_kb must be -1, 0 or between 1 and 65536"},
		{name: "read-ahead off with vmware", policy: VMwareDiskPolicy{NFCReadAheadKB: -1}, library: DISKLIBRARY_VMWARE, err: `nfc_read_ahead_kb requires disk library "openvddk" (got "vmware")`},
		{name: "depth too high with read-ahead off", policy: VMwareDiskPolicy{NFCReadAheadKB: -1, NFCReadAheadDepth: 65}, library: DISKLIBRARY_OPENVDDK, err: "nfc_read_ahead_depth must be 0 or between 1 and 64"},
		{name: "depth with vmware", policy: VMwareDiskPolicy{NFCReadAheadDepth: 8}, library: DISKLIBRARY_VMWARE, err: `nfc_read_ahead_depth requires disk library "openvddk" (got "vmware")`},
		{name: "depth with read-ahead off", policy: VMwareDiskPolicy{NFCReadAheadKB: -1, NFCReadAheadDepth: 64}, library: DISKLIBRARY_OPENVDDK, want: []string{"nbdssl"}},
		{name: "read-ahead 128 MiB", policy: VMwareDiskPolicy{NFCReadAheadKB: 16384}, library: DISKLIBRARY_OPENVDDK, want: []string{"nbdssl"}},
		{name: "read-ahead over 128 MiB", policy: VMwareDiskPolicy{NFCReadAheadKB: 16385}, library: DISKLIBRARY_OPENVDDK, err: readAheadLimit},
		{name: "depth 64 with default size", policy: VMwareDiskPolicy{NFCReadAheadDepth: 64}, library: DISKLIBRARY_OPENVDDK, want: []string{"nbdssl"}},
		{name: "read-ahead max size depth 2", policy: VMwareDiskPolicy{NFCReadAheadKB: 65536, NFCReadAheadDepth: 2}, library: DISKLIBRARY_OPENVDDK, want: []string{"nbdssl"}},
		{name: "read-ahead max size default depth", policy: VMwareDiskPolicy{NFCReadAheadKB: 65536}, library: DISKLIBRARY_OPENVDDK, err: readAheadLimit},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.policy.Resolve(tc.library)
			if tc.err != "" {
				require.EqualError(t, err, tc.err)
				require.Equal(t, VMwareDiskPolicy{}, got)
				return
			}

			wantSessions := tc.policy.NFCSessions
			if tc.library == DISKLIBRARY_OPENVDDK && wantSessions == 0 {
				wantSessions = DefaultOpenVDDKNFCSessions
			}

			require.NoError(t, err)
			require.Equal(t, tc.want, got.Transports)
			require.Equal(t, wantSessions, got.NFCSessions)
			require.Equal(t, tc.policy.NFCBufferCount, got.NFCBufferCount)
			require.Equal(t, tc.policy.NFCReadAheadKB, got.NFCReadAheadKB)
			require.Equal(t, tc.policy.NFCReadAheadDepth, got.NFCReadAheadDepth)
		})
	}

	// The result does not share the caller's slice.
	in := VMwareDiskPolicy{Transports: []string{"nbdssl", "nbd"}}
	got, err := in.Resolve(DISKLIBRARY_OPENVDDK)
	require.NoError(t, err)
	got.Transports[0] = "x"
	require.Equal(t, "nbdssl", in.Transports[0])

	// DiskPolicy copies the seven fields.
	p := VMwareProperties{Transports: []string{"nbd"}, NFCSessions: 2, NFCRequestsInFlight: 3, NFCBufferSizeIn64KB: 4, NFCBufferCount: 5, NFCReadAheadKB: -1, NFCReadAheadDepth: 6}
	got, err = p.DiskPolicy(DISKLIBRARY_OPENVDDK)
	require.NoError(t, err)
	require.Equal(t, VMwareDiskPolicy{Transports: []string{"nbd"}, NFCSessions: 2, NFCRequestsInFlight: 3, NFCBufferSizeIn64KB: 4, NFCBufferCount: 5, NFCReadAheadKB: -1, NFCReadAheadDepth: 6}, got)
}

func TestVMwareDiskDefaults(t *testing.T) {
	for library, defaults := range vmwareDiskDefaults {
		_, err := defaults.Resolve(library)
		require.NoError(t, err, library)
	}

	// Resolve is idempotent: the worker's builder resolves a resolved policy again.
	full := VMwareDiskPolicy{Transports: []string{"nbdssl", "nbd"}, NFCSessions: 4, NFCRequestsInFlight: 8, NFCBufferSizeIn64KB: 16, NFCBufferCount: 2, NFCReadAheadKB: -1, NFCReadAheadDepth: 16}
	for _, p := range []VMwareDiskPolicy{{}, full} {
		once, err := p.Resolve(DISKLIBRARY_OPENVDDK)
		require.NoError(t, err)
		twice, err := once.Resolve(DISKLIBRARY_OPENVDDK)
		require.NoError(t, err)
		require.Equal(t, once, twice)
	}

	// A table value fills an unset field and keeps an explicit one.
	saved := vmwareDiskDefaults[DISKLIBRARY_OPENVDDK]
	t.Cleanup(func() { vmwareDiskDefaults[DISKLIBRARY_OPENVDDK] = saved })
	vmwareDiskDefaults[DISKLIBRARY_OPENVDDK] = VMwareDiskPolicy{NFCSessions: 4, NFCBufferSizeIn64KB: 16, NFCReadAheadKB: -1}
	got, err := VMwareDiskPolicy{}.Resolve(DISKLIBRARY_OPENVDDK)
	require.NoError(t, err)
	require.Equal(t, VMwareDiskPolicy{Transports: []string{"nbdssl"}, NFCSessions: 4, NFCBufferSizeIn64KB: 16, NFCReadAheadKB: -1}, got)
	require.Equal(t, 4, got.SessionsPerDisk())
	got, err = VMwareDiskPolicy{NFCSessions: 2}.Resolve(DISKLIBRARY_OPENVDDK)
	require.NoError(t, err)
	require.Equal(t, VMwareDiskPolicy{Transports: []string{"nbdssl"}, NFCSessions: 2, NFCBufferSizeIn64KB: 16, NFCReadAheadKB: -1}, got)
}

func TestVMwareDiskPolicyBuffers(t *testing.T) {
	tests := []struct {
		policy  VMwareDiskPolicy
		size    int64
		count   int
		session int64
	}{
		{policy: VMwareDiskPolicy{}, size: 64 << 10, count: 4, session: 256 << 10},
		{policy: VMwareDiskPolicy{NFCBufferSizeIn64KB: 16, NFCBufferCount: 2}, size: 1 << 20, count: 2, session: 2 << 20},
		{policy: VMwareDiskPolicy{NFCBufferSizeIn64KB: 32}, size: 2 << 20, count: 4, session: 8 << 20},
	}

	for _, tc := range tests {
		require.Equal(t, tc.size, tc.policy.EffectiveNFCBufferSizeBytes())
		require.Equal(t, tc.count, tc.policy.EffectiveNFCBufferCount())
		require.Equal(t, tc.session, tc.policy.BufferBytesPerSession())
	}
}

func TestVMwareDiskPolicySessionsPerDisk(t *testing.T) {
	require.Equal(t, 1, VMwareDiskPolicy{}.SessionsPerDisk())
	require.Equal(t, DefaultNFCSessions, VMwareDiskPolicy{}.SessionsPerDisk())
	require.Equal(t, 4, VMwareDiskPolicy{NFCSessions: 4}.SessionsPerDisk())

	// The resolved policy of a source without the setting gives the library default.
	policy, err := VMwareProperties{}.DiskPolicy(DISKLIBRARY_VMWARE)
	require.NoError(t, err)
	require.Equal(t, 1, policy.SessionsPerDisk())
	policy, err = VMwareProperties{NFCSessions: 3}.DiskPolicy(DISKLIBRARY_OPENVDDK)
	require.NoError(t, err)
	require.Equal(t, 3, policy.SessionsPerDisk())
}

// withOpenVDDKDefaultSessions sets the OpenVDDK default sessions per disk for one test, so that the lowering of the
// default in DiskPolicy is tested whatever value DefaultOpenVDDKNFCSessions ships with.
func withOpenVDDKDefaultSessions(t *testing.T, sessions int) {
	t.Helper()

	saved := vmwareDiskDefaults[DISKLIBRARY_OPENVDDK]
	t.Cleanup(func() { vmwareDiskDefaults[DISKLIBRARY_OPENVDDK] = saved })
	vmwareDiskDefaults[DISKLIBRARY_OPENVDDK] = VMwareDiskPolicy{NFCSessions: sessions}
}

func TestVMwarePropertiesDiskPolicyShippedDefault(t *testing.T) {
	require.Equal(t, DefaultOpenVDDKNFCSessions, vmwareDiskDefaults[DISKLIBRARY_OPENVDDK].NFCSessions)

	// At the default limits the session limit allows 8 sessions per disk for two disks; the memory budget alone would
	// allow 96 sessions per disk of 256 KiB.
	policy, err := VMwareProperties{}.DiskPolicy(DISKLIBRARY_OPENVDDK)
	require.NoError(t, err)
	require.Equal(t, min(DefaultOpenVDDKNFCSessions, 8), policy.SessionsPerDisk())
}

func TestVMwarePropertiesDiskPolicyDefaultSessions(t *testing.T) {
	// The table is written for a default of 4 sessions per disk.
	withOpenVDDKDefaultSessions(t, 4)

	tests := []struct {
		name    string
		props   VMwareProperties
		library DiskLibrary
		want    int
	}{
		// The session limit: at most limit / MaxParallelDisks sessions per disk, never below one.
		{name: "default limits", want: 4},
		{name: "session limit 16", props: VMwareProperties{HostSessionLimit: 16}, want: 4},
		{name: "session limit 8", props: VMwareProperties{HostSessionLimit: 8}, want: 4},
		{name: "session limit 7", props: VMwareProperties{HostSessionLimit: 7}, want: 3},
		{name: "session limit 6", props: VMwareProperties{HostSessionLimit: 6}, want: 3},
		{name: "session limit 3", props: VMwareProperties{HostSessionLimit: 3}, want: 1},
		{name: "session limit 2", props: VMwareProperties{HostSessionLimit: 2}, want: 1},
		{name: "session limit 1", props: VMwareProperties{HostSessionLimit: 1}, want: 1},
		{name: "no session limit", props: VMwareProperties{HostSessionLimit: -1}, want: 4},

		// The memory budget: at most (budget / MaxParallelDisks) / session memory sessions per disk, never below one.
		{name: "2 MiB buffers at 48 MiB", props: VMwareProperties{NFCBufferSizeIn64KB: 32, NFCBufferCount: 1}, want: 4},
		{name: "4 MiB buffers at 48 MiB", props: VMwareProperties{NFCBufferSizeIn64KB: 32, NFCBufferCount: 2}, want: 4},
		{name: "8 MiB buffers at 48 MiB", props: VMwareProperties{NFCBufferSizeIn64KB: 32, NFCBufferCount: 4}, want: 3},
		{name: "8 MiB buffers with the count unset at 48 MiB", props: VMwareProperties{NFCBufferSizeIn64KB: 32}, want: 3},
		{name: "16 MiB buffers at 48 MiB", props: VMwareProperties{NFCBufferSizeIn64KB: 32, NFCBufferCount: 8}, want: 1},
		{name: "8 MiB buffers at 96 MiB", props: VMwareProperties{NFCBufferSizeIn64KB: 32, NFCBufferCount: 4, HostNFCMemoryLimitMiB: 96}, want: 4},
		{name: "8 MiB buffers at 40 MiB", props: VMwareProperties{NFCBufferSizeIn64KB: 32, NFCBufferCount: 4, HostNFCMemoryLimitMiB: 40}, want: 2},
		{name: "default buffers at 1 MiB", props: VMwareProperties{HostNFCMemoryLimitMiB: 1}, want: 2},
		{name: "default buffers at 2 MiB", props: VMwareProperties{HostNFCMemoryLimitMiB: 2}, want: 4},
		{name: "16 MiB buffers at 8 MiB stays at one", props: VMwareProperties{NFCBufferSizeIn64KB: 32, NFCBufferCount: 8, HostNFCMemoryLimitMiB: 8}, want: 1},
		{name: "8 MiB buffers without a memory budget", props: VMwareProperties{NFCBufferSizeIn64KB: 32, NFCBufferCount: 4, HostNFCMemoryLimitMiB: -1}, want: 4},

		// Both limits: the lower result.
		{name: "session limit 6 and 8 MiB buffers at 40 MiB", props: VMwareProperties{HostSessionLimit: 6, NFCBufferSizeIn64KB: 32, NFCBufferCount: 4, HostNFCMemoryLimitMiB: 40}, want: 2},
		{name: "session limit 4 and 8 MiB buffers at 96 MiB", props: VMwareProperties{HostSessionLimit: 4, NFCBufferSizeIn64KB: 32, NFCBufferCount: 4, HostNFCMemoryLimitMiB: 96}, want: 2},
		{name: "no limits", props: VMwareProperties{HostSessionLimit: -1, HostNFCMemoryLimitMiB: -1, NFCBufferSizeIn64KB: 32, NFCBufferCount: 8}, want: 4},

		// An explicit value is never changed, also above the limits.
		{name: "explicit 1", props: VMwareProperties{NFCSessions: 1}, want: 1},
		{name: "explicit 16 at session limit 4", props: VMwareProperties{NFCSessions: 16, HostSessionLimit: 4}, want: 16},
		{name: "explicit 8 with 16 MiB buffers at 48 MiB", props: VMwareProperties{NFCSessions: 8, NFCBufferSizeIn64KB: 32, NFCBufferCount: 8}, want: 8},

		// The VMware library always holds one session per disk.
		{name: "vmware library", library: DISKLIBRARY_VMWARE, want: 1},
		{name: "vmware library at session limit 1", props: VMwareProperties{HostSessionLimit: 1}, library: DISKLIBRARY_VMWARE, want: 1},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			library := tc.library
			if library == "" {
				library = DISKLIBRARY_OPENVDDK
			}

			raw := tc.props.NFCSessions
			policy, err := tc.props.DiskPolicy(library)
			require.NoError(t, err)
			require.Equal(t, tc.want, policy.SessionsPerDisk())

			// DiskPolicy does not write the default into the source, and the worker's builder resolves the result
			// again without a change.
			require.Equal(t, raw, tc.props.NFCSessions)
			again, err := policy.Resolve(library)
			require.NoError(t, err)
			require.Equal(t, policy, again)
		})
	}
}

func TestVMwarePropertiesGetHostNFCMemoryLimitBytes(t *testing.T) {
	tests := []struct {
		name         string
		value        int
		wantBytes    int64
		wantBudgeted bool
	}{
		{name: "not set uses the default", value: 0, wantBytes: 48 << 20, wantBudgeted: true},
		{name: "own value", value: 96, wantBytes: 96 << 20, wantBudgeted: true},
		{name: "one MiB", value: 1, wantBytes: 1 << 20, wantBudgeted: true},
		{name: "the configuration maximum", value: MaxHostNFCMemoryLimitMiB, wantBytes: 4096 << 20, wantBudgeted: true},
		{name: "no memory budget", value: -1, wantBytes: 0, wantBudgeted: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			budget, budgeted := VMwareProperties{HostNFCMemoryLimitMiB: tc.value}.GetHostNFCMemoryLimitBytes()
			require.Equal(t, tc.wantBytes, budget)
			require.Equal(t, tc.wantBudgeted, budgeted)
		})
	}

	// Either cap turns the host admission on. Only both at -1 turn it off.
	for _, tc := range []struct {
		sessions int
		memory   int
		want     bool
	}{
		{sessions: 0, memory: 0, want: true},
		{sessions: -1, memory: 0, want: true},
		{sessions: 0, memory: -1, want: true},
		{sessions: 8, memory: 96, want: true},
		{sessions: -1, memory: -1, want: false},
	} {
		require.Equal(t, tc.want, VMwareProperties{HostSessionLimit: tc.sessions, HostNFCMemoryLimitMiB: tc.memory}.HostAdmissionLimited(), "host_session_limit %d, host_nfc_memory_limit_mib %d", tc.sessions, tc.memory)
	}
}

func TestVMwarePropertiesHostNFCMemoryLimitJSON(t *testing.T) {
	data, err := json.Marshal(VMwareProperties{})
	require.NoError(t, err)
	require.NotContains(t, string(data), "host_nfc_memory_limit_mib")

	var props VMwareProperties
	require.NoError(t, json.Unmarshal([]byte(`{"host_nfc_memory_limit_mib": 96}`), &props))
	require.Equal(t, 96, props.HostNFCMemoryLimitMiB)
}

func TestVMwareDiskPolicySessionMemory(t *testing.T) {
	// Without a measured value a session is charged its buffer product, with the host default for an unset field.
	tests := []struct {
		policy VMwareDiskPolicy
		want   int64
	}{
		{policy: VMwareDiskPolicy{}, want: 256 << 10},
		{policy: VMwareDiskPolicy{NFCBufferCount: 4}, want: 256 << 10},
		{policy: VMwareDiskPolicy{NFCBufferSizeIn64KB: 1}, want: 256 << 10},
		{policy: VMwareDiskPolicy{NFCBufferSizeIn64KB: 32, NFCBufferCount: 1}, want: 2 << 20},
		{policy: VMwareDiskPolicy{NFCBufferSizeIn64KB: 32}, want: 8 << 20},
		{policy: VMwareDiskPolicy{NFCBufferSizeIn64KB: 32, NFCBufferCount: 8}, want: 16 << 20},
		{policy: VMwareDiskPolicy{NFCBufferSizeIn64KB: 16, NFCBufferCount: 16}, want: 16 << 20},
	}

	for _, tc := range tests {
		require.Equal(t, tc.want, tc.policy.SessionMemoryBytes(), "%+v", tc.policy)
	}

	// A measured value replaces the product of its effective profile, also when the policy leaves a field unset.
	saved := measuredNFCSessionMemory
	t.Cleanup(func() { measuredNFCSessionMemory = saved })
	measuredNFCSessionMemory = map[nfcBufferProfile]int64{{size: 32, count: 4}: 4 << 20}
	require.Equal(t, int64(4<<20), VMwareDiskPolicy{NFCBufferSizeIn64KB: 32}.SessionMemoryBytes())
	require.Equal(t, int64(4<<20), VMwareDiskPolicy{NFCBufferSizeIn64KB: 32, NFCBufferCount: 4}.SessionMemoryBytes())
	require.Equal(t, int64(2<<20), VMwareDiskPolicy{NFCBufferSizeIn64KB: 32, NFCBufferCount: 1}.SessionMemoryBytes())

	// An unset buffer size and count use the host default (1 x 4) as the key of the table.
	measuredNFCSessionMemory = map[nfcBufferProfile]int64{{size: 1, count: 4}: 1 << 20}
	require.Equal(t, int64(1<<20), VMwareDiskPolicy{}.SessionMemoryBytes())
	require.Equal(t, int64(1<<20), VMwareDiskPolicy{NFCBufferCount: 4}.SessionMemoryBytes())
	require.Equal(t, int64(1<<20), VMwareDiskPolicy{NFCBufferSizeIn64KB: 1}.SessionMemoryBytes())
	measuredNFCSessionMemory = map[nfcBufferProfile]int64{{size: 32, count: 4}: 4 << 20}

	// A measured value also lowers the default sessions less than the product does.
	withOpenVDDKDefaultSessions(t, 4)
	policy, err := VMwareProperties{NFCBufferSizeIn64KB: 32}.DiskPolicy(DISKLIBRARY_OPENVDDK)
	require.NoError(t, err)
	require.Equal(t, 4, policy.SessionsPerDisk())
}

func TestVMwareDiskPolicyCopyMemory(t *testing.T) {
	require.Equal(t, 0, QuerySessionsPerDisk(DISKLIBRARY_OPENVDDK))
	require.Equal(t, 1, QuerySessionsPerDisk(DISKLIBRARY_VMWARE))
	require.Equal(t, 1, QuerySessionsPerDisk(""))

	policy := VMwareDiskPolicy{NFCBufferSizeIn64KB: 32, NFCBufferCount: 1}
	require.Equal(t, int64(8*2<<20), policy.CopyMemoryBytes(DISKLIBRARY_OPENVDDK, 2, 8))
	require.Equal(t, int64(4*2<<20), policy.CopyMemoryBytes(DISKLIBRARY_OPENVDDK, 1, 4))
	require.Equal(t, int64(4*2<<20), policy.CopyMemoryBytes(DISKLIBRARY_VMWARE, 2, 2))
	require.Equal(t, int64(2*2<<20), policy.CopyMemoryBytes(DISKLIBRARY_VMWARE, 1, 1))
	require.Zero(t, policy.CopyMemoryBytes(DISKLIBRARY_VMWARE, 0, 0))
}

// TestInheritedPassCompatibility checks that the default sessions never make a copy oversized that fits with one
// session per disk: whenever a copy with one session per disk fits both host limits on its own, the copy with the
// default sessions fits them too.
func TestInheritedPassCompatibility(t *testing.T) {
	profiles := []struct{ size, count int }{{0, 0}, {0, 4}, {1, 0}, {32, 1}, {32, 4}, {32, 8}, {16, 16}}
	for _, profile := range profiles {
		for _, disks := range []int{1, 2, 5} {
			parallel := min(disks, MaxParallelDisks)
			for _, sessionLimit := range []int{-1, 0, 1, 2, 3, 8} {
				for _, memoryLimit := range []int{-1, 0, 1, 15, 16, 31, 32, 48, 96} {
					props := VMwareProperties{NFCBufferSizeIn64KB: profile.size, NFCBufferCount: profile.count, HostSessionLimit: sessionLimit, HostNFCMemoryLimitMiB: memoryLimit}
					fits := func(sessionsPerDisk int, policy VMwareDiskPolicy) bool {
						sessions := sessionsPerDisk * parallel
						limit, limited := props.GetHostSessionLimit()
						budget, budgeted := props.GetHostNFCMemoryLimitBytes()
						return (!limited || sessions <= limit) && (!budgeted || policy.CopyMemoryBytes(DISKLIBRARY_OPENVDDK, parallel, sessions) <= budget)
					}

					policy, err := props.DiskPolicy(DISKLIBRARY_OPENVDDK)
					require.NoError(t, err)
					if fits(1, policy) {
						require.True(t, fits(policy.SessionsPerDisk(), policy), "%+v, %d disks: %d sessions per disk", profile, disks, policy.SessionsPerDisk())
					}
				}
			}
		}
	}
}
