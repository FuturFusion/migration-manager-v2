package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

type SourceType string

const (
	SOURCETYPE_VMWARE SourceType = "vmware"
	SOURCETYPE_NSX_T  SourceType = "nsx-t"
	SOURCETYPE_VROPS  SourceType = "vrops"
)

// DiskLibrary is the VixDiskLib implementation used to read VMware disks.
type DiskLibrary string

const (
	DISKLIBRARY_OPENVDDK DiskLibrary = "openvddk"
	DISKLIBRARY_VMWARE   DiskLibrary = "vmware"
)

// Validate checks that the disk library is a supported one.
func (d DiskLibrary) Validate() error {
	if d != DISKLIBRARY_OPENVDDK && d != DISKLIBRARY_VMWARE {
		return fmt.Errorf("Invalid disk library %q, expected %q or %q", d, DISKLIBRARY_OPENVDDK, DISKLIBRARY_VMWARE)
	}

	return nil
}

// DefaultHostSessionLimit is the number of NFC sessions that disk copies can hold open on one ESXi host when the source
// sets no limit of its own.
const DefaultHostSessionLimit = 16

const (
	// DefaultHostNFCMemoryLimitMiB is the NFC memory that disk copies can use on one ESXi host when the source sets no
	// budget of its own. It is the host default of ESXi 7.x and of a host upgraded to ESXi 8 (KB 392898), the smallest
	// default of a supported host.
	DefaultHostNFCMemoryLimitMiB = 48

	// MaxHostNFCMemoryLimitMiB is the largest host_nfc_memory_limit_mib value that the source validation accepts. It
	// only guards the configuration: the value must not exceed the NFC memory of the smallest ESXi host of the source.
	MaxHostNFCMemoryLimitMiB = 4096
)

// MaxParallelDisks is the number of disks of one VM that a worker copies at the same time.
const MaxParallelDisks = 2

// VMSourceTypes are the list of source types that manage VMs.
func VMSourceTypes() []SourceType {
	return []SourceType{SOURCETYPE_VMWARE}
}

// VROpsProperties defines the connection properties for VMware Aria Operations.
//
// swagger:model
type VROpsProperties struct {
	Endpoint                            string                     `json:"endpoint" yaml:"endpoint"`
	ServerCertificate                   []byte                     `json:"trusted_server_certificate,omitempty" yaml:"trusted_server_certificate,omitempty"`
	TrustedServerCertificateFingerprint string                     `json:"trusted_server_certificate_fingerprint,omitempty" yaml:"trusted_server_certificate_fingerprint,omitempty"`
	TrustedServerCACertificates         []string                   `json:"trusted_server_ca_certificates,omitempty" yaml:"trusted_server_ca_certificates,omitempty"`
	Username                            string                     `json:"username" yaml:"username"`
	Password                            string                     `json:"password" yaml:"password"`
	AuthSource                          string                     `json:"auth_source,omitempty" yaml:"auth_source,omitempty"`
	ConnectivityStatus                  ExternalConnectivityStatus `json:"connectivity_status" yaml:"connectivity_status"`
	ConnectionTimeout                   Duration                   `json:"connection_timeout" yaml:"connection_timeout"`
	SyncTimeout                         Duration                   `json:"sync_timeout" yaml:"sync_timeout"`
}

// SetDefaults sets default values for vROps properties.
func (p *VROpsProperties) SetDefaults() {
	if p.AuthSource == "" {
		p.AuthSource = "LOCAL"
	}

	if p.ConnectionTimeout == (Duration{}) {
		p.ConnectionTimeout = AsDuration(10 * time.Minute)
	}

	if p.SyncTimeout == (Duration{}) {
		p.SyncTimeout = AsDuration(10 * time.Minute)
	}
}

// NetworkSourceTypes are the list of source types that manage networks.
func NetworkSourceTypes() []SourceType {
	return []SourceType{SOURCETYPE_NSX_T}
}

// Source defines properties common to all sources.
//
// swagger:model
type Source struct {
	SourcePut

	// Whether the source record was undergoing a data sync when requested.
	// Example: true
	Syncing bool `json:"syncing" yaml:"syncing"`

	// SourceType defines the type of the source
	// Example: vmware
	SourceType SourceType `json:"source_type" yaml:"source_type"`
}

// SourcePut defines the configurable properties of Source.
//
// swagger:model
type SourcePut struct {
	// A human-friendly name for this source
	// Example: MySource
	Name string `json:"name" yaml:"name"`

	// Properties contains source type specific properties
	Properties json.RawMessage `json:"properties" yaml:"properties"`
}

// VMwareProperties defines the set of VMware specific properties of an endpoint that the migration manager can connect to.
type VMwareProperties struct {
	// Hostname or IP address of the source endpoint
	// Example: vsphere.local
	Endpoint string `json:"endpoint" yaml:"endpoint"`

	// Store the expected source's TLS certificate, in raw bytes. Useful in situations when TLS certificate validation fails, such as when using self-signed certificates.
	ServerCertificate []byte `json:"trusted_server_certificate,omitempty" yaml:"trusted_server_certificate,omitempty"`

	// If set and the fingerprint matches that of the ServerCertificate, enables use of that certificate when performing TLS handshake.
	// Example: b51b3046a03164a2ca279222744b12fe0878a8c12311c88fad427f4e03eca42d
	TrustedServerCertificateFingerprint string `json:"trusted_server_certificate_fingerprint,omitempty" yaml:"trusted_server_certificate_fingerprint,omitempty"`

	// PEM encoded CA certificates to trust in addition to the system ones. Useful when the source uses a certificate issued by an internal CA.
	TrustedServerCACertificates []string `json:"trusted_server_ca_certificates,omitempty" yaml:"trusted_server_ca_certificates,omitempty"`

	// Username to authenticate against the endpoint
	// Example: admin
	Username string `json:"username" yaml:"username"`

	// Password to authenticate against the endpoint
	// Example: password
	Password string `json:"password" yaml:"password"`

	// Connectivity status of this source
	ConnectivityStatus ExternalConnectivityStatus `json:"connectivity_status" yaml:"connectivity_status"`

	// Maximum number of concurrent imports that can occur
	// Example: 10
	ImportLimit int `json:"import_limit,omitempty" yaml:"import_limit,omitempty"`

	// Timeout for establishing connections to the source.
	// Example: 10m
	ConnectionTimeout Duration `json:"connection_timeout" yaml:"connection_timeout"`

	// Timeout for importing individual virtual machines from the source.
	// Example: 10s
	SyncTimeout Duration `json:"sync_timeout" yaml:"sync_timeout"`

	// Number of VMs that will be concurrently fetched from the source.
	// Example: 1
	SyncLimit int `json:"sync_limit" yaml:"sync_limit"`

	// Datacenters to search for VMs, networks, and datastores. Defaults to all datacenters.
	Datacenters []string `json:"datacenters" yaml:"datacenters"`

	// Disk library used to read VMware disks: openvddk (built in, default) or vmware (needs the VMware SDK artifact).
	// Example: openvddk
	DiskLibrary DiskLibrary `json:"disk_library,omitempty" yaml:"disk_library,omitempty"`

	// Transports the disk library may use, in order: ["nbdssl"] (default), ["nbdssl","nbd"] or ["nbd"]. NBD is not encrypted.
	// Example: ["nbdssl"]
	Transports []string `json:"transports,omitempty" yaml:"transports,omitempty"`

	// NFC sessions per disk (OpenVDDK only, 1-16). 0 uses the default: 4 for OpenVDDK, lowered where possible so that a
	// copy of two disks fits host_session_limit and host_nfc_memory_limit_mib; the VMware library always holds 1.
	// Example: 0
	NFCSessions int `json:"nfc_sessions,omitempty" yaml:"nfc_sessions,omitempty"`

	// NFC requests in flight per session (OpenVDDK only, 1-64). 0 leaves the library default.
	// Example: 0
	NFCRequestsInFlight int `json:"nfc_requests_in_flight,omitempty" yaml:"nfc_requests_in_flight,omitempty"`

	// NFC buffer size in 64 KiB units (1-32). 0 leaves the host default.
	// Example: 0
	NFCBufferSizeIn64KB int `json:"nfc_buffer_size_64kb,omitempty" yaml:"nfc_buffer_size_64kb,omitempty"`

	// NFC buffers per session (1-16). 0 leaves the host default.
	// Example: 0
	NFCBufferCount int `json:"nfc_buffer_count,omitempty" yaml:"nfc_buffer_count,omitempty"`

	// NFC read-ahead block size per disk in KiB (OpenVDDK only, 1-65536). 0 uses the default, -1 turns read-ahead off.
	// Example: 0
	NFCReadAheadKB int `json:"nfc_read_ahead_kb,omitempty" yaml:"nfc_read_ahead_kb,omitempty"`

	// NFC read-ahead depth in blocks per disk (OpenVDDK only, 1-64). 0 uses the default.
	// Example: 0
	NFCReadAheadDepth int `json:"nfc_read_ahead_depth,omitempty" yaml:"nfc_read_ahead_depth,omitempty"`

	// Maximum number of NFC data sessions that disk copies hold open on one ESXi host of this source. 0 uses the default (16), -1 disables the session limit (host_nfc_memory_limit_mib still applies). The allocation query sessions of the VMware library count only in host_nfc_memory_limit_mib.
	// Example: 16
	HostSessionLimit int `json:"host_session_limit,omitempty" yaml:"host_session_limit,omitempty"`

	// NFC memory in MiB that disk copies can use on one ESXi host of this source (1-4096). 0 uses the default (48), -1
	// disables the memory budget. Use 48 for ESXi 7.x and for hosts upgraded to ESXi 8, 96 only for a fresh ESXi 8.0
	// or later install, and never more than the smallest host of the source.
	// Example: 48
	HostNFCMemoryLimitMiB int `json:"host_nfc_memory_limit_mib,omitempty" yaml:"host_nfc_memory_limit_mib,omitempty"`
}

// GetHostSessionLimit returns the NFC session limit per ESXi host, and false if the source has no host limit.
func (s VMwareProperties) GetHostSessionLimit() (int, bool) {
	if s.HostSessionLimit < 0 {
		return 0, false
	}

	if s.HostSessionLimit == 0 {
		return DefaultHostSessionLimit, true
	}

	return s.HostSessionLimit, true
}

// GetHostNFCMemoryLimitBytes returns the NFC memory budget per ESXi host in bytes, and false if the source has no
// memory budget.
func (s VMwareProperties) GetHostNFCMemoryLimitBytes() (int64, bool) {
	if s.HostNFCMemoryLimitMiB < 0 {
		return 0, false
	}

	if s.HostNFCMemoryLimitMiB == 0 {
		return int64(DefaultHostNFCMemoryLimitMiB) << 20, true
	}

	return int64(s.HostNFCMemoryLimitMiB) << 20, true
}

// HostAdmissionLimited reports whether a disk copy of the source is checked against its ESXi host: when the session
// limit or the memory budget applies. With both set to -1 there is no host admission and no host read.
func (s VMwareProperties) HostAdmissionLimited() bool {
	_, sessions := s.GetHostSessionLimit()
	_, memory := s.GetHostNFCMemoryLimitBytes()
	return sessions || memory
}

// VMwareDiskPolicy is how the worker reads the disks of a VMware source: the allowed transports and the NFC tuning.
type VMwareDiskPolicy struct {
	Transports          []string
	NFCSessions         int
	NFCRequestsInFlight int
	NFCBufferSizeIn64KB int
	NFCBufferCount      int
	NFCReadAheadKB      int
	NFCReadAheadDepth   int
}

const invalidTransports = `transports must be ["nbdssl"], ["nbdssl","nbd"] or ["nbd"]`

// DefaultNFCSessions is the number of NFC sessions that one open disk holds when the policy sets none: the one
// connection per disk of the VMware library, and the default of OpenVDDK itself (OpenVDDK.nbd.sessions = 1).
const DefaultNFCSessions = 1

// DefaultOpenVDDKNFCSessions is the number of NFC sessions per disk that an OpenVDDK copy uses when nfc_sessions is not
// set, before DiskPolicy lowers it for the limits of the source (#463). The lab measured the gain of 4 sessions on a host
// with two readers (T2); OpenVDDK itself and earlier releases use 1.
const DefaultOpenVDDKNFCSessions = 4

const (
	// DefaultNFCBufferSizeIn64KB and DefaultNFCBufferCount are the ESXi host's NFC buffers when they are not set
	// (64 KiB x 4): both libraries then send 0 and the host uses its own (VMware, "Best Practices for NBD Transport").
	DefaultNFCBufferSizeIn64KB = 1
	DefaultNFCBufferCount      = 4

	// DefaultNFCReadAheadKB and DefaultNFCReadAheadDepth are the read-ahead of OpenVDDK 0.7.6 when it is not set.
	DefaultNFCReadAheadKB    = 2048
	DefaultNFCReadAheadDepth = 8

	// NFCReadAheadOff is the nfc_read_ahead_kb value that turns the read-ahead off (OpenVDDK's 0).
	NFCReadAheadOff = -1

	// MaxNFCSessionBufferBytes is the buffer size x count above which the ESXi host refuses a disk open.
	MaxNFCSessionBufferBytes = 16 << 20

	// MaxNFCReadAheadBytes limits the read-ahead of one disk (block size x depth) in the worker, which copies two disks
	// at once.
	MaxNFCReadAheadBytes = 128 << 20
)

// vmwareDiskDefaults supplies per-library NFC defaults for unset fields. Zero leaves the library or host default.
var vmwareDiskDefaults = map[DiskLibrary]VMwareDiskPolicy{
	DISKLIBRARY_OPENVDDK: {NFCSessions: DefaultOpenVDDKNFCSessions},
	DISKLIBRARY_VMWARE:   {},
}

// nfcBufferProfile is an effective NFC buffer profile: the buffer size in 64 KiB units and the buffer count, with the
// host defaults applied.
type nfcBufferProfile struct {
	size  int
	count int
}

// measuredNFCSessionMemory holds the ESXi host NFC memory of one reading session, per buffer profile, where the lab
// measured it. A profile that is not in the table is charged its buffer product (BufferBytesPerSession). The product
// is a provisional estimate, not a proven upper bound.
var measuredNFCSessionMemory = map[nfcBufferProfile]int64{}

// QuerySessionsPerDisk returns the NFC sessions that the allocation queries of one disk copy hold besides its data
// sessions. OpenVDDK answers a query on the disk's own NFC connection over NBD and NBDSSL, the only transports here.
// The VMware library opens one session per query, and so does any other library value, to be safe.
func QuerySessionsPerDisk(library DiskLibrary) int {
	if library == DISKLIBRARY_OPENVDDK {
		return 0
	}

	return 1
}

// SessionsPerDisk returns the number of NFC sessions requested per disk.
func (p VMwareDiskPolicy) SessionsPerDisk() int {
	if p.NFCSessions > 0 {
		return p.NFCSessions
	}

	return DefaultNFCSessions
}

// EffectiveNFCBufferSizeBytes returns the NFC buffer size in bytes, the host default when not set.
func (p VMwareDiskPolicy) EffectiveNFCBufferSizeBytes() int64 {
	size := p.NFCBufferSizeIn64KB
	if size == 0 {
		size = DefaultNFCBufferSizeIn64KB
	}

	return int64(size) << 16
}

// EffectiveNFCBufferCount returns the NFC buffers per session, the host default when not set.
func (p VMwareDiskPolicy) EffectiveNFCBufferCount() int {
	if p.NFCBufferCount == 0 {
		return DefaultNFCBufferCount
	}

	return p.NFCBufferCount
}

// BufferBytesPerSession returns the buffer product checked at disk open. The measured host charge can be lower.
func (p VMwareDiskPolicy) BufferBytesPerSession() int64 {
	return p.EffectiveNFCBufferSizeBytes() * int64(p.EffectiveNFCBufferCount())
}

// SessionMemoryBytes returns the ESXi host NFC memory that one session of the policy is charged: the measured value of
// its effective buffer profile, else its buffer product.
func (p VMwareDiskPolicy) SessionMemoryBytes() int64 {
	size := p.NFCBufferSizeIn64KB
	if size == 0 {
		size = DefaultNFCBufferSizeIn64KB
	}

	measured, ok := measuredNFCSessionMemory[nfcBufferProfile{size: size, count: p.EffectiveNFCBufferCount()}]
	if ok {
		return measured
	}

	return p.BufferBytesPerSession()
}

// CopyMemoryBytes returns the ESXi host NFC memory of one disk copy that holds the given data sessions while it copies
// parallelDisks disks with the given library: its data sessions and the query sessions of its disks.
func (p VMwareDiskPolicy) CopyMemoryBytes(library DiskLibrary, parallelDisks int, sessions int) int64 {
	return (int64(sessions) + int64(parallelDisks)*int64(QuerySessionsPerDisk(library))) * p.SessionMemoryBytes()
}

// DefaultDiskTransports returns the default transport list: NBDSSL only.
func DefaultDiskTransports() []string {
	return []string{"nbdssl"}
}

// DiskPolicy returns the validated disk policy of the source for the given disk library. When the source does not set
// nfc_sessions, an OpenVDDK policy gets DefaultOpenVDDKNFCSessions, lowered where possible so that a copy of
// MaxParallelDisks disks fits the host session limit and the host memory budget of the source on an idle host, but never
// below one session.
// The daemon and the worker both resolve with this function, so they agree on the sessions.
func (s VMwareProperties) DiskPolicy(library DiskLibrary) (VMwareDiskPolicy, error) {
	policy, err := VMwareDiskPolicy{
		Transports:          s.Transports,
		NFCSessions:         s.NFCSessions,
		NFCRequestsInFlight: s.NFCRequestsInFlight,
		NFCBufferSizeIn64KB: s.NFCBufferSizeIn64KB,
		NFCBufferCount:      s.NFCBufferCount,
		NFCReadAheadKB:      s.NFCReadAheadKB,
		NFCReadAheadDepth:   s.NFCReadAheadDepth,
	}.Resolve(library)
	if err != nil {
		return VMwareDiskPolicy{}, err
	}

	if s.NFCSessions != 0 || library != DISKLIBRARY_OPENVDDK {
		return policy, nil
	}

	sessions := policy.NFCSessions
	limit, limited := s.GetHostSessionLimit()
	if limited {
		sessions = min(sessions, max(1, limit/MaxParallelDisks))
	}

	budget, budgeted := s.GetHostNFCMemoryLimitBytes()
	if budgeted {
		perDisk := budget/MaxParallelDisks - int64(QuerySessionsPerDisk(library))*policy.SessionMemoryBytes()
		sessions = int(min(int64(sessions), max(1, perDisk/policy.SessionMemoryBytes())))
	}

	policy.NFCSessions = sessions
	return policy, nil
}

// Resolve validates the policy for the given disk library and returns a copy with the defaults applied.
func (p VMwareDiskPolicy) Resolve(library DiskLibrary) (VMwareDiskPolicy, error) {
	err := library.Validate()
	if err != nil {
		return VMwareDiskPolicy{}, err
	}

	transports := p.Transports
	if transports == nil {
		transports = DefaultDiskTransports()
	}

	valid := false
	for _, allowed := range [][]string{{"nbdssl"}, {"nbdssl", "nbd"}, {"nbd"}} {
		if slices.Equal(transports, allowed) {
			valid = true
			break
		}
	}

	if !valid {
		return VMwareDiskPolicy{}, errors.New(invalidTransports)
	}

	fields := []struct {
		name         string
		value        int
		min          int
		max          int
		openVDDKOnly bool
	}{
		{name: "nfc_sessions", value: p.NFCSessions, max: 16, openVDDKOnly: true},
		{name: "nfc_requests_in_flight", value: p.NFCRequestsInFlight, max: 64, openVDDKOnly: true},
		{name: "nfc_buffer_size_64kb", value: p.NFCBufferSizeIn64KB, max: 32},
		{name: "nfc_buffer_count", value: p.NFCBufferCount, max: 16},
		{name: "nfc_read_ahead_kb", value: p.NFCReadAheadKB, min: NFCReadAheadOff, max: 65536, openVDDKOnly: true},
		{name: "nfc_read_ahead_depth", value: p.NFCReadAheadDepth, max: 64, openVDDKOnly: true},
	}

	for _, f := range fields {
		if f.value < f.min || f.value > f.max {
			if f.min < 0 {
				return VMwareDiskPolicy{}, fmt.Errorf("%s must be %d, 0 or between 1 and %d", f.name, f.min, f.max)
			}

			return VMwareDiskPolicy{}, fmt.Errorf("%s must be 0 or between 1 and %d", f.name, f.max)
		}

		if f.value != 0 && f.openVDDKOnly && library != DISKLIBRARY_OPENVDDK {
			return VMwareDiskPolicy{}, fmt.Errorf("%s requires disk library %q (got %q)", f.name, DISKLIBRARY_OPENVDDK, library)
		}
	}

	resolved := p
	resolved.Transports = slices.Clone(transports)
	defaults := vmwareDiskDefaults[library]
	fill := func(value *int, def int) {
		if *value == 0 {
			*value = def
		}
	}

	fill(&resolved.NFCSessions, defaults.NFCSessions)
	fill(&resolved.NFCRequestsInFlight, defaults.NFCRequestsInFlight)
	fill(&resolved.NFCBufferSizeIn64KB, defaults.NFCBufferSizeIn64KB)
	fill(&resolved.NFCBufferCount, defaults.NFCBufferCount)
	fill(&resolved.NFCReadAheadKB, defaults.NFCReadAheadKB)
	fill(&resolved.NFCReadAheadDepth, defaults.NFCReadAheadDepth)

	if resolved.BufferBytesPerSession() > MaxNFCSessionBufferBytes {
		return VMwareDiskPolicy{}, fmt.Errorf("nfc_buffer_size_64kb x nfc_buffer_count must be at most %d MiB per NFC session, because the ESXi host refuses a larger disk open (a value that is not set counts as its default)", MaxNFCSessionBufferBytes>>20)
	}

	if library == DISKLIBRARY_OPENVDDK && resolved.NFCReadAheadKB != NFCReadAheadOff {
		kb := resolved.NFCReadAheadKB
		if kb == 0 {
			kb = DefaultNFCReadAheadKB
		}

		depth := resolved.NFCReadAheadDepth
		if depth == 0 {
			depth = DefaultNFCReadAheadDepth
		}

		if int64(kb)*1024*int64(depth) > MaxNFCReadAheadBytes {
			return VMwareDiskPolicy{}, fmt.Errorf("nfc_read_ahead_kb x nfc_read_ahead_depth must be at most %d MiB per disk (a value that is not set counts as its default)", MaxNFCReadAheadBytes>>20)
		}
	}

	return resolved, nil
}

// SetDefaults sets default values for source properties.
func (s *VMwareProperties) SetDefaults() {
	if s.ConnectionTimeout == (Duration{}) {
		s.ConnectionTimeout = AsDuration(10 * time.Minute)
	}

	if s.SyncTimeout == (Duration{}) {
		s.SyncTimeout = AsDuration(10 * time.Second)
	}

	if s.SyncLimit == 0 {
		s.SyncLimit = 1
	}

	datacenters := []string{}
	// TODO: Check if vCenter allows '.' as a datacenter name because filepath.Clean won't work then.
	for _, p := range s.Datacenters {
		if p == "" {
			continue
		}

		p = "/" + p
		if !strings.HasSuffix(p, "/...") {
			p += "/..."
		}

		p = filepath.Clean(p)
		if p != "" {
			datacenters = append(datacenters, p)
		}
	}

	s.Datacenters = datacenters
	if len(s.Datacenters) == 0 {
		s.Datacenters = []string{"/..."}
	}
}
