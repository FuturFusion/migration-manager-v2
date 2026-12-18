package migration

import (
	"bytes"
	"encoding/json"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi/vim25/soap"

	"github.com/FuturFusion/migration-manager/shared/api"
)

func credentialSource(t *testing.T, p api.VMwareProperties) Source {
	t.Helper()
	raw, err := json.Marshal(p)
	require.NoError(t, err)
	return Source{ID: 1, Name: "src", SourceType: api.SOURCETYPE_VMWARE, Properties: raw}
}

func TestCredentialCandidate(t *testing.T) {
	stored := Source{
		ID:         1,
		Name:       "src",
		SourceType: api.SOURCETYPE_VMWARE,
		Properties: json.RawMessage(`{"password":"one","future":true,"endpoint":"VC.example","username":"old"}`),
	}

	before := bytes.Clone(stored.Properties)
	for _, tc := range []struct {
		username string
		password string
	}{
		{"old", "one"},
		{"new", "one"},
		{"old", "two"},
		{"new", "two"},
	} {
		submitted := credentialSource(t, api.VMwareProperties{
			Endpoint:           "https://vc.example:443/sdk",
			Username:           tc.username,
			Password:           tc.password,
			ConnectivityStatus: api.EXTERNALCONNECTIVITYSTATUS_OK,
			DiskLibrary:        api.DISKLIBRARY_OPENVDDK,
			Transports:         api.DefaultDiskTransports(),
			Datacenters:        []string{"/..."},
			SyncLimit:          1,
		})

		var called bool
		submitted.EndpointFunc = func(api.Source) (SourceEndpoint, error) {
			called = true
			return nil, nil
		}

		raw := bytes.Clone(submitted.Properties)
		candidate, ok, err := CredentialCandidate(stored, submitted)
		require.NoError(t, err)
		require.True(t, ok)
		require.False(t, called)
		require.Equal(t, before, []byte(stored.Properties))
		require.Equal(t, raw, []byte(submitted.Properties))
		props, err := candidate.GetVMwareProperties()
		require.NoError(t, err)
		require.Equal(t, "VC.example", props.Endpoint)
		require.Equal(t, tc.username, props.Username)
		require.Equal(t, tc.password, props.Password)
		require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_UNKNOWN, props.ConnectivityStatus)
		require.NotContains(t, string(candidate.Properties), "future")
		_, err = candidate.EndpointFunc(candidate.ToAPI())
		require.NoError(t, err)
		require.True(t, called)
	}
}

func TestCredentialCandidateConfiguration(t *testing.T) {
	p := api.VMwareProperties{
		Endpoint:   "vc.example",
		Username:   "user",
		Password:   "old",
		Transports: []string{"nbdssl", "nbd"},
	}

	stored := credentialSource(t, p)
	for _, tc := range []struct {
		name   string
		change func(*api.VMwareProperties)
	}{
		{"endpoint", func(p *api.VMwareProperties) { p.Endpoint = "other.example" }},
		{"fingerprint", func(p *api.VMwareProperties) { p.TrustedServerCertificateFingerprint = "different" }},
		{"CA", func(p *api.VMwareProperties) { p.TrustedServerCACertificates = []string{"another CA"} }},
		{"import limit", func(p *api.VMwareProperties) { p.ImportLimit = 3 }},
		{"connection timeout", func(p *api.VMwareProperties) { p.ConnectionTimeout.Duration = time.Minute }},
		{"sync timeout", func(p *api.VMwareProperties) { p.SyncTimeout.Duration = time.Minute }},
		{"sync limit", func(p *api.VMwareProperties) { p.SyncLimit = 2 }},
		{"datacenters", func(p *api.VMwareProperties) { p.Datacenters = []string{"dc1"} }},
		{"disk library", func(p *api.VMwareProperties) { p.DiskLibrary = "vmware" }},
		{"transport order", func(p *api.VMwareProperties) { p.Transports = []string{"nbd", "nbdssl"} }},
		{"NFC sessions", func(p *api.VMwareProperties) { p.NFCSessions = 2 }},
		{"NFC requests", func(p *api.VMwareProperties) { p.NFCRequestsInFlight = 2 }},
		{"NFC buffer size", func(p *api.VMwareProperties) { p.NFCBufferSizeIn64KB = 2 }},
		{"NFC buffer count", func(p *api.VMwareProperties) { p.NFCBufferCount = 2 }},
		{"NFC read ahead", func(p *api.VMwareProperties) { p.NFCReadAheadKB = 64 }},
		{"NFC read depth", func(p *api.VMwareProperties) { p.NFCReadAheadDepth = 2 }},
		{"host sessions", func(p *api.VMwareProperties) { p.HostSessionLimit = 3 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			other := p
			tc.change(&other)
			_, ok, err := CredentialCandidate(stored, credentialSource(t, other))
			require.NoError(t, err)
			require.False(t, ok)
		})
	}

	for _, change := range []func(*Source){
		func(s *Source) { s.ID++ },
		func(s *Source) { s.Name = "other" },
		func(s *Source) { s.SourceType = api.SOURCETYPE_NSX_T },
		func(s *Source) { s.SourceType = api.SOURCETYPE_VROPS },
	} {
		other := stored
		change(&other)
		_, ok, err := CredentialCandidate(stored, other)
		require.NoError(t, err)
		require.False(t, ok)
		_, ok, err = CredentialCandidate(other, stored)
		require.NoError(t, err)
		require.False(t, ok)
	}

	for _, raw := range []string{`{`, `{"transports":[]}`, `{"trusted_server_certificate":"!"}`} {
		invalid := stored
		invalid.Properties = json.RawMessage(raw)
		_, ok, err := CredentialCandidate(stored, invalid)
		require.Error(t, err)
		require.False(t, ok)
		_, ok, err = CredentialCandidate(invalid, stored)
		require.Error(t, err)
		require.False(t, ok)
	}
}

func TestCredentialCandidateCertificate(t *testing.T) {
	for _, tc := range []struct {
		stored string
		field  string
		ok     bool
	}{
		{"abc", "", true},
		{"abc", `,"trusted_server_certificate":"YWJj"`, true},
		{"abc", `,"TRUSTED_SERVER_CERTIFICATE":"eHl6"`, false},
		{"abc", `,"trusted_server_certificate":null`, false},
		{"abc", `,"trusted_server_certificate":""`, false},
		{"abc", `,"trusted_server_certificate":"eHl6"`, false},
		{"", "", true},
		{"", `,"trusted_server_certificate":"YWJj"`, false},
	} {
		stored := credentialSource(t, api.VMwareProperties{Endpoint: "vc", ServerCertificate: []byte(tc.stored)})
		submitted := stored
		submitted.Properties = json.RawMessage(`{"endpoint":"vc"` + tc.field + `}`)
		candidate, ok, err := CredentialCandidate(stored, submitted)
		require.NoError(t, err)
		require.Equal(t, tc.ok, ok, tc.field)
		if ok {
			p, err := candidate.GetVMwareProperties()
			require.NoError(t, err)
			require.Equal(t, tc.stored, string(p.ServerCertificate))
		}
	}
}

func TestSameVMwareEndpoint(t *testing.T) {
	for _, pair := range [][2]string{
		{"vc.example", "https://VC.example:443/sdk"},
		{"https://vc", "https://vc/"},
		{"HTTPS://VC/sdk", "vc/"},
		{"vc:8443", "https://VC:8443/sdk"},
		{"192.0.2.1", "https://192.0.2.1:443/"},
		{"[2001:db8::1]", "https://[2001:0db8:0:0:0:0:0:1]:443/sdk"},
		{"https://[::1]:8443/", "[::1]:8443/sdk"},
		{"https://vc.münchen.example", "https://VC.münchen.example:443/sdk"},
	} {
		a, b := pair[0], pair[1]
		require.True(t, sameVMwareEndpoint(a, b), pair)
		require.True(t, sameVMwareEndpoint(b, a), pair)
		require.Equal(t, soapDestination(t, a), soapDestination(t, b), pair)
	}

	require.True(t, sameVMwareEndpoint("http://vc/custom", "http://vc/custom"))
	for _, pair := range [][2]string{
		{"vc", "other"},
		{"vc.münchen.example", "vc.munchen.example"},
		{"vc.münchen.example", "vc.MÜNCHEN.example"},
		{"İ.example", "i.example"},
		{"vc", "vc:8443"},
		{"vc:8443", "vc:443"},
		{"vc", "vc."},
		{"vc", "http://vc"},
		{"vc", "ftp://vc"},
		{"vc", "https://a@vc"},
		{"vc", "https://@vc"},
		{"vc", "vc?x"},
		{"vc", "vc?"},
		{"vc", "vc#x"},
		{"vc", "vc#"},
		{"vc", "vc/sdk/"},
		{"vc", "vc//"},
		{"vc", "vc/other"},
		{"vc", "vc/%73dk"},
		{"vc", "vc/%2Fsdk"},
		{"vc", "//vc"},
		{"vc", "vc:"},
		{"vc", "vc:0"},
		{"vc", "vc:65536"},
		{"vc", "vc:443:443"},
		{"vc", "[vc]"},
		{"vc", "https:vc"},
		{"vc", ""},
		{"[::1]", "::1"},
		{"[::1]", "[::2]"},
		{"[::1]", "[::1%25eth0]"},
		{"192.0.2.1", "192.0.2.2"},
		{"192.0.2.1", "[192.0.2.1]"},
		{"https://vc:0", "vc:0"},
		{"https://vc:65536", "vc:65536"},
		{"https://vc:", "vc:"},
		{"https://vc..a", "vc..a"},
		{"https://user@vc", "user@vc"},
		{"https://vc/foo", "vc/foo"},
		{"https://vc#", "vc#"},
		{"http://vc", "http://VC"},
	} {
		a, b := pair[0], pair[1]
		require.False(t, sameVMwareEndpoint(a, b), pair)
		require.False(t, sameVMwareEndpoint(b, a), pair)
	}
}

func soapDestination(t *testing.T, raw string) [3]string {
	t.Helper()
	u, err := soap.ParseURL(raw)
	require.NoError(t, err)
	require.NotNil(t, u)
	require.Equal(t, "https", u.Scheme)
	require.Empty(t, u.User.Username())
	require.Empty(t, u.RawQuery)
	require.Empty(t, u.Fragment)
	require.Equal(t, "/sdk", u.Path)
	host := strings.ToLower(u.Hostname())
	addr, err := netip.ParseAddr(host)
	if err == nil {
		host = addr.String()
	}

	port := u.Port()
	if port == "" {
		port = "443"
	}

	return [3]string{host, port, u.Path}
}
