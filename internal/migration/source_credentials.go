package migration

import (
	"bytes"
	"encoding/json"
	"net"
	"net/netip"
	"net/url"
	"reflect"
	"regexp"
	"strconv"
	"strings"

	"github.com/FuturFusion/migration-manager/shared/api"
)

// CredentialCandidate keeps the stored configuration and takes the submitted credentials.
func CredentialCandidate(stored, submitted Source) (Source, bool, error) {
	if stored.SourceType != api.SOURCETYPE_VMWARE || submitted.SourceType != stored.SourceType ||
		stored.ID != submitted.ID || stored.Name != submitted.Name {
		return Source{}, false, nil
	}

	// RawMessage distinguishes an omitted certificate from an explicit null.
	var input struct {
		Certificate json.RawMessage `json:"trusted_server_certificate"`
	}

	err := json.Unmarshal(submitted.Properties, &input)
	if err != nil {
		return Source{}, false, NewValidationErrf("Invalid VMware source properties: %v", err)
	}

	original, err := stored.GetVMwareProperties()
	if err != nil {
		return Source{}, false, err
	}

	update, err := submitted.GetVMwareProperties()
	if err != nil {
		return Source{}, false, err
	}

	if input.Certificate != nil && !bytes.Equal(original.ServerCertificate, update.ServerCertificate) {
		return Source{}, false, nil
	}

	if !sameVMwareEndpoint(original.Endpoint, update.Endpoint) {
		return Source{}, false, nil
	}

	props := *original
	props.Username = update.Username
	props.Password = update.Password
	props.ConnectivityStatus = api.EXTERNALCONNECTIVITYSTATUS_UNKNOWN

	update.Endpoint = original.Endpoint
	update.ServerCertificate = original.ServerCertificate
	for _, p := range []*api.VMwareProperties{original, update} {
		p.Username = ""
		p.Password = ""
		p.ConnectivityStatus = ""
	}

	if !reflect.DeepEqual(original, update) {
		return Source{}, false, nil
	}

	stored.EndpointFunc = submitted.EndpointFunc
	stored.Properties, err = json.Marshal(props)
	if err != nil {
		return Source{}, false, err
	}

	return stored, true, nil
}

// SameVMwareEndpoint reports whether two endpoint spellings identify the same VMware server.
func SameVMwareEndpoint(a, b string) bool {
	return sameVMwareEndpoint(a, b)
}

func sameVMwareEndpoint(a, b string) bool {
	if a == b {
		return true
	}

	left, ok := vmwareAddress(a)
	if !ok {
		return false
	}

	right, ok := vmwareAddress(b)
	return ok && left == right
}

var vmwareDNSLabel = regexp.MustCompile(`^[\p{L}\p{N}]([\p{L}\p{N}-]{0,61}[\p{L}\p{N}])?$`)

// Check the original spelling before the connection parser supplies its defaults.
func vmwareAddress(raw string) (string, bool) {
	if strings.ContainsAny(raw, "@%?#\\") {
		return "", false
	}

	if !strings.Contains(raw, "://") {
		raw = "https://" + raw
	}

	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil ||
		(u.Path != "" && u.Path != "/" && u.Path != "/sdk") {
		return "", false
	}

	host := u.Hostname()
	port := u.Port()
	authority := host
	addr, err := netip.ParseAddr(host)
	if err == nil {
		if addr.Is6() {
			authority = "[" + host + "]"
		}

		host = addr.String()
	} else {
		name := strings.TrimSuffix(host, ".")
		if len(name) > 253 || strings.Trim(name, "0123456789.") == "" {
			return "", false
		}

		for _, label := range strings.Split(name, ".") {
			if !vmwareDNSLabel.MatchString(label) {
				return "", false
			}
		}

		// Only ASCII letters fold: a Unicode case mapping can make two different host names equal.
		host = strings.Map(func(r rune) rune {
			if r >= 'A' && r <= 'Z' {
				return r + 'a' - 'A'
			}

			return r
		}, host)
	}

	if port == "" {
		port = "443"
	} else {
		authority += ":" + port
	}

	n, err := strconv.ParseUint(port, 10, 16)
	if err != nil || n == 0 || authority != u.Host {
		return "", false
	}

	return net.JoinHostPort(host, strconv.Itoa(int(n))), true
}
