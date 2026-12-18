package worker

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	internalUtil "github.com/FuturFusion/migration-manager/internal/util"
)

// readLinuxHWAddrs reads the NIC MAC addresses of user.migration.hwaddrs through the agent socket. A missing key or an
// empty value gives none; any other answer than 200 or 404 is an error, so an error text never becomes a MAC address.
func readLinuxHWAddrs(ctx context.Context, socket string) ([]string, error) {
	c := internalUtil.UnixHTTPClient(socket)

	// The timeout belongs to this request only; the caller's context keeps its own deadline.
	reqCtx, reqCancel := context.WithTimeout(ctx, 5*time.Second)
	defer reqCancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, "http://unix.socket/1.0/config/user.migration.hwaddrs", nil)
	if err != nil {
		return nil, err
	}

	resp, err := c.Do(req)
	if err != nil {
		return nil, err
	}

	defer func() { _ = resp.Body.Close() }()

	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusNotFound:
		return []string{}, nil
	default:
		return nil, fmt.Errorf("Failed to read the NIC MAC addresses (HTTP status %d)", resp.StatusCode)
	}

	out, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}

	return parseLinuxHWAddrs(string(out))
}

// parseLinuxHWAddrs returns the MAC addresses of a user.migration.hwaddrs value in lowercase colon form, in their order.
// The daemon joins one address per NIC with one space, and the udev script pairs them with the interface names by
// position, so an empty position, an invalid address or a duplicate is an error instead of a shifted pairing.
func parseLinuxHWAddrs(raw string) ([]string, error) {
	if raw == "" {
		return []string{}, nil
	}

	entries := strings.Split(raw, " ")
	addrs := make([]string, 0, len(entries))
	seen := map[string]bool{}
	for i, entry := range entries {
		if entry == "" {
			return nil, fmt.Errorf("Empty MAC address at position %d in user.migration.hwaddrs", i+1)
		}

		// Only the six-octet colon or hyphen form. net.ParseMAC also accepts the dotted form and longer hardware
		// addresses, but none of them is 17 bytes long.
		mac, err := net.ParseMAC(entry)
		if err != nil || len(entry) != 17 {
			return nil, fmt.Errorf("Invalid MAC address %q at position %d in user.migration.hwaddrs", entry, i+1)
		}

		addr := mac.String()
		if seen[addr] {
			return nil, fmt.Errorf("Duplicate MAC address %q at position %d in user.migration.hwaddrs", entry, i+1)
		}

		seen[addr] = true
		addrs = append(addrs, addr)
	}

	return addrs, nil
}

// applyLinuxUdevRules writes the udev rules that keep the NIC names of the source VM. With no MAC address it does
// nothing.
func applyLinuxUdevRules(ctx context.Context, socket string, run func(string, ...string) error) error {
	addrs, err := readLinuxHWAddrs(ctx, socket)
	if err != nil {
		return err
	}

	if len(addrs) == 0 {
		return nil
	}

	return run("add-udev-network-rules.sh", strings.Join(addrs, " "))
}
