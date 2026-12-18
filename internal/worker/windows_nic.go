package worker

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	internalUtil "github.com/FuturFusion/migration-manager/internal/util"
)

// windowsNetClass is the device class GUID of network adapters.
const windowsNetClass = "{4D36E972-E325-11CE-BFC1-08002bE10318}"

// Reasons for which the worker excludes a NIC from the network configuration transfer.
const (
	nicAbsent    = "!ABSENT"
	nicNoPair    = "!NO_PAIR"
	nicAmbiguous = "!AMBIGUOUS"
)

var (
	windowsGUIDRegex  = regexp.MustCompile(`^\{[0-9A-Fa-f]{8}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{12}\}$`)
	windowsMACRegex   = regexp.MustCompile(`^[0-9A-Fa-f]{2}([:-][0-9A-Fa-f]{2}){5}$`)
	windowsIndexRegex = regexp.MustCompile(`^[0-9]+$`)
)

// nicMapping is one line of the NIC manifests: a MAC with its old interface GUID, or with an exclusion code.
type nicMapping struct {
	mac       string
	guid      string
	exclusion string
}

// readWindowsHWAddrs reads the MAC addresses of user.migration.hwaddrs through the agent socket. A missing key gives none.
func readWindowsHWAddrs(ctx context.Context, socket string) ([]string, error) {
	c := internalUtil.UnixHTTPClient(socket)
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
	out, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}

	switch resp.StatusCode {
	case http.StatusOK:
		return strings.Fields(string(out)), nil
	case http.StatusNotFound:
		return []string{}, nil
	default:
		return nil, fmt.Errorf("Failed to read the NIC MAC addresses (HTTP status %d)", resp.StatusCode)
	}
}

// normalizeWindowsMAC returns a MAC address in the form AA-BB-CC-DD-EE-FF.
func normalizeWindowsMAC(raw string) (string, error) {
	if !windowsMACRegex.MatchString(raw) || (strings.Contains(raw, ":") && strings.Contains(raw, "-")) {
		return "", fmt.Errorf("NIC preparation failed (invalid MAC %q)", raw)
	}

	return strings.ToUpper(strings.ReplaceAll(raw, ":", "-")), nil
}

// currentControlSet returns the name of the current control set from an export of the SYSTEM Select key.
func currentControlSet(keys []hiveKey) (string, error) {
	value, ok := keys[0].value("Current")
	if !ok || value.typ != regDWORD || len(value.data) != 4 {
		return "", errors.New("NIC preparation failed (invalid Current)")
	}

	current := binary.LittleEndian.Uint32(value.data)
	if current == 0 {
		return "", errors.New("NIC preparation failed (invalid Current)")
	}

	return fmt.Sprintf("ControlSet%03d", current), nil
}

// nicHistory returns the interface GUIDs of each permanent MAC address in an export of NetworkSetup2\Interfaces.
func nicHistory(keys []hiveKey) (map[string][]string, error) {
	history := map[string][]string{}
	for _, key := range keys {
		parts := strings.Split(key.path, `\`)
		if len(parts) != 2 || !strings.EqualFold(parts[1], "Kernel") {
			continue
		}

		value, ok := key.value("PermanentAddress")
		if !ok {
			continue
		}

		if !windowsGUIDRegex.MatchString(parts[0]) || value.typ != regBinary {
			return nil, fmt.Errorf("NIC export invalid for %s (invalid PermanentAddress)", key.path)
		}

		if len(value.data) != 6 {
			continue
		}

		octets := make([]string, 0, len(value.data))
		for _, b := range value.data {
			octets = append(octets, fmt.Sprintf("%02X", b))
		}

		mac := strings.Join(octets, "-")
		guid := strings.ToUpper(parts[0])
		// The parser refuses a key path twice, so each GUID comes once.
		history[mac] = append(history[mac], guid)
	}

	for mac := range history {
		slices.Sort(history[mac])
	}

	return history, nil
}

// connectionGUIDs returns the interface GUIDs that have a Connection key in an export of Network\{class}.
func connectionGUIDs(keys []hiveKey) map[string]bool {
	guids := map[string]bool{}
	for _, key := range keys {
		parts := strings.Split(key.path, `\`)
		if len(parts) == 2 && strings.EqualFold(parts[1], "Connection") && windowsGUIDRegex.MatchString(parts[0]) {
			guids[strings.ToUpper(parts[0])] = true
		}
	}

	return guids
}

// classGUIDs returns the NetCfgInstanceId of every numeric key in an export of Class\{class}.
func classGUIDs(keys []hiveKey) (map[string]bool, error) {
	guids := map[string]bool{}
	for _, key := range keys {
		if !windowsIndexRegex.MatchString(key.path) {
			continue
		}

		value, ok := key.value("NetCfgInstanceId")
		if !ok {
			continue
		}

		guid, err := value.str()
		if err != nil || !windowsGUIDRegex.MatchString(guid) {
			return nil, fmt.Errorf("NIC export invalid for class key %s (invalid NetCfgInstanceId)", key.path)
		}

		guids[strings.ToUpper(guid)] = true
	}

	return guids, nil
}

// resolveWindowsNICs maps each MAC to its old interface GUID, or to the reason why it is excluded.
func resolveWindowsNICs(macs []string, history map[string][]string, connections map[string]bool, classes map[string]bool) ([]nicMapping, error) {
	mappings := make([]nicMapping, 0, len(macs))
	used := map[string]string{}
	for _, mac := range macs {
		guids := history[mac]
		mapping := nicMapping{mac: mac}
		switch len(guids) {
		case 0:
			mapping.exclusion = nicAbsent
		case 1:
			mapping.guid = guids[0]
		default:
			var usable []string
			for _, guid := range guids {
				if connections[guid] && classes[guid] {
					usable = append(usable, guid)
				}
			}

			switch len(usable) {
			case 0:
				mapping.exclusion = nicNoPair
			case 1:
				mapping.guid = usable[0]
			default:
				mapping.exclusion = nicAmbiguous
			}
		}

		if mapping.guid != "" {
			other, ok := used[mapping.guid]
			if ok {
				return nil, fmt.Errorf("NIC preparation failed (old GUID %s assigned to %s and %s)", mapping.guid, other, mac)
			}

			used[mapping.guid] = mac
		}

		mappings = append(mappings, mapping)
	}

	return mappings, nil
}

// prepareWindowsNICs writes the NIC manifests and the first-boot NIC script into the mounted Windows partition at
// root. It first removes the inputs of an earlier run.
func prepareWindowsNICs(ctx context.Context, root string, version string, rawMACs []string) error {
	nicsFile := filepath.Join(root, "migration_manager_nics")
	guidsFile := filepath.Join(root, "migration_manager_old_guids")
	scriptFile := filepath.Join(root, "migration-manager-virtio-assign-netcfg.ps1")
	path, err := removeWindowsRootInputs(root, filepath.Base(scriptFile), filepath.Base(nicsFile), filepath.Base(guidsFile))
	if err != nil {
		return fmt.Errorf("NIC preparation failed removing %s: %w", path, err)
	}

	if len(rawMACs) == 0 || !internalUtil.SupportsNetworkAssignment(version) {
		return nil
	}

	macs := make([]string, 0, len(rawMACs))
	for _, raw := range rawMACs {
		mac, err := normalizeWindowsMAC(raw)
		if err != nil {
			return err
		}

		if slices.Contains(macs, mac) {
			return fmt.Errorf("NIC preparation failed (duplicate MAC %s)", mac)
		}

		macs = append(macs, mac)
	}

	hive := filepath.Join(root, "Windows", "System32", "config", "SYSTEM")
	selectKeys, err := exportHive(ctx, hive, "Select", 1)
	if err != nil {
		return err
	}

	controlSet, err := currentControlSet(selectKeys)
	if err != nil {
		return err
	}

	interfaces, err := exportHive(ctx, hive, controlSet+`\Control\NetworkSetup2\Interfaces`, 3)
	if err != nil {
		return err
	}

	history, err := nicHistory(interfaces)
	if err != nil {
		return err
	}

	// Only a MAC with several history entries needs the Connection and Class keys.
	connections := map[string]bool{}
	classes := map[string]bool{}
	if slices.ContainsFunc(macs, func(mac string) bool { return len(history[mac]) > 1 }) {
		network, err := exportHive(ctx, hive, controlSet+`\Control\Network\`+windowsNetClass, 3)
		if err != nil {
			return err
		}

		class, err := exportHive(ctx, hive, controlSet+`\Control\Class\`+windowsNetClass, 2)
		if err != nil {
			return err
		}

		connections = connectionGUIDs(network)
		classes, err = classGUIDs(class)
		if err != nil {
			return err
		}
	}

	mappings, err := resolveWindowsNICs(macs, history, connections, classes)
	if err != nil {
		return err
	}

	return writeNICFiles(ctx, nicsFile, guidsFile, scriptFile, mappings, injectScript)
}

func writeNICFiles(ctx context.Context, nicsFile string, guidsFile string, scriptFile string, mappings []nicMapping, install func(context.Context, string, string, bool, ...string) error) error {
	var nics, guids strings.Builder
	for _, mapping := range mappings {
		nics.WriteString(mapping.mac + "\n")
		if mapping.exclusion != "" {
			slog.Warn("NIC excluded from the network configuration transfer", slog.String("mac", mapping.mac), slog.String("reason", mapping.exclusion))
			guids.WriteString(mapping.exclusion + " " + mapping.mac + "\n")
			continue
		}

		guids.WriteString(mapping.guid + " " + mapping.mac + "\n")
	}

	err := os.WriteFile(nicsFile, []byte(nics.String()), 0o644)
	if err != nil {
		return fmt.Errorf("NIC preparation failed writing %s: %w", nicsFile, err)
	}

	err = os.WriteFile(guidsFile, []byte(guids.String()), 0o644)
	if err != nil {
		return fmt.Errorf("NIC preparation failed writing %s: %w", guidsFile, err)
	}

	return install(ctx, "virtio-assign-netcfg.ps1", scriptFile, false)
}
