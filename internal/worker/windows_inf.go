package worker

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"unicode/utf16"
	"unicode/utf8"
)

// vmINFOwner is the result of the VMware ownership check of one INF file.
type vmINFOwner int

const (
	// vmINFOther is a valid INF of another vendor or for other hardware.
	vmINFOther vmINFOwner = iota

	// vmINFOwned is an INF of a VMware Tools driver.
	vmINFOwned

	// vmINFIndeterminate is an INF that cannot be classified: its content gives no evidence of ownership. A VMware
	// OemPath record of its package, with no contradiction, can still select its folder.
	vmINFIndeterminate
)

// Bounds of the INF reader: the files come from the guest.
const (
	vmINFMaxBytes    = 4 << 20
	vmINFMaxLine     = 64 << 10
	vmINFMaxSections = 4096
	vmINFMaxLines    = 65536
)

var (
	// vmINFHardwareID is a VMware hardware ID in a model line, in ASCII lower case: the VMware PCI vendor 15AD, the VMware
	// USB vendor 0E0F, or a VMware ACPI ID. A bare "VMW" (as in "VMware") or a generic ID such as *PNP0F13 is no evidence.
	vmINFHardwareID = regexp.MustCompile(`^(pci\\ven_15ad&dev_[0-9a-f]{4}(&subsys_[0-9a-f]{8})?(&rev_[0-9a-f]{2})?|(hid|usb)\\vid_0e0f&pid_[0-9a-f]{4}(&rev_[0-9a-f]{4})?(&mi_[0-9a-f]{2})?|acpi\\vmw[0-9a-f]{4}|\*vmw[0-9a-f]{4})$`)

	// vmINFPlatform is a platform decoration of an install section, in ASCII lower case: nt, an architecture and an
	// optional target version (TargetOSVersion).
	vmINFPlatform = regexp.MustCompile(`^nt(x86|amd64|arm|arm64|ia64)?(\.[0-9]+(\.[0-9]+(\.[0-9]*(\.(0x[0-9a-f]+|[0-9]+)?(\.[0-9]+)?)?)?)?)?$`)

	// vmINFStringsSection is the base or a localized strings section.
	vmINFStringsSection = regexp.MustCompile(`^strings(\.[0-9a-f]{4})?$`)
)

// vmINFFirmwareID is the resource ID of the VMware UEFI firmware package (efifw.inf), in ASCII lower case; it counts
// only with Class=Firmware.
const vmINFFirmwareID = `uefi\res_{c9cf6ed5-7195-4824-b60b-7acdc14b6c82}`

// vmINFServices are the services that VMware Tools driver INFs add, in ASCII lower case.
var vmINFServices = []string{"vmmouse", "vmusbmouse", "vmci", "vm3dmp", "vmxnet3ndis6", "pvscsi", "vmmemctl", "vsock"}

// infLower folds ASCII letters only, so that a non-ASCII lookalike of a name never matches it.
func infLower(s string) string {
	return strings.Map(func(r rune) rune {
		if 'A' <= r && r <= 'Z' {
			return r + 'a' - 'A'
		}

		return r
	}, s)
}

// vmINFLine is one logical line of an INF section: the key before the first unquoted "=", the whole value after it, and
// the comma-separated fields of that value, all unquoted. A line without "=" has the whole text as its key.
type vmINFLine struct {
	key    string
	value  string
	fields []string
}

// vmINF is a parsed INF file: its lines by section name, lower case.
type vmINF struct {
	sections map[string][]vmINFLine
}

// decodeINF decodes an INF file: UTF-16LE or UTF-8 with a byte order mark, else each byte as one Latin-1 character.
func decodeINF(data []byte) (string, error) {
	var text string
	switch {
	case len(data) >= 4 && (string(data[:4]) == "\xff\xfe\x00\x00" || string(data[:4]) == "\x00\x00\xfe\xff"):
		return "", errors.New("UTF-32 is not supported")
	case len(data) >= 2 && string(data[:2]) == "\xfe\xff":
		return "", errors.New("UTF-16BE is not supported")
	case len(data) >= 2 && string(data[:2]) == "\xff\xfe":
		payload := data[2:]
		if len(payload)%2 != 0 {
			return "", errors.New("Odd UTF-16LE length")
		}

		units := make([]uint16, 0, len(payload)/2)
		for i := 0; i < len(payload); i += 2 {
			units = append(units, uint16(payload[i])|uint16(payload[i+1])<<8)
		}

		decoded := utf16.Decode(units)
		if !slices.Equal(utf16.Encode(decoded), units) {
			return "", errors.New("Invalid UTF-16LE")
		}

		text = string(decoded)
	case len(data) >= 3 && string(data[:3]) == "\xef\xbb\xbf":
		if !utf8.Valid(data[3:]) {
			return "", errors.New("Invalid UTF-8")
		}

		text = string(data[3:])
	default:
		runes := make([]rune, len(data))
		for i, b := range data {
			runes[i] = rune(b)
		}

		text = string(runes)
	}

	if strings.ContainsRune(text, 0) {
		return "", errors.New("NUL character")
	}

	return text, nil
}

// stripINFComment removes a ";" comment outside double quotes and reports whether the quotes are balanced.
func stripINFComment(line string) (string, bool) {
	quoted := false
	for i, r := range line {
		switch {
		case r == '"':
			quoted = !quoted
		case r == ';' && !quoted:
			return line[:i], true
		}
	}

	return line, !quoted
}

// splitINF splits text at every unquoted separator. A doubled quote inside quotes is a literal quote.
func splitINF(text string, sep rune, limit int) []string {
	var parts []string
	quoted := false
	start := 0
	for i, r := range text {
		switch {
		case r == '"':
			quoted = !quoted
		case r == sep && !quoted && (limit <= 0 || len(parts) < limit-1):
			parts = append(parts, text[start:i])
			start = i + 1
		}
	}

	return append(parts, text[start:])
}

// unquoteINF trims a field and removes one pair of outer quotes, with "" as a literal quote inside.
func unquoteINF(field string) string {
	field = strings.Trim(field, " \t")
	if len(field) >= 2 && field[0] == '"' && field[len(field)-1] == '"' {
		return strings.ReplaceAll(field[1:len(field)-1], `""`, `"`)
	}

	return field
}

// parseINF parses decoded INF text into sections. It fails on malformed or oversized input: the bounds count every
// physical line, its length before comment removal, and every section header.
func parseINF(text string) (*vmINF, error) {
	inf := &vmINF{sections: map[string][]vmINFLine{}}
	section := ""
	inSection := false
	pending := ""
	continued := false
	physical, headers := 0, 0
	for rest := text; rest != ""; {
		// A line feed ends a line; the last line needs none.
		var raw string
		raw, rest, _ = strings.Cut(rest, "\n")
		physical++
		if physical > vmINFMaxLines {
			return nil, errors.New("Too many lines")
		}

		raw = strings.TrimSuffix(raw, "\r")
		if len(raw) > vmINFMaxLine {
			return nil, errors.New("Line too long")
		}

		line, balanced := stripINFComment(raw)
		if !balanced {
			return nil, errors.New("Unbalanced quotes")
		}

		line = pending + strings.Trim(line, " \t")
		pending, continued = "", false
		if len(line) > vmINFMaxLine {
			return nil, errors.New("Line too long")
		}

		// A trailing backslash continues the logical line on the next physical line.
		if strings.HasSuffix(line, `\`) {
			pending, continued = strings.TrimSuffix(line, `\`), true
			continue
		}

		if line == "" {
			continue
		}

		if line[0] == '[' {
			headers++
			if headers > vmINFMaxSections {
				return nil, errors.New("Too many sections")
			}

			if !strings.HasSuffix(line, "]") || strings.ContainsAny(line[1:len(line)-1], "[]") {
				return nil, fmt.Errorf("Malformed section header %q", line)
			}

			section = infLower(strings.Trim(line[1:len(line)-1], " \t"))
			if section == "" {
				return nil, errors.New("Malformed section header")
			}

			inSection = true
			_, seen := inf.sections[section]
			if !seen {
				inf.sections[section] = nil
			}

			continue
		}

		if !inSection {
			continue
		}

		var entry vmINFLine
		parts := splitINF(line, '=', 2)
		if len(parts) == 2 {
			entry.key = unquoteINF(parts[0])
			entry.value = unquoteINF(parts[1])
			for _, field := range splitINF(parts[1], ',', 0) {
				entry.fields = append(entry.fields, unquoteINF(field))
			}
		} else {
			entry.key = unquoteINF(line)
		}

		inf.sections[section] = append(inf.sections[section], entry)
	}

	if continued {
		return nil, errors.New("Dangling line continuation")
	}

	return inf, nil
}

// values returns the whole values of every line of section with key, case-insensitively.
func (inf *vmINF) values(section string, key string) []string {
	var found []string
	for _, line := range inf.sections[section] {
		if infLower(line.key) == infLower(key) && len(line.fields) > 0 {
			found = append(found, line.value)
		}
	}

	return found
}

// resolve expands one %Token% through [Strings] and the localized [Strings.hhhh] sections. Every definition must agree
// (ASCII case aside); the base spelling is preferred. A literal value is returned as it is.
func (inf *vmINF) resolve(value string) (string, error) {
	if len(value) < 2 || value[0] != '%' || value[len(value)-1] != '%' {
		if strings.Contains(value, "%") {
			return "", fmt.Errorf("Unsupported string expansion %q", value)
		}

		return value, nil
	}

	token := value[1 : len(value)-1]
	if token == "" || strings.Contains(token, "%") {
		return "", fmt.Errorf("Unsupported string expansion %q", value)
	}

	base := inf.values("strings", token)
	if len(base) > 1 {
		return "", fmt.Errorf("Duplicate string %q", token)
	}

	resolved := ""
	if len(base) == 1 {
		resolved = base[0]
		if resolved == "" {
			return "", fmt.Errorf("Undefined string %q", token)
		}
	}

	for name := range inf.sections {
		if name == "strings" || !vmINFStringsSection.MatchString(name) {
			continue
		}

		// An empty or different definition in any language is a conflict.
		local := inf.values(name, token)
		if len(local) > 1 || len(local) == 1 && (local[0] == "" || resolved != "" && infLower(local[0]) != infLower(resolved)) {
			return "", fmt.Errorf("Conflicting string %q", token)
		}

		if len(local) == 1 && resolved == "" {
			resolved = local[0]
		}
	}

	if resolved == "" || strings.Contains(resolved, "%") {
		return "", fmt.Errorf("Undefined string %q", token)
	}

	return resolved, nil
}

// modelSections returns the model sections that [Manufacturer] names, with their decorated variants.
func (inf *vmINF) modelSections() []string {
	var names []string
	for _, line := range inf.sections["manufacturer"] {
		if line.key == "" || len(line.fields) == 0 || line.fields[0] == "" {
			continue
		}

		base := infLower(line.fields[0])
		names = append(names, base)
		for _, decoration := range line.fields[1:] {
			if decoration != "" {
				names = append(names, base+"."+infLower(decoration))
			}
		}
	}

	return names
}

// installService reports whether a services section belongs to an install section that a model line names (or to
// DefaultInstall): <install>.services, or <install>.nt<decoration>.services.
func installService(installs map[string]bool, section string) bool {
	base, ok := strings.CutSuffix(section, ".services")
	if !ok || strings.HasSuffix(base, ".") {
		return false
	}

	if installs[base] {
		return true
	}

	for i := range len(base) {
		if strings.HasPrefix(base[i:], ".nt") && installs[base[:i]] && !strings.HasSuffix(base[:i], ".") && vmINFPlatform.MatchString(base[i+1:]) {
			return true
		}
	}

	return false
}

// classifyINF decides whether an INF file belongs to VMware Tools: its resolved [Version] Provider is "VMware, Inc."
// with a VMware hardware ID, a VMware service or the VMware firmware ID, or "Broadcom Inc." with a VMware hardware ID.
// Hardware IDs count only in the model sections, services only in the services sections of the install sections that
// the models name; names compare in ASCII case only. A malformed or ambiguous file is indeterminate, never owned. The
// resolved provider is returned too, "" when it is not known.
func classifyINF(data []byte) (vmINFOwner, string, string) {
	if len(data) > vmINFMaxBytes {
		return vmINFIndeterminate, "", "larger than the INF size limit"
	}

	text, err := decodeINF(data)
	if err != nil {
		return vmINFIndeterminate, "", err.Error()
	}

	inf, err := parseINF(text)
	if err != nil {
		return vmINFIndeterminate, "", err.Error()
	}

	providers := inf.values("version", "Provider")
	if len(providers) != 1 {
		return vmINFIndeterminate, "", fmt.Sprintf("%d Provider entries", len(providers))
	}

	provider, err := inf.resolve(providers[0])
	if err != nil {
		return vmINFIndeterminate, "", err.Error()
	}

	vmware := infLower(provider) == "vmware, inc."
	broadcom := infLower(provider) == "broadcom inc."
	if !vmware && !broadcom {
		return vmINFOther, provider, "provider " + provider
	}

	classes := inf.values("version", "Class")
	if len(classes) > 1 {
		return vmINFIndeterminate, "", fmt.Sprintf("%d Class entries", len(classes))
	}

	firmwareClass := len(classes) == 1 && infLower(classes[0]) == "firmware"
	installs := map[string]bool{"defaultinstall": true}
	hardware, firmware := false, false
	for _, name := range inf.modelSections() {
		for _, line := range inf.sections[name] {
			// A model line needs a description, an install section and at least one hardware ID.
			if line.key == "" || len(line.fields) < 2 || line.fields[0] == "" || line.fields[1] == "" {
				continue
			}

			installs[infLower(line.fields[0])] = true
			for _, id := range line.fields[1:] {
				id = infLower(id)
				hardware = hardware || vmINFHardwareID.MatchString(id)
				firmware = firmware || firmwareClass && id == vmINFFirmwareID
			}
		}
	}

	service := false
	for name, lines := range inf.sections {
		if !installService(installs, name) {
			continue
		}

		for _, line := range lines {
			if infLower(line.key) != "addservice" || len(line.fields) == 0 {
				continue
			}

			resolved, err := inf.resolve(line.fields[0])
			if err == nil && slices.Contains(vmINFServices, infLower(resolved)) {
				service = true
			}
		}
	}

	if hardware || vmware && (firmware || service) {
		return vmINFOwned, provider, "provider " + provider
	}

	return vmINFOther, provider, "provider " + provider + " without VMware driver identity"
}
