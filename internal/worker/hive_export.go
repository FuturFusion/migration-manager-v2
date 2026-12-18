package worker

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf16"
)

// hiveExportTimeout bounds one hivexregedit export.
const hiveExportTimeout = 2 * time.Minute

// hiveExportLimit bounds the output of one hivexregedit export, in bytes.
var hiveExportLimit = 64 << 20

// limitedBuffer keeps the first limit bytes written to it. A write past the limit fails when strict is set, and is
// otherwise dropped.
type limitedBuffer struct {
	buf    bytes.Buffer
	limit  int
	strict bool
	over   bool
}

func (b *limitedBuffer) Write(p []byte) (int, error) {
	room := b.limit - b.buf.Len()
	if len(p) <= room {
		return b.buf.Write(p)
	}

	b.over = true
	if b.strict {
		return 0, errors.New("Output limit reached")
	}

	if room > 0 {
		_, _ = b.buf.Write(p[:room])
	}

	return len(p), nil
}

// Registry value types used in hivexregedit exports.
const (
	regSZ       = 1
	regExpandSZ = 2
	regBinary   = 3
	regDWORD    = 4
)

// hiveValue is one registry value of a hivexregedit export.
type hiveValue struct {
	typ  int
	data []byte
}

// hiveKey is one key of a hivexregedit export: its path below the exported key ("" for that key itself, components
// separated by a backslash) and its values by name ("" for the default value).
type hiveKey struct {
	path   string
	values map[string]hiveValue
}

func (k hiveKey) value(name string) (hiveValue, bool) {
	for key, value := range k.values {
		if strings.EqualFold(key, name) {
			return value, true
		}
	}

	return hiveValue{}, false
}

// hiveNameKey maps a name to the same text for every name that strings.EqualFold matches.
func hiveNameKey(name string) string {
	return strings.Map(func(r rune) rune {
		canonical := r
		for next := unicode.SimpleFold(r); next != r; next = unicode.SimpleFold(next) {
			if next < canonical {
				canonical = next
			}
		}

		return canonical
	}, name)
}

// str returns a REG_SZ value as a string.
func (v hiveValue) str() (string, error) {
	return v.stringOfType(regSZ)
}

func (v hiveValue) stringOfType(typ int) (string, error) {
	if v.typ != typ || len(v.data)%2 != 0 {
		return "", fmt.Errorf("Not a string value (type %d, %d bytes)", v.typ, len(v.data))
	}

	units := make([]uint16, 0, len(v.data)/2)
	for i := 0; i < len(v.data); i += 2 {
		units = append(units, uint16(v.data[i])|uint16(v.data[i+1])<<8)
	}

	// A registry string usually ends with a NUL character.
	if len(units) > 0 && units[len(units)-1] == 0 {
		units = units[:len(units)-1]
	}

	decoded := utf16.Decode(units)
	if !slices.Equal(utf16.Encode(decoded), units) || slices.Contains(units, uint16(0)) {
		return "", errors.New("Invalid UTF-16LE string")
	}

	return string(decoded), nil
}

// exportHive runs a hivexregedit export of key from hive and parses it. The export names its keys
// HKLM\<hive file name>, for example HKLM\SYSTEM.
func exportHive(ctx context.Context, hive string, key string, depth int) ([]hiveKey, error) {
	return readHiveExport(ctx, hive, key, depth, false)
}

var missingHivePath = regexp.MustCompile(`^(.+): path not found in this hive at /usr/bin/hivexregedit line [0-9]+\.$`)

// readHiveExport optionally accepts the missing-key response from hivexregedit.
func readHiveExport(ctx context.Context, hive string, key string, depth int, allowMissing bool) ([]hiveKey, error) {
	ctx, cancel := context.WithTimeout(ctx, hiveExportTimeout)
	defer cancel()

	prefix := `HKLM\` + strings.ToUpper(filepath.Base(hive))
	stdout := &limitedBuffer{limit: hiveExportLimit, strict: true}
	stderr := &limitedBuffer{limit: 4096}
	cmd := exec.CommandContext(ctx, "hivexregedit", "--export", "--prefix", prefix, "--max-depth", strconv.Itoa(depth), hive, key)
	cmd.Stdout = stdout
	cmd.Stderr = stderr
	err := runCommandGroup(ctx, cmd, productionCommandPolicy())
	ctxErr := ctx.Err()
	if ctxErr != nil {
		cause := context.Cause(ctx)
		if cause != ctxErr {
			ctxErr = errors.Join(ctxErr, cause)
		}

		err = errors.Join(fmt.Errorf("Registry export interrupted: %w", ctxErr), err)
	}

	// A process exit error can mask the strict writer's error, so always check the limit before parsing.
	if stdout.over {
		return nil, errors.Join(fmt.Errorf("Registry export failed for %s: more than %d bytes", key, hiveExportLimit), err)
	}

	if err != nil {
		if allowMissing && ctx.Err() == nil && !stderr.over && cmd.ProcessState != nil && cmd.ProcessState.ExitCode() == 255 {
			match := missingHivePath.FindStringSubmatch(strings.TrimSpace(stderr.buf.String()))
			if match != nil && strings.TrimPrefix(match[1], `\`) == key && strings.TrimSpace(stdout.buf.String()) == "Windows Registry Editor Version 5.00" {
				return nil, nil
			}
		}

		return nil, fmt.Errorf("Registry export failed for %s: %w (%s)", key, err, strings.TrimSpace(stderr.buf.String()))
	}

	keys, err := parseHiveExport(stdout.buf.String(), prefix+`\`+key)
	if err != nil {
		return nil, fmt.Errorf("Registry export invalid for %s: %w", key, err)
	}

	return keys, nil
}

// parseHiveExport parses a hivexregedit export of the key root. It fails on anything it does not understand.
func parseHiveExport(text string, root string) ([]hiveKey, error) {
	lines := strings.Split(strings.ReplaceAll(text, "\r\n", "\n"), "\n")

	// Join continuation lines: a line ending with a backslash goes on with the next, indented line.
	joined := make([]string, 0, len(lines))
	for i := 0; i < len(lines); i++ {
		line := lines[i]
		if strings.HasPrefix(line, "[") || !strings.HasSuffix(line, `,\`) || i+1 >= len(lines) {
			joined = append(joined, line)
			continue
		}

		var b strings.Builder
		for strings.HasSuffix(line, `,\`) && i+1 < len(lines) {
			b.WriteString(line[:len(line)-1])
			i++
			line = strings.TrimLeft(lines[i], " \t")
		}

		b.WriteString(line)
		joined = append(joined, b.String())
	}

	var keys []hiveKey
	names := map[string]bool{}
	seen := map[string]bool{}
	header := false
	for n, line := range joined {
		switch {
		case line == "":
			continue
		case !header:
			if line != "Windows Registry Editor Version 5.00" {
				return nil, fmt.Errorf("Line %d: missing export header", n+1)
			}

			header = true
		case strings.HasPrefix(line, "[") && strings.HasSuffix(line, "]"):
			full := line[1 : len(line)-1]
			var path string
			switch {
			case strings.EqualFold(full, root):
				path = ""
			case len(full) > len(root)+1 && strings.EqualFold(full[:len(root)+1], root+`\`):
				path = full[len(root)+1:]
			default:
				return nil, fmt.Errorf("Line %d: key %q is outside %q", n+1, full, root)
			}

			if strings.ContainsAny(full, "\x00\r") || strings.Contains(full, `\\`) || strings.HasSuffix(full, `\`) {
				return nil, fmt.Errorf("Line %d: malformed key %q", n+1, full)
			}

			if seen[hiveNameKey(path)] {
				return nil, fmt.Errorf("Line %d: key %q appears twice", n+1, full)
			}

			seen[hiveNameKey(path)] = true
			names = map[string]bool{}
			keys = append(keys, hiveKey{path: path, values: map[string]hiveValue{}})
		default:
			if len(keys) == 0 {
				return nil, fmt.Errorf("Line %d: value outside a key", n+1)
			}

			name, value, err := parseHiveValue(line)
			if err != nil {
				return nil, fmt.Errorf("Line %d: %w", n+1, err)
			}

			key := keys[len(keys)-1]
			if names[hiveNameKey(name)] {
				return nil, fmt.Errorf("Line %d: value %q appears twice", n+1, name)
			}

			names[hiveNameKey(name)] = true
			key.values[name] = value
		}
	}

	if !header {
		return nil, errors.New("Missing export header")
	}

	if len(keys) == 0 || keys[0].path != "" {
		return nil, fmt.Errorf("Missing the exported key %q", root)
	}

	return keys, nil
}

// parseHiveValue parses one value line of a hivexregedit export.
func parseHiveValue(line string) (string, hiveValue, error) {
	var name, rest string
	switch {
	case strings.HasPrefix(line, "@="):
		rest = line[2:]
	case strings.HasPrefix(line, `"`):
		var b strings.Builder
		i := 1
		for ; i < len(line); i++ {
			c := line[i]
			if c == '\\' && i+1 < len(line) {
				if line[i+1] != '\\' && line[i+1] != '"' {
					return "", hiveValue{}, fmt.Errorf("Malformed value name in %q", line)
				}

				i++
				b.WriteByte(line[i])
				continue
			}

			if c == '"' {
				break
			}

			b.WriteByte(c)
		}

		if i >= len(line) || !strings.HasPrefix(line[i+1:], "=") {
			return "", hiveValue{}, fmt.Errorf("Malformed value name in %q", line)
		}

		name = b.String()
		rest = line[i+2:]
	default:
		return "", hiveValue{}, fmt.Errorf("Malformed value line %q", line)
	}

	switch {
	case strings.HasPrefix(rest, "dword:"):
		digits := rest[len("dword:"):]
		if len(digits) != 8 {
			return "", hiveValue{}, fmt.Errorf("Malformed dword %q", rest)
		}

		n, err := strconv.ParseUint(digits, 16, 32)
		if err != nil {
			return "", hiveValue{}, fmt.Errorf("Malformed dword %q", rest)
		}

		data := []byte{byte(n), byte(n >> 8), byte(n >> 16), byte(n >> 24)}
		return name, hiveValue{typ: regDWORD, data: data}, nil
	case strings.HasPrefix(rest, "hex:"):
		data, err := parseHexBytes(rest[len("hex:"):])
		if err != nil {
			return "", hiveValue{}, err
		}

		return name, hiveValue{typ: regBinary, data: data}, nil
	case strings.HasPrefix(rest, "hex("):
		end := strings.Index(rest, "):")
		if end < 0 {
			return "", hiveValue{}, fmt.Errorf("Malformed value data %q", rest)
		}

		typ, err := strconv.ParseUint(rest[len("hex("):end], 16, 32)
		if err != nil {
			return "", hiveValue{}, fmt.Errorf("Malformed value type %q", rest)
		}

		data, err := parseHexBytes(rest[end+2:])
		if err != nil {
			return "", hiveValue{}, err
		}

		// String values are decoded, and so checked, only where they are used.
		return name, hiveValue{typ: int(typ), data: data}, nil
	default:
		return "", hiveValue{}, fmt.Errorf("Unsupported value data %q", rest)
	}
}

// parseHexBytes parses comma-separated two-digit hexadecimal bytes.
func parseHexBytes(text string) ([]byte, error) {
	if text == "" {
		return []byte{}, nil
	}

	parts := strings.Split(text, ",")
	data := make([]byte, 0, len(parts))
	for _, part := range parts {
		if len(part) != 2 {
			return nil, fmt.Errorf("Malformed hexadecimal byte %q", part)
		}

		b, err := hex.DecodeString(part)
		if err != nil {
			return nil, fmt.Errorf("Malformed hexadecimal byte %q", part)
		}

		data = append(data, b[0])
	}

	return data, nil
}
