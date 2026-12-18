package nbdkit

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/FuturFusion/migration-manager/internal/migratekit/importerr"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// ErrTransportPolicy marks a disk opened with a transport outside the source policy.
var ErrTransportPolicy = errors.New("Disk transport not allowed")

func parseTransport(line string) (string, bool) {
	_, msg, ok := strings.Cut(line, ": debug: ")
	if !ok {
		return "", false
	}

	mode, found := strings.CutPrefix(msg, "transport mode: ")
	if !found {
		return "", false
	}

	return mode, true
}

// finding is one stderr line that tells what the disk library did for this disk.
type finding struct {
	operation string
	code      int
	class     importerr.Class
	text      string
}

// loginRefused reports whether the finding is a login that the source refused (#466).
func (f finding) loginRefused() bool {
	return f.text == loginRefusalText
}

// loginRefusalPattern matches a stderr record with which a disk library reports that the source refused its login.
type loginRefusalPattern struct {
	provider api.DiskLibrary
	line     *regexp.Regexp
}

// loginRefusalPatterns hold one row per disk library; a nil row matches nothing. The rows come from lab captures of a
// wrong password at vCenter and at ESXi (2026-12-15). A privilege denial, a refused or lost host connection (14009), a
// thumbprint mismatch, an NFC capacity or session error, a missing disk, and a bare ConnectEx or unknown error must not
// match (#466).
var loginRefusalPatterns = []loginRefusalPattern{
	// OpenVDDK names the refused login in the sentence of its open failure; a privilege denial is its error 13.
	{provider: api.DISKLIBRARY_OPENVDDK, line: regexp.MustCompile(`VixDiskLib_Open: Cannot open disk .+\. Error 3014 \([^)]*\): authentication failed: `)},

	// The VMware library names it only in two debug sentences, before its open failure: that failure, error 3014
	// "Insufficient permissions in the host operating system", is the same for a privilege denial. A disk file name
	// can hold any text, so the row matches only those two sentences.
	{provider: api.DISKLIBRARY_VMWARE, line: regexp.MustCompile(`Cannot use advanced transport modes for [^ ]+/moref=[^ /]+/: Invalid user name or password\.|VixDiskLib_OpenEx: Failed to start session\. Invalid user name or password\.`)},
}

// loginRefusalText replaces a matched record, which can name the user, in the diagnosis and the log.
const loginRefusalText = "The disk library reported that the source refused the login"

// parseLoginRefusal matches a stderr record against the login refusal rows of its disk library.
func parseLoginRefusal(provider api.DiskLibrary, line string) (finding, bool) {
	for _, pattern := range loginRefusalPatterns {
		if pattern.provider == provider && pattern.line != nil && pattern.line.MatchString(line) {
			return finding{operation: "open", class: importerr.Terminal, text: loginRefusalText}, true
		}
	}

	return finding{}, false
}

// findingTextLimit bounds the library sentence that a finding keeps.
const findingTextLimit = 300

// codeAfter returns the number that follows the first mark after start, when " (" follows the number.
func codeAfter(line string, start string, mark string) (int, bool) {
	_, rest, ok := strings.Cut(line, start)
	if !ok {
		return 0, false
	}

	_, rest, ok = strings.Cut(rest, mark)
	if !ok {
		return 0, false
	}

	digits, _, ok := strings.Cut(rest, " (")
	if !ok {
		return 0, false
	}

	code, err := strconv.Atoi(digits)
	if err != nil || code < 0 {
		return 0, false
	}

	return code, true
}

// readSentence is the start of a failed Read or ReadAsync sentence of OpenVDDK (docs/MESSAGES.md).
var readSentence = regexp.MustCompile(`\bRead(Async)? [0-9]+ sectors at [0-9]+ of `)

// readFailure returns the code and the start of a failed Read or ReadAsync sentence of OpenVDDK.
func readFailure(line string) (int, int, bool) {
	loc := readSentence.FindStringIndex(line)
	if loc == nil {
		return 0, 0, false
	}

	start := loc[0]
	code, ok := codeAfter(line[start:], " sectors at ", " failed: error ")
	return code, start, ok
}

// parseOpenVDDK matches the failure lines of OpenVDDK, whose warnings carry the code of the failed call.
func parseOpenVDDK(line string) (finding, bool) {
	openCode, openFailed := codeAfter(line, "Cannot open disk ", ". Error ")
	readCode, readStart, readFailed := readFailure(line)
	ended := strings.Index(line, "The ESXi host ended the NFC session for this disk")
	pinned := strings.Index(line, "certificate thumbprint does not match the pinned value")
	opened := strings.Index(line, "Cannot open disk ")

	var f finding
	start := opened
	switch {
	case ended >= 0:
		// Only this line confirms that the host refused the session for capacity.
		f = finding{operation: "read", code: 1, class: importerr.Capacity}
		start = ended
	case pinned >= 0:
		f = finding{operation: "open", code: openCode, class: importerr.Terminal}
		if opened < 0 {
			start = pinned
		}
	case openFailed && openCode == 14009:
		// A refused or lost connection to the host can pass.
		f = finding{operation: "open", code: openCode, class: importerr.Transient}
	case openFailed:
		f = finding{operation: "open", code: openCode, class: importerr.Terminal}
	case readFailed && readCode == 14009:
		f = finding{operation: "read", code: readCode, class: importerr.Transient}
		start = readStart
	case readFailed:
		f = finding{operation: "read", code: readCode}
		start = readStart
	default:
		return finding{}, false
	}

	// The sentence starts after the library name; a line without it starts at the matched sentence.
	_, text, found := strings.Cut(line, "OpenVDDK: ")
	if !found {
		text = line[start:]
	}

	f.text = strings.ToValidUTF8(text[:min(len(text), findingTextLimit)], "")
	return f, true
}

// parseDiagnosis matches a stderr line against the known failure lines; the payload can stand anywhere in the line.
func parseDiagnosis(provider api.DiskLibrary, line string) (finding, bool) {
	f, ok, _ := diagnoseRecord(provider, line, "")
	return f, ok
}

// ContainsLoginRefusal checks client output for an echoed refusal. Only the server reports it.
func ContainsLoginRefusal(output string) bool {
	for _, row := range loginRefusalPatterns {
		if row.line != nil {
			for line := range strings.SplitSeq(output, "\n") {
				if row.line.MatchString(line) {
					return true
				}
			}
		}
	}

	return false
}

// diagnoseRecord matches a stderr record; the disk name of the server is masked for the login refusal rows, so that a
// name that holds a refusal sentence does not match.
func diagnoseRecord(provider api.DiskLibrary, line string, disk string) (finding, bool, bool) {
	masked := line
	if disk != "" {
		masked = strings.ReplaceAll(line, disk, "<disk>")
	}

	// A refused login wins over every other rule of the line (#466).
	f, ok := parseLoginRefusal(provider, masked)
	if ok {
		return f, true, true
	}

	f, ok = otherDiagnosis(provider, line)
	return f, ok, false
}

func otherDiagnosis(provider api.DiskLibrary, line string) (finding, bool) {
	if provider == api.DISKLIBRARY_OPENVDDK {
		f, ok := parseOpenVDDK(line)
		if ok {
			return f, true
		}
	}

	// The VMware library names no cause: a capacity refusal is not confirmed.
	if provider == api.DISKLIBRARY_VMWARE && strings.Contains(line, "NFC_SESSION_ERROR") {
		return finding{operation: "read", class: importerr.Transient}, true
	}

	// The plugin names the failed call for both libraries, with no code; its failure lines are nbdkit error lines.
	if !strings.Contains(line, ": error: ") {
		return finding{}, false
	}

	for _, mark := range []string{"VixDiskLib_ConnectEx: ", "VixDiskLib_Open: "} {
		if strings.Contains(line, mark) {
			return finding{operation: "open"}, true
		}
	}

	for _, mark := range []string{"asynchronous read failed", "VixDiskLib_ReadAsync: ", "VixDiskLib_Wait: "} {
		if strings.Contains(line, mark) {
			return finding{operation: "read"}, true
		}
	}

	return finding{}, false
}

type stderrWriter struct {
	log      *slog.Logger
	disk     string
	provider api.DiskLibrary
	allowed  []string
	kill     func() error
	// retry is set by the builder when nbdkit runs behind the retry filter; it does not change.
	retry bool

	// stream serializes framing and handling, including the kill callback.
	stream  sync.Mutex
	record  []byte
	discard bool

	// Snapshots need only mu, even while a kill or a log call is in progress.
	mu         sync.Mutex
	violation  error
	incomplete bool
	tail       [32 * 1024]byte
	next       int
	size       int

	// refused reports the refusal of the armed login permission; a matched refusal record calls it once (#466).
	refused func()

	// The diagnosis keeps the first finding of the highest class; opened is set by a transport report.
	found    finding
	line     string
	matches  int
	opened   bool
	oversize bool
	killed   bool

	// terminalOpen is the first open behind the retry filter that is classed Terminal; nothing clears it.
	terminalOpen finding
	terminalLine string
}

func (w *stderrWriter) Write(p []byte) (int, error) {
	w.stream.Lock()
	defer w.stream.Unlock()

	n := len(p)
	for len(p) > 0 {
		part, rest, lf := bytes.Cut(p, []byte{'\n'})
		if !w.discard && len(part) > 8*1024-len(w.record) {
			w.appendTail(w.record)
			w.discard = true
			w.mu.Lock()
			w.oversize = true
			w.mu.Unlock()
		}
		if w.discard {
			w.appendTail(part)
		} else {
			w.record = append(w.record, part...)
		}
		if !lf {
			break
		}

		if !w.discard {
			w.handle(string(w.record))
		}
		w.appendTail([]byte{'\n'})
		w.record = w.record[:0]
		w.discard = false
		p = rest
	}

	return n, nil
}

// finish handles a last record that has no line end. It runs once the stderr stream has ended.
func (w *stderrWriter) finish() {
	w.stream.Lock()
	defer w.stream.Unlock()

	if !w.discard && len(w.record) > 0 {
		w.handle(string(w.record))
	}

	w.record = w.record[:0]
	w.discard = false
}

func (w *stderrWriter) appendTail(p []byte) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if len(p) > len(w.tail) {
		p = p[len(p)-len(w.tail):]
	}

	n := copy(w.tail[w.next:], p)
	copy(w.tail[:], p[n:])
	w.next = (w.next + len(p)) % len(w.tail)
	w.size = min(len(w.tail), w.size+len(p))
}

func (w *stderrWriter) handle(line string) {
	log := w.log
	if log == nil {
		log = slog.Default()
	}

	f, ok, matched := diagnoseRecord(w.provider, line, w.disk)
	mode, reported := parseTransport(line)
	forbidden := reported && !slices.Contains(w.allowed, mode)
	if matched {
		line, mode = loginRefusalText, "[redacted]"
	}

	w.appendTail([]byte(line))
	if forbidden {
		w.mu.Lock()
		first := w.violation == nil
		if first {
			w.violation = fmt.Errorf("%w: the disk library used transport %q for disk %q, the source allows %s",
				ErrTransportPolicy, mode, w.disk, strings.Join(w.allowed, ", "))
		}
		w.mu.Unlock()

		if first && w.kill != nil {
			if err := w.kill(); err != nil {
				log.Error("Failed to kill nbdkit after transport policy violation", "error", err)
			}
		}

		if first {
			log.Error("Disk transport not allowed", "mode", mode)
		}
	}

	if reported {
		// The plugin reports the transport only after the library opened the disk.
		w.mu.Lock()
		w.opened = true
		if w.retry {
			// A successful open, also a reopen of the retry filter: the failures before it no longer rate a later one.
			w.found = finding{}
			w.line = ""
			w.matches = 0
		}
		w.mu.Unlock()
		log.Info("VDDK transport reported", "mode", mode)
		if mode == "nbd" {
			log.Warn("NBD transfers disk data in clear text", "mode", mode)
		}
	}

	// One record can latch a refused open behind the retry filter and match an armed login refusal (#466): both
	// end nbdkit with one kill, before the report and before any log call, so that a slow call gives the filter no
	// time to sign in again.
	var report func()
	latch, wasLatched := false, false
	if ok {
		w.mu.Lock()
		// Behind the retry filter every reopen signs in again: a refused open must end nbdkit before the next one.
		wasLatched = w.terminalOpen.operation != ""
		latch = w.retry && f.operation == "open" && f.class == importerr.Terminal && !wasLatched
		if latch {
			w.terminalOpen = f
			w.terminalLine = line[:min(len(line), findingTextLimit)]
		}

		if w.matches == 0 || f.class > w.found.class || (f.class == w.found.class && w.found.code == 0 && f.code != 0) {
			w.found = f
			w.line = line[:min(len(line), findingTextLimit)]
		}

		if matched {
			report, w.refused = w.refused, nil
		}

		w.matches++
		w.mu.Unlock()
	}

	// The report runs outside w.mu, also when another finding already won; an earlier latch already ended nbdkit.
	var killErr error
	if !forbidden && (latch || (report != nil && !wasLatched)) && w.kill != nil {
		killErr = w.kill()
	}

	if report != nil {
		report()
	}

	if latch {
		log.Error("Disk open refused behind the retry filter", "code", f.code)
	}

	if killErr != nil {
		log.Error("Failed to kill nbdkit after a refused disk open", "error", killErr)
	}

	log.Debug("nbdkit stderr", "line", line)
}

// markKilled records that MMv2 ended the process; nothing clears it.
func (w *stderrWriter) markKilled() {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.killed = true
}

// diagnosis returns the findings so far and whether MMv2 killed the process.
func (w *stderrWriter) diagnosis() (importerr.Diagnosis, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()

	found, line := w.found, w.line
	if w.terminalOpen.operation != "" {
		found, line = w.terminalOpen, w.terminalLine
	}

	return importerr.Diagnosis{
		Operation: found.operation,
		Code:      found.code,
		Class:     found.class,
		Text:      found.text,
		Line:      strings.ToValidUTF8(line, ""),
		Opened:    w.opened,
		Complete:  !w.oversize && !w.incomplete,
	}, w.killed
}

func (w *stderrWriter) snapshot() (error, string) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.size < len(w.tail) {
		return w.violation, string(w.tail[:w.size])
	}

	return w.violation, string(w.tail[w.next:]) + string(w.tail[:w.next])
}
