package nbdkit

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"

	"github.com/FuturFusion/migration-manager/shared/api"
)

type CompressionMethod string

const (
	NoCompression     CompressionMethod = "none"
	ZlibCompression   CompressionMethod = "zlib"
	FastLzCompression CompressionMethod = "fastlz"
	SkipzCompression  CompressionMethod = "skipz"
)

type NbdkitBuilder struct {
	server      string
	username    string
	password    string
	thumbprint  string
	vm          string
	snapshot    string
	filename    string
	compression CompressionMethod
	sdk         string
	policy      api.VMwareDiskPolicy
	provider    api.DiskLibrary
}

func NewNbdkitBuilder() *NbdkitBuilder {
	return &NbdkitBuilder{provider: api.DISKLIBRARY_OPENVDDK}
}

func (b *NbdkitBuilder) Server(server string) *NbdkitBuilder {
	b.server = server
	return b
}

func (b *NbdkitBuilder) Username(username string) *NbdkitBuilder {
	b.username = username
	return b
}

func (b *NbdkitBuilder) Password(password string) *NbdkitBuilder {
	b.password = password
	return b
}

func (b *NbdkitBuilder) Thumbprint(thumbprint string) *NbdkitBuilder {
	b.thumbprint = thumbprint
	return b
}

func (b *NbdkitBuilder) VirtualMachine(vm string) *NbdkitBuilder {
	b.vm = vm
	return b
}

func (b *NbdkitBuilder) Snapshot(snapshot string) *NbdkitBuilder {
	b.snapshot = snapshot
	return b
}

func (b *NbdkitBuilder) Filename(filename string) *NbdkitBuilder {
	b.filename = filename
	return b
}

func (b *NbdkitBuilder) Compression(method CompressionMethod) *NbdkitBuilder {
	b.compression = method
	return b
}

func (b *NbdkitBuilder) SDK(filename string) *NbdkitBuilder {
	b.sdk = filename
	return b
}

func (b *NbdkitBuilder) DiskPolicy(p api.VMwareDiskPolicy, provider api.DiskLibrary) *NbdkitBuilder {
	b.policy = p
	b.provider = provider
	return b
}

type nfcSetting struct {
	key   string
	name  string
	value int
}

func nfcOverrides(p api.VMwareDiskPolicy) []nfcSetting {
	settings := []nfcSetting{
		{"OpenVDDK.nbd.sessions", "nfc_sessions", p.NFCSessions},
		{"OpenVDDK.nbd.inFlight", "nfc_requests_in_flight", p.NFCRequestsInFlight},
		{"vixDiskLib.nfcAio.Session.BufSizeIn64KB", "nfc_buffer_size_64kb", p.NFCBufferSizeIn64KB},
		{"vixDiskLib.nfcAio.Session.BufCount", "nfc_buffer_count", p.NFCBufferCount},
		{"OpenVDDK.nbd.readAheadKB", "nfc_read_ahead_kb", p.NFCReadAheadKB},
		{"OpenVDDK.nbd.readAheadDepth", "nfc_read_ahead_depth", p.NFCReadAheadDepth},
	}

	return slices.DeleteFunc(settings, func(s nfcSetting) bool { return s.value == 0 })
}

// retryFilterArgs are the parameters of nbdkit's retry filter: up to three reopens, after 2 s, 4 s and 8 s (#183).
var retryFilterArgs = []string{"retries=3", "retry-delay=2", "retry-exponential=yes"}

// copyRequestSize is the nbdcopy request size of a full copy behind the retry filter. The filter serves one request
// at a time; 4 MiB requests keep the NFC sessions of OpenVDDK busy (lab #183: no cost, against 7.2 % at the default).
const copyRequestSize = 4 << 20

func configBytes(p api.VMwareDiskPolicy, vddkTmp string) []byte {
	var buf bytes.Buffer
	for _, s := range nfcOverrides(p) {
		// -1 (read-ahead off) is OpenVDDK's 0; Resolve allows no other negative value.
		fmt.Fprintf(&buf, "%s = \"%d\"\n", s.key, max(s.value, 0))
	}

	if vddkTmp != "" {
		fmt.Fprintf(&buf, "tmpDirectory = \"%s\"\n", vddkTmp)
	}

	return buf.Bytes()
}

func (b *NbdkitBuilder) Build() (*NbdkitServer, error) {
	return b.build(os.WriteFile)
}

func (b *NbdkitBuilder) build(writeFile func(string, []byte, os.FileMode) error) (*NbdkitServer, error) {
	p, err := b.policy.Resolve(b.provider)
	if err != nil {
		return nil, err
	}

	tmp, err := os.MkdirTemp("", "migratekit-")
	if err != nil {
		return nil, err
	}

	built := false
	defer func() {
		if built {
			return
		}

		err := os.RemoveAll(tmp)
		if err != nil {
			slog.Warn("Failed to remove the nbdkit folder", slog.String("path", tmp), slog.Any("error", err))
		}
	}()

	socket := fmt.Sprintf("%s/nbdkit.sock", tmp)
	pidFile := fmt.Sprintf("%s/nbdkit.pid", tmp)

	pwFile := filepath.Join(tmp, "password")
	err = writeFile(pwFile, []byte(b.password), 0o600)
	if err != nil {
		return nil, err
	}

	var vddkTmp string
	if b.provider == api.DISKLIBRARY_VMWARE {
		// VMware's library keeps per-VM state in its temporary directory. A second reader cannot
		// create that state and falls back to NBD (#211), so give each nbdkit start its own directory.
		vddkTmp, err = filepath.Abs(filepath.Join(tmp, "vddk-tmp"))
		if err != nil {
			return nil, err
		}

		if strings.ContainsAny(vddkTmp, "\"\r\n") {
			return nil, errors.New("VDDK temporary directory path contains a double quote or line break")
		}

		err = os.Mkdir(vddkTmp, 0o700)
		if err != nil {
			return nil, err
		}
	}

	// OpenVDDK keeps no state across a lost connection, so the retry filter reopens the disk after a failed request
	// (#183). After a reopen the VMware library falls back to clear-text NBD: it gets no filter.
	retry := b.provider == api.DISKLIBRARY_OPENVDDK

	args := []string{
		"--exit-with-parent",
		"--readonly",
		"--foreground",
		fmt.Sprintf("--unix=%s", socket),
		fmt.Sprintf("--pidfile=%s", pidFile),
		"-v",
		"-D",
		"nbdkit.backend.datapath=0",
		"-D",
		"vddk.datapath=0",
	}

	if retry {
		args = append(args, "--filter=retry")
	}

	args = append(args,
		"vddk",
		fmt.Sprintf("server=%s", b.server),
		fmt.Sprintf("user=%s", b.username),
		fmt.Sprintf("password=+%s", pwFile),
		fmt.Sprintf("thumbprint=%s", b.thumbprint),
		fmt.Sprintf("compression=%s", b.compression),
		fmt.Sprintf("vm=moref=%s", b.vm),
		fmt.Sprintf("snapshot=%s", b.snapshot),
		fmt.Sprintf("libdir=%s", b.sdk),
		"transports="+strings.Join(p.Transports, ":"),
	)

	if retry {
		args = append(args, retryFilterArgs...)
	}

	data := configBytes(p, vddkTmp)
	if len(data) > 0 {
		path := filepath.Join(tmp, "vddk.conf")
		err = writeFile(path, data, 0o600)
		if err != nil {
			return nil, err
		}

		args = append(args, "config="+path)
	}
	args = append(args, b.filename)

	built = true
	return &NbdkitServer{
		cmd:      exec.Command("nbdkit", args...),
		socket:   socket,
		pidFile:  pidFile,
		vm:       b.vm,
		disk:     b.filename,
		provider: b.provider,
		policy:   p,
		cacheDir: tmp,
		stderr:   stderrWriter{retry: retry},
	}, nil
}
