package api

import (
	"bytes"
	"crypto/tls"
	"encoding/json"
	"net/http"
	"os"
	"testing"

	incusTLS "github.com/lxc/incus/v7/shared/tls"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/util"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// mismatchedPair returns a certificate and a key that both decode as PEM but do not belong together.
func mismatchedPair(t *testing.T) api.SystemCertificatePost {
	t.Helper()

	first := newCertPair(t)
	second := newCertPair(t)
	_, err := tls.X509KeyPair([]byte(first.Cert), []byte(second.Key))
	require.Error(t, err)

	return api.SystemCertificatePost{Cert: first.Cert, Key: second.Key}
}

// otherCert returns a PEM certificate that is not the server certificate.
func otherCert(t *testing.T) []byte {
	t.Helper()

	return []byte(newCertPair(t).Cert)
}

// serverFiles is the content of the server certificate files; ca is nil when server.ca does not exist.
type serverFiles struct {
	cert []byte
	key  []byte
	ca   []byte
}

func readServerFiles(t *testing.T) serverFiles {
	t.Helper()

	var files serverFiles
	var err error

	files.cert, err = os.ReadFile(util.VarPath("server.crt"))
	require.NoError(t, err)

	files.key, err = os.ReadFile(util.VarPath("server.key"))
	require.NoError(t, err)

	files.ca, err = os.ReadFile(util.VarPath("server.ca"))
	if err != nil {
		_, statErr := os.Lstat(util.VarPath("server.ca"))
		require.ErrorIs(t, statErr, os.ErrNotExist)
		files.ca = nil
	}

	return files
}

func writeServerFile(t *testing.T, name string, content []byte) {
	t.Helper()

	require.NoError(t, os.WriteFile(util.VarPath(name), content, 0o600))
}

func appendServerFile(t *testing.T, name string, content []byte) {
	t.Helper()

	old, err := os.ReadFile(util.VarPath(name))
	require.NoError(t, err)
	writeServerFile(t, name, append(old, content...))
}

// reloadServerCert loads the server certificate files into memory, as the daemon does at start.
func reloadServerCert(t *testing.T, d *Daemon) {
	t.Helper()

	cert, err := incusTLS.KeyPairAndCA(d.os.VarDir, "server", incusTLS.CertServer, true)
	require.NoError(t, err)
	d.serverCert = cert
}

// replaceLocked calls replaceServerCert as its callers do, with configLock held.
func replaceLocked(d *Daemon, cfg api.SystemCertificatePost) error {
	d.configLock.Lock()
	defer d.configLock.Unlock()

	return d.replaceServerCert(cfg)
}

func TestReplaceServerCertRestoresTheCA(t *testing.T) {
	d := daemonSetup(t)

	// A trailing newline makes any re-encoding of the old files visible.
	appendServerFile(t, "server.crt", []byte("\n"))
	appendServerFile(t, "server.key", []byte("\n"))
	writeServerFile(t, "server.ca", otherCert(t))
	reloadServerCert(t, d)
	require.NotNil(t, d.serverCert.CA())

	before := readServerFiles(t)
	old := d.serverCert

	require.Error(t, replaceLocked(d, mismatchedPair(t)))

	// The files are checked before any new load, which could generate missing files.
	require.Equal(t, before, readServerFiles(t))
	require.Same(t, old, d.serverCert)

	reloadServerCert(t, d)
	require.NotNil(t, d.serverCert.CA())
}

func TestReplaceServerCertRestoresADiskOnlyCA(t *testing.T) {
	d := daemonSetup(t)
	require.Nil(t, d.serverCert.CA())

	// The CA file exists on disk only, not in the certificate in memory.
	writeServerFile(t, "server.ca", otherCert(t))
	before := readServerFiles(t)
	old := d.serverCert

	require.Error(t, replaceLocked(d, mismatchedPair(t)))

	require.Equal(t, before, readServerFiles(t))
	require.Same(t, old, d.serverCert)
	require.Nil(t, d.serverCert.CA())
}

func TestReplaceServerCertKeepsTheChain(t *testing.T) {
	d := daemonSetup(t)
	appendServerFile(t, "server.crt", otherCert(t))
	reloadServerCert(t, d)
	require.Len(t, d.serverCert.KeyPair().Certificate, 2)

	before := readServerFiles(t)
	old := d.serverCert

	require.Error(t, replaceLocked(d, mismatchedPair(t)))

	require.Equal(t, before, readServerFiles(t))
	require.Same(t, old, d.serverCert)
	require.Len(t, d.serverCert.KeyPair().Certificate, 2)
}

func TestReplaceServerCertWithoutCAKeepsNoCA(t *testing.T) {
	d := daemonSetup(t)
	before := readServerFiles(t)
	require.Nil(t, before.ca)

	require.Error(t, replaceLocked(d, mismatchedPair(t)))

	require.Equal(t, before, readServerFiles(t))
}

func TestReplaceServerCertRefusesUnreadableFiles(t *testing.T) {
	t.Run("missingCert", func(t *testing.T) {
		d := daemonSetup(t)
		key, err := os.ReadFile(util.VarPath("server.key"))
		require.NoError(t, err)
		require.NoError(t, os.Remove(util.VarPath("server.crt")))

		require.ErrorContains(t, replaceLocked(d, newCertPair(t)), "Failed to read existing server certificate")

		_, err = os.Lstat(util.VarPath("server.crt"))
		require.ErrorIs(t, err, os.ErrNotExist)
		after, err := os.ReadFile(util.VarPath("server.key"))
		require.NoError(t, err)
		require.Equal(t, key, after)
	})

	t.Run("missingKey", func(t *testing.T) {
		d := daemonSetup(t)
		cert, err := os.ReadFile(util.VarPath("server.crt"))
		require.NoError(t, err)
		require.NoError(t, os.Remove(util.VarPath("server.key")))

		require.ErrorContains(t, replaceLocked(d, newCertPair(t)), "Failed to read existing server key")

		_, err = os.Lstat(util.VarPath("server.key"))
		require.ErrorIs(t, err, os.ErrNotExist)
		after, err := os.ReadFile(util.VarPath("server.crt"))
		require.NoError(t, err)
		require.Equal(t, cert, after)
	})

	t.Run("caDirectory", func(t *testing.T) {
		d := daemonSetup(t)
		before := readServerFiles(t)
		require.NoError(t, os.Mkdir(util.VarPath("server.ca"), 0o755))

		require.ErrorContains(t, replaceLocked(d, newCertPair(t)), "Failed to read existing server CA")

		info, err := os.Lstat(util.VarPath("server.ca"))
		require.NoError(t, err)
		require.True(t, info.IsDir())
		cert, err := os.ReadFile(util.VarPath("server.crt"))
		require.NoError(t, err)
		require.Equal(t, before.cert, cert)
		key, err := os.ReadFile(util.VarPath("server.key"))
		require.NoError(t, err)
		require.Equal(t, before.key, key)
	})
}

func TestReplaceServerCertInstallsAndRemovesTheCA(t *testing.T) {
	d := daemonSetup(t)
	writeServerFile(t, "server.ca", otherCert(t))
	reloadServerCert(t, d)
	old := d.serverCert
	pair := newCertPair(t)

	require.NoError(t, replaceLocked(d, pair))

	files := readServerFiles(t)
	require.Equal(t, pair.Cert, string(files.cert))
	require.Equal(t, pair.Key, string(files.key))
	require.Nil(t, files.ca)
	require.NotSame(t, old, d.serverCert)
	require.Equal(t, pair.Cert, string(d.serverCert.PublicKey()))
}

func TestCertificateUpdateRestoresTheFiles(t *testing.T) {
	d := daemonSetup(t)
	writeServerFile(t, "server.ca", otherCert(t))
	reloadServerCert(t, d)
	before := readServerFiles(t)

	client, srvURL := startTestDaemon(t, d, []APIEndpoint{systemCertificateCmd}, nil)
	body, err := json.Marshal(mismatchedPair(t))
	require.NoError(t, err)

	statusCode, _ := probeAPI(t, client, http.MethodPost, srvURL+"/1.0/system/certificate", bytes.NewBuffer(body), nil)
	require.Equal(t, http.StatusInternalServerError, statusCode)
	require.Equal(t, before, readServerFiles(t))
}

func TestServerCertRestoreWithoutCA(t *testing.T) {
	daemonSetup(t)
	change, err := snapshotServerCertFiles()
	require.NoError(t, err)
	require.False(t, change.hadCA)

	// write never removes an absent CA; this flag combination tests the hadCA guard of restore on its own.
	change.caRemoveAttempted = true
	require.NoError(t, change.restore())

	_, err = os.Lstat(util.VarPath("server.ca"))
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestServerCertRestoreErrors(t *testing.T) {
	daemonSetup(t)
	writeServerFile(t, "server.ca", otherCert(t))
	change, err := snapshotServerCertFiles()
	require.NoError(t, err)

	// A directory in place of each file makes each restore write fail.
	for _, path := range []string{change.certPath, change.keyPath, change.caPath} {
		require.NoError(t, os.Remove(path))
		require.NoError(t, os.Mkdir(path, 0o700))
	}

	// Nothing was attempted, so nothing is restored.
	require.NoError(t, change.restore())

	// Every attempted file is restored, also after an earlier failure, and every error is reported.
	change.certWriteAttempted = true
	change.keyWriteAttempted = true
	change.caRemoveAttempted = true
	err = change.restore()
	require.ErrorContains(t, err, change.certPath)
	require.ErrorContains(t, err, change.keyPath)
	require.ErrorContains(t, err, change.caPath)
}
