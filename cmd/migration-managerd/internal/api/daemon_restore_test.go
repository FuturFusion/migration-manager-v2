//go:build linux && cgo

package api

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	incusTLS "github.com/lxc/incus/v7/shared/tls"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/db"
	"github.com/FuturFusion/migration-manager/internal/server/sys"
	"github.com/FuturFusion/migration-manager/internal/util"
	"github.com/FuturFusion/migration-manager/shared/api"
)

const (
	restoreKept    = "abcdefab-1234-4567-89ab-123456789abc"
	restoreOmitted = "bacdefab-1234-4567-89ab-123456789abc"
)

func restoreSource(t *testing.T) string {
	t.Helper()
	return restoreSourceWithBase(t, "data")
}

func restoreSourceWithBase(t *testing.T, base string) string {
	t.Helper()
	src := filepath.Join(t.TempDir(), base)
	dir := filepath.Join(src, "database")
	require.NoError(t, os.MkdirAll(dir, 0o755))
	cert, key, err := incusTLS.GenerateMemCert(false, false)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(src, "server.crt"), cert, 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(src, "server.key"), key, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(src, "config.yml"), []byte("{}\n"), 0o644))

	node, _, err := db.OpenDatabase(dir, true)
	require.NoError(t, err)
	_, err = node.DB.ExecContext(t.Context(), `INSERT INTO batches
		(name, status, status_message, include_expression, constraints, start_date, defaults, config)
		VALUES ('test', ?, '', 'true', '[]', CURRENT_TIMESTAMP, '{}', '{}')`, api.BATCHSTATUS_RUNNING)
	require.NoError(t, err)

	for _, id := range []string{restoreKept, restoreOmitted} {
		folder := filepath.Join(src, "artifacts", id)
		require.NoError(t, os.MkdirAll(folder, 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(folder, "file"), []byte(id), 0o755))
		_, err = node.DB.ExecContext(t.Context(), `INSERT INTO artifacts (uuid, type, properties, last_updated)
			VALUES (?, 'sdk', '{}', CURRENT_TIMESTAMP)`, id)
		require.NoError(t, err)
	}

	require.NoError(t, node.Close())
	return src
}

func restoreSourceV29(t *testing.T) string {
	t.Helper()
	src := restoreSource(t)
	node, _, err := db.OpenDatabase(filepath.Join(src, "database"), false)
	require.NoError(t, err)

	// Undo update 30 and its schema history entry.
	_, err = node.DB.ExecContext(t.Context(), `
		ALTER TABLE queue DROP COLUMN heartbeat_capable;
		UPDATE schema SET version = 29 WHERE version = 30;
		DELETE FROM mmv2_schema_history WHERE version = 30;
	`)
	require.NoError(t, err)
	version, err := node.SchemaVersion(t.Context())
	require.NoError(t, err)
	require.Equal(t, int64(29), version)
	require.NoError(t, node.Close())
	return src
}

func restoreTarball(t *testing.T, src string, exclude ...string) []byte {
	t.Helper()
	var buf bytes.Buffer
	require.NoError(t, util.CreateTarballWriter(t.Context(), &buf, src, exclude...))
	return buf.Bytes()
}

type restoreFixture struct {
	d    *Daemon
	root string
	live string
}

func newRestoreFixture(t *testing.T) *restoreFixture {
	t.Helper()
	return newRestoreFixtureWithBase(t, "data")
}

func newRestoreFixtureWithBase(t *testing.T, base string) *restoreFixture {
	t.Helper()
	root := t.TempDir()
	live := filepath.Join(root, base)
	cache := filepath.Join(root, "cache")
	require.NoError(t, os.Mkdir(live, 0o700))
	require.NoError(t, os.Mkdir(cache, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(live, "sentinel"), []byte("original"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(root, "guard"), []byte("sibling"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(cache, "guard"), []byte("cached"), 0o600))
	d := &Daemon{os: &sys.OS{VarDir: live, CacheDir: cache}}
	return &restoreFixture{d: d, root: root, live: live}
}

func (f *restoreFixture) upload() string {
	return filepath.Join(f.d.os.CacheDir, "backup.tar.gz")
}

func restoreTree(t *testing.T, root string) []string {
	t.Helper()
	var names []string
	err := filepath.WalkDir(root, func(name string, _ os.DirEntry, err error) error {
		names = append(names, name)
		return err
	})
	require.NoError(t, err)
	return names
}

func checkRestoreFile(t *testing.T, name string, want string) {
	t.Helper()
	data, err := os.ReadFile(name)
	require.NoError(t, err)
	require.Equal(t, want, string(data))
}

// Hold the inode open so that recreating the sentinel cannot satisfy the identity check.
func (f *restoreFixture) beforeUpload(t *testing.T) func() {
	t.Helper()
	before := restoreTree(t, f.root)
	name := filepath.Join(f.live, "sentinel")
	file, err := os.Open(name)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, file.Close()) })

	return func() {
		t.Helper()
		original, err := file.Stat()
		require.NoError(t, err)
		current, err := os.Lstat(name)
		require.NoError(t, err)
		require.True(t, os.SameFile(original, current))
		checkRestoreFile(t, name, "original")
		checkRestoreFile(t, filepath.Join(f.root, "guard"), "sibling")
		checkRestoreFile(t, filepath.Join(f.root, "cache", "guard"), "cached")
		require.Equal(t, before, restoreTree(t, f.root))
		_, err = os.Lstat(f.upload())
		require.ErrorIs(t, err, os.ErrNotExist)
		changed, err := f.d.restoreBackup(t.Context())
		require.NoError(t, err)
		require.False(t, changed)
	}
}

func (f *restoreFixture) refuse(t *testing.T, data []byte, want ...string) {
	t.Helper()
	check := f.beforeUpload(t)
	require.NoError(t, os.WriteFile(f.upload(), data, 0o600))
	changed, err := f.d.restoreBackup(t.Context())
	check()
	require.False(t, changed)
	for _, part := range want {
		require.ErrorContains(t, err, part)
	}
}

func TestRestoreBackupSchemaUpgrade(t *testing.T) {
	f := newRestoreFixture(t)
	data := restoreTarball(t, restoreSourceV29(t))
	require.NoError(t, os.WriteFile(f.upload(), data, 0o600))
	changed, err := f.d.restoreBackup(t.Context())
	require.NoError(t, err)
	require.True(t, changed)

	node, changed, err := db.OpenDatabase(filepath.Join(f.live, "database"), true)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, node.Close()) })
	require.False(t, changed)
	version, err := node.SchemaVersion(t.Context())
	require.NoError(t, err)
	require.Equal(t, int64(db.MaxSupportedSchema()), version)
}

func TestRestoreBackupRoundTrip(t *testing.T) {
	for _, base := range []string{"data", "migration-manager"} {
		checkRestoreRoundTrip(t, base)
	}
}

func checkRestoreRoundTrip(t *testing.T, base string) {
	t.Helper()
	src := restoreSourceWithBase(t, base)
	for _, exclude := range []bool{false, true} {
		var exclusions []string
		label := "all"
		if exclude {
			label = "selected"
			exclusions = []string{filepath.Join("artifacts", restoreOmitted)}
		}

		t.Run(base+"/"+label, func(t *testing.T) {
			f := newRestoreFixtureWithBase(t, base)
			data := restoreTarball(t, src, exclusions...)
			require.NoError(t, os.WriteFile(f.upload(), data, 0o600))
			changed, err := f.d.restoreBackup(t.Context())
			require.NoError(t, err)
			require.False(t, changed)
			require.NoFileExists(t, filepath.Join(f.live, "sentinel"))
			require.NoFileExists(t, f.upload())
			require.NoFileExists(t, filepath.Join(f.d.os.CacheDir, "restore.tar.gz"))
			entries, err := os.ReadDir(f.root)
			require.NoError(t, err)
			require.Len(t, entries, 3)

			artifact := filepath.Join(f.live, "artifacts", restoreKept)
			checkRestoreFile(t, filepath.Join(artifact, "file"), restoreKept)
			for name, mode := range map[string]os.FileMode{
				f.live:                              0o700,
				artifact:                            0o700,
				filepath.Join(artifact, "file"):     0o600,
				filepath.Join(f.live, "config.yml"): 0o600,
			} {
				info, err := os.Stat(name)
				require.NoError(t, err)
				require.Equal(t, mode, info.Mode().Perm())
			}

			node, _, err := db.OpenDatabase(filepath.Join(f.live, "database"), false)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, node.Close()) })
			var status, message string
			err = node.DB.QueryRowContext(t.Context(), "SELECT status, status_message FROM batches").Scan(&status, &message)
			require.NoError(t, err)
			require.Equal(t, string(api.BATCHSTATUS_ERROR), status)
			require.Equal(t, "Canceled by backup restore", message)

			var ids string
			err = node.DB.QueryRowContext(t.Context(), "SELECT group_concat(uuid) FROM artifacts").Scan(&ids)
			require.NoError(t, err)
			omitted := filepath.Join(f.live, "artifacts", restoreOmitted)
			if exclude {
				require.NoDirExists(t, omitted)
				require.Equal(t, restoreKept, ids)
			} else {
				checkRestoreFile(t, filepath.Join(omitted, "file"), restoreOmitted)
				require.ElementsMatch(t, []string{restoreKept, restoreOmitted}, strings.Split(ids, ","))
			}
		})
	}
}

func TestRestoreBackupUpload(t *testing.T) {
	t.Run("missing", func(t *testing.T) {
		f := newRestoreFixture(t)
		check := f.beforeUpload(t)
		changed, err := f.d.restoreBackup(t.Context())
		require.NoError(t, err)
		require.False(t, changed)
		check()
	})

	for _, kind := range []string{"symlink", "directory", "failed removal"} {
		t.Run(kind, func(t *testing.T) {
			f := newRestoreFixture(t)
			check := f.beforeUpload(t)
			name := f.upload()
			switch kind {
			case "symlink":
				require.NoError(t, os.Symlink(filepath.Join(f.root, "guard"), name))
			default:
				require.NoError(t, os.Mkdir(name, 0o700))
			}

			child := filepath.Join(name, "keep")
			if kind == "failed removal" {
				require.NoError(t, os.WriteFile(child, []byte("keep"), 0o600))
			}

			changed, err := f.d.restoreBackup(t.Context())
			require.False(t, changed)
			if kind == "failed removal" {
				require.ErrorContains(t, err, "trigger may remain")
				checkRestoreFile(t, child, "keep")
				require.NoError(t, os.Remove(child))
				require.NoError(t, os.Remove(name))
			}

			check()
			require.ErrorContains(t, err, "not a regular file")
		})
	}
}

func TestRestoreBackupUnlink(t *testing.T) {
	f := newRestoreFixture(t)
	check := f.beforeUpload(t)
	data := restoreTarball(t, restoreSource(t))
	require.NoError(t, os.WriteFile(f.upload(), data, 0o600))
	cache := f.d.os.CacheDir
	require.NoError(t, os.Chmod(cache, 0o500))
	t.Cleanup(func() { require.NoError(t, os.Chmod(cache, 0o700)) })
	probe, err := os.CreateTemp(cache, "probe")
	if err == nil {
		require.NoError(t, probe.Close())
		t.Skip("directory permissions are bypassed")
	}

	require.ErrorIs(t, err, os.ErrPermission)
	changed, err := f.d.restoreBackup(t.Context())
	require.False(t, changed)
	require.ErrorContains(t, err, "trigger may remain")
	pending, err := os.ReadFile(f.upload())
	require.NoError(t, err)
	require.Equal(t, data, pending)
	require.NoError(t, os.Chmod(cache, 0o700))
	require.NoError(t, os.Remove(f.upload()))
	check()
}

func TestRestoreBackupLayout(t *testing.T) {
	data := restoreTarball(t, restoreSource(t))
	for _, layout := range []string{"missing", "symlink", "equal", "nested cache", "nested data", "resolved", "lexical"} {
		t.Run(layout, func(t *testing.T) {
			f := newRestoreFixture(t)
			dirs := f.d.os
			alias := filepath.Join(f.root, "alias")
			nested := filepath.Join(f.live, "cache")
			want := "directories overlap"
			switch layout {
			case "missing":
				dirs.VarDir = filepath.Join(f.root, "missing", "data")
				want = "no such file"
			case "symlink":
				require.NoError(t, os.Symlink(f.live, alias))
				dirs.VarDir = alias + "/"
				want = "real directory"
			case "equal":
				dirs.CacheDir = f.live
			case "nested cache":
				require.NoError(t, os.Mkdir(nested, 0o700))
				dirs.CacheDir = nested
			case "nested data":
				dirs.CacheDir = f.root
			case "resolved":
				require.NoError(t, os.Symlink(f.live, alias))
				dirs.CacheDir = alias
			case "lexical":
				require.NoError(t, os.Symlink(dirs.CacheDir, nested))
				dirs.CacheDir = nested
			}

			f.refuse(t, data, want)
		})
	}
}

// Keep the real producer's members and replace its footer with test members.
func restorePrefix(t *testing.T) []byte {
	t.Helper()
	stream, err := gzip.NewReader(bytes.NewReader(restoreTarball(t, restoreSource(t))))
	require.NoError(t, err)
	data, err := io.ReadAll(stream)
	require.NoError(t, err)
	require.NoError(t, stream.Close())
	buf := bytes.NewReader(data)
	reader := tar.NewReader(buf)
	for {
		_, err = reader.Next()
		if err == io.EOF {
			break
		}

		require.NoError(t, err)
	}

	end := len(data) - buf.Len() - 1024
	require.Positive(t, end)
	return data[:end:end]
}

func restoreGzip(t *testing.T, data []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	writer := gzip.NewWriter(&buf)
	_, err := writer.Write(data)
	require.NoError(t, err)
	require.NoError(t, writer.Close())
	return buf.Bytes()
}

func restoreMembers(t *testing.T, headers ...tar.Header) []byte {
	t.Helper()
	var buf bytes.Buffer
	writer := tar.NewWriter(&buf)
	for i := range headers {
		require.NoError(t, writer.WriteHeader(&headers[i]))
	}

	require.NoError(t, writer.Close())
	return buf.Bytes()
}

func TestRestoreBackupRejectMembers(t *testing.T) {
	prefix := restorePrefix(t)
	leaf := strings.Repeat("x", 150)
	file := tar.Header{Name: "data/item", Typeflag: tar.TypeReg}
	child := tar.Header{Name: "data/item/child", Typeflag: tar.TypeReg}
	dir := tar.Header{Name: "data/item/", Typeflag: tar.TypeDir}
	cases := map[string][]tar.Header{
		"parent":       {{Name: "data/../guard"}},
		"inside":       {{Name: "data/sub/../item"}},
		"dot":          {{Name: "data/./item"}},
		"double slash": {{Name: "data//item"}},
		"dir slashes":  {{Name: "data/item//", Typeflag: tar.TypeDir}},
		"backslash":    {{Name: "data/a\\b"}},
		"outside":      {{Name: "guard"}},
		"lookalike":    {{Name: "data-other/file"}},
		"base file":    {{Name: "data"}},
		"symlink":      {{Name: "data/link", Typeflag: tar.TypeSymlink, Linkname: "../guard"}},
		"hard link":    {{Name: "data/link", Typeflag: tar.TypeLink, Linkname: "guard"}},
		"internal":     {{Name: "data/link", Typeflag: tar.TypeLink, Linkname: "data/server.key"}},
		"link name":    {{Name: "data/item", Typeflag: tar.TypeReg, Linkname: "other"}},
		"file twice":   {file, file},
		"dir twice":    {dir, {Name: "data/item", Typeflag: tar.TypeDir}},
		"file first":   {file, child},
		"child first":  {child, file},
		"dir size":     {{Name: "data/item", Typeflag: tar.TypeDir, Size: 1}},
		"fifo":         {{Name: "data/item", Typeflag: tar.TypeFifo}},
		"char":         {{Name: "data/item", Typeflag: tar.TypeChar}},
		"block":        {{Name: "data/item", Typeflag: tar.TypeBlock}},
		"unknown":      {{Name: "data/item", Typeflag: 'Z'}},
		"global":       {{Name: "data/global", Typeflag: tar.TypeXGlobalHeader, PAXRecords: map[string]string{"comment": "global"}}},
		"sparse":       {{Name: "data/item", Typeflag: tar.TypeGNUSparse, Format: tar.FormatGNU}},
		"patch":        {{Name: "data/database/patch.local.sql"}},
		"patch parent": {{Name: "data/database/patch.local.sql/child"}},
	}

	for label, headers := range cases {
		t.Run(label, func(t *testing.T) {
			f := newRestoreFixture(t)
			raw := append(prefix, restoreMembers(t, headers...)...)
			f.refuse(t, restoreGzip(t, raw), "Refused backup member")
		})
	}

	t.Run("absolute", func(t *testing.T) {
		f := newRestoreFixture(t)
		suffix := restoreMembers(t, tar.Header{Name: filepath.Join(f.root, "guard")})
		f.refuse(t, restoreGzip(t, append(prefix, suffix...)), "Refused backup member")
	})

	t.Run("sparse PAX", func(t *testing.T) {
		// The writer filters GNU sparse keys. Substitute an equal-length key in the record body.
		file.PAXRecords = map[string]string{"XXX.sparse.major": "9"}
		suffix := restoreMembers(t, file)
		suffix = bytes.Replace(suffix, []byte("XXX.sparse.major"), []byte("GNU.sparse.major"), 1)
		hdr, err := tar.NewReader(bytes.NewReader(suffix)).Next()
		require.NoError(t, err)
		require.Equal(t, "9", hdr.PAXRecords["GNU.sparse.major"])
		f := newRestoreFixture(t)
		f.refuse(t, restoreGzip(t, append(prefix, suffix...)), "sparse file")
	})

	for _, format := range []tar.Format{tar.FormatPAX, tar.FormatGNU} {
		t.Run(format.String(), func(t *testing.T) {
			for _, parent := range []string{"data/sub/../", "data/sub/"} {
				f := newRestoreFixture(t)
				name := parent + leaf
				suffix := restoreMembers(t, tar.Header{Name: name, Format: format, Typeflag: tar.TypeReg})
				hdr, err := tar.NewReader(bytes.NewReader(suffix)).Next()
				require.NoError(t, err)
				require.Equal(t, format, hdr.Format)
				require.Equal(t, name, hdr.Name)
				data := restoreGzip(t, append(prefix, suffix...))
				if strings.Contains(parent, "..") {
					f.refuse(t, data, "non-canonical path")
					continue
				}

				require.NoError(t, os.WriteFile(f.upload(), data, 0o600))
				changed, err := f.d.restoreBackup(t.Context())
				require.NoError(t, err)
				require.False(t, changed)
				require.FileExists(t, filepath.Join(f.root, name))
			}
		})
	}
}

func TestRestoreBackupStream(t *testing.T) {
	prefix := restorePrefix(t)
	raw := append(prefix, make([]byte, 1024)...)
	valid := restoreGzip(t, raw)
	bad := bytes.Clone(valid)
	bad[len(bad)-8] ^= 1

	var partial bytes.Buffer
	writer := tar.NewWriter(&partial)
	require.NoError(t, writer.WriteHeader(&tar.Header{Name: "data/short", Size: 8}))
	_, err := writer.Write([]byte("cut"))
	require.NoError(t, err)
	require.Error(t, writer.Close())
	for label, data := range map[string][]byte{
		"payload":  restoreGzip(t, append(prefix, partial.Bytes()...)),
		"trailer":  valid[:len(valid)-1],
		"checksum": bad,
		"tail":     restoreGzip(t, append(raw, make([]byte, (1<<20)+1)...)),
	} {
		t.Run(label, func(t *testing.T) {
			newRestoreFixture(t).refuse(t, data, "Refused backup")
		})
	}

	t.Run("tail boundary and ignored second stream", func(t *testing.T) {
		f := newRestoreFixture(t)
		data := restoreGzip(t, append(raw, make([]byte, 1<<20)...))
		require.NoError(t, os.WriteFile(f.upload(), append(data, bad...), 0o600))
		changed, err := f.d.restoreBackup(t.Context())
		require.NoError(t, err)
		require.False(t, changed)
		checkRestoreFile(t, filepath.Join(f.live, "config.yml"), "{}\n")
	})

	t.Run("canceled", func(t *testing.T) {
		f := newRestoreFixture(t)
		check := f.beforeUpload(t)
		require.NoError(t, os.WriteFile(f.upload(), valid, 0o600))
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		changed, err := f.d.restoreBackup(ctx)
		require.False(t, changed)
		check()
		require.ErrorIs(t, err, context.Canceled)
	})
}

func TestRestoreBackupRejectValidation(t *testing.T) {
	for _, kind := range []string{"certificate", "schema", "missing database", "missing history", "config", "file", "uppercase", "invalid UUID"} {
		t.Run(kind, func(t *testing.T) {
			src := restoreSource(t)
			artifacts := filepath.Join(src, "artifacts")
			want := []string{"Failed to validate staged backup"}
			switch kind {
			case "certificate":
				require.NoError(t, os.WriteFile(filepath.Join(src, "server.crt"), []byte("invalid"), 0o600))
			case "missing database":
				require.NoError(t, os.Remove(filepath.Join(src, "database", "local.db")))
			case "schema", "missing history":
				node, _, err := db.OpenDatabase(filepath.Join(src, "database"), false)
				require.NoError(t, err)
				if kind == "schema" {
					_, err = node.DB.ExecContext(t.Context(), "INSERT INTO schema (version, updated_at) VALUES (?, CURRENT_TIMESTAMP)", db.MaxSupportedSchema()+1)
					want = append(want, "higher than maximum supported version")
				} else {
					_, err = node.DB.ExecContext(t.Context(), "DROP TABLE mmv2_schema_history")
					want = append(want, "without an MMv2 schema history")
				}

				require.NoError(t, err)
				require.NoError(t, node.Close())
			case "config":
				require.NoError(t, os.WriteFile(filepath.Join(src, "config.yml"), []byte("["), 0o600))
			case "file":
				require.NoError(t, os.WriteFile(filepath.Join(artifacts, "00000000-0000-4000-8000-000000000000"), nil, 0o600))
			case "uppercase":
				require.NoError(t, os.Rename(filepath.Join(artifacts, restoreKept), filepath.Join(artifacts, strings.ToUpper(restoreKept))))
			case "invalid UUID":
				require.NoError(t, os.Mkdir(filepath.Join(artifacts, "invalid"), 0o700))
			}

			newRestoreFixture(t).refuse(t, restoreTarball(t, src), want...)
		})
	}
}

func TestValidateBackupClosesDatabase(t *testing.T) {
	src := restoreSource(t)
	require.NoError(t, os.Mkdir(filepath.Join(src, "artifacts", "invalid"), 0o700))
	info, err := os.Stat(filepath.Join(src, "database", "local.db"))
	require.NoError(t, err)
	for range 3 {
		changed, err := validateBackup(t.Context(), src)
		require.ErrorContains(t, err, "invalid artifact entry")
		require.False(t, changed)
		fds, err := os.ReadDir("/proc/self/fd")
		require.NoError(t, err)
		for _, fd := range fds {
			current, err := os.Stat(filepath.Join("/proc/self/fd", fd.Name()))
			if errors.Is(err, os.ErrNotExist) {
				continue
			}

			require.NoError(t, err)
			require.Falsef(t, os.SameFile(info, current), "database left open on fd %s", fd.Name())
		}
	}
}
