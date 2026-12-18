package target

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"

	incusAPI "github.com/lxc/incus/v7/shared/api"
	"github.com/stretchr/testify/require"
)

// writeCheckedWorkerImage writes a worker image with the content into dir under the name that LoadWorkerImage gives
// it (the SHA-256 of its bytes), and returns its path.
func writeCheckedWorkerImage(t *testing.T, dir string, content []byte) string {
	t.Helper()

	path := filepath.Join(dir, fmt.Sprintf("%x.img", sha256.Sum256(content)))
	require.NoError(t, os.WriteFile(path, content, 0o600))
	return path
}

// copyDestination records what is written and how often it is closed.
type copyDestination struct {
	data     bytes.Buffer
	writeErr error
	closeErr error
	closes   int
}

func (d *copyDestination) Write(p []byte) (int, error) {
	if d.writeErr != nil {
		return 0, d.writeErr
	}

	return d.data.Write(p)
}

func (d *copyDestination) Close() error {
	d.closes++
	return d.closeErr
}

// failingReader fails every read.
type failingReader struct {
	err error
}

func (r failingReader) Read([]byte) (int, error) {
	return 0, r.err
}

func TestCopyWorkerImage(t *testing.T) {
	content := []byte("worker image")
	errTest := errors.New("test failure")

	cases := []struct {
		name     string
		src      io.Reader
		size     int64
		writeErr error
		closeErr error
		wantErr  string
	}{
		{name: "complete", src: bytes.NewReader(content), size: int64(len(content))},
		{name: "shorter than its size", src: bytes.NewReader(content), size: int64(len(content)) + 1, wantErr: "Copied 12 bytes, expected 13"},
		{name: "longer than its size", src: bytes.NewReader(content), size: int64(len(content)) - 1, wantErr: "Copied 12 bytes, expected 11"},
		{name: "read error", src: failingReader{err: errTest}, size: int64(len(content)), wantErr: "test failure"},
		{name: "write error", src: bytes.NewReader(content), size: int64(len(content)), writeErr: errTest, wantErr: "test failure"},
		{name: "close error", src: bytes.NewReader(content), size: int64(len(content)), closeErr: errTest, wantErr: "test failure"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dst := &copyDestination{writeErr: tc.writeErr, closeErr: tc.closeErr}
			sum, err := copyWorkerImage(dst, tc.src, tc.size)
			require.Equal(t, 1, dst.closes)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}

			require.NoError(t, err)
			require.Equal(t, sha256.Sum256(content), sum)
			require.Equal(t, content, dst.data.Bytes())
		})
	}
}

// backupVolume returns the volume image and the index of a backup tarball.
func backupVolume(t *testing.T, path string) ([]byte, []byte) {
	t.Helper()

	f, err := os.Open(path)
	require.NoError(t, err)
	defer func() { _ = f.Close() }()

	gz, err := gzip.NewReader(f)
	require.NoError(t, err)
	defer func() { _ = gz.Close() }()

	var volume, index []byte
	tr := tar.NewReader(gz)
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}

		require.NoError(t, err)
		data, err := io.ReadAll(tr)
		require.NoError(t, err)
		switch hdr.Name {
		case "backup/volume.img":
			volume = data
		case "backup/index.yaml":
			index = data
		}
	}

	return volume, index
}

// createIncusBackup builds the backup only from the complete image that was built: a copy whose bytes do not have the
// checksum of the image's name is refused, before any archive is written.
func TestCreateIncusBackupChecksTheImage(t *testing.T) {
	good := []byte("worker image with its worker binary")
	pool := &incusAPI.StoragePool{Name: "pool", Driver: "dir"}

	t.Run("the built image", func(t *testing.T) {
		root := t.TempDir()
		imagePath := writeCheckedWorkerImage(t, root, good)
		backupPath := filepath.Join(root, "backup.tar.gz")

		require.NoError(t, createIncusBackup(context.Background(), backupPath, imagePath, pool, "worker"))
		volume, index := backupVolume(t, backupPath)
		require.Equal(t, good, volume)
		require.Contains(t, string(index), fmt.Sprintf("size: %dB", len(good)))
	})

	for _, tc := range []struct {
		name    string
		content []byte
	}{
		{name: "shortened", content: good[:10]},
		{name: "full size without the worker binary", content: bytes.Repeat([]byte{0}, len(good))},
		{name: "other bytes", content: []byte("another worker image of other length")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			imagePath := writeCheckedWorkerImage(t, root, good)
			require.NoError(t, os.WriteFile(imagePath, tc.content, 0o600))
			backupPath := filepath.Join(root, "backup.tar.gz")

			err := createIncusBackup(context.Background(), backupPath, imagePath, pool, "worker")
			require.ErrorContains(t, err, "was changed")
			require.NoFileExists(t, backupPath)
		})
	}

	t.Run("a name that is not a checksum", func(t *testing.T) {
		root := t.TempDir()
		imagePath := filepath.Join(root, "worker.img")
		require.NoError(t, os.WriteFile(imagePath, good, 0o600))
		backupPath := filepath.Join(root, "backup.tar.gz")

		err := createIncusBackup(context.Background(), backupPath, imagePath, pool, "worker")
		require.ErrorContains(t, err, "was changed")
		require.NoFileExists(t, backupPath)
	})
}
