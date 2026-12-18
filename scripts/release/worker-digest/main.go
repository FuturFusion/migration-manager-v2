// Command worker-digest prints the worker digest and the worker volume name that the daemon derives from a raw
// worker image and a worker binary. The release-candidate build uses it; it is not part of any shipped binary.
package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/FuturFusion/migration-manager/internal/server/sys"
	"github.com/FuturFusion/migration-manager/internal/util"
)

const arch = "x86_64"

func main() {
	raw := flag.String("raw", "", "path of the raw worker image")
	binary := flag.String("binary", "", "path of the worker binary")
	flag.Parse()

	err := run(*raw, *binary)
	if err != nil {
		_, _ = fmt.Fprintln(os.Stderr, "Error:", err)
		os.Exit(1)
	}
}

func run(raw string, binary string) error {
	if raw == "" || binary == "" || flag.NArg() != 0 {
		return errors.New("usage: worker-digest -raw <raw worker image> -binary <worker binary>")
	}

	rawPath, err := filepath.Abs(raw)
	if err != nil {
		return err
	}

	binaryPath, err := filepath.Abs(binary)
	if err != nil {
		return err
	}

	dir, err := os.MkdirTemp("", "worker-digest-")
	if err != nil {
		return err
	}

	defer func() { _ = os.RemoveAll(dir) }()

	// The daemon's own lookup: the raw image in the cache directory, the binary in the usr directory.
	o := &sys.OS{CacheDir: filepath.Join(dir, "cache"), UsrDir: filepath.Join(dir, "usr")}
	for _, link := range [][2]string{
		{rawPath, filepath.Join(o.CacheDir, util.RawWorkerImage(arch))},
		{binaryPath, filepath.Join(o.UsrDir, "migration-manager-worker")},
	} {
		err = os.MkdirAll(filepath.Dir(link[1]), 0o700)
		if err != nil {
			return err
		}

		err = os.Symlink(link[0], link[1])
		if err != nil {
			return err
		}
	}

	digest, err := o.WorkerDigest(arch)
	if err != nil {
		return err
	}

	rawSum, err := fileSHA256(rawPath)
	if err != nil {
		return err
	}

	rawInfo, err := os.Stat(rawPath)
	if err != nil {
		return err
	}

	binarySum, err := fileSHA256(binaryPath)
	if err != nil {
		return err
	}

	return json.NewEncoder(os.Stdout).Encode(map[string]any{
		"arch":          arch,
		"raw_sha256":    rawSum,
		"raw_size":      rawInfo.Size(),
		"binary_sha256": binarySum,
		"raw_image":     util.RawWorkerImage(arch),
		"digest":        hex.EncodeToString(digest[:]),
		"volume":        util.WorkerVolume(arch, digest),
		"worker_device": util.WorkerDevice(arch),
	})
}

// fileSHA256 returns the hex SHA-256 of a file.
func fileSHA256(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}

	defer func() { _ = f.Close() }()

	h := sha256.New()
	_, err = io.Copy(h, f)
	if err != nil {
		return "", err
	}

	return hex.EncodeToString(h.Sum(nil)), nil
}
