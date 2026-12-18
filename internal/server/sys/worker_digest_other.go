//go:build !linux

package sys

import (
	"os"
)

// fileKey is empty here: without a change time, the metadata can miss a change that keeps the modification time.
type fileKey struct{}

// statKey reports that no reliable key exists, so file digests are not kept between calls.
func statKey(os.FileInfo) (fileKey, bool) {
	return fileKey{}, false
}
