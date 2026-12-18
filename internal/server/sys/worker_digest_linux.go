package sys

import (
	"os"
	"syscall"
)

// fileKey identifies the content of a file by its metadata: device, inode, size, modification time and change time.
// A user tool can set the modification time back, but not the change time.
type fileKey struct {
	dev   uint64
	ino   uint64
	size  int64
	mtime int64
	ctime int64
}

// statKey returns the key of a file. ok is false when the metadata is not available.
func statKey(info os.FileInfo) (fileKey, bool) {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return fileKey{}, false
	}

	return fileKey{dev: st.Dev, ino: st.Ino, size: st.Size, mtime: st.Mtim.Nano(), ctime: st.Ctim.Nano()}, true
}
