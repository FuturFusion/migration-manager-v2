//go:build inflab

package worker

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestClassifyRealINFs classifies the real INF files of a VMware Tools lab source in the folder MM_LAB_INF_DIR. The
// files are not in the repository: each must have the pinned SHA-256. Every VMware Tools driver INF is VMware's; the
// Microsoft printer INF oem0.inf is not.
func TestClassifyRealINFs(t *testing.T) {
	dir := os.Getenv("MM_LAB_INF_DIR")
	if dir == "" {
		t.Skip("MM_LAB_INF_DIR is not set")
	}

	want := map[string]struct {
		sha   string
		owner vmINFOwner
	}{
		"efifw_Win8_efifw.inf":        {"aa1ce638a76e038c38bc35f94a917bf513089472ec90fb8f2cf07c748e464ea5", vmINFOwned},
		"memctl_Win8_vmmemctl.inf":    {"0085e5d83746e5c5e63b69ef34970701547c50fa6b918e759a22a4ffc380a0b7", vmINFOwned},
		"mouse_Win8_vmmouse.inf":      {"34105659a678ada6dfa91c66c935a638d8dcb323b5d0c1a1a54fe28416742df9", vmINFOwned},
		"mouse_Win8_vmusbmouse.inf":   {"71b803a8dce6743c52ce00db6c1a7e508153b6c8830605a821835ede5eb07601", vmINFOwned},
		"pvscsi_Win10_pvscsi.inf":     {"ce25b3a7329d762ab5981387a0242f4d2af3f5bee70cec3fb6874a96e0c67bc4", vmINFOwned},
		"video_wddm_Win8_vm3d.inf":    {"e894a85282cb266c1de11e76cf5fc7d499f4baab29bf3f70d7d3b3958a04ca0c", vmINFOwned},
		"vmci_device_Win8_vmci.inf":   {"1e71d0b7aa6a8835986a2d603c7218e792886fec4ea889f13200cf0fdc78a73b", vmINFOwned},
		"vmci_sockets_Win8_vsock.inf": {"d4c588bd2987a35fc6c011a4695f3ec1f5e802cfcbabdf6af2ec441d8bb8077f", vmINFOwned},
		"vmxnet3_Win10_vmxnet3.inf":   {"18a9932bf49e3e75aae211ba4e1db4bd22ada978839297a54aba275334ba7745", vmINFOwned},
		"oem0.inf":                    {"d3aa250243b1d1ea6825f222ea4ac4b38c2f681dbca59fe50654db459a7e2fb3", vmINFOther},
		"oem1.inf":                    {"372fd5abfd070581d5c2310614e28ccb49deefeeacf31a4b7f7b249b3e15f498", vmINFOwned},
		"oem2.inf":                    {"aa1ce638a76e038c38bc35f94a917bf513089472ec90fb8f2cf07c748e464ea5", vmINFOwned},
		"oem3.inf":                    {"18a9932bf49e3e75aae211ba4e1db4bd22ada978839297a54aba275334ba7745", vmINFOwned},
		"oem4.inf":                    {"ce25b3a7329d762ab5981387a0242f4d2af3f5bee70cec3fb6874a96e0c67bc4", vmINFOwned},
		"oem5.inf":                    {"71b803a8dce6743c52ce00db6c1a7e508153b6c8830605a821835ede5eb07601", vmINFOwned},
		"oem6.inf":                    {"34105659a678ada6dfa91c66c935a638d8dcb323b5d0c1a1a54fe28416742df9", vmINFOwned},
		"oem7.inf":                    {"e894a85282cb266c1de11e76cf5fc7d499f4baab29bf3f70d7d3b3958a04ca0c", vmINFOwned},
	}

	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	seen := 0
	for _, entry := range entries {
		if !strings.HasSuffix(entry.Name(), ".inf") {
			continue
		}

		expected, ok := want[entry.Name()]
		require.True(t, ok, "unexpected file %s", entry.Name())
		data, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		require.NoError(t, err)
		sum := sha256.Sum256(data)
		require.Equal(t, expected.sha, hex.EncodeToString(sum[:]), entry.Name())

		encoding := "Latin-1"
		switch {
		case strings.HasPrefix(string(data), "\xff\xfe"):
			encoding = "UTF-16LE"
		case strings.HasPrefix(string(data), "\xef\xbb\xbf"):
			encoding = "UTF-8"
		}

		owner, provider, reason := classifyINF(data)
		t.Logf("%-28s %-8s owner=%d provider=%q %s", entry.Name(), encoding, owner, provider, reason)
		require.Equal(t, expected.owner, owner, "%s: %s", entry.Name(), reason)
		seen++
	}

	require.Equal(t, len(want), seen)
}
