//go:build linux

package worker

import (
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	internalUtil "github.com/FuturFusion/migration-manager/internal/util"
)

const (
	bootState   = "first-boot-state"
	bootReport  = "first-boot-FAILED.txt"
	bootReceipt = "first-boot-state-done-20260101T0000000000000Z/runs"
)

func requireBootFile(t *testing.T, path, want string) {
	t.Helper()
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, want, string(data), path)
}

func requireBootAbsent(t *testing.T, path string) {
	t.Helper()
	_, err := os.Lstat(path)
	require.ErrorIs(t, err, fs.ErrNotExist, path)
}

func TestPrepareWindowsDisks(t *testing.T) {
	const script = "migration-manager-virtio-assign-diskcfg.ps1"
	const ids = "migration_manager_disk_ids"
	nics := []string{"migration-manager-virtio-assign-netcfg.ps1", "migration_manager_nics", "migration_manager_old_guids"}
	embedded, err := embeddedScripts.ReadFile("scripts/virtio-assign-diskcfg.ps1")
	require.NoError(t, err)
	for i, old := range [][]string{nil, {script}, {ids}, {script, ids}} {
		for _, current := range []string{"", "one\r\ntwo\n"} {
			t.Run(fmt.Sprintf("old=%d/current=%t", i, current != ""), func(t *testing.T) {
				guest := t.TempDir()
				writeGuest(t, guest, old...)
				writeGuest(t, guest, nics...)
				require.NoError(t, prepareWindowsDisks(t.Context(), guest, current))
				for _, name := range nics {
					requireBootFile(t, filepath.Join(guest, name), "x")
				}

				if current == "" {
					requireBootAbsent(t, filepath.Join(guest, script))
					requireBootAbsent(t, filepath.Join(guest, ids))
					return
				}

				requireBootFile(t, filepath.Join(guest, script), string(embedded))
				requireBootFile(t, filepath.Join(guest, ids), current)
			})
		}
	}

	for _, blocked := range []string{script, ids} {
		t.Run(blocked, func(t *testing.T) {
			guest := t.TempDir()
			writeGuest(t, guest, blocked+"/child")
			if blocked == script {
				writeGuest(t, guest, ids)
			} else {
				writeGuest(t, guest, script)
			}

			err := prepareWindowsDisks(t.Context(), guest, "")
			require.ErrorContains(t, err, filepath.Join(guest, blocked))
			requireBootFile(t, filepath.Join(guest, blocked, "child"), "x")
			// Every other input goes; the first failure is reported.
			if blocked == script {
				requireBootAbsent(t, filepath.Join(guest, ids))
			} else {
				requireBootAbsent(t, filepath.Join(guest, script))
			}
		})
	}
}

func TestWindowsFirstBootInjectionOrder(t *testing.T) {
	data, err := os.ReadFile("windows.go")
	require.NoError(t, err)
	_, body, ok := strings.Cut(string(data), "func injectMountedWindows(")
	require.True(t, ok)
	body, _, ok = strings.Cut(body, "\n}")
	require.True(t, ok)
	anchors := []string{`injectScript(ctx, "first-boot.ps1"`, "GetWindowsMounts(", "prepareWindowsDisks(", "internalUtil.DirCopy("}
	requireOrder(t, body, anchors...)
	for _, i := range []int{1, 2} {
		a, b := anchors[i], anchors[i+1]
		mutant := strings.NewReplacer(a, b, b, a).Replace(body)
		require.NotEqual(t, body, mutant)
		require.NotEmpty(t, scriptOrderError(mutant, anchors...))
	}
}

// TestWindowsFirstBootEvidenceReplaced pins what keeps first-boot evidence of an earlier migration away from a new
// runner (#156): every conversion copies the worker logs over AppData/<logDir>, and DirCopy removes the folder first.
func TestWindowsFirstBootEvidenceReplaced(t *testing.T) {
	guest := t.TempDir()
	tree := filepath.Join(guest, "AppData", logDir)
	writeGuest(t, tree, bootState+"/runs", bootState+"/disk.done", bootState+"/net.started", bootReport, bootReceipt, "old.log")
	src := t.TempDir()
	writeGuest(t, src, "worker.log")

	require.NoError(t, internalUtil.DirCopy(src, tree))
	for _, name := range []string{bootState, bootReport, filepath.Dir(bootReceipt), "old.log"} {
		requireBootAbsent(t, filepath.Join(tree, name))
	}

	requireBootFile(t, filepath.Join(tree, "worker.log"), "x")

	// The runner's $root is the folder that the log copy replaces.
	require.Contains(t, firstBootScript(t), `$root = 'C:\AppData\`+logDir+`'`)
}

// TestRemoveWindowsRootInputs: a stale input in another case is removed too (Windows finds it under the same name).
func TestRemoveWindowsRootInputs(t *testing.T) {
	guest := t.TempDir()
	writeGuest(t, guest, "MIGRATION_MANAGER_DISK_IDS", "Migration-Manager-Virtio-Assign-NetCfg.ps1", "migration_manager_nics",
		"migration_manager_disk_ids.bak", "other.txt")
	path, err := removeWindowsRootInputs(guest, "migration_manager_disk_ids", "migration-manager-virtio-assign-netcfg.ps1",
		"migration_manager_nics", "migration_manager_old_guids")
	require.NoError(t, err)
	require.Empty(t, path)
	for _, name := range []string{"MIGRATION_MANAGER_DISK_IDS", "Migration-Manager-Virtio-Assign-NetCfg.ps1", "migration_manager_nics"} {
		requireBootAbsent(t, filepath.Join(guest, name))
	}

	requireBootFile(t, filepath.Join(guest, "migration_manager_disk_ids.bak"), "x")
	requireBootFile(t, filepath.Join(guest, "other.txt"), "x")

	// A name that only a Unicode fold matches (the Kelvin sign) is another file for Windows: it stays.
	writeGuest(t, guest, "migration_manager_dis\u212a_ids")
	_, err = removeWindowsRootInputs(guest, "migration_manager_disk_ids")
	require.NoError(t, err)
	requireBootFile(t, filepath.Join(guest, "migration_manager_dis\u212a_ids"), "x")

	// A folder in another case that cannot be removed is reported; the other matches still go.
	writeGuest(t, guest, "Migration_Manager_Old_Guids/child", "migration_manager_nics")
	path, err = removeWindowsRootInputs(guest, "migration_manager_nics", "migration_manager_old_guids")
	require.Error(t, err)
	require.Equal(t, filepath.Join(guest, "Migration_Manager_Old_Guids"), path)
	requireBootAbsent(t, filepath.Join(guest, "migration_manager_nics"))
}
