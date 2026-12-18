//go:build linux

package worker

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lxc/distrobuilder/v3/windows"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/logger"
)

func TestProtectedWIMIndices(t *testing.T) {
	for _, tc := range []struct {
		name     string
		injected int
		commits  int
		discards int
	}{
		{"ok", 2, 2, 0},
		{"delay", 2, 2, 0},
		{"absent", 0, 0, 0},
		{"left", 0, 0, 1},
		{"protect", 0, 0, 1},
		{"cancel", 1, 0, 1},
		{"lost flags", 1, 0, 1},
		{"inject", 2, 1, 1},
		{"discard", 1, 0, 1},
		{"commit", 1, 1, 1},
		{"interrupted", 1, 1, 1},
		{"gone", 1, 1, 0},
		{"permanent", 1, 1, 0},
		{"cancel after commit", 1, 1, 0},
		{"stale second ID", 1, 1, 0},
		{"replacement", 1, 1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			write := useWindowsTable(t)
			cache := t.TempDir()
			_, media := newWindowsDriverFixture(t, "2k25", "amd64")
			info := windows.WimInfo{0: {}, 1: {"Name": "one"}, 2: {"Name": "two"}}
			failure, cleanup := errors.New("command"), errors.New("discard")
			var target, staging, drivers, id string
			var mounts, commits, discards, injected, sleeps int
			protected := false
			ops := wimOps{inject: func(path, source string) error {
				require.True(t, protected)
				require.Equal(t, target, path)
				require.NotEqual(t, media, source)
				require.DirExists(t, source)
				if drivers == "" {
					drivers = source
				}

				require.Equal(t, drivers, source)
				injected++
				switch tc.name {
				case "cancel":
					cancel()
				case "lost flags":
					write(winRecord(id, target, "rw"))
				case "discard":
					return failure
				case "inject":
					if injected == 2 {
						return failure
					}
				}

				return nil
			}}

			ops.sleep = func(op context.Context, d time.Duration) error {
				_, bounded := op.Deadline()
				require.True(t, bounded)
				require.Equal(t, 100*time.Millisecond, d)
				sleeps++
				if tc.name != "delay" && tc.name != "cancel after commit" {
					return context.DeadlineExceeded
				}

				write()
				return nil
			}

			ops.run = func(op context.Context, name string, args ...string) (string, error) {
				require.NoError(t, op.Err())
				if name == "mount" {
					require.Equal(t, []string{"-o", "remount,bind,nosymfollow,nodev,nosuid", target}, args)
					if tc.name == "protect" {
						return "", failure
					}

					protected = true
					write(winRecord(id, target, "rw,nodev,nosuid,nosymfollow"))
					return "", nil
				}

				require.Equal(t, "wimlib-imagex", name)
				if args[0] == "mountrw" {
					if mounts > 0 {
						require.NoDirExists(t, target)
						require.NoDirExists(t, staging)
						require.NoError(t, requireUnmounted(target))
					}

					mounts++
					protected = false
					id = strconv.Itoa(10 + mounts)
					require.Len(t, args, 6)
					target, staging = args[3], strings.TrimPrefix(args[5], "--staging-dir=")
					require.Equal(t, []string{"mountrw", "re.wim", strconv.Itoa(mounts), target, "--allow-other", "--staging-dir=" + staging}, args)
					require.DirExists(t, staging)
					require.DirExists(t, target)
					if tc.name == "absent" {
						return "", failure
					}

					write(winRecord(id, target, "rw"))
					if tc.name == "left" {
						return "", failure
					}

					return "", nil
				}

				if len(args) == 2 {
					require.Equal(t, []string{"unmount", target}, args)
					_, bounded := op.Deadline()
					require.True(t, bounded)
					discards++
					write()
					if tc.name == "discard" {
						return "", cleanup
					}

					return "", nil
				}

				require.Equal(t, []string{"unmount", target, "--commit"}, args)
				commits++
				switch tc.name {
				case "gone":
					write()
					return "", failure
				case "interrupted":
					cancel()
					return "", failure
				case "cancel after commit":
					// The commit runs on its own context: the cancellation of the operation does not reach it.
					cancel()
					require.NoError(t, op.Err())
					return "", nil
				case "stale second ID":
					write(winRecord("12", "/other", "rw"))
				case "commit":
					return "", failure
				case "replacement":
					write(winRecord("99", target, "rw"))
				case "delay", "permanent":
				default:
					write()
				}

				return "", nil
			}

			err := injectProtectedWIM(ctx, ops, "re.wim", info, cache, media, "2k25", "amd64")
			require.Equal(t, []int{tc.injected, tc.commits, tc.discards}, []int{injected, commits, discards})
			switch tc.name {
			case "ok", "delay":
				require.NoError(t, err)
				if tc.name == "delay" {
					require.Equal(t, 2, sleeps)
				}

			case "lost flags", "replacement", "stale second ID":
				require.ErrorIs(t, err, errWindowsMountPolicy)
			case "cancel", "cancel after commit":
				require.ErrorIs(t, err, context.Canceled)
			case "permanent":
				require.ErrorIs(t, err, context.DeadlineExceeded)
			default:
				require.ErrorIs(t, err, failure)
			}

			switch tc.name {
			case "lost flags":
				require.ErrorContains(t, err, "attempt 1")
			case "cancel after commit":
				require.Equal(t, 1, sleeps)
			case "discard":
				require.ErrorIs(t, err, cleanup)
			case "interrupted":
				require.ErrorIs(t, err, context.Canceled)
			case "inject":
				require.ErrorContains(t, err, "index 2=two")
				require.ErrorContains(t, err, "1 earlier indices committed")
			}

			if tc.name == "replacement" || tc.name == "permanent" || tc.name == "stale second ID" {
				require.DirExists(t, staging)
				require.DirExists(t, target)
			} else {
				require.NoDirExists(t, staging)
				require.NoDirExists(t, target)
			}

			if drivers != "" {
				require.NoDirExists(t, drivers)
			}
		})
	}
}

// registryLines returns the lines of a registry merge file without its empty lines.
func registryLines(data []byte) []string {
	return slices.DeleteFunc(strings.Split(string(data), "\n"), func(line string) bool { return line == "" })
}

func TestWIMDriverSourceParity(t *testing.T) {
	bin := t.TempDir()
	t.Setenv("PATH", bin)
	const wim = `#!/bin/sh
case "$1" in
  mountrw|unmount|dir) exit 0 ;;
  *) exit 1 ;;
esac
`
	const hive = `#!/bin/sh
[ "$1" = --merge ] || exit 1
while IFS= read -r line || [ -n "$line" ]; do printf '%s\n' "$line"; done > "$3"
`
	require.NoError(t, os.WriteFile(filepath.Join(bin, "wimlib-imagex"), []byte(wim), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(bin, "hivexregedit"), []byte(hive), 0o700))
	for _, version := range []string{"2k25", "2k8"} {
		t.Run(version, func(t *testing.T) {
			guest, media := newWindowsDriverFixture(t, version, "amd64")
			writeGuest(t, guest, "wInDoWs/sYsTeM32/cOnFiG/SYSTEM", "wInDoWs/sYsTeM32/cOnFiG/DRIVERS", "wInDoWs/sYsTeM32/cOnFiG/SOFTWARE")
			for driver := range windows.Drivers {
				src := filepath.Join(media, driver, version, "amd64")
				fillWindowsDriverFixture(t, src, driver)
				writeGuest(t, src, "nested/more.PdB")
			}

			cache := t.TempDir()
			private := filepath.Join(cache, "wim", "1")
			require.NoError(t, os.CopyFS(private, os.DirFS(guest)))
			info := windows.WimInfo{0: {}, 1: {"Name": "recovery"}}
			repack := windows.NewRepackUtil(cache, t.Context(), logger.SlogBackedLogrus())
			repack.SetWindowsVersionArchitecture(version, "amd64")
			require.NoError(t, repack.InjectDriversIntoWim("re.wim", info, media))
			staged, err := stageWIMDrivers(t.Context(), cache, media, version, "amd64")
			require.NoError(t, err)
			require.DirExists(t, filepath.Join(staged, "viosock", version, "amd64", "nested", "empty"))
			require.NoError(t, repack.InjectDrivers(guest, staged))
			tree := snapshotWindowsDriverTree(t, private)
			require.Equal(t, tree, snapshotWindowsDriverTree(t, guest))
			for path, dir := range tree {
				if dir {
					continue
				}

				require.False(t, strings.EqualFold(filepath.Ext(path), ".pdb"))
				want, err := os.ReadFile(filepath.Join(private, path))
				require.NoError(t, err)
				got, err := os.ReadFile(filepath.Join(guest, path))
				require.NoError(t, err)
				if strings.Contains(path, "/cOnFiG/") {
					// Driver map iteration can reorder registry sections and the empty lines between them.
					require.ElementsMatch(t, registryLines(want), registryLines(got), path)
				} else {
					require.Equal(t, want, got, path)
				}
			}

			want, err := repack.EstimateWimInjectionSize("re.wim", info, media, 0)
			require.NoError(t, err)
			got, err := repack.EstimateWimInjectionSize("re.wim", info, staged, 0)
			require.NoError(t, err)
			require.Equal(t, want, got)
		})
	}
}
