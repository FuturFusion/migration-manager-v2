//go:build linux && cgo

package api

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRestoreBackupInstall(t *testing.T) {
	data := restoreTarball(t, restoreSourceV29(t))
	for _, failure := range []string{"nested mount", "mount error", "cancel", "exchange"} {
		t.Run(failure, func(t *testing.T) {
			f := newRestoreFixture(t)
			nested := filepath.Join(f.live, "nested")
			require.NoError(t, os.Mkdir(nested, 0o700))
			require.NoError(t, os.Symlink(f.d.os.CacheDir, filepath.Join(f.live, "link")))
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			oldID, oldExchange := restoreMountID, renameExchange
			t.Cleanup(func() {
				restoreMountID = oldID
				renameExchange = oldExchange
			})

			var visited []string
			restoreMountID = func(dir string) (uint64, error) {
				visited = append(visited, dir)
				if dir == nested {
					switch failure {
					case "nested mount":
						return 2, nil
					case "mount error":
						return 0, errors.New("mount error")
					case "cancel":
						cancel()
					}
				}

				return 1, nil
			}

			var calls int
			renameExchange = func(live string, staged string) error {
				calls++
				_, err := os.Lstat(f.upload())
				if !errors.Is(err, os.ErrNotExist) || live != f.live || filepath.Base(staged) != "data" {
					return errors.New("unexpected exchange paths or pending upload")
				}

				info, err := os.Stat(filepath.Dir(staged))
				if err != nil || info.Mode().Perm() != 0o700 {
					return errors.New("expected a private stage")
				}

				return errors.New("exchange failed")
			}

			check := f.beforeUpload(t)
			require.NoError(t, os.WriteFile(f.upload(), data, 0o600))
			changed, err := f.d.restoreBackup(ctx)
			require.False(t, changed)
			check()
			require.Equal(t, []string{f.live, nested}, visited)
			switch failure {
			case "exchange":
				require.Equal(t, 1, calls)
				require.ErrorContains(t, err, "Failed to install staged backup: exchange failed")
			case "cancel":
				require.Zero(t, calls)
				require.ErrorIs(t, err, context.Canceled)
			default:
				require.Zero(t, calls)
				require.ErrorContains(t, err, failure)
			}
		})
	}
}

func TestRestoreBackupCleanupFailure(t *testing.T) {
	f := newRestoreFixture(t)
	alias := filepath.Join(f.root, "alias")
	require.NoError(t, os.Symlink(".", alias))
	f.d.os.VarDir = filepath.Join(alias, "data")
	require.NoError(t, os.WriteFile(f.upload(), restoreTarball(t, restoreSourceV29(t)), 0o600))

	var logs bytes.Buffer
	oldLogger := slog.Default()
	oldExchange := renameExchange
	t.Cleanup(func() {
		slog.SetDefault(oldLogger)
		renameExchange = oldExchange
	})

	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	var stage string
	var fault error
	renameExchange = func(live string, staged string) error {
		err := oldExchange(live, staged)
		if err != nil {
			return err
		}

		// Loop the temporary parent alias after commit to make RemoveAll fail even as root.
		stage = filepath.Dir(staged)
		fault = os.Remove(alias)
		if fault == nil {
			fault = os.Symlink(alias, alias)
		}

		return nil
	}

	changed, err := f.d.restoreBackup(t.Context())
	require.NoError(t, err)
	require.True(t, changed)
	require.NoError(t, fault)
	require.NoError(t, os.Remove(alias))
	require.NoError(t, os.Symlink(".", alias))
	require.Contains(t, logs.String(), "Backup restored; failed to remove the previous data")
	require.Contains(t, logs.String(), stage)
	checkRestoreFile(t, filepath.Join(stage, "data", "sentinel"), "original")
	checkRestoreFile(t, filepath.Join(f.live, "config.yml"), "{}\n")
	require.NoFileExists(t, filepath.Join(f.live, "sentinel"))
	require.NoFileExists(t, f.upload())
}

func TestRestoreBackupLimits(t *testing.T) {
	budget, err := restoreBudget(3, 4096)
	require.NoError(t, err)
	require.Equal(t, uint64(11059), budget)

	budget, err = restoreBudget(19, 1)
	require.NoError(t, err)
	require.Equal(t, uint64(17), budget)
	_, err = restoreBudget(math.MaxUint64, 2)
	require.Error(t, err)

	a := restoreArchive{base: "data", seen: make(map[string]bool), remaining: budget}
	for i, size := range []int64{8, 9, 1} {
		_, err = a.accept(&tar.Header{Name: "data/a/b/" + strconv.Itoa(i), Typeflag: tar.TypeReg, Size: size})
		if i < 2 {
			require.NoError(t, err)
		} else {
			require.ErrorContains(t, err, "budget")
		}
	}

	// Two files, three implicit directories and 65,530 explicit directories leave one slot.
	for i := range 65530 {
		_, err = a.accept(&tar.Header{Name: "data/dir" + strconv.Itoa(i), Typeflag: tar.TypeDir})
		require.NoError(t, err)
	}

	for _, kind := range []byte{tar.TypeReg, tar.TypeDir} {
		_, err = a.accept(&tar.Header{Name: "data/new/child", Typeflag: kind})
		require.ErrorContains(t, err, "too many members")
	}

	_, err = a.accept(&tar.Header{Name: "data/last", Typeflag: tar.TypeDir})
	require.NoError(t, err)

	// An implicit directory can have one explicit header even at the limit.
	_, err = a.accept(&tar.Header{Name: "data/a/", Typeflag: tar.TypeDir})
	require.NoError(t, err)
	_, err = a.accept(&tar.Header{Name: "data/a", Typeflag: tar.TypeDir})
	require.ErrorContains(t, err, "duplicate name")

	_, err = a.accept(&tar.Header{Name: "data/extra", Typeflag: tar.TypeReg})
	require.ErrorContains(t, err, "too many members")

	for _, name := range []string{"server.crt", "server.key", "server.ca", "ca.crl", "config.yml"} {
		a = restoreArchive{base: "data", seen: make(map[string]bool), remaining: math.MaxUint64}
		hdr := &tar.Header{Name: "data/" + name, Typeflag: tar.TypeReg, Size: (16 << 20) + 1}
		_, err = a.accept(hdr)
		require.ErrorContains(t, err, "16 MiB")
		hdr.Size--
		_, err = a.accept(hdr)
		require.NoError(t, err)
	}
}

func TestRestoreBackupNames(t *testing.T) {
	a := restoreArchive{base: "data", seen: make(map[string]bool)}
	for _, name := range []string{"", "data/a\x00b", "data/file/"} {
		_, err := a.accept(&tar.Header{Name: name, Typeflag: tar.TypeReg})
		require.Error(t, err)
	}

	const prefix = "data/\u00e9"
	limit := prefix + strings.Repeat("x", 4096-len(prefix))
	_, err := a.accept(&tar.Header{Name: limit, Typeflag: tar.TypeReg})
	require.NoError(t, err)

	oversized := tar.Header{Name: limit + "/", Typeflag: tar.TypeDir, Format: tar.FormatPAX}
	newRestoreFixture(t).refuse(t, restoreGzip(t, restoreMembers(t, oversized)), "name exceeds 4096 bytes")

	f := newRestoreFixture(t)
	name := "other/\n" + strings.Repeat("x", 300) + "end"
	data := restoreGzip(t, restoreMembers(t, tar.Header{Name: name, Format: tar.FormatPAX}))
	f.refuse(t, data, "Refused backup member "+strconv.Quote(name[:256])+":")
}
