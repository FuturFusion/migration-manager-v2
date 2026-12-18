package worker

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	internalUtil "github.com/FuturFusion/migration-manager/internal/util"
)

const testMountRoot = "1 1 8:1 / / rw - ext4 root rw\n"

func useWindowsTable(t *testing.T) func(...string) {
	t.Helper()

	saved := mountInfoPath
	t.Cleanup(func() { mountInfoPath = saved })
	mountInfoPath = filepath.Join(t.TempDir(), "mountinfo")
	write := func(records ...string) {
		require.NoError(t, os.WriteFile(mountInfoPath, []byte(testMountRoot+strings.Join(records, "")), 0o600))
	}

	write()
	return write
}

func winRecord(id, target, flags string) string {
	return id + " 1 8:2 / " + strings.ReplaceAll(filepath.Clean(target), " ", `\040`) + " " + flags + " - fuse test rw,nodev,nosuid,nosymfollow\n"
}

func TestWindowsMountLateRelease(t *testing.T) {
	// A mount that takes effect after its command reported a failure is still released, and only that mount.
	write := useWindowsTable(t)
	const target = "/test"
	failure := errors.New("command")
	var umounts []string
	ops := windowsCommands{
		run: func(_ context.Context, name string, args ...string) (string, error) {
			require.Equal(t, "umount", name)
			umounts = append(umounts, args[0])
			write()
			return "", nil
		},
		sleep: func(context.Context, time.Duration) error { return errors.New("unexpected wait") },
	}

	m := ops.newMount(winMain, target)
	_, err := m.acquire(t.Context(), func(context.Context) (string, error) { return "", failure })
	require.ErrorIs(t, err, failure)
	require.NotErrorIs(t, err, errWindowsMountPolicy)
	require.True(t, m.armed)

	write(winRecord("2", target, "rw,nodev,nosuid"))
	require.NoError(t, m.release(t.Context()))
	require.Equal(t, []string{target}, umounts)
	require.False(t, m.armed)

	// A failed command that leaves no mount releases nothing.
	m = ops.newMount(winMain, target)
	_, err = m.acquire(t.Context(), func(context.Context) (string, error) { return "", failure })
	require.ErrorIs(t, err, failure)
	require.NoError(t, m.release(t.Context()))
	require.Equal(t, []string{target}, umounts)

	// A mount at the target that existed before the acquisition is never released.
	write(winRecord("2", target, "rw,nodev,nosuid"))
	m = ops.newMount(winMain, target)
	_, err = m.acquire(t.Context(), func(context.Context) (string, error) { return "", failure })
	require.ErrorIs(t, err, errWindowsMountPolicy)
	require.NoError(t, m.release(t.Context()))
	require.Equal(t, []string{target}, umounts)
}

func TestWindowsReleaseIdentity(t *testing.T) {
	for _, tc := range []string{"replaced", "poll", "retry", "discovery", "discovery stack"} {
		t.Run(tc, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			write := useWindowsTable(t)
			target := t.TempDir()
			a := winRecord("2", target, "ro,nodev,nosuid")
			b := winRecord("3", target, "ro,nodev,nosuid")
			launch, busy := errors.New("launch"), errors.New("busy")
			calls, sleeps := 0, 0
			view := clearKeyView{
				run: func(context.Context, string, ...string) error {
					calls++
					require.Equal(t, 1, calls)
					if tc == "poll" {
						return nil
					}

					return busy
				},
				sleep: func(op context.Context, _ time.Duration) error {
					sleeps++
					require.Equal(t, 1, sleeps)
					cancel()
					require.NoError(t, op.Err())
					if tc == "discovery stack" {
						write(a, b)
					} else {
						write(b)
					}

					return nil
				},
			}

			ops := windowsCommands{sleep: view.sleep, run: func(op context.Context, name string, args ...string) (string, error) {
				return "", view.run(op, name, args...)
			}}
			m := ops.newMount(winMain, target)
			if strings.HasPrefix(tc, "discovery") {
				m.kind = winDiscovery
			}

			_, err := m.acquire(ctx, func(context.Context) (string, error) {
				write(a)
				if tc == "poll" {
					write("bad")
				}

				return "", launch
			})
			require.ErrorIs(t, err, launch)
			require.ErrorIs(t, err, errWindowsMountPolicy)
			if tc == "replaced" {
				write(b)
				require.ErrorIs(t, m.release(ctx), errWindowsMountPolicy)
				require.Zero(t, calls)
				return
			}

			write(a)
			if m.kind == winDiscovery {
				err = view.teardown(ctx, m)
			} else {
				err = nil
				finishWindowsMount(ctx, &err, m)
			}

			require.ErrorIs(t, err, errWindowsMountPolicy)
			require.Equal(t, "2", m.id)
			require.Equal(t, 1, calls)
			if tc != "poll" {
				require.ErrorIs(t, err, busy)
			}
		})
	}
}

func fakeViewCommand(write func(...string), name string, args []string) {
	target := args[len(args)-1]
	switch name {
	case "dislocker-fuse":
		write(winRecord("2", target, "ro,nodev,nosuid"))
	case "mount":
		write(winRecord("2", target, "ro,nodev,nosuid,nosymfollow"))
	case "umount":
		write()
	}
}

func TestClearKeyProtectionStopsDiscovery(t *testing.T) {
	for _, failAt := range []int{1, 2} {
		write := useWindowsTable(t)
		opens, drops := 0, 0
		failure := errors.New("remount")
		view := clearKeyView{
			base: t.TempDir(),
			run: func(_ context.Context, name string, args ...string) error {
				switch name {
				case "dislocker-fuse":
					opens++
					if opens < failAt {
						return errors.New("transient")
					}

				case "mount":
					return failure
				case "umount":
					drops++
				}

				fakeViewCommand(write, name, args)
				return nil
			},
			exists: func(context.Context, string) (bool, error) {
				t.Fatal("readiness before protection")
				return false, nil
			},
		}

		ops := windowsPartitionOps{
			oemID:     func(string) (string, error) { return oemIDBitLocker, nil },
			bitLocker: func(context.Context, string) (BitLockerState, error) { return stateClear, nil },
			clearKey:  view.inspect,
		}

		_, err := examineWindowsPartition(t.Context(), "2k22", internalUtil.LSBLKFields{Name: "sda1"}, ops)
		require.ErrorIs(t, err, failure)
		require.ErrorIs(t, err, errWindowsMountPolicy)
		require.Equal(t, failAt, opens)
		require.Equal(t, 1, drops)
	}
}

func TestWindowsMountAcquisition(t *testing.T) {
	for _, kind := range []windowsMountKind{winISO, winMain, winDecrypted, winRecovery, winBacking, winDiscovery, winWIM} {
		for _, tc := range []string{"existing", "before", "none", "failed", "left", "unknown", "moved", "stack", "mode", "both", "nodev", "nosuid", "cancel", "ok"} {
			t.Run(string(kind)+"/"+tc, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()

				write := useWindowsTable(t)
				const target = "/test"
				mode, wrong := "rw", "ro"
				if kind == winISO || kind == winDiscovery {
					mode, wrong = wrong, mode
				}

				base := mode + ",nodev,nosuid"
				good := winRecord("2", target, base)
				switch tc {
				case "existing":
					write(good)
				case "before":
					write("bad")
				case "moved":
					write(winRecord("2", "/old", base))
				}

				failure := errors.New("command")
				remounted := false
				ops := windowsCommands{run: func(_ context.Context, name string, args ...string) (string, error) {
					require.Equal(t, "mount", name)
					require.NotEqual(t, winISO, kind)
					remounted = true
					write(winRecord("2", target, base+",nosymfollow"))
					return "", nil
				}}

				m := ops.newMount(kind, target)
				repair, err := m.acquire(ctx, func(context.Context) (string, error) {
					switch tc {
					case "existing", "before":
						t.Fatal("launched on an unverified target")
					case "none":
						return "", nil
					case "failed":
						return ntfsFallback, failure
					case "left":
						write(good)
						return ntfsFallback, failure
					case "unknown":
						write("bad")
						return "", failure
					case "stack":
						write(good, winRecord("3", target, base))
					case "mode":
						write(winRecord("2", target, wrong+",nodev,nosuid"))
					case "both":
						write(winRecord("2", target, base+","+wrong))
					case "nodev", "nosuid":
						write(winRecord("2", target, strings.ReplaceAll(base, ","+tc, "")))
					case "cancel":
						write(good)
						cancel()
					default:
						write(good)
					}

					return "", nil
				})
				require.False(t, repair)
				if tc == "ok" || (kind == winWIM && (tc == "nodev" || tc == "nosuid")) {
					require.NoError(t, err)
					require.Equal(t, kind != winISO, remounted)
					return
				}

				require.False(t, remounted)
				if tc == "cancel" {
					require.ErrorIs(t, err, context.Canceled)
					return
				}

				require.Equal(t, tc != "failed", errors.Is(err, errWindowsMountPolicy))
				if tc == "failed" || tc == "left" || tc == "unknown" {
					require.ErrorIs(t, err, failure)
				}
			})
		}
	}
}

func TestWindowsProtectionRemount(t *testing.T) {
	for _, kind := range []windowsMountKind{winMain, winDecrypted, winRecovery, winBacking, winDiscovery, winWIM} {
		for _, tc := range []string{"failure", "replaced", "stack", "gone", "bad", "nodev", "nosuid", "nosymfollow", "mode", "ok"} {
			t.Run(string(kind)+"/"+tc, func(t *testing.T) {
				write := useWindowsTable(t)
				mode, options := "rw", "remount,bind,nosymfollow,nodev,nosuid"
				if kind == winDiscovery {
					mode, options = "ro", "remount,bind,ro,nosymfollow,nodev,nosuid"
				}

				base := mode + ",nodev,nosuid"
				final := base + ",nosymfollow"
				good := winRecord("2", "/test", final)
				failure := errors.New("remount")
				ops := windowsCommands{run: func(_ context.Context, name string, args ...string) (string, error) {
					require.Equal(t, "mount", name)
					require.Equal(t, []string{"-o", options, "/test"}, args)
					switch tc {
					case "failure":
						return "", failure
					case "replaced":
						write(winRecord("3", "/test", final))
					case "stack":
						write(good, winRecord("3", "/test", final))
					case "gone":
						write()
					case "bad":
						write("bad")
					case "mode":
						write(winRecord("2", "/test", "nodev,nosuid,nosymfollow"))
					default:
						write(strings.ReplaceAll(good, ","+tc, ""))
					}

					return "", nil
				}}

				m := ops.newMount(kind, "/test")
				_, err := m.acquire(t.Context(), func(context.Context) (string, error) {
					write(winRecord("2", "/test", base))
					return "", nil
				})
				if tc == "ok" {
					require.NoError(t, err)
					require.Equal(t, "2", m.id)
				} else {
					require.ErrorIs(t, err, errWindowsMountPolicy)
					require.ErrorContains(t, err, "attempt 1")
				}

				if tc == "failure" {
					require.ErrorIs(t, err, failure)
				}
			})
		}
	}
}

func TestWindowsWaitAbsent(t *testing.T) {
	for _, tc := range []string{"gone", "delay", "permanent", "cancel", "replacement", "stack", "unreadable"} {
		t.Run(tc, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			write := useWindowsTable(t)
			owned := winRecord("2", "/test", "rw")
			other := winRecord("3", "/test", "rw")
			switch tc {
			case "gone":
			case "replacement":
				write(other)
			case "stack":
				write(owned, other)
			case "unreadable":
				write("bad")
			default:
				write(owned)
			}

			m := &windowsMount{target: "/test", id: "2", armed: true}
			sleeps := 0
			err := m.waitAbsent(ctx, func(ctx context.Context, duration time.Duration) error {
				require.Equal(t, 100*time.Millisecond, duration)
				sleeps++
				switch tc {
				case "delay":
					write()
				case "cancel":
					cancel()
				default:
					return context.DeadlineExceeded
				}

				return ctx.Err()
			})
			switch tc {
			case "gone", "delay":
				require.NoError(t, err)
				require.False(t, m.armed)
			case "permanent":
				require.ErrorIs(t, err, context.DeadlineExceeded)
			case "cancel":
				require.ErrorIs(t, err, context.Canceled)
			default:
				require.ErrorIs(t, err, errWindowsMountPolicy)
			}

			require.Equal(t, tc == "delay" || tc == "permanent" || tc == "cancel", sleeps == 1)
		})
	}
}

func TestWindowsNTFSRepair(t *testing.T) {
	for _, source := range []struct {
		kind    windowsMountKind
		device  string
		options string
	}{
		{winMain, "/main", "nodev,nosuid"},
		{winRecovery, "/recovery", "nodev,nosuid"},
		{winDecrypted, filepath.Join(bitLockerMountPath, "dislocker-file"), "loop,nodev,nosuid"},
	} {
		for _, tc := range []string{"ok", "failed", "rw", "silent", "base", "busy", "reappears", "fix", "again", "stale", "unprotected", "first", "drop", "repair", "second", "protect"} {
			t.Run(string(source.kind)+"/"+tc, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()

				write := useWindowsTable(t)
				failure := errors.New("command")
				const target = "/test"
				ro := winRecord("2", target, "ro,nodev,nosuid")
				rw := winRecord("3", target, "rw,nodev,nosuid")
				var calls []string
				step := func(name string) {
					calls = append(calls, name)
					if tc == name {
						cancel()
					}
				}

				ops := windowsCommands{
					sleep: func(context.Context, time.Duration) error { return context.DeadlineExceeded },
					run: func(op context.Context, name string, args ...string) (string, error) {
						require.NoError(t, op.Err())
						switch {
						case name == "umount":
							step("drop")
							if tc != "busy" {
								write()
							}

						case name == "ntfsfix":
							require.Equal(t, []string{source.device}, args)
							require.NoError(t, requireUnmounted(target))
							step("repair")
							switch tc {
							case "fix":
								return "", failure
							case "reappears":
								write(ro)
							case "stale":
								write(winRecord("3", "/other", "rw"))
							}

						case args[0] == "-o":
							step("protect")
							if tc != "unprotected" {
								write(winRecord("3", target, "rw,nodev,nosuid,nosymfollow"))
							}

						default:
							require.Equal(t, "mount", name)
							require.Equal(t, []string{"-t", "ntfs-3g", "-o", source.options, source.device, target}, args)
							if len(calls) > 0 {
								step("second")
								if tc == "again" {
									write(ro)
									return ntfsFallback, nil
								}

								write(rw)
								return "", nil
							}

							step("first")
							write(ro)
							switch tc {
							case "failed":
								return ntfsFallback, failure
							case "silent":
								return "", nil
							case "rw":
								write(rw)
							case "base":
								write(winRecord("2", target, "ro,nodev"))
							}

							return ntfsFallback, nil
						}

						return "", nil
					},
				}

				m := ops.newMount(source.kind, target)
				err := mountWindowsNTFS(ctx, m, source.device)
				want := "first drop repair second protect"
				switch tc {
				case "ok":
					require.NoError(t, err)
					require.Equal(t, "3", m.id)
				case "first", "drop", "repair", "second", "protect":
					require.ErrorIs(t, err, context.Canceled)
					head, _, _ := strings.Cut(want, tc)
					want = head + tc
				case "busy":
					want = "first drop"
					require.ErrorIs(t, err, context.DeadlineExceeded)
				case "fix":
					want = "first drop repair"
					require.ErrorIs(t, err, failure)
					require.ErrorContains(t, err, "contains an unclean file system")
				default:
					require.ErrorIs(t, err, errWindowsMountPolicy)
					switch tc {
					case "reappears":
						want = "first drop repair"
						require.False(t, m.armed)
					case "again", "stale":
						want = "first drop repair second"
						if tc == "again" {
							require.ErrorContains(t, err, "NTFS volume \""+source.device+"\" is still read-only after ntfsfix")
						}

					case "unprotected":
					default:
						want = "first"
						if tc == "failed" {
							require.ErrorIs(t, err, failure)
						}
					}
				}

				require.Equal(t, want, strings.Join(calls, " "))
			})
		}
	}
}

func TestWindowsMountDiagnostics(t *testing.T) {
	write := useWindowsTable(t)
	var buf bytes.Buffer
	old := slog.Default()
	t.Cleanup(func() { slog.SetDefault(old) })
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	repaired := false
	ops := windowsCommands{run: func(_ context.Context, name string, args ...string) (string, error) {
		switch name {
		case "ntfsfix":
			repaired = true
		case "umount":
			write()
		case "mount":
			if args[0] == "-o" {
				write(winRecord("3", "/test", "rw,nodev,nosuid,nosymfollow"))
			} else if repaired {
				write(winRecord("3", "/test", "rw,nodev,nosuid"))
			} else {
				write(winRecord("2", "/test", "ro,nodev,nosuid"))
				return "secret " + ntfsFallback, nil
			}
		}

		return "", nil
	}}

	require.NoError(t, mountWindowsNTFS(t.Context(), ops.newMount(winMain, "/test"), "/dev/test"))
	require.NoError(t, requireMountFlags("/test", nil, "nodev"))
	out := buf.String()
	require.Contains(t, out, `"Verified Windows repair fallback" kind=main target=/test attempt=1 mount_id=2`)
	require.Contains(t, out, `"Verified Windows mount" kind=main target=/test attempt=2 mount_id=3`)
	require.Contains(t, out, `"Verified Linux mount" target=/test flags=rw,nodev,nosuid,nosymfollow`)
	require.NotContains(t, out, "secret")
}
