package worker

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// fgtStubHeader starts every stub: has <fault> is true when FAULTS names the fault.
const fgtStubHeader = `#!/bin/sh
has() {
  case " $FAULTS " in
    *" $1 "*) return 0 ;;
  esac

  return 1
}

`

// fgtStubs are the commands that the replacement script runs against real devices; the tests replace them. FAULTS
// selects the injected failures, LOG records the calls and TABLE is the fake mount table ("MAJ:MIN TARGET" lines).
// A stub refuses (exit 2) a call that the script must never make.
var fgtStubs = map[string]string{
	"modprobe": `echo "modprobe $*" >> "$LOG"`,
	"qemu-nbd": `echo "qemu-nbd $*" >> "$LOG"
if [ "$1" = --disconnect ] && has disconnect; then
  exit 1
fi
if [ "$1" = --read-only ] && has connect; then
  exit 1
fi`,
	"blockdev": `[ "$1" = --getsize64 ] || exit 2
if [ "$2" = "$MM_TEST_ROOT/dev/nbd0p1" ] && has late-partition; then
  echo x >> "$MM_TEST_ROOT/partition-probes"
  [ "$(wc -l < "$MM_TEST_ROOT/partition-probes")" -ge 3 ] || exit 1
fi
exec "$REAL_STAT" -c %s -- "$2"`,
	"sync": `echo "sync $*" >> "$LOG"
exec "$REAL_SYNC" "$@"`,
	"stat": `if [ "$1" = -Lc ]; then
  [ "$#" -eq 4 ] && [ "$2" = '%Hr:%Lr' ] && [ "$3" = -- ] && [ "$4" = "$ROOTFILE" ] || exit 2
  echo 254:7
  exit 0
fi
if has stat-fail && [ "$1" = -c ] && [ "$2" = %s ]; then
  "$REAL_STAT" "$@" || exit 2
  exit 1
fi
exec "$REAL_STAT" "$@"`,
	"findmnt": `[ "$*" = "-rn -o MAJ:MIN,TARGET" ] || exit 2
if has findmnt || [ -e "$MM_TEST_ROOT/findmnt-fails" ]; then
  echo "0:1 /"
  exit 1
fi
if has findmnt-empty; then
  exit 0
fi
cat "$TABLE"`,
	"mount": `echo "mount $*" >> "$LOG"
src=$3
dst=$4
[ "$#" -eq 4 ] && [ "$1" = -o ] || exit 2

case "$src" in
  "$ROOTFILE")
    opts=nodev,nosuid,noexec
    point=target
    dev=254:7
    ;;
  "$MM_TEST_ROOT/dev/nbd0p1")
    opts=ro,nodev,nosuid,noexec
    point=target
    dev=43:1
    ;;
  "$MM_TEST_ROOT"/tmp/fortigate-boot.*)
    opts=loop,ro,nodev,nosuid,noexec
    point=backup
    dev=7:0
    ;;
  *) exit 2 ;;
esac

[ "$2" = "$opts" ] && [ "$dst" = "$MM_TEST_ROOT/run/mount/$point" ] || exit 2
if [ "$point" = backup ] && has mount-backup; then
  exit 1
fi

if [ "$src" = "$ROOTFILE" ] && has mount-dest; then
  exit 1
fi

if [ "$src" = "$ROOTFILE" ] && has mount-dest-ghost; then
  echo "$dev $dst" >> "$TABLE" || exit 2
  if has query-after-mount; then
    touch "$MM_TEST_ROOT/findmnt-fails" || exit 2
  fi

  exit 1
fi

echo "$dev $dst" >> "$TABLE"`,
	"umount": `echo "umount $*" >> "$LOG"
if grep -Fxq "254:7 $1" "$TABLE" && has umount-dest; then
  exit 1
fi
awk -v t="$1" '{ i = index($0, " "); if (substr($0, i + 1) != t) print }' "$TABLE" > "$TABLE.new"
mv "$TABLE.new" "$TABLE"`,
	"dd": `src=
dst=
for a in "$@"; do
  case "$a" in
    if=*) src=${a#if=} ;;
    of=*) dst=${a#of=} ;;
  esac
done

case "$src" in
  "$ROOTFILE") op=backup ;;
  "$MM_TEST_ROOT/dev/nbd0p1") op=replace ;;
  "$MM_TEST_ROOT"/tmp/fortigate-boot.*) op=rollback ;;
  *) exit 2 ;;
esac

echo "dd $op" >> "$LOG" || exit 2

if [ "$op" = backup ]; then
  [ "$4" = conv=fsync ] || exit 2
else
  [ "$dst" = "$ROOTFILE" ] && [ "$4" = conv=fsync,notrunc ] || exit 2
  if grep -q '^254:7 ' "$TABLE"; then
    exit 2
  fi
fi

if [ "$op" = replace ] && has write-partial; then
  "$REAL_DD" if="$src" of="$dst" bs=4096 count=1 conv=notrunc status=none || exit 2
  exit 1
fi

if [ "$op" = rollback ] && has restore-fail; then
  exit 1
fi

# The corruption is the last byte that the script compares: the size of the source minus one.
if has "${op}-corrupt"; then
  "$REAL_DD" "$@" || exit 1
  size=$("$REAL_STAT" -c %s -- "$src") || exit 2
  printf Z | "$REAL_DD" of="$dst" bs=1 seek=$((size - 1)) conv=notrunc status=none
  exit $?
fi

exec "$REAL_DD" "$@"`,
	"cp": `"$REAL_CP" "$@" || exit 1
dst=
for a in "$@"; do
  dst=$a
done
if has cp-fail; then
  exit 1
fi
case "${dst##*/}" in
  config)
    if has cp-omit; then
      rm -f "$dst/sub/file"
    elif has cp-bytes; then
      printf '%s' '#config-version=FGVM64-7.2.9' > "$dst/sys_global.conf.gz.v1" || exit 2
    elif has cp-link; then
      rm -f "$dst/sys_global.conf.gz"
      ln -s ./sys_global.conf.gz.v1 "$dst/sys_global.conf.gz" || exit 2
    fi
    ;;
  data.txt)
    if has vanish; then
      rm -f "$MM_TEST_ROOT/run/mount/backup/.hidden"
    fi
    ;;
esac
exit 0`,
}

type fgtEnv struct {
	root     string
	rootFile string
	target   string
	guest    string
	log      string
	table    string
	original []byte
	image    []byte
}

func fgtSetup(t *testing.T, imageSize int) *fgtEnv {
	t.Helper()

	root := t.TempDir()
	e := &fgtEnv{
		root:     root,
		rootFile: filepath.Join(root, "disk", "root.img"),
		target:   filepath.Join(root, "run", "mount", "target"),
		guest:    filepath.Join(root, "run", "mount", "backup"),
		log:      filepath.Join(root, "calls.log"),
		table:    filepath.Join(root, "mounts"),
	}

	for _, dir := range []string{"bin", "dev", "disk", "tmp", "run/mount/target", "run/mount/backup"} {
		require.NoError(t, os.MkdirAll(filepath.Join(root, dir), 0o755))
	}

	e.original = bytes.Repeat([]byte("guest-boot-"), 6000)[:65536]
	e.image = bytes.Repeat([]byte("image-boot-"), 7000)[:imageSize]
	require.NoError(t, os.WriteFile(e.rootFile, e.original, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(root, "dev", "nbd0p1"), e.image, 0o600))
	require.NoError(t, os.WriteFile(e.table, []byte("0:1 /\n"), 0o600))
	require.NoError(t, os.WriteFile(e.log, nil, 0o600))

	// The image file system: boot files and the flag that asks for an extraction on the first boot.
	fgtWrite(t, e.target, map[string]string{
		"rootfs.gz":    "image rootfs",
		"flatkc":       "image kernel",
		"extract.flag": "",
		"lost+found/":  "",
	})

	// The guest file system: its configuration (a link to the active file), its own entries and an old flag.
	fgtWrite(t, e.guest, map[string]string{
		"config/sys_global.conf.gz.v1": "#config-version=FGVM64-7.2.8",
		"config/sub/file":              "guest setting",
		"rootfs.gz":                    "guest rootfs",
		"data.txt":                     "guest data",
		".hidden":                      "hidden",
		"-dash name":                   "dash",
		"extract.flag":                 "",
		"lost+found/":                  "",
	})

	require.NoError(t, os.Symlink("sys_global.conf.gz.v1", filepath.Join(e.guest, "config", "sys_global.conf.gz")))

	for name, body := range fgtStubs {
		require.NoError(t, os.WriteFile(filepath.Join(root, "bin", name), []byte(fgtStubHeader+body+"\n"), 0o755))
	}

	return e
}

func fgtWrite(t *testing.T, base string, files map[string]string) {
	t.Helper()

	for name, body := range files {
		path := filepath.Join(base, name)
		if strings.HasSuffix(name, "/") {
			require.NoError(t, os.MkdirAll(path, 0o755))
			continue
		}

		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
		require.NoError(t, os.WriteFile(path, []byte(body), 0o644))
	}
}

// fgtRun runs the embedded replacement script, as ReplaceFortigateBoot does, with the stubs first on PATH.
func fgtRun(t *testing.T, e *fgtEnv, faults string, args ...string) (int, string) {
	t.Helper()

	script, err := embeddedScripts.ReadFile("scripts/fortigate-replace-boot.sh")
	require.NoError(t, err)

	file := filepath.Join(e.root, "fortigate-replace-boot.sh")
	require.NoError(t, os.WriteFile(file, script, 0o755))

	// The stubs call the real tools by these paths, resolved before the stubs come first on PATH.
	tools := map[string]string{}
	for _, tool := range []string{"stat", "dd", "cp", "sync"} {
		path, err := exec.LookPath(tool)
		require.NoError(t, err)
		tools[tool] = path
	}

	env := []string{
		"PATH=" + filepath.Join(e.root, "bin") + ":" + os.Getenv("PATH"),
		"MM_TEST_ROOT=" + e.root,
		"FAULTS=" + faults,
		"LOG=" + e.log,
		"TABLE=" + e.table,
		"ROOTFILE=" + e.rootFile,
		"REAL_STAT=" + tools["stat"],
		"REAL_DD=" + tools["dd"],
		"REAL_CP=" + tools["cp"],
		"REAL_SYNC=" + tools["sync"],
	}

	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()

	if args == nil {
		args = []string{filepath.Join(e.root, "fortigate.qcow2"), e.rootFile, "-o", "subvol=x"}
	}

	cmd := exec.CommandContext(ctx, "/bin/sh", append([]string{file}, args...)...)
	cmd.Env = env
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err = cmd.Run()
	require.NoError(t, ctx.Err())
	require.Empty(t, stdout.String())

	rc := 0
	if err != nil {
		exitErr := &exec.ExitError{}
		require.ErrorAs(t, err, &exitErr)
		rc = exitErr.ExitCode()
	}

	return rc, stderr.String()
}

func TestFortigateReplaceBoot(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("the replacement script runs on the Linux worker")
	}

	const (
		pre      = "pre-write"
		success  = "success"
		restored = "restored"
		blocked  = "destination mounted or unverifiable"
		failed   = "restore copy failed"
		corrupt  = "restore verification failed"
	)

	tests := []struct {
		name      string
		faults    string
		imageSize int
		setup     func(t *testing.T, e *fgtEnv)
		want      string
		early     bool
		noNBD     bool
		stderr    string
	}{
		{name: "replaced, guest entries and config restored", want: success},
		{name: "image as large as the destination", imageSize: 65536, want: success},
		{name: "image one byte too large", imageSize: 65537, want: pre, stderr: "fortigate: image partition (65537 bytes) exceeds destination capacity (65536 bytes)"},
		{
			name: "image has its own config", want: pre, stderr: "fortigate: config collision: the FortiGate image already contains config",
			setup: func(t *testing.T, e *fgtEnv) {
				t.Helper()
				require.NoError(t, os.MkdirAll(filepath.Join(e.target, "config"), 0o755))
			},
		},
		{
			name: "image has a dangling config link", want: pre, stderr: "fortigate: config collision: the FortiGate image already contains config",
			setup: func(t *testing.T, e *fgtEnv) {
				t.Helper()
				require.NoError(t, os.Symlink("missing", filepath.Join(e.target, "config")))
			},
		},
		{
			name: "guest config is a link to a directory", want: pre, stderr: "fortigate: unsupported guest config",
			setup: func(t *testing.T, e *fgtEnv) {
				t.Helper()
				require.NoError(t, os.RemoveAll(filepath.Join(e.guest, "config")))
				require.NoError(t, os.Symlink(".", filepath.Join(e.guest, "config")))
			},
		},
		{
			name: "FIFO in the guest config", want: pre, stderr: "fortigate: unsupported guest config",
			setup: func(t *testing.T, e *fgtEnv) {
				t.Helper()
				require.NoError(t, exec.Command("mkfifo", filepath.Join(e.guest, "config", "pipe")).Run())
			},
		},
		{name: "backup not verified", faults: "backup-corrupt", want: pre, stderr: "fortigate: backup verification failed"},
		{name: "backup size query fails after printing the size", faults: "stat-fail", want: pre, stderr: "fortigate: backup verification failed"},
		{name: "mount table not readable", faults: "findmnt", want: pre, early: true, stderr: "fortigate: destination or mount point busy or unverifiable"},
		{
			name: "destination already mounted", want: pre, early: true, stderr: "fortigate: destination or mount point busy or unverifiable",
			setup: func(t *testing.T, e *fgtEnv) {
				t.Helper()
				require.NoError(t, os.WriteFile(e.table, []byte("0:1 /\n254:7 /mnt\n"), 0o600))
			},
		},
		{name: "backup mount fails", faults: "mount-backup", want: pre, stderr: "fortigate: cannot mount backup"},
		{
			name: "too many guest entries", want: pre, stderr: "fortigate: too many guest entries (4097)",
			setup: func(t *testing.T, e *fgtEnv) {
				t.Helper()
				// With the seven fixture entries: 4097 top-level entries, one above the limit.
				for i := range 4090 {
					require.NoError(t, os.WriteFile(filepath.Join(e.guest, fmt.Sprintf("f%d", i)), nil, 0o644))
				}
			},
		},
		{name: "mount table empty", faults: "findmnt-empty", want: pre, early: true, stderr: "fortigate: destination or mount point busy or unverifiable"},
		{
			name: "mount point in use", want: pre, early: true, stderr: "fortigate: destination or mount point busy or unverifiable",
			setup: func(t *testing.T, e *fgtEnv) {
				t.Helper()
				require.NoError(t, os.WriteFile(e.table, []byte("0:1 /\n7:3 "+e.target+"\n"), 0o600))
			},
		},
		{
			name: "malformed mount table record", want: pre, early: true, stderr: "fortigate: destination or mount point busy or unverifiable",
			setup: func(t *testing.T, e *fgtEnv) {
				t.Helper()
				require.NoError(t, os.WriteFile(e.table, []byte("0:1 /\nbad /mnt\n"), 0o600))
			},
		},
		{
			name: "mount table record with an extra field", want: pre, early: true, stderr: "fortigate: destination or mount point busy or unverifiable",
			setup: func(t *testing.T, e *fgtEnv) {
				t.Helper()
				require.NoError(t, os.WriteFile(e.table, []byte("0:1 /\n7:3 "+e.target+" x\n"), 0o600))
			},
		},
		{
			name: "mount table record with a non-canonical device number", want: pre, early: true, stderr: "fortigate: destination or mount point busy or unverifiable",
			setup: func(t *testing.T, e *fgtEnv) {
				t.Helper()
				require.NoError(t, os.WriteFile(e.table, []byte("0:1 /\n0254:7 /mnt\n"), 0o600))
			},
		},
		{name: "image connection fails", faults: "connect", want: pre, noNBD: true, stderr: "fortigate: cannot connect image read-only"},
		{name: "image partition appears late", faults: "late-partition", want: success},
		{
			name: "image partition never appears", want: pre, stderr: "fortigate: image partition not ready",
			setup: func(t *testing.T, e *fgtEnv) {
				t.Helper()
				require.NoError(t, os.Remove(filepath.Join(e.root, "dev", "nbd0p1")))
			},
		},
		{name: "replacement bytes wrong", faults: "replace-corrupt", want: restored, stderr: "fortigate: replacement verification failed"},
		{name: "partial replacement write", faults: "write-partial", want: restored, stderr: "fortigate: replacement copy failed"},
		{name: "destination mount fails", faults: "mount-dest", want: restored, stderr: "fortigate: cannot mount destination"},
		{name: "copy fails", faults: "cp-fail", want: restored, stderr: "fortigate: guest entry restore failed"},
		{name: "config file omitted", faults: "cp-omit", want: restored, stderr: "fortigate: config verification failed"},
		{name: "config bytes changed", faults: "cp-bytes", want: restored, stderr: "fortigate: config verification failed"},
		{name: "config link text changed", faults: "cp-link", want: restored, stderr: "fortigate: config verification failed"},
		{name: "guest entry gone after the inventory", faults: "vanish", want: restored, stderr: "fortigate: guest entry restore failed: 6 of 7 entries found"},
		{name: "disconnect fails after the conversion", faults: "disconnect", want: restored, stderr: "fortigate: cannot disconnect image"},
		{name: "destination unmount fails during cleanup", faults: "cp-fail umount-dest", want: blocked, stderr: "fortigate: guest entry restore failed"},
		{name: "destination unmount fails after the conversion", faults: "umount-dest", want: blocked, stderr: "fortigate: cannot unmount destination"},
		{name: "failed mount leaves the destination mounted", faults: "mount-dest-ghost", want: blocked, stderr: "fortigate: cannot mount destination"},
		{name: "failed mount leaves the mount status unknown", faults: "mount-dest-ghost query-after-mount", want: blocked, stderr: "fortigate: cannot mount destination"},
		{name: "restore copy fails", faults: "cp-fail restore-fail", want: failed, stderr: "fortigate: guest entry restore failed"},
		{name: "restore bytes wrong", faults: "cp-fail rollback-corrupt", want: corrupt, stderr: "fortigate: guest entry restore failed"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			size := tt.imageSize
			if size == 0 {
				size = 40000
			}

			e := fgtSetup(t, size)
			if tt.setup != nil {
				tt.setup(t, e)
			}

			before, err := os.ReadFile(e.table)
			require.NoError(t, err)

			rc, stderr := fgtRun(t, e, tt.faults)
			if tt.stderr != "" {
				require.Contains(t, stderr, tt.stderr)
			}

			calls, err := os.ReadFile(e.log)
			require.NoError(t, err)
			switch {
			case tt.early:
				require.NotContains(t, string(calls), "qemu-nbd")
			case tt.noNBD:
				require.Contains(t, string(calls), "qemu-nbd --read-only --connect "+e.root+"/dev/nbd0 ")
				require.NotContains(t, string(calls), "qemu-nbd --disconnect")
			default:
				require.Contains(t, string(calls), "qemu-nbd --read-only --connect "+e.root+"/dev/nbd0 ")
				require.Contains(t, string(calls), "qemu-nbd --disconnect "+e.root+"/dev/nbd0")
			}

			disk, err := os.ReadFile(e.rootFile)
			require.NoError(t, err)
			backups, err := filepath.Glob(filepath.Join(e.root, "tmp", "fortigate-boot.*"))
			require.NoError(t, err)

			switch tt.want {
			case success:
				require.Equal(t, 0, rc, stderr)
				require.Empty(t, stderr)
				require.Equal(t, e.image, disk[:len(e.image)])
				require.Equal(t, e.original[len(e.image):], disk[len(e.image):])
				require.Empty(t, backups)
				fgtCheckRestored(t, e)
				fgtCheckSequence(t, e, string(calls))
			case pre:
				require.Equal(t, 1, rc)
				require.Equal(t, e.original, disk)
				require.NotContains(t, stderr, "restored")
				require.Empty(t, backups)
			case restored:
				require.Equal(t, 1, rc)
				require.Equal(t, e.original, disk)
				require.Equal(t, 1, strings.Count(stderr, "fortigate: restored and verified\n"))
				require.NotContains(t, stderr, "fortigate: NOT restored")
				require.Empty(t, backups)
			case blocked, failed, corrupt:
				// The original error stays, the backup stays, and a blocked restore never writes the destination.
				require.Equal(t, 1, rc)
				require.Len(t, backups, 1)
				require.Contains(t, stderr, "fortigate: NOT restored ("+tt.want+"), backup "+backups[0]+"\n")
				require.Equal(t, 1, strings.Count(stderr, "fortigate: NOT restored"))
				require.NotContains(t, stderr, "fortigate: restored and verified")

				backup, err := os.ReadFile(backups[0])
				require.NoError(t, err)
				require.Equal(t, e.original, backup)

				wantDisk := bytes.Clone(e.original)
				if tt.want == corrupt {
					wantDisk[len(wantDisk)-1] = 'Z'
				} else {
					copy(wantDisk, e.image)
				}

				require.Equal(t, wantDisk, disk)
			default:
				t.Fatalf("unknown outcome %q", tt.want)
			}

			replacements, rollbacks := 1, 0
			if tt.want == pre {
				replacements = 0
			}

			if tt.want == restored || tt.want == failed || tt.want == corrupt {
				rollbacks = 1
			}

			require.Equal(t, replacements, strings.Count(string(calls), "dd replace\n"))
			require.Equal(t, rollbacks, strings.Count(string(calls), "dd rollback\n"))

			// Every mount that the run made is released, except a destination that blocks the restore.
			wantTable := string(before)
			if tt.want == blocked {
				wantTable += "254:7 " + e.target + "\n"
			}

			table, err := os.ReadFile(e.table)
			require.NoError(t, err)
			require.Equal(t, wantTable, string(table))
		})
	}
}

func TestFortigateReplaceBootArguments(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("the replacement script runs on the Linux worker")
	}

	e := fgtSetup(t, 40000)
	rc, stderr := fgtRun(t, e, "", "", e.rootFile)
	require.Equal(t, 1, rc)
	require.Equal(t, "fortigate: missing image or destination\n", stderr)

	rc, stderr = fgtRun(t, e, "", "image.qcow2")
	require.Equal(t, 1, rc)
	require.Equal(t, "fortigate: missing image or destination\n", stderr)

	calls, err := os.ReadFile(e.log)
	require.NoError(t, err)
	require.Empty(t, calls)

	disk, err := os.ReadFile(e.rootFile)
	require.NoError(t, err)
	require.Equal(t, e.original, disk)
}

func fgtCheckRestored(t *testing.T, e *fgtEnv) {
	t.Helper()

	read := func(name string) string {
		t.Helper()

		data, err := os.ReadFile(filepath.Join(e.target, name))
		require.NoError(t, err)

		return string(data)
	}

	// The image keeps its own entries; the guest-only entries come back; the flag is gone.
	require.Equal(t, "image rootfs", read("rootfs.gz"))
	require.Equal(t, "image kernel", read("flatkc"))
	require.Equal(t, "guest data", read("data.txt"))
	require.Equal(t, "hidden", read(".hidden"))
	require.Equal(t, "dash", read("-dash name"))
	require.Equal(t, "guest setting", read("config/sub/file"))
	require.Equal(t, "#config-version=FGVM64-7.2.8", read("config/sys_global.conf.gz.v1"))

	link, err := os.Readlink(filepath.Join(e.target, "config", "sys_global.conf.gz"))
	require.NoError(t, err)
	require.Equal(t, "sys_global.conf.gz.v1", link)

	_, err = os.Lstat(filepath.Join(e.target, "extract.flag"))
	require.ErrorIs(t, err, os.ErrNotExist)
}

// fgtCheckSequence checks the calls of a successful run, in order: the image is attached read-only and inspected
// before the write, the destination is synced before its release, and every resource is released.
func fgtCheckSequence(t *testing.T, e *fgtEnv, calls string) {
	t.Helper()

	target := e.root + "/run/mount/target"
	want := []string{
		"modprobe nbd",
		"qemu-nbd --read-only --connect " + e.root + "/dev/nbd0 " + e.root + "/fortigate.qcow2",
		"dd backup",
		"mount -o loop,ro,nodev,nosuid,noexec <backup> " + e.root + "/run/mount/backup",
		"mount -o ro,nodev,nosuid,noexec " + e.root + "/dev/nbd0p1 " + target,
		"umount " + target,
		"dd replace",
		"mount -o nodev,nosuid,noexec " + e.rootFile + " " + target,
		"sync -f -- " + target,
		"umount " + target,
		"umount " + e.root + "/run/mount/backup",
		"qemu-nbd --disconnect " + e.root + "/dev/nbd0",
	}

	backup := regexp.MustCompile(`\S*/tmp/fortigate-boot\.\S+`)
	got := strings.Split(strings.TrimSuffix(backup.ReplaceAllString(calls, "<backup>"), "\n"), "\n")
	require.Equal(t, want, got)
}
