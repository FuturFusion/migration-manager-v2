package worker

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func runCloneMeta(t *testing.T, dir string, args []string, env ...string) (string, string, int) {
	t.Helper()

	const stub = `#!/bin/sh
set -eu
name=${0##*/}
{
  printf '%s' "$name"
  printf '\t%s' "$@"
  printf '\n'
} >> calls

case "$name" in
  mount) mkdir -p "$4" ;;
  blockdev)
    case "$2" in
      /dev/mma) sectors=$MMA ;;
      /dev/mmb) sectors=$MMB ;;
      *) exit 2 ;;
    esac
    case "$1" in
      --getsz)
        if [ -e probed ]; then
          case "$FAIL" in
            probe) echo "$sectors"; exit 1 ;;
            empty) exit 0 ;;
          esac
        fi
        : > probed
        echo "$sectors" ;;
      --getsize64) echo $((sectors * 512)) ;;
      *) exit 2 ;;
    esac ;;
  stat)
    case "$*" in
      "-f -c %a $DRYRUN") echo "$BLOCKS" ;;
      "-f -c %S $DRYRUN") echo "$SIZE" ;;
      *) exit 2 ;;
    esac
    [ "$FAIL" != "$3" ] ;;
  truncate|fallocate|dmsetup|udevadm) : ;;
  losetup)
    n=0
    if [ -e loop ]; then read -r n < loop; fi
    echo "/dev/loop$n"
    echo $((n + 1)) > loop ;;
esac
`

	data, err := embeddedScripts.ReadFile("scripts/setup-root-disk-clone.sh")
	require.NoError(t, err)

	script := string(data)
	for _, call := range []string{"\n  cleanup\n", "\ncleanup > /dev/null\n"} {
		require.Equal(t, 1, strings.Count(script, call))
		script = strings.Replace(script, call, "\n:\n", 1)
	}

	require.Equal(t, 9, strings.Count(script, "/tmp/dryrun"))
	script = strings.ReplaceAll(script, "/tmp/dryrun", `${DRYRUN}`)

	for _, name := range []string{"mount", "blockdev", "stat", "truncate", "fallocate", "losetup", "dmsetup", "udevadm"} {
		err := os.WriteFile(filepath.Join(dir, name), []byte(stub), 0o700)
		require.NoError(t, err)
	}

	argv := append([]string{"-c", script, "setup-root-disk-clone.sh"}, args...)
	cmd := exec.CommandContext(t.Context(), "/bin/sh", argv...)
	cmd.Dir = dir
	cmd.Env = append([]string{
		"PATH=" + dir + ":/usr/bin:/bin",
		"DRYRUN=" + filepath.Join(dir, "dryrun"),
		"MMA=16777216", "MMB=8388608", "BLOCKS=8486", "SIZE=4096", "FAIL=",
	}, env...)

	var stderr strings.Builder
	cmd.Stderr = &stderr
	err = cmd.Run()
	if err != nil {
		var exit *exec.ExitError
		require.ErrorAs(t, err, &exit)
	}

	calls, err := os.ReadFile(filepath.Join(dir, "calls"))
	require.NoError(t, err, "%s", stderr.String())

	return string(calls), stderr.String(), cmd.ProcessState.ExitCode()
}

func TestCloneMetadata(t *testing.T) {
	for _, tc := range []struct {
		name    string
		sectors string
		bytes   string
		both    bool
	}{
		{"8 GiB and 4 GiB exact fit", "16777216", "17575936", true},
		{"100 GiB", "209715200", "26669056", false},
		{"8 TiB", "17179869184", "826839040", false},
		{"64 TiB", "137438953472", "826839040", false},
		{"full bitset block", "260608", "16789504", false},
		{"one more sector", "260609", "16801792", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			args := []string{"plain=/dev/mma"}
			blocks := "201865"
			if tc.both {
				args = append(args, "plain=/dev/mmb")
				blocks = "8486"
			}

			calls, stderr, rc := runCloneMeta(t, dir, args, "MMA="+tc.sectors, "BLOCKS="+blocks)
			require.Zero(t, rc, "%s", stderr)
			require.Equal(t, len(args), strings.Count(calls, "fallocate\t"))
			require.Equal(t, len(args), strings.Count(calls, "dmsetup\t"))

			root := filepath.Join(dir, "dryrun")
			require.Contains(t, calls, "fallocate\t-l\t"+tc.bytes+"\t"+root+"/meta_mma.img\n")
			// Each disk gets a destination loop, a metadata loop and an outer partition loop.
			require.Contains(t, calls, "\t--table\t0 "+tc.sectors+" clone /dev/loop1 /dev/loop0 /dev/mma ")
			if tc.both {
				require.Contains(t, calls, "fallocate\t-l\t17182720\t"+root+"/meta_mmb.img\n")
				require.Contains(t, calls, "\t--table\t0 8388608 clone /dev/loop4 /dev/loop3 /dev/mmb ")
			}
		})
	}
}

func TestCloneMetadataFailure(t *testing.T) {
	const (
		short       = "Insufficient %s space for preview clone metadata (need 34758656 bytes, available "
		invalidStat = "Invalid filesystem statistics for %s"
	)

	both := []string{"plain=/dev/mma", "plain=/dev/mmb"}
	one := both[:1]
	for _, tc := range []struct {
		name string
		args []string
		env  []string
		want string
	}{
		{"one block short", both, []string{"BLOCKS=8485"}, short + "34754560 bytes)"},
		{"smaller blocks", both, []string{"SIZE=1024"}, short + "8689664 bytes)"},
		{"no blocks", both, []string{"BLOCKS=0"}, short + "0 bytes)"},
		{"failed second disk", both, []string{"FAIL=probe"}, ""},
		{"empty second disk", both, []string{"FAIL=empty"}, "Invalid sector count for /dev/mmb: "},
		{"zero sectors", both, []string{"MMB=0"}, "Invalid sector count for /dev/mmb: 0"},
		{"bad sectors", both, []string{"MMB=2+2"}, "Invalid sector count for /dev/mmb: 2+2"},
		{"failed setup probe", one, []string{"FAIL=probe"}, ""},
		{"empty setup probe", one, []string{"FAIL=empty"}, "Invalid sector count for /dev/mma: "},
		{"failed available blocks", both, []string{"FAIL=%a"}, ""},
		{"failed block size", both, []string{"FAIL=%S"}, ""},
		{"empty blocks", both, []string{"BLOCKS="}, invalidStat},
		{"bad block size", both, []string{"SIZE=4k"}, invalidStat},
		{"zero block size", both, []string{"SIZE=0"}, invalidStat},
		{"missing separator", []string{"plain"}, nil, "Invalid disk or type: plain"},
		{"missing type", []string{"=/dev/mma"}, nil, "Invalid disk or type: =/dev/mma"},
		{"missing disk", []string{"plain="}, nil, "Invalid disk or type: plain="},
		{"extra separator", []string{"plain=/dev/mma=x"}, nil, "Invalid disk or type: plain=/dev/mma=x"},
		{"unknown type", []string{"bad=/dev/mma"}, nil, "Unknown partition type: bad"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			calls, stderr, rc := runCloneMeta(t, dir, tc.args, tc.env...)
			require.Equal(t, 1, rc, "%s", stderr)
			require.NotRegexp(t, `(?m)^(truncate|fallocate|losetup|dmsetup)\t`, calls)
			if tc.env == nil { // Malformed arguments must fail before probing.
				require.NotContains(t, calls, "blockdev\t")
			}

			want := tc.want
			if strings.Contains(want, "%s") {
				want = fmt.Sprintf(want, filepath.Join(dir, "dryrun"))
			}

			if want != "" {
				// Check a whole line so the shell trace cannot satisfy the assertion.
				require.Contains(t, strings.Split(stderr, "\n"), want)
			}
		})
	}
}
