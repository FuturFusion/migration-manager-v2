package worker

import (
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDebianPurgeOpenVMTools(t *testing.T) {
	const stub = `#!/bin/sh
set -eu
name=${0##*/}
printf '%s\000' "$name" "$#" "$@" >> calls

if [ "$name" = dpkg-query ]; then
  printf '%s' "$ROWS"
  exit "$QUERY_RC"
fi

case "$*" in
  *autoremove*|*auto-remove*|*autopurge*|*auto-purge*) /bin/rm -f sentinel ;;
esac
exit "$APT_RC"
`

	const (
		base    = "open-vm-tools install ok installed\n"
		desktop = "open-vm-tools-desktop install ok installed\n"
	)

	script, err := embeddedScripts.ReadFile("scripts/debian-purge-open-vm-tools.sh")
	require.NoError(t, err)

	tests := []struct {
		name    string
		rows    string
		queryRC int
		aptRC   int
		purge   []string
		wantRC  int
	}{
		{name: "neither known", queryRC: 1},
		{name: "base only", rows: base, queryRC: 1, purge: []string{"open-vm-tools"}},
		{name: "desktop only", rows: desktop, queryRC: 1, purge: []string{"open-vm-tools-desktop"}},
		{name: "both", rows: base + desktop, purge: []string{"open-vm-tools", "open-vm-tools-desktop"}},
		{name: "config files", rows: "open-vm-tools deinstall ok config-files\n", queryRC: 1},
		{name: "not installed", rows: "open-vm-tools unknown ok not-installed\n", queryRC: 1},
		{
			name: "base held, desktop half-configured",
			rows: "open-vm-tools hold ok installed\nopen-vm-tools-desktop install ok half-configured\n",
		},
		{
			name: "desktop held, base half-configured",
			rows: "open-vm-tools install ok half-configured\nopen-vm-tools-desktop hold ok installed\n",
		},
		{
			name: "similar names",
			rows: "open-vm-tools-dev install ok installed\nopen-vm-tools-sdmp install ok installed\n",
		},
		{name: "fatal query", rows: base, queryRC: 2, wantRC: 2},
		{
			name:    "purge failure",
			rows:    base,
			queryRC: 1,
			aptRC:   100,
			purge:   []string{"open-vm-tools"},
			wantRC:  100,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			for _, name := range []string{"dpkg-query", "apt-get"} {
				err := os.WriteFile(filepath.Join(dir, name), []byte(stub), 0o700)
				require.NoError(t, err)
			}

			sentinel := filepath.Join(dir, "sentinel")
			err := os.WriteFile(sentinel, nil, 0o600)
			require.NoError(t, err)

			scriptPath := filepath.Join(dir, "debian-purge-open-vm-tools.sh")
			err = os.WriteFile(scriptPath, script, 0o700)
			require.NoError(t, err)

			cmd := exec.Command("/bin/sh", "./"+filepath.Base(scriptPath))
			cmd.Dir = dir
			cmd.Env = []string{
				"PATH=.",
				"ROWS=" + tt.rows,
				"QUERY_RC=" + strconv.Itoa(tt.queryRC),
				"APT_RC=" + strconv.Itoa(tt.aptRC),
			}

			output, err := cmd.CombinedOutput()
			if err != nil {
				var exitErr *exec.ExitError

				require.ErrorAs(t, err, &exitErr)
			}

			require.Equal(t, tt.wantRC, cmd.ProcessState.ExitCode(), "%s", output)
			require.FileExists(t, sentinel)

			want := []string{
				"dpkg-query", "4", "-W", `-f=${Package} ${Status}\n`,
				"open-vm-tools", "open-vm-tools-desktop",
			}

			if len(tt.purge) > 0 {
				args := append([]string{"purge", "-y"}, tt.purge...)
				want = append(want, "apt-get", strconv.Itoa(len(args)))
				want = append(want, args...)
			}

			calls, err := os.ReadFile(filepath.Join(dir, "calls"))
			require.NoError(t, err)
			require.Equal(t, strings.Join(want, "\x00")+"\x00", string(calls))
		})
	}
}
