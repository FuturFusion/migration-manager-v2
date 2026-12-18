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

func TestSUSEPurgeOpenVMTools(t *testing.T) {
	const stub = `#!/bin/sh
set -eu
printf '%s\000' "$#" "$@" >> calls
[ "${LC_ALL-}" = C ] || exit 99

copy_rows() {
  while IFS= read -r row; do
    [ "$row" = "${1-}" ] || printf '%s\n' "$row"
  done
}

case "$# $*" in
  '6 --no-refresh --ignore-unknown remove -y open-vm-tools open-vm-tools-desktop')
    if [ "$FIRST_RC" -eq 0 ]; then
      printf '%s' "$FIRST_OUTPUT"
    else
      printf '%s' "$FIRST_OUTPUT" >&2
    fi
    exit "$FIRST_RC"
    ;;
  '3 --no-refresh search --installed-only')
    copy_rows < rows
    printf '%s' "$SEARCH_ERR" >&2
    if [ -f searched ]; then
      exit "$REFRESH_RC"
    fi
    : > searched
    exit "$SEARCH_RC"
    ;;
  '4 --no-refresh remove -y open-vm-tools-desktop') rc=$DESKTOP_RC ;;
  '4 --no-refresh remove -y open-vm-tools') rc=$BASE_RC ;;
  *) exit 99 ;;
esac

[ "$rc" -eq 0 ] || exit "$rc"
copy_rows "i | $4 | package" < rows > kept
copy_rows < kept > rows
`

	const (
		unknown = "zypper: Unknown option '--ignore-unknown'."
		base    = "i | open-vm-tools | package\n"
		desktop = "i | open-vm-tools-desktop | package\n"
	)

	script, err := embeddedScripts.ReadFile("scripts/suse-purge-open-vm-tools.sh")
	require.NoError(t, err)

	call := func(args ...string) string {
		return strconv.Itoa(len(args)) + "\x00" + strings.Join(args, "\x00") + "\x00"
	}

	purge := call("--no-refresh", "--ignore-unknown", "remove", "-y", "open-vm-tools", "open-vm-tools-desktop")
	search := call("--no-refresh", "search", "--installed-only")
	removeDesktop := call("--no-refresh", "remove", "-y", "open-vm-tools-desktop")
	removeBase := call("--no-refresh", "remove", "-y", "open-vm-tools")

	type result struct {
		rc     int
		output string
	}

	legacy := result{2, unknown}
	tests := []struct {
		name      string
		first     result
		rows      string
		searchRC  int
		refreshRC int
		searchErr string
		desktopRC int
		baseRC    int
		refreshed string
		wantCalls string
		wantRC    int
	}{
		{name: "success", first: result{0, "Removal 100% complete"}, wantCalls: purge},
		{name: "success with diagnostic", first: result{0, unknown}, wantCalls: purge},
		{name: "other option", first: result{2, "Unknown option '--other'"}, wantCalls: purge, wantRC: 2},
		{name: "locked", first: result{7, "System management is locked"}, wantCalls: purge, wantRC: 7},
		{
			name:      "locked, naming the option",
			first:     result{7, "System management is locked; command used --ignore-unknown"},
			wantCalls: purge,
			wantRC:    7,
		},
		{name: "silent failure", first: result{8, ""}, wantCalls: purge, wantRC: 8},
		{name: "remove 104", first: result{104, "No match"}, wantCalls: purge, wantRC: 104},
		{name: "remove 105", first: result{105, "Interrupted"}, wantCalls: purge, wantRC: 105},
		{name: "remove 107", first: result{107, "Skipped"}, wantCalls: purge, wantRC: 107},
		{name: "remove 137", first: result{137, ""}, wantCalls: purge, wantRC: 137},
		{name: "100 with diagnostic", first: result{100, unknown}, wantCalls: purge, wantRC: 100},
		{name: "104 with diagnostic", first: result{104, unknown}, wantCalls: purge, wantRC: 104},
		{name: "105 with diagnostic", first: result{105, unknown}, wantCalls: purge, wantRC: 105},
		{name: "107 with diagnostic", first: result{107, unknown}, wantCalls: purge, wantRC: 107},
		{name: "137 with diagnostic", first: result{137, unknown}, wantCalls: purge, wantRC: 137},
		{name: "99 with diagnostic", first: result{99, unknown}, wantCalls: purge + search},
		{
			name:      "1 with diagnostic",
			first:     result{1, unknown},
			rows:      base,
			wantCalls: purge + search + removeBase,
		},
		{name: "empty", first: legacy, wantCalls: purge + search},
		{name: "unrelated", first: legacy, rows: "i | bash | package\n", wantCalls: purge + search},
		{name: "empty 104", first: legacy, searchRC: 104, wantCalls: purge + search},
		{
			name:      "package name only on search stderr",
			first:     legacy,
			searchErr: "warning about open-vm-tools-desktop\n",
			wantCalls: purge + search,
		},
		{name: "base only", first: legacy, rows: base, wantCalls: purge + search + removeBase},
		{
			name:      "desktop only",
			first:     legacy,
			rows:      desktop,
			wantCalls: purge + search + removeDesktop + search,
		},
		{
			name:      "both",
			first:     legacy,
			rows:      base + desktop,
			refreshed: base,
			wantCalls: purge + search + removeDesktop + search + removeBase,
		},
		{name: "failed search", first: legacy, searchRC: 7, wantCalls: purge + search, wantRC: 7},
		{
			name:      "partial search",
			first:     legacy,
			rows:      base + desktop,
			searchRC:  8,
			wantCalls: purge + search,
			wantRC:    8,
		},
		{
			name:      "search 137",
			first:     legacy,
			rows:      base,
			searchRC:  137,
			wantCalls: purge + search,
			wantRC:    137,
		},
		{
			name:      "interrupted search",
			first:     legacy,
			rows:      base,
			searchRC:  105,
			wantCalls: purge + search,
			wantRC:    105,
		},
		{
			name:      "interrupted refresh",
			first:     legacy,
			rows:      base + desktop,
			refreshRC: 105,
			refreshed: base,
			wantCalls: purge + search + removeDesktop + search,
			wantRC:    105,
		},
		{
			name:      "failed refresh",
			first:     legacy,
			rows:      base + desktop,
			refreshRC: 7,
			refreshed: base,
			wantCalls: purge + search + removeDesktop + search,
			wantRC:    7,
		},
		{
			name:      "empty refresh 104",
			first:     legacy,
			rows:      desktop,
			refreshRC: 104,
			wantCalls: purge + search + removeDesktop + search,
		},
		{
			name:      "desktop removal failed",
			first:     legacy,
			rows:      base + desktop,
			desktopRC: 8,
			wantCalls: purge + search + removeDesktop,
			wantRC:    8,
		},
		{
			name:      "base removal failed",
			first:     legacy,
			rows:      base,
			baseRC:    7,
			wantCalls: purge + search + removeBase,
			wantRC:    7,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			err := os.WriteFile(filepath.Join(dir, "zypper"), []byte(stub), 0o700)
			require.NoError(t, err)

			err = os.WriteFile(filepath.Join(dir, "rows"), []byte(tt.rows), 0o600)
			require.NoError(t, err)

			cmd := exec.CommandContext(t.Context(), "/bin/sh", "-c", string(script))
			cmd.Dir = dir
			cmd.Env = []string{
				"PATH=.",
				"FIRST_RC=" + strconv.Itoa(tt.first.rc),
				"FIRST_OUTPUT=" + tt.first.output,
				"SEARCH_RC=" + strconv.Itoa(tt.searchRC),
				"REFRESH_RC=" + strconv.Itoa(tt.refreshRC),
				"SEARCH_ERR=" + tt.searchErr,
				"DESKTOP_RC=" + strconv.Itoa(tt.desktopRC),
				"BASE_RC=" + strconv.Itoa(tt.baseRC),
			}

			var stderr strings.Builder

			cmd.Stderr = &stderr
			stdout, err := cmd.Output()
			if err != nil {
				var exitErr *exec.ExitError

				require.ErrorAs(t, err, &exitErr)
			}

			require.Equal(t, tt.wantRC, cmd.ProcessState.ExitCode(), "%s", stderr.String())

			calls, err := os.ReadFile(filepath.Join(dir, "calls"))
			require.NoError(t, err)
			require.Equal(t, tt.wantCalls, string(calls))
			// The first output, then every listing that a search printed; an empty listing prints one newline.
			want := tt.first.output + "\n"
			for _, listing := range []string{tt.rows, tt.refreshed}[:strings.Count(tt.wantCalls, search)] {
				if listing == "" {
					listing = "\n"
				}

				want += listing
			}

			require.Equal(t, want, string(stdout))

			if tt.searchErr != "" {
				require.Contains(t, stderr.String(), tt.searchErr)
				require.NotContains(t, string(stdout), tt.searchErr)
			}
		})
	}
}
