package worker

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

const (
	cpuBanner    = "Running Windows CPU-hotplug compatibility patches\n"
	cpuAbsent    = `Requested registry key DriverDatabase\DriverPackages is absent`
	cpuPatched   = "Invalid ACPI hidinterrupt.inf entry not found, assuming Windows is patched"
	cpuRemove    = "Removing invalid ACPI hidinterrupt.inf entry"
	cpuPackages  = `DriverDatabase\DriverPackages`
	cpuDeviceIDs = `DriverDatabase\DeviceIds\ACPI`
	cpuFirst     = cpuPackages + `\hidinterrupt.inf_amd64_1111111111111111\Descriptors\ACPI`
	cpuSecond    = cpuPackages + `\hidinterrupt.inf_amd64_2222222222222222\Descriptors\ACPI`
	cpuOther     = cpuPackages + `\other.inf_amd64_3333333333333333\Descriptors\ACPI`
)

func cpuHotplugScript(t *testing.T) string {
	t.Helper()
	data, err := embeddedScripts.ReadFile("scripts/hivex-cpu-hotplug-compat.sh")
	require.NoError(t, err)
	const mount = `mount_dir="/run/mount/win_main"`
	require.Equal(t, 1, strings.Count(string(data), mount))

	return strings.Replace(string(data), mount, `mount_dir="$VM_ROOT"`, 1)
}

func runCPUHotplug(t *testing.T, root, script string) (string, string, int) {
	t.Helper()
	tmp := t.TempDir()
	cmd := exec.CommandContext(t.Context(), "/bin/sh", "-c", script)
	cmd.Env = append(os.Environ(), "VM_ROOT="+root, "TMPDIR="+tmp)
	var stdout, stderr strings.Builder
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	if err != nil {
		var exit *exec.ExitError
		require.ErrorAs(t, err, &exit)
	}

	entries, err := os.ReadDir(tmp)
	require.NoError(t, err)
	require.Empty(t, entries, stderr.String())

	return stdout.String(), stderr.String(), cmd.ProcessState.ExitCode()
}

func seedCPUHotplug(t *testing.T, hive string, keys ...string) {
	t.Helper()
	var reg strings.Builder
	seen := map[string]bool{}
	for _, key := range keys {
		parts := strings.Split(key, `\`)
		for i := range parts {
			path := strings.Join(parts[:i+1], `\`)
			if !seen[path] {
				seen[path] = true
				reg.WriteString("[" + path + "]\n\"Fixture\"=dword:00000001\n\n")
			}
		}
	}

	cmd := exec.CommandContext(t.Context(), "hivexregedit", "--merge", "--prefix", `HKLM\SYSTEM`, hive)
	cmd.Stdin = strings.NewReader(reg.String())
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", out)
}

func TestCPUHotplugExport(t *testing.T) {
	script := cpuHotplugScript(t)
	for _, tc := range []struct{ name, want string }{
		{"original", cpuAbsent},
		{"parent only", cpuAbsent},
		{"DRIVERS", cpuPatched},
		{"unrelated package", cpuPatched},
		{"missing", ""},
		{"damaged", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root, config := vmHiveGuest(t)
			hive := filepath.Join(config, "SYSTEM")
			switch tc.name {
			case "parent only":
				seedCPUHotplug(t, hive, "DriverDatabase")
			case "DRIVERS":
				data, err := os.ReadFile(filepath.Join(config, "DRIVERS"))
				require.NoError(t, err)
				require.NoError(t, os.WriteFile(hive, data, 0o600))
			case "unrelated package":
				seedCPUHotplug(t, hive, cpuOther+`\ACPI0010`)
			case "missing":
				require.NoError(t, os.Remove(hive))
			case "damaged":
				data, err := os.ReadFile(hive)
				require.NoError(t, err)
				require.GreaterOrEqual(t, len(data), 512)
				clear(data[:512])
				require.NoError(t, os.WriteFile(hive, data, 0o600))
			}

			if tc.want == "" {
				out, stderr, rc := runCPUHotplug(t, root, script)
				require.NotZero(t, rc, stderr)
				require.Equal(t, cpuBanner, out)
				return
			}

			before, err := os.ReadFile(hive)
			require.NoError(t, err)
			out, stderr, rc := runCPUHotplug(t, root, script)
			require.Zero(t, rc, stderr)
			require.Equal(t, cpuBanner+tc.want+"\n", out)
			after, err := os.ReadFile(hive)
			require.NoError(t, err)
			require.Equal(t, before, after)
		})
	}
}

func TestCPUHotplugRemoval(t *testing.T) {
	script := cpuHotplugScript(t)
	for _, match := range []bool{true, false} {
		t.Run(fmt.Sprintf("matching=%t", match), func(t *testing.T) {
			root, config := vmHiveGuest(t)
			hive := filepath.Join(config, "SYSTEM")
			keep := []string{cpuOther + `\ACPI0010`, cpuDeviceIDs + `\ACPI0007`}
			remove := []string{cpuDeviceIDs + `\ACPI0010`}
			if match {
				keep = append(keep, cpuFirst, cpuSecond, cpuFirst+`\ACPI0007`)
				remove = append(remove, cpuFirst+`\ACPI0010`, cpuSecond+`\ACPI0010`)
			}

			seedCPUHotplug(t, hive, append(keep, remove...)...)
			check := func(removed bool) {
				t.Helper()
				cmd := exec.CommandContext(t.Context(), "hivexregedit", "--export", "--prefix", `hklm\system`, "--max-depth", "6", hive, "DriverDatabase")
				data, err := cmd.CombinedOutput()
				require.NoError(t, err, "%s", data)
				for _, key := range keep {
					require.Contains(t, string(data), `[hklm\system\`+key+`]`)
				}

				for _, key := range remove {
					present := strings.Contains(string(data), `[hklm\system\`+key+`]`)
					require.Equal(t, !removed, present, key)
				}
			}

			check(false)
			out, stderr, rc := runCPUHotplug(t, root, script)
			require.Zero(t, rc, stderr)
			if match {
				require.Contains(t, out, cpuRemove)
			} else {
				require.Equal(t, cpuBanner+cpuPatched+"\n", out)
			}

			check(match)
			out, stderr, rc = runCPUHotplug(t, root, script)
			require.Zero(t, rc, stderr)
			require.Equal(t, cpuBanner+cpuPatched+"\n", out)
			check(match)
		})
	}
}

func TestCPUHotplugMissingPath(t *testing.T) {
	script := cpuHotplugScript(t)
	bin := t.TempDir()
	const stub = `#!/bin/sh
if [ "$1" != --export ]; then
  echo "unexpected $1" > "$TMPDIR/unexpected"
  exit 98
fi
printf '%s' "$TEST_OUT"
printf '%s' "$TEST_ERR" >&2
exit "$TEST_RC"
`
	require.NoError(t, os.WriteFile(filepath.Join(bin, "hivexregedit"), []byte(stub), 0o755))
	t.Setenv("PATH", bin+":"+os.Getenv("PATH"))
	const header = "Windows Registry Editor Version 5.00\n"
	const prefix = cpuPackages + ": path not found in this hive at /usr/bin/hivexregedit line "
	const missing = prefix + "123.\n"
	limit := strings.Repeat(" ", 4096-len(missing)) + missing
	for _, tc := range []struct {
		name      string
		status    int
		out, diag string
		accept    bool
	}{
		{"exact", 255, header, missing, true},
		{"leading slash", 255, header, `\` + missing, true},
		{"whitespace", 255, "\n\t " + strings.TrimSpace(header) + " \t", " \n\t" + prefix + "9. \t", true},
		{"limit", 255, header, limit, true},
		{"other status", 1, header, missing, false},
		{"other key", 255, header, strings.Replace(missing, cpuPackages, "DriverDatabase", 1), false},
		{"double slash", 255, header, `\\` + missing, false},
		{"other error", 255, header, strings.Replace(missing, "path not found", "missing", 1), false},
		{"prefix", 255, header, "warning: " + missing, false},
		{"suffix", 255, header, prefix + "123. warning\n", false},
		{"previous line", 255, header, "warning\n" + missing, false},
		{"next line", 255, header, missing + "warning\n", false},
		{"over limit", 255, header, " " + limit, false},
		{"empty", 255, "", missing, false},
		{"wrong header", 255, "REGEDIT4\n", missing, false},
		{"partial export", 255, header + `[hklm\system\DriverDatabase]`, missing, false},
		{"before header", 255, "extra\n" + header, missing, false},
		{"no number", 255, header, prefix + ".", false},
		{"malformed", 255, header, prefix + "1x3.", false},
		{"nonnumeric", 255, header, prefix + "xyz.", false},
		{"no period", 255, header, prefix + "123", false},
		{"wrong period", 255, header, prefix + "123!", false},
		{"warning", 0, header, "export warning\n", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("TEST_OUT", tc.out)
			t.Setenv("TEST_ERR", tc.diag)
			t.Setenv("TEST_RC", strconv.Itoa(tc.status))
			out, stderr, rc := runCPUHotplug(t, t.TempDir(), script)
			switch {
			case tc.accept:
				require.Zero(t, rc, stderr)
				require.Equal(t, cpuBanner+cpuAbsent+"\n", out)
			case tc.status == 0:
				require.Zero(t, rc, stderr)
				require.Equal(t, cpuBanner+cpuPatched+"\n", out)
				require.Contains(t, stderr, tc.diag)
			default:
				require.Equal(t, tc.status, rc, stderr)
				require.Equal(t, cpuBanner, out)
				require.Contains(t, stderr, tc.diag)
			}
		})
	}
}

func TestCPUHotplugMergeFailure(t *testing.T) {
	root, config := vmHiveGuest(t)
	seedCPUHotplug(t, filepath.Join(config, "SYSTEM"), cpuFirst+`\ACPI0010`, cpuDeviceIDs+`\ACPI0010`)
	script := cpuHotplugScript(t)
	const merge = `--merge --prefix 'HKLM\SYSTEM' "${hive_dir}/SYSTEM"`
	require.Equal(t, 1, strings.Count(script, merge))
	broken := strings.Replace(script, merge, `--merge --prefix 'HKLM\SYSTEM' "${hive_dir}/INVALID"`, 1)
	require.NotEqual(t, script, broken)
	out, stderr, rc := runCPUHotplug(t, root, broken)
	require.Contains(t, out, cpuRemove)
	require.NotZero(t, rc, stderr)
}
