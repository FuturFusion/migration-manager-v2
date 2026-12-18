package worker

import (
	"context"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// nicFixture returns the content of a registry export fixture.
func nicFixture(t *testing.T, name string) string {
	t.Helper()

	data, err := os.ReadFile(filepath.Join("testdata", "windows_nic", name))
	require.NoError(t, err)
	return string(data)
}

// hivexStub installs a hivexregedit stub that prints the given exports and records the exported keys. A missing
// export makes the stub fail like hivexregedit does for a missing key.
func hivexStub(t *testing.T, exports map[string]string) string {
	t.Helper()

	dir := t.TempDir()
	calls := filepath.Join(dir, "calls")
	var cases strings.Builder
	for _, name := range []string{"Select", "NetworkSetup2", "Class", "Network"} {
		content, ok := exports[name]
		if !ok {
			continue
		}

		file := filepath.Join(dir, name+".txt")
		require.NoError(t, os.WriteFile(file, []byte(content), 0o600))
		cases.WriteString("  *" + name + "*) cat '" + file + "' ;;\n")
	}

	stub := `#!/bin/sh
set -eu
[ "$#" = 7 ] && [ "$1" = --export ] && [ "$2" = --prefix ] && [ "$3" = 'HKLM\SYSTEM' ] || exit 60
[ "$4" = --max-depth ] && [ "$6" = "$NIC_ROOT/Windows/System32/config/SYSTEM" ] || exit 61
case "$7" in
  Select) depth=1 ;;
  *'\Class\'*) depth=2 ;;
  *) depth=3 ;;
esac
[ "$5" = "$depth" ] || exit 62
for file in migration_manager_nics migration_manager_old_guids migration-manager-virtio-assign-netcfg.ps1; do
  [ ! -e "$NIC_ROOT/$file" ] || exit 63
done
key=$7
printf '%s\n' "$key" >> "$NIC_CALLS"
case "$key" in
` + cases.String() +
		"  *) echo \"$key: path not found in this hive\" >&2; exit 255 ;;\nesac\n"
	require.NoError(t, os.WriteFile(filepath.Join(dir, "hivexregedit"), []byte(stub), 0o700))
	t.Setenv("NIC_CALLS", calls)
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	return calls
}

func readCalls(t *testing.T, calls string) []string {
	t.Helper()

	data, err := os.ReadFile(calls)
	if os.IsNotExist(err) {
		return nil
	}

	require.NoError(t, err)
	return strings.Fields(string(data))
}

func TestPrepareWindowsNICs(t *testing.T) {
	interfaces := nicFixture(t, "interfaces.txt")
	network := nicFixture(t, "network.txt")
	class := nicFixture(t, "class.txt")
	selectKey := nicFixture(t, "select.txt")

	// Both history entries carry the first MAC.
	ambiguous := strings.Replace(interfaces, `"PermanentAddress"=hex(3):10,66,6a,31,b1,59`, `"PermanentAddress"=hex(3):10,66,6a,fe,a1,2d`, 1)
	require.NotEqual(t, interfaces, ambiguous)
	// The second interface has no Connection key.
	oneConnection := strings.Replace(network, `{D8015ABE-DC91-4734-9EA2-C22469101E16}\Connection]`, `{D8015ABE-DC91-4734-9EA2-C22469101E16}\Other]`, 1)
	noConnection := strings.Replace(oneConnection, `{50BD7A5D-359D-4D0A-ABE7-73ACC7C3E71B}\Connection]`, `{50BD7A5D-359D-4D0A-ABE7-73ACC7C3E71B}\Other]`, 1)

	const (
		guid1 = "{50BD7A5D-359D-4D0A-ABE7-73ACC7C3E71B}"
		guid2 = "{D8015ABE-DC91-4734-9EA2-C22469101E16}"
		mac1  = "10-66-6A-FE-A1-2D"
		mac2  = "10-66-6A-31-B1-59"
		mac3  = "00-16-3E-00-00-01"
	)

	tests := []struct {
		name      string
		version   string
		macs      []string
		exports   map[string]string
		wantNICs  string
		wantGUIDs string
		wantCalls []string
		wantErr   string
	}{
		{
			name:      "Each MAC has one history entry",
			macs:      []string{"10:66:6a:fe:a1:2d", "10-66-6A-31-B1-59", "00:16:3e:00:00:01"},
			exports:   map[string]string{"Select": selectKey, "NetworkSetup2": interfaces},
			wantNICs:  mac1 + "\n" + mac2 + "\n" + mac3 + "\n",
			wantGUIDs: guid1 + " " + mac1 + "\n" + guid2 + " " + mac2 + "\n!ABSENT " + mac3 + "\n",
			wantCalls: []string{"Select", `ControlSet001\Control\NetworkSetup2\Interfaces`},
		},
		{
			name:      "Two usable history entries",
			macs:      []string{"10:66:6a:fe:a1:2d", "10:66:6a:31:b1:59"},
			exports:   map[string]string{"Select": selectKey, "NetworkSetup2": ambiguous, "Network": network, "Class": class},
			wantNICs:  mac1 + "\n" + mac2 + "\n",
			wantGUIDs: "!AMBIGUOUS " + mac1 + "\n!ABSENT " + mac2 + "\n",
			wantCalls: []string{"Select", `ControlSet001\Control\NetworkSetup2\Interfaces`, `ControlSet001\Control\Network\` + windowsNetClass, `ControlSet001\Control\Class\` + windowsNetClass},
		},
		{
			name:      "One usable history entry",
			macs:      []string{"10:66:6a:fe:a1:2d"},
			exports:   map[string]string{"Select": selectKey, "NetworkSetup2": ambiguous, "Network": oneConnection, "Class": strings.Replace(strings.ReplaceAll(class, "NetCfgInstanceId", "netcfginstanceid"), `\0001]`, `\1]`, 1)},
			wantNICs:  mac1 + "\n",
			wantGUIDs: guid1 + " " + mac1 + "\n",
			wantCalls: []string{"Select", `ControlSet001\Control\NetworkSetup2\Interfaces`, `ControlSet001\Control\Network\` + windowsNetClass, `ControlSet001\Control\Class\` + windowsNetClass},
		},
		{
			name:      "Disjoint Connection and Class evidence",
			macs:      []string{mac1},
			exports:   map[string]string{"Select": selectKey, "NetworkSetup2": ambiguous, "Network": oneConnection, "Class": strings.Replace(class, `\0001]`, `\Other]`, 1)},
			wantNICs:  mac1 + "\n",
			wantGUIDs: "!NO_PAIR " + mac1 + "\n",
			wantCalls: []string{"Select", `ControlSet001\Control\NetworkSetup2\Interfaces`, `ControlSet001\Control\Network\` + windowsNetClass, `ControlSet001\Control\Class\` + windowsNetClass},
		},
		{
			name:      "Invalid address type",
			macs:      []string{mac1},
			exports:   map[string]string{"Select": selectKey, "NetworkSetup2": strings.Replace(interfaces, `"PermanentAddress"=hex(3)`, `"PermanentAddress"=hex(7)`, 1)},
			wantCalls: []string{"Select", `ControlSet001\Control\NetworkSetup2\Interfaces`},
			wantErr:   "invalid PermanentAddress",
		},
		{
			name:    "Mixed MAC separators",
			macs:    []string{"10:66-6a:fe:a1:2d"},
			wantErr: "invalid MAC",
		},
		{
			name:      "No usable history entry",
			macs:      []string{"10:66:6a:fe:a1:2d"},
			exports:   map[string]string{"Select": selectKey, "NetworkSetup2": ambiguous, "Network": noConnection, "Class": class},
			wantNICs:  mac1 + "\n",
			wantGUIDs: "!NO_PAIR " + mac1 + "\n",
			wantCalls: []string{"Select", `ControlSet001\Control\NetworkSetup2\Interfaces`, `ControlSet001\Control\Network\` + windowsNetClass, `ControlSet001\Control\Class\` + windowsNetClass},
		},
		{
			name:      "Class export missing",
			macs:      []string{"10:66:6a:fe:a1:2d"},
			exports:   map[string]string{"Select": selectKey, "NetworkSetup2": ambiguous, "Network": network},
			wantCalls: []string{"Select", `ControlSet001\Control\NetworkSetup2\Interfaces`, `ControlSet001\Control\Network\` + windowsNetClass, `ControlSet001\Control\Class\` + windowsNetClass},
			wantErr:   `Registry export failed for ControlSet001\Control\Class\`,
		},
		{
			name:      "Interfaces export missing",
			macs:      []string{"10:66:6a:fe:a1:2d"},
			exports:   map[string]string{"Select": selectKey},
			wantCalls: []string{"Select", `ControlSet001\Control\NetworkSetup2\Interfaces`},
			wantErr:   `Registry export failed for ControlSet001\Control\NetworkSetup2\Interfaces`,
		},
		{
			name:      "Malformed interfaces export",
			macs:      []string{"10:66:6a:fe:a1:2d"},
			exports:   map[string]string{"Select": selectKey, "NetworkSetup2": interfaces + "garbage\n"},
			wantCalls: []string{"Select", `ControlSet001\Control\NetworkSetup2\Interfaces`},
			wantErr:   `Registry export invalid for ControlSet001\Control\NetworkSetup2\Interfaces`,
		},
		{
			name:      "No current control set",
			macs:      []string{"10:66:6a:fe:a1:2d"},
			exports:   map[string]string{"Select": strings.Replace(selectKey, `"Current"=dword:00000001`, `"Current"=dword:00000000`, 1)},
			wantCalls: []string{"Select"},
			wantErr:   "invalid Current",
		},
		{
			name:      "Control set 10",
			macs:      []string{"10:66:6a:fe:a1:2d"},
			exports:   map[string]string{"Select": strings.Replace(selectKey, `"Current"=dword:00000001`, `"Current"=dword:0000000a`, 1)},
			wantCalls: []string{"Select", `ControlSet010\Control\NetworkSetup2\Interfaces`},
			wantErr:   "Registry export failed",
		},
		{
			name:    "Malformed MAC",
			macs:    []string{"10:66:6a:fe:a1"},
			wantErr: `invalid MAC "10:66:6a:fe:a1"`,
		},
		{
			name:    "Duplicate MAC",
			macs:    []string{"10:66:6a:fe:a1:2d", "10-66-6A-FE-A1-2D"},
			wantErr: "duplicate MAC 10-66-6A-FE-A1-2D",
		},
		{
			name: "No MAC",
		},
		{
			name:    "Windows version without network assignment",
			version: "2k12",
			macs:    []string{"10:66:6a:fe:a1:2d"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			calls := hivexStub(t, tc.exports)
			root := t.TempDir()
			t.Setenv("NIC_ROOT", root)
			nics := filepath.Join(root, "migration_manager_nics")
			guids := filepath.Join(root, "migration_manager_old_guids")
			script := filepath.Join(root, "migration-manager-virtio-assign-netcfg.ps1")
			for _, path := range []string{nics, guids, script} {
				require.NoError(t, os.WriteFile(path, []byte("stale"), 0o600))
			}

			version := tc.version
			if version == "" {
				version = "2k22"
			}

			err := prepareWindowsNICs(context.Background(), root, version, tc.macs)
			require.Equal(t, tc.wantCalls, readCalls(t, calls))
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}

			if tc.wantNICs == "" {
				for _, path := range []string{nics, guids, script} {
					require.NoFileExists(t, path)
				}

				return
			}

			got, err := os.ReadFile(nics)
			require.NoError(t, err)
			require.Equal(t, tc.wantNICs, string(got))

			got, err = os.ReadFile(guids)
			require.NoError(t, err)
			require.Equal(t, tc.wantGUIDs, string(got))

			want, err := embeddedScripts.ReadFile("scripts/virtio-assign-netcfg.ps1")
			require.NoError(t, err)
			got, err = os.ReadFile(script)
			require.NoError(t, err)
			require.Equal(t, string(want), string(got))
		})
	}
}

func nicRecoveryError(script string) string {
	prefix, _, ok := strings.Cut(script, `write-output "Starting network re-assignment"`)
	if !ok || !strings.HasSuffix(prefix, "  if ($failed) { exit 2 }\n  exit 0\n}\n\n") || strings.Count(prefix, "exit 0") != 1 {
		return "verification must exit before preflight"
	}

	// Include all shared functions. The C# writer is declared here, but only called after publication.
	writes := regexp.MustCompile(`(?i)\b(set|new|remove|clear|copy|move|rename)-item(property)?\b|\breg(\.exe)?\b|::WriteOwner|write-exclusive`)
	if writes.MatchString(prefix) || strings.Count(prefix, "WriteOwner(") != 1 || strings.Count(prefix, "RegSetValueEx(") != 2 {
		return "registry or state write reachable before transfer"
	}

	if strings.Count(script, "$batch +=") != 1 || strings.Count(script, "write-exclusive ") != 2 {
		return "unexpected batch insertion or publication"
	}

	return scriptOrderError(script,
		"param([switch]$Verify)", "trap {\n  if ($Verify) {", "$observed.snapshot = $snapshot",
		"$env:TEMP = $state", "$env:TMP = $state", "add-type -typedefinition",
		"Convert.ToBase64String(bytes) != field", "WithKey(path, KEY_READ", "RegEnumValue(key, i, name",
		"Check(RegQueryValueEx(key, name.ToString()", "type != actual || size != data.Length",
		`values.Add(Encode(name.ToString()) + ":" + type.ToString("x8") + ":" + Convert.ToBase64String(data));`,
		"values.Sort(StringComparer.Ordinal)", `String.Join(",", values.ToArray())`, "names.Add(name, true)", "Decode(parts[2])",
		"if (type != OwnerType)", "} finally {\n    $env:TEMP = $temp\n    $env:TMP = $tmp", "[NicNetSetup]::EnablePrivileges((-not $Verify))",
		"$owner = [NicNetSetup]::ReadOwner($step.old_guid)\n  if", "Equals($owner, $step.new_pnp, [StringComparison]::OrdinalIgnoreCase)) { return 'already new' }",

		// Both callers must bind the same ordered records to the manifests and marker.
		"function read-nicplan(", "[io.file]::ReadAllBytes($plan_path)", "(get-digest $bytes) -cne $expected",
		"$lines[-3] -cne $inputs", "$lines[-2] -cne ('END ' + (get-digest ($ascii.GetBytes($body))))",
		"for ($i = 1; $i -lt $lines.Length - 3; $i++)", "$macs += \"$mac`n\"", "$records += \"$($f[2]) $mac`n\"",
		"if ($f[0] -ceq 'EXCLUDED')", "$exclusions.Keys -cnotcontains $f[2]", "throw 'invalid exclusion' }\n      continue",
		"if ($f[0] -ceq 'NONVIRTIO')", "[NicNetSetup]::Text($f[3]) -cmatch $virtio", "elseif ($f[0] -ceq 'TRANSFER' -and $f.Length -eq 10)",
		"[NicNetSetup]::CheckLinkage($f[9])", "$batch += [pscustomobject]", "linkage = $f[9]",
		"$batch.Count -eq 0 -or (manifest-digests ($ascii.GetBytes($macs)) ($ascii.GetBytes($records))) -cne $inputs",

		// Any shared live identity must match all three, then prove each registry value.
		"function assert-nictransfer(", "$step.mac.Equals($adapter.macaddress, $ignore)", "$live -eq [guid]$step.old_guid",
		"$step.new_pnp.Equals($adapter.pnpdeviceid, $ignore)", "if ($mac -or $guid -or $pnp)",
		"if (-not ($mac -and $guid -and $pnp) -or $adapter.interfacedescription -cnotmatch $virtio)", "if ($found -ne 1)",
		`$path = "system\currentcontrolset\control\class\$net_class_guid\$($step.new_index)"`,
		`if (-not $step.linkage.Equals([NicNetSetup]::Linkage("$path\linkage"), [StringComparison]::Ordinal))`,
		`(get-itemproperty -literalpath "hklm:\$path").netcfginstanceid`, "-not $step.old_guid.Equals($cfg, $ignore)",
		`$connection = get-itemproperty -literalpath "$network_root\$($step.old_guid)\connection"`,
		"-not $step.old_name.Equals($connection.name, [StringComparison]::Ordinal)", "-not $step.new_pnp.Equals($connection.pnpinstanceid, $ignore)",
		"if ([NicNetSetup]::Probe() -ne $netsetup)", "if ($netsetup -and (get-netsetupaction $step) -ne 'already new')",

		// Verify all transfers, including those after the first failure.
		"$inputs = manifest-digests $mac_bytes $guid_bytes", "\nif ($Verify) {\n  initialize-nichelper",
		"$plan = read-nicplan ($ascii.GetString([io.file]::ReadAllBytes($marker_path)))", "wait-nicadapters $plan.transfer @{} $observed",
		"foreach ($step in $plan.transfer)", "assert-nictransfer $step $plan.netsetup $observed.snapshot", "NIC $($step.mac) PASS", "NIC $($step.mac) FAIL",
		"$failed = $true\n    }\n  }\n  if ($failed) { exit 2 }", "$manifest = read-nicmanifest", "$transfer = @(get-nictransferplan $transfer)",

		// No transfer before the validated plan and marker are durable.
		"during NetSetup2 owner preflight", "[io.filemode]::CreateNew", "[io.fileshare]::None", "[io.fileoptions]::WriteThrough",
		"$stream.Write($bytes, 0, $bytes.Length)", "$stream.Flush($true)", "$stream.Dispose()",
		"$rows = foreach ($entry in $manifest)", "'EXCLUDED {0} {1}' -f $entry.mac, $entry.exclusion", "'NONVIRTIO {0} {1} {2}'",
		`\$($entry.old_index)\linkage"`, "'TRANSFER {0}", "[NicNetSetup]::Linkage($source)", "$digest = get-digest $bytes",
		"if (test-path -literalpath $marker_path) { throw 'NIC transfer already started' }\n[io.file]::Delete($plan_path)",
		"write-exclusive $plan_path $bytes", "$checked = read-nicplan $digest", "$checked.transfer.Count -ne $transfer.Count",
		"write-exclusive $marker_path ($ascii.GetBytes($digest))", "$started = $true", `reg.exe" copy "hklm\$old_net_path\linkage"`)
}

func TestNICVerification(t *testing.T) {
	data, err := embeddedScripts.ReadFile("scripts/virtio-assign-netcfg.ps1")
	require.NoError(t, err)
	script := strings.ReplaceAll(string(data), "\r\n", "\n")
	require.Empty(t, nicRecoveryError(script))

	const check = "$checked = read-nicplan $digest\nif ($checked.transfer.Count -ne $transfer.Count) { throw 'transfer count mismatch' }"
	const marker = "write-exclusive $marker_path ($ascii.GetBytes($digest))"
	for _, tc := range []struct{ name, from, to string }{
		{"omitted record", "$rows = foreach ($entry in $manifest)", "$rows = foreach ($entry in $transfer)"},
		{"wrong bytes", "Convert.ToBase64String(data)", "Convert.ToBase64String(new byte[0])"},
		{"extra value", "String.Join(\",\", values.ToArray())", "values[0]"},
		{"marker first", check + "\n" + marker, marker + "\n" + check},
		{"unflushed", "$stream.Flush($true)", ""},
		{"missing proof", "if ([NicNetSetup]::Probe() -ne $netsetup)", "if ($false)"},
		{"promoted exclusion", "throw 'invalid exclusion' }\n      continue", "throw 'invalid exclusion' }\n      $batch += $f"},
		{"fall through", "if ($failed) { exit 2 }\n  exit 0", "if ($failed) { exit 2 }"},
		{"reachable write", "$found = 0", "$found = 0\n  [NicNetSetup]::WriteOwner($step.old_guid, $step.new_pnp)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mutant := strings.Replace(script, tc.from, tc.to, 1)
			require.NotEqual(t, script, mutant)
			require.NotEmpty(t, nicRecoveryError(mutant))
		})
	}
}

func TestNICScriptLast(t *testing.T) {
	root := t.TempDir()
	list := filepath.Join(root, "nics")
	guids := filepath.Join(root, "guids")
	script := filepath.Join(root, "script")
	install := func(_ context.Context, name string, path string, run bool, args ...string) error {
		require.FileExists(t, list)
		require.FileExists(t, guids)
		require.Equal(t, "virtio-assign-netcfg.ps1", name)
		require.Equal(t, script, path)
		require.False(t, run)
		require.Empty(t, args)
		return os.ErrPermission
	}

	err := writeNICFiles(context.Background(), list, guids, script, []nicMapping{{mac: "00-16-3E-00-00-01", exclusion: nicAbsent}}, install)
	require.ErrorIs(t, err, os.ErrPermission)
}

func TestNICHistorySkipsOtherAddressLengths(t *testing.T) {
	text := "Windows Registry Editor Version 5.00\n\n[R]\n\n[R\\{50BD7A5D-359D-4D0A-ABE7-73ACC7C3E71B}]\n\n" +
		"[R\\{50BD7A5D-359D-4D0A-ABE7-73ACC7C3E71B}\\Kernel]\n\"PermanentAddress\"=hex(3):10,66,6a,fe,a1,2d,00,00\n\n" +
		"[R\\{D8015ABE-DC91-4734-9EA2-C22469101E16}]\n\n" +
		"[R\\{D8015ABE-DC91-4734-9EA2-C22469101E16}\\Kernel]\n\"PermanentAddress\"=hex(3):10,66,6a,31,b1,59\n"
	keys, err := parseHiveExport(text, "R")
	require.NoError(t, err)

	history, err := nicHistory(keys)
	require.NoError(t, err)
	require.Equal(t, map[string][]string{"10-66-6A-31-B1-59": {"{D8015ABE-DC91-4734-9EA2-C22469101E16}"}}, history)
}

func TestNICHistoryReadsOnlyKernel(t *testing.T) {
	text := "Windows Registry Editor Version 5.00\n\n[R]\n\n[R\\{50BD7A5D-359D-4D0A-ABE7-73ACC7C3E71B}]\n\n" +
		"[R\\{50BD7A5D-359D-4D0A-ABE7-73ACC7C3E71B}\\Other]\n\"PermanentAddress\"=hex(3):10,66,6a,fe,a1,2d\n\n" +
		"[R\\{D8015ABE-DC91-4734-9EA2-C22469101E16}]\n\n" +
		"[R\\{D8015ABE-DC91-4734-9EA2-C22469101E16}\\kernel]\n\"PermanentAddress\"=hex(3):10,66,6a,31,b1,59\n"
	keys, err := parseHiveExport(text, "R")
	require.NoError(t, err)

	history, err := nicHistory(keys)
	require.NoError(t, err)
	require.Equal(t, map[string][]string{"10-66-6A-31-B1-59": {"{D8015ABE-DC91-4734-9EA2-C22469101E16}"}}, history)
}

func TestCurrentControlSetType(t *testing.T) {
	keys, err := parseHiveExport("Windows Registry Editor Version 5.00\n\n[R]\n\"Current\"=hex(3):01,00,00,00\n", "R")
	require.NoError(t, err)

	_, err = currentControlSet(keys)
	require.ErrorContains(t, err, "invalid Current")

	keys, err = parseHiveExport("Windows Registry Editor Version 5.00\n\n[R]\n\"Current\"=dword:00000002\n", "R")
	require.NoError(t, err)

	name, err := currentControlSet(keys)
	require.NoError(t, err)
	require.Equal(t, "ControlSet002", name)
}

func TestResolveWindowsNICsSharedGUID(t *testing.T) {
	history := map[string][]string{"AA-AA-AA-AA-AA-AA": {"{G}"}, "BB-BB-BB-BB-BB-BB": {"{G}"}}
	_, err := resolveWindowsNICs([]string{"AA-AA-AA-AA-AA-AA", "BB-BB-BB-BB-BB-BB"}, history, nil, nil)
	require.ErrorContains(t, err, "old GUID {G} assigned to AA-AA-AA-AA-AA-AA and BB-BB-BB-BB-BB-BB")
}

func TestClassGUIDsInvalidValue(t *testing.T) {
	keys, err := parseHiveExport("Windows Registry Editor Version 5.00\n\n[R]\n\n[R\\0001]\n\"NetCfgInstanceId\"=dword:00000001\n", "R")
	require.NoError(t, err)
	_, err = classGUIDs(keys)
	require.ErrorContains(t, err, "invalid NetCfgInstanceId")
}

func TestParseHiveExport(t *testing.T) {
	const header = "Windows Registry Editor Version 5.00\n\n"
	tests := []struct {
		name    string
		text    string
		want    []hiveKey
		wantErr string
	}{
		{
			name: "Values of each kind",
			text: header + "[hklm\\Root]\n@=dword:0000000a\n\n[HKLM\\root\\Sub\\Key]\n\"a\\\"b\\\\c\"=hex(1):41,00,00,00\n\"Bin\"=hex(3):10,66\n\"Empty\"=hex(3):\n\"Plain\"=hex:01\n",
			want: []hiveKey{
				{path: "", values: map[string]hiveValue{"": {typ: regDWORD, data: []byte{10, 0, 0, 0}}}},
				{path: `Sub\Key`, values: map[string]hiveValue{
					`a"b\c`: {typ: regSZ, data: []byte{0x41, 0, 0, 0}},
					"Bin":   {typ: regBinary, data: []byte{0x10, 0x66}},
					"Empty": {typ: regBinary, data: []byte{}},
					"Plain": {typ: regBinary, data: []byte{1}},
				}},
			},
		},
		{
			name: "Continuation line",
			text: header + "[HKLM\\Root]\n\"Long\"=hex(3):01,02,\\\n  03\n",
			want: []hiveKey{{path: "", values: map[string]hiveValue{"Long": {typ: regBinary, data: []byte{1, 2, 3}}}}},
		},
		{name: "Missing header", text: "[HKLM\\Root]\n", wantErr: "missing export header"},
		{name: "Empty export", text: "", wantErr: "Missing export header"},
		{name: "Missing exported key", text: header, wantErr: "Missing the exported key"},
		{name: "Exported key not first", text: header + "[HKLM\\Root\\Sub]\n", wantErr: "Missing the exported key"},
		{name: "Key outside the export", text: header + "[HKLM\\Root]\n[HKLM\\Rootless]\n", wantErr: "is outside"},
		{name: "Key twice", text: header + "[HKLM\\Root]\n[HKLM\\Root\\A]\n[HKLM\\ROOT\\a]\n", wantErr: "appears twice"},
		{name: "Value twice", text: header + "[HKLM\\Root]\n\"A\"=hex(3):01\n\"a\"=hex(3):02\n", wantErr: "appears twice"},
		{name: "Fold-equivalent values", text: header + "[HKLM\\Root]\n\"s\"=hex(3):01\n\"\u017f\"=hex(3):02\n", wantErr: "appears twice"},
		{name: "Fold-equivalent keys", text: header + "[HKLM\\Root]\n[HKLM\\Root\\s]\n[HKLM\\Root\\\u017f]\n", wantErr: "appears twice"},
		{
			name: "Same value name in two keys",
			text: header + "[HKLM\\Root]\n\"A\"=hex(3):01\n[HKLM\\Root\\B]\n\"a\"=hex(3):02\n",
			want: []hiveKey{
				{path: "", values: map[string]hiveValue{"A": {typ: regBinary, data: []byte{1}}}},
				{path: "B", values: map[string]hiveValue{"a": {typ: regBinary, data: []byte{2}}}},
			},
		},
		{
			name: "Two continuation lines",
			text: header + "[HKLM\\Root]\n\"Long\"=hex(3):01,\\\n  02,\\\n\t03\n",
			want: []hiveKey{{path: "", values: map[string]hiveValue{"Long": {typ: regBinary, data: []byte{1, 2, 3}}}}},
		},
		{name: "Empty path component", text: header + "[HKLM\\Root]\n[HKLM\\Root\\\\A]\n", wantErr: "malformed key"},
		{name: "Dangling continuation", text: header + "[HKLM\\Root]\n\"A\"=hex(3):01,\\\n", wantErr: "Malformed hexadecimal byte"},
		{name: "Value before a key", text: header + "\"A\"=hex(3):01\n", wantErr: "value outside a key"},
		{name: "Malformed dword", text: header + "[HKLM\\Root]\n\"A\"=dword:1\n", wantErr: "Malformed dword"},
		{name: "Malformed byte", text: header + "[HKLM\\Root]\n\"A\"=hex(3):1g\n", wantErr: "Malformed hexadecimal byte"},
		{name: "Printable string", text: header + "[HKLM\\Root]\n\"A\"=str(1):\"x\"\n", wantErr: "Unsupported value data"},
		{name: "Malformed name", text: header + "[HKLM\\Root]\n\"A=hex(3):01\n", wantErr: "Malformed value name"},
		{name: "Malformed line", text: header + "[HKLM\\Root]\nA=hex(3):01\n", wantErr: "Malformed value line"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			keys, err := parseHiveExport(tc.text, `HKLM\Root`)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}

			require.NoError(t, err)
			require.Equal(t, tc.want, keys)
		})
	}
}

func TestHiveValueStr(t *testing.T) {
	got, err := hiveValue{typ: regSZ, data: []byte{0x7b, 0, 0x41, 0, 0x7d, 0, 0, 0}}.str()
	require.NoError(t, err)
	require.Equal(t, "{A}", got)

	_, err = hiveValue{typ: regBinary, data: []byte{0x41, 0}}.str()
	require.Error(t, err)

	_, err = hiveValue{typ: regSZ, data: []byte{0x41}}.str()
	require.Error(t, err)

	// An unpaired surrogate and an embedded NUL character are refused where the value is used.
	_, err = hiveValue{typ: regSZ, data: []byte{0x00, 0xd8, 0, 0}}.str()
	require.ErrorContains(t, err, "Invalid UTF-16LE")

	_, err = hiveValue{typ: regSZ, data: []byte{0x41, 0, 0, 0, 0x42, 0, 0, 0}}.str()
	require.ErrorContains(t, err, "Invalid UTF-16LE")

	// A malformed string in an unrelated value does not fail the export.
	keys, err := parseHiveExport("Windows Registry Editor Version 5.00\n\n[R]\n\"A\"=hex(1):00,d8,00,00\n", "R")
	require.NoError(t, err)
	require.Len(t, keys, 1)
}

func TestReadWindowsHWAddrs(t *testing.T) {
	tests := []struct {
		name    string
		status  int
		body    string
		want    []string
		wantErr string
	}{
		{name: "Two MACs", status: http.StatusOK, body: "10:66:6a:fe:a1:2d 10:66:6a:fe:a1:2e\n", want: []string{"10:66:6a:fe:a1:2d", "10:66:6a:fe:a1:2e"}},
		{name: "Empty value", status: http.StatusOK, body: "", want: []string{}},
		// The agent answers a missing key through http.Error: 404 with "not found" and a newline.
		{name: "Missing key", status: http.StatusNotFound, body: "not found\n", want: []string{}},
		{name: "Agent failure", status: http.StatusInternalServerError, body: "10:66:6a:fe:a1:2d\n", wantErr: "(HTTP status 500)"},
		{name: "Refused key", status: http.StatusForbidden, body: "not authorized\n", wantErr: "(HTTP status 403)"},
		{name: "Other success status", status: http.StatusCreated, body: "10:66:6a:fe:a1:2d\n", wantErr: "(HTTP status 201)"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			socket := filepath.Join(t.TempDir(), "sock")
			listener, err := net.Listen("unix", socket)
			require.NoError(t, err)

			paths := make(chan string, 1)
			server := &http.Server{ReadHeaderTimeout: time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				paths <- r.Method + " " + r.URL.Path
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			})}

			go func() { _ = server.Serve(listener) }()
			t.Cleanup(func() { _ = server.Close() })

			got, err := readWindowsHWAddrs(context.Background(), socket)
			require.Equal(t, "GET /1.0/config/user.migration.hwaddrs", <-paths)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, "Failed to read the NIC MAC addresses "+tc.wantErr)
				require.Nil(t, got)
				return
			}

			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}

	_, err := readWindowsHWAddrs(context.Background(), filepath.Join(t.TempDir(), "missing"))
	require.Error(t, err)
}

func TestExportHiveLimit(t *testing.T) {
	dir := t.TempDir()
	stub := "#!/bin/sh\nprintf 'Windows Registry Editor Version 5.00\\n\\n[HKLM\\\\SYSTEM\\\\Select]\\n\"Current\"=dword:00000001\\n'\n"
	require.NoError(t, os.WriteFile(filepath.Join(dir, "hivexregedit"), []byte(stub), 0o700))
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))

	keys, err := exportHive(context.Background(), "/x/SYSTEM", "Select", 1)
	require.NoError(t, err)
	require.Len(t, keys, 1)

	limit := hiveExportLimit
	t.Cleanup(func() { hiveExportLimit = limit })
	hiveExportLimit = 40
	_, err = exportHive(context.Background(), "/x/SYSTEM", "Select", 1)
	require.ErrorContains(t, err, "Registry export failed for Select: more than 40 bytes")
}

func TestLimitedBuffer(t *testing.T) {
	b := &limitedBuffer{limit: 4}
	n, err := b.Write([]byte("abc"))
	require.NoError(t, err)
	require.Equal(t, 3, n)
	n, err = b.Write([]byte("def"))
	require.NoError(t, err)
	require.Equal(t, 3, n)
	require.Equal(t, "abcd", b.buf.String())
	require.True(t, b.over)

	strict := &limitedBuffer{limit: 4, strict: true}
	_, err = strict.Write([]byte("abcd"))
	require.NoError(t, err)
	require.False(t, strict.over)
	_, err = strict.Write([]byte("e"))
	require.Error(t, err)
	require.True(t, strict.over)
	require.Equal(t, "abcd", strict.buf.String())
}
