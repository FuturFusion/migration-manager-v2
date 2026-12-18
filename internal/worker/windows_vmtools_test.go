package worker

import (
	"context"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"unicode/utf16"

	"github.com/stretchr/testify/require"
)

const (
	vmTestID     = "{55F0F698-8B00-40BF-8583-A16452EC3FF9}"
	vmTestCode   = "896F0F5500B8FB0458381A4625CEF39F"
	vmTestOther  = "{0025DD72-A959-45B5-A0A3-7EFEB15A8050}"
	vmOtherCode  = "27DD5200959A5B540A3AE7EF1BA50805"
	vmTestShared = "90D583470D37B93418CA0E43463B0095"
	vmTestOwned  = "03302E1AF772D954CAFA5152A900CC5D"
	vmTestParent = "0005CC5F3F3CC574F9E7E78E9EA008FA"
	vmTestFolder = `"C:\\WINDOWS\\Installer\\{55F0F698-8B00-40BF-8583-A16452EC3FF9}\\"`
	vmTestHeader = "Windows Registry Editor Version 5.00\n\n"
)

func vmTestString(name string, typ int, text string) string {
	var b strings.Builder
	_, _ = fmt.Fprintf(&b, "%q=hex(%x):", name, typ)
	for _, unit := range utf16.Encode([]rune(text)) {
		_, _ = fmt.Fprintf(&b, "%02x,%02x,", byte(unit), byte(unit>>8))
	}

	return b.String() + "00,00\n"
}

func vmTestKey(root string, child string) string {
	if child != "" {
		root += `\` + child
	}

	return `[HKLM\SOFTWARE\` + root + "]\n"
}

func vmTestRecord(id string) string {
	return vmTestString("DisplayName", 1, "VMware Tools") + vmTestString("Publisher", 1, "VMware, Inc.") +
		vmTestString("ModifyPath", 2, "MsiExec.exe /I"+id) + vmTestString("UninstallString", 2, "MsiExec.exe /I"+id)
}

func vmTestSection(t *testing.T, root string, body string) map[string]hiveKey {
	t.Helper()

	keys, err := parseHiveExport(vmTestHeader+vmTestKey(root, "")+body, `HKLM\SOFTWARE\`+root)
	require.NoError(t, err)
	result := map[string]hiveKey{}
	for _, key := range keys {
		result[hiveNameKey(key.path)] = key
	}

	return result
}

func TestVMToolsProducts(t *testing.T) {
	product := vmTestKey(vmProducts, vmTestCode) + vmTestKey(vmProducts, vmTestCode+`\InstallProperties`)
	record := vmTestRecord(vmTestID)
	modify := vmTestString("ModifyPath", 2, "MsiExec.exe /I"+vmTestID)
	remove := vmTestString("UninstallString", 2, "MsiExec.exe /I"+vmTestID)
	class := vmTestKey(vmClasses, vmTestCode)
	title := vmTestString("ProductName", 1, "VMware Tools")
	uninstall := vmTestKey(vmUninstall, vmTestID)
	foreign := vmTestString("UninstallString", 2, "MsiExec.exe /I"+vmTestOther)
	noClass := "[-" + vmProducts + `\` + vmTestCode + "]\n[-" + vmUninstall + `\` + vmTestID + "]\n"
	zero := "{00000000-0000-0000-0000-000000000000}"
	zeros := strings.Repeat("0", 32)
	bad := "{55F0F6988B00-40BF-8583-A16452EC3FF9}"

	tests := []struct {
		name      string
		products  string
		uninstall string
		classes   string
		want      string
	}{
		{"No Classes entry", product + record, uninstall + record, "", noClass},
		{"One uninstall command", product + record, uninstall + strings.Replace(record, modify, "", 1), "", noClass},
		{"Other display name", product + strings.Replace(record, vmTestString("DisplayName", 1, "VMware Tools"), vmTestString("DisplayName", 1, "VMware Tools Helper"), 1), uninstall + record, "", ""},
		{"Other publisher", product + strings.Replace(record, vmTestString("Publisher", 1, "VMware, Inc."), vmTestString("Publisher", 1, "VMware, Inc"), 1), uninstall + record, "", ""},
		{"Expandable publisher", product + strings.Replace(record, vmTestString("Publisher", 1, "VMware, Inc."), vmTestString("Publisher", 2, "VMware, Inc."), 1), uninstall + record, "", ""},
		{"No ModifyPath", product + strings.Replace(record, modify, "", 1), uninstall + record, "", ""},
		{"Wrong type", product + strings.Replace(record, "hex(2)", "hex(3)", 1), uninstall + record, "", ""},
		{"REG_SZ ModifyPath", product + strings.Replace(record, "hex(2)", "hex(1)", 1), uninstall + record, "", ""},
		{"Invalid UTF-16", product + strings.Replace(record, modify, `"ModifyPath"=hex(2):00,d8`+"\n", 1), uninstall + record, "", ""},
		{"Wrong switch", product + strings.Replace(record, modify, vmTestString("ModifyPath", 2, "MsiExec.exe /X"+vmTestID), 1), uninstall + record, "", ""},
		{"Extra argument", product + strings.Replace(record, modify, vmTestString("ModifyPath", 2, "MsiExec.exe /I"+vmTestID+" /q"), 1), uninstall + record, "", ""},
		{"Wrong packing", strings.ReplaceAll(product, vmTestCode, vmOtherCode) + record, uninstall + record, "", ""},
		{"Zero GUID", strings.ReplaceAll(product, vmTestCode, zeros) + vmTestRecord(zero), vmTestKey(vmUninstall, zero) + vmTestRecord(zero), "", ""},
		{"Malformed GUID", product + vmTestRecord(bad), vmTestKey(vmUninstall, bad) + vmTestRecord(bad), "", ""},
		{"Conflicting product command", product + strings.Replace(record, remove, foreign, 1), uninstall + record, "", ""},
		{"Conflicting quiet product command", product + record + vmTestString("QuietUninstallString", 2, "MsiExec.exe /I"+vmTestOther), uninstall + record, "", ""},
		{"Missing Uninstall", product + record, "", "", ""},
		{"Wrong Uninstall key", product + record, vmTestKey(vmUninstall, vmTestOther) + record, "", ""},
		{"Other Uninstall name", product + record, uninstall + strings.Replace(record, `"DisplayName"`, `"Other"`, 1), "", ""},
		{"Other Uninstall publisher", product + record, uninstall + strings.Replace(record, `"Publisher"`, `"Other"`, 1), "", ""},
		{"No Uninstall commands", product + record, uninstall + strings.TrimSuffix(record, modify+remove), "", ""},
		{"REG_SZ Uninstall command", product + record, uninstall + strings.Replace(record, remove, vmTestString("UninstallString", 1, "MsiExec.exe /I"+vmTestID), 1), "", ""},
		{"Conflicting Uninstall commands", product + record, uninstall + strings.Replace(record, remove, foreign, 1), "", ""},
		{"Conflicting quiet command", product + record, uninstall + record + vmTestString("QuietUninstallString", 2, "MsiExec.exe /I"+vmTestOther), "", ""},
		{"Conflict before a matching quiet command", product + record, uninstall + strings.Replace(record, remove, foreign, 1) + vmTestString("QuietUninstallString", 2, "MsiExec.exe /I"+vmTestID), "", ""},
		{"Other Uninstall GUID", product + record, uninstall + vmTestRecord(vmTestOther), "", ""},
		{"No ProductName", product + record, uninstall + record, class, ""},
		{"Other ProductName", product + record, uninstall + record, class + vmTestString("ProductName", 1, "Other"), ""},
		{"Extra nesting", strings.Replace(product, `\InstallProperties`, `\Sub\InstallProperties`, 1) + record, uninstall + record, class + title, ""},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := vmToolsRegistry{
				vmProducts:  vmTestSection(t, vmProducts, tc.products),
				vmUninstall: vmTestSection(t, vmUninstall, tc.uninstall),
				vmClasses:   vmTestSection(t, vmClasses, tc.classes),
			}

			require.Equal(t, tc.want, r.plan())
		})
	}
}

func TestVMToolsPlan(t *testing.T) {
	lower := strings.ToLower(vmTestCode)
	other := strings.ToLower(vmTestOther)
	location := vmTestString("InstallLocation", 1, `C:\Program Files\VMware\VMware Tools\`)
	decoy := strings.Repeat("1", 32)
	products := vmTestKey(vmProducts, lower) + vmTestKey(vmProducts, lower+`\installproperties`) + vmTestRecord(vmTestID) +
		vmTestKey(vmProducts, vmOtherCode) + vmTestKey(vmProducts, vmOtherCode+`\InstallProperties`) + vmTestRecord(vmTestOther) +
		vmTestKey(vmProducts, decoy) + vmTestKey(vmProducts, decoy+`\InstallProperties`) + location
	uninstall := vmTestKey(vmUninstall, vmTestID) + vmTestRecord(strings.ToLower(vmTestID)) +
		vmTestKey(vmUninstall, other) + vmTestRecord(vmTestOther) + vmTestKey(vmUninstall, "Unrelated") + location
	owner := vmTestString(lower, 1, "")
	components := vmTestKey(vmComponents, vmTestOwned) + owner + vmTestString(vmOtherCode, 1, "") +
		vmTestKey(vmComponents, decoy) + vmTestString(decoy, 1, `C:\Program Files\VMware\VMware Tools\Extra`) +
		vmTestKey(vmComponents, vmTestShared) + owner + "@=hex(3):aa\n" +
		vmTestKey(vmComponents, vmTestParent) + owner + vmTestKey(vmComponents, strings.ToLower(vmTestParent)+`\Child`) + owner +
		vmTestKey(vmComponents, strings.Repeat("2", 32)) + vmTestKey(vmComponents, "Bad]") + owner
	folders := vmTestFolder + "=hex(1):00,00\n"
	for _, name := range []string{
		`C:\Program Files\VMware\VMware Tools\`, `C:\Program Files\Common Files\VMware\Drivers\`, `C:\ProgramData\VMware\VMware VGAuth\`,
		`C:\Windows\Installer\` + vmTestID, `C:\Windows\Installer\` + vmTestID + `\Nested\`,
		`C:\Other\Installer\` + vmTestID + `\`, `1:\Windows\Installer\` + vmTestID + `\`,
		`C:\Windows\Installer\{11111111-1111-1111-1111-111111111111}\`, `d:\windows\installer\` + other + `\`,
	} {
		folders += vmTestString(name, 1, "")
	}

	r := vmToolsRegistry{
		vmProducts:   vmTestSection(t, vmProducts, products),
		vmUninstall:  vmTestSection(t, vmUninstall, uninstall),
		vmClasses:    vmTestSection(t, vmClasses, vmTestKey(vmClasses, vmTestCode)+vmTestString("productname", 1, "VMware Tools")),
		vmComponents: vmTestSection(t, vmComponents, components),
		vmFolders:    vmTestSection(t, vmFolders, folders),
	}

	want := "[-" + vmProducts + `\` + vmOtherCode + "]\n[-" + vmUninstall + `\` + other + "]\n" +
		"[-" + vmProducts + `\` + lower + "]\n[-" + vmClasses + `\` + vmTestCode + "]\n[-" + vmUninstall + `\` + vmTestID + "]\n" +
		"[" + vmComponents + `\` + vmTestParent + "]\n\"" + lower + "\"=-\n\n" +
		"[-" + vmComponents + `\` + vmTestOwned + "]\n" +
		"[" + vmComponents + `\` + vmTestShared + "]\n\"" + lower + "\"=-\n\n" +
		"[" + vmFolders + "]\n" + vmTestFolder + "=-\n" + `"d:\\windows\\installer\\` + other + `\\"=-` + "\n\n"
	require.Equal(t, want, r.plan())
}

func TestVMToolsVendor(t *testing.T) {
	known := ""
	for _, name := range []string{"CbLauncher", "VMware Drivers", "VMware Tools", "VMware VGAuth"} {
		known += vmTestKey(vmVendor, name) + `"Status"=dword:00000001` + "\n"
		known += vmTestKey(vmVendor, name+`\Nested`) + `"Status"=dword:00000001` + "\n"
	}

	for _, tc := range []struct {
		name string
		body string
		want string
	}{
		{"Known children", known, "[-VMware, Inc.]\n"},
		{"Unknown child", known + vmTestKey(vmVendor, "Other"), ""},
		{"Default value", "@=hex(1):00,00\n" + known, ""},
		{"Named value", `"Other"=hex(3):` + "\n" + known, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := vmToolsRegistry{vmVendor: vmTestSection(t, vmVendor, tc.body)}
			require.Equal(t, tc.want, r.plan())
		})
	}
}

// vmToolsStub serves distinct snapshots on the two sides of the script invocation.
func vmToolsStub(t *testing.T, root string, before map[string]string, after map[string]string) {
	t.Helper()

	for phase, snapshot := range map[string]map[string]string{"before": before, "after": after} {
		for key, body := range snapshot {
			text := body
			if !strings.HasPrefix(text, "Windows Registry Editor Version 5.00") {
				text = vmTestHeader + vmTestKey(key, "") + body
			}

			require.NoError(t, os.WriteFile(filepath.Join(root, phase+"-"+key), []byte(text), 0o600))
		}
	}

	// A SOFTWARE export reads <phase>-<key>; an export of another hive reads <phase>-<hive>-<key>.
	const stub = `#!/bin/sh
set -eu
printf '%s\n' "$*" >> "$VM_ROOT/calls"
[ "$#" = 7 ] && [ "$1" = --export ] && [ "$2" = --prefix ] || exit 60
case "$3" in
  'HKLM\SOFTWARE') hive=SOFTWARE ;;
  'HKLM\SYSTEM') hive=SYSTEM ;;
  'HKLM\DRIVERS') hive=DRIVERS ;;
  *) exit 60 ;;
esac
[ "$4" = --max-depth ] && [ "$6" = "$VM_ROOT/Windows/System32/config/$hive" ] || exit 61
case "$hive:$7" in
  SOFTWARE:*'\Run') depth=1 ;;
  SOFTWARE:*'\PnpLockdownFiles'|SYSTEM:*|DRIVERS:*) depth=2 ;;
  *) depth=512 ;;
esac
[ "$5" = "$depth" ] || { [ "$depth" = 2 ] && [ "$5" = 3 ]; } || exit 62
file="$VM_ROOT/$VM_PHASE-$7"
[ "$hive" = SOFTWARE ] || file="$VM_ROOT/$VM_PHASE-$hive-$7"
if [ -f "$file" ]; then
  cat "$file"
  exit 0
fi
printf 'Windows Registry Editor Version 5.00\n\n'
printf '%s' "${VM_PARTIAL:-}"
printf '%s: path not found in this hive at /usr/bin/hivexregedit line 347.\n' "${VM_MISSING_PATH:-$7}" >&2
exit "${VM_STATUS:-255}"
`
	require.NoError(t, os.WriteFile(filepath.Join(root, "hivexregedit"), []byte(stub), 0o700))
	t.Setenv("VM_ROOT", root)
	t.Setenv("VM_PHASE", "before")
	t.Setenv("VM_MISSING_PATH", "")
	t.Setenv("VM_PARTIAL", "")
	t.Setenv("VM_STATUS", "255")
	t.Setenv("PATH", root+string(os.PathListSeparator)+os.Getenv("PATH"))
}

func TestDisableVMwareTools(t *testing.T) {
	product := vmTestKey(vmProducts, vmTestCode) + vmTestKey(vmProducts, vmTestCode+`\InstallProperties`) + vmTestRecord(vmTestID)
	uninstall := vmTestKey(vmUninstall, vmTestID) + vmTestRecord(vmTestID)
	class := vmTestKey(vmClasses, vmTestCode) + vmTestString("ProductName", 1, "VMware Tools")
	owner := vmTestString(vmTestCode, 1, "")
	shared := vmTestKey(vmComponents, vmTestShared)
	reserved := `"00000000000000000000000000000000"=hex(1):41,00,00,00` + "\n"
	parent := vmTestKey(vmComponents, vmTestParent) + vmTestString(`Sub\KEEP`, 1, "kept")
	child := vmTestKey(vmComponents, vmTestParent+`\Sub`) + "@=hex(3):01,02\n" + vmTestString("KEEP", 1, "kept")
	owned := vmTestKey(vmComponents, vmTestOwned) + owner
	folder := vmTestFolder + "=hex(1):00,00\n"
	other := vmTestString(`C:\Program Files\VMware\VMware Tools\`, 1, "1")
	vendor := vmTestKey(vmVendor, "VMware Tools")
	run := vmCurrent + `\Run`
	before := map[string]string{
		vmProducts:   product,
		vmUninstall:  uninstall,
		vmClasses:    class,
		vmComponents: owned + shared + reserved + owner + parent + owner + child,
		vmFolders:    folder + other,
		vmVendor:     vendor,
	}

	after := map[string]string{
		vmProducts:   "",
		vmUninstall:  "",
		vmClasses:    "",
		vmComponents: shared + reserved + parent + child,
		vmFolders:    other,
		run:          vmTestString("Other", 1, "VMware User Process"),
	}

	want := "[-" + vmProducts + `\` + vmTestCode + "]\n[-" + vmClasses + `\` + vmTestCode + "]\n[-" + vmUninstall + `\` + vmTestID + "]\n" +
		"[" + vmComponents + `\` + vmTestParent + "]\n\"" + vmTestCode + "\"=-\n\n" +
		"[-" + vmComponents + `\` + vmTestOwned + "]\n" +
		"[" + vmComponents + `\` + vmTestShared + "]\n\"" + vmTestCode + "\"=-\n\n" +
		"[" + vmFolders + "]\n" + vmTestFolder + "=-\n\n[-VMware, Inc.]\n"

	tests := []struct {
		name    string
		key     string
		body    string
		wantErr string
	}{
		{"Success", "", "", ""},
		{"Product survived", vmProducts, product, "Unexpected registry key"},
		{"Class survived", vmClasses, class, "Unexpected registry key"},
		{"Uninstall survived", vmUninstall, uninstall, "Unexpected registry key"},
		{"Component survived", vmComponents, after[vmComponents] + owned, "Unexpected registry key"},
		{"Selected value survived", vmComponents, shared + reserved + owner + parent + child, "Unexpected registry value"},
		{"Shared key lost", vmComponents, parent + child, "Lost registry keys"},
		{"Other owner lost", vmComponents, shared + parent + child, "Lost registry values"},
		{"Other data changed", vmComponents, strings.Replace(after[vmComponents], "41,00", "42,00", 1), "Unexpected registry value"},
		{"Other type changed", vmComponents, strings.Replace(after[vmComponents], "hex(1)", "hex(3)", 1), "Unexpected registry value"},
		{"Child lost", vmComponents, shared + reserved + parent, "Lost registry keys"},
		{"Child value cannot replace parent value", vmComponents, shared + reserved + vmTestKey(vmComponents, vmTestParent) + child, "Lost registry values"},
		{"Folder survived", vmFolders, other + folder, "Unexpected registry value"},
		{"Unselected folder lost", vmFolders, "", "Lost registry values"},
		{"Vendor survived", vmVendor, "", "Unexpected registry key"},
		{"Run survived", run, vmTestString("vmware user process", 1, ""), "still exists in Run"},
		{"Broken re-export", vmComponents, "garbage\n", "Registry export invalid"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			t.Setenv("TMPDIR", root)
			require.NoError(t, os.MkdirAll(filepath.Join(root, "Program Files/VMware/VMware Tools"), 0o700))
			post := maps.Clone(after)
			if tc.key != "" {
				post[tc.key] = tc.body
			}

			vmToolsStub(t, root, before, post)
			var dir string
			install := func(_ context.Context, name string, target string, runScript bool, args ...string) error {
				require.True(t, runScript)
				require.Equal(t, "hivex-disable-vm-tools.sh", name)
				require.Len(t, args, 3)
				require.Empty(t, args[2])
				system, err := os.ReadFile(args[1])
				require.NoError(t, err)
				require.Empty(t, system)
				dir = filepath.Dir(args[0])
				require.Equal(t, "/tmp", filepath.Dir(dir))
				require.Equal(t, filepath.Join(dir, name), target)
				info, err := os.Stat(dir)
				require.NoError(t, err)
				require.Equal(t, os.FileMode(0o700), info.Mode().Perm())
				info, err = os.Stat(args[0])
				require.NoError(t, err)
				require.Equal(t, os.FileMode(0o600), info.Mode().Perm())
				data, err := os.ReadFile(args[0])
				require.NoError(t, err)
				require.Equal(t, want, string(data))
				t.Setenv("VM_PHASE", "after")
				return nil
			}

			err := disableVMwareTools(t.Context(), root, install)
			require.NotEmpty(t, dir)
			require.NoDirExists(t, dir)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}

			require.NoError(t, err)
		})
	}
}

func TestVMToolsGate(t *testing.T) {
	for _, tc := range []struct {
		name    string
		setup   string
		wantErr string
	}{
		{"Directory absent", "absent", ""},
		{"Directory stat failed", "stat", "Failed to inspect"},
		{"Path is a file", "file", "not a directory"},
		{"Bad input", "broken", "Registry export invalid"},
		{"Failed vendor export", "vendor", "Registry export failed"},
		{"Script failed", "script", os.ErrPermission.Error()},
		{"No verified products", "empty", ""},
		{"Missing sections", "missing", ""},
		{"Absent then empty", "created", ""},
		{"Absent then populated", "populated", "Unexpected registry key"},
		{"Retained component grandchild lost", "deep", "Lost registry keys"},
		{"Vendor child survived", "child", "Unexpected registry key"},
		{"False absence", "wrong", "Registry export failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			snapshot := map[string]string{
				vmProducts:                   "",
				vmUninstall:                  "",
				vmClasses:                    "",
				vmComponents:                 vmTestKey(vmComponents, vmTestOwned) + vmTestString(vmTestCode, 1, "VMware Tools"),
				vmFolders:                    vmTestFolder + "=hex(1):00,00\n",
				vmVendor:                     vmTestKey(vmVendor, "Unknown"),
				vmPnpFiles:                   "",
				"SYSTEM-" + vmDriverPackages: vmTestHeader + vmHiveKey("SYSTEM", vmDriverPackages),
				"SYSTEM-" + vmDriverInfFiles: vmTestHeader + vmHiveKey("SYSTEM", vmDriverInfFiles),
			}

			post := maps.Clone(snapshot)
			post[vmCurrent+`\Run`] = ""
			snapshot[vmVendor] += vmTestKey(vmVendor, "VMware Tools") + vmTestKey(vmVendor, `VMware Tools\Settings`)
			if tc.setup == "stat" {
				require.NoError(t, os.WriteFile(filepath.Join(root, "Program Files"), nil, 0o600))
			} else if tc.setup == "file" {
				require.NoError(t, os.MkdirAll(filepath.Join(root, "Program Files/VMware"), 0o700))
				require.NoError(t, os.WriteFile(filepath.Join(root, "Program Files/VMware/VMware Tools"), nil, 0o600))
			} else if tc.setup != "absent" {
				require.NoError(t, os.MkdirAll(filepath.Join(root, "Program Files/VMware/VMware Tools"), 0o700))
			}

			switch tc.setup {
			case "broken":
				snapshot[vmProducts] = "garbage\n"
			case "vendor":
				delete(snapshot, vmVendor)
			case "missing":
				clear(snapshot)
				clear(post)
			case "created":
				delete(snapshot, vmProducts)
			case "populated":
				delete(snapshot, vmFolders)
			case "deep":
				post[vmComponents] += vmTestKey(vmComponents, vmTestOwned+`\Sub`)
				snapshot[vmComponents] = post[vmComponents] + vmTestKey(vmComponents, vmTestOwned+`\Sub\Settings`)
			case "child":
				post[vmVendor] = snapshot[vmVendor]
			case "wrong":
				delete(post, vmVendor)
			}

			vmToolsStub(t, root, snapshot, post)
			if tc.setup == "vendor" || tc.setup == "wrong" {
				t.Setenv("VM_MISSING_PATH", "Wrong path")
			}

			var dir string
			install := func(_ context.Context, _ string, target string, _ bool, args ...string) error {
				dir = filepath.Dir(target)
				if tc.setup == "absent" {
					require.Empty(t, args)
					return nil
				}

				require.Len(t, args, 3)
				data, err := os.ReadFile(args[0])
				require.NoError(t, err)
				require.Empty(t, data)
				if tc.setup == "script" {
					return os.ErrPermission
				}

				t.Setenv("VM_PHASE", "after")
				return nil
			}

			err := disableVMwareTools(t.Context(), root, install)
			if tc.setup == "absent" || tc.setup == "stat" || tc.setup == "file" {
				require.NoFileExists(t, filepath.Join(root, "calls"))
			}

			if tc.setup == "broken" || tc.setup == "stat" || tc.setup == "file" || tc.setup == "vendor" {
				require.Empty(t, dir)
			} else {
				require.NotEmpty(t, dir)
				require.NoDirExists(t, dir)
			}

			if tc.setup == "script" {
				require.ErrorIs(t, err, os.ErrPermission)
				calls, readErr := os.ReadFile(filepath.Join(root, "calls"))
				require.NoError(t, readErr)

				// The six SOFTWARE sections, PnpLockdownFiles and the SYSTEM driver packages and INF records are read
				// before the script.
				require.Equal(t, 9, strings.Count(string(calls), "\n"))
			}

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}

			require.NoError(t, err)
		})
	}
}

func TestVMToolsScript(t *testing.T) {
	data, err := embeddedScripts.ReadFile("scripts/hivex-disable-vm-tools.sh")
	require.NoError(t, err)
	script := string(data)
	require.Contains(t, script, `'VMware, Inc.\VMware Tools' --max-depth 1`)
	for _, old := range []string{`InstallLocation`, `\Installer\Folders`, `\Components`, `installer_id`, `[-VMware, Inc.]`} {
		require.NotContains(t, script, old)
	}

	// Guest registry names reach neither a program text nor a path in the script: Go plans these parts.
	for _, old := range []string{`${tag}`, `awk "`, "rm -rf", "find ", "PnpLockdownFiles", "DriverPackages", "DriverInfFiles", "Program Files/Common Files/VMware/Drivers"} {
		require.NotContains(t, script, old)
	}

	require.Contains(t, script, `cat "$2" >> "${system_changes}"`)
	require.Contains(t, script, `hivexregedit --merge --prefix 'HKLM\DRIVERS' "${hive_dir}/DRIVERS" < "$3"`)

	// Run only the initial staging step against a temporary mount directory.
	root := t.TempDir()
	t.Setenv("TMPDIR", root)
	t.Setenv("VM_ROOT", root)
	require.NoError(t, os.MkdirAll(filepath.Join(root, "Program Files/VMware/VMware Tools"), 0o700))
	prefix, _, ok := strings.Cut(script, "# Remove the stats provider service entries.")
	require.True(t, ok)
	prefix = strings.Replace(prefix, `mount_dir="/run/mount/win_main"`, `mount_dir="$VM_ROOT"`, 1)
	require.Contains(t, prefix, `mount_dir="$VM_ROOT"`)
	prefix += `cat "${software_changes}"`
	fragment := filepath.Join(root, "merge fragment")
	run := func() ([]byte, error) {
		return exec.CommandContext(t.Context(), "/bin/sh", "-c", prefix, "vmtools", fragment).CombinedOutput()
	}

	_, err = run()
	require.Error(t, err)
	const changes = "[-VMware, Inc.]\n"
	require.NoError(t, os.WriteFile(fragment, []byte(changes), 0o600))
	out, err := run()
	require.NoError(t, err)
	require.Contains(t, string(out), `"VMware User Process"=-`)
	require.Contains(t, string(out), "[-VMware, Inc.\\VMware Drivers]\n\n"+changes)

	// Fail the append of an existing fragment independently of shell errexit.
	prefix = `cat() { if [ "${1:-}" = "$BAD_FRAGMENT" ]; then set +e; return 17; fi; command cat "$@"; }
` + prefix
	t.Setenv("BAD_FRAGMENT", fragment)
	_, err = run()
	require.Error(t, err)
}

func TestVMToolsMissingExport(t *testing.T) {
	root := t.TempDir()
	vmToolsStub(t, root, nil, nil)
	hive := filepath.Join(root, "Windows/System32/config/SOFTWARE")
	keys, err := readHiveExport(t.Context(), hive, vmRun, 1, true)
	require.NoError(t, err)
	require.Empty(t, keys)

	_, err = exportHive(t.Context(), hive, vmRun, 1)
	require.ErrorContains(t, err, "Registry export failed")

	for _, tc := range []struct {
		name     string
		variable string
		value    string
	}{
		{"Wrong path", "VM_MISSING_PATH", vmVendor},
		{"Partial output", "VM_PARTIAL", vmTestKey(vmRun, "")},
		{"Other exit", "VM_STATUS", "1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(tc.variable, tc.value)
			_, err := readHiveExport(t.Context(), hive, vmRun, 1, true)
			require.ErrorContains(t, err, "Registry export failed")
		})
	}
}

func TestVMToolsMissingSections(t *testing.T) {
	root := t.TempDir()
	hive := filepath.Join(root, "Windows/System32/config/SOFTWARE")
	before := map[string]string{
		vmProducts:  vmTestKey(vmProducts, vmTestCode) + vmTestKey(vmProducts, vmTestCode+`\InstallProperties`) + vmTestRecord(vmTestID),
		vmUninstall: vmTestKey(vmUninstall, vmTestID) + vmTestRecord(vmTestID),
	}

	after := map[string]string{vmProducts: "", vmUninstall: ""}
	vmToolsStub(t, root, before, after)
	r, err := readVMToolsRegistry(t.Context(), hive)
	require.NoError(t, err)
	want := "[-" + vmProducts + `\` + vmTestCode + "]\n[-" + vmUninstall + `\` + vmTestID + "]\n"
	require.Equal(t, want, r.plan())
	t.Setenv("VM_PHASE", "after")
	require.NoError(t, r.verify(t.Context(), hive))
}

func TestVMToolsValueName(t *testing.T) {
	var b strings.Builder
	removeVMToolsValues(&b, "K", hiveKey{}, []string{"a\\b\"c\té"})
	require.Equal(t, "[K]\n"+`"a\\b\"c`+"\té\"=-\n\n", b.String())
}

// Drop one named line and any hex continuations from a raw M4 key.
func vmLabDropValue(t *testing.T, block string, name string) string {
	t.Helper()

	lines := strings.Split(block, "\n")
	for i, line := range lines {
		if !strings.HasPrefix(line, name+"=") {
			continue
		}

		end := i + 1
		for end < len(lines) && strings.HasSuffix(lines[end-1], `\`) {
			end++
		}

		return strings.Join(slices.Delete(lines, i, end), "\n")
	}

	require.FailNow(t, "Missing fixture value "+name)
	return ""
}

// Build the W8 result from the M4 export blocks independently of plan().
func vmLabGuest(t *testing.T) (map[string]string, map[string]string, string) {
	t.Helper()

	files := map[string]string{
		vmProducts:   "products.txt",
		vmUninstall:  "uninstall.txt",
		vmClasses:    "classes.txt",
		vmComponents: "components.txt",
		vmFolders:    "folders.txt",
		vmVendor:     "vendor.txt",
		vmRun:        "run.txt",
	}

	before := map[string]string{}
	after := map[string]string{}
	components := make([]string, 0, 186)
	const owner = `"` + vmTestCode + `"`
	for root, file := range files {
		data, err := os.ReadFile(filepath.Join("testdata", "windows_vmtools", file))
		require.NoError(t, err)
		before[root] = string(data)
		if root == vmVendor {
			continue
		}

		blocks := strings.Split(strings.ReplaceAll(string(data), "\r\n", "\n"), "\n[")
		kept := blocks[:1]
		for _, block := range blocks[1:] {
			header, _, _ := strings.Cut(block, "\n")
			path := strings.TrimSuffix(header, "]")
			prefix := `HKLM\SOFTWARE\` + root
			require.True(t, strings.HasPrefix(strings.ToUpper(path), strings.ToUpper(prefix)))
			top, _, _ := strings.Cut(strings.TrimPrefix(path[len(prefix):], `\`), `\`)
			switch root {
			case vmProducts, vmClasses:
				if strings.EqualFold(top, vmTestCode) {
					continue
				}

			case vmUninstall:
				if strings.EqualFold(top, vmTestID) {
					continue
				}

			case vmComponents:
				if strings.Contains(block, "\n"+owner+"=") {
					components = append(components, top)
					if top != vmTestShared {
						continue
					}

					block = vmLabDropValue(t, block, owner)
				}

			case vmFolders:
				block = vmLabDropValue(t, block, vmTestFolder)
			case vmRun:
				block = vmLabDropValue(t, block, `"VMware User Process"`)
			}

			kept = append(kept, block)
		}

		after[root] = strings.Join(kept, "\n[")
	}

	require.Len(t, components, 186)
	require.Contains(t, components, vmTestShared)
	slices.Sort(components)
	var want strings.Builder
	want.WriteString("[-" + vmProducts + `\` + vmTestCode + "]\n")
	want.WriteString("[-" + vmClasses + `\` + vmTestCode + "]\n")
	want.WriteString("[-" + vmUninstall + `\` + vmTestID + "]\n")
	for _, key := range components {
		if key == vmTestShared {
			want.WriteString("[" + vmComponents + `\` + key + "]\n" + owner + "=-\n\n")
		} else {
			want.WriteString("[-" + vmComponents + `\` + key + "]\n")
		}
	}

	want.WriteString("[" + vmFolders + "]\n" + vmTestFolder + "=-\n\n[-VMware, Inc.]\n")
	return before, after, want.String()
}

func TestVMToolsLabPlan(t *testing.T) {
	before, _, want := vmLabGuest(t)
	root := t.TempDir()
	vmToolsStub(t, root, before, nil)
	r, err := readVMToolsRegistry(t.Context(), filepath.Join(root, "Windows/System32/config/SOFTWARE"))
	require.NoError(t, err)
	fragment := r.plan()
	require.Equal(t, want, fragment)
	require.Equal(t, 185, strings.Count(fragment, "[-"+vmComponents+`\`))
	shared := r[vmComponents][hiveNameKey(vmTestShared)]
	require.Len(t, shared.values, 1)
	require.Contains(t, shared.values, strings.Repeat("0", 32))
	require.Len(t, r[vmFolders][""].values, 60)
	require.Empty(t, r[vmVendor])
}

func TestDisableVMwareToolsLab(t *testing.T) {
	before, after, want := vmLabGuest(t)
	root := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(root, "Program Files/VMware/VMware Tools"), 0o700))
	vmToolsStub(t, root, before, after)
	var dir string
	install := func(_ context.Context, name string, target string, runScript bool, args ...string) error {
		require.True(t, runScript)
		require.Len(t, args, 3)
		dir = filepath.Dir(args[0])
		require.Equal(t, filepath.Join(dir, name), target)
		data, err := os.ReadFile(args[0])
		require.NoError(t, err)
		require.Equal(t, want, string(data))
		t.Setenv("VM_PHASE", "after")
		return nil
	}

	require.NoError(t, disableVMwareTools(t.Context(), root, install))
	require.NotEmpty(t, dir)
	require.NoDirExists(t, dir)
	calls, err := os.ReadFile(filepath.Join(root, "calls"))
	require.NoError(t, err)

	// Six sections, PnpLockdownFiles and the SYSTEM driver packages before the script; seven reads to verify the
	// installer records, two to audit the SYSTEM driver packages and INF records, three to verify the driver sections
	// and one to read the inbox records for the file audit. The SYSTEM INF records are read before the script too.
	require.Equal(t, 22, strings.Count(string(calls), "\n"))
	require.Contains(t, string(calls), vmRun)
}

// vmHiveKey returns the export line of a key in a hive other than SOFTWARE.
func vmHiveKey(hive string, path string) string {
	return `[HKLM\` + hive + `\` + path + "]\n"
}

// vmDriverOem is an OemPath below the VMware driver directory.
const vmDriverOem = `C:\Program Files\Common Files\VMware\Drivers\vmci\Win8\vmci.inf`

func TestVMDriverTag(t *testing.T) {
	for _, tag := range []string{"vmci.inf_amd64_0123456789abcdef", "pvscsi.inf_x86_1", "A", "a..b", "a_b-c.d"} {
		require.True(t, vmDriverTag.MatchString(tag), tag)
	}

	for _, tag := range []string{"", ".", "..", "../x", "a/b", `a\b`, "a b", `x"`, "x}", ".hidden", "-x", "x\n", "\u00fc", strings.Repeat("a", 202)} {
		require.False(t, vmDriverTag.MatchString(tag), tag)
	}
}

// vmDriverGuest builds a Windows tree with VMware driver files and the driver registry keys of both hives. It returns
// the exports before the cleanup and the exports that a correct cleanup leaves.
func vmDriverGuest(t *testing.T) (string, map[string]string, map[string]string) {
	t.Helper()

	root := t.TempDir()
	source := filepath.Join(root, vmDriverSource)
	for _, name := range []string{"vmci/vmci.sys", "video/vm3d.DLL", "readme.txt"} {
		require.NoError(t, os.MkdirAll(filepath.Dir(filepath.Join(source, name)), 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(source, name), nil, 0o600))
	}

	outside := filepath.Join(t.TempDir(), "outside.sys")
	require.NoError(t, os.WriteFile(outside, []byte("worker"), 0o600))
	require.NoError(t, os.Symlink(outside, filepath.Join(source, "evil.sys")))
	require.NoError(t, os.MkdirAll(filepath.Join(root, "Windows/System32/config"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(root, "Windows/System32/config/DRIVERS"), nil, 0o600))

	injected := `x"/{system("touch /tmp/pwned")}/"`
	pnpKeep := vmTestKey(vmPnpFiles, "%SystemRoot%/System32/drivers/vmcixsys") +
		vmTestKey(vmPnpFiles, "%SystemRoot%/System32/drivers/readme.txt") +
		vmTestKey(vmPnpFiles, "%SystemRoot%/System32/drivers/evil.sys") +
		vmTestKey(vmPnpFiles, "vmci.sys")
	pnpDrop := vmTestKey(vmPnpFiles, "%SystemRoot%/System32/drivers/vmci.sys") +
		vmTestKey(vmPnpFiles, "%SystemRoot%/System32/drivers/VM3D.dll")
	systemKeep := vmHiveKey("SYSTEM", vmDriverPackages+`\other.inf_amd64_bbb`) + vmTestString("OemPath", 1, `C:\Windows\INF\oem9.inf`) +
		vmHiveKey("SYSTEM", vmDriverPackages+`\`+injected) + vmTestString("OemPath", 1, vmDriverOem) +
		vmHiveKey("SYSTEM", vmDriverPackages+`\expand.inf_amd64_c`) + vmTestString("OemPath", 2, vmDriverOem)
	systemDrop := vmHiveKey("SYSTEM", vmDriverPackages+`\vmci.inf_amd64_aaa`) + vmTestString("OemPath", 1, vmDriverOem)
	driversKeep := vmHiveKey("DRIVERS", vmDriverPackages+`\../../../../tmp`) + vmTestString("OemPath", 1, vmDriverOem)
	driversDrop := vmHiveKey("DRIVERS", vmDriverPackages+`\pvscsi.inf_amd64_ccc`) + vmTestString("OemPath", 1, strings.ToUpper(vmDriverOem))
	infKeep := vmHiveKey("DRIVERS", vmDriverInfFiles+`\oem2.inf`) + vmTestString("Active", 1, "../../../../tmp") +
		vmHiveKey("DRIVERS", vmDriverInfFiles+`\oem3.inf`) + vmTestString("Active", 1, "other.inf_amd64_bbb")
	infDrop := vmHiveKey("DRIVERS", vmDriverInfFiles+`\oem1.inf`) + vmTestString("Active", 1, "PVSCSI.INF_AMD64_CCC")
	systemRoot := vmTestHeader + vmHiveKey("SYSTEM", vmDriverPackages)
	driversRoot := vmTestHeader + vmHiveKey("DRIVERS", vmDriverPackages)
	infRoot := vmTestHeader + vmHiveKey("DRIVERS", vmDriverInfFiles)
	before := map[string]string{
		vmPnpFiles:                    pnpDrop + pnpKeep,
		"SYSTEM-" + vmDriverPackages:  systemRoot + systemDrop + systemKeep,
		"DRIVERS-" + vmDriverPackages: driversRoot + driversDrop + driversKeep,
		"DRIVERS-" + vmDriverInfFiles: infRoot + infDrop + infKeep,
	}

	after := map[string]string{
		vmPnpFiles:                    pnpKeep,
		"SYSTEM-" + vmDriverPackages:  systemRoot + systemKeep,
		"DRIVERS-" + vmDriverPackages: driversRoot + driversKeep,
		"DRIVERS-" + vmDriverInfFiles: infRoot + infKeep,
	}

	return root, before, after
}

func TestPlanVMDrivers(t *testing.T) {
	root, before, _ := vmDriverGuest(t)
	vmToolsStub(t, root, before, nil)
	guest, err := os.OpenRoot(root)
	require.NoError(t, err)
	defer func() { _ = guest.Close() }()

	p, err := planVMDrivers(t.Context(), guest, filepath.Join(root, "Windows/System32/config"))
	require.NoError(t, err)
	require.Equal(t, "[-"+vmPnpFiles+`\%SystemRoot%/System32/drivers/vmci.sys]`+"\n[-"+vmPnpFiles+`\%SystemRoot%/System32/drivers/VM3D.dll]`+"\n", p.pnp)
	require.Equal(t, "[-"+vmDriverPackages+`\vmci.inf_amd64_aaa]`+"\n", p.system)
	require.Equal(t, "[-"+vmDriverPackages+`\pvscsi.inf_amd64_ccc]`+"\n[-"+vmDriverInfFiles+`\oem1.inf]`+"\n", p.drivers)
	require.True(t, p.driversHive)
	require.Equal(t, []string{"vmci.inf_amd64_aaa", "pvscsi.inf_amd64_ccc"}, p.tags)
	require.Equal(t, map[string]bool{hiveNameKey("vmci.sys"): true, hiveNameKey("vm3d.DLL"): true, hiveNameKey("readme.txt"): true}, p.files)

	// No guest name reaches a fragment unless it was selected.
	for _, text := range []string{p.pnp, p.system, p.drivers} {
		require.NotContains(t, text, "system(")
		require.NotContains(t, text, "../")
	}
}

func TestPlanVMDriversHive(t *testing.T) {
	for _, tc := range []struct {
		name    string
		setup   func(t *testing.T, config string)
		wantErr string
		drivers bool
	}{
		{"No DRIVERS hive", func(t *testing.T, config string) {
			t.Helper()
			require.NoError(t, os.Remove(filepath.Join(config, "DRIVERS")))
		}, "", false},
		{"DRIVERS is a directory", func(t *testing.T, config string) {
			t.Helper()
			require.NoError(t, os.Remove(filepath.Join(config, "DRIVERS")))
			require.NoError(t, os.Mkdir(filepath.Join(config, "DRIVERS"), 0o700))
		}, "not a regular file", false},
		{"DRIVERS is a link", func(t *testing.T, config string) {
			t.Helper()
			require.NoError(t, os.Remove(filepath.Join(config, "DRIVERS")))
			require.NoError(t, os.Symlink(filepath.Join(config, "SYSTEM"), filepath.Join(config, "DRIVERS")))
		}, "not a regular file", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root, before, _ := vmDriverGuest(t)
			vmToolsStub(t, root, before, nil)
			config := filepath.Join(root, "Windows/System32/config")
			tc.setup(t, config)
			guest, err := os.OpenRoot(root)
			require.NoError(t, err)
			defer func() { _ = guest.Close() }()

			p, err := planVMDrivers(t.Context(), guest, config)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}

			require.NoError(t, err)
			require.Equal(t, tc.drivers, p.driversHive)
			require.Empty(t, p.drivers)
			require.Equal(t, []string{"vmci.inf_amd64_aaa"}, p.tags)
		})
	}
}

func TestVMDriverRemoveFiles(t *testing.T) {
	tags := []string{"vmci.inf_amd64_aaa"}
	files := map[string]bool{hiveNameKey("vmci.sys"): true, hiveNameKey("vm3d.dll"): true, hiveNameKey("link.sys"): true}

	write := func(t *testing.T, name string) {
		t.Helper()
		require.NoError(t, os.MkdirAll(filepath.Dir(name), 0o700))
		require.NoError(t, os.WriteFile(name, []byte("x"), 0o600))
	}

	t.Run("Removes only the planned files", func(t *testing.T) {
		root := t.TempDir()
		drivers := filepath.Join(root, "Windows/System32/drivers")
		store := filepath.Join(root, "Windows/System32/DriverStore/FileRepository")
		for _, name := range []string{"vmci.sys", "sub/VM3D.DLL", "disk.sys", "vmci.sys.bak"} {
			write(t, filepath.Join(drivers, name))
		}

		outside := filepath.Join(t.TempDir(), "link.sys")
		write(t, outside)
		require.NoError(t, os.Symlink(outside, filepath.Join(drivers, "link.sys")))
		for _, name := range []string{"vmci.inf_amd64_aaa/vmci.inf", "vmci.inf_amd64_aaa.ini", "keep.inf_amd64_b/keep.inf"} {
			write(t, filepath.Join(store, name))
		}

		for _, dir := range vmToolsRemnants {
			write(t, filepath.Join(root, dir, "file"))
		}

		guest, err := os.OpenRoot(root)
		require.NoError(t, err)
		defer func() { _ = guest.Close() }()

		removals, err := planVMFiles(guest, files)
		require.NoError(t, err)
		names := make([]string, 0, len(removals))
		for _, item := range removals {
			names = append(names, item.name)
		}

		require.ElementsMatch(t, []string{"Windows/System32/drivers/vmci.sys", "Windows/System32/drivers/sub/VM3D.DLL"}, names)
		inventory, err := inventoryVMINFs(guest, false)
		require.NoError(t, err)
		early, late, err := planVMPackages(guest, inventory, tags, map[string]bool{hiveNameKey(tags[0]): true}, nil)
		require.NoError(t, err)
		require.Empty(t, late)
		require.NoError(t, vmRemove(guest, slices.Concat(removals, early)))
		require.NoError(t, removeVMToolsRemnants(guest))
		require.NoFileExists(t, filepath.Join(drivers, "vmci.sys"))
		require.NoFileExists(t, filepath.Join(drivers, "sub/VM3D.DLL"))
		require.FileExists(t, filepath.Join(drivers, "disk.sys"))
		require.FileExists(t, filepath.Join(drivers, "vmci.sys.bak"))
		require.FileExists(t, outside)
		_, err = os.Lstat(filepath.Join(drivers, "link.sys"))
		require.NoError(t, err)
		require.NoDirExists(t, filepath.Join(store, "vmci.inf_amd64_aaa"))
		require.NoFileExists(t, filepath.Join(store, "vmci.inf_amd64_aaa.ini"))
		require.FileExists(t, filepath.Join(store, "keep.inf_amd64_b/keep.inf"))
		for _, dir := range vmToolsRemnants {
			require.NoDirExists(t, filepath.Join(root, dir))
		}
	})

	t.Run("Refuses a link among the folders", func(t *testing.T) {
		// A link inside the root leads to the planned object itself, but removal through a link is refused all the same.
		root := t.TempDir()
		write(t, filepath.Join(root, "Windows/real/vmci.sys"))
		require.NoError(t, os.Symlink("real", filepath.Join(root, "Windows/link")))
		guest, err := os.OpenRoot(root)
		require.NoError(t, err)
		defer func() { _ = guest.Close() }()

		info, err := guest.Lstat("Windows/real/vmci.sys")
		require.NoError(t, err)
		require.ErrorContains(t, vmRemove(guest, []vmRemoval{{name: "Windows/link/vmci.sys", info: info}}), "is not a folder")
		require.FileExists(t, filepath.Join(root, "Windows/real/vmci.sys"))
	})

	t.Run("Refuses a link out of the root", func(t *testing.T) {
		root := t.TempDir()
		outside := t.TempDir()
		write(t, filepath.Join(outside, "FileRepository/vmci.inf_amd64_aaa/vmci.inf"))
		require.NoError(t, os.MkdirAll(filepath.Join(root, "Windows/System32"), 0o700))
		require.NoError(t, os.Symlink(outside, filepath.Join(root, "Windows/System32/DriverStore")))
		guest, err := os.OpenRoot(root)
		require.NoError(t, err)
		defer func() { _ = guest.Close() }()

		_, err = inventoryVMINFs(guest, false)
		require.ErrorContains(t, err, "is not a folder")
		require.FileExists(t, filepath.Join(outside, "FileRepository/vmci.inf_amd64_aaa/vmci.inf"))

		// Removal checks the path through the root as well.
		info, err := os.Stat(filepath.Join(outside, "FileRepository/vmci.inf_amd64_aaa"))
		require.NoError(t, err)
		require.Error(t, vmRemove(guest, []vmRemoval{{name: filepath.Join(vmFileRepository, tags[0]), info: info}}))
		require.FileExists(t, filepath.Join(outside, "FileRepository/vmci.inf_amd64_aaa/vmci.inf"))
	})

	t.Run("Refuses a remnant ancestor out of the root", func(t *testing.T) {
		root := t.TempDir()
		outside := t.TempDir()
		write(t, filepath.Join(outside, "VMware Tools/file"))
		require.NoError(t, os.MkdirAll(filepath.Join(root, "Program Files"), 0o700))
		require.NoError(t, os.Symlink(outside, filepath.Join(root, "Program Files/VMware")))
		guest, err := os.OpenRoot(root)
		require.NoError(t, err)
		defer func() { _ = guest.Close() }()

		_, err = planVMFiles(guest, nil)
		require.Error(t, err)
		require.FileExists(t, filepath.Join(outside, "VMware Tools/file"))
	})
}

func TestDisableVMwareToolsDrivers(t *testing.T) {
	for _, tc := range []struct {
		name    string
		survive string
		escape  bool
		wantErr string
	}{
		{"Success", "", false, ""},
		{"SYSTEM package survived", "SYSTEM-" + vmDriverPackages, false, "VMware driver package survived"},
		{"DRIVERS package survived", "DRIVERS-" + vmDriverPackages, false, "VMware driver package survived"},
		{"DriverInfFiles key survived", "DRIVERS-" + vmDriverInfFiles, false, "Driver record of a removed VMware package survived"},
		{"PnpLockdownFiles key survived", vmPnpFiles, false, "Unexpected registry key"},
		{"Unrelated package lost", "lost", false, "Lost registry key"},
		{"Unrelated value changed", "changed", false, "Changed registry values"},
		{"Driver store links out of the root", "", true, "is not a folder"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root, before, after := vmDriverGuest(t)
			t.Setenv("TMPDIR", root)
			require.NoError(t, os.MkdirAll(filepath.Join(root, "Program Files/VMware/VMware Tools"), 0o700))
			driverFile := filepath.Join(root, "Windows/System32/drivers/vmci.sys")
			require.NoError(t, os.MkdirAll(filepath.Dir(driverFile), 0o700))
			require.NoError(t, os.WriteFile(driverFile, nil, 0o600))
			pkg := filepath.Join(root, vmFileRepository, "pvscsi.inf_amd64_ccc")
			system := "SYSTEM-" + vmDriverPackages
			switch tc.survive {
			case "":
			case "lost":
				after[system] = vmTestHeader + vmHiveKey("SYSTEM", vmDriverPackages)
			case "changed":
				after[system] = strings.Replace(after[system], vmTestString("OemPath", 1, `C:\Windows\INF\oem9.inf`), vmTestString("OemPath", 1, `C:\Windows\INF\oem8.inf`), 1)
			default:
				after[tc.survive] = before[tc.survive]
			}

			outside := filepath.Join(t.TempDir(), "FileRepository/vmci.inf_amd64_aaa")
			if tc.escape {
				// The package folders then lie outside the root, behind the link.
				require.NoError(t, os.MkdirAll(outside, 0o700))
				require.NoError(t, os.MkdirAll(filepath.Join(filepath.Dir(outside), "pvscsi.inf_amd64_ccc"), 0o700))
				require.NoError(t, os.Symlink(filepath.Dir(filepath.Dir(outside)), filepath.Join(root, "Windows/System32/DriverStore")))
			} else {
				require.NoError(t, os.MkdirAll(pkg, 0o700))
			}

			vmToolsStub(t, root, before, after)
			called := false
			install := func(_ context.Context, _ string, _ string, _ bool, args ...string) error {
				called = true
				require.Len(t, args, 3)
				for i, want := range []string{
					"[-" + vmPnpFiles + `\%SystemRoot%/System32/drivers/vmci.sys]` + "\n[-" + vmPnpFiles + `\%SystemRoot%/System32/drivers/VM3D.dll]` + "\n",
					"[-" + vmDriverPackages + `\vmci.inf_amd64_aaa]` + "\n",
					"[-" + vmDriverPackages + `\pvscsi.inf_amd64_ccc]` + "\n[-" + vmDriverInfFiles + `\oem1.inf]` + "\n",
				} {
					data, err := os.ReadFile(args[i])
					require.NoError(t, err)
					require.Equal(t, want, string(data))
				}

				// The driver files and the driver store folders are gone before the registry merge.
				require.NoFileExists(t, driverFile)
				require.NoDirExists(t, pkg)
				require.DirExists(t, filepath.Join(root, "Program Files/VMware/VMware Tools"))
				t.Setenv("VM_PHASE", "after")
				return nil
			}

			err := disableVMwareTools(t.Context(), root, install)
			require.Equal(t, !tc.escape, called)
			if tc.wantErr != "" {
				// A failed check keeps the VMware Tools directory for the retry; a path out of the root changes nothing.
				require.ErrorContains(t, err, tc.wantErr)
				require.DirExists(t, filepath.Join(root, "Program Files/VMware/VMware Tools"))
				if tc.escape {
					require.FileExists(t, driverFile)
					require.DirExists(t, pkg)
					require.DirExists(t, outside)
				}

				return
			}

			require.NoError(t, err)
			require.NoFileExists(t, driverFile)
			require.NoDirExists(t, filepath.Join(root, "Program Files/VMware/VMware Tools"))
		})
	}
}

func TestVMDriverWalkRoots(t *testing.T) {
	for _, tc := range []struct {
		name string
		link string
	}{
		{"Linked driver source", vmDriverSource},
		{"Linked Windows driver directory", vmSystemDrivers},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			other := filepath.Join(root, "Other")
			require.NoError(t, os.MkdirAll(other, 0o700))
			for _, name := range []string{"vmci.sys", "disk.sys"} {
				require.NoError(t, os.WriteFile(filepath.Join(other, name), nil, 0o600))
			}

			for _, dir := range []string{vmDriverSource, vmSystemDrivers} {
				require.NoError(t, os.MkdirAll(filepath.Dir(filepath.Join(root, dir)), 0o700))
				if dir == tc.link {
					// An in-guest link: a walk that starts on it would count or remove the files of Other.
					require.NoError(t, os.Symlink(other, filepath.Join(root, dir)))
					continue
				}

				require.NoError(t, os.MkdirAll(filepath.Join(root, dir), 0o700))
				require.NoError(t, os.WriteFile(filepath.Join(root, dir, "vmci.sys"), nil, 0o600))
			}

			guest, err := os.OpenRoot(root)
			require.NoError(t, err)
			defer func() { _ = guest.Close() }()

			files, _, err := vmDriverFiles(guest)
			require.NoError(t, err)
			removals, err := planVMFiles(guest, map[string]bool{hiveNameKey("vmci.sys"): true, hiveNameKey("disk.sys"): true})
			require.NoError(t, err)
			if tc.link == vmDriverSource {
				require.Empty(t, files)
				require.Len(t, removals, 1)
				require.Equal(t, vmSystemDrivers+"/vmci.sys", removals[0].name)
			} else {
				require.Equal(t, map[string]bool{hiveNameKey("vmci.sys"): true}, files)
				require.Empty(t, removals)
			}
		})
	}
}

func TestPlanVMDriversSpelling(t *testing.T) {
	root, before, _ := vmDriverGuest(t)
	before["SYSTEM-"+vmDriverPackages] = vmTestHeader + vmHiveKey("SYSTEM", vmDriverPackages) +
		vmHiveKey("SYSTEM", vmDriverPackages+`\PVSCSI.inf_amd64_ccc`) + vmTestString("OemPath", 1, vmDriverOem)
	vmToolsStub(t, root, before, nil)
	require.NoError(t, os.MkdirAll(filepath.Join(root, vmFileRepository, "Pvscsi.INF_amd64_ccc"), 0o700))
	guest, err := os.OpenRoot(root)
	require.NoError(t, err)
	defer func() { _ = guest.Close() }()

	p, err := planVMDrivers(t.Context(), guest, filepath.Join(root, "Windows/System32/config"))
	require.NoError(t, err)

	// The same package in both hives with two spellings: both records go, and the one folder in its stored spelling.
	require.Equal(t, []string{"PVSCSI.inf_amd64_ccc", "pvscsi.inf_amd64_ccc"}, p.tags)
	names := make([]string, 0, len(p.early))
	for _, item := range p.early {
		names = append(names, item.name)
	}

	require.Equal(t, []string{filepath.Join(vmFileRepository, "Pvscsi.INF_amd64_ccc")}, names)
	require.Empty(t, p.late)
}

func TestVMToolsRemnantsGateLast(t *testing.T) {
	// The VMware Tools directory decides whether a retry cleans up again, so it is removed last.
	require.Equal(t, "Program Files/VMware/VMware Tools", vmToolsRemnants[len(vmToolsRemnants)-1])
	require.Len(t, vmToolsRemnants, 6)
}

func TestDisableVMwareToolsRetry(t *testing.T) {
	for _, tc := range []struct {
		name string
		fail string
	}{
		{"Script failed", "script"},
		{"Verification failed", "verify"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root, before, after := vmDriverGuest(t)
			t.Setenv("TMPDIR", root)
			tools := filepath.Join(root, "Program Files/VMware/VMware Tools")
			require.NoError(t, os.MkdirAll(tools, 0o700))
			pkgs := []string{filepath.Join(root, vmFileRepository, "vmci.inf_amd64_aaa"), filepath.Join(root, vmFileRepository, "pvscsi.inf_amd64_ccc")}
			for _, pkg := range pkgs {
				require.NoError(t, os.MkdirAll(pkg, 0o700))
			}

			// First attempt: the script fails before the merge, or the merge leaves a package record behind.
			first := maps.Clone(after)
			first["SYSTEM-"+vmDriverPackages] = before["SYSTEM-"+vmDriverPackages]
			vmToolsStub(t, root, before, first)
			install := func(_ context.Context, _ string, _ string, _ bool, _ ...string) error {
				if tc.fail == "script" {
					return os.ErrPermission
				}

				t.Setenv("VM_PHASE", "after")
				return nil
			}

			err := disableVMwareTools(t.Context(), root, install)
			if tc.fail == "script" {
				require.ErrorIs(t, err, os.ErrPermission)
			} else {
				require.ErrorContains(t, err, "VMware driver package survived the VMware Tools cleanup: SYSTEM")
			}

			require.DirExists(t, tools)
			for _, pkg := range pkgs {
				require.NoDirExists(t, pkg)
			}

			// Retry: the merge happened only in the verification case; the cleanup completes either way.
			retryBefore := before
			if tc.fail == "verify" {
				retryBefore = first
			}

			// The retry plans from the registry it finds: all three fragments again after a failed script, only the
			// SYSTEM package that the first merge left after a failed verification.
			wantRetry := []string{
				"[-" + vmPnpFiles + `\%SystemRoot%/System32/drivers/vmci.sys]` + "\n[-" + vmPnpFiles + `\%SystemRoot%/System32/drivers/VM3D.dll]` + "\n",
				"[-" + vmDriverPackages + `\vmci.inf_amd64_aaa]` + "\n",
				"[-" + vmDriverPackages + `\pvscsi.inf_amd64_ccc]` + "\n[-" + vmDriverInfFiles + `\oem1.inf]` + "\n",
			}

			if tc.fail == "verify" {
				wantRetry[0] = ""
				wantRetry[2] = ""
			}

			require.NoError(t, os.Remove(filepath.Join(root, "calls")))
			vmToolsStub(t, root, retryBefore, after)
			require.NoError(t, disableVMwareTools(t.Context(), root, func(_ context.Context, _ string, _ string, _ bool, args ...string) error {
				require.Len(t, args, 3)
				for i, want := range wantRetry {
					data, err := os.ReadFile(args[i])
					require.NoError(t, err)
					require.Equal(t, want, string(data))
				}

				t.Setenv("VM_PHASE", "after")
				return nil
			}))
			require.NoDirExists(t, tools)
		})
	}
}
