package worker

import (
	"context"
	"errors"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// The hives in testdata/windows_vmtools/hives were saved with "reg save" on Windows Server 2025 from test keys. DRIVERS
// holds DriverDatabase\DriverPackages with five packages (vm3d and vmxnet3 with the VMware OemPath, pvscsi with
// another OemPath, the Microsoft inbox vmxnet3 and a Contoso package) and DriverInfFiles oem0, oem3, oem4, oem7 and
// vmxnet3.inf; SOFTWARE holds PnpLockdownFiles for vmmouse.sys, vm3dmp.sys and msmouse.sys; SYSTEM holds no driver
// database. These tests run the real hivexregedit on copies of them.

const (
	vmHiveRepository = "Windows/System32/DriverStore/FileRepository"
	vmHiveVM3D       = "vm3d.inf_amd64_7b9a389992ac46aa"
	vmHiveVMXNET3    = "vmxnet3.inf_amd64_0c693b5fb8fef9cc"
	vmHiveInbox      = "vmxnet3.inf_amd64_de19380e1b34c369"
	vmHivePVSCSI     = "pvscsi.inf_amd64_c686a6f84b113252"
	vmHiveOther      = "other.inf_amd64_2222222222222222"
	vmHiveMouse      = "vmmouse.inf_amd64_5d4c3b2a19087f6e"
)

// vmHiveINF returns a small synthetic driver INF file with one provider, one hardware ID and one optional service.
func vmHiveINF(provider string, id string, service string) string {
	text := "[Version]\r\nSignature = \"$Windows NT$\"\r\nClass = System\r\nProvider = %Who%\r\n\r\n" +
		"[Manufacturer]\r\n%Who% = Devices, NTamd64\r\n\r\n[Devices.NTamd64]\r\n%Name% = Setup, " + id + "\r\n"
	if service != "" {
		text += "\r\n[Setup.Services]\r\nAddService = " + service + ", 0x2, ServiceSection\r\n"
	}

	return text + "\r\n[Strings]\r\nWho = \"" + provider + "\"\r\nName = \"Test device\"\r\n"
}

// vmHiveGuest builds a Windows file system around copies of the test hives: VMware Tools, its driver source, the
// driver files, the driver store and the published INF copies. It returns the root and the hive directory.
func vmHiveGuest(t *testing.T) (string, string) {
	t.Helper()
	_, err := exec.LookPath("hivexregedit")
	require.NoError(t, err, "These tests need the real hivexregedit (Debian package libwin-hivex-perl)")

	root := t.TempDir()
	config := filepath.Join(root, "Windows/System32/config")
	require.NoError(t, os.MkdirAll(config, 0o700))
	for _, hive := range []string{"SOFTWARE", "SYSTEM", "DRIVERS"} {
		data, err := os.ReadFile(filepath.Join("testdata/windows_vmtools/hives", hive))
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(config, hive), data, 0o600))
	}

	vmware := vmHiveINF("VMware, Inc.", `PCI\VEN_15AD&DEV_0405`, "")
	for name, text := range map[string]string{
		"Program Files/VMware/VMware Tools/vmtoolsd.exe":                  "x",
		"Program Files/Common Files/VMware/Drivers/mouse/vmmouse.sys":     "x",
		"Program Files/Common Files/VMware/Drivers/video_wddm/vm3dmp.sys": "x",
		"Windows/System32/drivers/vmmouse.sys":                            "x",
		"Windows/System32/drivers/vm3dmp.sys":                             "x",
		"Windows/System32/drivers/msmouse.sys":                            "x",
		vmHiveRepository + "/" + vmHiveVM3D + "/vm3d.inf":                 vmware,
		vmHiveRepository + "/" + vmHiveVMXNET3 + "/VMXNET3.INF":           vmHiveINF("VMware, Inc.", `PCI\VEN_15AD&DEV_07B0`, "vmxnet3ndis6"),
		vmHiveRepository + "/" + vmHiveInbox + "/vmxnet3.inf":             vmHiveINF("Microsoft", `PCI\VEN_15AD&DEV_07B0`, "vmxnet3ndis6"),
		vmHiveRepository + "/" + vmHivePVSCSI + "/pvscsi.inf":             vmHiveINF("VMware, Inc.", `PCI\VEN_15AD&DEV_07C0`, "pvscsi"),
		vmHiveRepository + "/" + vmHiveOther + "/other.inf":               vmHiveINF("Contoso", `PCI\VEN_1234&DEV_0001`, ""),
		vmHiveRepository + "/" + vmHiveMouse + "/vmmouse.inf":             vmHiveINF("VMware, Inc.", `*PNP0F13`, "vmmouse"),
		vmHiveRepository + "/" + vmHiveMouse + ".ini":                     "x",
		"Windows/INF/oem0.inf":                                            vmHiveINF("Microsoft", `PRINTENUM\TestPrinter`, ""),
		"Windows/INF/oem0.PNF":                                            "x",
		"Windows/INF/oem1.inf":                                            vmHiveINF("VMware, Inc.", `*PNP0F13`, "vmmouse"),
		"Windows/INF/oem1.PNF":                                            "x",
		"Windows/INF/oem3.inf":                                            vmHiveINF("VMware, Inc.", `PCI\VEN_15AD&DEV_07B0`, "vmxnet3ndis6"),
		"Windows/INF/oem4.inf":                                            vmHiveINF("VMware, Inc.", `PCI\VEN_15AD&DEV_07C0`, "pvscsi"),
		"Windows/INF/oem7.inf":                                            vmware,
		"Windows/INF/oem7.pnf":                                            "x",
		"Windows/INF/oem9.inf":                                            vmHiveINF("Contoso", `PCI\VEN_1234&DEV_0001`, ""),
		"Windows/INF/machine.inf":                                         vmware,
	} {
		require.NoError(t, os.MkdirAll(filepath.Join(root, filepath.Dir(name)), 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(root, name), []byte(text), 0o600))
	}

	return root, config
}

// vmHiveMerge returns an install function that merges the fragments into the hives with the real hivexregedit, as the
// cleanup script does, except for the hives named in skip. Then it runs after, if set.
func vmHiveMerge(t *testing.T, config string, after func(), skip ...string) func(context.Context, string, string, bool, ...string) error {
	t.Helper()
	return vmHiveMergeFail(t, config, after, nil, skip...)
}

// vmHiveMergeFail is vmHiveMerge that returns failure at its end, as a script that fails after its first merges.
func vmHiveMergeFail(t *testing.T, config string, after func(), failure error, skip ...string) func(context.Context, string, string, bool, ...string) error {
	t.Helper()
	return func(ctx context.Context, _ string, _ string, _ bool, args ...string) error {
		require.Len(t, args, 3)
		for i, hive := range []string{"SOFTWARE", "SYSTEM", "DRIVERS"} {
			if args[i] == "" || slices.Contains(skip, hive) {
				continue
			}

			fragment, err := os.Open(args[i])
			require.NoError(t, err)
			cmd := exec.CommandContext(ctx, "hivexregedit", "--merge", "--prefix", `HKLM\`+hive, filepath.Join(config, hive))
			cmd.Stdin = fragment
			out, err := cmd.CombinedOutput()
			_ = fragment.Close()
			require.NoError(t, err, string(out))
		}

		if after != nil {
			after()
		}

		return failure
	}
}

// vmRemovalNames returns the names of planned removals, in order.
func vmRemovalNames(items []vmRemoval) []string {
	names := make([]string, 0, len(items))
	for _, item := range items {
		names = append(names, item.name)
	}

	return names
}

// vmHiveChildren returns the names of the direct children of key, read with the real hivexregedit.
func vmHiveChildren(t *testing.T, hive string, key string) []string {
	t.Helper()
	keys, err := readHiveExport(t.Context(), hive, key, 2, false)
	require.NoError(t, err)
	var names []string
	for _, key := range keys {
		if key.path != "" {
			names = append(names, key.path)
		}
	}

	return names
}

func TestVMHiveExportDepth(t *testing.T) {
	_, config := vmHiveGuest(t)
	drivers := filepath.Join(config, "DRIVERS")

	// --max-depth 1 holds only the named key, 2 adds its direct children, 3 their children (measured, #403).
	for depth, want := range map[int]int{1: 1, 2: 6, 3: 7} {
		keys, err := readHiveExport(t.Context(), drivers, vmDriverPackages, depth, false)
		require.NoError(t, err)
		require.Len(t, keys, want, "depth %d", depth)
	}

	require.Equal(t, 2, vmDriverChildrenDepth)
	require.ElementsMatch(t, []string{vmHiveVM3D, vmHiveVMXNET3, vmHiveInbox, vmHivePVSCSI, vmHiveOther}, vmHiveChildren(t, drivers, vmDriverPackages))
	require.Len(t, vmHiveChildren(t, filepath.Join(config, "SOFTWARE"), vmPnpFiles), 3)
}

func TestPlanVMDriversRealHives(t *testing.T) {
	root, config := vmHiveGuest(t)
	guest, err := os.OpenRoot(root)
	require.NoError(t, err)
	defer func() { _ = guest.Close() }()

	p, err := planVMDrivers(t.Context(), guest, config)
	require.NoError(t, err)

	// pvscsi has no VMware OemPath, and vmmouse no driver database record: their INF files make them VMware's.
	require.ElementsMatch(t, []string{vmHiveVM3D, vmHivePVSCSI, vmHiveVMXNET3}, p.driverKeys)
	require.ElementsMatch(t, []string{vmHiveMouse, vmHivePVSCSI, vmHiveVM3D, vmHiveVMXNET3}, slices.Collect(maps.Values(p.owned)))
	require.ElementsMatch(t, []string{vmHiveVM3D, vmHiveVMXNET3, vmHivePVSCSI, vmHiveMouse}, p.tags)
	require.ElementsMatch(t, []string{"oem3.inf", "oem4.inf", "oem7.inf"}, p.infKeys)
	require.Empty(t, p.systemKeys)
	require.Empty(t, p.systemInf)
	require.ElementsMatch(t, []string{`%SystemRoot%/System32/drivers/vmmouse.sys`, `%SystemRoot%/System32/drivers/vm3dmp.sys`}, p.pnpKeys)

	// Early: the VMware copies (every PNF file before every INF file), the driver files, the .ini files, then the
	// folders with a VMware OemPath record. Late: the folders that only their own INF identifies.
	repository := vmHiveRepository + "/"
	require.Equal(t, []string{
		"Windows/INF/oem1.PNF", "Windows/INF/oem7.pnf", "Windows/INF/oem1.inf", "Windows/INF/oem3.inf", "Windows/INF/oem4.inf", "Windows/INF/oem7.inf",
	}, vmRemovalNames(p.early)[:6])
	require.ElementsMatch(t, []string{
		"Windows/System32/drivers/vmmouse.sys", "Windows/System32/drivers/vm3dmp.sys",
		repository + vmHiveVM3D, repository + vmHiveVMXNET3, repository + vmHiveMouse + ".ini",
	}, vmRemovalNames(p.early)[6:])
	require.ElementsMatch(t, []string{repository + vmHivePVSCSI, repository + vmHiveMouse}, vmRemovalNames(p.late))

	// Every .ini file goes before the first folder.
	lastINI, firstFolder := -1, len(p.early)
	for i, item := range p.early {
		if strings.HasSuffix(item.name, ".ini") {
			lastINI = i
		}

		if item.info.IsDir() && i < firstFolder {
			firstFolder = i
		}
	}

	require.Less(t, lastINI, firstFolder)
	for _, item := range p.late {
		require.True(t, item.info.IsDir())
		require.NotEmpty(t, item.inf)
	}
}

func TestDisableVMwareToolsRealHives(t *testing.T) {
	root, config := vmHiveGuest(t)
	require.NoError(t, disableVMwareTools(t.Context(), root, vmHiveMerge(t, config, nil)))

	drivers := filepath.Join(config, "DRIVERS")
	require.ElementsMatch(t, []string{vmHiveInbox, vmHiveOther}, vmHiveChildren(t, drivers, vmDriverPackages))
	require.ElementsMatch(t, []string{"oem0.inf", "vmxnet3.inf"}, vmHiveChildren(t, drivers, vmDriverInfFiles))
	require.Equal(t, []string{`%SystemRoot%/System32/drivers/msmouse.sys`}, vmHiveChildren(t, filepath.Join(config, "SOFTWARE"), vmPnpFiles))

	// The driver database outside the two keys is out of scope and stays.
	require.Len(t, vmHiveChildren(t, drivers, `DriverDatabase\DeviceIds`), 1)

	for _, gone := range []string{
		"Program Files/VMware/VMware Tools",
		"Windows/System32/drivers/vmmouse.sys",
		"Windows/System32/drivers/vm3dmp.sys",
		vmHiveRepository + "/" + vmHiveVM3D,
		vmHiveRepository + "/" + vmHiveVMXNET3,
		vmHiveRepository + "/" + vmHivePVSCSI,
		vmHiveRepository + "/" + vmHiveMouse,
		vmHiveRepository + "/" + vmHiveMouse + ".ini",
		"Windows/INF/oem1.inf", "Windows/INF/oem1.PNF", "Windows/INF/oem3.inf", "Windows/INF/oem4.inf",
		"Windows/INF/oem7.inf", "Windows/INF/oem7.pnf",
	} {
		_, err := os.Lstat(filepath.Join(root, gone))
		require.ErrorIs(t, err, os.ErrNotExist, gone)
	}

	for _, kept := range []string{
		"Windows/System32/drivers/msmouse.sys",
		vmHiveRepository + "/" + vmHiveInbox + "/vmxnet3.inf",
		vmHiveRepository + "/" + vmHiveOther + "/other.inf",
		"Windows/INF/oem0.inf", "Windows/INF/oem0.PNF", "Windows/INF/oem9.inf", "Windows/INF/machine.inf",
	} {
		require.FileExists(t, filepath.Join(root, kept))
	}
}

func TestDisableVMwareToolsRealHivesRefused(t *testing.T) {
	write := func(t *testing.T, root string, name string, text string) {
		t.Helper()
		require.NoError(t, os.MkdirAll(filepath.Join(root, filepath.Dir(name)), 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(root, name), []byte(text), 0o600))
	}

	// Keep the original open so its replacement cannot reuse its inode.
	keepOpen := func(t *testing.T, path string) {
		t.Helper()
		old, err := os.Open(path)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, old.Close()) })
	}

	owned := vmHiveINF("VMware, Inc.", `*PNP0F13`, "vmmouse")
	for _, tc := range []struct {
		name    string
		setup   func(t *testing.T, root string)
		after   func(t *testing.T, root string)
		skip    string
		wantErr string
	}{
		{"DRIVERS not merged", nil, nil, "DRIVERS", `VMware driver package survived the VMware Tools cleanup: DRIVERS\DriverDatabase\DriverPackages\`},
		{"SOFTWARE not merged", nil, nil, "SOFTWARE", `Unexpected registry key after VMware Tools cleanup: SOFTWARE`},
		{"Driver store folder came back", nil, func(t *testing.T, root string) {
			t.Helper()
			write(t, root, vmHiveRepository+"/"+vmHiveVM3D+"/vm3d.inf", vmHiveINF("VMware, Inc.", `PCI\VEN_15AD&DEV_0405`, ""))
		}, "", "VMware driver file survived the VMware Tools cleanup: " + vmHiveRepository + "/" + vmHiveVM3D},
		{"Late driver store folder replaced", nil, func(t *testing.T, root string) {
			t.Helper()
			dir := filepath.Join(root, vmHiveRepository, vmHiveMouse)
			keepOpen(t, dir)
			require.NoError(t, os.RemoveAll(dir))
			write(t, root, vmHiveRepository+"/"+vmHiveMouse+"/vmmouse.inf", owned)
		}, "", "Refusing to remove \"" + vmHiveRepository + "/" + vmHiveMouse + "\": it changed after the VMware Tools cleanup was planned"},
		{"Identifying INF of a late folder removed", nil, func(t *testing.T, root string) {
			t.Helper()
			require.NoError(t, os.Remove(filepath.Join(root, vmHiveRepository, vmHiveMouse, "vmmouse.inf")))
		}, "", "Refusing to remove \"" + vmHiveRepository + "/" + vmHiveMouse + "\": its INF changed after the VMware Tools cleanup was planned"},
		{"Identifying INF of a late folder replaced", nil, func(t *testing.T, root string) {
			t.Helper()
			inf := filepath.Join(root, vmHiveRepository, vmHiveMouse, "vmmouse.inf")
			keepOpen(t, inf)
			require.NoError(t, os.Remove(inf))
			write(t, root, vmHiveRepository+"/"+vmHiveMouse+"/vmmouse.inf", owned)
		}, "", "Refusing to remove \"" + vmHiveRepository + "/" + vmHiveMouse + "\": its INF changed after the VMware Tools cleanup was planned"},
		{"Same package with another provider in the other hive", func(t *testing.T, root string) {
			t.Helper()
			// SYSTEM names vm3d too, without the VMware OemPath and with another provider: the VMware record in
			// DRIVERS alone (no INF in the folder) makes the package VMware's, so the other record is a conflict.
			require.NoError(t, os.Remove(filepath.Join(root, vmHiveRepository, vmHiveVM3D, "vm3d.inf")))
			reg := strings.Join([]string{
				"Windows Registry Editor Version 5.00", "",
				`[HKLM\SYSTEM\DriverDatabase]`, "", `[HKLM\SYSTEM\DriverDatabase\DriverPackages]`, "",
				`[HKLM\SYSTEM\DriverDatabase\DriverPackages\` + vmHiveVM3D + `]`, `"Provider"="Contoso"`, "",
			}, "\r\n")
			cmd := exec.CommandContext(t.Context(), "hivexregedit", "--merge", "--prefix", `HKLM\SYSTEM`, filepath.Join(root, "Windows/System32/config/SYSTEM"))
			cmd.Stdin = strings.NewReader(reg)
			out, err := cmd.CombinedOutput()
			require.NoError(t, err, string(out))
		}, nil, "", `SYSTEM\DriverDatabase\DriverPackages\` + vmHiveVM3D + ` names provider "Contoso"`},
		{"New VMware driver store folder", nil, func(t *testing.T, root string) {
			t.Helper()
			write(t, root, vmHiveRepository+"/vmusbmouse.inf_amd64_0123456789abcdef/vmusbmouse.inf", vmHiveINF("VMware, Inc.", `USB\VID_0E0F&PID_0003`, ""))
		}, "", "VMware driver store folder survived the VMware Tools cleanup: vmusbmouse.inf_amd64_0123456789abcdef"},
		{"PNF file came back in another case", nil, func(t *testing.T, root string) {
			t.Helper()
			write(t, root, "Windows/INF/OEM7.PNF", "x")
		}, "", "VMware driver file survived the VMware Tools cleanup: Windows/INF/OEM7.PNF"},
		{"New VMware published INF", nil, func(t *testing.T, root string) {
			t.Helper()
			write(t, root, "Windows/INF/oem12.inf", owned)
		}, "", "VMware published INF survived the VMware Tools cleanup: Windows/INF/oem12.inf"},
		{"DRIVERS hive vanished", nil, func(t *testing.T, root string) {
			t.Helper()
			require.NoError(t, os.Remove(filepath.Join(root, "Windows/System32/config/DRIVERS")))
		}, "", "The DRIVERS hive is no longer a regular file"},
		{"Published VMware INF of another package", func(t *testing.T, root string) {
			t.Helper()
			write(t, root, "Windows/INF/oem0.inf", owned)
		}, nil, "", `Refusing the VMware driver cleanup: Windows\INF\oem0.inf is a VMware INF`},
		{"Microsoft INF in a package with the VMware OemPath", func(t *testing.T, root string) {
			t.Helper()
			write(t, root, vmHiveRepository+"/"+vmHiveVMXNET3+"/VMXNET3.INF", vmHiveINF("Microsoft", `PCI\VEN_15AD&DEV_07B0`, ""))
		}, nil, "", `the INF of the driver store folder ` + vmHiveVMXNET3 + ` names provider "Microsoft"`},
		{"VMware INF in a Microsoft package", func(t *testing.T, root string) {
			t.Helper()
			write(t, root, vmHiveRepository+"/"+vmHiveInbox+"/vmxnet3.inf", vmHiveINF("VMware, Inc.", `PCI\VEN_15AD&DEV_07B0`, ""))
		}, nil, "", `names provider "Microsoft"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root, config := vmHiveGuest(t)
			if tc.setup != nil {
				tc.setup(t, root)
			}

			var after func()
			if tc.after != nil {
				after = func() { tc.after(t, root) }
			}

			var skip []string
			if tc.skip != "" {
				skip = append(skip, tc.skip)
			}

			err := disableVMwareTools(t.Context(), root, vmHiveMerge(t, config, after, skip...))
			require.ErrorContains(t, err, tc.wantErr)

			// A refused or failed cleanup keeps the VMware Tools directory for the retry.
			require.DirExists(t, filepath.Join(root, "Program Files/VMware/VMware Tools"))

			// A refusal at planning or a failed registry verification also keeps every late folder.
			if !slices.Contains([]string{
				"Driver store folder came back", "PNF file came back in another case", "Late driver store folder replaced", "Identifying INF of a late folder removed",
				"Identifying INF of a late folder replaced", "New VMware driver store folder", "New VMware published INF",
			}, tc.name) {
				require.FileExists(t, filepath.Join(root, vmHiveRepository, vmHivePVSCSI, "pvscsi.inf"))
			}
		})
	}
}

func TestVMDriverAuditEmptySelection(t *testing.T) {
	// A plan that selected nothing cannot pass while VMware driver packages exist: the audit reads the hives itself.
	root, config := vmHiveGuest(t)
	guest, err := os.OpenRoot(root)
	require.NoError(t, err)
	defer func() { _ = guest.Close() }()

	err = vmDriverPlan{}.auditRegistry(t.Context(), guest, config)
	require.ErrorContains(t, err, `VMware driver package survived the VMware Tools cleanup: DRIVERS\DriverDatabase\DriverPackages\vm3d.inf_amd64_7b9a389992ac46aa`)
}

func TestPlanVMPackagesOddEntries(t *testing.T) {
	// A directory with the name of a package's .ini file and a regular file with the name of a package folder stay.
	root, config := vmHiveGuest(t)
	require.NoError(t, os.MkdirAll(filepath.Join(root, vmHiveRepository, vmHiveVM3D+".ini", "keep"), 0o700))
	require.NoError(t, os.RemoveAll(filepath.Join(root, vmHiveRepository, vmHiveVMXNET3)))
	require.NoError(t, os.WriteFile(filepath.Join(root, vmHiveRepository, vmHiveVMXNET3), []byte("keep"), 0o600))

	// Two .ini spellings of one package stay, and its unique folder still goes. A directory with the name of a PNF file
	// stays, and the published INF still goes.
	require.NoError(t, os.WriteFile(filepath.Join(root, vmHiveRepository, vmHiveMouse+".INI"), []byte("x"), 0o600))
	require.NoError(t, os.MkdirAll(filepath.Join(root, "Windows/INF/oem4.PNF/keep"), 0o700))
	require.NoError(t, disableVMwareTools(t.Context(), root, vmHiveMerge(t, config, nil)))
	require.DirExists(t, filepath.Join(root, vmHiveRepository, vmHiveVM3D+".ini", "keep"))
	require.FileExists(t, filepath.Join(root, vmHiveRepository, vmHiveVMXNET3))
	require.NoDirExists(t, filepath.Join(root, vmHiveRepository, vmHiveVM3D))
	require.FileExists(t, filepath.Join(root, vmHiveRepository, vmHiveMouse+".ini"))
	require.FileExists(t, filepath.Join(root, vmHiveRepository, vmHiveMouse+".INI"))
	require.NoDirExists(t, filepath.Join(root, vmHiveRepository, vmHiveMouse))
	require.DirExists(t, filepath.Join(root, "Windows/INF/oem4.PNF/keep"))
	require.NoFileExists(t, filepath.Join(root, "Windows/INF/oem4.inf"))
}

func TestDisableVMwareToolsInboxInOneHive(t *testing.T) {
	// An inbox record of vm3d in SYSTEM keeps the package in both hives: the VMware record in DRIVERS and the folder stay.
	root, config := vmHiveGuest(t)
	reg := strings.Join([]string{
		"Windows Registry Editor Version 5.00", "",
		`[HKLM\SYSTEM\DriverDatabase]`, "", `[HKLM\SYSTEM\DriverDatabase\DriverPackages]`, "",
		`[HKLM\SYSTEM\DriverDatabase\DriverPackages\` + vmHiveVM3D + `]`, `@="vm3d.inf"`, `"Provider"="VMware, Inc."`, "",
	}, "\r\n")
	cmd := exec.CommandContext(t.Context(), "hivexregedit", "--merge", "--prefix", `HKLM\SYSTEM`, filepath.Join(config, "SYSTEM"))
	cmd.Stdin = strings.NewReader(reg)
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, string(out))

	// Without its published copy, which would map a VMware INF to the kept package and stop the cleanup.
	require.NoError(t, os.Remove(filepath.Join(root, "Windows/INF/oem7.inf")))
	require.NoError(t, os.Remove(filepath.Join(root, "Windows/INF/oem7.pnf")))
	require.NoError(t, disableVMwareTools(t.Context(), root, vmHiveMerge(t, config, nil)))
	require.Contains(t, vmHiveChildren(t, filepath.Join(config, "DRIVERS"), vmDriverPackages), vmHiveVM3D)
	require.Equal(t, []string{vmHiveVM3D}, vmHiveChildren(t, filepath.Join(config, "SYSTEM"), vmDriverPackages))
	require.FileExists(t, filepath.Join(root, vmHiveRepository, vmHiveVM3D, "vm3d.inf"))
}

func TestVMDriverAuditKeepsUnclearINF(t *testing.T) {
	// An INF file that cannot be classified keeps its folder, and the cleanup still succeeds.
	root, config := vmHiveGuest(t)
	unclear := vmHiveRepository + "/vmusbmouse.inf_amd64_0123456789abcdef/vmusbmouse.inf"
	require.NoError(t, os.MkdirAll(filepath.Join(root, filepath.Dir(unclear)), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(root, unclear), []byte(strings.Repeat(vmHiveINF("VMware, Inc.", `USB\VID_0E0F&PID_0003`, ""), 2)), 0o600))
	require.NoError(t, disableVMwareTools(t.Context(), root, vmHiveMerge(t, config, nil)))
	require.FileExists(t, filepath.Join(root, unclear))
}

func TestInventoryVMINFs(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()
	owned := vmHiveINF("VMware, Inc.", `*PNP0F13`, "vmmouse")
	for name, text := range map[string]string{
		vmHiveRepository + "/vmmouse.inf_amd64_1111111111111111/vmmouse.inf": owned,
		vmHiveRepository + "/vmusb.inf_amd64_2222222222222222/vmusb.inf":     owned,
		vmHiveRepository + "/vmusb.inf_amd64_2222222222222222/VMUSB.INF":     owned,
		vmHiveRepository + "/file.inf_amd64_4444444444444444":                owned,
		vmHiveRepository + "/ms.inf_amd64_7777777777777777/ms.inf":           vmHiveINF("Microsoft", `PCI\VEN_15AD&DEV_07B0`, ""),
		vmHiveRepository + "/vmx.inf_amd64_8888888888888888/vmx.inf":         vmHiveINF("VMware, Inc.", `ROOT\TESTDEVICE`, ""),
		"Windows/INF/oem1.inf": owned,
		"Windows/INF/oem1.pnf": "x",
		"Windows/INF/OEM1.PNF": "x",
		"Windows/INF/oem2.inf": owned,
		vmHiveRepository + "/dup.inf_amd64_9999999999999999/dup.inf": owned,
		vmHiveRepository + "/DUP.INF_amd64_9999999999999999/dup.inf": owned,
	} {
		require.NoError(t, os.MkdirAll(filepath.Join(root, filepath.Dir(name)), 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(root, name), []byte(text), 0o600))
	}

	// Links are never followed: a linked folder is no folder, a linked INF or copy is no regular file.
	require.NoError(t, os.WriteFile(filepath.Join(outside, "vmmouse.inf"), []byte(owned), 0o600))
	require.NoError(t, os.Symlink(outside, filepath.Join(root, vmHiveRepository, "link.inf_amd64_3333333333333333")))
	require.NoError(t, os.MkdirAll(filepath.Join(root, vmHiveRepository, "linked.inf_amd64_6666666666666666"), 0o700))
	require.NoError(t, os.Symlink(filepath.Join(outside, "vmmouse.inf"), filepath.Join(root, vmHiveRepository, "linked.inf_amd64_6666666666666666/linked.inf")))
	require.NoError(t, os.Symlink(filepath.Join(outside, "vmmouse.inf"), filepath.Join(root, "Windows/INF/oem3.inf")))
	require.NoError(t, os.MkdirAll(filepath.Join(root, vmHiveRepository, "noinf.inf_amd64_5555555555555555"), 0o700))

	guest, err := os.OpenRoot(root)
	require.NoError(t, err)
	defer func() { _ = guest.Close() }()

	// An unclear folder stays (two INF names, a linked INF, two folders that differ only in case); a copy with two PNF
	// names still goes, without its PNF files; the pass goes on.
	inventory, err := inventoryVMINFs(guest, true)
	require.NoError(t, err)
	require.Equal(t, vmHiveRepository, inventory.repository)
	require.Equal(t, map[string]string{hiveNameKey("vmmouse.inf_amd64_1111111111111111"): "vmmouse.inf_amd64_1111111111111111"}, inventory.owned)
	require.Equal(t, map[string]string{hiveNameKey("ms.inf_amd64_7777777777777777"): "Microsoft"}, inventory.foreign)
	require.Equal(t, []string{"Windows/INF/oem1.inf", "Windows/INF/oem2.inf"}, vmRemovalNames(inventory.copies))
	require.Equal(t, map[string]bool{hiveNameKey("dup.inf_amd64_9999999999999999"): true}, inventory.held)

	// The read budget stops the pass.
	budget := vmINFBudget
	vmINFBudget = 100
	t.Cleanup(func() { vmINFBudget = budget })
	_, err = inventoryVMINFs(guest, false)
	require.ErrorContains(t, err, "The INF files of the driver store exceed the read budget")
}

func TestVMDriverPackagesOfAlias(t *testing.T) {
	// A record name that is no plain driver store folder name but folds to a selected package (U+017F folds to "s")
	// stops the cleanup: it would survive the removal of the package it names.
	selectable := map[string]bool{hiveNameKey(vmHiveMouse): true}
	alias := "vmmou" + string(rune(0x17f)) + "e.inf_amd64_5d4c3b2a19087f6e"
	require.Equal(t, hiveNameKey(vmHiveMouse), hiveNameKey(alias))
	_, err := vmDriverPackagesOf("SYSTEM", []hiveKey{{path: ""}, {path: alias}}, selectable, nil)
	require.ErrorContains(t, err, "aliases a selected package with an invalid name")

	// An invalid name that names no selected package stays.
	tags, err := vmDriverPackagesOf("SYSTEM", []hiveKey{{path: "../../tmp"}}, selectable, nil)
	require.NoError(t, err)
	require.Empty(t, tags)
}

func TestVMDriverAuditConfirmsEmptyExport(t *testing.T) {
	// A tool that returns only the key at depth 2 but children at depth 3 does not make a populated key look empty.
	bin := t.TempDir()
	script := "#!/bin/sh\nprintf 'Windows Registry Editor Version 5.00\\n\\n[%s\\\\%s]\\n\\n' \"$3\" \"$7\"\n" +
		"[ \"$5\" = 3 ] && printf '[%s\\\\%s\\\\child]\\n\\n' \"$3\" \"$7\"\nexit 0\n"
	require.NoError(t, os.WriteFile(filepath.Join(bin, "hivexregedit"), []byte(script), 0o700))
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))

	keys, err := readHiveExport(t.Context(), "DRIVERS", vmDriverPackages, 3, false)
	require.NoError(t, err)
	require.Len(t, keys, 2)

	_, err = auditChildren(t.Context(), "DRIVERS", vmDriverPackages)
	require.ErrorContains(t, err, "returned only its key at depth 2 but children at depth 3")
}

// Packages of the SYSTEM driver database of the split-hive tests: the real source keeps the boot-relevant packages
// there (measured on a Windows Server 2025 source, #403), DRIVERS has the others, and no package is in both.
const (
	vmSplitMouse = "vmmouse.inf_amd64_4dc056a5c9628d49"
	vmSplitVMCI  = "vmci.inf_amd64_faf39406c404b481"
	vmSplitInbox = "pvscsii.inf_amd64_9aaa769bfa6923b1"
)

// vmHiveSplit merges a SYSTEM driver database into the test SYSTEM hive with the real hivexregedit: a package with the
// VMware OemPath (vmmouse), a Broadcom package that Windows Update installed (vmci, no OemPath marker), a Windows inbox
// package with the VMware provider (pvscsii), and their INF records. It adds their driver store folders, with a
// readable inbox INF that meets the VMware rule, and the published copies oem1.inf (vmci) and oem6.inf (vmmouse).
func vmHiveSplit(t *testing.T, root string, config string) {
	t.Helper()
	packages := `HKLM\SYSTEM\DriverDatabase\DriverPackages\`
	infFiles := `HKLM\SYSTEM\DriverDatabase\DriverInfFiles\`
	reg := strings.Join([]string{
		"Windows Registry Editor Version 5.00", "",
		`[HKLM\SYSTEM\DriverDatabase]`, "",
		`[HKLM\SYSTEM\DriverDatabase\DriverPackages]`, "",
		"[" + packages + vmSplitMouse + "]", `@="oem6.inf"`, `"OemPath"="C:\\Program Files\\Common Files\\VMware\\Drivers\\mouse\\Win8"`, `"Provider"="VMware, Inc."`, "",
		"[" + packages + vmSplitVMCI + "]", `@="oem1.inf"`, `"OemPath"="C:\\WINDOWS\\SoftwareDistribution\\Download\\Install"`, `"Provider"="Broadcom Inc."`, "",
		"[" + packages + vmSplitInbox + "]", `@="pvscsii.inf"`, `"Provider"="VMware, Inc."`, "",
		`[HKLM\SYSTEM\DriverDatabase\DriverInfFiles]`, "",
		"[" + infFiles + "oem1.inf]", `"Active"="` + vmSplitVMCI + `"`, "",
		"[" + infFiles + "oem6.inf]", `"Active"="` + vmSplitMouse + `"`, "",
		"[" + infFiles + "pvscsii.inf]", `"Active"="` + vmSplitInbox + `"`, "",
	}, "\r\n")
	cmd := exec.CommandContext(t.Context(), "hivexregedit", "--merge", "--prefix", `HKLM\SYSTEM`, filepath.Join(config, "SYSTEM"))
	cmd.Stdin = strings.NewReader(reg)
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, string(out))

	vmci := vmHiveINF("Broadcom Inc.", `PCI\VEN_15AD&DEV_0740`, "vmci")
	mouse := vmHiveINF("VMware, Inc.", `*PNP0F13`, "vmmouse")
	for name, text := range map[string]string{
		vmHiveRepository + "/" + vmSplitVMCI + "/vmci.inf":     vmci,
		vmHiveRepository + "/" + vmSplitMouse + "/vmmouse.inf": mouse,
		vmHiveRepository + "/" + vmSplitInbox + "/pvscsii.inf": vmHiveINF("VMware, Inc.", `PCI\VEN_15AD&DEV_07C0`, "pvscsi"),
		"Windows/INF/oem1.inf":                                 vmci,
		"Windows/INF/oem6.inf":                                 mouse,
		"Windows/INF/pvscsii.inf":                              vmHiveINF("VMware, Inc.", `PCI\VEN_15AD&DEV_07C0`, "pvscsi"),
	} {
		require.NoError(t, os.MkdirAll(filepath.Join(root, filepath.Dir(name)), 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(root, name), []byte(text), 0o600))
	}
}

func TestDisableVMwareToolsSplitHives(t *testing.T) {
	for _, tc := range []struct {
		name  string
		retry bool
	}{
		{"One run", false},
		{"Retry after a failed SYSTEM merge", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root, config := vmHiveGuest(t)
			vmHiveSplit(t, root, config)
			system := filepath.Join(config, "SYSTEM")
			require.ElementsMatch(t, []string{vmSplitMouse, vmSplitVMCI, vmSplitInbox}, vmHiveChildren(t, system, vmDriverPackages))

			if tc.retry {
				// The script fails after the other merges: the SYSTEM records stay, and so does every folder that only
				// its own INF identifies, so that the retry finds vmci again.
				failure := errors.New("merge failed")
				err := disableVMwareTools(t.Context(), root, vmHiveMergeFail(t, config, nil, failure, "SYSTEM", "DRIVERS"))
				require.ErrorIs(t, err, failure)
				require.ElementsMatch(t, []string{vmSplitMouse, vmSplitVMCI, vmSplitInbox}, vmHiveChildren(t, system, vmDriverPackages))
				require.FileExists(t, filepath.Join(root, vmHiveRepository, vmSplitVMCI, "vmci.inf"))
				require.NoDirExists(t, filepath.Join(root, vmHiveRepository, vmSplitMouse))
				require.NoFileExists(t, filepath.Join(root, "Windows/INF/oem1.inf"))
			}

			require.NoError(t, disableVMwareTools(t.Context(), root, vmHiveMerge(t, config, nil)))

			// The inbox package, its record and its folder stay, although its INF meets the VMware rule.
			require.Equal(t, []string{vmSplitInbox}, vmHiveChildren(t, system, vmDriverPackages))
			require.Equal(t, []string{"pvscsii.inf"}, vmHiveChildren(t, system, vmDriverInfFiles))
			require.FileExists(t, filepath.Join(root, vmHiveRepository, vmSplitInbox, "pvscsii.inf"))
			require.FileExists(t, filepath.Join(root, "Windows/INF/pvscsii.inf"))
			for _, gone := range []string{
				vmHiveRepository + "/" + vmSplitVMCI, vmHiveRepository + "/" + vmSplitMouse, "Windows/INF/oem1.inf", "Windows/INF/oem6.inf",
			} {
				_, err := os.Lstat(filepath.Join(root, gone))
				require.ErrorIs(t, err, os.ErrNotExist, gone)
			}

			drivers := filepath.Join(config, "DRIVERS")
			require.ElementsMatch(t, []string{vmHiveInbox, vmHiveOther}, vmHiveChildren(t, drivers, vmDriverPackages))
			require.ElementsMatch(t, []string{"oem0.inf", "vmxnet3.inf"}, vmHiveChildren(t, drivers, vmDriverInfFiles))
		})
	}
}

func TestDisableVMwareToolsSplitHivesRecordSurvived(t *testing.T) {
	// A SYSTEM INF record of a removed package that is still there after the merge stops the cleanup before the late
	// removal, so the folder that identifies vmci stays for the retry.
	root, config := vmHiveGuest(t)
	vmHiveSplit(t, root, config)
	restore := func() {
		reg := strings.Join([]string{
			"Windows Registry Editor Version 5.00", "",
			`[HKLM\SYSTEM\DriverDatabase\DriverInfFiles\oem1.inf]`, `"Active"="` + vmSplitVMCI + `"`, "",
		}, "\r\n")
		cmd := exec.CommandContext(t.Context(), "hivexregedit", "--merge", "--prefix", `HKLM\SYSTEM`, filepath.Join(config, "SYSTEM"))
		cmd.Stdin = strings.NewReader(reg)
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, string(out))
	}

	err := disableVMwareTools(t.Context(), root, vmHiveMerge(t, config, restore))
	require.ErrorContains(t, err, `Driver record of a removed VMware package survived: SYSTEM\DriverDatabase\DriverInfFiles\oem1.inf`)
	require.FileExists(t, filepath.Join(root, vmHiveRepository, vmSplitVMCI, "vmci.inf"))
}
