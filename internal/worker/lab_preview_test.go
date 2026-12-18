//go:build labtest

package worker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lxc/distrobuilder/v3/shared"
	"github.com/lxc/distrobuilder/v3/windows"
	"github.com/lxc/incus/v7/shared/osinfo"
	"golang.org/x/sys/unix"

	"github.com/FuturFusion/migration-manager/internal/logger"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// TestLabPreview runs one operation selected by lab/run.sh in a disposable VM.
func TestLabPreview(t *testing.T) {
	step := os.Getenv("MM_LAB_STEP")
	if step == "" {
		t.Skip("lab only: see internal/worker/lab/README.md")
	}

	if os.Geteuid() != 0 || os.Getenv("MM_LAB") != "1" {
		t.Fatal("Lab operations require root and MM_LAB=1")
	}

	instance := api.Instance{}
	instance.LegacyBoot = os.Getenv("MM_LAB_LAYOUT") != "efi"
	for _, source := range strings.Split(os.Getenv("MM_LAB_SOURCES"), ",") {
		instance.Disks = append(instance.Disks, api.InstancePropertiesDisk{Name: source, Supported: true})
	}

	ctx := context.Background()
	disks, err := ImportedDisks(ctx, instance)
	if err != nil {
		t.Fatal(err)
	}

	inventory := strings.Join(disks, " ")
	if step == "disks" {
		t.Logf("LAB-DISKS %s", inventory)
		return
	}

	if inventory != os.Getenv("MM_LAB_DISKS") {
		t.Fatalf("Changed disk inventory: %s", inventory)
	}

	scope := PostImportScope{Mode: PostImportClonesOnly, Disks: disks}
	switch step {
	case "protect":
		err = ProtectImportedDisks(ctx, disks)
	case "reject-config":
		err = ProtectImportedDisks(ctx, disks)
		if err == nil || !strings.Contains(err.Error(), "LVM autoactivation is not disabled") {
			t.Fatalf("Expected an LVM configuration refusal, got %v", err)
		}

		err = nil
	case "interrupt":
		err = ProtectImportedDisks(ctx, disks)
		if err == nil {
			err = unix.Kill(os.Getpid(), unix.SIGKILL)
		}

	case "check":
		_, err = scope.check()
	case "writable":
		err = SetImportedDisksWritable(disks)
	case "readonly-lv":
		_, err = scope.check()
		if err != nil {
			t.Fatal(err)
		}

		lvs, _, _, admitted, scanErr := scanAdmitted(ctx, scope)
		if scanErr != nil {
			t.Fatal(scanErr)
		}

		names, scanErr := admitted.activeNames(lvs)
		if scanErr != nil {
			t.Fatal(scanErr)
		}

		t.Cleanup(func() {
			deactivateErr := DeactivateVG(ctx, names)
			if deactivateErr != nil {
				t.Error(deactivateErr)
			}
		})

		err = activateDiscoveryVGs(ctx, names, scope)
		if err != nil {
			t.Fatal(err)
		}

		f, writeErr := os.OpenFile("/dev/gvg/var", os.O_WRONLY, 0)
		if writeErr == nil {
			_, writeErr = f.WriteAt([]byte("MM-LAB-WRITE"), 40960)
			closeErr := f.Close()
			if closeErr != nil {
				t.Fatal(closeErr)
			}
		}

		if !errors.Is(writeErr, unix.EPERM) {
			t.Fatalf("Expected EPERM on the original LV, got %v", writeErr)
		}

	case "linux", "linux-final", "writable-lv", "refuse":
		if step == "linux-final" {
			scope.Mode = PostImportWritesOriginals
		}

		err = LinuxDoPostMigrationConfig(ctx, instance, osinfo.DebianLinux, "13", nil, scope)
		if step == "refuse" {
			want := os.Getenv("MM_LAB_EXPECT")
			if want == "" || err == nil || !strings.Contains(err.Error(), want) || errors.Is(err, ErrOriginalsUnprotected) {
				t.Fatalf("Expected a refusal with %q, got %v", want, err)
			}

			t.Logf("LAB-REFUSED %v", err)
			err = nil
		}

		if step == "writable-lv" {
			if !errors.Is(err, ErrOriginalsUnprotected) || !strings.Contains(err.Error(), "Writable device") {
				t.Fatalf("Expected writable-holder integrity failure, got %v", err)
			}

			err = nil
		}

	case "windows-locked":
		code, mapErr := osinfo.MapWindowsVersionToAbbrev(os.Getenv("MM_LAB_WINDOWS_VERSION"))
		if mapErr != nil {
			t.Fatal(mapErr)
		}

		_, _, _, _, _, refusal := DetermineWindowsPartitions(ctx, code)
		if refusal == nil || !strings.Contains(refusal.Error(), "BitLocker without a clear key detected") {
			t.Fatalf("Unexpected discovery result: %v", refusal)
		}

		t.Logf("LAB-REFUSED %v", refusal)
	case "windows-clone":
		err = labWindowsClones(ctx, scope)
	case "windows", "windows-final":
		if step == "windows-final" {
			scope.Mode = PostImportWritesOriginals
		}

		iso := os.Getenv("MM_LAB_DRIVERS_ISO")
		if iso == "" {
			t.Fatal("Missing Windows driver ISO")
		}

		agent := &api.IncusAgentConfig{Features: &api.IncusAgentFeatures{State: true}}
		err = WindowsInjectDrivers(ctx, os.Getenv("MM_LAB_WINDOWS_VERSION"), "x86_64", iso, agent, scope)
	default:
		t.Fatalf("Unknown lab step %q", step)
	}

	if err != nil {
		t.Fatalf("LAB-RESULT %s: unprotected=%v err=%v", step, errors.Is(err, ErrOriginalsUnprotected), err)
	}

	t.Logf("LAB-OK %s", step)
}

func labWindowsClones(ctx context.Context, scope PostImportScope) (err error) {
	_, err = scope.check()
	if err != nil {
		return err
	}

	err = cleanupClones(ctx)
	if err != nil {
		return err
	}

	defer finishCloneCleanup(ctx, &err)
	defer scope.finish(&err)

	code, err := osinfo.MapWindowsVersionToAbbrev(os.Getenv("MM_LAB_WINDOWS_VERSION"))
	if err != nil {
		return err
	}

	parent, main, recoveryParent, recovery, exists, err := DetermineWindowsPartitions(ctx, code)
	if err != nil {
		return err
	}

	if !exists && os.Getenv("MM_LAB_RECOVERY") == "yes" {
		return errors.New("Missing expected recovery partition")
	}

	if exists && os.Getenv("MM_LAB_RECOVERY") == "no" {
		return errors.New("Unexpected recovery partition")
	}

	mappings, err := setupDiskClone(ctx, map[string]mountInfo{
		main: {Parent: parent, Path: main, Type: PARTITION_TYPE_PLAIN, Root: true},
	})
	if err != nil {
		return err
	}

	resolve := func(parent, part string) (string, error) {
		clone := mappings[""][parent]
		if clone == "" {
			return "", errors.New("Missing Windows lab clone mapping")
		}

		return windowsClonePartition(ctx, part, clone)
	}

	main, err = resolve(parent, main)
	if err != nil {
		return err
	}

	if exists {
		recovery, err = resolve(recoveryParent, recovery)
		if err != nil {
			return err
		}
	}

	ops := liveWindowsMountOps()
	control := os.Getenv("MM_LAB_CONTROL")
	switch control {
	case "wof", "wim", "wim-link", "wim-cancel":
		return ops.withMounts(ctx, os.Getenv("MM_LAB_DRIVERS_ISO"), main, recovery, func() error {
			if control == "wof" {
				return labWOF(ctx, code)
			}

			if !exists {
				return errors.New("Missing WinRE")
			}

			return labWinRE(ctx, code, control)
		})
	}

	return ops.withVolumes(ctx, main, recovery, func() error {
		if control == "agent-dir" || control == "agent-file" || control == "main-link" || control == "recovery-link" {
			return labWindowsLink(control, exists)
		}

		err := os.WriteFile(filepath.Join(windowsMainMountPath, "mm-lab-write"), []byte("clone write"), 0o600)
		if err != nil || !exists {
			return err
		}

		return os.WriteFile(filepath.Join(windowsRecoveryMountPath, "mm-lab-write"), []byte("clone write"), 0o600)
	})
}

func labWindowsLink(control string, recovery bool) error {
	root := windowsMainMountPath
	if control == "recovery-link" {
		if !recovery {
			return errors.New("Missing recovery volume")
		}

		root = windowsRecoveryMountPath
	}

	dir := root
	if control == "agent-dir" || control == "agent-file" {
		dir = filepath.Join(root, "Program Files")
	}

	link := filepath.Join(dir, "lab-link")
	switch control {
	case "agent-dir":
		link = filepath.Join(dir, "Incus-Agent")
	case "agent-file":
		dir = filepath.Join(dir, "Incus-Agent")
		err := os.Mkdir(dir, 0o755)
		if err != nil {
			return err
		}

		link = filepath.Join(dir, "incus-agent.yml")
	}

	dst, err := os.MkdirTemp(dir, "lab-")
	if err != nil {
		return err
	}

	file := filepath.Join(dst, "incus-agent.yml")
	err = os.WriteFile(file, []byte("original"), 0o600)
	if err != nil {
		return err
	}

	rel := filepath.Join(filepath.Base(dst), "incus-agent.yml")
	if control == "agent-dir" {
		rel = filepath.Base(dst)
	}

	err = os.Symlink(rel, link)
	if err != nil {
		return err
	}

	if control == "agent-dir" || control == "agent-file" {
		err = configureWindowsAgent(root, &api.IncusAgentConfig{Features: &api.IncusAgentFeatures{State: true}})
	} else {
		err = os.WriteFile(link, []byte("changed"), 0o600)
	}

	data, readErr := os.ReadFile(file)
	if err == nil || readErr != nil || string(data) != "original" {
		return fmt.Errorf("Link control failed: write=%v read=%v", err, readErr)
	}

	fmt.Printf("LAB-REFUSED %s %v\n", control, err)
	return nil
}

// On a disposable clone, move a genuine WOF entry to an absent, required INF destination.
func labWOF(ctx context.Context, code string) error {
	dir, err := shared.FindFirstMatch(windowsMainMountPath, "windows", "inf")
	if err != nil {
		return err
	}

	inf, err := shared.FindFirstMatch(driversMountPath, "vioscsi", code, "amd64", "*.inf")
	if err != nil {
		return err
	}

	const tag = "unsupported reparse tag 0x80000017"
	dst := filepath.Join(dir, "oem-"+filepath.Base(inf))
	junk := filepath.Join(dir, tag)
	for _, name := range []string{dst, junk} {
		_, err = os.Lstat(name)
		if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("Expected absent %q, got %v", name, err)
		}
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}

	for _, entry := range entries {
		src := filepath.Join(dir, entry.Name())
		value, err := os.Readlink(src)
		if err != nil || value != tag {
			continue
		}

		err = os.Rename(src, dst)
		if err != nil {
			return err
		}

		_, refusal := injectDriversHelper(ctx, code, "amd64", false)
		after, readErr := os.Readlink(dst)
		_, junkErr := os.Lstat(junk)
		if !errors.Is(refusal, unix.ELOOP) || !strings.Contains(refusal.Error(), dst) || readErr != nil || after != tag || !errors.Is(junkErr, os.ErrNotExist) {
			return fmt.Errorf("WOF control failed: injection=%v link=%q read=%v neighbor=%v", refusal, after, readErr, junkErr)
		}

		fmt.Printf("LAB-REFUSED wof %v\n", refusal)
		return nil
	}

	return errors.New("No WOF fixture entry")
}

func labWinRE(ctx context.Context, code, control string) error {
	ctx, cancel := context.WithTimeout(ctx, windowsInjectTimeout)
	defer cancel()

	cache := "/tmp/inject-drivers"
	err := os.MkdirAll(cache, 0o700)
	if err != nil {
		return err
	}

	wim, err := shared.FindFirstMatch(windowsRecoveryMountPath, "Recovery/WindowsRE", "winre.wim")
	if err != nil {
		return err
	}

	repack := windows.NewRepackUtil(cache, ctx, logger.SlogBackedLogrus())
	info, err := repack.GetWimInfo(wim)
	if err != nil {
		return err
	}

	repack.SetWindowsVersionArchitecture(code, "amd64")
	ops := wimOps{windowsCommands: liveWindowsCommands(), inject: repack.InjectDrivers}
	var refusal error
	if control != "wim" {
		ops.inject = func(path, drivers string) error {
			if control == "wim-cancel" {
				cancel()
				refusal = ctx.Err()
				return refusal
			}

			link := filepath.Join(path, "Windows", "INF")
			value, err := os.Readlink(link)
			if err != nil {
				return err
			}

			fmt.Printf("LAB-WIM-LINK %s -> %s\n", link, value)
			refusal = repack.InjectDrivers(path, drivers)
			entries, readErr := os.ReadDir(filepath.Join(path, "Windows", "mm-lab-target"))
			if readErr != nil || len(entries) != 0 {
				refusal = nil
				return fmt.Errorf("Unexpected link destination state: %v %v", entries, readErr)
			}

			if refusal == nil || !strings.Contains(refusal.Error(), link) {
				refusal = nil
				return errors.New("Expected injection refusal at Windows/INF")
			}

			return refusal
		}
	}

	err = injectProtectedWIM(ctx, ops, wim, info, cache, driversMountPath, code, "amd64")
	for _, dir := range []string{cache, filepath.Join(cache, "wim")} {
		entries, readErr := os.ReadDir(dir)
		if readErr != nil && !errors.Is(readErr, os.ErrNotExist) {
			return errors.Join(err, readErr)
		}

		for _, entry := range entries {
			if dir != cache || strings.HasPrefix(entry.Name(), "wim-") {
				return errors.Join(err, fmt.Errorf("WinRE servicing left %q", filepath.Join(dir, entry.Name())))
			}
		}
	}

	if control == "wim" {
		return err
	}

	if refusal == nil || !errors.Is(err, refusal) || errors.Is(err, errWindowsMountPolicy) || strings.Contains(err.Error(), "Failed to release") {
		return fmt.Errorf("Unexpected servicing result: %v", err)
	}

	fmt.Printf("LAB-REFUSED %s %v\n", control, err)

	return nil
}
