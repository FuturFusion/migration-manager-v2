package worker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
)

const (
	vmCurrent    = `Microsoft\Windows\CurrentVersion`
	vmUserData   = vmCurrent + `\Installer\UserData\S-1-5-18`
	vmProducts   = vmUserData + `\Products`
	vmComponents = vmUserData + `\Components`
	vmUninstall  = vmCurrent + `\Uninstall`
	vmClasses    = `Classes\Installer\Products`
	vmFolders    = vmCurrent + `\Installer\Folders`
	vmVendor     = `VMware, Inc.`
	vmRun        = vmCurrent + `\Run`
	vmPnpFiles   = vmCurrent + `\Setup\PnpLockdownFiles`

	vmDriverPackages = `DriverDatabase\DriverPackages`
	vmDriverInfFiles = `DriverDatabase\DriverInfFiles`

	// vmDriverChildrenDepth is the hivexregedit export depth that holds the direct children of the exported key:
	// --max-depth 1 exports only the key's own values, 2 adds its direct children (measured on a real hive, #403).
	vmDriverChildrenDepth = 2

	// vmDriverSource is the directory of the VMware Tools driver files, below the Windows root.
	vmDriverSource = "Program Files/Common Files/VMware/Drivers"

	// vmSystemDrivers and vmFileRepository are the Windows driver directories that the cleanup removes files from.
	vmSystemDrivers  = "Windows/System32/drivers"
	vmFileRepository = "Windows/System32/DriverStore/FileRepository"

	// vmOemPath is the part of an OemPath value that marks a driver package of the VMware Tools installer.
	vmOemPath = `\program files\common files\vmware\drivers\`
)

var (
	vmPackedCode = regexp.MustCompile(`^[0-9A-Fa-f]{32}$`)
	vmFolderName = regexp.MustCompile(`^[A-Za-z]:\\([A-Za-z]+\\[A-Za-z]+)\\(\{[0-9A-Fa-f-]{36}\})\\$`)

	// vmDriverTag accepts a driver store folder name, such as vmci.inf_amd64_0123456789abcdef. The name comes from
	// the guest registry and becomes a path below FileRepository, so it can hold no separator, and the whole name
	// cannot be "." or "..".
	vmDriverTag = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,200}$`)

	// vmRepositoryName is a driver store folder that holds one INF: <name>.inf_<architecture>_<hash>.
	vmRepositoryName = regexp.MustCompile(`(?i)^([a-z0-9][a-z0-9_.-]*\.inf)_(amd64|x86|arm64|arm|ia64)_[0-9a-f]+$`)

	// vmINFCopyName is a published INF copy in Windows\INF.
	vmINFCopyName = regexp.MustCompile(`(?i)^oem[0-9]+\.inf$`)
)

// vmINFBudget bounds the INF bytes that one inventory of the Windows file system reads.
var vmINFBudget int64 = 256 << 20

// vmToolsRemnants are the directories of VMware Tools that the cleanup removes, below the Windows root.
// The VMware Tools directory is the gate of a retry, so it goes last.
var vmToolsRemnants = []string{
	"ProgramData/Microsoft/Windows/Start Menu/Programs/Vmware/VMware Tools",
	"ProgramData/VMware/VMware Tools",
	"ProgramData/VMware/VMware VGAuth",
	"Program Files/Common Files/VMware/Drivers",
	"Program Files/Common Files/VMware/InstallerCache",
	"Program Files/VMware/VMware Tools",
}

func disableVMwareTools(ctx context.Context, root string, install func(context.Context, string, string, bool, ...string) error) (err error) {
	const script = "hivex-disable-vm-tools.sh"

	info, err := os.Stat(filepath.Join(root, "Program Files", "VMware", "VMware Tools"))
	missing := errors.Is(err, os.ErrNotExist)
	if err != nil && !missing {
		return fmt.Errorf("Failed to inspect VMware Tools directory: %w", err)
	}

	if !missing && !info.IsDir() {
		return errors.New("VMware Tools path is not a directory")
	}

	dir, err := os.MkdirTemp("/tmp", "mm-vmtools-")
	if err != nil {
		return fmt.Errorf("Failed to create VMware Tools work directory: %w", err)
	}

	defer func() {
		cleanupErr := os.RemoveAll(dir)
		if cleanupErr != nil {
			err = errors.Join(err, fmt.Errorf("Failed to remove VMware Tools work directory: %w", cleanupErr))
		}
	}()

	target := filepath.Join(dir, script)
	if missing {
		return install(ctx, script, target, true)
	}

	config := filepath.Join(root, "Windows", "System32", "config")
	hive := filepath.Join(config, "SOFTWARE")
	expected, err := readVMToolsRegistry(ctx, hive)
	if err != nil {
		return err
	}

	// Every file system walk and removal below goes through the root, so that no guest link leads out of the Windows
	// file system. The hive exports still read their hive files by path.
	guest, err := os.OpenRoot(root)
	if err != nil {
		return fmt.Errorf("Failed to open the Windows file system: %w", err)
	}

	defer func() { _ = guest.Close() }()

	// Plan the whole driver cleanup before the first change.
	drivers, err := planVMDrivers(ctx, guest, config)
	if err != nil {
		return err
	}

	software := filepath.Join(dir, "software.reg")
	system := filepath.Join(dir, "system.reg")
	driverStore := ""
	fragments := map[string]string{software: expected.plan() + drivers.pnp, system: drivers.system}
	if drivers.driversHive {
		driverStore = filepath.Join(dir, "drivers.reg")
		fragments[driverStore] = drivers.drivers
	}

	for name, text := range fragments {
		err = os.WriteFile(name, []byte(text), 0o600)
		if err != nil {
			return fmt.Errorf("Failed to write VMware Tools merge fragment: %w", err)
		}
	}

	// The driver files, the published INF copies and the driver store folders of packages with a VMware OemPath record
	// go before the merge: a retry after any later failure finds the same records and plans the same paths again.
	err = vmRemove(guest, drivers.early)
	if err != nil {
		return err
	}

	err = install(ctx, script, target, true, software, system, driverStore)
	if err != nil {
		return err
	}

	err = expected.verify(ctx, hive)
	if err != nil {
		return err
	}

	err = drivers.verify(ctx, guest, config)
	if err != nil {
		return err
	}

	// A driver store folder that only its own INF identifies goes after the registry is verified, so that a retry
	// still finds the package that its records name.
	err = vmRemove(guest, drivers.late)
	if err != nil {
		return err
	}

	err = drivers.auditFiles(ctx, guest, config)
	if err != nil {
		return err
	}

	// The VMware Tools directories go after the registry is verified. The VMware Tools directory, the gate of a retry,
	// is the last of them, so a failed step before it keeps the whole cleanup for the retry.
	return removeVMToolsRemnants(guest)
}

// vmDriverPlan is the driver part of the VMware Tools cleanup. Every name in it is checked before any change.
type vmDriverPlan struct {
	// pnp, system and drivers are the merge fragments for the SOFTWARE, SYSTEM and DRIVERS hives.
	pnp     string
	system  string
	drivers string

	// driversHive reports whether the DRIVERS hive exists.
	driversHive bool

	// tags are the selected driver packages of both hives and the VMware driver store folders, in their stored
	// spelling; files are the folded names of the VMware driver files.
	tags  []string
	files map[string]bool

	// owned maps the folded name of each driver store folder whose own INF belongs to VMware Tools, and that no inbox
	// record names, to its stored name.
	owned map[string]string

	// early is removed before the merge: the published INF copies (each PNF file first), the driver files, and the
	// .ini files and folders of packages with a VMware OemPath record. late is removed after the registry is verified:
	// the folders that only their own INF identifies. Each entry keeps the identity it had when it was planned.
	early []vmRemoval
	late  []vmRemoval

	// pnpKeys are the deleted PnpLockdownFiles keys; systemKeys and driverKeys the deleted DriverPackages keys, and
	// systemInf and infKeys the deleted DriverInfFiles keys, of the SYSTEM and DRIVERS hives.
	pnpKeys    []string
	systemKeys []string
	driverKeys []string
	systemInf  []string
	infKeys    []string

	// sections hold the exported state of each read key, for the verification after the merge.
	sections []vmSection
}

// vmRemoval is one planned removal below the Windows root: a regular file, or a real folder that goes with its
// content. info is its identity when it was planned; inf is the INF file that identified a folder, with its identity.
type vmRemoval struct {
	name    string
	info    fs.FileInfo
	inf     string
	infInfo fs.FileInfo
}

// vmSection is one children export of the driver cleanup: its keys before the merge and the keys that the merge deletes.
type vmSection struct {
	hive    string
	root    string
	before  []hiveKey
	deleted []string
}

// vmDriverDatabase is the driver database of one hive: its packages and its INF records. Windows splits the database
// over SYSTEM and DRIVERS; each package and its INF records sit in one of them.
type vmDriverDatabase struct {
	hive     string
	packages []hiveKey
	infFiles []hiveKey
}

// planVMDrivers reads the VMware driver files, the INF files of the Windows driver store and the driver databases of
// the SYSTEM and DRIVERS hives. Registry names stay data: they are compared as decoded text and written only into merge
// fragments; a driver store folder name must match vmDriverTag. A package is VMware's when a record of it in either
// hive has the VMware OemPath, or when its driver store folder holds a VMware INF (classifyINF); a Windows inbox
// package is never VMware's.
func planVMDrivers(ctx context.Context, guest *os.Root, config string, limits ...vmDirLimits) (vmDriverPlan, error) {
	var p vmDriverPlan
	files, binaries, err := vmDriverFiles(guest)
	if err != nil {
		return p, err
	}

	p.files = files
	inventory, err := inventoryVMINFs(guest, true, limits...)
	if err != nil {
		return p, err
	}

	pnp, err := readHiveExport(ctx, filepath.Join(config, "SOFTWARE"), vmPnpFiles, vmDriverChildrenDepth, true)
	if err != nil {
		return p, err
	}

	// The fragments are built in one buffer each: a crafted hive with many keys must not make the building quadratic.
	var fragment strings.Builder
	for _, key := range pnp {
		slash := strings.LastIndex(key.path, "/")
		if slash < 0 || strings.Contains(key.path, `\`) || !binaries[hiveNameKey(key.path[slash+1:])] {
			continue
		}

		p.pnpKeys = append(p.pnpKeys, key.path)
		fragment.WriteString("[-" + vmPnpFiles + `\` + key.path + "]\n")
	}

	p.pnp = fragment.String()
	p.sections = append(p.sections, vmSection{hive: "SOFTWARE", root: vmPnpFiles, before: pnp, deleted: p.pnpKeys})

	p.driversHive, err = vmDriversHive(guest)
	if err != nil {
		return p, err
	}

	hives := []string{"SYSTEM"}
	if p.driversHive {
		hives = append(hives, "DRIVERS")
	}

	var databases []vmDriverDatabase
	for _, name := range hives {
		hive := filepath.Join(config, name)
		packages, err := readHiveExport(ctx, hive, vmDriverPackages, vmDriverChildrenDepth, true)
		if err != nil {
			return p, err
		}

		infFiles, err := readHiveExport(ctx, hive, vmDriverInfFiles, vmDriverChildrenDepth, true)
		if err != nil {
			return p, err
		}

		databases = append(databases, vmDriverDatabase{hive: name, packages: packages, infFiles: infFiles})
	}

	// A record with the VMware OemPath in either hive makes a package VMware's; an inbox record keeps it and its folder.
	marked := map[string]bool{}
	inbox := map[string]bool{}
	for _, database := range databases {
		for _, key := range database.packages {
			if key.path == "" || strings.Contains(key.path, `\`) {
				continue
			}

			if vmInboxPackage(key) {
				inbox[hiveNameKey(key.path)] = true
			} else if vmMarkedPackage(key) {
				if !vmDriverTag.MatchString(key.path) {
					slog.Warn("Keeping a VMware driver package with an unexpected name", slog.String("hive", database.hive), slog.String("key", key.path))
					continue
				}

				marked[hiveNameKey(key.path)] = true
			}
		}
	}

	p.owned = map[string]string{}
	selectable := map[string]bool{}
	for folded, name := range inventory.owned {
		if !inbox[folded] {
			p.owned[folded] = name
			selectable[folded] = true
		}
	}

	for folded := range marked {
		if !inbox[folded] {
			selectable[folded] = true
		}
	}

	// A file system path keeps the exact spelling of each record and folder, so all spellings of one package are removed.
	seen := map[string]bool{}
	selected := map[string][]string{}
	for _, database := range databases {
		tags, err := vmDriverPackagesOf(database.hive, database.packages, selectable, inventory.foreign)
		if err != nil {
			return p, err
		}

		selected[database.hive] = tags
		for _, tag := range tags {
			if !seen[tag] {
				seen[tag] = true
				p.tags = append(p.tags, tag)
			}
		}
	}

	for _, name := range slices.Sorted(maps.Values(p.owned)) {
		if !seen[name] {
			seen[name] = true
			p.tags = append(p.tags, name)
		}
	}

	// The INF records of every removed package go, in the hive that holds them.
	accepted := map[string]bool{}
	for _, tag := range p.tags {
		accepted[hiveNameKey(tag)] = true
	}

	for _, database := range databases {
		infKeys, err := vmInfFilesOf(database.hive, database.infFiles, accepted, inventory.copies)
		if err != nil {
			return p, err
		}

		fragment.Reset()
		for _, tag := range selected[database.hive] {
			fragment.WriteString("[-" + vmDriverPackages + `\` + tag + "]\n")
		}

		for _, name := range infKeys {
			fragment.WriteString("[-" + vmDriverInfFiles + `\` + name + "]\n")
		}

		p.sections = append(p.sections,
			vmSection{hive: database.hive, root: vmDriverPackages, before: database.packages, deleted: selected[database.hive]},
			vmSection{hive: database.hive, root: vmDriverInfFiles, before: database.infFiles, deleted: infKeys})
		if database.hive == "SYSTEM" {
			p.systemKeys, p.systemInf, p.system = selected[database.hive], infKeys, fragment.String()
		} else {
			p.driverKeys, p.infKeys, p.drivers = selected[database.hive], infKeys, fragment.String()
		}
	}

	removals, err := planVMFiles(guest, p.files)
	if err != nil {
		return p, err
	}

	early, late, err := planVMPackages(guest, inventory, p.tags, marked, p.owned)
	if err != nil {
		return p, err
	}

	p.early = slices.Concat(inventory.copies, removals, early)
	p.late = late
	return p, nil
}

// vmDriversHive reports whether the DRIVERS hive exists; it must be a regular file.
func vmDriversHive(guest *os.Root) (bool, error) {
	info, err := guest.Lstat(filepath.Join("Windows", "System32", "config", "DRIVERS"))
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return false, nil
	case err != nil:
		return false, fmt.Errorf("Failed to inspect the DRIVERS hive: %w", err)
	case !info.Mode().IsRegular():
		return false, errors.New("The DRIVERS hive is not a regular file")
	}

	return true, nil
}

// planVMFiles lists the Windows driver files that the cleanup removes, and checks the VMware Tools directories through
// the root before the first change: a link out of the root stops the cleanup before anything changes.
func planVMFiles(guest *os.Root, files map[string]bool) ([]vmRemoval, error) {
	var removals []vmRemoval
	isDir, err := vmRealDir(guest, vmSystemDrivers)
	if err != nil {
		return nil, err
	}

	if isDir && len(files) > 0 {
		err = fs.WalkDir(guest.FS(), vmSystemDrivers, func(name string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}

			if !entry.Type().IsRegular() || !files[hiveNameKey(entry.Name())] {
				return nil
			}

			info, err := guest.Lstat(name)
			if err != nil {
				return err
			}

			if !info.Mode().IsRegular() {
				return fmt.Errorf("The Windows driver file %q changed while it was listed", name)
			}

			removals = append(removals, vmRemoval{name: name, info: info})
			return nil
		})
		if err != nil {
			return nil, fmt.Errorf("Failed to list the Windows driver files: %w", err)
		}
	}

	for _, name := range vmToolsRemnants {
		_, err := guest.Lstat(name)
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return nil, fmt.Errorf("Failed to inspect %q: %w", name, err)
		}
	}

	return removals, nil
}

// planVMPackages plans the .ini file and the folder of each removed package in the driver store, from the entries that
// the inventory validated and with the identities that it read. A folder that only its own INF identifies (owned, with
// no VMware OemPath record) goes late, after the registry is verified; every other folder goes early, after all .ini
// files. A name that two entries share, an entry that the inventory did not validate as a folder and an .ini that is
// not a regular file stay, with a warning.
func planVMPackages(guest *os.Root, inventory vmINFInventory, tags []string, marked map[string]bool, owned map[string]string) ([]vmRemoval, []vmRemoval, error) {
	var early, folders, late []vmRemoval
	if inventory.repository == "" {
		return nil, nil, nil
	}

	// Spellings of one package in both hives name one folder; it is planned once.
	planned := map[string]bool{}
	for _, tag := range tags {
		folded := hiveNameKey(tag)
		if planned[folded] || inventory.held[folded] {
			continue
		}

		planned[folded] = true
		name, ok := inventory.entries[hiveNameKey(tag+".ini")]
		if ok {
			path := filepath.Join(inventory.repository, name)
			info, err := guest.Lstat(path)
			switch {
			case err != nil:
				return nil, nil, fmt.Errorf("Failed to inspect %q: %w", path, err)
			case !info.Mode().IsRegular():
				slog.Warn("Keeping a driver store .ini entry that is not a regular file", slog.String("path", path))
			default:
				early = append(early, vmRemoval{name: path, info: info})
			}
		}

		item, ok := inventory.folders[folded]
		switch {
		case ok && owned[folded] != "" && !marked[folded]:
			late = append(late, item)
		case ok:
			folders = append(folders, item)
		case inventory.entries[folded] != "":
			slog.Warn("Keeping a driver store entry that is not a folder", slog.String("name", inventory.entries[folded]))
		}
	}

	return append(early, folders...), late, nil
}

// vmRealDir reports whether name is a directory itself, not a link to one. A walk starts only there, like find -P.
func vmRealDir(guest *os.Root, name string) (bool, error) {
	info, err := guest.Lstat(name)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}

	if err != nil {
		return false, fmt.Errorf("Failed to inspect %q: %w", name, err)
	}

	return info.IsDir(), nil
}

const (
	// Seven slots cover the shared paths in an unambiguous tree.
	vmDirMaxListings = 7

	// System32, INF and FileRepository held about 6,055 entries on Windows Server 2025.
	vmDirMaxEntries = 8192
)

type vmDirLimits struct {
	listings int
	entries  int
}

// vmDirs keeps complete listings for one read-only pass over the guest.
type vmDirs struct {
	guest  *os.Root
	read   func(fs.FS, string) ([]fs.DirEntry, error)
	seen   map[string][]fs.DirEntry
	limits vmDirLimits
}

// Callers can only lower the limits for a pass.
func newVMDirs(guest *os.Root, limits ...vmDirLimits) *vmDirs {
	budget := vmDirLimits{listings: vmDirMaxListings, entries: vmDirMaxEntries}
	for _, limit := range limits {
		budget.listings = min(budget.listings, limit.listings)
		budget.entries = min(budget.entries, limit.entries)
	}

	return &vmDirs{guest: guest, read: fs.ReadDir, seen: map[string][]fs.DirEntry{}, limits: budget}
}

func (d *vmDirs) fits(n int) bool {
	if len(d.seen) >= d.limits.listings {
		return false
	}

	remaining := d.limits.entries
	for _, cached := range d.seen {
		remaining -= len(cached)
	}

	return n <= remaining
}

// list uses the exact stored spelling of the root-relative path.
func (d *vmDirs) list(name string) ([]fs.DirEntry, error) {
	entries, ok := d.seen[name]
	if ok {
		return entries, nil
	}

	entries, err := d.read(d.guest.FS(), name)
	if err != nil {
		return entries, err
	}

	// The guest can have arbitrarily many package and driver subfolders.
	path := filepath.ToSlash(name)
	for _, shared := range []string{
		".", "Windows", "Windows/System32", "Windows/System32/DriverStore",
		vmFileRepository, "Windows/INF", vmSystemDrivers,
	} {
		if strings.EqualFold(path, shared) && d.fits(len(entries)) {
			d.seen[name] = entries
			break
		}
	}

	return entries, nil
}

// vmResolveDir finds a directory below the root by its components, compared without case, as Windows does. Each
// component must exist once and be a real directory; a missing component returns "", an ambiguous one an error.
func vmResolveDir(dirs *vmDirs, parts ...string) (string, error) {
	current := "."
	for _, part := range parts {
		entries, err := dirs.list(current)
		if err != nil {
			return "", fmt.Errorf("Failed to list %q: %w", current, err)
		}

		found := ""
		for _, entry := range entries {
			if !strings.EqualFold(entry.Name(), part) {
				continue
			}

			if found != "" {
				return "", fmt.Errorf("Ambiguous folder %q in %q", part, current)
			}

			found = entry.Name()
		}

		if found == "" {
			return "", nil
		}

		next := filepath.Join(current, found)
		isDir, err := vmRealDir(dirs.guest, next)
		if err != nil {
			return "", err
		}

		if !isDir {
			return "", fmt.Errorf("%q is not a folder", next)
		}

		current = next
	}

	return current, nil
}

// vmINFInventory is what the Windows driver store holds of VMware Tools, read from the INF files themselves.
type vmINFInventory struct {
	// repository is the stored path of FileRepository, "" if there is none.
	repository string

	// entries maps the folded name of each FileRepository entry to its stored name; held are the folded names that two
	// or more entries share, which stay.
	entries map[string]string
	held    map[string]bool

	// folders maps the folded name of each real folder with a driver store folder name to its removal: the folder and,
	// when it was read, its identifying INF, with the identities that they had when they were read.
	folders map[string]vmRemoval

	// owned maps the folded name of each VMware driver store folder to its stored name.
	owned map[string]string

	// foreign maps the folded name of each driver store folder whose INF names another provider to that provider.
	foreign map[string]string

	// copies are the VMware published INF copies in Windows\INF: first every PNF file, then every INF file.
	copies []vmRemoval
}

// inventoryVMINFs classifies the INF of every driver store folder and every published INF copy, through the root. A
// folder or file that cannot be read or classified with certainty gives no evidence of ownership: a link or a
// compressed (reparse) INF file is counted and logged once per pass, every other case is logged with a warning (only
// when logged is set: the verification reads again quietly). Only a failed listing of the two folders or an exhausted
// read budget stops the cleanup.
func inventoryVMINFs(guest *os.Root, logged bool, limits ...vmDirLimits) (vmINFInventory, error) {
	dirs := newVMDirs(guest, limits...)
	logger := slog.Default()
	if !logged {
		logger = slog.New(slog.DiscardHandler)
	}

	inventory := vmINFInventory{
		entries: map[string]string{},
		held:    map[string]bool{},
		folders: map[string]vmRemoval{},
		owned:   map[string]string{},
		foreign: map[string]string{},
	}

	budget := vmINFBudget
	unreadable := 0
	defer func() {
		if unreadable > 0 {
			logger.Info("INF files that are links or compressed were not read", slog.Int("count", unreadable))
		}
	}()

	repository, err := vmResolveDir(dirs, "Windows", "System32", "DriverStore", "FileRepository")
	if err != nil {
		return inventory, err
	}

	inventory.repository = repository
	if repository != "" {
		entries, err := dirs.list(repository)
		if err != nil {
			return inventory, fmt.Errorf("Failed to list the driver store: %w", err)
		}

		counts := map[string]int{}
		for _, entry := range entries {
			counts[hiveNameKey(entry.Name())]++
		}

		for _, entry := range entries {
			folded := hiveNameKey(entry.Name())
			if counts[folded] > 1 {
				if !inventory.held[folded] {
					logger.Warn("Keeping driver store entries whose names differ only in case", slog.String("name", entry.Name()))
				}

				inventory.held[folded] = true
				continue
			}

			inventory.entries[folded] = entry.Name()
			if !entry.IsDir() || !vmDriverTag.MatchString(entry.Name()) {
				continue
			}

			folder := filepath.Join(repository, entry.Name())
			folderInfo, err := guest.Lstat(folder)
			if err != nil || !folderInfo.IsDir() {
				logger.Warn("Keeping a driver store folder that cannot be inspected", slog.String("folder", entry.Name()))
				continue
			}

			item := vmRemoval{name: folder, info: folderInfo}
			match := vmRepositoryName.FindStringSubmatch(entry.Name())
			if match == nil {
				inventory.folders[folded] = item
				continue
			}

			result, err := vmClassifyFile(dirs, folder, match[1], &budget)
			if err != nil {
				return inventory, err
			}

			if result.info != nil {
				item.inf, item.infInfo = result.path, result.info
			}

			inventory.folders[folded] = item
			switch result.owner {
			case vmINFOwned:
				inventory.owned[folded] = entry.Name()
			case vmINFOther:
				if result.provider != "" && !vmINFProvider(result.provider) {
					inventory.foreign[folded] = result.provider
				}

			case vmINFIndeterminate:
				if result.link {
					unreadable++
				} else {
					logger.Warn("Cannot classify the INF of a driver store folder", slog.String("folder", entry.Name()), slog.String("reason", result.reason))
				}
			}
		}
	}

	infDir, err := vmResolveDir(dirs, "Windows", "INF")
	if err != nil || infDir == "" {
		return inventory, err
	}

	entries, err := dirs.list(infDir)
	if err != nil {
		return inventory, fmt.Errorf(`Failed to list Windows\INF: %w`, err)
	}

	var pnfs, infs []vmRemoval
	for _, entry := range entries {
		if !vmINFCopyName.MatchString(entry.Name()) {
			continue
		}

		// A published copy that is a link or a compressed file cannot be read; it stays and is counted.
		if !entry.Type().IsRegular() {
			unreadable++
			continue
		}

		result, err := vmClassifyFile(dirs, infDir, entry.Name(), &budget)
		if err != nil {
			return inventory, err
		}

		if result.owner == vmINFIndeterminate {
			if result.link {
				unreadable++
			} else {
				logger.Warn("Keeping a published INF that cannot be classified", slog.String("file", entry.Name()), slog.String("reason", result.reason))
			}
		}

		if result.owner != vmINFOwned {
			continue
		}

		// The precompiled PNF file of a copy goes with it; an unclear PNF file stays, and the copy still goes.
		stem := entry.Name()[:len(entry.Name())-len(".inf")]
		pnf, _, problem := vmFindFile(dirs, infDir, stem+".pnf")
		if problem == "" && pnf != "" {
			info, err := guest.Lstat(pnf)
			switch {
			case err != nil:
				problem = err.Error()
			case !info.Mode().IsRegular():
				problem = "the PNF file is not a regular file"
			default:
				pnfs = append(pnfs, vmRemoval{name: pnf, info: info})
			}
		}

		if problem != "" {
			logger.Warn("Keeping the PNF file of a published VMware INF", slog.String("file", entry.Name()), slog.String("reason", problem))
		}

		infs = append(infs, vmRemoval{name: result.path, info: result.info})
	}

	inventory.copies = slices.Concat(pnfs, infs)
	return inventory, nil
}

// vmFindFile returns the stored path of the one entry in folder whose name equals name without case, "" if there is
// none, and whether that entry is not a regular file. Two such names, an entry that is no regular file or a failed
// listing give a problem.
func vmFindFile(dirs *vmDirs, folder string, name string) (string, bool, string) {
	entries, err := dirs.list(folder)
	if err != nil {
		return "", false, "cannot list the folder: " + err.Error()
	}

	found := ""
	for _, entry := range entries {
		if !strings.EqualFold(entry.Name(), name) {
			continue
		}

		if found != "" {
			return "", false, "two files named " + name
		}

		found = filepath.Join(folder, entry.Name())
		if !entry.Type().IsRegular() {
			return found, true, entry.Name() + " is not a regular file"
		}
	}

	return found, false, ""
}

// vmINFResult is the classification of one INF file: its owner, resolved provider ("" when not known) and the reason,
// the path and identity of the file, and whether the file was a link or reparse point that was not read.
type vmINFResult struct {
	owner    vmINFOwner
	provider string
	reason   string
	path     string
	info     fs.FileInfo
	link     bool
}

// vmClassifyFile finds the INF file name in folder without case and classifies it. The file is read through the root,
// within the INF size limit and the remaining budget, and must stay the same file of the same size from the check
// before it is opened to the end of the read. Only an exhausted budget is an error; a missing INF file is vmINFOther,
// an unclear one vmINFIndeterminate.
func vmClassifyFile(dirs *vmDirs, folder string, name string, budget *int64) (vmINFResult, error) {
	guest := dirs.guest
	result := vmINFResult{owner: vmINFIndeterminate}
	path, link, problem := vmFindFile(dirs, folder, name)
	if problem != "" {
		result.reason, result.link = problem, link
		return result, nil
	}

	if path == "" {
		result.owner, result.reason = vmINFOther, "no INF file"
		return result, nil
	}

	result.path = path
	info, err := guest.Lstat(path)
	if err != nil || !info.Mode().IsRegular() {
		result.reason, result.link = "the INF file is not a regular file", err == nil
		return result, nil
	}

	result.info = info
	if info.Size() > vmINFMaxBytes {
		result.reason = "larger than the INF size limit"
		return result, nil
	}

	if info.Size() > *budget {
		return result, errors.New("The INF files of the driver store exceed the read budget")
	}

	f, err := guest.Open(path)
	if err != nil {
		result.reason = "cannot open the INF file: " + err.Error()
		return result, nil
	}

	defer func() { _ = f.Close() }()

	opened, err := f.Stat()
	if err != nil || !os.SameFile(info, opened) || opened.Size() != info.Size() {
		result.reason = "the INF file changed while it was opened"
		return result, nil
	}

	// The read never takes more than the size that the budget was checked against.
	data, err := io.ReadAll(io.LimitReader(f, info.Size()))
	*budget -= int64(len(data))
	if err != nil {
		result.reason = "cannot read the INF file: " + err.Error()
		return result, nil
	}

	after, err := f.Stat()
	if err != nil || !os.SameFile(info, after) || after.Size() != info.Size() || int64(len(data)) != info.Size() {
		result.reason = "the INF file changed while it was read"
		return result, nil
	}

	result.owner, result.provider, result.reason = classifyINF(data)
	return result, nil
}

// vmDriverFiles returns the folded names of the regular files below the VMware driver directory, and those of its
// .dll, .sys and .exe files. A link is neither followed nor counted.
func vmDriverFiles(guest *os.Root) (map[string]bool, map[string]bool, error) {
	files := map[string]bool{}
	binaries := map[string]bool{}
	isDir, err := vmRealDir(guest, vmDriverSource)
	if err != nil || !isDir {
		return files, binaries, err
	}

	err = fs.WalkDir(guest.FS(), vmDriverSource, func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}

		if !entry.Type().IsRegular() {
			return nil
		}

		folded := hiveNameKey(entry.Name())
		files[folded] = true
		switch strings.ToLower(filepath.Ext(entry.Name())) {
		case ".dll", ".sys", ".exe":
			binaries[folded] = true
		}

		return nil
	})
	if err != nil {
		return nil, nil, fmt.Errorf("Failed to list the VMware driver files: %w", err)
	}

	return files, binaries, nil
}

// vmMarkedPackage reports whether a DriverPackages record has a REG_SZ OemPath that points into the VMware driver
// directory: the VMware Tools installer added that package.
func vmMarkedPackage(key hiveKey) bool {
	return strings.Contains(strings.ToLower(vmToolsString(key, "OemPath")), vmOemPath)
}

// vmInboxPackage reports whether a DriverPackages record belongs to a Windows inbox package: its default value, the
// published INF name, is present and is not oem<N>.inf (a third-party package is published as oem<N>.inf). An absent
// default value gives no inbox evidence.
func vmInboxPackage(key hiveKey) bool {
	value, present := key.value("")
	if !present {
		return false
	}

	// A default value that cannot be read gives no evidence of a third-party package, so the package stays.
	published, err := value.str()
	return err != nil || !vmINFCopyName.MatchString(published)
}

// vmINFProvider reports whether a provider name is one of the two names of VMware Tools drivers.
func vmINFProvider(provider string) bool {
	return infLower(provider) == "vmware, inc." || infLower(provider) == "broadcom inc."
}

// vmDriverPackagesOf returns the selectable direct children of DriverPackages of one hive. A package with a name that is
// not a plain driver store folder name stays, with a warning; a package whose record names another provider, or whose
// driver store INF does (foreign), stops the cleanup.
func vmDriverPackagesOf(hive string, keys []hiveKey, selectable map[string]bool, foreign map[string]string) ([]string, error) {
	var tags []string
	for _, key := range keys {
		if key.path == "" || strings.Contains(key.path, `\`) || !selectable[hiveNameKey(key.path)] {
			continue
		}

		// A name that is no plain driver store folder name but folds to a selected package would survive its removal.
		if !vmDriverTag.MatchString(key.path) {
			return nil, fmt.Errorf("Refusing the VMware driver cleanup: %s\\%s\\%s aliases a selected package with an invalid name", hive, vmDriverPackages, key.path)
		}

		value, present := key.value("Provider")
		if present {
			provider, err := value.str()
			if err != nil || !vmINFProvider(provider) {
				return nil, fmt.Errorf("Refusing the VMware driver cleanup: %s\\%s\\%s names provider %q", hive, vmDriverPackages, key.path, provider)
			}
		}

		provider := foreign[hiveNameKey(key.path)]
		if provider != "" {
			return nil, fmt.Errorf("Refusing the VMware driver cleanup: the INF of the driver store folder %s names provider %q", key.path, provider)
		}

		tags = append(tags, key.path)
	}

	return tags, nil
}

// vmInfFilesOf returns the DriverInfFiles keys of one hive whose REG_SZ Active value names a removed package. A key
// with the name of a published VMware INF copy must name a removed package too, else the cleanup stops.
func vmInfFilesOf(hive string, keys []hiveKey, accepted map[string]bool, copies []vmRemoval) ([]string, error) {
	published := map[string]bool{}
	for _, copy := range copies {
		if infLower(filepath.Ext(copy.name)) == ".inf" {
			published[hiveNameKey(filepath.Base(copy.name))] = true
		}
	}

	var names []string
	for _, key := range keys {
		if key.path == "" || strings.Contains(key.path, `\`) {
			continue
		}

		active := vmToolsString(key, "Active")
		if active != "" && accepted[hiveNameKey(active)] {
			names = append(names, key.path)
			continue
		}

		if published[hiveNameKey(key.path)] {
			return nil, fmt.Errorf("Refusing the VMware driver cleanup: Windows\\INF\\%s is a VMware INF, but %s maps it to %q", key.path, hive, active)
		}
	}

	return names, nil
}

// vmRemove deletes planned entries through the root of the Windows file system, in order. An entry that is gone, or
// whose folder is gone, is skipped; one that is no longer the planned object, whose identifying INF was replaced or
// removed, or that lies below a link stops the cleanup.
func vmRemove(guest *os.Root, items []vmRemoval) error {
	for _, item := range items {
		present, err := vmRealParents(guest, item.name)
		if err != nil {
			return err
		}

		if !present {
			continue
		}

		info, err := guest.Lstat(item.name)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}

		if err != nil {
			return fmt.Errorf("Failed to inspect the VMware driver file %q: %w", item.name, err)
		}

		if !os.SameFile(info, item.info) || info.IsDir() != item.info.IsDir() || !info.IsDir() && !info.Mode().IsRegular() {
			return fmt.Errorf("Refusing to remove %q: it changed after the VMware Tools cleanup was planned", item.name)
		}

		if item.inf != "" {
			current, err := guest.Lstat(item.inf)
			if err != nil || !os.SameFile(current, item.infInfo) {
				return fmt.Errorf("Refusing to remove %q: its INF changed after the VMware Tools cleanup was planned", item.name)
			}
		}

		if info.IsDir() {
			err = guest.RemoveAll(item.name)
		} else {
			err = guest.Remove(item.name)
		}

		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("Failed to remove the VMware driver file %q: %w", item.name, err)
		}
	}

	return nil
}

// vmRealParents reports whether every folder above name exists and is a real folder. A missing folder reports false;
// a link or another file type among them is an error.
func vmRealParents(guest *os.Root, name string) (bool, error) {
	parent := ""
	for _, part := range strings.Split(filepath.Dir(name), string(filepath.Separator)) {
		if part == "." {
			break
		}

		parent = filepath.Join(parent, part)
		info, err := guest.Lstat(parent)
		if errors.Is(err, fs.ErrNotExist) {
			return false, nil
		}

		if err != nil {
			return false, fmt.Errorf("Failed to inspect %q: %w", parent, err)
		}

		if !info.IsDir() {
			return false, fmt.Errorf("Refusing to remove %q: %q is not a folder", name, parent)
		}
	}

	return true, nil
}

// removeVMToolsRemnants deletes the VMware Tools directories through the root of the Windows file system, in order.
func removeVMToolsRemnants(guest *os.Root) error {
	for _, name := range vmToolsRemnants {
		err := guest.RemoveAll(name)
		if err != nil {
			return fmt.Errorf("Failed to remove %q: %w", name, err)
		}
	}

	return nil
}

// verify checks the registry result of the driver cleanup after the merge: first independently of the plan
// (auditRegistry), then each driver section: the planned keys are gone, and every other key keeps its values.
func (p vmDriverPlan) verify(ctx context.Context, guest *os.Root, config string) error {
	err := p.auditRegistry(ctx, guest, config)
	if err != nil {
		return err
	}

	for _, section := range p.sections {
		after, err := readHiveExport(ctx, filepath.Join(config, section.hive), section.root, vmDriverChildrenDepth, true)
		if err != nil {
			return fmt.Errorf("Failed to verify the VMware driver cleanup: %w", err)
		}

		deleted := map[string]bool{}
		for _, name := range section.deleted {
			deleted[hiveNameKey(name)] = true
		}

		expected := map[string]hiveKey{}
		for _, key := range section.before {
			if !deleted[hiveNameKey(key.path)] {
				expected[hiveNameKey(key.path)] = key
			}
		}

		for _, key := range after {
			before, ok := expected[hiveNameKey(key.path)]
			if !ok {
				return fmt.Errorf("Unexpected registry key after VMware Tools cleanup: %s\\%s\\%s", section.hive, section.root, key.path)
			}

			if !vmSameValues(before, key) {
				return fmt.Errorf("Changed registry values after VMware Tools cleanup: %s\\%s\\%s", section.hive, section.root, key.path)
			}

			delete(expected, hiveNameKey(key.path))
		}

		// The parent key may stay or go once its children are gone.
		delete(expected, "")
		if len(expected) > 0 {
			lost := expected[slices.Sorted(maps.Keys(expected))[0]]
			return fmt.Errorf("Lost registry key during VMware Tools cleanup: %s\\%s\\%s", section.hive, section.root, lost.path)
		}
	}

	return nil
}

// auditChildren exports the direct children of root at the literal depth 2. A result with only the parent is
// confirmed at depth 3, so that a wrong depth cannot make a populated key look empty.
func auditChildren(ctx context.Context, hive string, root string) ([]hiveKey, error) {
	keys, err := readHiveExport(ctx, hive, root, 2, true)
	if err != nil || len(keys) != 1 || keys[0].path != "" {
		return keys, err
	}

	deep, err := readHiveExport(ctx, hive, root, 3, true)
	if err != nil {
		return nil, err
	}

	if len(deep) != 1 {
		return nil, fmt.Errorf("Cannot verify the VMware driver cleanup: %s\\%s returned only its key at depth 2 but children at depth 3", filepath.Base(hive), root)
	}

	return keys, nil
}

// auditHives returns the hives that hold a driver database now: SYSTEM, and DRIVERS when it exists. A DRIVERS hive that
// the plan saw and that is gone, or that is no regular file, stops the verification.
func (p vmDriverPlan) auditHives(guest *os.Root) ([]string, error) {
	present, err := vmDriversHive(guest)
	if err != nil || p.driversHive && !present {
		return nil, errors.New("The DRIVERS hive is no longer a regular file after the VMware Tools cleanup")
	}

	if present {
		return []string{"SYSTEM", "DRIVERS"}, nil
	}

	return []string{"SYSTEM"}, nil
}

// auditRegistry checks, independently of the selection, that no VMware driver record is left in either hive: no
// DriverPackages child with the VMware OemPath (a package that an inbox record names in either hive aside) or with a
// removed name, and no DriverInfFiles key that names a removed package. An empty selection cannot pass it while VMware
// OemPath records exist.
func (p vmDriverPlan) auditRegistry(ctx context.Context, guest *os.Root, config string) error {
	removed := map[string]bool{}
	for _, tag := range p.tags {
		removed[hiveNameKey(tag)] = true
	}

	hives, err := p.auditHives(guest)
	if err != nil {
		return err
	}

	exports := map[string][]hiveKey{}
	inbox := map[string]bool{}
	for _, hive := range hives {
		packages, err := auditChildren(ctx, filepath.Join(config, hive), vmDriverPackages)
		if err != nil {
			return fmt.Errorf("Failed to verify the VMware driver cleanup: %w", err)
		}

		exports[hive] = packages
		for _, key := range packages {
			if key.path != "" && !strings.Contains(key.path, `\`) && vmInboxPackage(key) {
				inbox[hiveNameKey(key.path)] = true
			}
		}
	}

	for _, hive := range hives {
		for _, key := range exports[hive] {
			if key.path == "" || strings.Contains(key.path, `\`) {
				continue
			}

			folded := hiveNameKey(key.path)
			if removed[folded] || vmDriverTag.MatchString(key.path) && vmMarkedPackage(key) && !inbox[folded] {
				return fmt.Errorf("VMware driver package survived the VMware Tools cleanup: %s\\%s\\%s", hive, vmDriverPackages, key.path)
			}
		}

		infFiles, err := auditChildren(ctx, filepath.Join(config, hive), vmDriverInfFiles)
		if err != nil {
			return fmt.Errorf("Failed to verify the VMware driver cleanup: %w", err)
		}

		for _, key := range infFiles {
			active := vmToolsString(key, "Active")
			if key.path != "" && active != "" && removed[hiveNameKey(active)] {
				return fmt.Errorf("Driver record of a removed VMware package survived: %s\\%s\\%s", hive, vmDriverInfFiles, key.path)
			}
		}
	}

	return nil
}

// auditFiles checks, after the late removal, that no planned file or folder is left in any spelling, and that a fresh
// inventory finds no VMware driver store folder and no VMware published INF copy. A folder that a fresh inbox record
// names stays.
func (p vmDriverPlan) auditFiles(ctx context.Context, guest *os.Root, config string, limits ...vmDirLimits) error {
	dirs := newVMDirs(guest, limits...)
	for _, item := range slices.Concat(p.early, p.late) {
		dir, err := vmResolveDir(dirs, strings.Split(filepath.ToSlash(filepath.Dir(item.name)), "/")...)
		if err != nil {
			return fmt.Errorf("Failed to verify the VMware driver cleanup: %w", err)
		}

		if dir == "" {
			continue
		}

		found, _, problem := vmFindFile(dirs, dir, filepath.Base(item.name))
		if found != "" {
			return fmt.Errorf("VMware driver file survived the VMware Tools cleanup: %s", found)
		}

		if problem != "" {
			return fmt.Errorf("Cannot verify the VMware driver cleanup for %q: %s", item.name, problem)
		}
	}

	hives, err := p.auditHives(guest)
	if err != nil {
		return err
	}

	inbox := map[string]bool{}
	for _, hive := range hives {
		packages, err := auditChildren(ctx, filepath.Join(config, hive), vmDriverPackages)
		if err != nil {
			return fmt.Errorf("Failed to verify the VMware driver cleanup: %w", err)
		}

		for _, key := range packages {
			if key.path != "" && vmInboxPackage(key) {
				inbox[hiveNameKey(key.path)] = true
			}
		}
	}

	inventory, err := inventoryVMINFs(guest, false, limits...)
	if err != nil {
		return fmt.Errorf("Failed to verify the VMware driver cleanup: %w", err)
	}

	for _, folded := range slices.Sorted(maps.Keys(inventory.owned)) {
		if inbox[folded] {
			continue
		}

		return fmt.Errorf("VMware driver store folder survived the VMware Tools cleanup: %s", inventory.owned[folded])
	}

	for _, item := range inventory.copies {
		if infLower(filepath.Ext(item.name)) == ".inf" {
			return fmt.Errorf("VMware published INF survived the VMware Tools cleanup: %s", item.name)
		}
	}

	return nil
}

// vmSameValues reports whether two exports of one key hold the same values.
func vmSameValues(a hiveKey, b hiveKey) bool {
	if len(a.values) != len(b.values) {
		return false
	}

	for name, value := range a.values {
		other, ok := b.values[name]
		if !ok || other.typ != value.typ || !bytes.Equal(other.data, value.data) {
			return false
		}
	}

	return true
}

// Each export is indexed by its case-insensitive relative paths.
type vmToolsRegistry map[string]map[string]hiveKey

func readVMToolsRegistry(ctx context.Context, hive string) (vmToolsRegistry, error) {
	// The whole subtree of each section, so that the check after the script sees every descendant. Windows limits a
	// key path to 512 levels.
	const fullDepth = 512

	r := vmToolsRegistry{}
	for _, root := range []string{vmProducts, vmUninstall, vmClasses, vmComponents, vmFolders, vmVendor} {
		keys, err := readHiveExport(ctx, hive, root, fullDepth, true)
		if err != nil {
			return nil, err
		}

		// A nil index distinguishes an absent section from a planned deletion.
		if len(keys) == 0 {
			r[root] = nil
			continue
		}

		index := make(map[string]hiveKey, len(keys))
		for _, key := range keys {
			index[hiveNameKey(key.path)] = key
		}

		r[root] = index
	}

	return r, nil
}

func vmToolsString(key hiveKey, name string) string {
	value, _ := key.value(name)
	text, err := value.str()
	if err != nil {
		return ""
	}

	return text
}

// vmToolsID requires a single nonzero product code across all recorded commands.
func vmToolsID(key hiveKey, requireModify bool) (string, error) {
	if vmToolsString(key, "DisplayName") != "VMware Tools" {
		return "", errors.New("DisplayName mismatch")
	}

	if vmToolsString(key, "Publisher") != vmVendor {
		return "", errors.New("Publisher mismatch")
	}

	var id string
	for _, name := range []string{"ModifyPath", "UninstallString", "QuietUninstallString"} {
		value, ok := key.value(name)
		if !ok {
			if requireModify && name == "ModifyPath" {
				return "", errors.New("Missing ModifyPath")
			}

			continue
		}

		command, err := value.stringOfType(regExpandSZ)
		code, matched := strings.CutPrefix(command, "MsiExec.exe /I")
		code = strings.ToUpper(code)
		if err != nil || !matched || !windowsGUIDRegex.MatchString(code) || code == "{00000000-0000-0000-0000-000000000000}" {
			return "", fmt.Errorf("Invalid %s command", name)
		}

		if id != "" && id != code {
			return "", errors.New("Conflicting installer commands")
		}

		id = code
	}

	if id == "" {
		return "", errors.New("Missing installer command")
	}

	return id, nil
}

func (r vmToolsRegistry) productID(code string, props hiveKey) (string, error) {
	id, err := vmToolsID(props, true)
	if err != nil {
		return "", err
	}

	if !vmPackedCode.MatchString(code) || !strings.EqualFold(packMSICode(id), code) {
		return "", errors.New("Products key does not match ModifyPath")
	}

	uninstall, ok := r[vmUninstall][hiveNameKey(id)]
	if !ok {
		return "", errors.New("Missing Uninstall entry")
	}

	other, err := vmToolsID(uninstall, false)
	if err != nil {
		return "", fmt.Errorf("Uninstall entry: %w", err)
	}

	if other != id {
		return "", errors.New("Uninstall product code mismatch")
	}

	class, registered := r[vmClasses][code]
	if registered && vmToolsString(class, "ProductName") != "VMware Tools" {
		return "", errors.New("Classes registration ProductName mismatch")
	}

	return id, nil
}

// packMSICode reverses the first three GUID fields and swaps the digits of each remaining byte.
func packMSICode(id string) string {
	digits := []byte(strings.ReplaceAll(id[1:len(id)-1], "-", ""))
	slices.Reverse(digits[:8])
	slices.Reverse(digits[8:12])
	slices.Reverse(digits[12:16])
	for i := 16; i < len(digits); i += 2 {
		digits[i], digits[i+1] = digits[i+1], digits[i]
	}

	return string(digits)
}

// plan writes only validated names and leaves the expected registry contents in r.
func (r vmToolsRegistry) plan() string {
	var b strings.Builder
	codes := map[string]bool{}
	ids := map[string]bool{}
	for _, code := range slices.Sorted(maps.Keys(r[vmProducts])) {
		if code == "" || strings.Contains(code, `\`) {
			continue
		}

		props := r[vmProducts][code+hiveNameKey(`\InstallProperties`)]
		if vmToolsString(props, "DisplayName") != "VMware Tools" {
			continue
		}

		id, err := r.productID(code, props)
		if err != nil {
			slog.Warn("Keeping unverified VMware Tools installer record", slog.String("key", r[vmProducts][code].path), slog.String("reason", err.Error()))
			continue
		}

		codes[code] = true
		ids[hiveNameKey(id)] = true
		b.WriteString("[-" + vmProducts + `\` + r[vmProducts][code].path + "]\n")
		class, registered := r[vmClasses][code]
		if registered {
			b.WriteString("[-" + vmClasses + `\` + class.path + "]\n")
		}

		b.WriteString("[-" + vmUninstall + `\` + r[vmUninstall][hiveNameKey(id)].path + "]\n")
	}

	if len(codes) == 0 {
		slog.Warn("No verified VMware Tools products found, leaving MSI records intact")
	} else {
		for _, root := range []string{vmProducts, vmClasses, vmUninstall} {
			selected := codes
			if root == vmUninstall {
				selected = ids
			}

			for path := range r[root] {
				name, _, _ := strings.Cut(path, `\`)
				if selected[name] {
					delete(r[root], path)
				}
			}
		}

		r.removeComponents(&b, codes)
		folders := r[vmFolders][""]
		names := make([]string, 0, len(folders.values))
		for name := range folders.values {
			match := vmFolderName.FindStringSubmatch(name)
			if match != nil && strings.EqualFold(match[1], `Windows\Installer`) && ids[hiveNameKey(match[2])] {
				names = append(names, name)
			}
		}

		removeVMToolsValues(&b, vmFolders, folders, names)
	}

	// The script removes these four subkeys even when no MSI product was verified.
	vendor := r[vmVendor]
	for _, name := range []string{"VMware Tools", "CbLauncher", "VMware VGAuth", "VMware Drivers"} {
		child := hiveNameKey(name)
		for path := range vendor {
			if path == child || strings.HasPrefix(path, child+`\`) {
				delete(vendor, path)
			}
		}
	}

	parent, ok := vendor[""]
	if ok && len(parent.values) == 0 && len(vendor) == 1 {
		b.WriteString("[-" + vmVendor + "]\n")
		delete(vendor, "")
	}

	return b.String()
}

func (r vmToolsRegistry) removeComponents(b *strings.Builder, codes map[string]bool) {
	components := r[vmComponents]
	hasChildren := map[string]bool{}
	for path := range components {
		parent, _, nested := strings.Cut(path, `\`)
		if nested {
			hasChildren[parent] = true
		}
	}

	for _, code := range slices.Sorted(maps.Keys(components)) {
		if !vmPackedCode.MatchString(code) {
			continue
		}

		key := components[code]
		names := make([]string, 0, len(key.values))
		for name := range key.values {
			if codes[hiveNameKey(name)] {
				names = append(names, name)
			}
		}

		path := vmComponents + `\` + key.path
		if len(names) > 0 && len(names) == len(key.values) && !hasChildren[code] {
			b.WriteString("[-" + path + "]\n")
			delete(components, code)
			continue
		}

		removeVMToolsValues(b, path, key, names)
	}
}

func removeVMToolsValues(b *strings.Builder, path string, key hiveKey, names []string) {
	if len(names) == 0 {
		return
	}

	slices.Sort(names)
	b.WriteString("[" + path + "]\n")
	for _, name := range names {
		escaped := strings.ReplaceAll(strings.ReplaceAll(name, `\`, `\\`), `"`, `\"`)
		b.WriteString(`"` + escaped + "\"=-\n")
		delete(key.values, name)
	}

	b.WriteByte('\n')
}

func (r vmToolsRegistry) verify(ctx context.Context, hive string) error {
	actual, err := readVMToolsRegistry(ctx, hive)
	if err != nil {
		return fmt.Errorf("Failed to verify VMware Tools cleanup: %w", err)
	}

	for root, expected := range r {
		for path, key := range actual[root] {
			if expected == nil && path == "" && len(key.values) == 0 {
				continue
			}

			before, ok := expected[path]
			if !ok {
				return fmt.Errorf("Unexpected registry key after VMware Tools cleanup: %s\\%s", root, key.path)
			}

			for name, value := range key.values {
				old, found := before.values[name]
				if !found {
					old, found = before.value(name)
				}

				if !found || value.typ != old.typ || !bytes.Equal(value.data, old.data) {
					return fmt.Errorf("Unexpected registry value after VMware Tools cleanup: %s\\%s %q", root, key.path, name)
				}
			}

			if len(key.values) != len(before.values) {
				return fmt.Errorf("Lost registry values during VMware Tools cleanup: %s\\%s", root, key.path)
			}
		}

		if len(actual[root]) < len(expected) {
			return fmt.Errorf("Lost registry keys during VMware Tools cleanup under %s", root)
		}
	}

	run, err := readHiveExport(ctx, hive, vmRun, 1, true)
	if err != nil {
		return fmt.Errorf("Failed to verify VMware Tools startup: %w", err)
	}

	if len(run) > 0 {
		_, found := run[0].value("VMware User Process")
		if found {
			return errors.New("VMware User Process still exists in Run")
		}
	}

	return nil
}
