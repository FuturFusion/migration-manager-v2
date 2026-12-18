//go:build linux

package worker

import (
	"encoding/binary"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
)

func vmDirsRoot(t *testing.T, root string) *os.Root {
	t.Helper()
	guest, err := os.OpenRoot(root)
	require.NoError(t, err)
	t.Cleanup(func() { _ = guest.Close() })
	return guest
}

// vmCountDirReads counts directory reads in the guest without changing the production reader.
func vmCountDirReads(t *testing.T, root string, folders ...string) func() map[string]int {
	t.Helper()
	fd, err := syscall.InotifyInit1(syscall.IN_NONBLOCK | syscall.IN_CLOEXEC)
	require.NoError(t, err)
	t.Cleanup(func() { _ = syscall.Close(fd) })

	names := map[int]string{}
	for _, folder := range folders {
		wd, err := syscall.InotifyAddWatch(fd, filepath.Join(root, folder), syscall.IN_OPEN|syscall.IN_ACCESS)
		require.NoError(t, err)
		names[wd] = folder
	}

	return func() map[string]int {
		t.Helper()
		counts := map[string]int{}
		opened := map[int32]bool{}
		buf := make([]byte, 4096)
		for {
			n, err := syscall.Read(fd, buf)
			if errors.Is(err, syscall.EAGAIN) {
				return counts
			}

			if errors.Is(err, syscall.EINTR) {
				continue
			}

			require.NoError(t, err)
			data := buf[:n]
			for len(data) > 0 {
				var event syscall.InotifyEvent
				size, err := binary.Decode(data, binary.NativeEndian, &event)
				require.NoError(t, err)
				require.Equal(t, uint32(0), event.Mask&syscall.IN_Q_OVERFLOW)
				data = data[size+int(event.Len):]
				if event.Len != 0 {
					continue
				}

				// Traversal opens parents. Count only the first read after each open.
				switch {
				case event.Mask&syscall.IN_OPEN != 0:
					opened[event.Wd] = true
				case event.Mask&syscall.IN_ACCESS != 0 && opened[event.Wd]:
					counts[names[int(event.Wd)]]++
					delete(opened, event.Wd)
				}
			}
		}
	}
}

func vmDirsGuest(t *testing.T) (string, *os.Root) {
	t.Helper()
	root, before, after := vmDriverGuest(t)
	vmToolsStub(t, root, before, after)
	owned := vmHiveINF("VMware, Inc.", "*PNP0F13", "vmmouse")
	for name, text := range map[string]string{
		vmHiveRepository + "/" + vmHiveMouse + "/vmmouse.inf": owned,
		"Windows/INF/oem7.inf":                                owned,
		"Windows/INF/oem7.pnf":                                "x",
		"Windows/INF/oem8.inf":                                owned,
		"Windows/INF/oem8.PNF":                                "x",
		"Windows/INF/oem9.inf":                                vmHiveINF("Contoso, Inc", "*PNP0F13", "vmmouse"),
		"Windows/INF/oem9.pnf":                                "x",
	} {
		require.NoError(t, os.MkdirAll(filepath.Join(root, filepath.Dir(name)), 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(root, name), []byte(text), 0o600))
	}

	return root, vmDirsRoot(t, root)
}

func TestVMDirsInventory(t *testing.T) {
	root, guest := vmDirsGuest(t)
	folders := []string{
		".", "Windows", "Windows/System32", "Windows/System32/DriverStore",
		vmHiveRepository, vmHiveRepository + "/" + vmHiveMouse, "Windows/INF",
	}

	counts := vmCountDirReads(t, root, folders...)
	inventory, err := inventoryVMINFs(guest, true)
	require.NoError(t, err)
	reads := counts()
	for _, folder := range folders {
		require.Equal(t, 1, reads[folder], folder)
	}

	require.Equal(t, []string{
		"Windows/INF/oem7.pnf", "Windows/INF/oem8.PNF", "Windows/INF/oem7.inf", "Windows/INF/oem8.inf",
	}, vmRemovalNames(inventory.copies))
	require.Equal(t, vmHiveMouse, inventory.owned[hiveNameKey(vmHiveMouse)])
}

func TestVMDirsPackageListings(t *testing.T) {
	owned := vmHiveINF("VMware, Inc.", "*PNP0F13", "vmmouse")
	for _, repository := range []string{vmHiveRepository, "windows/system32/driverstore/filerepository"} {
		root := t.TempDir()
		folder := filepath.Join(repository, vmHiveMouse)
		require.NoError(t, os.MkdirAll(filepath.Join(root, folder), 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(root, folder, "vmmouse.inf"), []byte(owned), 0o600))

		dirs := newVMDirs(vmDirsRoot(t, root))
		entries, err := dirs.list(repository)
		require.NoError(t, err)
		budget := vmINFBudget
		result, err := vmClassifyFile(dirs, folder, "vmmouse.inf", &budget)
		require.NoError(t, err)
		require.Equal(t, vmINFOwned, result.owner)
		require.Equal(t, map[string][]fs.DirEntry{repository: entries}, dirs.seen)
	}
}

func TestVMDirsSharedListings(t *testing.T) {
	root := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(root, "windows/Temp/sub"), 0o700))
	dirs := newVMDirs(vmDirsRoot(t, root))
	counts := vmCountDirReads(t, root, "windows", "windows/Temp")
	for range 2 {
		dir, err := vmResolveDir(dirs, "Windows", "Temp", "sub")
		require.NoError(t, err)
		require.Equal(t, "windows/Temp/sub", dir)
	}

	require.Equal(t, map[string]int{"windows": 1, "windows/Temp": 2}, counts())
	require.NotContains(t, dirs.seen, "windows/Temp")
}

func vmDirsSpelling(mask int) string {
	path := []byte("windows/system32/driverstore")
	for i, c := range path {
		if c < 'a' || c > 'z' {
			continue
		}

		if mask&1 != 0 {
			path[i] = c - 'a' + 'A'
		}

		mask >>= 1
	}

	return string(path)
}

func TestVMDirsLimitOverrides(t *testing.T) {
	require.Equal(t, 7, vmDirMaxListings)
	require.Equal(t, 8192, vmDirMaxEntries)

	guest := vmDirsRoot(t, t.TempDir())
	defaults := vmDirLimits{listings: vmDirMaxListings, entries: vmDirMaxEntries}
	oversized := vmDirLimits{listings: 8, entries: 16384}
	require.Equal(t, defaults, newVMDirs(guest).limits)
	require.Equal(t, defaults, newVMDirs(guest, oversized).limits)

	dirs := newVMDirs(
		guest,
		vmDirLimits{listings: 2, entries: 6000},
		vmDirLimits{listings: 5, entries: 1024},
		oversized,
	)
	require.Equal(t, vmDirLimits{listings: 2, entries: 1024}, dirs.limits)
}

func TestVMDirsLimits(t *testing.T) {
	const system = "Windows/System32"

	root, guest := vmDirsGuest(t)
	for i := range vmDirMaxEntries {
		require.NoError(t, os.Mkdir(filepath.Join(root, system, fmt.Sprintf("extra%d", i)), 0o700))
	}

	dirs := newVMDirs(guest)
	counts := vmCountDirReads(t, root, system)
	var large []fs.DirEntry
	for range 2 {
		entries, err := dirs.list(system)
		require.NoError(t, err)
		require.Less(t, vmDirMaxEntries, len(entries))
		require.Empty(t, dirs.seen)
		large = entries
	}

	require.Equal(t, 2, counts()[system])

	// Serve a prefix of the real listing under each distinct spelling.
	for _, tc := range []struct {
		name string
		size int
		keep int
	}{
		{"empty", 0, vmDirMaxListings},
		{"small", 1, vmDirMaxListings},
		{"exact fit", vmDirMaxEntries / 2, 2},
		{"over budget", vmDirMaxEntries/2 + 1, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cache := newVMDirs(guest)
			var reads int
			cache.read = func(fs.FS, string) ([]fs.DirEntry, error) {
				reads++
				return large[:tc.size:tc.size], nil
			}

			for i := range 4 * vmDirMaxEntries {
				name := vmDirsSpelling(i)
				kept := min(i+1, tc.keep)
				reads = 0
				for pass := range 2 {
					entries, err := cache.list(name)
					require.NoError(t, err)
					require.Len(t, entries, tc.size)

					total := 0
					for _, listing := range cache.seen {
						total += len(listing)
					}

					require.Len(t, cache.seen, kept)
					require.Equal(t, kept*tc.size, total, name)
					want := 1
					if i >= tc.keep {
						want += pass
					}

					require.Equal(t, want, reads, name)
				}
			}
		})
	}

	for _, tc := range []struct {
		first, second int
		keepSecond    bool
	}{
		{6000, 2192, true},
		{2192, 6000, true},
		{6000, 2193, false},
		{2193, 6000, false},
	} {
		t.Run(fmt.Sprintf("%d+%d", tc.first, tc.second), func(t *testing.T) {
			first, second := vmDirsSpelling(0), vmDirsSpelling(1)
			sizes := map[string]int{first: tc.first, second: tc.second}
			cache := newVMDirs(guest)
			cache.read = func(_ fs.FS, name string) ([]fs.DirEntry, error) {
				n := sizes[name]
				return large[:n:n], nil
			}

			for _, name := range []string{first, second} {
				entries, err := cache.list(name)
				require.NoError(t, err)
				require.Len(t, entries, sizes[name])

				total := 0
				for _, listing := range cache.seen {
					total += len(listing)
				}

				require.LessOrEqual(t, total, vmDirMaxEntries)
				require.Len(t, cache.seen[first], tc.first)
			}

			if tc.keepSecond {
				require.Len(t, cache.seen[second], tc.second)
			} else {
				require.NotContains(t, cache.seen, second)
			}
		})
	}

	vmDirsComparePasses(t, root, guest)
}

func vmDirsComparePasses(t *testing.T, root string, guest *os.Root) {
	t.Helper()
	const inf = "Windows/INF"

	config := filepath.Join(root, "Windows/System32/config")
	counts := vmCountDirReads(t, root, inf)
	collect := func(reads int, limits ...vmDirLimits) (vmINFInventory, vmDriverPlan) {
		t.Helper()
		inventory, err := inventoryVMINFs(guest, true, limits...)
		require.NoError(t, err)
		require.Equal(t, reads, counts()[inf])
		plan, err := planVMDrivers(t.Context(), guest, config, limits...)
		require.NoError(t, err)
		require.Equal(t, reads, counts()[inf])
		return inventory, plan
	}

	// Without reuse, the initial listing, three INF lookups and two PNF lookups read INF six times.
	off := vmDirLimits{}
	inventory, plan := collect(1)
	fresh, uncached := collect(6, off)

	// Reads can change access times. Compare file identities before normalizing the metadata.
	match := func(want, got vmRemoval) vmRemoval {
		t.Helper()
		require.True(t, os.SameFile(want.info, got.info), want.name)
		if want.infInfo != nil || got.infInfo != nil {
			require.True(t, os.SameFile(want.infInfo, got.infInfo), want.inf)
		}

		got.info, got.infInfo = want.info, want.infInfo
		return got
	}

	matchList := func(want, got []vmRemoval) {
		t.Helper()
		require.Len(t, got, len(want))
		for i := range want {
			got[i] = match(want[i], got[i])
		}
	}

	for key, item := range fresh.folders {
		fresh.folders[key] = match(inventory.folders[key], item)
	}

	matchList(inventory.copies, fresh.copies)
	require.Equal(t, inventory, fresh)
	matchList(plan.early, uncached.early)
	matchList(plan.late, uncached.late)
	require.Equal(t, plan, uncached)

	err := plan.auditFiles(t.Context(), guest, config)
	require.ErrorContains(t, err, "VMware driver file survived the VMware Tools cleanup: Windows/INF/oem7.pnf")
	other := uncached.auditFiles(t.Context(), guest, config, off)
	require.Error(t, other)
	require.Equal(t, err.Error(), other.Error())

	require.NoError(t, vmRemove(guest, plan.early))
	t.Setenv("VM_PHASE", "after")
	require.NoError(t, vmRemove(guest, plan.late))

	// The audit checks four removed files and inventories the one remaining INF.
	counts = vmCountDirReads(t, root, inf)
	require.NoError(t, plan.auditFiles(t.Context(), guest, config))
	require.Equal(t, 2, counts()[inf])
	require.NoError(t, uncached.auditFiles(t.Context(), guest, config, off))
	require.Equal(t, 6, counts()[inf])
}

func TestVMDirsAudit(t *testing.T) {
	for _, n := range []int{1, 50} {
		t.Run(fmt.Sprintf("%d removals", n), func(t *testing.T) {
			root := t.TempDir()
			last := vmHiveRepository + "/" + vmHiveMouse
			require.NoError(t, os.MkdirAll(filepath.Join(root, last), 0o700))
			guest := vmDirsRoot(t, root)

			// The last entry stops the audit before its separate inventory.
			var p vmDriverPlan
			for i := 1; i < n; i++ {
				p.early = append(p.early, vmRemoval{name: fmt.Sprintf("%s/removed%d.ini", vmHiveRepository, i)})
			}

			p.late = []vmRemoval{{name: last}}
			counts := vmCountDirReads(t, root, ".", "Windows", "Windows/System32", "Windows/System32/DriverStore", vmHiveRepository)
			err := p.auditFiles(t.Context(), guest, filepath.Join(root, "Windows/System32/config"))
			require.ErrorContains(t, err, "VMware driver file survived the VMware Tools cleanup: "+last)
			require.Equal(t, map[string]int{
				".": 1, "Windows": 1, "Windows/System32": 1, "Windows/System32/DriverStore": 1, vmHiveRepository: 1,
			}, counts())
		})
	}
}

func TestVMDirsAuditDriverSubfolders(t *testing.T) {
	const n = 100

	root := t.TempDir()
	folders := make([]string, 0, 1+n)
	folders = append(folders, vmSystemDrivers)
	want := map[string]int{vmSystemDrivers: 1}
	for i := range n {
		folder := filepath.Join(vmSystemDrivers, fmt.Sprintf("sub%d", i))
		require.NoError(t, os.MkdirAll(filepath.Join(root, folder), 0o700))
		for _, name := range []string{"vmci.sys", "vm3d.dll"} {
			require.NoError(t, os.WriteFile(filepath.Join(root, folder, name), nil, 0o600))
		}

		// Even-numbered folders are empty after both planned removals.
		if i%2 != 0 {
			require.NoError(t, os.WriteFile(filepath.Join(root, folder, "disk.sys"), nil, 0o600))
		}

		folders = append(folders, folder)
		want[folder] = 2
	}

	guest := vmDirsRoot(t, root)
	files := map[string]bool{hiveNameKey("vmci.sys"): true, hiveNameKey("vm3d.dll"): true}
	removals, err := planVMFiles(guest, files)
	require.NoError(t, err)
	require.Len(t, removals, 2*n)

	// Leave the last file in place so the audit stops before reading the hives.
	last := len(removals) - 1
	require.NoError(t, vmRemove(guest, removals[:last]))
	p := vmDriverPlan{early: removals}
	counts := vmCountDirReads(t, root, folders...)
	err = p.auditFiles(t.Context(), guest, filepath.Join(root, "Windows/System32/config"))
	require.ErrorContains(t, err, "VMware driver file survived the VMware Tools cleanup: "+removals[last].name)
	require.Equal(t, want, counts())
}

func TestVMDirsAmbiguity(t *testing.T) {
	root := t.TempDir()
	for _, path := range []string{"Windows/a.inf", "Windows/A.INF", "windows/a.inf"} {
		require.NoError(t, os.MkdirAll(filepath.Join(root, filepath.Dir(path)), 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(root, path), nil, 0o600))
	}

	dirs := newVMDirs(vmDirsRoot(t, root))
	reads := map[string]int{}
	dirs.read = func(fsys fs.FS, name string) ([]fs.DirEntry, error) {
		reads[name]++
		return fs.ReadDir(fsys, name)
	}

	for range 2 {
		dir, err := vmResolveDir(dirs, "Windows")
		require.ErrorContains(t, err, `Ambiguous folder "Windows" in "."`)
		require.Empty(t, dir)
		path, _, problem := vmFindFile(dirs, "Windows", "a.inf")
		require.Equal(t, "two files named a.inf", problem)
		require.Empty(t, path)
	}

	path, _, problem := vmFindFile(dirs, "windows", "a.inf")
	require.Empty(t, problem)
	require.Equal(t, "windows/a.inf", path)
	require.Equal(t, map[string]int{".": 1, "Windows": 1, "windows": 1}, reads)
}

func TestVMDirsRetry(t *testing.T) {
	root := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(root, "Windows"), 0o700))
	guest := vmDirsRoot(t, root)
	partial, err := fs.ReadDir(guest.FS(), ".")
	require.NoError(t, err)
	dirs := newVMDirs(guest)
	reads := 0
	dirs.read = func(fsys fs.FS, name string) ([]fs.DirEntry, error) {
		reads++
		if reads == 1 {
			return partial, os.ErrPermission
		}

		return fs.ReadDir(fsys, name)
	}

	_, err = dirs.list("Windows")
	require.ErrorIs(t, err, os.ErrPermission)
	for range 2 {
		entries, err := dirs.list("Windows")
		require.NoError(t, err)
		require.Empty(t, entries)
	}

	require.Equal(t, 2, reads)
}

func TestVMDirsAfterRemoval(t *testing.T) {
	root, guest := vmDirsGuest(t)
	config := filepath.Join(root, "Windows/System32/config")
	p, err := planVMDrivers(t.Context(), guest, config)
	require.NoError(t, err)
	require.Len(t, p.early, 4)
	require.Equal(t, []string{vmHiveRepository + "/" + vmHiveMouse}, vmRemovalNames(p.late))

	// Leave only the last published INF in place.
	require.NoError(t, vmRemove(guest, p.early[:3]))
	t.Setenv("VM_PHASE", "after")
	require.NoError(t, vmRemove(guest, p.late))
	err = p.auditFiles(t.Context(), guest, config)
	require.ErrorContains(t, err, "VMware driver file survived the VMware Tools cleanup: Windows/INF/oem8.inf")

	require.NoError(t, vmRemove(guest, p.early[3:]))
	counts := vmCountDirReads(t, root, "Windows/INF", vmHiveRepository)
	require.NoError(t, p.auditFiles(t.Context(), guest, config))
	require.Equal(t, map[string]int{"Windows/INF": 2, vmHiveRepository: 2}, counts())

	owned := vmHiveINF("VMware, Inc.", "*PNP0F13", "vmmouse")
	added := filepath.Join(root, "Windows/INF/oem12.inf")
	require.NoError(t, os.WriteFile(added, []byte(owned), 0o600))
	err = p.auditFiles(t.Context(), guest, config)
	require.ErrorContains(t, err, "VMware published INF survived the VMware Tools cleanup: Windows/INF/oem12.inf")
	require.NoError(t, os.Remove(added))

	existing := filepath.Join(root, "Windows/INF/oem9.inf")
	before, err := os.Stat(existing)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(existing, []byte(owned), 0o600))
	after, err := os.Stat(existing)
	require.NoError(t, err)
	require.Equal(t, before.Size(), after.Size())
	err = p.auditFiles(t.Context(), guest, config)
	require.ErrorContains(t, err, "VMware published INF survived the VMware Tools cleanup: Windows/INF/oem9.inf")
}

func TestVMDirsScope(t *testing.T) {
	file, err := parser.ParseFile(token.NewFileSet(), "windows_vmtools.go", nil, parser.SkipObjectResolution)
	require.NoError(t, err)

	writes := []string{
		"vmRemove", "removeVMToolsRemnants",
		"Remove", "RemoveAll", "WriteFile", "Mkdir", "MkdirAll", "Create", "OpenFile",
		"Rename", "Symlink", "Link", "Chmod", "Chown", "Chtimes", "Lchown",
	}

	var constructors, writers, order []string
	for _, decl := range file.Decls {
		fn, isFunc := decl.(*ast.FuncDecl)
		name := ""
		if isFunc {
			name = fn.Name.Name
		}

		writer := name == "vmRemove" || name == "removeVMToolsRemnants" || name == "disableVMwareTools"
		if writer {
			writers = append(writers, name)
		}

		reader := name == "inventoryVMINFs" || name == "auditFiles" || name == "vmResolveDir" ||
			name == "vmFindFile" || name == "vmClassifyFile" || name == "newVMDirs"
		if isFunc && fn.Recv != nil {
			recv := ast.Unparen(fn.Recv.List[0].Type)
			ptr, isPtr := recv.(*ast.StarExpr)
			if isPtr {
				recv = ast.Unparen(ptr.X)
			}

			id, ok := recv.(*ast.Ident)
			if ok && id.Name == "vmDirs" {
				reader = true
			}
		}

		for node := range ast.Preorder(decl) {
			call, isCall := node.(*ast.CallExpr)
			if reader && isCall {
				switch target := ast.Unparen(call.Fun).(type) {
				case *ast.Ident:
					require.NotContains(t, writes, target.Name, name)
				case *ast.SelectorExpr:
					require.NotContains(t, writes, target.Sel.Name, name)
				}
			}

			id, ok := node.(*ast.Ident)
			if !ok {
				continue
			}

			if id.Name == "newVMDirs" && (!isFunc || id != fn.Name) {
				constructors = append(constructors, name)
			}

			if writer {
				require.NotContains(t, id.Name, "vmDirs", name)
			}

			if name == "disableVMwareTools" && (id.Name == "late" || id.Name == "auditFiles") {
				order = append(order, id.Name)
			}
		}
	}

	require.ElementsMatch(t, []string{"inventoryVMINFs", "auditFiles"}, constructors)
	require.ElementsMatch(t, []string{"vmRemove", "removeVMToolsRemnants", "disableVMwareTools"}, writers)
	require.Equal(t, []string{"late", "auditFiles"}, order)
}
