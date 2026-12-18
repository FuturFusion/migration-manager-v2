//go:build linux

package worker

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/lxc/distrobuilder/v3/windows"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/logger"
)

func snapshotWindowsDriverTree(t *testing.T, root string) map[string]bool {
	t.Helper()

	snapshot := map[string]bool{}
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}

		relative, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}

		if relative != "." {
			snapshot[relative] = entry.IsDir()
		}

		return nil
	})
	require.NoError(t, err)

	return snapshot
}

// This exercises the pinned dependency; routing changes require an explicit manifest review.
func TestWindowsDriverManifestDistrobuilderDrift(t *testing.T) {
	_, err := exec.LookPath("hivexregedit")
	if err != nil {
		bin := t.TempDir()
		script := "#!/bin/sh\n[ \"$1\" = \"--merge\" ] || exit 1\nexit 0\n"
		require.NoError(t, os.WriteFile(filepath.Join(bin, "hivexregedit"), []byte(script), 0o755))
		t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	}

	versions := []string{
		"xp", "2k3", "2k8", "2k8R2", "2k12", "2k12R2", "2k16", "2k19", "2k22", "2k25",
		"w7", "w8", "w8.1", "w10", "w11",
	}

	for _, version := range versions {
		for _, architecture := range windows.SupportedWindowsArchitectures {
			t.Run(version+"/"+architecture, func(t *testing.T) {
				guest, media := newWindowsDriverFixture(t, version, architecture)
				writeGuest(t, guest, "Program Files/")
				fake := useFakeNTFS(t, guest)
				fake.acl[inodeOf(t, filepath.Join(guest, "Program Files"))] = ntfsDescriptor(true)
				if version == "2k3" || version == "xp" {
					writeGuest(t, guest, "wInDoWs/setupapi.log")
				}

				for driver := range windows.Drivers {
					fillWindowsDriverFixture(t, filepath.Join(media, driver, version, architecture), driver)
				}

				before := snapshotWindowsDriverTree(t, guest)
				targets, err := deriveWindowsDriverManifest(guest, media, version, architecture)
				require.NoError(t, err)
				repack := windows.NewRepackUtil(t.TempDir(), t.Context(), logger.SlogBackedLogrus())
				repack.SetWindowsVersionArchitecture(version, architecture)
				require.NoError(t, repack.InjectDrivers(guest, media))
				after := snapshotWindowsDriverTree(t, guest)
				created := map[string]bool{}
				for name, dir := range after {
					_, present := before[name]
					if !present {
						created[name] = dir
					}
				}

				expected := map[string]bool{}
				for _, target := range targets {
					_, existed := before[target.name]
					require.Equal(t, existed, target.existed, target.name)
					dir, present := after[target.name]
					if target.required {
						require.True(t, present, "%s is required", target.name)
					}

					if present {
						require.Equal(t, target.dir, dir, target.name)
						if !existed {
							expected[target.name] = target.dir
						}
					}
				}

				require.Equal(t, expected, created)
				retry, err := deriveWindowsDriverManifest(guest, media, version, architecture)
				require.NoError(t, err)
				for i := range targets {
					_, present := after[targets[i].name]
					targets[i].existed = present
				}

				require.Equal(t, targets, retry)
				require.NoError(t, repack.InjectDrivers(guest, media))
				require.Equal(t, after, snapshotWindowsDriverTree(t, guest))
			})
		}
	}
}

func TestWindowsDriverProtectionPlacement(t *testing.T) {
	file, err := parser.ParseFile(token.NewFileSet(), "windows.go", nil, 0)
	require.NoError(t, err)
	var mounted *ast.FuncDecl
	for _, declaration := range file.Decls {
		function, ok := declaration.(*ast.FuncDecl)
		if ok && function.Name.Name == "injectMountedWindows" {
			mounted = function
		}
	}

	require.NotNil(t, mounted)
	calls := map[string]token.Pos{}
	for _, statement := range mounted.Body.List {
		assignment, ok := statement.(*ast.AssignStmt)
		if !ok {
			continue
		}

		for _, expression := range assignment.Rhs {
			call, ok := expression.(*ast.CallExpr)
			if !ok {
				continue
			}

			name, ok := call.Fun.(*ast.Ident)
			if ok {
				calls[name.Name] = call.Pos()
			}
		}
	}

	require.Contains(t, calls, "injectDriversHelper")
	require.Contains(t, calls, "protectWindowsDriverArtifacts")
	require.Less(t, int(calls["injectDriversHelper"]), int(calls["protectWindowsDriverArtifacts"]))
	found := map[string]bool{}
	ast.Inspect(mounted.Body, func(node ast.Node) bool {
		call, ok := node.(*ast.CallExpr)
		if !ok {
			return true
		}

		name, ok := call.Fun.(*ast.Ident)
		if ok && (name.Name == "configureWindowsAgent" || name.Name == "configureIncusAgent" || name.Name == "protectWindowsArtifacts") {
			found[name.Name] = true
			require.Less(t, int(calls["protectWindowsDriverArtifacts"]), int(call.Pos()))
		}

		return true
	})

	// The agent configuration and the artifact protection must be among the checked calls.
	require.True(t, found["configureWindowsAgent"])
	require.True(t, found["protectWindowsArtifacts"])
}
