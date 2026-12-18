//go:build linux

package worker

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/lxc/distrobuilder/v3/windows"
	"github.com/stretchr/testify/require"
)

func driverFixtureFiles(driver string) []string {
	names := []string{
		"driver.INF", "driver.CAT", "driver.DLL", "tool.EXE", "driver.SYS", "symbols.PDB",
		"socketsvc.EXE", "socket_native_lib_x64.DLL", "socket32lib_x86.dll", "plain_x64.dll",
		"nested/inside.sys", "nested/symbol.PDB",
	}

	for i, name := range names {
		names[i] = filepath.Join(filepath.Dir(name), driver+"-"+filepath.Base(name))
	}

	return names
}

func newWindowsDriverFixture(t *testing.T, version, architecture string) (string, string) {
	t.Helper()

	guest, media := t.TempDir(), t.TempDir()
	writeGuest(t, guest,
		"wInDoWs/iNf/", "wInDoWs/sYsTeM32/cOnFiG/",
		"wInDoWs/sYsTeM32/dRiVeRs/", "wInDoWs/sYsWoW64/")
	if version != "2k3" && version != "xp" {
		writeGuest(t, guest, "wInDoWs/sYsTeM32/dRiVeRsToRe/fIlErEpOsItOrY/")
	}

	for driver := range windows.Drivers {
		require.NoError(t, os.MkdirAll(filepath.Join(media, driver, version, architecture), 0o755))
	}

	return guest, media
}

func fillWindowsDriverFixture(t *testing.T, source, driver string) {
	t.Helper()

	writeGuest(t, source, driverFixtureFiles(driver)...)
	writeGuest(t, source, "empty/", "nested/empty/")
	inf := "[Version]\nClassGuid={4d36e97d-e325-11ce-bfc1-08002be10318}\nDriverVer=12/01/2026,1.2.3.4\n"
	require.NoError(t, os.WriteFile(filepath.Join(source, driver+"-driver.INF"), []byte(inf), 0o644))
}

func TestWindowsDriverManifestRoutes(t *testing.T) {
	for _, version := range []string{"2k25", "2k8", "2k8R2", "2k3", "xp"} {
		t.Run(version, func(t *testing.T) {
			guest, media := newWindowsDriverFixture(t, version, "amd64")
			writeGuest(t, guest, "Program Files/")
			fake := useFakeNTFS(t, guest)
			fake.acl[inodeOf(t, filepath.Join(guest, "Program Files"))] = ntfsDescriptor(true)
			for driver := range windows.Drivers {
				fillWindowsDriverFixture(t, filepath.Join(media, driver, version, "amd64"), driver)
			}

			targets, err := deriveWindowsDriverManifest(guest, media, version, "amd64")
			require.NoError(t, err)

			inf := "wInDoWs/iNf"
			drivers := "wInDoWs/sYsTeM32/dRiVeRs"
			repository := "wInDoWs/sYsTeM32/dRiVeRsToRe/fIlErEpOsItOrY"
			if version == "2k3" || version == "xp" {
				repository = inf
			}

			want := map[string]ntfsTarget{}
			add := func(name string, dir bool) {
				want[name] = ntfsTarget{name: name, dir: dir, required: true}
			}

			add("Program Files/Virtio-Win", true)
			for driver, spec := range windows.Drivers {
				oem := filepath.Join("Program Files", "Virtio-Win", driver)
				pkg := filepath.Join(repository, spec.PackageName)
				for _, name := range []string{oem, filepath.Join(oem, "nested"), pkg} {
					add(name, true)
				}

				for _, name := range driverFixtureFiles(driver) {
					add(filepath.Join(oem, name), false)
				}

				for _, name := range []string{
					"driver.INF", "driver.CAT", "driver.DLL", "tool.EXE", "driver.SYS",
					"socketsvc.EXE", "socket_native_lib_x64.DLL", "socket32lib_x86.dll", "plain_x64.dll",
				} {
					add(filepath.Join(pkg, driver+"-"+name), false)
				}

				add(filepath.Join(inf, "oem-"+driver+"-driver.INF"), false)
				for _, name := range []string{
					"driver.DLL", "driver.SYS", "socket_native_lib_x64.DLL", "socket32lib_x86.dll", "plain_x64.dll",
				} {
					name = driver + "-" + name
					add(filepath.Join(drivers, name), false)
					if slices.Contains(windows.LegacyWindowsVersions, version) {
						add(filepath.Join(inf, name), false)
					}
				}

				add(filepath.Join("wInDoWs/sYsTeM32", driver+"-socketsvc.EXE"), false)
				add(filepath.Join("wInDoWs/sYsTeM32", driver+"-socket_native_lib.dll"), false)
				add(filepath.Join("wInDoWs/sYsWoW64", driver+"-socket32lib.dll"), false)
			}

			if version == "2k3" || version == "xp" {
				name := "wInDoWs/setupapi.log.old"
				want[name] = ntfsTarget{name: name}
			}

			got := make(map[string]ntfsTarget, len(targets))
			for _, target := range targets {
				require.NotContains(t, got, target.name)
				got[target.name] = target
			}

			require.Equal(t, want, got)
		})
	}
}

func TestWindowsDriverManifestAncestorsAndRetry(t *testing.T) {
	for _, defaultSD := range []bool{false, true} {
		name := "Windows descriptor"
		if defaultSD {
			name = "F1"
		}

		t.Run(name, func(t *testing.T) {
			guest, media := newWindowsDriverFixture(t, "2k25", "amd64")
			fake := useFakeNTFS(t, guest)
			targets, err := deriveWindowsDriverManifest(guest, media, "2k25", "amd64")
			require.NoError(t, err)
			require.Empty(t, targets)
			fillWindowsDriverFixture(t, filepath.Join(media, "viosock", "2k25", "amd64"), "viosock")
			first, err := deriveWindowsDriverManifest(guest, media, "2k25", "amd64")
			require.NoError(t, err)
			require.Contains(t, first, ntfsTarget{name: "Program Files", dir: true, required: true})

			for _, target := range first {
				require.False(t, target.existed, target.name)
				name := target.name
				if target.dir {
					name += "/"
				}

				writeGuest(t, guest, name)
			}

			programFiles := inodeOf(t, filepath.Join(guest, "Program Files"))
			original := ntfsDescriptor(true)
			if defaultSD {
				original = []byte(ntfsDefaultDescriptor)
			}

			fake.acl[programFiles] = append([]byte(nil), original...)
			second, err := deriveWindowsDriverManifest(guest, media, "2k25", "amd64")
			require.NoError(t, err)
			want := make([]ntfsTarget, 0, len(first))
			for _, target := range first {
				if target.name == "Program Files" && !defaultSD {
					continue
				}

				target.existed = true
				want = append(want, target)
			}

			require.Equal(t, want, second)
			require.Empty(t, fake.order)
			require.NoError(t, protectWindowsDriverArtifacts(guest, second))
			for _, target := range second {
				require.Equal(t, driverNTFSDescriptor(target.dir), fake.acl[inodeOf(t, filepath.Join(guest, target.name))], target.name)
			}

			if !defaultSD {
				require.Equal(t, original, fake.acl[programFiles])
			}

			for _, name := range []string{
				"wInDoWs/iNf", "wInDoWs/sYsTeM32",
				"wInDoWs/sYsTeM32/dRiVeRs", "wInDoWs/sYsWoW64",
				"wInDoWs/sYsTeM32/dRiVeRsToRe/fIlErEpOsItOrY",
			} {
				_, changed := fake.acl[inodeOf(t, filepath.Join(guest, name))]
				require.False(t, changed, "%s is an anchor", name)
			}
		})
	}
}

func TestWindowsDriverManifestRecordsLinks(t *testing.T) {
	guest, media := newWindowsDriverFixture(t, "2k25", "amd64")
	fillWindowsDriverFixture(t, filepath.Join(media, "viosock", "2k25", "amd64"), "viosock")
	name := "Program Files/Virtio-Win/viosock/viosock-driver.SYS"
	writeGuest(t, guest, filepath.Dir(name)+"/")
	require.NoError(t, os.Symlink("missing.sys", filepath.Join(guest, name)))
	fake := useFakeNTFS(t, guest)
	fake.acl[inodeOf(t, filepath.Join(guest, "Program Files"))] = ntfsDescriptor(true)
	targets, err := deriveWindowsDriverManifest(guest, media, "2k25", "amd64")
	require.NoError(t, err)
	var found bool
	for _, target := range targets {
		if target.name != name {
			continue
		}

		found = true
		require.True(t, target.existed)
		require.ErrorContains(t, protectWindowsDriverArtifacts(guest, []ntfsTarget{target}), "unexpected file type")
	}

	require.True(t, found)
	require.Empty(t, fake.order)
}

func TestWindowsDriverManifestMissingInputs(t *testing.T) {
	for _, missing := range []string{"source", "syswow64", "repository"} {
		t.Run(missing, func(t *testing.T) {
			guest, media := newWindowsDriverFixture(t, "2k25", "amd64")
			path := filepath.Join(media, "viosock", "2k25", "amd64")
			switch missing {
			case "syswow64":
				path = filepath.Join(guest, "wInDoWs/sYsWoW64")
			case "repository":
				path = filepath.Join(guest, "wInDoWs/sYsTeM32/dRiVeRsToRe/fIlErEpOsItOrY")
			}

			require.NoError(t, os.Remove(path))
			_, err := deriveWindowsDriverManifest(guest, media, "2k25", "amd64")
			require.Error(t, err)
		})
	}
}
