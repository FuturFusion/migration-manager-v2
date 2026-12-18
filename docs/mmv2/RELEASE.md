# Release candidates

A release candidate (RC) is the set of files that a test installation gets: the daemon, the CLI, the worker binary,
the worker image, the web interface, an SBOM, the licence notices and a record of how they were built. One command
builds an RC from one commit. GitHub Actions are not used.

## Version

`v2.x.x` is MMv2. `v0.x` and `v1.x` are the stock Migration Manager.

The version in `internal/version/version.go` is a plain `X.Y.Z`: Aether cannot read a version with a suffix.
`scripts/release/build-rc.sh` accepts only `2.X.Y` and checks that the daemon, the CLI and the worker each report that
version with `--version`. The RC id is `<version>-rc-<UTC time>-<commit12>`.

The first beta tag is `v2.0.0`, published as a GitHub pre-release in the private repository named by
`scripts/release/release-repo`. Later versions start at `v2.0.1`. Get the coordinator's go before any draft, tag or
release.

The worker device name stays `migration-worker-<arch>-v0.8.4`, so that a newer daemon still finds the worker disk of a
VM that an older build made. The cached raw image is `/var/cache/migration-manager/worker-x86_64-v<version>.img`; the
installer selects it per kit for install, upgrade, backup and rollback.

## Build host

The build VM `mmv2-build` (Debian 13, amd64), as root, with:

- Go 1.26.12 in `/usr/local/go`, mkosi 25.3, `libnbd-dev` 1.22 or later, python3, binutils, curl, sudo;
- `libwin-hivex-perl` (it gives `hivexregedit`; the worker tests run it on real Windows hives, and fail without it);
- Node v22.24.0 in `/opt/node-v22.24.0-linux-x64` (the web interface needs Node 22.22 or later; the system Node is
  not used) and yarn 1.22.22;
- for `make lint`: golangci-lint 2.16.0 and swagger v0.37.0 in `/root/go/bin`, shellcheck 0.10.0 and run-parts from
  Debian (the build runs `make lint` in a shared git clone of the commit, because the lint scripts read the file list
  from git; it runs `make lint` with `GOFLAGS=-mod=readonly` only, because the schema generator of `go generate` finds
  its output path from its own source path, which `-trimpath` removes);
- a Go module cache with every module of the commit: the build runs with `GOPROXY=off` and never fetches a module
  (see "Warm the Go module cache" below);
- network access to the npm registry and the Debian mirror (the worker kernel and the OpenVDDK kit are vendored);
- 10 GiB free under `/root/mmv2-rc`.

The script checks each version and stops when one is different.

## Build an RC

The RC is built from a full commit id, never from a branch name. Fetch first, then run the script of that commit:

```
git -C /root/mmv2 fetch origin
id=$(git -C /root/mmv2 rev-parse origin/main)
git -C /root/mmv2 show "$id:scripts/release/build-rc.sh" > "/root/build-rc-${id:0:12}.sh"
bash "/root/build-rc-${id:0:12}.sh" "$id"
```

### Warm the Go module cache

The build runs with `GOPROXY=off`, so it stops with "the Go module cache lacks modules" when the commit needs a module
that the cache of the build VM does not have (a new or changed `go.mod` or `go.sum`). Download them once, then build:

```
git -C /root/mmv2 worktree add --detach "/root/warm-${id:0:12}" "$id"
(cd "/root/warm-${id:0:12}" && GOTOOLCHAIN=local GOFLAGS=-mod=readonly go mod download)
git -C /root/mmv2 worktree remove "/root/warm-${id:0:12}"
```

The script refuses to run when its own bytes differ from `scripts/release/build-rc.sh` of the commit. It never
changes the checkout in `/root/mmv2`: it reads the commit with `git archive`. One build takes about 15 minutes.

The script runs, and stops at the first failure: the module cache check, `make lint`, the Go and UI tests, the builds, a second UI build with hidden source maps
(to find the packages in the bundle; its bundle files must equal the shipped ones byte for byte), the worker image build, a read-only inspection of the image, a check that the
worker binary and the daemon load their libraries with the required symbol versions, the worker digest, the SBOM,
the notices and the checksums.

## Output

`/root/mmv2-rc/<version>-rc-<UTC time>-<commit12>/`:

| Path | Content |
|---|---|
| `kit/migration-managerd`, `kit/migration-manager`, `kit/migration-manager-worker` | linux amd64 binaries |
| `kit/migration-manager-worker.raw.gz` | the worker image (gzip of the raw image) |
| `kit/worker.manifest.json` | the Debian packages of the worker image |
| `kit/ui.tar.gz` | the web interface (`ui/dist`) |
| `kit/ui-files.json` | path, size and SHA-256 of each web interface file |
| `kit/sbom.spdx.json`, `kit/openvddk-0.7.6.spdx.json` | SPDX 2.3 SBOM; the OpenVDDK kit's own SBOM |
| `kit/notices.tar.gz` | licence and notice files |
| `kit/install-rc.sh` | standalone installer and maintenance commands (0755); read `kit/INSTALL.md` |
| `kit/INSTALL.md` | installation, operation and recovery instructions (0644) |
| `kit/BUILD-INFO.json` | commit, toolchain, pins, tests, the worker digest and volume name, and the size and SHA-256 of every evidence file and every kit file except itself and `SHA256SUMS` |
| `kit/SHA256SUMS` | SHA-256 of every other file in `kit/` |
| `evidence/` | logs, package lists of the build host, the tools tree and the image, the kernel package, inventories |

`kit/` is what an installation gets; `evidence/` stays with the build. A failed attempt stays in
`/root/mmv2-rc/.failed-<id>/` for diagnosis; a new attempt gets a new id.

## Trust and storage

The script prints the SHA-256 of `kit/SHA256SUMS`. Post that value in the private repository (a comment on the
release issue). Before an installation, check the received `SHA256SUMS` against the posted value, then run
`sha256sum -c SHA256SUMS` in `kit/`.

Keep a copy of each published RC in the project's release archive and check the copy with `sha256sum -c`.

## Publish a release

Run as root on `mmv2-build`, with the scripts and `release-repo` of the RC's own commit: run them from a detached
worktree of that commit (below), never from a branch. Leave GitHub Actions off and never run GoReleaser. Use a
GitHub credential with push access, so that the release listing includes drafts. Leave `MMV2_RELEASE_API` unset: it
is for loopback tests with a test credential only.

Take the trust digest from the independent release issue posting. Fetch main immediately before preparing.
The fetch updates the remote-tracking ref. Preparation uses only local data and leaves the checkout and RC alone.

```
read -r -p 'RC id: ' rc_id
read -r -p 'Full commit id of the RC: ' id
read -r -p 'Posted trust digest: ' trust
stage="/root/mmv2-stage-$rc_id"
git -C /root/mmv2 fetch --no-tags origin refs/heads/main:refs/remotes/origin/main &&
    git -C /root/mmv2 worktree add --detach "/root/rel-${id:0:12}" "$id" &&
    cd "/root/rel-${id:0:12}" &&
    scripts/release/prepare-release.sh "/root/mmv2-rc/$rc_id" "$trust" "$stage"
```

Use a new staging path outside the checkout and RC. Keep `$stage.evidence` beside it. Allow space for a private
copy of the payloads during publication. Preparation checks the kit inventory and hashes, the commit's ancestry,
time, tree and source archive, the pinned Go build, Linux amd64 byte equality and all six binaries' build settings.

Post the printed SHA-256 of `MANIFEST.json` on the release issue **before draft**. Keep that posting independently
of staging. The release body comes from `release-notes.md`. Only these ten files in `assets/` are uploaded.
Replace `<version>` with the plain version without the leading `v`.

| Asset | Contents |
|---|---|
| `migration-manager-worker.img.gz` | Byte copy of `kit/migration-manager-worker.raw.gz` |
| `ui.tar.gz` | Byte copy of `kit/ui.tar.gz` |
| `migration-manager.linux.x86_64` | Byte copy of `kit/migration-manager` |
| `migration-manager.linux.aarch64` | Linux arm64 CLI |
| `migration-manager.macos.x86_64` | Darwin amd64 CLI |
| `migration-manager.macos.aarch64` | Darwin arm64 CLI |
| `migration-manager.windows.x86_64.exe` | Windows amd64 CLI |
| `migration-manager.windows.aarch64.exe` | Windows arm64 CLI |
| `mmv2_<version>_install-kit.tar.gz` | Reproducible archive of the unchanged `kit/` |
| `migration-manager_<version>_checksums.txt` | SHA-256 of the other nine files, sorted by name |

Get the coordinator's go for **draft**. Type the approved tag as confirmation. Never create the tag by hand.

```
read -r -p 'Posted manifest SHA-256: ' manifest
read -r -p 'Approved draft tag: ' tag &&
    scripts/release/publish-release.sh draft "$stage" "$manifest" "$tag"
```

Both operations verify local files before contacting GitHub and check the private repository identity before
writing. The first published v2 tag must be `v2.0.0`. Later tags must numerically exceed every published
`v2.X.Y` tag across all pages, including pre-releases. Drafts do not count. A new draft requires an unused tag
and no matching release or draft. Keep `DRAFT.json` with staging. After reconciliation, repeat the draft command
to check that same draft, download and verify existing assets and add only missing ones. Once the draft exists,
the Git tag can be absent or resolve to the exact commit. After publication it must resolve to that commit.

Run one release operation at a time for the repository, and change no release, asset or tag on GitHub (web
interface or API) while `draft` or `publish` runs. The scripts observe GitHub during their run; they cannot exclude
another writer, so a success message reports what they observed. `publish` checks the version order again right
before the publication and refuses a draft that fails that check; that check cannot stop a change that another
writer makes after it.

In a new shell (for example on the day of the publication), set `id` and `stage` again and run
`cd "/root/rel-${id:0:12}"` before the commands below.

If a draft for the tag exists on GitHub but `DRAFT.json` does not (an interruption right after the creation of the
draft), the draft command stops. The scripts never delete anything. The coordinator may delete that draft in the
GitHub web interface, and then run the draft command again, only when all of these hold:

- no other release operation runs for the repository;
- the release is still a draft, and its tag, target commit, name and notes are those of this staging;
- it holds no asset, or only assets whose names, sizes and SHA-256 are those of `MANIFEST.json`;
- the git tag does not exist. If it exists, stop and reconcile it: never delete or force a tag.

### Coordinator checklist before publish

- Check the private repository against `scripts/release/release-repo`, the draft id against `DRAFT.json`, the tag,
  full target commit, pre-release flag and release notes (the scripts compare the notes without the CR of a CRLF
  and without white space at the end).
- Compare the kit trust digest and manifest digest with their independent postings. The copy of the trust digest
  in the notes is for convenience. Review the RC evidence and the private recipe, environment, Go metadata and hashes.
- Compare the exact ten names, sizes and downloaded hashes with `MANIFEST.json`. The draft command downloads
  every asset after uploading and prints its verified hash.
- Gate the first publication on a recorded passing HypervisorOS packaging test. Download both
  `migration-manager-worker.img.gz` and `ui.tar.gz` by those names and check UI extraction.

Get a separate go for **publish**. Type the approved tag again.

```
read -r -p 'Posted manifest SHA-256: ' manifest
read -r -p 'Approved publish tag: ' tag &&
    scripts/release/publish-release.sh publish "$stage" "$manifest" "$tag"
```

Run `publish` from the same worktree. After the publication, remove it:
`cd / && git -C /root/mmv2 worktree remove "/root/rel-${id:0:12}"`.

Publication rechecks the draft, downloads, version and tag before clearing the draft flag. It verifies the
published pre-release, downloads and tag again. A repeat succeeds without a write only for a complete match.
On a conflict, interrupted write or unexpected response URL, stop. Even publication may have succeeded.
The coordinator must reconcile GitHub with the local record before any retry. Apart from the unrecorded draft
above (deleted only by the coordinator, after those checks), never delete, replace or force a release, asset or tag
to get past a check.

For a transfer, change the one line in `scripts/release/release-repo` to the new `owner/repository` and check
the build clone's origin and credential. The scripts check the full name and privacy. They do not pin a numeric
repository id.

## Pinned inputs

| Input | Where it is pinned | How to change it |
|---|---|---|
| Worker kernel | `worker/vendor/kernel/` and `worker/mkosi.conf.d/01-kernel.sh` (release, version, amd64 SHA-256) | see `worker/vendor/kernel/README` |
| OpenVDDK kit | `worker/vendor/openvddk/` and `worker/mkosi.conf.d/12-openvddk.sh` | see `worker/vendor/openvddk/README` |
| Go toolchain, mkosi, Node, yarn, lint tools | the first lines of `scripts/release/build-rc.sh` | change the build host first, then the script |
| Licence of a Go module that ships none in its module directory | `scripts/release/licenses/<module>@<version>/` (a byte copy of the licence of its repository at that commit, and a `SOURCE` file with its URL and `SHA-256 <hash>`; the build refuses a copy whose hash is not in `SOURCE`) | when the module version changes, the RC build stops; copy the licence of the new commit and update `SOURCE` |

## Limits

- The Debian packages of the worker image come from the Debian mirror on the day of the build. Two builds of one
  commit can therefore give different worker images, and so different worker digests. The manifest of each RC records
  the exact package versions.
- The daemon needs the libnbd symbol versions that `BUILD-INFO.json` lists under `install_host` (LIBNBD_1.22 for a
  build on Debian 13). Debian 13 has them; Ubuntu 24.04 does not.
- Licence clearance for a delivery to a customer is a separate decision; the RC only records the facts.
