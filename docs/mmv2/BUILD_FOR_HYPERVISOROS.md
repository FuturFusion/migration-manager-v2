# Building MMv2 for HypervisorOS

This note is for the engineers who package MMv2 as the `migration-manager` application of HypervisorOS.

## Source and releases

- Repository: `https://github.com/FuturFusion/migration-manager-v2`. Its `main` holds the upstream history of
  `FuturFusion/migration-manager` up to `v0.8.5` and the MMv2 changes on top.
- A release tag is `v2.X.Y`, published as a GitHub pre-release. The daemon, the CLI and the worker report the plain
  version `2.X.Y` (`internal/version/version.go`).
- The assets of a release are built from the tagged commit (`docs/mmv2/RELEASE.md`): `migration-manager-worker.img.gz`,
  `ui.tar.gz`, the CLI binaries (`migration-manager.<os>.<arch>`), `mmv2_<version>_install-kit.tar.gz` and
  `migration-manager_<version>_checksums.txt`.

## The app-build entry

In `app-build/applications.json` of HypervisorOS, change the `migration-manager` entry:

- `"repo": "https://github.com/FuturFusion/migration-manager-v2.git"`;
- `"version"`: the release tag, for example `"v2.0.0"`;
- keep the three build targets, `"download_ui": true`, the install targets and the clean targets.

`app-build/build-applications.py` downloads two release assets by URL. Both must come from the v2 repository:

- `ui.tar.gz`: the script builds the URL from `"https://github.com/FuturFusion/" + artifact`, with the artifact
  `migration-manager`;
- `migration-manager-worker.img.gz`: the script has the URL of `FuturFusion/migration-manager` as a fixed text.

Change both to `https://github.com/FuturFusion/migration-manager-v2/releases/download/<tag>/<asset>`. Keep the
application name `migration-manager`.

## Build settings

- Go: `go.mod` needs Go 1.26.7 or later. The release assets are built with Go 1.26.12.
- Set `GOEXPERIMENT=nojsonv2` for every build (the `Makefile` sets it; the release assets are built with it).
- The daemon and the worker binary use cgo: build them with `CGO_ENABLED=1` and `libnbd-dev` 1.22 or later. They need
  the libnbd symbol version `LIBNBD_1.22`. The CLI builds with `CGO_ENABLED=0`.
- The application image needs `libnbd0` with `LIBNBD_1.22` (Debian 13 has it). `mkosi.images/migration-manager` of
  HypervisorOS already installs `libnbd0`.

## The worker image

- Use the release asset `migration-manager-worker.img.gz`. Do not build the image in the application build.
- `make -C worker` builds it with mkosi, from a pinned kernel (`worker/vendor/kernel/`,
  `worker/mkosi.conf.d/01-kernel.sh`) and the vendored OpenVDDK runtime (`worker/vendor/openvddk/`,
  `worker/mkosi.conf.d/12-openvddk.sh`). The release build checks both pins and inspects the image
  (`scripts/release/build-rc.sh`).
- The daemon names the worker volume on a target from a digest of the raw worker image and of the installed worker
  binary (`internal/server/sys/worker_digest.go`). A new image or a new worker binary gives a new volume.

## Update rules

- Drain before an update. Stop the batches. Update only when no migration is in one of these states: creating the
  VM, background import, idle between passes, final import, post-import, worker tasks complete
  (`docs/mmv2/INSTALL.md`, section "Upgrade").
- The schema update is one-way. At its first start, MMv2 updates the database from schema 20 (stock Migration
  Manager v0.8.x) to schema 30. It keeps a copy of the stock database as `<database>.v0.8.4.bak` and writes each MMv2
  update in the table `mmv2_schema_history` (`internal/db/identity.go`).
- At every start, the daemon compares that history with its own list and refuses a database whose history after
  schema 20 is not MMv2's. An older daemon refuses the updated database ("schema version ... is more recent than
  expected ...").
- Back up the application data (`/var/lib/migration-manager`) before the first start of MMv2. The only way back to
  the stock application is a restore of that backup.
