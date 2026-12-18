#!/bin/bash
# Builds a Migration Manager release candidate (RC) from one commit. Run as root in the build VM:
#   scripts/release/build-rc.sh <full 40-character commit id>
# Read docs/mmv2/RELEASE.md first.
set -euo pipefail

go_version="go1.26.12"
mkosi_version="mkosi 25.3"
node_dir="/opt/node-v22.24.0-linux-x64"
node_version="v22.24.0"
yarn_version="1.22.22"
golangci_lint_version="2.16.0"
swagger_version="v0.37.0"
shellcheck_version="0.10.0"
lint_bin="/root/go/bin"
min_libnbd="1.22"
min_free_gib=10

fail() {
    echo "build-rc: $*" >&2
    exit 1
}

# A controlled environment for everything below. exec keeps the PID, so only this script's own re-exec matches.
if [ "${MMV2_RC_PID:-}" != "$$" ]; then
    exec env -i MMV2_RC_PID="$$" MMV2_REPO="${MMV2_REPO:-/root/mmv2}" MMV2_RC_ROOT="${MMV2_RC_ROOT:-/root/mmv2-rc}" \
        HOME=/root PATH="${node_dir}/bin:/usr/local/go/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin" \
        LANG=C.UTF-8 LC_ALL=C.UTF-8 TZ=UTC GOENV=off GOTOOLCHAIN=local GIT_OPTIONAL_LOCKS=0 GIT_NO_REPLACE_OBJECTS=1 \
        bash "$0" "$@"
fi
umask 022

[ "$#" -eq 1 ] || fail "usage: $0 <full 40-character commit id>"
commit="$1"
[[ "${commit}" =~ ^[0-9a-f]{40}$ ]] || fail "the commit must be a full 40-character commit id"
[ "$(id -u)" -eq 0 ] || fail "run as root"

repo="${MMV2_REPO}"
root="${MMV2_RC_ROOT}"
self="$(readlink -f "$0")"

resolved="$(git -C "${repo}" rev-parse --verify --quiet "${commit}^{commit}")" || fail "unknown commit ${commit}; fetch it first"
[ "${resolved}" = "${commit}" ] || fail "${commit} resolves to ${resolved}"
git -C "${repo}" show "${commit}:scripts/release/build-rc.sh" | cmp -s - "${self}" ||
    fail "this script differs from scripts/release/build-rc.sh of ${commit}; run that file (docs/mmv2/RELEASE.md)"

mkdir -p "${root}"
exec 9> "${root}/.build.lock"
flock -n 9 || fail "another RC build holds ${root}/.build.lock"

version="$(git -C "${repo}" show "${commit}:internal/version/version.go" | sed -n 's/^const Version string = "\([^"]*\)"$/\1/p')"
[ -n "${version}" ] || fail "no version in internal/version/version.go"
[[ "${version}" =~ ^2\.[0-9]+\.[0-9]+$ ]] || fail "the version ${version} is not 2.Y.Z (MMv2 reports major version 2)"
rc_id="${version}-rc-$(date -u +%Y%m%dT%H%M%SZ)-${commit:0:12}"
final="${root}/${rc_id}"
work="${root}/.work-${rc_id}"
for d in "${final}" "${work}" "${root}/.failed-${rc_id}"; do
    [ ! -e "${d}" ] || fail "${d} exists"
done

free_bytes="$(df --output=avail -B1 "${root}" | tail -1)"
[ "${free_bytes}" -ge $((min_free_gib * 1024 * 1024 * 1024)) ] || fail "less than ${min_free_gib} GiB free in ${root}"

src="${work}/src"
pub="${work}/pub"
kit="${pub}/kit"
evidence="${pub}/evidence"
logs="${evidence}/logs"
facts="${work}/facts.json"

# installed_packages <admin dir>: name, version and architecture of every installed package, sorted.
installed_packages() {
    dpkg-query --admindir="$1" -W -f '${db:Status-Status}\t${Package}\t${Version}\t${Architecture}\n' |
        awk -F'\t' '$1 == "installed" {print $2 "\t" $3 "\t" $4}' | LC_ALL=C sort
}

loopdev=""
mnt=""
cleanup() {
    rc=$?
    released=yes
    if [ -n "${mnt}" ]; then
        probe=0
        mountpoint -q "${mnt}" || probe=$?
        case "${probe}" in
            0) umount "${mnt}" || released=no ;;
            32) ;;
            *) released=no ;;
        esac
    fi

    if [ -n "${loopdev}" ]; then
        losetup -d "${loopdev}" || released=no
    fi

    if [ "${released}" = "no" ]; then
        echo "build-rc: could not release ${mnt} ${loopdev}; release them by hand; ${work} stays in place" >&2
        [ "${rc}" -ne 0 ] || rc=1
    elif [ "${rc}" -ne 0 ] && [ -d "${work}" ]; then
        if mv -nT "${work}" "${root}/.failed-${rc_id}" && [ ! -e "${work}" ]; then
            echo "build-rc: kept ${root}/.failed-${rc_id}" >&2
        else
            echo "build-rc: could not move ${work} to ${root}/.failed-${rc_id}" >&2
        fi
    fi

    exit "${rc}"
}
trap cleanup EXIT
mkdir "${work}"
mkdir -p "${src}" "${kit}" "${logs}"

started="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
echo "build-rc: ${rc_id}"

# Source: one archive of the commit; the build reads only its extracted copy.
git -C "${repo}" archive --format=tar "${commit}" > "${work}/src.tar"
tar -xf "${work}/src.tar" -C "${src}"
cmp -s "${src}/scripts/release/build-rc.sh" "${self}" || fail "the archived build-rc.sh differs from the running one"
for f in scripts/release/inventory.py scripts/release/ui-imports.js scripts/release/worker-digest/main.go \
    worker/mkosi.conf.d/01-kernel.sh worker/mkosi.conf.d/12-openvddk.sh worker/vendor/kernel/README; do
    [ -f "${src}/${f}" ] || fail "${f} is missing in ${commit}"
done
archived_version="$(sed -n 's/^const Version string = "\([^"]*\)"$/\1/p' "${src}/internal/version/version.go")"
[ "${archived_version}" = "${version}" ] || fail "the archived version.go differs from the commit"

# pin <file> <name>: the value of a name="value" line of an archived file.
pin() {
    python3 - "${src}/$1" "$2" "$3" <<'PY' || fail "no single valid $2 in $1"
import re, sys
lines = [l for l in open(sys.argv[1]).read().split("\n") if l.startswith(sys.argv[2] + "=")]
m = re.fullmatch(r'%s="([^"]*)"' % re.escape(sys.argv[2]), lines[0]) if len(lines) == 1 else None
if not m or not re.fullmatch(sys.argv[3], m.group(1)):
    sys.exit(1)
print(m.group(1))
PY
}

kernel_release="$(pin worker/mkosi.conf.d/01-kernel.sh release 'v[0-9]+\.[0-9]+\.[0-9]+-[0-9]+')"
kernel_version="$(pin worker/mkosi.conf.d/01-kernel.sh version '[0-9]+\.[0-9]+\.[0-9]+-[0-9]+')"
kernel_sha256="$(pin worker/mkosi.conf.d/01-kernel.sh amd64_sha256 '[0-9a-f]{64}')"
[ "${kernel_release}" = "v${kernel_version}" ] || fail "the kernel release and version pins differ"
kernel_package="linux-image-${kernel_version}-virtio-futurfusion"
kernel_asset="debian-13-amd64-virtio-${kernel_package}_${kernel_version}_amd64.deb"
# Provenance only: the build reads the vendored package (worker/vendor/kernel) and never fetches it.
kernel_url="https://github.com/FuturFusion/kernel-builds/releases/download/${kernel_release}/${kernel_asset}"
kernel_deb="${src}/worker/vendor/kernel/${kernel_asset}"
echo "${kernel_sha256}  ${kernel_deb}" | sha256sum -c --quiet - || fail "the vendored kernel package does not match its pin"
ov_version="$(pin worker/mkosi.conf.d/12-openvddk.sh version '[0-9]+\.[0-9]+\.[0-9]+')"
ov_commit="$(pin worker/mkosi.conf.d/12-openvddk.sh commit '[0-9a-f]{12}')"
ov_archive_sha256="$(pin worker/mkosi.conf.d/12-openvddk.sh archive_sha256 '[0-9a-f]{64}')"
ov_library_sha256="$(pin worker/mkosi.conf.d/12-openvddk.sh library_sha256 '[0-9a-f]{64}')"
ov_archive="${src}/worker/vendor/openvddk/openvddk-runtime-${ov_version}-${ov_commit}.tar.gz"
echo "${ov_archive_sha256}  ${ov_archive}" | sha256sum -c --quiet - || fail "the vendored OpenVDDK archive does not match its pin"

plugin_dir="${src}/worker/vendor/nbdkit-vddk-plugin"
plugin_source="debian"
if [ -e "${plugin_dir}" ]; then
    [ -f "${plugin_dir}/build.sh" ] || fail "worker/vendor/nbdkit-vddk-plugin has no build.sh"
    plugin_source="vendored"
    plugin_version="$(pin worker/vendor/nbdkit-vddk-plugin/build.sh version '[0-9]+\.[0-9]+\.[0-9]+')"
    plugin_archive_sha256="$(pin worker/vendor/nbdkit-vddk-plugin/build.sh archive_sha256 '[0-9a-f]{64}')"
    plugin_archive="${src}/worker/vendor/nbdkit-vddk-plugin/nbdkit-vddk-plugin-${plugin_version}.tar.gz"
    echo "${plugin_archive_sha256}  ${plugin_archive}" | sha256sum -c --quiet - ||
        fail "the vendored nbdkit-vddk-plugin archive does not match its pin"
fi

# Tools.
# shellcheck source=/dev/null
. /etc/os-release
if [ "${ID:-}" != "debian" ] || [ "${VERSION_ID:-}" != "13" ]; then
    fail "the build host must be Debian 13"
fi
[ "$(dpkg --print-architecture)" = "amd64" ] || fail "the build host must be amd64"
for t in git python3 objdump losetup blkid mountpoint dpkg-deb dpkg-query curl gzip flock make sudo hivexregedit; do
    command -v "${t}" > /dev/null || fail "${t} is missing"
done
if [ "$(go env GOVERSION)" != "${go_version}" ] || [ "$(go env GOROOT)" != "/usr/local/go" ]; then
    fail "Go must be ${go_version} in /usr/local/go"
fi
[ "$(mkosi --version)" = "${mkosi_version}" ] || fail "mkosi must be ${mkosi_version}"
if [ "$(command -v node)" != "${node_dir}/bin/node" ] || [ "$(node --version)" != "${node_version}" ]; then
    fail "node must be ${node_version} from ${node_dir}"
fi
[ "$(yarn --version)" = "${yarn_version}" ] || fail "yarn must be ${yarn_version}"
# make lint installs a missing linter from the network: the build accepts only the pinned ones, found first on lint_path.
lint_path="${lint_bin}:${PATH}"
for t in golangci-lint swagger shellcheck run-parts; do
    env PATH="${lint_path}" sh -c "command -v ${t}" > /dev/null || fail "${t} is missing"
done
[ "$(env PATH="${lint_path}" sh -c 'command -v golangci-lint')" = "${lint_bin}/golangci-lint" ] ||
    fail "golangci-lint must come from ${lint_bin}"
[ "$(env PATH="${lint_path}" sh -c 'command -v swagger')" = "${lint_bin}/swagger" ] || fail "swagger must come from ${lint_bin}"
golangci_lint_now="$("${lint_bin}/golangci-lint" version --short)" || fail "cannot read the golangci-lint version"
swagger_now="$("${lint_bin}/swagger" version | sed -n 's/^version: //p')" || fail "cannot read the swagger version"
shellcheck_now="$(env PATH="${lint_path}" shellcheck --version | sed -n 's/^version: //p')" ||
    fail "cannot read the shellcheck version"
[ "${golangci_lint_now}" = "${golangci_lint_version}" ] || fail "golangci-lint must be ${golangci_lint_version}"
[ "${swagger_now}" = "${swagger_version}" ] || fail "swagger must be ${swagger_version}"
[ "${shellcheck_now}" = "${shellcheck_version}" ] || fail "shellcheck must be ${shellcheck_version}"
tool_versions=()
for t in python3 objdump losetup dpkg-deb curl gzip flock tar; do
    v="$("${t}" --version 2>&1 | sed -n '1p')"
    tool_versions+=("toolchain.${t}=${v}")
done
libnbd_dev="$(dpkg-query -W -f '${Version}' libnbd-dev)" || fail "libnbd-dev is missing"
dpkg --compare-versions "${libnbd_dev}" ge "${min_libnbd}" || fail "libnbd-dev must be >= ${min_libnbd}"
installed_packages /var/lib/dpkg > "${evidence}/host-packages.tsv"
[ -s "${evidence}/host-packages.tsv" ] || fail "no package list of the build host"

export SOURCE_DATE_EPOCH
SOURCE_DATE_EPOCH="$(git -C "${repo}" show -s --format=%ct "${commit}")"
export GOOS=linux GOARCH=amd64 GOTOOLCHAIN=local GOEXPERIMENT=nojsonv2 GOFLAGS="-mod=readonly -trimpath" GOPROXY=off GONOPROXY=none

# GOPROXY=off: the build never fetches a Go module. A cold module cache stops here; RELEASE.md says how to warm it.
cd "${src}"
go mod download -json > "${logs}/go-mod-download.log" 2>&1 ||
    fail "the Go module cache lacks modules of ${commit}; warm it once as docs/mmv2/RELEASE.md says (${logs}/go-mod-download.log)"
# Verify the cached modules before make lint runs go generate with them.
go mod verify > "${logs}/go-mod-verify.log" 2>&1 || fail "go mod verify failed (${logs}/go-mod-verify.log)"

# make lint needs a git checkout: scripts/lint lists files with git, and one script passes without a repository.
# A shared clone of the commit leaves the repository unchanged and goes away with ${work}.
lint="${work}/lint"
git clone -q --shared --no-checkout "${repo}" "${lint}" || fail "cannot clone ${repo} for make lint"
git -C "${lint}" checkout -q --detach "${commit}" || fail "cannot check out ${commit} for make lint"
[ "$(git -C "${lint}" rev-parse --verify HEAD)" = "${commit}" ] || fail "the lint checkout is not ${commit}"
git -C "${lint}" ls-files -z -- ':(glob)scripts/lint/*.sh' > "${work}/lint-scripts" || fail "cannot list the lint scripts"
[ -s "${work}/lint-scripts" ] || fail "the commit has no scripts/lint/*.sh"
# make lint runs go generate, whose schema generator finds its output from its own source path: no -trimpath here.
(cd "${lint}" && PATH="${lint_path}" GOFLAGS=-mod=readonly make lint) > "${logs}/make-lint.log" 2>&1 ||
    fail "make lint failed (${logs}/make-lint.log)"
awk '/(^|[[:space:]])(fatal:|error:|git:|usage: git[ -])/ {exit 1}' "${logs}/make-lint.log" ||
    fail "git error or unreadable log during make lint (${logs}/make-lint.log)"
while IFS= read -r -d '' f; do
    grep -q -x -F "run-parts: executing ${f}" "${logs}/make-lint.log" || fail "make lint did not run ${f}"
done < "${work}/lint-scripts"

# Tests, then the builds.
CGO_ENABLED=1 go test -count=1 ./... > "${logs}/go-test.log" 2>&1 || fail "go test failed (${logs}/go-test.log)"

cd "${src}/ui"
ignore_engines="$(yarn config get ignore-engines)"
[ "${ignore_engines}" != "true" ] || fail "yarn ignores engine checks"
yarn install --frozen-lockfile --non-interactive > "${logs}/ui-install.log" 2>&1 || fail "yarn install failed"
yarn test > "${logs}/ui-test.log" 2>&1 || fail "yarn test failed (${logs}/ui-test.log)"

if [ "${plugin_source}" = "vendored" ]; then
    (cd "${plugin_dir}" && sh build.sh check) > "${logs}/plugin-check.log" 2>&1 || fail "the nbdkit-vddk-plugin gate failed"
fi

cd "${src}"
CGO_ENABLED=1 go build -o "${kit}/migration-managerd" ./cmd/migration-managerd
CGO_ENABLED=1 go build -o "${kit}/migration-manager-worker" ./cmd/migration-manager-worker
CGO_ENABLED=0 go build -o "${kit}/migration-manager" ./cmd/migration-manager
daemon_version="$("${kit}/migration-managerd" --version)" || fail "the daemon does not run"
cli_version="$("${kit}/migration-manager" --version)" || fail "the CLI does not run"
worker_version="$("${kit}/migration-manager-worker" --version)" || fail "the worker does not run"
[ "${daemon_version}" = "${version}" ] || fail "the daemon reports ${daemon_version}, not ${version}"
[ "${cli_version}" = "${version}" ] || fail "the CLI reports ${cli_version}, not ${version}"
[ "${worker_version}" = "${version}" ] || fail "the worker reports ${worker_version}, not ${version}"
# After the builds, so that every compiled module is in the module cache and has its directory.
go list -m -json all > "${evidence}/go-modules.json"

cd "${src}/ui"
yarn build > "${logs}/ui-build.log" 2>&1 || fail "yarn build failed (${logs}/ui-build.log)"
tar --sort=name --mtime="@${SOURCE_DATE_EPOCH}" --owner=0 --group=0 --numeric-owner -C dist -cf - . |
    gzip -n -9 > "${kit}/ui.tar.gz"
mkdir "${work}/ui-check"
tar -xzf "${kit}/ui.tar.gz" -C "${work}/ui-check"
diff -r dist "${work}/ui-check" > /dev/null || fail "ui.tar.gz differs from ui/dist"
python3 "${src}/scripts/release/inventory.py" files --dir "${work}/ui-check" --out "${kit}/ui-files.json" ||
    fail "the UI file list failed"
yarn -s vite build --sourcemap hidden --outDir "${work}/ui-maps" --emptyOutDir > "${logs}/ui-maps.log" 2>&1 ||
    fail "the source-map build failed"
(cd "${work}/ui-check" && find . -type f -printf '%P\n' | LC_ALL=C sort) > "${work}/ui-dist.list"
(cd "${work}/ui-maps" && find . -type f ! -name '*.map' -printf '%P\n' | LC_ALL=C sort) > "${work}/ui-maps.list"
cmp -s "${work}/ui-dist.list" "${work}/ui-maps.list" || fail "the source-map build has other files than ui.tar.gz"
while IFS= read -r f; do
    cmp -s "${work}/ui-check/${f}" "${work}/ui-maps/${f}" || fail "the source-map build differs from ui.tar.gz in ${f}"
done < "${work}/ui-dist.list"
node "${src}/scripts/release/ui-imports.js" > "${work}/ui-imports.json" || fail "the UI import scan failed"
python3 "${src}/scripts/release/inventory.py" ui-provenance --ui "${src}/ui" --maps "${work}/ui-maps" \
    --imports "${work}/ui-imports.json" --out "${evidence}/ui-dependencies.json" || fail "the UI provenance failed"

# The kernel of the image, kept as evidence: a copy of the vendored package.
cp "${kernel_deb}" "${evidence}/${kernel_asset}"
echo "${kernel_sha256}  ${evidence}/${kernel_asset}" | sha256sum -c --quiet - || fail "the kernel asset does not match its pin"
[ "$(dpkg-deb -f "${evidence}/${kernel_asset}" Package Version Architecture | tr '\n' ' ')" = \
    "Package: ${kernel_package} Version: ${kernel_version} Architecture: amd64 " ] || fail "unexpected kernel package fields"

# The worker image.
make -C "${src}/worker" > "${logs}/worker-image.log" 2>&1 || fail "the worker image build failed (${logs}/worker-image.log)"
out="${src}/worker/mkosi.output"
raw="${out}/migration-manager-worker.raw"
installed_packages "${out}/tools/var/lib/dpkg" > "${evidence}/tools-packages.tsv"
[ -s "${evidence}/tools-packages.tsv" ] || fail "the tools tree has no package list"
cp "${out}/migration-manager-worker.manifest" "${kit}/worker.manifest.json"

# Read-only inspection of the image.
loopdev="$(losetup -r -P -f --show "${raw}")"
udevadm settle
part=""
for p in "${loopdev}"p*; do
    rc=0
    fs_type="$(blkid -p -o value -s TYPE "${p}")" || rc=$?
    if [ "${rc}" -ne 0 ] && [ "${rc}" -ne 2 ]; then
        fail "blkid failed on ${p}"
    fi

    if [ "${rc}" -eq 0 ] && [ "${fs_type}" = "erofs" ]; then
        [ -z "${part}" ] || fail "more than one erofs partition in the worker image"
        part="${p}"
    fi
done
[ -n "${part}" ] || fail "no erofs partition in the worker image"
mnt="$(mktemp -d "${work}/mnt.XXXXXX")"
mount -t erofs -o ro,nodev,nosuid,noexec "${part}" "${mnt}"

# in_image PATH: the host path of PATH in the mounted image, with every link resolved inside the image.
in_image() {
    python3 "${src}/scripts/release/inventory.py" resolve --root "${mnt}" --path "$1" ||
        fail "${1} does not resolve inside the worker image"
}

image_dpkg="$(in_image /var/lib/dpkg)"
installed_packages "${image_dpkg}" > "${evidence}/image-packages.tsv"
[ -s "${evidence}/image-packages.tsv" ] || fail "the image has no package list"
python3 -c 'import json, sys
for p in json.load(open(sys.argv[1]))["packages"]:
    print("%s\t%s\t%s" % (p["name"], p["version"], p["architecture"]))' "${kit}/worker.manifest.json" | LC_ALL=C sort |
    cmp -s - "${evidence}/image-packages.tsv" || fail "the installed packages differ from the manifest"
grep -qxF "$(printf '%s\t%s\tamd64' "${kernel_package}" "${kernel_version}")" "${evidence}/image-packages.tsv" || fail "the image kernel is not the pin"
modules_dir="$(in_image "/usr/lib/modules/${kernel_version}-virtio-futurfusion")"
[ -d "${modules_dir}" ] || fail "no modules of the pinned kernel"

kitdir="$(in_image "/usr/lib/openvddk/${ov_version}")"
(cd "${kitdir}" && sha256sum -c --quiet SHA256SUMS) || fail "the installed OpenVDDK kit fails its SHA256SUMS"
echo "${ov_library_sha256}  ${kitdir}/lib/libvixDiskLib.so.8.0.3" | sha256sum -c --quiet - || fail "OpenVDDK library pin"
for f in LICENSE NOTICE THIRD-PARTY-NOTICES SBOM.spdx.json BUILD.txt SHA256SUMS; do
    tar -xzOf "${ov_archive}" "openvddk-runtime-${ov_version}-${ov_commit}/${f}" | cmp -s - "${kitdir}/${f}" ||
        fail "OpenVDDK ${f} in the image differs from the vendored archive"
done
if [ "$(readlink "${kitdir}/lib64")" != "lib" ] || [ "$(readlink "${kitdir}/lib/libvixDiskLib.so")" != "libvixDiskLib.so.8" ] ||
    [ "$(readlink "${kitdir}/lib/libvixDiskLib.so.8")" != "libvixDiskLib.so.8.0.3" ]; then
    fail "OpenVDDK library links"
fi

plugin_so="$(in_image /usr/lib/x86_64-linux-gnu/nbdkit/plugins/nbdkit-vddk-plugin.so)"
if [ "${plugin_source}" = "vendored" ]; then
    awk -F'\t' '$1 == "nbdkit-plugin-vddk" {exit 1}' "${evidence}/image-packages.tsv" ||
        fail "the Debian VDDK plugin is installed next to the vendored one"
    plugin_license="$(in_image /usr/share/doc/nbdkit-vddk-plugin/LICENSE)"
    [ -f "${plugin_license}" ] || fail "the vendored plugin LICENSE is missing"
else
    plugin_version="$(awk -F'\t' '$1 == "nbdkit-plugin-vddk" {print $2}' "${evidence}/image-packages.tsv")"
    [ -n "${plugin_version}" ] || fail "no nbdkit VDDK plugin in the image"
fi
[ -f "${plugin_so}" ] || fail "no nbdkit VDDK plugin library in the image"
plugin_installed_sha256="$(sha256sum < "${plugin_so}" | cut -d' ' -f1)"

# Every installed package has its copyright file; links are resolved inside the image, never on the build host.
python3 - "${mnt}" "${evidence}/image-packages.tsv" <<'PY' || fail "a package of the image has no copyright file"
import os
import sys

with open(sys.argv[2]) as f:
    packages = [line.split("\t")[0].split(":")[0] for line in f if line.strip()]
os.chroot(sys.argv[1])
os.chdir("/")
missing = [p for p in packages if not os.path.isfile("/usr/share/doc/%s/copyright" % p)]
if missing:
    sys.exit("no copyright file for: " + " ".join(missing))
PY

python3 "${src}/scripts/release/inventory.py" elf-check --binary "${kit}/migration-manager-worker" --root "${mnt}" \
    --out "${work}/elf-worker.json" || fail "the worker binary does not link against the image"
umount "${mnt}"
mnt=""
losetup -d "${loopdev}"
loopdev=""
python3 "${src}/scripts/release/inventory.py" elf-check --binary "${kit}/migration-managerd" --root / \
    --out "${work}/elf-daemon.json" || fail "the daemon does not link against the build host"
python3 -c 'import json, sys
out = {"worker_on_image": json.load(open(sys.argv[1]))[0], "daemon_on_build_host": json.load(open(sys.argv[2]))[0]}
json.dump(out, open(sys.argv[3], "w"), indent=2, sort_keys=True)' "${work}/elf-worker.json" "${work}/elf-daemon.json" \
    "${evidence}/elf-check.json"

# Freeze: from here only the frozen files are read.
raw_sha256="$(sha256sum < "${raw}" | cut -d' ' -f1)"
raw_size="$(stat -c %s "${raw}")"
worker_sha256="$(sha256sum < "${kit}/migration-manager-worker" | cut -d' ' -f1)"
(cd "${src}" && go run ./scripts/release/worker-digest -raw "${raw}" -binary "${kit}/migration-manager-worker") \
    > "${evidence}/worker-digest.json"
gzip -n -9 -c "${raw}" > "${kit}/migration-manager-worker.raw.gz"
gzip -t "${kit}/migration-manager-worker.raw.gz" || fail "the compressed image is damaged"
gz_sha256="$(gunzip -c "${kit}/migration-manager-worker.raw.gz" | sha256sum | cut -d' ' -f1)"
[ "${gz_sha256}" = "${raw_sha256}" ] || fail "the compressed image does not match the raw image"
worker_now="$(sha256sum < "${kit}/migration-manager-worker" | cut -d' ' -f1)"
[ "${worker_now}" = "${worker_sha256}" ] || fail "the worker binary changed"
python3 -c 'import json, sys
d = json.load(open(sys.argv[1]))
if d["raw_sha256"] != sys.argv[2] or d["binary_sha256"] != sys.argv[3]:
    sys.exit("digest inputs changed")' \
    "${evidence}/worker-digest.json" "${raw_sha256}" "${worker_sha256}" || fail "the worker digest inputs changed"
rm -f "${raw}"

tar -xOf "${work}/src.tar" "worker/vendor/openvddk/openvddk-runtime-${ov_version}-${ov_commit}.tar.gz" |
    tar -xzOf - "openvddk-runtime-${ov_version}-${ov_commit}/SBOM.spdx.json" > "${kit}/openvddk-${ov_version}.spdx.json"


# The vendored archives are read again below: check them again first.
echo "${ov_archive_sha256}  ${ov_archive}" | sha256sum -c --quiet - || fail "the vendored OpenVDDK archive changed"
if [ "${plugin_source}" = "vendored" ]; then
    echo "${plugin_archive_sha256}  ${plugin_archive}" | sha256sum -c --quiet - || fail "the vendored plugin archive changed"
fi

# Every fact comes from a checked assignment, so a failed command stops the build instead of recording "".
inv="${src}/scripts/release/inventory.py"
commit_time="$(git -C "${repo}" show -s --format=%cI "${commit}")"
tree="$(git -C "${repo}" rev-parse --verify "${commit}^{tree}")"
source_archive_sha256="$(sha256sum < "${work}/src.tar" | cut -d' ' -f1)"
script_sha256="$(tar -xOf "${work}/src.tar" scripts/release/build-rc.sh | sha256sum | cut -d' ' -f1)"
builder_host="$(hostname)"
builder_kernel="$(uname -r)"
go_now="$(go env GOVERSION)"
cc_version="$(cc --version | sed -n '1p')"
ld_version="$(ld --version | sed -n '1p')"
mkosi_now="$(mkosi --version)"
node_now="$(node --version)"
yarn_now="$(yarn --version)"
sum_go_mod="$(sha256sum < "${src}/go.mod" | cut -d' ' -f1)"
sum_go_sum="$(sha256sum < "${src}/go.sum" | cut -d' ' -f1)"
sum_package_json="$(sha256sum < "${src}/ui/package.json" | cut -d' ' -f1)"
sum_yarn_lock="$(sha256sum < "${src}/ui/yarn.lock" | cut -d' ' -f1)"
sum_manifest="$(sha256sum < "${kit}/worker.manifest.json" | cut -d' ' -f1)"
for fact in commit_time tree source_archive_sha256 script_sha256 builder_host builder_kernel go_now cc_version ld_version \
    mkosi_now node_now yarn_now sum_go_mod sum_go_sum sum_package_json sum_yarn_lock sum_manifest; do
    [ -n "${!fact}" ] || fail "the build fact ${fact} is empty"
done
plugin_test="not run"
if [ "${plugin_source}" = "vendored" ]; then
    plugin_test=pass
fi
commands="go mod download (GOPROXY=off); go mod verify; make lint (in a shared clone of the commit)"
commands="${commands}; go test -count=1 ./...; yarn install --frozen-lockfile --non-interactive; yarn test"
commands="${commands}; go list -m -json all (after the builds)"
if [ "${plugin_source}" = "vendored" ]; then
    commands="${commands}; sh worker/vendor/nbdkit-vddk-plugin/build.sh check"
fi
commands="${commands}; go build (daemon and worker CGO_ENABLED=1, CLI CGO_ENABLED=0); yarn build"
commands="${commands}; inventory.py files; vite build --sourcemap hidden (compared with ui.tar.gz); ui-imports.js"
commands="${commands}; inventory.py ui-provenance; make -C worker; image inspection"
commands="${commands}; ELF check; worker-digest; inventory.py facts, sbom, notices, build-info"
python3 "${inv}" facts --out "${facts}" \
    rc_id="${rc_id}" version="${version}" commit="${commit}" created="${started}" \
    source_date_epoch="${SOURCE_DATE_EPOCH}" commit_time="${commit_time}" tree="${tree}" \
    source_archive_sha256="${source_archive_sha256}" script_sha256="${script_sha256}" \
    builder.hostname="${builder_host}" builder.os="${PRETTY_NAME}" builder.kernel="${builder_kernel}" \
    toolchain.go="${go_now}" toolchain.goexperiment="${GOEXPERIMENT}" toolchain.goflags="${GOFLAGS}" \
    toolchain.cgo="daemon and worker 1, CLI 0" toolchain.cc="${cc_version}" \
    toolchain.ld="${ld_version}" toolchain.libnbd_dev="${libnbd_dev}" toolchain.mkosi="${mkosi_now}" \
    toolchain.node="${node_now}" toolchain.yarn="${yarn_now}" toolchain.golangci_lint="${golangci_lint_now}" \
    toolchain.swagger="${swagger_now}" toolchain.shellcheck="${shellcheck_now}" \
    inputs.go_mod="${sum_go_mod}" inputs.go_sum="${sum_go_sum}" \
    inputs.ui_package_json="${sum_package_json}" inputs.ui_yarn_lock="${sum_yarn_lock}" \
    inputs.worker_manifest="${sum_manifest}" \
    kernel.release="${kernel_release}" kernel.version="${kernel_version}" kernel.package="${kernel_package}" \
    kernel.asset="${kernel_asset}" kernel.asset_sha256="${kernel_sha256}" kernel.url="${kernel_url}" \
    openvddk.version="${ov_version}" openvddk.commit="${ov_commit}" openvddk.archive_sha256="${ov_archive_sha256}" \
    openvddk.library_sha256="${ov_library_sha256}" \
    openvddk.url="https://github.com/openvddk/openvddk/releases/download/v${ov_version}/openvddk-runtime-${ov_version}-${ov_commit}.tar.gz" \
    plugin.source="${plugin_source}" plugin.version="${plugin_version}" \
    plugin.archive_sha256="${plugin_archive_sha256:-}" plugin.installed_sha256="${plugin_installed_sha256:-}" \
    worker_image.raw_sha256="${raw_sha256}" worker_image.raw_size="${raw_size}" \
    tests.lint=pass tests.go=pass tests.ui=pass tests.plugin="${plugin_test}" \
    inspection.packages_match_manifest=yes inspection.copyright_missing=none \
    environment.PATH="${PATH}" environment.GOOS="${GOOS}" environment.GOARCH="${GOARCH}" \
    environment.GOTOOLCHAIN="${GOTOOLCHAIN}" environment.GOENV="${GOENV}" environment.GOEXPERIMENT="${GOEXPERIMENT}" \
    environment.GOFLAGS="${GOFLAGS}" environment.SOURCE_DATE_EPOCH="${SOURCE_DATE_EPOCH}" environment.LC_ALL="${LC_ALL}" \
    environment.TZ="${TZ}" environment.GOPROXY="${GOPROXY}" \
    commands="${commands}" \
    "${tool_versions[@]}"

python3 "${inv}" sbom --facts "${facts}" --kit "${kit}" --ui-provenance "${evidence}/ui-dependencies.json" \
    --manifest "${kit}/worker.manifest.json" --openvddk-sbom "${kit}/openvddk-${ov_version}.spdx.json" \
    --out "${kit}/sbom.spdx.json" || fail "the SBOM failed"
python3 "${inv}" notices --facts "${facts}" --kit "${kit}" --src "${src}" --go-list "${evidence}/go-modules.json" \
    --ui-provenance "${evidence}/ui-dependencies.json" --openvddk-archive "${ov_archive}" \
    --plugin-archive "${plugin_archive:-}" --out "${kit}/notices.tar.gz" || fail "the notices failed"

# The dependency files must still equal the archived ones.
for f in go.mod go.sum ui/package.json ui/yarn.lock; do
    tar -xOf "${work}/src.tar" "${f}" | cmp -s - "${src}/${f}" || fail "${f} changed during the build"
done

install -m 0755 "${src}/scripts/release/install-rc.sh" "${kit}/install-rc.sh"
install -m 0644 "${src}/docs/mmv2/INSTALL.md" "${kit}/INSTALL.md"
python3 "${inv}" build-info --facts "${facts}" --kit "${kit}" --evidence "${evidence}" \
    --worker-digest "${evidence}/worker-digest.json" --elf-check "${evidence}/elf-check.json" || fail "BUILD-INFO failed"
(cd "${kit}" && find . -type f -printf '%P\n' | LC_ALL=C sort | xargs -d '\n' sha256sum) > "${work}/SHA256SUMS"
mv "${work}/SHA256SUMS" "${kit}/SHA256SUMS"
(cd "${kit}" && sha256sum -c --quiet SHA256SUMS) || fail "SHA256SUMS does not verify"
anchor="$(sha256sum < "${kit}/SHA256SUMS" | cut -d' ' -f1)"

[ ! -e "${final}" ] || fail "${final} exists"
mv -nT "${pub}" "${final}"
[ ! -e "${pub}" ] || fail "${final} was not published"
rm -rf "${work}" || echo "build-rc: published; the work directory ${work} could not be removed" >&2
echo "build-rc: published ${final}"
echo "build-rc: trust digest sha256(SHA256SUMS) = ${anchor}"
