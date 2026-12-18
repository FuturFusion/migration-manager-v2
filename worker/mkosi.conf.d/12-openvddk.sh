#!/bin/sh -eu

# Keep the OpenVDDK pins in step with internal/migratekit/nbdkit/library.go and worker/vendor/openvddk/README.
version="0.7.6"
commit="bbfde2bf3776"
archive_sha256="3d840e6c326c9e9f7051be5b19a86ec593f5589d7b9286e55f8f936059a5e448"
library_sha256="0ee1984a15adf9c8935612467928aec699f98f44fb3e3fc1e2effbf91ffd514f"

if [ "$1" != "final" ]; then
    exit 0
fi

arch="$(mkosi-chroot dpkg --print-architecture)"
if [ "${arch}" != "amd64" ]; then
    echo "Skipping OpenVDDK ${version} on ${arch} (amd64 only)" >&2
    exit 0
fi

tmpdir="$(mktemp -d)"
trap 'rm -rf "$tmpdir"' EXIT

# Check and extract a private copy, so that the checked bytes are the extracted bytes.
cp "${SRCDIR}/vendor/openvddk/openvddk-runtime-${version}-${commit}.tar.gz" "${tmpdir}/openvddk.tar.gz"
echo "${archive_sha256}  ${tmpdir}/openvddk.tar.gz" | sha256sum -c --quiet -

dest="${BUILDROOT}/usr/lib/openvddk/${version}"
rm -rf "${dest}"
mkdir -p "${dest}"
tar -xzf "${tmpdir}/openvddk.tar.gz" --strip-components=1 -C "${dest}"

# Verify the kit as shipped: its own checksums, the pinned library, the notices and the library links.
cd "${dest}"
sha256sum -c --quiet SHA256SUMS
echo "${library_sha256}  lib/libvixDiskLib.so.8.0.3" | sha256sum -c --quiet -
for file in LICENSE NOTICE THIRD-PARTY-NOTICES SBOM.spdx.json BUILD.txt; do
    test -f "${file}"
done

test "$(readlink lib64)" = "lib"
test "$(readlink lib/libvixDiskLib.so)" = "libvixDiskLib.so.8"
test "$(readlink lib/libvixDiskLib.so.8)" = "libvixDiskLib.so.8.0.3"

# nbdkit's VDDK plugin must load the library from the kit.
plugin="$(mkosi-chroot nbdkit vddk --dump-plugin libdir="/usr/lib/openvddk/${version}")"
echo "${plugin}" | grep -qx "vddk_library_version=8"
dll="$(printf '%s\n' "${plugin}" | sed -n '/^vddk_dll=/p')"
if [ -n "${dll}" ]; then
    dll="${dll#vddk_dll=}"
    if [ -z "${dll}" ] || [ "$(mkosi-chroot readlink -f "${dll}")" != "/usr/lib/openvddk/${version}/lib/libvixDiskLib.so.8.0.3" ]; then
        echo "Unexpected nbdkit library vddk_dll=${dll}" >&2
        exit 1
    fi
fi
