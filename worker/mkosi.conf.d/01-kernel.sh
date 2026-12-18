#!/bin/sh -eu

# The worker kernel is the vendored, unmodified kernel-builds package in worker/vendor/kernel (see its README).
# Change the release, the version, the checksum and the vendored file together. The build does not download it.
release="v7.3.8-1"
version="7.3.8-1"
amd64_sha256="1324419e4d053223382662bfd16f0e015dc8100cba458260a0f7360d43064720"

case "${1-}" in
    build)
        exit 0
        ;;
    final)
        ;;
    *)
        echo "error: unsupported prepare mode: ${1:-<missing>}" >&2
        exit 1
        ;;
esac

arch="$(mkosi-chroot dpkg --print-architecture)"
case "${arch}" in
    amd64)
        sha256="${amd64_sha256}"
        ;;
    *)
        echo "error: no vendored ${release} kernel for ${arch} in worker/vendor/kernel" >&2
        exit 1
        ;;
esac

package="linux-image-${version}-virtio-futurfusion"
asset="debian-13-${arch}-virtio-${package}_${version}_${arch}.deb"

tmpdir="$(mktemp -d)"
trap 'rm -rf "$tmpdir"' EXIT
deb="${tmpdir}/${asset}"
cp "${SRCDIR}/vendor/kernel/${asset}" "${deb}"
echo "${sha256}  ${deb}" | sha256sum -c --quiet -

deb_package="$(dpkg-deb -f "${deb}" Package)"
deb_version="$(dpkg-deb -f "${deb}" Version)"
deb_arch="$(dpkg-deb -f "${deb}" Architecture)"
if [ "${deb_package}" != "${package}" ] ||
    [ "${deb_version}" != "${version}" ] ||
    [ "${deb_arch}" != "${arch}" ]; then
    echo "error: unexpected kernel package: ${deb_package} ${deb_version} ${deb_arch}" >&2
    exit 1
fi

apt-get install --yes "${deb}"
