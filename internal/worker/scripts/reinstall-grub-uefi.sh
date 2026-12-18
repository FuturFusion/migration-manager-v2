#!/bin/sh

set -ex

# The UEFI fallback loader that the firmware starts when it has no boot entry.
case "$(uname -m)" in
  x86_64) loader=BOOTX64.EFI; suffix='[Xx]64' ;;
  aarch64) loader=BOOTAA64.EFI; suffix='[Aa][Aa]64' ;;
  *) exec grub-install --removable ;;
esac

# The ESP is the first of /boot/efi, /boot/EFI and /boot that is a mount point of a FAT file system.
# A mount point is on another device than its parent directory, as grub-install checks it (after symlinks).
esp=""
for dir in /boot/efi /boot/EFI /boot; do
  if [ -d "${dir}" ] &&
    dev="$(stat -L -c %d "${dir}")" &&
    parent="$(stat -L -c %d "${dir}/..")" &&
    [ "${dev}" != "${parent}" ] &&
    [ "$(stat -f -c %T "${dir}")" = "msdos" ]; then
    esp="${dir}"
    break
  fi
done

if [ -z "${esp}" ]; then
  exec grub-install --removable
fi

# Look only at the exact fallback path on the ESP. FAT names are case-insensitive.
has_loader () {
  # The suffix is a pattern, so it stays unquoted for the pathname expansion.
  # shellcheck disable=SC2231
  for file in "${esp}"/[Ee][Ff][Ii]/[Bb][Oo][Oo][Tt]/[Bb][Oo][Oo][Tt]${suffix}.[Ee][Ff][Ii]; do
    if [ -f "${file}" ] && [ -s "${file}" ]; then
      return 0
    fi
  done

  return 1
}

if has_loader; then
  exit 0
fi

grub-install --removable --efi-directory="${esp}"
if ! has_loader; then
  echo "grub-install did not create a non-empty ${esp}/EFI/BOOT/${loader}" >&2
  exit 1
fi
