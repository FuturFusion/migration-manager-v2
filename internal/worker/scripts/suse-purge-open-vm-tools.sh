#!/bin/sh

set -ex
export LC_ALL=C

# Only retry if an older zypper rejected --ignore-unknown.
rc=0
output=$(zypper --no-refresh --ignore-unknown remove -y open-vm-tools open-vm-tools-desktop 2>&1) || rc=$?
printf '%s\n' "${output}"
[ "${rc}" -ne 0 ] || exit 0
[ "${rc}" -lt 100 ] || exit "${rc}"

case "${output}" in
  *"Unknown option '--ignore-unknown'"*) ;;
  *) exit "${rc}" ;;
esac

# A failed search must not look like an empty package list.
installed() {
  list_rc=0
  list=$(zypper --no-refresh search --installed-only) || list_rc=$?
  printf '%s\n' "${list}"
  [ "${list_rc}" -eq 0 ] || [ "${list_rc}" -eq 104 ] || exit "${list_rc}"
}

installed
case "${list}" in
  *open-vm-tools-desktop*)
    zypper --no-refresh remove -y open-vm-tools-desktop
    installed
    ;;
esac

case "${list}" in
  *open-vm-tools*) zypper --no-refresh remove -y open-vm-tools ;;
esac
