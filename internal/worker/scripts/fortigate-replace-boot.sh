#!/bin/sh

# Replaces the boot partition of a FortiGate guest with partition 1 of a FortiGate KVM image, then copies the guest's
# own entries back. Capacity, backup integrity and config compatibility are checked before replacement. A failure after
# replacement starts restores the verified backup when safe and reports whether the restore was verified.
# MM_TEST_ROOT is for tests only: unset, the paths are the production paths.

umask 077
export LC_ALL=C

kvm_file="${1-}"
root_part="${2-}"
prefix="${MM_TEST_ROOT-}"
nbd="${prefix}/dev/nbd0"
image_part="${nbd}p1"
target="${prefix}/run/mount/target"
guest="${prefix}/run/mount/backup"

backup=""
root_dev=""
root_bytes=""
image_bytes=""
inventory=""
seen=0
connected=0
guest_mounted=0
target_mount=none
write_started=0
guest_config=0

say() {
  printf 'fortigate: %s\n' "$*" >&2
}

fail() {
  say "$1"
  exit 1
}

# size prints the byte size of a block device, a positive integer, or fails.
size() {
  bytes=$(blockdev --getsize64 "$1" 2> /dev/null) || return 1
  case "${bytes}" in
    ''|*[!0-9]*) return 1 ;;
  esac

  [ "${bytes}" -gt 0 ] || return 1
  printf '%s' "${bytes}"
}

# device_number is true for a canonical "major:minor" device number (no leading zero).
device_number() {
  case "$1" in
    *[!0-9:]*|:*|*:|*:*:*|0[0-9]*|*:0[0-9]*) return 1 ;;
    *:*) return 0 ;;
  esac

  return 1
}

# busy is true when the mount table cannot be read or has a malformed record, or when it shows the root partition or
# one of the given mount points.
busy() {
  table=$(findmnt -rn -o MAJ:MIN,TARGET) || return 0
  [ -n "${table}" ] || return 0
  while read -r majmin point extra; do
    device_number "${majmin}" && [ -z "${extra}" ] || return 0
    case "${point}" in
      /*) ;;
      *) return 0 ;;
    esac

    [ "${majmin}" != "${root_dev}" ] || return 0
    for wanted in "$@"; do
      [ "${point}" != "${wanted}" ] || return 0
    done
  done <<EOF
${table}
EOF

  return 1
}

exists() {
  [ -e "$1" ] || [ -L "$1" ]
}

# backup_sized is true when the backup is a regular file of exactly the size of the root partition.
backup_sized() {
  [ ! -L "${backup}" ] && [ -f "${backup}" ] || return 1
  backup_bytes=$(stat -c %s -- "${backup}") || return 1
  [ "${backup_bytes}" = "${root_bytes}" ]
}

# restore runs only from finish, the EXIT trap, which shellcheck cannot follow.
# shellcheck disable=SC2317
restore() {
  if [ "${target_mount}" != none ] || busy; then
    say "NOT restored (destination mounted or unverifiable), backup ${backup}"
    return
  fi

  if ! backup_sized; then
    say "NOT restored (backup invalid), backup ${backup}"
    return
  fi

  if ! dd if="${backup}" of="${root_part}" bs=1M conv=fsync,notrunc status=none; then
    say "NOT restored (restore copy failed), backup ${backup}"
    return
  fi

  if ! cmp -s -- "${backup}" "${root_part}"; then
    say "NOT restored (restore verification failed), backup ${backup}"
    return
  fi

  say "restored and verified"
  rm -f -- "${backup}" || say "cannot remove backup ${backup}"
}

# finish runs once on every exit: it releases what this run acquired and, after a failed write, restores the partition.
# It runs from the EXIT trap below, which shellcheck cannot follow.
# shellcheck disable=SC2317
finish() {
  trap '' HUP INT TERM
  trap - EXIT
  rc=$1

  if [ "${target_mount}" != none ]; then
    if umount "${target}"; then
      target_mount=none
    else
      say "cannot unmount ${target}"
      [ "${rc}" -ne 0 ] || rc=1
    fi
  fi

  if [ "${guest_mounted}" = 1 ]; then
    if umount "${guest}"; then
      guest_mounted=0
    else
      say "cannot unmount ${guest}"
      [ "${rc}" -ne 0 ] || rc=1
    fi
  fi

  if [ "${connected}" = 1 ]; then
    if qemu-nbd --disconnect "${nbd}" > /dev/null; then
      connected=0
    else
      say "cannot disconnect ${nbd}"
      [ "${rc}" -ne 0 ] || rc=1
    fi
  fi

  if [ "${write_started}" = 1 ] && [ "${rc}" -ne 0 ]; then
    restore
  elif [ -n "${backup}" ]; then
    rm -f -- "${backup}" || say "cannot remove backup ${backup}"
  fi

  exit "${rc}"
}

trap 'finish $?' EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

if [ -z "${kvm_file}" ] || [ -z "${root_part}" ]; then
  fail "missing image or destination"
fi

root_dev=$(stat -Lc '%Hr:%Lr' -- "${root_part}") || fail "invalid or unavailable destination"
device_number "${root_dev}" || fail "invalid or unavailable destination"
root_bytes=$(size "${root_part}") || fail "invalid or unavailable destination"
if busy "${target}" "${guest}"; then
  fail "destination or mount point busy or unverifiable"
fi

modprobe nbd || fail "cannot load nbd"
qemu-nbd --read-only --connect "${nbd}" "${kvm_file}" > /dev/null || fail "cannot connect image read-only"
connected=1

tries=0
until image_bytes=$(size "${image_part}"); do
  tries=$((tries + 1))
  [ "${tries}" -lt 50 ] || fail "image partition not ready"
  sleep 0.1
done

if [ "${image_bytes}" -gt "${root_bytes}" ]; then
  fail "image partition (${image_bytes} bytes) exceeds destination capacity (${root_bytes} bytes)"
fi

# A verified copy of the whole partition, before anything is written.
backup=$(mktemp "${prefix}/tmp/fortigate-boot.XXXXXXXXXX") || fail "cannot create backup"
dd if="${root_part}" of="${backup}" bs=1M conv=fsync status=none || fail "backup copy failed"
backup_sized || fail "backup verification failed"
cmp -s -- "${root_part}" "${backup}" || fail "backup verification failed"

mkdir -p "${guest}" "${target}" || fail "cannot create mount points"
mount -o loop,ro,nodev,nosuid,noexec "${backup}" "${guest}" || fail "cannot mount backup"
guest_mounted=1

# Every top-level guest entry, read once: "c" for config, "x" for any other name.
# Commands that read guest entries keep their own messages quiet: the names in them are guest data.
inventory=$(find -P "${guest}" -mindepth 1 -maxdepth 1 \( -name config -printf c -o -printf x \) 2> /dev/null) || fail "cannot enumerate guest"

# A FortiGate boot partition has a few top-level entries. The limit keeps the copy loop after the write small, so it
# cannot run out of memory and end without its rollback.
[ "${#inventory}" -le 4096 ] || fail "too many guest entries (${#inventory})"
case "${inventory}" in
  *c*)
    if [ ! -d "${guest}/config" ] || [ -L "${guest}/config" ]; then
      fail "unsupported guest config"
    fi

    odd=$(find -P "${guest}/config" ! -type d ! -type f ! -type l -print -quit 2> /dev/null) || fail "cannot inspect guest config"
    [ -z "${odd}" ] || fail "unsupported guest config"
    guest_config=1
    ;;
esac

# The guest configuration is never replaced: an image that has its own config is refused before the write.
mount -o ro,nodev,nosuid,noexec "${image_part}" "${target}" || fail "cannot mount image read-only"
target_mount=image
if [ "${guest_config}" = 1 ] && exists "${target}/config"; then
  fail "config collision: the FortiGate image already contains config"
fi

umount "${target}" || fail "cannot unmount image"
target_mount=none

if busy; then
  fail "destination busy or unverifiable"
fi

write_started=1
dd if="${image_part}" of="${root_part}" bs=1M conv=fsync,notrunc status=none || fail "replacement copy failed"
cmp -s -n "${image_bytes}" -- "${image_part}" "${root_part}" || fail "replacement verification failed"

mount -o nodev,nosuid,noexec "${root_part}" "${target}" || fail "cannot mount destination"
target_mount=destination

# Copy back the guest entries that the image does not have. The image keeps its own entries, and extract.flag (the
# image's request to extract its archives on the first boot) is never copied back.
for src in "${guest}"/* "${guest}"/.[!.]* "${guest}"/..?*; do
  exists "${src}" || continue
  seen=$((seen + 1))
  name=${src##*/}
  [ "${name}" != extract.flag ] || continue
  if exists "${target}/${name}"; then
    [ "${name}" != config ] || fail "config collision in the written image"
    continue
  fi

  cp -aT -- "${src}" "${target}/${name}" 2> /dev/null || fail "guest entry restore failed"
done

[ "${seen}" -eq "${#inventory}" ] || fail "guest entry restore failed: ${seen} of ${#inventory} entries found"

if [ "${guest_config}" = 1 ]; then
  if [ ! -d "${target}/config" ] || [ -L "${target}/config" ]; then
    fail "config verification failed"
  fi

  diff -r --no-dereference -- "${guest}/config" "${target}/config" > /dev/null 2>&1 || fail "config verification failed"
fi

rm -rf -- "${target}/extract.flag" || fail "cannot remove extract.flag"
! exists "${target}/extract.flag" || fail "cannot verify extract.flag removal"
sync -f -- "${target}" || fail "destination sync failed"

umount "${target}" || fail "cannot unmount destination"
target_mount=none
umount "${guest}" || fail "cannot unmount backup"
guest_mounted=0
qemu-nbd --disconnect "${nbd}" > /dev/null || fail "cannot disconnect image"
connected=0

exit 0
