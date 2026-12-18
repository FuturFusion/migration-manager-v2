#!/bin/sh

set -ex

# A loop holds its backing block device open without a sysfs holder link.
# Use explicit phases for loops and only follow holders for clone LVs.
# Mappers are listed and removed by their dm UUID: a guest controls LV names, while LVM checks UUIDs.
loops_by_ref() (
  rows=$(losetup --list --raw --noheadings --output NAME,REF)
  while read -r dev ref; do
    if [ "$ref" = "$1" ]; then
      printf '%s\n' "$dev"
    fi
  done <<EOF
$rows
EOF
)

# A device can disappear while it is listed: skip it, but fail on a device that stays and cannot be read.
mappers_by_uuid() (
  for dm in /sys/class/block/dm-*/dm; do
    if ! uuid=$(cat "$dm/uuid" 2> /dev/null); then
      [ ! -e "$dm" ] || { echo "Cannot read $dm/uuid" >&2; exit 1; }
      continue
    fi

    case "$uuid" in
      "$1"*) printf '%s\n' "$uuid" ;;
    esac
  done
)

# Visit stacked LVM devices from the top down and print their UUIDs. Never remove an unknown holder.
lv_holders() (
  for holder in "$1"/holders/*; do
    [ -e "$holder" ] || continue
    uuid=
    if [ -d "$holder/dm" ]; then
      if ! uuid=$(cat "$holder/dm/uuid" 2> /dev/null); then
        [ ! -e "$holder/dm" ] || { echo "Cannot read $holder/dm/uuid" >&2; exit 1; }
        continue
      fi

      case "$uuid" in
        LVM-*)
          lv_holders "$holder"
          printf '%s\n' "$uuid"
          continue
          ;;
      esac
    fi

    [ -e "$holder" ] || continue
    name=$(cat "$holder/dm/name" 2> /dev/null) || name=
    echo "busy: $1 held by $name (${holder##*/}) $uuid" >&2
    exit 1
  done
)

clone_lvs() (
  loops=$(loops_by_ref "$1")
  for loop in $loops; do
    disk=/sys/class/block/${loop##*/}
    lv_holders "$disk"
    for part in "$disk"p*; do
      [ -e "$part/partition" ] || continue
      lv_holders "$part"
    done
  done
)

# The mount points at or below a directory, as /proc/self/mounts writes them (escaped): only to test for mounts.
mounts_at() {
  awk -v p="$1" '$2 == p || index($2, p "/") == 1 {print $2}' /proc/self/mounts
}

# Unmount a directory and every mount below it. umount reads the mount table itself, so no escaped path is passed
# on; a mount below a directory that is no mount point is refused, not guessed.
unmount_all() {
  attempt=0
  while :; do
    left=$(mounts_at "$1") || return 1
    [ -n "$left" ] || return 0
    attempt=$((attempt + 1))
    if [ "$attempt" -gt 25 ] || ! mountpoint -q "$1"; then
      echo "Cannot unmount $1: $left" >&2
      return 1
    fi

    umount --recursive "$1" || sleep 0.4
  done
}

# Detach a loop only while it still carries the reference: a released loop number can be reused.
detach_loop() {
  ref=$(losetup --list --raw --noheadings --output REF "$2" 2> /dev/null) || return 0
  [ "$ref" = "$1" ] || return 0
  losetup -d "$2"
}

# Rescan before retrying, for about 10 s. A successful loop detach can mean autoclear is pending.
drain() (
  scan=$1
  selector=$2
  shift 2
  attempt=0
  while :; do
    attempt=$((attempt + 1))
    if [ "$attempt" -gt 2 ]; then
      sleep 0.4
    fi

    pending=$("$scan" "$selector")
    [ -n "$pending" ] || exit 0
    [ "$attempt" -lt 25 ] || break

    # A multi-PV LV can be reached from more than one partition.
    unique=$(printf '%s\n' "$pending" | awk '!seen[$0]++')
    while IFS= read -r object; do
      if ! "$@" "$object"; then
        echo "Failed to remove $object, checking again" >&2
      fi
    done <<EOF
$unique
EOF
  done

  echo "Still busy after cleanup: $pending" >&2
  exit 1
)

cleanup() {
  unmount_all /run/mount/target
  drain mappers_by_uuid MM-POSTIMPORT-discovery- dmsetup remove -u
  drain loops_by_ref mm-discovery detach_loop mm-discovery
  drain clone_lvs mm-clone-outer dmsetup remove -u
  drain loops_by_ref mm-clone-outer detach_loop mm-clone-outer
  drain mappers_by_uuid MM-POSTIMPORT-clone- dmsetup remove -u
  drain loops_by_ref mm-clone-backing detach_loop mm-clone-backing
  unmount_all /tmp/dryrun
  rm -rf /tmp/dryrun

  loops=$(loops_by_ref mm-discovery; loops_by_ref mm-clone-outer; loops_by_ref mm-clone-backing)
  mappers=$(mappers_by_uuid MM-POSTIMPORT-)
  if [ -n "$loops$mappers" ]; then
    echo "Post-import devices remain: $loops $mappers" >&2
    return 1
  fi
}

output=""
outers=""
# Build a space-delimited list of 'vg_name=src=dst'
record_mapping() {
  pk_name="${1}"
  parent="${2}"
  if [ -z "${pk_name}" ] ; then
    echo "Invalid mapping args" >&2
    return 1
  fi

  # One partition loop per clone: a disk with several VGs reuses the loop of this run, never another loop.
  loop=""
  for outer in ${outers}; do
    if [ "${outer%%=*}" = "${pk_name}" ]; then
      loop="${outer#*=}"
    fi
  done

  if [ -z "${loop}" ]; then
    loop="$(losetup -fP --show --loop-ref mm-clone-outer "/dev/mapper/clone_${pk_name}")"
    outers="${outers} ${pk_name}=${loop}"
  fi

  mapping="${parent}=/dev/${pk_name}=${loop}"
  if [ -z "${output}" ]; then
    output="${mapping}"
  else
    output="${output} ${mapping}"
  fi
}

if [ "${#}" -lt 1 ]; then
  echo "Invalid number of args: ${*}" >&2
  exit 1
fi

# If only cleanup is requested, then just cleanup and exit.
if [ "${1}" = "cleanup" ]; then
  shift 1
  cleanup
  exit
fi

# Pre-empt cleanup in case of an unclean stop.
cleanup > /dev/null

mount -t tmpfs tmpfs /tmp/dryrun --mkdir

# Allow 16 MiB plus three 4 KiB blocks per 32,576 regions for the bitset, its shadow and the index.
# Count at the smallest region size (8 sectors), capped at dm-clone's limit.
meta_bytes() {
  regions=$((($1 + 7) / 8))
  [ "${regions}" -le 2147483648 ] || regions=2147483648
  echo $((4096 * (4096 + 3 * ((regions + 32575) / 32576))))
}

# A leading zero would make shell arithmetic interpret the count as octal.
is_decimal() {
  case "$1" in
    ''|*[!0-9]*|0?*) return 1 ;;
    *) return 0 ;;
  esac
}

disk_meta_bytes() {
  sectors=$(blockdev --getsz "$1") || return 1
  if ! is_decimal "${sectors}" || [ "${sectors}" = 0 ]; then
    echo "Invalid sector count for $1: ${sectors}" >&2
    return 1
  fi

  meta_bytes "${sectors}"
}

# Check only the metadata reservation before setup. Preview writes need additional space.
need=0
for arg in "${@}" ; do
  type="${arg%%=*}"
  disk="${arg##*=}"
  if [ -z "${type}" ] || [ -z "${disk}" ] || [ "${arg}" != "${type}=${disk}" ]; then
    echo "Invalid disk or type: ${arg}" >&2
    exit 1
  fi

  if [ "${type}" != "plain" ]; then
    echo "Unknown partition type: ${type}" >&2
    exit 1
  fi

  bytes=$(disk_meta_bytes "${disk}")
  need=$((need + bytes))
done

blocks=$(stat -f -c %a /tmp/dryrun)
block_size=$(stat -f -c %S /tmp/dryrun)
if ! is_decimal "${blocks}" || ! is_decimal "${block_size}" || [ "${block_size}" = 0 ]; then
  echo "Invalid filesystem statistics for /tmp/dryrun" >&2
  exit 1
fi

free=$((blocks * block_size))
if [ "${need}" -gt "${free}" ]; then
  echo "Insufficient /tmp/dryrun space for preview clone metadata (need ${need} bytes, available ${free} bytes)" >&2
  exit 1
fi

for arg in "${@}" ; do
  type="$(echo "${arg}" | cut -d'=' -f1)"
  disk="$(echo "${arg}" | cut -d'=' -f2)"

  if [ -z "${type}" ] || [ -z "${disk}" ]; then
    echo "Invalid disk or type: ${arg}" >&2
    exit 1
  fi

  if [ "${type}" = "plain" ]; then
    # If the partition is plain, read it directly..
    src="${disk}"
    pk_name="$(readlink -f "${src}" | cut -d'/' -f3)"
    if [ -z "${pk_name}" ]; then
      exit 1
    fi

    bytes=$(disk_meta_bytes "${src}")
    dst_path="/tmp/dryrun/dst_${pk_name}.img"
    meta_path="/tmp/dryrun/meta_${pk_name}.img"
    if ! test -e "${dst_path}" ; then
      truncate -s "$(blockdev --getsize64 "${src}")" "${dst_path}"
      dst="$(losetup -f --show --loop-ref mm-clone-backing "${dst_path}")"
      fallocate -l "${bytes}" "${meta_path}"
      meta="$(losetup -f --show --loop-ref mm-clone-backing "${meta_path}")"
      # A 32 KiB region reduces clone creation time and kernel memory use.
      # Larger regions consume more tmpfs space for scattered writes.
      dmsetup create "clone_${pk_name}" --uuid "MM-POSTIMPORT-clone-${pk_name}" \
        --table "0 $(blockdev --getsz "${src}") clone ${meta} ${dst} ${src} 64 1 no_hydration"
    fi

    record_mapping "${pk_name}" ""
  else
    echo "Unknown partition type: ${type}" >&2
    exit 1
  fi
done

# Wait for the partition devices to appear.
udevadm settle > /dev/null 2>&1

# Print the resulting vg_name=src=dst mappings
printf "%s" "${output}"
