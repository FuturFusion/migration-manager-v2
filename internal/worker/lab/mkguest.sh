#!/bin/bash
# Builds a guest layout on the lab VM's disks with serial incus_root (and incus_disk1 for lvm2), with a copy of the
# lab VM's own Linux root. DESTROYS those disks. Leaves everything unmounted and inactive.
# usage: mkguest.sh <plain|efi|lvm|lvm2|mixed|btrfs|btrfs5|btrfstop|mbr|dirtyext4|dirtyxfs>
set -euo pipefail
export LC_ALL=C
[[ $EUID == 0 && ${MM_LAB:-} == 1 && -n ${MM_LAB_DISKS:-} ]] || exit 1
L=$1
case "$L" in
  plain|efi|lvm|lvm2|mixed|btrfs|btrfs5|btrfstop|mbr|dirtyext4|dirtyxfs) ;;
  *) echo "Unknown layout: $L" >&2; exit 1 ;;
esac

disk() { lsblk -dno PATH,SERIAL | awk -v s="$1" '$2==s {print $1}'; }
D=$(disk incus_root)
[ -b "$D" ] || { echo "NO incus_root DISK"; exit 1; }
[[ " $MM_LAB_DISKS " == *" $D "* ]] || exit 1
E=""
if [[ $L == lvm2 ]]; then
  E=$(disk incus_disk1)
  [[ -b $E && $E != "$D" ]] || exit 1
  [[ " $MM_LAB_DISKS " == *" $E "* ]] || exit 1
fi

# Deactivate the lab volume groups; a partial group (a PV on a wiped disk) refuses vgchange, so check the result.
deactivate() {
  vgchange -q -a n gvg dvg > /dev/null 2>&1 || true
  if dmsetup ls | grep -Eq '^(gvg|dvg)-'; then
    echo "LAB VOLUME GROUP STILL ACTIVE" >&2
    exit 1
  fi
}

# A partition node that a write raced with a partition re-read can be left as a plain file in /dev.
fix_nodes() {
  local p
  for p in "$1"?*; do
    if [[ $p =~ ^"$1"[1-9][0-9]*$ && -f $p && ! -L $p ]]; then
      rm -f "$p"
    fi
  done

  udevadm trigger --action=add "$1"
  udevadm settle
}

M=/mnt/guest

# Clean state: nothing of an earlier build may stay mounted or active.
for i in 1 2 3 4 5 6 7 8; do
  m=$(awk '$2 ~ "^/mnt/guest" {print $2}' /proc/mounts | sort -r | head -1)
  [ -z "$m" ] && break
  umount "$m"
done
# A disk that still has a stacked device (an array, a mapping) is refused: a wipe could write through it elsewhere.
no_holders() {
  local s h
  for s in "/sys/class/block/$(basename "$1")" "/sys/class/block/$(basename "$1")/$(basename "$1")"*; do
    [[ -d $s/holders ]] || continue
    for h in "$s"/holders/*; do
      if [[ -e $h ]]; then
        echo "DISK IN USE $1: $(basename "$s") is held by $(basename "$h")" >&2
        exit 1
      fi
    done
  done
}

# The partitions of the disk itself, from sysfs: never a device stacked on it.
direct_parts() {
  local s
  for s in "/sys/class/block/$(basename "$1")/$(basename "$1")"*; do
    if [[ -e $s/partition ]]; then
      echo "/dev/$(basename "$s")"
    fi
  done
}

deactivate
# Every disk of the inventory is wiped: an old layout on a disk that this layout does not use would stay visible.
read -r -a inventory <<< "$MM_LAB_DISKS"
for d in "${inventory[@]}"; do
  no_holders "$d"
  blockdev --setrw "$d"
  fix_nodes "$d"
  parts=$(direct_parts "$d")
  for p in $parts; do
    [[ -b $p ]] || exit 1
    wipefs -a -q -f "$p"
  done

  wipefs -a -q -f "$d" || { echo "DISK BUSY $d"; exit 1; }
done

case "$L" in
  mbr) printf 'label: dos\n%s1 : start=2048, size=614400, type=83\n%s2 : start=616448, type=5\n%s5 : start=618496, type=83\n' "$D" "$D" "$D" | sfdisk -q "$D" > /dev/null ;;
  mixed) printf 'label: gpt\nsize=300M\nsize=3000M\n,\n' | sfdisk -q "$D" > /dev/null ;;
  efi) printf 'label: gpt\nsize=300M, type=C12A7328-F81F-11D2-BA4B-00A0C93EC93B\n,\n' | sfdisk -q "$D" > /dev/null ;;
  *) printf 'label: gpt\nsize=300M\n,\n' | sfdisk -q "$D" > /dev/null ;;
esac
udevadm settle
P1=${D}1; P2=${D}2; [ "$L" = mbr ] && P2=${D}5
[ -b "$P1" ] && [ -b "$P2" ] || { echo "PARTITIONS MISSING"; exit 1; }
if [ "$L" = efi ]; then mkfs.vfat -n ESP "$P1" > /dev/null; else mkfs.ext4 -q -F "$P1"; fi
mkdir -p $M
case "$L" in
  plain|mbr|efi|dirtyext4) mkfs.ext4 -q -F "$P2"; mount "$P2" $M ;;
  dirtyxfs) mkfs.xfs -q -f "$P2"; mount "$P2" $M ;;
  lvm) pvcreate -q -ff -y "$P2" > /dev/null; vgcreate -q gvg "$P2" > /dev/null
       lvcreate -q -y -n root -L 3500M gvg > /dev/null; lvcreate -q -y -n var -l 100%FREE gvg > /dev/null
       mkfs.xfs -q -f /dev/gvg/root; mkfs.ext4 -q -F /dev/gvg/var; mount /dev/gvg/root $M; mkdir -p $M/var; mount /dev/gvg/var $M/var ;;
  lvm2) [ -b "$E" ] || { echo "NO incus_disk1 DISK"; exit 1; }
        pvcreate -q -ff -y "$P2" "$E" > /dev/null; vgcreate -q gvg "$P2" "$E" > /dev/null
        lvcreate -q -y -n root -l 100%PVS gvg "$P2" > /dev/null; lvcreate -q -y -n var -l 100%PVS gvg "$E" > /dev/null
        mkfs.ext4 -q -F /dev/gvg/root; mkfs.xfs -q -f /dev/gvg/var; mount /dev/gvg/root $M; mkdir -p $M/var; mount /dev/gvg/var $M/var ;;
  mixed) P3=${D}3; pvcreate -q -ff -y "$P3" > /dev/null; vgcreate -q dvg "$P3" > /dev/null
         lvcreate -q -y -n var -l 100%FREE dvg > /dev/null; mkfs.ext4 -q -F "$P2"; mkfs.ext4 -q -F /dev/dvg/var
         mount "$P2" $M; mkdir -p $M/var; mount /dev/dvg/var $M/var ;;
  btrfs) mkfs.btrfs -q -f "$P2"; mount "$P2" $M; btrfs -q subvolume create $M/@ > /dev/null
         sid=$(btrfs subvolume list $M | awk '/ path @$/ {print $2}'); btrfs subvolume set-default "$sid" $M; umount $M; mount "$P2" $M ;;
  btrfs5) mkfs.btrfs -q -f "$P2"; mount "$P2" $M; btrfs -q subvolume create $M/@ > /dev/null
          umount $M; mount -o subvol=@ "$P2" $M ;;
  btrfstop) mkfs.btrfs -q -f "$P2"; mount "$P2" $M ;;
  *) echo "unknown layout"; exit 1 ;;
esac
if [ "$L" = efi ]; then mkdir -p $M/boot/efi; mount "$P1" $M/boot/efi; else mkdir -p $M/boot; mount "$P1" $M/boot; fi
rsync -aqx --exclude=/proc --exclude=/sys --exclude=/dev --exclude=/run --exclude=/tmp --exclude=/mnt --exclude=/root/* --exclude=/var/cache/apt/archives / $M/
mkdir -p $M/proc $M/sys $M/dev $M/run $M/tmp $M/mnt
[ "$L" = efi ] || rsync -aqx /boot/ $M/boot/
U1=$(blkid -o value -s UUID "$P1"); U2=$(blkid -o value -s UUID "$P2")
case "$L" in
  plain|mbr|dirtyext4) printf 'UUID=%s / ext4 defaults 0 1\nUUID=%s /boot ext4 defaults 0 2\n' "$U2" "$U1" > $M/etc/fstab ;;
  dirtyxfs) printf 'UUID=%s / xfs defaults 0 1\nUUID=%s /boot ext4 defaults 0 2\n' "$U2" "$U1" > $M/etc/fstab ;;
  efi) printf 'UUID=%s / ext4 defaults 0 1\nUUID=%s /boot/efi vfat umask=0077 0 1\n' "$U2" "$U1" > $M/etc/fstab ;;
  lvm|lvm2) printf '/dev/mapper/gvg-root / %s defaults 0 1\nUUID=%s /boot ext4 defaults 0 2\n/dev/mapper/gvg-var /var %s defaults 0 2\n' \
       "$( [ "$L" = lvm ] && echo xfs || echo ext4)" "$U1" "$( [ "$L" = lvm ] && echo ext4 || echo xfs)" > $M/etc/fstab ;;
  mixed) printf 'UUID=%s / ext4 defaults 0 1\nUUID=%s /boot ext4 defaults 0 2\n/dev/mapper/dvg-var /var ext4 defaults 0 2\n' "$U2" "$U1" > $M/etc/fstab ;;
  btrfs|btrfs5) printf 'UUID=%s / btrfs subvol=@ 0 0\nUUID=%s /boot ext4 defaults 0 2\n' "$U2" "$U1" > $M/etc/fstab ;;
  btrfstop) printf 'UUID=%s / btrfs defaults 0 0\nUUID=%s /boot ext4 defaults 0 2\n' "$U2" "$U1" > $M/etc/fstab ;;
esac
# Refusal controls: an fstab that names the disk of the lab VM itself, a refused option, a dangling link, a FIFO.
case "${2:-}" in
  worker-disk)
    worker=$(findmnt -nro SOURCE /)
    worker=${worker%%[*}
    [ -b "$worker" ]
    printf '%s /var ext4 defaults 0 2\n' "$worker" >> $M/etc/fstab ;;
  loop) printf 'UUID=%s /var ext4 loop 0 2\n' "$U1" >> $M/etc/fstab ;;
  dangling) rm $M/etc/fstab; ln -s missing-fstab $M/etc/fstab ;;
  fifo) rm $M/etc/fstab; mkfifo $M/etc/fstab ;;
esac
sync
case "$L" in
  dirtyext4|dirtyxfs)
    # Leave the root file system with a journal that a mount must replay: write, flush the log, shut it down.
    dd if=/dev/urandom of=$M/var/lab-dirty bs=1M count=64 status=none
    xfs_io -x -c "shutdown -f" $M || { echo "SHUTDOWN FAILED"; exit 1; } ;;
esac
umount -R $M
deactivate
case "$L" in
  dirtyext4)
    super=$(dumpe2fs -h "$P2" 2>/dev/null)
    grep -q needs_recovery <<< "$super" || { echo "NOT DIRTY"; exit 1; }
    ;;
  dirtyxfs)
    log=$(xfs_logprint -t "$P2" 2>/dev/null)
    grep -Eiq 'state:[[:space:]]*<?dirty|[(]dirty[)]' <<< "$log" || { echo "DIRTY XFS NOT CONFIRMED"; exit 1; }
    ;;
esac
echo "GUEST $L ready on $D $E"
