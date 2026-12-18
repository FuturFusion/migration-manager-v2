#!/bin/bash
# Builds a synthetic Windows disk on the lab VM's disk with serial incus_root. DESTROYS that disk.
# Layout: ESP, MSR, a "Basic data partition" NTFS with Windows and Program Files, and a "Windows recovery environment"
# NTFS partition with a Recovery folder. Then run: MM_LAB_WINDOWS_VERSION="Server 2022" ./run.sh windows
set -euo pipefail
export LC_ALL=C
[[ $EUID == 0 && ${MM_LAB:-} == 1 ]] || { echo "Requires root and MM_LAB=1" >&2; exit 1; }
layout=${1:-gpt}
case "$layout" in gpt|main|mbr|wim-link) ;; *) exit 1 ;; esac
D=$(lsblk -dno PATH,SERIAL | awk '$2=="incus_root" {print $1}')
[[ -b $D ]]
# Require the same migration inventory as the preview before erasing the fixture.
inventory=$(MM_LAB_STEP=disks MM_LAB_SOURCES=lab-root ./preview.test \
  -test.run '^TestLabPreview$' -test.v | sed -n 's/.*LAB-DISKS //p')
[[ " $inventory " == *" $D "* ]] || {
  echo "Windows fixture disk is outside the migration inventory: $D" >&2
  exit 1
}
vgchange -q -a n gvg dvg > /dev/null 2>&1 || true
udevadm settle
# A disk that still has a stacked device (an array, a mapping) is refused: a wipe could write through it elsewhere.
base=$(basename "$D")
for s in "/sys/class/block/$base" "/sys/class/block/$base/$base"*; do
  [[ -d $s/holders ]] || continue
  for h in "$s"/holders/*; do
    if [[ -e $h ]]; then
      echo "DISK IN USE $D: $(basename "$s") is held by $(basename "$h")" >&2
      exit 1
    fi
  done
done

blockdev --setrw "$D"
for p in "$D"?*; do
  if [[ $p =~ ^"$D"[1-9][0-9]*$ && -f $p && ! -L $p ]]; then
    rm -f "$p"
  fi
done

# Only the partitions of the disk itself, from sysfs.
for s in "/sys/class/block/$base/$base"*; do
  if [[ -e $s/partition ]]; then
    wipefs -a -q -f "/dev/$(basename "$s")" || true
  fi
done
udevadm settle
wipefs -a -q -f "$D"
if [[ $layout == mbr ]]; then
  printf 'label: dos\nsize=5G, type=7\ntype=27\n' | sfdisk -q "$D" >/dev/null
  main=${D}1
  recovery=${D}2
else
  {
    printf 'label: gpt\nsize=100M, type=C12A7328-F81F-11D2-BA4B-00A0C93EC93B\nsize=16M, type=E3C9E316-0B5C-4DB8-817D-F92DF00215AE\n'
    printf 'size=5G, type=EBD0A0A2-B9E5-4433-87C0-68B6B72699C7, name="Basic data partition"\n'
    if [[ $layout != main ]]; then
      printf 'type=DE94BBA4-06D1-4D40-A16A-BFD50179D6AC\n'
    fi
  } | sfdisk -q "$D" >/dev/null
  main=${D}3
  recovery=${D}4
fi
udevadm settle
if [[ $layout != mbr ]]; then
  mkfs.vfat -n EFI "${D}1" >/dev/null
fi
mkntfs -q -f -L Windows "$main"
mkdir -p /mnt/win
ntfs-3g "$main" /mnt/win
mkdir -p "/mnt/win/Windows/System32" "/mnt/win/Program Files"
dd if=/dev/urandom of=/mnt/win/Windows/data.bin bs=1M count=32 status=none
umount /mnt/win
if [[ $layout != main ]]; then
  tree=$(mktemp -d)
  mkdir -p "$tree/Windows"/{System32/{config,drivers,DriverStore/FileRepository},SysWOW64,mm-lab-target}
  if [[ $layout == wim-link ]]; then
    ln -s mm-lab-target "$tree/Windows/INF"
  else
    mkdir "$tree/Windows/INF"
  fi
  mkntfs -q -f -L Recovery "$recovery"
  ntfs-3g "$recovery" /mnt/win
  mkdir -p /mnt/win/Recovery/WindowsRE
  wim=/mnt/win/Recovery/WindowsRE/winre.wim
  wimlib-imagex capture "$tree" "$wim" one
  wimlib-imagex append "$tree" "$wim" two
  for index in 1 2; do
    wimlib-imagex info "$wim" "$index" --image-property=WINDOWS/ARCH=9
  done
  umount /mnt/win
  rm -rf -- "$tree"
fi
udevadm settle
lsblk -o NAME,PARTLABEL,PARTTYPENAME,FSTYPE "$D"
echo "WINDOWS FIXTURE READY on $D"
