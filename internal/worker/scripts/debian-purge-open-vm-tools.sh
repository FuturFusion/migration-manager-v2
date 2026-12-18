#!/bin/sh

set -ex

packages=$(dpkg-query -W -f='${Package} ${Status}\n' open-vm-tools open-vm-tools-desktop) || {
  rc=$?
  # A missing package returns 1, possibly with matches on stdout.
  [ "$rc" -eq 1 ] || exit "$rc"
}

set --
while IFS= read -r row; do
  case "$row" in
    'open-vm-tools install ok installed')
      set -- "$@" open-vm-tools
      ;;
    'open-vm-tools-desktop install ok installed')
      set -- "$@" open-vm-tools-desktop
      ;;
  esac
done <<EOF
$packages
EOF

if [ "$#" -gt 0 ]; then
  apt-get purge -y "$@"
fi
