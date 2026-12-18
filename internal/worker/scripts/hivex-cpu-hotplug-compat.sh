#!/bin/sh

set -ex

echo "Running Windows CPU-hotplug compatibility patches"

mount_dir="/run/mount/win_main"
hive_dir="${mount_dir}/Windows/System32/config"

missing_driver_packages() {
  [ "$1" -eq 255 ] || return 1
  bytes="$(wc -c < "$3")" || return 1
  [ "$bytes" -le 4096 ] || return 1

  LC_ALL=C awk '
    {
      sub(/^[[:space:]]+/, "")
      sub(/[[:space:]]+$/, "")
    }

    !length($0) { next }

    FILENAME == ARGV[1] {
      out++
      header = ($0 == "Windows Registry Editor Version 5.00")
      next
    }

    {
      err++
      missing = ($0 ~ /^(\\)?DriverDatabase\\DriverPackages: path not found in this hive at \/usr\/bin\/hivexregedit line [0-9]+\.$/)
    }

    END {
      exit !(out == 1 && header && err == 1 && missing)
    }

  ' "$2" "$3"
}

key='DriverDatabase\DriverPackages'
work="$(mktemp -d)"
trap 'rm -f "$work/export" "$work/error" || :; rmdir "$work" || :' 0
trap 'exit 1' HUP INT TERM

rc=0
hivexregedit --export --prefix 'hklm\system' \
  "${hive_dir}/SYSTEM" "${key}" --max-depth 5 \
  > "${work}/export" 2> "${work}/error" || rc=$?

if [ "${rc}" -ne 0 ]; then
  if missing_driver_packages "${rc}" "${work}/export" "${work}/error"; then
    printf '%s\n' 'Requested registry key DriverDatabase\DriverPackages is absent'
    exit 0
  fi

  cat "${work}/error" >&2 || :
  printf 'Failed to export %s from the SYSTEM hive (exit %s)\n' \
    "${key}" "${rc}" >&2 || :
  exit "${rc}"
fi

cat "${work}/error" >&2

remove_key="$(grep 'DriverDatabase\\DriverPackages\\hidinterrupt.inf_.*\\Descriptors\\ACPI\\ACPI0010\]$' "${work}/export" \
  | sed -e 's/^\[hklm\\system\\/[-/'
)"

# Only perform the ACPI removal if the key is found.
# See: https://forum.proxmox.com/threads/windows-2016-cpu-hot-plug-support.42302/
if [ -n "${remove_key}" ]; then
  echo "Removing invalid ACPI hidinterrupt.inf entry"
  cat << EOF | hivexregedit --merge --prefix 'HKLM\SYSTEM' "${hive_dir}/SYSTEM"
[-DriverDatabase\DeviceIds\ACPI\ACPI0010]

${remove_key}

EOF
else
  echo "Invalid ACPI hidinterrupt.inf entry not found, assuming Windows is patched"
fi
