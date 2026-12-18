#!/bin/sh

set -e

mount_dir="/run/mount/win_main"
hive_dir="${mount_dir}/Windows/System32/config"

echo "Cleaning up VMware tools"

# No VMware tools, nothing to do.
if ! test -e "${mount_dir}/Program Files/VMware/VMware Tools" ; then
  echo "VMware tools were not found"
  exit 0
fi

# Merge hive changes in bulk to prevent space accumulation in dry-run.
software_changes="$(mktemp)"
system_changes="$(mktemp)"
trap 'rm -f "${software_changes}" "${system_changes}"' EXIT



## SOFTWARE ##



# Disable VMware tools autostart.
cat << EOF >> "${software_changes}"
[-Classes\AppID\VCBSnapshotProvider.DLL]
[-Microsoft\COM3\SelfReg\AppID\VCBSnapshotProvider.DLL]
[-Classes\VCBSnapshotProvider.VmSnapshotProvide.1]
[-Classes\VCBSnapshotProvider.VmSnapshotProvider]
[-Classes\VCBSnapshotProvider.VmSnapshotReq.1]
[-Classes\VCBSnapshotProvider.VmSnapshotRequestor]
[-Microsoft\COM3\SelfReg\VCBSnapshotProvider.VmSnapshotProvide.1]
[-Microsoft\COM3\SelfReg\VCBSnapshotProvider.VmSnapshotProvider]
[-Microsoft\COM3\SelfReg\VCBSnapshotProvider.VmSnapshotReq.1]
[-Microsoft\COM3\SelfReg\VCBSnapshotProvider.VmSnapshotRequestor]

[Microsoft\Windows\CurrentVersion\Run]
"VMware User Process"=-

[-VMware, Inc.\VMware Tools]
[-VMware, Inc.\CbLauncher]
[-VMware, Inc.\VMware VGAuth]
[-VMware, Inc.\VMware Drivers]

EOF

# Append the verified SOFTWARE changes before the bulk merge.
if [ ! -f "${1:-}" ] || ! cat "$1" >> "${software_changes}" ; then
  echo "Failed to append VMware Tools merge fragment" >&2
  exit 1
fi

# Remove the stats provider service entries.
stats_provider_clsid="$(hivexregedit --export --prefix 'HKLM\SOFTWARE' "${hive_dir}/SOFTWARE" "Classes\CLSID" --unsafe-printable-strings 2>/dev/null | awk '/^\[/ {s=$0} /=.*VMStatsProvider Class/ {print s}' | sed -e 's/^\[/[-/')"
if [ -n "${stats_provider_clsid}" ]; then
  echo "Removing stats provider CLSID"
  cat << EOF >> "${software_changes}"
${stats_provider_clsid}
$(printf "%s" "${stats_provider_clsid}" | sed -e 's/Classes\\CLSID/Classes\\WOW6432Node\\CLSID/')

EOF
else
  echo "SKIP - No CLSID stats provider records found"
fi

echo "Removing stats provider TypeLib"
cat << EOF >> "${software_changes}"
$(hivexregedit --export --prefix 'HKLM\SOFTWARE' "${hive_dir}/SOFTWARE" "Classes\TypeLib" --unsafe-printable-strings 2>/dev/null | awk '/^\[/ {s=$0} /=.*VMware Hi-Performance Stats Provider/ {print s}' | sed -e 's/^\[/[-/' -e 's/}\\1.0\]$/}]/')

EOF

snapshot_provider_clsid="$(hivexregedit --export --prefix 'HKLM\SOFTWARE' "${hive_dir}/SOFTWARE" "Classes\CLSID" --unsafe-printable-strings 2>/dev/null | awk '/^\[/ {s=$0} /=.*VCBSnapshotProvider\.dll"/ {print s}' | sed -e 's/^\[/[-/' -e 's/}\\InprocServer32/}/' | sort | uniq)"
if [ -n "${snapshot_provider_clsid}" ]; then
  echo "Removing snapshot provider CLSID"
  cat << EOF >> "${software_changes}"
${snapshot_provider_clsid}
$(printf "%s" "${snapshot_provider_clsid}" | sed -e 's/Classes\\CLSID/Classes\\WOW6432Node\\CLSID/')
$(printf "%s" "${snapshot_provider_clsid}" | sed -e 's/Classes\\CLSID/Microsoft\\COM3\\SelfReg\\CLSID/')

EOF
else
  echo "SKIP - No CLSID snapshot records found"
fi

echo "Removing snapshot provider TypeLib"
cat << EOF >> "${software_changes}"
$(hivexregedit --export --prefix 'HKLM\SOFTWARE' "${hive_dir}/SOFTWARE" "Classes\TypeLib" --unsafe-printable-strings 2>/dev/null | awk '/^\[/ {s=$0} /=.*VCBSnapshotProvider.*Library/ {print s}' | sed -e 's/^\[/[-/' -e 's/}\\1.0\]$/}]/')

EOF

snapshot_provider_appid="$(hivexregedit --export --prefix 'HKLM\SOFTWARE' "${hive_dir}/SOFTWARE" "Classes\AppID" --unsafe-printable-strings 2>/dev/null | awk '/^\[/ {s=$0} /=.*VCBSnapshotProvider/ {print s}' | sed -e 's/^\[/[-/')"
if [ -n "${snapshot_provider_appid}" ]; then
  echo "Removing Snapshot provider AppID"
  cat << EOF >> "${software_changes}"
${snapshot_provider_appid}
$(printf "%s" "${snapshot_provider_appid}" | sed -e 's/Classes\\AppID/Microsoft\\COM3\\SelfReg\\AppID/')

EOF
else
  echo "SKIP - No AppID snapshot records found"
fi

echo >> "${software_changes}"

echo "Applying SOFTWARE changes"
hivexregedit --merge --prefix 'HKLM\SOFTWARE' "${hive_dir}/SOFTWARE" < "${software_changes}"

# Check that the keys were successfully removed.
if hivexregedit --export --prefix 'HKLM\SOFTWARE' "${hive_dir}/SOFTWARE" 'Microsoft\Windows\CurrentVersion\Run' --max-depth 1 2>/dev/null | grep -q "VMware User Process" ; then
  echo "Services could not be stopped" >&2
  exit 1
fi

if hivexregedit --export --prefix 'HKLM\SOFTWARE' "${hive_dir}/SOFTWARE" 'VMware, Inc.\VMware Tools' --max-depth 1 > /dev/null 2>&1 ; then
  echo "VMware Tools record still exists" >&2
  exit 1
fi



## SYSTEM ##



echo "Removing system keys"
cat << EOF >> "${system_changes}"
[-ControlSet001\Services\EventLog\Application\VGAuth]
[-ControlSet001\Services\EventLog\Application\VMUpgradeHelper]
[-ControlSet001\Services\EventLog\Application\VMware Tools]
[-ControlSet001\Services\EventLog\Application\vmStatsProvider]
[-ControlSet001\Services\EventLog\Application\vmtools]
[-ControlSet001\Services\VGAuthService]
[-ControlSet001\Services\vm3dmp]
[-ControlSet001\Services\vm3dmp\Device0]
[-ControlSet001\Services\vm3dmp-debug]
[-ControlSet001\Services\vm3dmp-stats]
[-ControlSet001\Services\vm3dmp_loader]
[-ControlSet001\Services\vm3dservice]
[-ControlSet001\Services\vmci]
[-ControlSet001\Services\vmmouse]
[-ControlSet001\Services\vmusbmouse]
[-ControlSet001\Services\vmvss]
[-ControlSet001\Services\VMTools]

[-ControlSet002\Services\EventLog\Application\VGAuth]
[-ControlSet002\Services\EventLog\Application\VMUpgradeHelper]
[-ControlSet002\Services\EventLog\Application\VMware Tools]
[-ControlSet002\Services\EventLog\Application\vmStatsProvider]
[-ControlSet002\Services\EventLog\Application\vmtools]
[-ControlSet002\Services\VGAuthService]
[-ControlSet002\Services\vm3dmp]
[-ControlSet002\Services\vm3dmp\Device0]
[-ControlSet002\Services\vm3dmp-debug]
[-ControlSet002\Services\vm3dmp-stats]
[-ControlSet002\Services\vm3dmp_loader]
[-ControlSet002\Services\vm3dservice]
[-ControlSet002\Services\vmci]
[-ControlSet002\Services\vmmouse]
[-ControlSet002\Services\vmusbmouse]
[-ControlSet002\Services\vmvss]
[-ControlSet002\Services\VMTools]

EOF

echo "Removing controller 001 system drivers"
cat << EOF >> "${system_changes}"
$(hivexregedit --export --prefix 'HKLM\SYSTEM' "${hive_dir}/SYSTEM" 'ControlSet001\Control\Class' --unsafe-printable-strings |  awk '/^\[/ { s=$0 } /"DriverDesc"=.*VMware (SVGA|.*Pointing|VMCI).*"/ { print s }' | sed -e's/^\[/[-/')

EOF

echo "Removing controller 002 system drivers"
cat << EOF >> "${system_changes}"
[ControlSet002]

[ControlSet002\Control]

[ControlSet002\Control\Class]

$(hivexregedit --export --prefix 'HKLM\SYSTEM' "${hive_dir}/SYSTEM" 'ControlSet002\Control\Class' --unsafe-printable-strings |  awk '/^\[/ { s=$0 } /"DriverDesc"=.*VMware (SVGA|.*Pointing|VMCI).*"/ { print s }' | sed -e's/^\[/[-/')

EOF

echo "Removing controller 001 system device enumerations"
cat << EOF >> "${system_changes}"
$(hivexregedit --export --prefix 'HKLM\SYSTEM' "${hive_dir}/SYSTEM" 'ControlSet001\Enum' --unsafe-printable-strings |  awk '/^\[/ { s=$0 } /"DeviceDesc"=.*VMware (SVGA|.*Pointing|VMCI).*"/ { print s }' | sed -e's/^\[/[-/')

EOF

echo "Removing controller 002 system device enumerations"
cat << EOF >> "${system_changes}"
[ControlSet002\Enum]

$(hivexregedit --export --prefix 'HKLM\SYSTEM' "${hive_dir}/SYSTEM" 'ControlSet002\Enum' --unsafe-printable-strings |  awk '/^\[/ { s=$0 } /"DeviceDesc"=.*VMware (SVGA|.*Pointing|VMCI).*"/ { print s }' | sed -e's/^\[/[-/')

EOF

# Append the verified SYSTEM driver package changes before the merge.
echo "Removing driver packages"
if [ ! -f "${2:-}" ] || ! cat "$2" >> "${system_changes}" ; then
  echo "Failed to append VMware Tools SYSTEM merge fragment" >&2
  exit 1
fi

echo "Applying SYSTEM changes"
hivexregedit --merge --prefix 'HKLM\SYSTEM' "${hive_dir}/SYSTEM" < "${system_changes}"

# Remove the system service records.
control_set_num="$(hivexregedit --export --prefix='HKLM\SYSTEM' "${hive_dir}/SYSTEM" 'Select' | grep -io '^"Current"=dword:[0-9a-f]*' | cut -d':' -f2 | sed -e 's/^0*//')"
if ! echo "${control_set_num}" | grep -qE "^[0-9]+$" ; then
  echo "Failed to get CurrentControlSet" >&2
  exit 1
fi

control_set="$(printf "ControlSet%03d" "${control_set_num}")"
if hivexregedit --export --prefix 'HKLM\SYSTEM' "${hive_dir}/SYSTEM" "${control_set}\Services\VMTools" --max-depth 1 > /dev/null 2>&1 ; then
  echo "VMTools record still exists" >&2
  exit 1
fi



## DRIVERS ##

# The migration manager passes the verified DRIVERS changes only when that hive exists, and removes the files itself.
if [ -n "${3:-}" ] ; then
  if [ ! -f "$3" ] ; then
    echo "Missing VMware Tools DRIVERS merge fragment" >&2
    exit 1
  fi

  echo "Removing driver records"
  hivexregedit --merge --prefix 'HKLM\DRIVERS' "${hive_dir}/DRIVERS" < "$3"
fi

echo "VMware Tools registry cleaned up"
