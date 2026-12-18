$ErrorActionPreference = 'Stop'

write-output "Starting Drive letter reassignment"

$path = 'C:\migration_manager_disk_ids'
if (-not (test-path $path -pathtype leaf)) {
  write-output 'Disk IDs file missing'
  exit 2
}
$ids = @(get-content $path | foreach-object { $_.Trim() } | where-object { $_ } | sort-object -unique)
if ($ids.count -eq 0) {
  write-output 'Disk IDs file empty'
  exit 2
}

$hasGPT = [bool]($ids -match '^\{')
$commands = @('Get-Disk', 'Set-Disk')
if ($hasGPT) { $commands += 'Get-Partition' }
foreach ($command in $commands) {
  if (-not (get-command $command -erroraction silentlycontinue)) {
    write-output "$command unavailable"
    exit 2
  }
}

function resolve-disknumber($id, $disks, $parts) {
  if ($id -match '^\{') {
    $numbers = @($parts | where-object { $_.guid -eq $id } | foreach-object { $_.disknumber } | sort-object -unique)
  } else {
    $numbers = @($disks | where-object {
      $_.partitionstyle -eq 'MBR' -and [string]$_.signature -eq $id
    } | foreach-object { $_.number } | sort-object -unique)
  }
  if ($numbers.count -eq 1) { return $numbers[0] }
}

function set-diskonline($disk) {
  if (-not $disk.isoffline -or $disk.serialnumber -notmatch '^incus_disk[0-9]+$') {
    return
  }

  write-output ("Bringing disk {0} online " -f $disk.serialnumber)
  set-disk -number $disk.number -isreadonly $false
  set-disk -number $disk.number -isoffline $false
}

$timer = [diagnostics.stopwatch]::StartNew()
$seen = @{}
$lastNew = 0
do {
  $disks = @()
  $parts = @()
  try {
    $disks = @(get-disk)
    if ($hasGPT) { $parts = @(get-partition) }
  } catch {
    write-output "Disk discovery failed: $($_.Exception.Message)"
  }
  foreach ($disk in $disks) {
    if ($null -ne $disk.number -and -not $seen.ContainsKey($disk.number)) {
      $seen[$disk.number] = $true
      $lastNew = [int]$timer.ElapsedMilliseconds
    }
  }

  $unresolved = @()
  $failed = @()
  $groups = @{}
  foreach ($id in $ids) {
    $number = resolve-disknumber $id $disks $parts
    if ($null -eq $number) {
      $unresolved += $id
      continue
    }
    if (-not $groups.ContainsKey($number)) { $groups[$number] = @() }
    $groups[$number] += $id
  }

  foreach ($number in $groups.keys) {
    $group = $groups[$number]
    try {
      $disk = get-disk -number $number
      if ($null -eq $disk.number -or $disk.number -ne $number) { throw 'Disk changed' }
      $current = @()
      if ($group -match '^\{') { $current = @(get-partition -disknumber $number) }
    } catch {
      $unresolved += $group
      continue
    }

    $verified = @()
    foreach ($id in $group) {
      if ((resolve-disknumber $id $disk $current) -eq $number) {
        $verified += $id
      } else {
        $unresolved += $id
      }
    }
    if ($verified.count -eq 0) { continue }

    try {
      set-diskonline $disk
      $disk = get-disk -number $number
      if ($disk.number -ne $number -or $disk.isoffline -ne $false -or $disk.isreadonly -ne $false) {
        throw 'Offline or read-only'
      }
    } catch {
      $failed += "$number [$($disk.serialnumber)] ($($verified -join ', ')): $($_.Exception.Message)"
    }
  }

  if ($unresolved.count -eq 0 -and $failed.count -eq 0) { exit 0 }
  $limit = [math]::Min(120000, $lastNew + 15000)
  $left = $limit - [int]$timer.ElapsedMilliseconds
  if ($left -le 0) { break }
  start-sleep -milliseconds ([math]::Min(2000, $left))
} while ($timer.ElapsedMilliseconds -lt $limit)

write-output ("Unresolved IDs: [{0}]. Disks not online and writable: [{1}]" -f ($unresolved -join ', '), ($failed -join ', '))
exit 1
