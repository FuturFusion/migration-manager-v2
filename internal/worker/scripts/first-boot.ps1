$ErrorActionPreference = 'Stop'
$aclReady = $false
$flushUnavailable = $false
# $reboot: a network change is marked done and needs a restart. $restartRequested: this run asked for one already.
$reboot = $false
$script:restartRequested = $false

$root = 'C:\AppData\migration-manager'
$state = "$root\first-boot-state"
$service = 'system\currentcontrolset\services\migrationmanagerfirstboot'
$scripts = @{
  disk = 'C:\migration-manager-virtio-assign-diskcfg.ps1'
  net = 'C:\migration-manager-virtio-assign-netcfg.ps1'
}
$logs = @{
  agent = "$root\incus-agent.log"
  disk = "$root\disk-assign.log"
  net = "$root\net-assign.log"
}

function write-log($message) {
  foreach ($line in ($message -split '\r\n?|\n')) {
    add-content -path "$root\first-boot.log" -value ('{0:o} {1}' -f [datetime]::UtcNow, $line)
  }
}

# Writes a state file and returns when its bytes are on disk. An unclean stop (a power loss or a bug check) keeps the
# size of a file whose data is still in the cache and reads it back as NUL bytes.
function write-state($path, $text) {
  $bytes = (new-object text.utf8encoding($false)).GetBytes($text)
  $stream = new-object io.filestream($path, [io.filemode]::Create, [io.fileaccess]::Write, [io.fileshare]::None, 4096, [io.fileoptions]::WriteThrough)
  try {
    $stream.Write($bytes, 0, $bytes.Length)
    # FileStream.Flush(bool) needs .NET 4 (PowerShell 3); write-through alone is the fallback.
    if ($PSVersionTable.PSVersion.Major -ge 3) { $stream.Flush($true) } else { $stream.Flush() }
  } finally {
    $stream.Dispose()
  }
}

# Writes the SYSTEM and SOFTWARE hives to disk (RegFlushKey). RegistryKey.Flush() flushes only a key that the same
# object wrote. The helper type is compiled on first use, with TEMP and TMP in the protected state folder. When the
# helper cannot be compiled or called, one warning is logged and the run continues without flush. Returns 0 or the
# first non-zero return code of RegOpenKeyEx or RegFlushKey.
function flush-hives {
  if ($script:flushUnavailable) { return 0 }
  foreach ($hive in 'SYSTEM', 'SOFTWARE') {
    $timer = [diagnostics.stopwatch]::StartNew()
    try {
      if (-not ('MigrationManagerHiveFlush' -as [type])) {
        $temp = $env:TEMP
        $tmp = $env:TMP
        try {
          $env:TEMP = $state
          $env:TMP = $state
          add-type -typedefinition @'
using System;
using System.Runtime.InteropServices;

public static class MigrationManagerHiveFlush {
  [DllImport("advapi32.dll", CharSet = CharSet.Unicode)]
  static extern int RegOpenKeyEx(IntPtr key, string subKey, int options, int access, out IntPtr result);
  [DllImport("advapi32.dll")]
  static extern int RegFlushKey(IntPtr key);
  [DllImport("advapi32.dll")]
  static extern int RegCloseKey(IntPtr key);

  public static int Flush(string subKey) {
    IntPtr key;
    int rc = RegOpenKeyEx(new IntPtr(unchecked((int)0x80000002)), subKey, 0, 0x20019, out key);
    if (rc != 0) {
      return rc;
    }

    try {
      return RegFlushKey(key);
    } finally {
      RegCloseKey(key);
    }
  }
}
'@
        } finally {
          $env:TEMP = $temp
          $env:TMP = $tmp
        }
      }
      $rc = [MigrationManagerHiveFlush]::Flush($hive)
    } catch {
      $script:flushUnavailable = $true
      write-log "WARNING: registry flush unavailable: $($_.Exception.Message)"
      return 0
    }
    if ($rc -ne 0) {
      write-log "Registry flush failed: $hive rc=$rc"
      return $rc
    }
    write-log "Registry flushed: $hive ($($timer.ElapsedMilliseconds) ms)"
  }
  return 0
}

# Stops this run and attempts service disabling without writing a guest log.
function stop-unsafe {
  try {
    & "$env:SystemRoot\System32\reg.exe" add "hklm\$service" /v Start /t REG_DWORD /d 4 /f | out-null
    if ($LASTEXITCODE -ne 0) {
      throw "Service disable failed ($LASTEXITCODE)"
    }
  } catch {
    [console]::Error.WriteLine($_.Exception.Message)
  }
  exit 1
}

# Requests the restart once per run: the flag is set first, so a failed request that ends in the trap is not repeated.
function request-restart {
  $script:restartRequested = $true
  shutdown /r /t 0
  if ($LASTEXITCODE -ne 0) {
    throw "REBOOT REQUEST FAILED ($LASTEXITCODE)"
  }
}

trap {
  if (-not $aclReady) { stop-unsafe }

  $original = $_
  $fallbackOK = $false
  $restartFailure = $null

  # A network change that is marked done needs its restart, also after a later error. Before any log write: a failed
  # write must not stop the request.
  if ($reboot -and -not $script:restartRequested) {
    try {
      request-restart
      $fallbackOK = $true
    } catch {
      $restartFailure = $_
    }
  }

  $message = "ERROR: $($original.Exception.Message)"
  if ($null -ne $restartFailure) {
    $message += " / $($restartFailure.Exception.Message)"
  }

  try {
    write-log $message
    if (-not $fallbackOK -and $agentLast -and
        -not (test-path "$state\agent.done") -and
        -not (test-path "$state\agent.failed")) {
      write-log 'Restart the VM to continue the first-boot steps'
    }
  } catch {
    [console]::Error.WriteLine($message)
  }

  exit 1
}

function write-agent-drives($drives) {
  $format = 'CD-ROM Drive="{0}" VolumeName="{1}" SerialNumber="{2}" MediaLoaded="{3}" PNPDeviceID="{4}"'
  foreach ($cd in $drives) {
    $line = $format -f $cd.Drive, $cd.VolumeName, $cd.SerialNumber, $cd.MediaLoaded, $cd.PNPDeviceID
    write-log ($line -replace '[\r\n]+', ' ')
  }
}

# The agent drive is the QEMU SCSI CD-ROM that Incus attaches for the device "agent" (serial incus_agent). A standard
# user can mount an ISO with the same label and files (a Microsoft virtual DVD without a serial), so neither the label
# nor the files select the drive.
function get-agent-probe {
  $probe = @{
    Status = 'Pending'
    Path = $null
    Reason = $null
    Drives = @(get-ciminstance -classname Win32_CDROMDrive -erroraction stop)
  }
  $trusted = @($probe.Drives | where-object {
    $_.PNPDeviceID -like 'SCSI\CDROM&VEN_QEMU&PROD_QEMU_CD-ROM\?*' -and
    ([string]$_.SerialNumber).Trim() -ceq 'incus_agent' -and
    $_.MediaLoaded -eq $true -and
    $_.Drive -cmatch '^[A-Za-z]:$'
  })
  if ($trusted.count -eq 0) {
    $probe.Reason = 'no trusted Incus agent drive'
    return $probe
  }

  # Incus selects by label. Volumes without drive letters also count.
  try {
    $volumes = @(get-ciminstance -classname Win32_Volume -filter "Label = 'incus-agent'" -erroraction stop)
    if ($trusted.count -ne 1 -or $volumes.count -ne 1 -or $volumes[0].DriveLetter -ne $trusted[0].Drive) {
      $probe.Reason = 'Incus agent drive not confirmed ({0} trusted drives, {1} volumes labelled incus-agent)' -f
        $trusted.count, $volumes.count
      return $probe
    }

    $letter = $trusted[0].Drive
    foreach ($file in 'install.ps1', 'incus-agent.exe') {
      if (-not (test-path -literalpath "$letter\$file" -pathtype leaf)) {
        $probe.Reason = "Incus agent drive $letter missing $file"
        return $probe
      }
    }
  } catch {
    write-agent-drives $probe.Drives
    throw
  }

  write-log "Selected Incus agent drive $letter ($($trusted[0].PNPDeviceID))"
  $probe.Status = 'Ready'
  $probe.Path = "$letter\install.ps1"
  return $probe
}

function wait-agent-poll($timer, $limit) {
  # Synchronous queries consume part of the polling budget.
  $remaining = $limit - $timer.ElapsedMilliseconds
  if ($remaining -le 0) { return $false }
  start-sleep -milliseconds ([math]::Min(2000, [int]$remaining))
  return ($timer.ElapsedMilliseconds -lt $limit)
}

function wait-agent {
  $timer = [diagnostics.stopwatch]::StartNew()
  do {
    $probe = get-agent-probe
    if ($probe.Status -eq 'Ready') { break }
  } while (wait-agent-poll $timer 60000)
  return $probe
}

function wait-agent-service {
  $timer = [diagnostics.stopwatch]::StartNew()
  do {
    $agent = get-service -name 'Incus-Agent' -erroraction stop
    if ($agent.Status -eq 'Running') { return }
  } while (wait-agent-poll $timer 30000)
  throw "Incus-Agent service did not reach Running within 30 seconds (last status: $($agent.Status))"
}

function invoke-child($step, $path, [switch]$Verify) {
  # Merge the PowerShell script streams before timestamping each line.
  $stamp = 'foreach-object { $_ -split ''\r\n?|\n'' } | foreach-object { ''{0:o} {1}'' -f [datetime]::UtcNow, $_ }'
  # The disk and NIC scripts always exit explicitly: one that cannot be loaded or run then leaves exit code 1.
  $prefix = ''
  if ($step -ne 'agent') { $prefix = '$LASTEXITCODE = 1; ' }
  $option = ''
  if ($Verify) { $option = ' -Verify' }
  $cmd = '-noprofile -command "{3}& ''{0}''{4} *>&1 | out-string -stream | {1} *>> ''{2}''; exit $LASTEXITCODE"' -f $path, $stamp, $logs[$step], $prefix, $option
  # A child that cannot start fails only its own step: no exit code, so the caller keeps it apart from child results.
  try {
    $p = start-process powershell.exe -argumentlist $cmd -passthru
  } catch {
    if ($Verify) {
      write-log "Cannot start net -Verify ($($_.Exception.Message))"
      return 2
    }

    return @{ LaunchError = $_.Exception.Message }
  }

  $handle = $p.Handle
  if (-not $p.WaitForExit(300000)) {
    # End the timed-out child with its tree (netsh, pnputil). taskkill also fails for a process that already ended, so
    # only the confirmed exit of the child counts.
    try { & "$env:SystemRoot\System32\taskkill.exe" /pid $p.Id /t /f | out-null } catch { }
    try { $p.Kill() } catch { }
    if (-not $p.WaitForExit(30000)) {
      throw "$step timed out after 300 seconds and did not stop, stopping this run"
    }
    if ($step -eq 'agent') {
      throw "$step timed out after 300 seconds, stopping this run"
    }
    # A hung disk or net child must not stop the run: a retry (124).
    return 124
  }
  return $p.ExitCode
}

# The worker writes its files through ntfs-3g, which gives Everyone full access, and they stay until every step is
# done: allow only SYSTEM and Administrators before anything reads them, and never follow a planted junction.
function protect-path($path, $isDirectory, $inherit) {
  if ((get-item -literalpath $path -force).Attributes -band [io.fileattributes]::ReparsePoint) {
    throw "Refusing to protect reparse point at $path"
  }
  $type = 'System.Security.AccessControl.FileSecurity'
  $flags = ''
  if ($isDirectory) {
    $type = 'System.Security.AccessControl.DirectorySecurity'
    if ($inherit) { $flags = 'OICI' }
  }
  $acl = new-object $type
  $sddl = "O:S-1-5-32-544D:P(A;$flags;FA;;;S-1-5-18)(A;$flags;FA;;;S-1-5-32-544)"
  $acl.SetSecurityDescriptorSddlForm($sddl, [System.Security.AccessControl.AccessControlSections]'Owner, Access')
  if ($isDirectory) {
    [io.directory]::SetAccessControl($path, $acl)
  } else {
    [io.file]::SetAccessControl($path, $acl)
  }
}

function assert-agent-dir($path, $allowMissing) {
  # A dangling link must not count as a missing directory.
  try {
    $attributes = [io.file]::GetAttributes($path)
  } catch [io.filenotfoundexception] {
    if ($allowMissing) { return }
    throw
  }
  if (($attributes -band [io.fileattributes]::ReparsePoint) -or
      -not ($attributes -band [io.fileattributes]::Directory)) {
    throw "Expected an ordinary directory at $path"
  }
}

# The worker writes incus-agent.yml through ntfs-3g (Everyone full control), and the Incus scripts keep an existing
# folder for the SYSTEM startup script, the agent and its key. These folders can hold content from the source, so the
# caller stops only the agent step when this fails.
function protect-agent-dirs {
  $dirs = 'C:\Program Files\Incus-Agent', 'C:\ProgramData\Incus-Agent'
  # Check both paths before changing either tree.
  foreach ($dir in $dirs) {
    assert-agent-dir ([io.path]::GetDirectoryName($dir)) $false
    assert-agent-dir $dir $true
  }
  foreach ($dir in $dirs) {
    [io.directory]::CreateDirectory($dir) | out-null
    protect-tree $dir
  }
}

foreach ($dir in 'C:\AppData', $root, $state) {
  if ((test-path -literalpath $dir) -and ((get-item -literalpath $dir -force).Attributes -band [io.fileattributes]::ReparsePoint)) {
    stop-unsafe
  }
}

[io.directory]::CreateDirectory($state) | out-null
foreach ($file in @('C:\migration-manager-first-boot.ps1', $scripts['disk'], $scripts['net'],
                   'C:\migration_manager_disk_ids', 'C:\migration_manager_nics', 'C:\migration_manager_old_guids')) {
  if (test-path -literalpath $file) { protect-path $file $false $false }
}

function protect-tree($path) {
  protect-path $path $true $true
  foreach ($item in (get-childitem -literalpath $path -force)) {
    if ($item.PSIsContainer) {
      protect-tree $item.FullName
    } else {
      protect-path $item.FullName $false $false
    }
  }
}
protect-tree $root

# Protect the tree first so the non-inheriting parent ACL cannot strip access from its descendants.
# C:\AppData is protected only while it holds nothing but this folder, so that no other content changes.
if (@(get-childitem -literalpath 'C:\AppData' -force).count -eq 1) { protect-path 'C:\AppData' $true $false }
$aclReady = $true

write-log 'Beginning post-migration first-boot service'

# The VirtIO socket driver of virtio-win 0.1.302 and older (virtio-win #1692, fixed upstream by commit bd196cda) can
# bug-check Windows when the agent process exits during a restart. The injected driver's INF selects the agent order;
# an unknown version counts as affected. Nothing in here may stop the run.
function test-viosock-affected {
  try {
    $inf = "$env:SystemRoot\INF\oem-viosock.inf"
    $buffer = new-object byte[] 65537
    $count = 0
    $stream = [io.file]::Open($inf, 'Open', 'Read', 'ReadWrite')
    try {
      while ($count -lt $buffer.Length) {
        $n = $stream.Read($buffer, $count, $buffer.Length - $count)
        if ($n -eq 0) { break }
        $count += $n
      }
    } finally {
      $stream.Dispose()
    }
    if ($count -gt 65536) { return @($true, 'viosock version unknown: INF larger than 64 KiB') }
    $reader = new-object io.streamreader((new-object io.memorystream($buffer, 0, $count)), [text.encoding]::UTF8, $true)
    foreach ($line in ($reader.ReadToEnd() -split '\r\n?|\n')) {
      if ($line -match '^\s*DriverVer\s*=\s*([0-9]{2}/[0-9]{2}/[0-9]{4})\s*,\s*([0-9]{1,5})\.([0-9]{1,5})\.([0-9]{1,5})\.([0-9]{1,5})\s*$') {
        $date = [datetime]::MinValue
        $culture = [globalization.cultureinfo]::InvariantCulture
        if (-not [datetime]::TryParseExact($matches[1], 'MM/dd/yyyy', $culture, [globalization.datetimestyles]::None, [ref]$date)) {
          return @($true, "viosock version unknown: $line")
        }
        $parts = @()
        foreach ($i in 2..5) {
          $value = [uint16]0
          if (-not [uint16]::TryParse($matches[$i], [ref]$value)) { return @($true, "viosock version unknown: $line") }
          $parts += $value
        }
        $version = $parts -join '.'
        if ($parts[3] -le 30299) { return @($true, "viosock $version, affected by virtio-win #1692; fixed upstream in bd196cda") }
        return @($false, "viosock $version")
      }
    }
    return @($true, 'viosock version unknown: no DriverVer line')
  } catch {
    return @($true, "viosock version unknown: $($_.Exception.Message)")
  }
}

$gate = test-viosock-affected
$agentLast = [bool]$gate[0]
if ($agentLast) { write-log "Agent order: last ($($gate[1]))" } else { write-log "Agent order: first ($($gate[1]))" }

$counter = "$state\runs"
try {
  $value = [io.file]::ReadAllText($counter).Trim()
  if ($value -match '^[0-9]+$') {
    $runs = [int]$value
  } else {
    # A counter that an unclean stop left as NUL bytes proves only that one run started.
    write-log "WARNING: runs counter unreadable ($($value.Length) characters), counted as one run"
    $runs = 1
  }
} catch [io.filenotfoundexception] {
  $runs = 0
}

# A run is an attempt: disk and net may run in attempts 1-3; the agent also in attempt 4 when it was deferred (it
# waits for a network restart, so a deferral must not cost it an attempt).
function test-eligible($step, $attempt) {
  if ($attempt -le 3) { return $true }
  return ($step -eq 'agent' -and $attempt -eq 4 -and (test-path "$state\agent.deferred"))
}

function test-any-eligible($list, $attempt) {
  foreach ($step in $list) {
    if (test-eligible $step $attempt) { return $true }
  }
  return $false
}

$agentOpen = -not (test-path "$state\agent.done") -and -not (test-path "$state\agent.failed")
$canRun = ($runs + 1) -le 3 -or ($agentOpen -and (test-eligible 'agent' ($runs + 1)))
if ($canRun) {
  $runs++
  write-state $counter "$runs"
}

# The worker writes each step's inputs together with its script: inputs without the script are unfinished work.
function test-step-input($step) {
  if ($step -eq 'disk') {
    return (test-path -literalpath 'C:\migration_manager_disk_ids')
  }

  if ($step -eq 'net') {
    return ((test-path -literalpath 'C:\migration_manager_nics') -or
            (test-path -literalpath 'C:\migration_manager_old_guids'))
  }

  return $false
}

$partial = 'possible partial transfer, manual recovery'
$unsupported = $PSVersionTable.PSVersion.Major -lt 3
if ((test-path "$state\net.started") -and -not (test-path "$state\net.done") -and -not (test-path "$state\net.failed")) {
  $verified = $false
  try {
    if ($unsupported) {
      write-log 'Cannot verify net on unsupported PowerShell'
    } elseif (-not (test-path -literalpath $scripts['net'] -pathtype leaf)) {
      write-log 'Cannot verify net without the network script'
    } else {
      write-log 'Starting net -Verify'
      $verifyCode = invoke-child 'net' $scripts['net'] -Verify
      write-log "net -Verify exited with code $verifyCode"
      if ($verifyCode -eq 0) {
        $flush = flush-hives
        write-log "net -Verify flush rc=$flush unavailable=$script:flushUnavailable"
        $verified = $flush -eq 0 -and -not $script:flushUnavailable
      }
    }
  } finally {
    # An unconfirmed child termination still stops the run.
    if ($verified) {
      write-state "$state\net.done" ([datetime]::UtcNow.ToString('o'))
      write-log 'net verified, marked done'
    } else {
      write-state "$state\net.failed" $partial
      write-log "net verification failed - $partial"
    }
  }
}

# With an affected VirtIO socket driver the agent is installed last, so no agent runs at the restart for network
# changes; otherwise it is installed first.
$steps = @()
if (-not $agentLast) { $steps += 'agent' }
foreach ($step in 'disk', 'net') {
  if ((test-path $scripts[$step]) -or
      (test-path "$state\$step.failed") -or
      (test-path "$state\$step.done") -or
      (test-step-input $step)) {
    $steps += $step
  }
}
if ($agentLast) { $steps += 'agent' }

$netRetry = $false
$retry = @{}
if ($unsupported) { write-log 'PowerShell version unsupported' }
foreach ($step in $steps) {
  if ((test-path "$state\$step.done") -or (test-path "$state\$step.failed")) { continue }
  if ($unsupported) {
    write-state "$state\$step.failed" 'PowerShell version unsupported'
    continue
  }

  # Nothing brings a missing script back: fail the step and keep its inputs (the cleanup needs every step done).
  if ($step -ne 'agent' -and
      -not (test-path -literalpath $scripts[$step] -pathtype leaf)) {
    write-state "$state\$step.failed" 'script missing, inputs kept'
    write-log "$step failed - script missing, inputs kept"
    continue
  }

  if (-not $canRun -or -not (test-eligible $step $runs)) {
    $retry[$step] = 'run limit reached'
    continue
  }

  if ($step -eq 'agent' -and $agentLast) {
    # Defer while a restart for network changes is due in this run, or while the net step can still ask for one.
    $reason = $null
    $netOpen = ($steps -contains 'net') -and -not (test-path "$state\net.done") -and -not (test-path "$state\net.failed")
    if ($reboot) {
      $reason = 'restart for network changes first'
    } elseif ($netOpen -and (test-eligible 'net' ($runs + 1))) {
      $reason = 'network step still pending'
    }
    if ($reason) {
      if (-not (test-path "$state\agent.deferred")) {
        write-state "$state\agent.deferred" ([datetime]::UtcNow.ToString('o'))
      }
      $existing = get-service -name 'Incus-Agent' -erroraction silentlycontinue
      $status = 'not installed'
      if ($existing) { $status = [string]$existing.Status }
      $retry[$step] = "deferred - $reason"
      write-log "Incus agent install deferred: $reason (Incus-Agent service: $status)"
      if (-not $reboot) { $netRetry = $true }
      continue
    }
  }

  write-log "Starting $step"
  $path = $scripts[$step]
  if ($step -eq 'agent') {
    # Incus attaches the drive for every Windows target, so a drive that is not found is unfinished work. Each new
    # reason is logged here, because the FAILED branch of the last run logs no pending step.
    try {
      protect-agent-dirs
    } catch {
      $retry[$step] = "Incus agent preparation failed: $($_.Exception.Message)"
      write-log $retry[$step]
      continue
    }
    try {
      $probe = wait-agent
    } catch {
      $retry[$step] = "Incus agent discovery failed: $($_.Exception.Message)"
      write-log $retry[$step]
      continue
    }
    if ($probe.Status -ne 'Ready') {
      $retry[$step] = $probe.Reason
      write-log $retry[$step]
      write-agent-drives $probe.Drives
      continue
    }
    $path = $probe.Path
  }

  $code = invoke-child $step $path
  if ($code -is [hashtable]) {
    $retry[$step] = "Cannot start $step ($($code.LaunchError))"
    write-log $retry[$step]
    continue
  }

  write-log "$step exited with code $code"
  if ($step -eq 'agent' -and $code -eq 0) {
    try {
      schtasks /query /tn "Incus Agent Setup" | out-null
      if ($LASTEXITCODE -ne 0) { throw "Incus Agent Setup query failed ($LASTEXITCODE)" }
      if (-not (test-path -literalpath 'C:\Program Files\Incus-Agent\incus-agent-setup.ps1' -pathtype leaf)) {
        throw 'Incus agent setup script missing'
      }
      wait-agent-service
    } catch {
      $retry[$step] = $_.Exception.Message
      write-log "Incus agent verification failed: $($retry[$step])"
      continue
    }
  }

  if ($code -eq 0 -or ($step -eq 'net' -and $code -eq 3010)) {
    # A step counts as done only when its registry changes are on disk: an unclean stop of the guest loses unflushed
    # registry writes while the done marker stays.
    $flush = flush-hives
    if ($flush -ne 0) { throw "Registry flush failed before marking $step done (rc=$flush)" }
    write-state "$state\$step.done" ([datetime]::UtcNow.ToString('o'))
    if ($code -eq 3010) { $reboot = $true }
  } elseif ($code -eq 124 -and $step -ne 'agent') {
    $retry[$step] = "timed out after 300 seconds, see $($logs[$step])"
  } elseif ($code -eq 2 -and $step -ne 'agent') {
    $reason = "exit 2, see $($logs[$step])"
    if (test-path $logs[$step]) { $reason += " - $(get-content -path $logs[$step] -tail 1)" }
    if ($step -eq 'net' -and (test-path "$state\net.started")) { $reason = $partial }
    write-state "$state\$step.failed" $reason
  } else {
    $retry[$step] = "exit $code, see $($logs[$step])"
  }
}

$failed = @()
$pending = @()
$summary = foreach ($step in $steps) {
  if (test-path "$state\$step.done") {
    "$step done"
  } elseif (test-path "$state\$step.failed") {
    $failed += $step
    '{0} failed - {1}' -f $step, [io.file]::ReadAllText("$state\$step.failed")
  } else {
    $pending += $step
    "$step unfinished - $($retry[$step])"
  }
}

# The restart comes before the cleanup and the FAILED report: both can stop with an error, and the completed NIC
# change needs the restart. They run at the next boot. A deferred agent also waits for a restart that retries a
# pending network step (at most twice: the network step runs in attempts 1-3 only).
if ($reboot -or $netRetry) {
  foreach ($step in $pending) { write-log "Pending $step - $($retry[$step])" }
  if ($reboot) {
    write-log 'Requesting reboot for network changes'
  } else {
    write-log 'Requesting reboot to retry the network changes'
  }
  $flush = flush-hives
  if ($flush -ne 0) { write-log "WARNING: registry flush before the restart failed (rc=$flush), restarting anyway" }
  request-restart
  exit 0
}

if ($pending.count -eq 0 -and $failed.count -eq 0) {
  write-log 'All steps done, cleaning up'
  $files = @('C:\migration_manager_disk_ids', 'C:\migration_manager_nics', 'C:\migration_manager_old_guids',
             $scripts['disk'], $scripts['net'])
  foreach ($file in $files) {
    if (test-path $file) { remove-item $file }
  }
  if (test-path "hklm:\$service") {
    reg delete "hklm\$service" /f | out-null
    if ($LASTEXITCODE -ne 0) { throw "Service deletion failed ($LASTEXITCODE)" }
  }
  $receipt = 'first-boot-state-done-' + [datetime]::UtcNow.ToString('yyyyMMddTHHmmssfffffffZ')
  rename-item -path $state -newname $receipt
  if (test-path 'C:\migration-manager-first-boot.ps1') { remove-item 'C:\migration-manager-first-boot.ps1' }
} elseif ($pending.count -eq 0 -or -not (test-any-eligible $pending ($runs + 1))) {
  $report = "$root\first-boot-FAILED.txt"
  if (($pending -contains 'disk') -and (test-path $logs['disk'])) {
    $summary += get-content -path $logs['disk'] -tail 1
  }
  set-content -path $report -value $summary
  write-log "FAILED after $runs run(s), see $report"
  reg add "hklm\$service" /v Start /t REG_DWORD /d 4 /f | out-null
  if ($LASTEXITCODE -ne 0) { throw "Service disable failed ($LASTEXITCODE)" }
} else {
  foreach ($step in $pending) { write-log "Pending $step - $($retry[$step])" }
}
