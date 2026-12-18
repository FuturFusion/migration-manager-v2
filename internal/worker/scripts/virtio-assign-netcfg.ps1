param([switch]$Verify)

$ErrorActionPreference = 'Stop'

$started = $false
trap {
  if ($Verify) {
    write-output "NIC verification failed ($($_.Exception.Message))"
    exit 2
  }
  if ($started) {
    write-output "NIC transfer failed ($($_.Exception.Message))"
    exit 2
  }
  write-output "NIC preflight failed ($($_.Exception.Message))"
  exit 1
}

$state = 'C:\AppData\migration-manager\first-boot-state'
$plan_path = "$state\net.plan"
$marker_path = "$state\net.started"
$ascii = [text.encoding]::ASCII
$virtio = '\ARed Hat VirtIO Ethernet Adapter(?: #[0-9]+)?\z'

# net_class_guid is a constant GUID under which all network adapters live.
$net_class_guid = "{4D36E972-E325-11CE-BFC1-08002bE10318}"
$class_root = "hklm:\system\currentcontrolset\control\class\$net_class_guid"
$network_root = "hklm:\system\currentcontrolset\control\network\$net_class_guid"

$nics_path = 'C:\migration_manager_nics'
$guids_path = 'C:\migration_manager_old_guids'
$exclusions = @{
  '!ABSENT' = 'no permanent-address history'
  '!NO_PAIR' = 'no history GUID has both required registry keys'
  '!AMBIGUOUS' = 'multiple history GUIDs have both required registry keys'
}

function exit-input($reason) {
  throw $reason
}

function read-niclines($path, $bytes) {
  $text = $ascii.GetString($bytes)
  if ($text -cnotmatch '\A(?:[A-Z0-9!{} _-]+\n)+\z') { throw "invalid content in $path" }
  return $text.TrimEnd([char]10) -split "`n"
}

# Read and check both manifests: the same MACs in the same order, each with its old GUID or an exclusion code.
function read-nicmanifest($mac_bytes, $guid_bytes) {
  $macs = @(read-niclines $nics_path $mac_bytes)
  $records = @(read-niclines $guids_path $guid_bytes)
  if ($macs.count -eq 0) { exit-input 'empty manifest' }
  if ($macs.count -ne $records.count) { exit-input 'manifest mismatch' }

  $mappings = @()
  $seen_macs = @{}
  $seen_guids = @{}
  for ($i = 0; $i -lt $macs.count; $i++) {
    $mac = $macs[$i]
    if ($mac -cnotmatch '^[0-9A-F]{2}(-[0-9A-F]{2}){5}$') { exit-input 'malformed record' }
    if ($seen_macs.containskey($mac)) { exit-input 'duplicate MAC' }
    $seen_macs[$mac] = $true

    $cols = @($records[$i] -split ' ')
    if ($cols.count -ne 2) { exit-input 'malformed record' }
    if ($cols[1] -cne $mac) { exit-input 'manifest mismatch' }
    if ($cols[0].startswith('!')) {
      if (-not $exclusions.containskey($cols[0])) { exit-input 'unknown exclusion' }
      $mappings += [pscustomobject]@{ mac = $mac; exclusion = $cols[0] }
      continue
    }
    if ($cols[0] -cnotmatch '^\{[0-9A-F]{8}-[0-9A-F]{4}-[0-9A-F]{4}-[0-9A-F]{4}-[0-9A-F]{12}\}$') { exit-input 'malformed record' }
    if ($seen_guids.containskey($cols[0])) { exit-input 'duplicate GUID' }
    $seen_guids[$cols[0]] = $true
    $mappings += [pscustomobject]@{ mac = $mac; old_guid = $cols[0] }
  }
  return ,$mappings
}

# Find the present adapter of each MAC. Returns the reason for each MAC that is not resolved.
function find-nicadapters($mappings, $snapshot) {
  $unresolved = [ordered]@{}
  foreach ($mapping in $mappings) {
    $found = @($snapshot | where-object { $_.macaddress -eq $mapping.mac })
    if ($found.count -eq 0) { $unresolved[$mapping.mac] = 'adapter missing'; continue }
    if ($found.count -gt 1) { $unresolved[$mapping.mac] = 'multiple adapters'; continue }
    if ([string]::IsNullOrWhiteSpace($found[0].interfacedescription)) { $unresolved[$mapping.mac] = 'description unavailable'; continue }
    $mapping | add-member -notepropertyname adapter -notepropertyvalue $found[0] -force
  }
  return $unresolved
}

function wait-nicadapters($mappings, $live_guids, $observed) {
  $timer = [diagnostics.stopwatch]::StartNew()
  $unresolved = [ordered]@{}
  while ($timer.ElapsedMilliseconds -lt 180000) {
    $job = get-netadapter -asjob -erroraction stop
    try {
      $seconds = [int][math]::Floor((180000 - $timer.ElapsedMilliseconds) / 1000)
      if ($seconds -lt 1 -or $null -eq (wait-job -job $job -timeout $seconds)) { break }
      if ($job.State -ne 'Completed') { throw "NIC enumeration job ended in state $($job.State)" }
      $snapshot = @(receive-job -job $job -erroraction stop)
      if ($null -ne $observed) { $observed.snapshot = $snapshot }
    } finally {
      remove-job -job $job -force
    }

    $unresolved = find-nicadapters $mappings $snapshot
    $remaining = 180000 - $timer.ElapsedMilliseconds
    if ($remaining -le 0) { break }
    if ($unresolved.count -eq 0) {
      foreach ($adapter in $snapshot) {
        $live = [guid]::Empty
        if ([guid]::TryParse([string]$adapter.interfaceguid, [ref]$live)) {
          $live_guids[$live.ToString('B').ToUpperInvariant()] = $true
        }
      }
      return
    }
    start-sleep -milliseconds ([math]::Min(1000, [int]$remaining))
  }

  foreach ($mac in $unresolved.keys) { write-output ("NIC {0} unresolved ({1})" -f $mac, $unresolved[$mac]) }
  throw 'NIC enumeration timed out'
}

# Resolve every identity before the first registry change.
function get-nictransferplan($transfer) {
  $indexes = @(foreach ($key in (get-childitem -literalpath $class_root)) {
    if ($key.pschildname -notmatch '\A[0-9]+\z') { continue }
    $props = get-itemproperty -literalpath $key.pspath
    if ($props.netcfginstanceid -isnot [string]) { continue }
    [pscustomobject]@{ index = $key.pschildname; cfg = $props.netcfginstanceid; dev = $props.deviceinstanceid }
  })

  $identities = @{}
  foreach ($step in $transfer) {
    $new_guid = [guid]::Parse([string]$step.adapter.interfaceguid).ToString('B')
    $old_connection = "$network_root\$($step.old_guid)\connection"
    $new_connection = "$network_root\$new_guid\connection"
    $old_props = get-itemproperty -literalpath $old_connection
    $old_pnp = $old_props.pnpinstanceid
    if ($old_pnp -isnot [string] -or [string]::IsNullOrWhiteSpace($old_pnp) -or $old_pnp.IndexOf([char]0) -ge 0) {
      throw "NIC $($step.mac) unresolved (invalid old PnPInstanceId)"
    }
    $old_name = $old_props.name
    if ($old_name -isnot [string] -or [string]::IsNullOrWhiteSpace($old_name)) {
      throw "NIC $($step.mac) unresolved (old GUID $($step.old_guid), invalid Connection Name '$old_name')"
    }

    $old_matches = @($indexes | where-object {
      $_.cfg -ieq $step.old_guid -and $_.dev -is [string] -and $_.dev -ieq $old_pnp
    })
    $new_matches = @($indexes | where-object { $_.cfg -ieq $new_guid })
    if ($old_matches.count -ne 1 -or $new_matches.count -ne 1) {
      throw "NIC $($step.mac) unresolved (old index matches=$($old_matches.count), new index matches=$($new_matches.count))"
    }

    $new_pnp = (get-itemproperty -literalpath $new_connection).pnpinstanceid
    if ($new_pnp -isnot [string] -or [string]::IsNullOrWhiteSpace($new_pnp) -or $new_pnp.IndexOf([char]0) -ge 0) {
      throw "NIC $($step.mac) unresolved (invalid new PnPInstanceId)"
    }
    $adapter_pnp = $step.adapter.pnpdeviceid
    if ($adapter_pnp -isnot [string] -or -not $new_pnp.Equals($adapter_pnp, [StringComparison]::OrdinalIgnoreCase)) {
      throw "NIC $($step.mac) unresolved (new PnPInstanceId does not match present adapter)"
    }
    if ($new_matches[0].dev -is [string] -and $new_matches[0].dev -ine $new_pnp) {
      throw "NIC $($step.mac) unresolved (conflicting new device ID)"
    }

    $old_index = $old_matches[0].index
    $new_index = $new_matches[0].index
    foreach ($id in @($step.old_guid, $new_guid, $old_index, $new_index, "pnp:$old_pnp", "pnp:$new_pnp", "netsetup:$($step.old_guid)")) {
      if ($identities.containskey($id)) { throw "NIC $($step.mac) unresolved (conflicting identity $id)" }
      $identities[$id] = $true
    }

    get-itemproperty -literalpath "$class_root\$old_index\linkage" | out-null
    $step | add-member -notepropertyname old_pnp -notepropertyvalue $old_pnp -force
    $step | add-member -notepropertyname new_pnp -notepropertyvalue $new_pnp -force
    $step | add-member -notepropertyname old_name -notepropertyvalue $old_name -force
    $step | add-member -notepropertyname new_guid -notepropertyvalue $new_guid -force
    $step | add-member -notepropertyname old_index -notepropertyvalue $old_index -force
    $step | add-member -notepropertyname new_index -notepropertyvalue $new_index -force
    $step
  }
}

# NetworkSetup2 is protected even for SYSTEM. Open existing keys only.
function initialize-nichelper {
  $temp = $env:TEMP
  $tmp = $env:TMP
  try {
    $env:TEMP = $state
    $env:TMP = $state
    add-type -typedefinition @'
using System;
using System.Collections.Generic;
using System.Runtime.InteropServices;
using System.Text;

public static class NicNetSetup {
  const int REG_OPTION_BACKUP_RESTORE = 0x4;
  const int KEY_READ = 0x20019;
  const int KEY_SET_VALUE = 0x0002;
  const uint OwnerType = 0xffff0012;
  const string Interfaces = @"SYSTEM\CurrentControlSet\Control\NetworkSetup2\Interfaces";
  static readonly IntPtr HKLM = new IntPtr(unchecked((int)0x80000002));
  static readonly UnicodeEncoding Utf16 = new UnicodeEncoding(false, false, true);

  [StructLayout(LayoutKind.Sequential, Pack = 4)]
  struct TokenPrivileges { public int Count; public long Luid; public int Attributes; }

  [DllImport("kernel32.dll")]
  static extern IntPtr GetCurrentProcess();
  [DllImport("kernel32.dll", SetLastError = true)]
  static extern bool CloseHandle(IntPtr handle);
  [DllImport("advapi32.dll", SetLastError = true)]
  static extern bool OpenProcessToken(IntPtr process, uint access, out IntPtr token);
  [DllImport("advapi32.dll", SetLastError = true, CharSet = CharSet.Unicode)]
  static extern bool LookupPrivilegeValue(string system, string name, out long luid);
  [DllImport("advapi32.dll", SetLastError = true)]
  static extern bool AdjustTokenPrivileges(IntPtr token, bool disableAll, ref TokenPrivileges state, int length, IntPtr previous, IntPtr returned);
  [DllImport("advapi32.dll", CharSet = CharSet.Unicode)]
  static extern int RegOpenKeyEx(IntPtr key, string subKey, int options, int sam, out IntPtr result);
  [DllImport("advapi32.dll", CharSet = CharSet.Unicode)]
  static extern int RegEnumValue(IntPtr key, int index, StringBuilder name, ref int chars, IntPtr reserved, out uint type, IntPtr data, ref int length);
  [DllImport("advapi32.dll", CharSet = CharSet.Unicode)]
  static extern int RegQueryValueEx(IntPtr key, string name, IntPtr reserved, out uint type, [Out] byte[] data, ref int length);
  [DllImport("advapi32.dll", CharSet = CharSet.Unicode)]
  static extern int RegSetValueEx(IntPtr key, string name, int reserved, uint type, byte[] data, int length);
  [DllImport("advapi32.dll")]
  static extern int RegCloseKey(IntPtr key);

  static void Enable(IntPtr token, string name) {
    TokenPrivileges state = new TokenPrivileges();
    state.Count = 1;
    state.Attributes = 2; // SE_PRIVILEGE_ENABLED
    if (!LookupPrivilegeValue(null, name, out state.Luid)) {
      throw new Exception("LookupPrivilegeValue " + name + " rc=" + Marshal.GetLastWin32Error());
    }
    bool ok = AdjustTokenPrivileges(token, false, ref state, 0, IntPtr.Zero, IntPtr.Zero);
    int error = Marshal.GetLastWin32Error();
    if (!ok || error != 0) { throw new Exception("AdjustTokenPrivileges " + name + " rc=" + error); }
  }

  public static void EnablePrivileges(bool write) {
    IntPtr token;
    if (!OpenProcessToken(GetCurrentProcess(), 0x28, out token)) {
      throw new Exception("OpenProcessToken rc=" + Marshal.GetLastWin32Error());
    }
    bool closed;
    try {
      Enable(token, "SeBackupPrivilege");
      if (write) { Enable(token, "SeRestorePrivilege"); }
    } finally {
      closed = CloseHandle(token);
    }
    if (!closed) { throw new Exception("CloseHandle(token) rc=" + Marshal.GetLastWin32Error()); }
  }

  static void Check(int rc, string operation) {
    if (rc != 0) { throw new Exception(operation + " rc=" + rc); }
  }

  static bool WithKey(string path, int access, Action<IntPtr> use) {
    IntPtr key;
    int rc = RegOpenKeyEx(HKLM, path, REG_OPTION_BACKUP_RESTORE, access, out key);
    if (rc == 2 && path == Interfaces) { return false; }
    Check(rc, "RegOpenKeyEx " + path);
    try {
      if (use != null) { use(key); }
    } finally {
      rc = RegCloseKey(key);
    }
    Check(rc, "RegCloseKey " + path);
    return true;
  }

  public static bool Probe() {
    return WithKey(Interfaces, KEY_READ, null);
  }

  public static string Encode(string value) {
    return Convert.ToBase64String(Utf16.GetBytes(value));
  }

  static byte[] Decode(string field) {
    byte[] bytes = Convert.FromBase64String(field);
    if (Convert.ToBase64String(bytes) != field) { throw new Exception("noncanonical base64"); }
    return bytes;
  }

  public static string Text(string field) {
    string value = Utf16.GetString(Decode(field));
    if (String.IsNullOrWhiteSpace(value) || value.IndexOf('\0') >= 0) { throw new Exception("invalid plan text"); }
    return value;
  }

  // Sort complete name:type:data tokens so registry enumeration order is immaterial.
  public static string Linkage(string path) {
    List<string> values = new List<string>();
    WithKey(path, KEY_READ, key => {
      StringBuilder name = new StringBuilder(16384);
      for (int i = 0; ; i++) {
        int chars = name.Capacity, size = 0;
        uint type, actual;
        int rc = RegEnumValue(key, i, name, ref chars, IntPtr.Zero, out type, IntPtr.Zero, ref size);
        if (rc == 259) { break; } // ERROR_NO_MORE_ITEMS
        Check(rc, "RegEnumValue");
        if (name.Length != chars) { throw new Exception("invalid Linkage name"); }
        byte[] data = new byte[size];
        Check(RegQueryValueEx(key, name.ToString(), IntPtr.Zero, out actual, data, ref size), "RegQueryValueEx(Linkage)");
        if (type != actual || size != data.Length) { throw new Exception("Linkage changed while reading"); }
        values.Add(Encode(name.ToString()) + ":" + type.ToString("x8") + ":" + Convert.ToBase64String(data));
      }
    });
    values.Sort(StringComparer.Ordinal);
    return values.Count == 0 ? "-" : String.Join(",", values.ToArray());
  }

  public static void CheckLinkage(string field) {
    if (field == "-") { return; }
    Dictionary<string, bool> names = new Dictionary<string, bool>(StringComparer.OrdinalIgnoreCase);
    string previous = "";
    foreach (string token in field.Split(',')) {
      string[] parts = token.Split(':');
      if (parts.Length != 3 || String.CompareOrdinal(previous, token) >= 0 ||
          !System.Text.RegularExpressions.Regex.IsMatch(parts[1], @"\A[0-9a-f]{8}\z")) {
        throw new Exception("invalid Linkage entry");
      }
      string name = Utf16.GetString(Decode(parts[0]));
      if (name.IndexOf('\0') >= 0 || name.Length >= 16384) { throw new Exception("invalid Linkage name"); }
      names.Add(name, true);
      Decode(parts[2]);
      previous = token;
    }
  }

  static string OwnerPath(string guid) {
    return Interfaces + "\\" + guid + @"\Properties\{a111f1f4-5923-47c0-9a68-d0bafb577901}\0032";
  }

  static int Query(IntPtr key, byte[] data) {
    uint type;
    int length = data == null ? 0 : data.Length;
    int rc = RegQueryValueEx(key, null, IntPtr.Zero, out type, data, ref length);
    Check(rc, data == null ? "RegQueryValueEx(size)" : "RegQueryValueEx(data)");
    if (type != OwnerType) { throw new Exception("owner type=0x" + type.ToString("x8") + ", expected 0xffff0012"); }
    if (length <= 0 || (length & 1) != 0) { throw new Exception("invalid owner byte count " + length); }
    return length;
  }

  public static string ReadOwner(string guid) {
    byte[] data = null;
    WithKey(OwnerPath(guid), KEY_READ, key => {
      data = new byte[Query(key, null)];
      int length = Query(key, data);
      if (length != data.Length) { throw new Exception("owner byte count changed from " + data.Length + " to " + length); }
    });
    string id = Utf16.GetString(data);
    if (id.EndsWith("\0", StringComparison.Ordinal)) { id = id.Substring(0, id.Length - 1); }
    if (String.IsNullOrWhiteSpace(id) || id.IndexOf('\0') >= 0) {
      throw new Exception("blank owner or embedded NUL in " + data.Length + " bytes");
    }
    return id;
  }

  public static void WriteOwner(string guid, string id) {
    byte[] data = Utf16.GetBytes(id + "\0");
    WithKey(OwnerPath(guid), KEY_SET_VALUE, key => {
      Check(RegSetValueEx(key, null, 0, OwnerType, data, data.Length), "RegSetValueEx");
    });
  }
}
'@
  } finally {
    $env:TEMP = $temp
    $env:TMP = $tmp
  }
  [NicNetSetup]::EnablePrivileges((-not $Verify))
}

function get-netsetupaction($step) {
  $owner = [NicNetSetup]::ReadOwner($step.old_guid)
  if ([string]::Equals($owner, $step.new_pnp, [StringComparison]::OrdinalIgnoreCase)) { return 'already new' }
  if ([string]::Equals($owner, $step.old_pnp, [StringComparison]::OrdinalIgnoreCase)) { return 'update' }
  throw "unexpected owner '$owner', expected '$($step.old_pnp)' or '$($step.new_pnp)'"
}

function get-digest([byte[]]$bytes) {
  $sha = [security.cryptography.sha256]::Create()
  try {
    return [bitconverter]::ToString($sha.ComputeHash($bytes)).Replace('-', '').ToLowerInvariant()
  } finally {
    $sha.Dispose()
  }
}

function manifest-digests($mac_bytes, $guid_bytes) {
  return 'INPUT {0} {1}' -f (get-digest $mac_bytes), (get-digest $guid_bytes)
}

# The expected digest comes from the writer before publication, from net.started on recovery.
function read-nicplan($expected) {
  $bytes = [io.file]::ReadAllBytes($plan_path)
  if ($expected -cnotmatch '\A[0-9a-f]{64}\z' -or (get-digest $bytes) -cne $expected) { throw 'net.plan digest mismatch' }
  $text = $ascii.GetString($bytes)
  $lines = $text.Split([char]10)
  if ($text -cmatch '[^A-Za-z0-9{}!_ +/=:,\n-]' -or $lines.Length -lt 5 -or $lines[-1] -cne '' -or
      $lines[0] -cnotmatch '\ANET 1 [01]\z' -or $lines[-3] -cne $inputs) { throw 'invalid plan or changed manifests' }
  $body = ($lines[0..($lines.Length - 3)] -join "`n") + "`n"
  if ($lines[-2] -cne ('END ' + (get-digest ($ascii.GetBytes($body))))) { throw 'invalid plan checksum' }

  $ids = @{}
  $batch = @()
  $macs = ''
  $records = ''
  for ($i = 1; $i -lt $lines.Length - 3; $i++) {
    $f = $lines[$i].Split(' ')
    $mac = $f[1]
    if ($f.Length -lt 3 -or $mac -cnotmatch '\A[0-9A-F]{2}(-[0-9A-F]{2}){5}\z') { throw 'invalid plan MAC' }
    $ids.Add("mac:$mac", $true)
    $macs += "$mac`n"
    $records += "$($f[2]) $mac`n"
    if ($f[0] -ceq 'EXCLUDED') {
      if ($f.Length -ne 3 -or $exclusions.Keys -cnotcontains $f[2]) { throw 'invalid exclusion' }
      continue
    }
    if ($f[0] -ceq 'NONVIRTIO') {
      if ($f.Length -ne 4 -or [NicNetSetup]::Text($f[3]) -cmatch $virtio) { throw 'invalid non-VirtIO record' }
      $guids = @($f[2])
    } elseif ($f[0] -ceq 'TRANSFER' -and $f.Length -eq 10) {
      $guids = @($f[2], $f[3])
      foreach ($index in $f[4], $f[5]) {
        if ($index -cnotmatch '\A[0-9]+\z') { throw 'invalid class index' }
        $ids.Add("index:$index", $true)
      }
      $old = [NicNetSetup]::Text($f[6])
      $new = [NicNetSetup]::Text($f[7])
      $ids.Add("pnp:$old", $true)
      $ids.Add("pnp:$new", $true)
      [NicNetSetup]::CheckLinkage($f[9])
      $batch += [pscustomobject]@{
        mac = $mac; old_guid = $f[2]; new_guid = $f[3]; old_index = $f[4]; new_index = $f[5]
        old_pnp = $old; new_pnp = $new; old_name = [NicNetSetup]::Text($f[8]); linkage = $f[9]
      }
    } else {
      throw 'invalid plan record'
    }
    foreach ($id in $guids) {
      if (([guid]$id).ToString('B').ToUpperInvariant() -cne $id -or [guid]$id -eq [guid]::Empty) { throw 'invalid plan GUID' }
      $ids.Add("guid:$id", $true)
    }
  }

  # Reconstruct both manifest streams in order, including every excluded adapter.
  if ($batch.Count -eq 0 -or (manifest-digests ($ascii.GetBytes($macs)) ($ascii.GetBytes($records))) -cne $inputs) {
    throw 'empty transfer or incomplete plan'
  }
  return [pscustomobject]@{ netsetup = ($lines[0] -ceq 'NET 1 1'); transfer = $batch }
}

function assert-nictransfer($step, $netsetup, $snapshot) {
  $found = 0
  $ignore = [StringComparison]::OrdinalIgnoreCase
  foreach ($adapter in $snapshot) {
    $live = [guid]::Empty
    $mac = $step.mac.Equals($adapter.macaddress, $ignore)
    $guid = [guid]::TryParse([string]$adapter.interfaceguid, [ref]$live) -and $live -eq [guid]$step.old_guid
    $pnp = $step.new_pnp.Equals($adapter.pnpdeviceid, $ignore)
    if ($mac -or $guid -or $pnp) {
      if (-not ($mac -and $guid -and $pnp) -or $adapter.interfacedescription -cnotmatch $virtio) {
        throw 'conflicting live identity or non-VirtIO adapter'
      }
      $found++
    }
  }
  if ($found -ne 1) { throw "matching live adapters=$found" }

  $path = "system\currentcontrolset\control\class\$net_class_guid\$($step.new_index)"
  if (-not $step.linkage.Equals([NicNetSetup]::Linkage("$path\linkage"), [StringComparison]::Ordinal)) {
    throw 'Linkage mismatch'
  }
  $cfg = (get-itemproperty -literalpath "hklm:\$path").netcfginstanceid
  if ($cfg -isnot [string] -or -not $step.old_guid.Equals($cfg, $ignore)) { throw 'NetCfgInstanceId mismatch' }
  $connection = get-itemproperty -literalpath "$network_root\$($step.old_guid)\connection"
  if ($connection.name -isnot [string] -or -not $step.old_name.Equals($connection.name, [StringComparison]::Ordinal)) {
    throw 'Connection Name mismatch'
  }
  if ($connection.pnpinstanceid -isnot [string] -or -not $step.new_pnp.Equals($connection.pnpinstanceid, $ignore)) {
    throw 'Connection PnPInstanceId mismatch'
  }
  if ([NicNetSetup]::Probe() -ne $netsetup) { throw 'NetSetup2 presence changed' }
  if ($netsetup -and (get-netsetupaction $step) -ne 'already new') { throw 'NetSetup2 owner mismatch' }
}

try {
  $mac_bytes = [io.file]::ReadAllBytes($nics_path)
  $guid_bytes = [io.file]::ReadAllBytes($guids_path)
  $inputs = manifest-digests $mac_bytes $guid_bytes
} catch {
  write-output "NIC input invalid ($($_.Exception.Message))"
  exit 2
}

if ($Verify) {
  initialize-nichelper
  $plan = read-nicplan ($ascii.GetString([io.file]::ReadAllBytes($marker_path)))
  $observed = @{}
  $failed = $false
  try {
    wait-nicadapters $plan.transfer @{} $observed
  } catch {
    write-output "NIC enumeration failed ($($_.Exception.Message))"
    $failed = $true
  }
  foreach ($step in $plan.transfer) {
    try {
      assert-nictransfer $step $plan.netsetup $observed.snapshot
      write-output "NIC $($step.mac) PASS"
    } catch {
      write-output "NIC $($step.mac) FAIL ($($_.Exception.Message))"
      $failed = $true
    }
  }
  if ($failed) { exit 2 }
  exit 0
}

write-output "Starting network re-assignment"
if (test-path -literalpath $marker_path) { throw 'NIC transfer already started' }
try {
  $manifest = read-nicmanifest $mac_bytes $guid_bytes
} catch {
  write-output "NIC input invalid ($($_.Exception.Message))"
  exit 2
}

$mappings = @()
foreach ($entry in $manifest) {
  if ($entry.exclusion) {
    write-output ("WARNING NIC {0} excluded ({1})" -f $entry.mac, $exclusions[$entry.exclusion])
  } else {
    $mappings += $entry
  }
}
if ($mappings.count -eq 0) {
  write-output "No NIC to transfer"
  exit 0
}

write-output ("Waiting for network adapter enumeration of {0} NICs" -f $mappings.count)

$live_guids = @{}
wait-nicadapters $mappings $live_guids

# Only VirtIO adapters receive the old configuration.
$transfer = @()
foreach ($mapping in $mappings) {
  $desc = $mapping.adapter.interfacedescription
  if ($desc -cnotmatch $virtio) {
    write-output ("WARNING NIC {0} excluded (present non-VirtIO adapter '{1}')" -f $mapping.mac, $desc)
    continue
  }
  if ($live_guids.containskey($mapping.old_guid)) {
    throw "NIC $($mapping.mac) unresolved (old GUID $($mapping.old_guid) still in use)"
  }
  $transfer += $mapping
}

if ($transfer.count -eq 0) {
  write-output "No NIC to transfer"
  exit 0
}

$transfer = @(get-nictransferplan $transfer)
if ($transfer.count -eq 0) { exit 0 }

initialize-nichelper
write-output "NetSetup2 helper ready (SeBackupPrivilege and SeRestorePrivilege enabled)"
$has_netsetup = [NicNetSetup]::Probe()

if ($has_netsetup) {
  foreach ($step in $transfer) {
    try {
      $action = get-netsetupaction $step
      $step | add-member -notepropertyname owner_action -notepropertyvalue $action -force
    } catch {
      throw "NIC $($step.mac) old GUID $($step.old_guid) during NetSetup2 owner preflight ($($_.Exception.Message))"
    }
  }
} else {
  write-output "WARNING NetworkSetup2\Interfaces absent (rc=2), skipping NetSetup2 for this batch"
}

foreach ($step in $transfer) {
  write-output ("NIC {0}: old GUID {1} index {2}, new GUID {3} index {4}" -f $step.mac, $step.old_guid, $step.old_index, $step.new_guid, $step.new_index)
  if ($has_netsetup) { write-output ("NIC {0} old GUID {1} planned NetSetup2 owner action '{2}'" -f $step.mac, $step.old_guid, $step.owner_action) }
}

function write-exclusive($path, [byte[]]$bytes) {
  $stream = new-object io.filestream($path, [io.filemode]::CreateNew, [io.fileaccess]::Write, [io.fileshare]::None, 4096, [io.fileoptions]::WriteThrough)
  try {
    $stream.Write($bytes, 0, $bytes.Length)
    $stream.Flush($true)
  } finally {
    $stream.Dispose()
  }
}

# The transfer preflight annotated the original manifest entries in place.
$rows = foreach ($entry in $manifest) {
  if ($entry.exclusion) {
    'EXCLUDED {0} {1}' -f $entry.mac, $entry.exclusion
  } elseif ($entry.adapter.interfacedescription -cnotmatch $virtio) {
    'NONVIRTIO {0} {1} {2}' -f $entry.mac, $entry.old_guid, [NicNetSetup]::Encode($entry.adapter.interfacedescription)
  } else {
    $source = "system\currentcontrolset\control\class\$net_class_guid\$($entry.old_index)\linkage"
    'TRANSFER {0} {1} {2} {3} {4} {5} {6} {7} {8}' -f $entry.mac, $entry.old_guid, $entry.new_guid.ToUpperInvariant(),
      $entry.old_index, $entry.new_index, [NicNetSetup]::Encode($entry.old_pnp), [NicNetSetup]::Encode($entry.new_pnp),
      [NicNetSetup]::Encode($entry.old_name), [NicNetSetup]::Linkage($source)
  }
}
$body = "NET 1 $([int]$has_netsetup)`n" + ($rows -join "`n") + "`n$inputs`n"
$bytes = $ascii.GetBytes($body + 'END ' + (get-digest ($ascii.GetBytes($body))) + "`n")
$digest = get-digest $bytes
if (test-path -literalpath $marker_path) { throw 'NIC transfer already started' }
[io.file]::Delete($plan_path)
write-exclusive $plan_path $bytes
$checked = read-nicplan $digest
if ($checked.transfer.Count -ne $transfer.Count) { throw 'transfer count mismatch' }
write-exclusive $marker_path ($ascii.GetBytes($digest))
$started = $true
foreach ($step in $transfer) {
  $old_net_path = "system\currentcontrolset\control\class\$net_class_guid\$($step.old_index)"
  $new_net_path = "system\currentcontrolset\control\class\$net_class_guid\$($step.new_index)"

  # Copy the old nic's linkage and GUID to the new driver's paths.
  write-output ("Transferring linkage config for NIC {0}" -f $step.mac)
  & "$env:SystemRoot\System32\reg.exe" copy "hklm\$old_net_path\linkage" "hklm\$new_net_path\linkage" /f
  if ($LASTEXITCODE -ne 0) { throw "NIC $($step.mac) during copy Linkage ($LASTEXITCODE)" }
  set-itemproperty -path "hklm:\$new_net_path" -name netcfginstanceid -value $step.old_guid

  # Copy the device ID from the new driver's nic GUID to the old driver's nic GUID.
  $old_network_path = "hklm\system\currentcontrolset\control\network\$net_class_guid\$($step.old_guid)\connection"
  $new_network_path = "hklm\system\currentcontrolset\control\network\$net_class_guid\$($step.new_guid)\connection"
  write-output ("Transferring device ID for NIC {0}" -f $step.mac)
  & "$env:SystemRoot\System32\reg.exe" copy "$new_network_path" "$old_network_path" /f
  if ($LASTEXITCODE -ne 0) { throw "NIC $($step.mac) during copy Connection ($LASTEXITCODE)" }

  $nic = "NIC $($step.mac) old GUID $($step.old_guid)"
  $old_connection = "$network_root\$($step.old_guid)\connection"
  try {
    $stage = 'restoring Connection Name'
    set-itemproperty -literalpath $old_connection -name Name -value $step.old_name
    $stage = 'verifying Connection'
    $connection = get-itemproperty -literalpath $old_connection
    if ($connection.name -isnot [string] -or -not [string]::Equals($connection.name, $step.old_name, [StringComparison]::Ordinal)) {
      throw "Name '$($connection.name)', expected '$($step.old_name)'"
    }
    if ($connection.pnpinstanceid -isnot [string] -or -not [string]::Equals($connection.pnpinstanceid, $step.new_pnp, [StringComparison]::OrdinalIgnoreCase)) {
      throw "PnPInstanceId '$($connection.pnpinstanceid)', expected '$($step.new_pnp)'"
    }
    write-output ("{0} verified Connection Name '{1}' and PnPInstanceId '{2}'" -f $nic, $connection.name, $connection.pnpinstanceid)

    if ($has_netsetup) {
      # The owner may have changed since preflight.
      $stage = 'rereading NetSetup2 owner'
      $action = get-netsetupaction $step
      write-output ("{0} NetSetup2 owner action '{1}'" -f $nic, $action)
      if ($action -eq 'update') {
        $stage = 'writing NetSetup2 owner'
        [NicNetSetup]::WriteOwner($step.old_guid, $step.new_pnp)
      }
      $stage = 'verifying NetSetup2 owner'
      $owner = [NicNetSetup]::ReadOwner($step.old_guid)
      if (-not [string]::Equals($owner, $step.new_pnp, [StringComparison]::OrdinalIgnoreCase)) {
        throw "owner '$owner', expected '$($step.new_pnp)'"
      }
      write-output ("{0} verified NetSetup2 owner '{1}'" -f $nic, $owner)
    }
  } catch {
    throw "$nic during $stage ($($_.Exception.Message))"
  }
}

exit 3010
