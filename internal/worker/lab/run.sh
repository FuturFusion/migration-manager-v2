#!/bin/bash
# Run only in a disposable lab VM with explicitly designated migration disks.
set -euo pipefail
export LC_ALL=C

[[ $EUID == 0 && ${MM_LAB:-} == 1 ]] || {
  echo "Requires root and MM_LAB=1" >&2
  exit 1
}

L=${1:?layout required}
C=${2:-}
B=./preview.test

case "$L" in
  plain|efi|lvm|lvm2|mixed|btrfs|btrfs5|btrfstop|mbr|dirtyext4|dirtyxfs|windows) ;;
  *) echo "Unknown layout: $L" >&2; exit 1 ;;
esac

case "$C" in
  ""|killed|lvm-config|modified-reference) ;;
  final)
    [[ $L == plain || $L == windows ]] || exit 1
    ;;
  agent-dir|agent-file|main-link|recovery-link|wof|wim|wim-link|wim-cancel|dirty|clear-key|locked)
    [[ $L == windows ]] || exit 1
    ;;
  worker-disk|loop|dangling|fifo)
    [[ $L == plain ]] || exit 1
    ;;
  writable-lv|autoactivation)
    [[ $L == lvm || $L == lvm2 ]] || exit 1
    ;;
  *) echo "Unknown control: $C" >&2; exit 1 ;;
esac

export MM_LAB_CONTROL="$C"
export MM_LAB_LAYOUT="$L"
export MM_LAB_SOURCES=lab-root
if [[ $L == lvm2 ]]; then
  export MM_LAB_SOURCES=lab-root,lab-disk1
fi

LOG="/root/lab-$L${C:+-$C}.log"
LAST=$(mktemp)
CONF=/etc/lvm/lvmlocal.conf
SAVED="$CONF.lab"

[[ ! -e $SAVED ]] || {
  echo "Previous configuration backup still exists" >&2
  exit 1
}

cleanup() {
  if [[ -e $SAVED ]]; then
    mv "$SAVED" "$CONF"
  fi
  rm -f "$LAST"
}
trap cleanup EXIT

: > "$LOG"

step() {
  MM_LAB_STEP="$1" "$B" -test.run '^TestLabPreview$' -test.v 2>&1 |
    tee -a "$LOG" | tee "$LAST"
  if [[ $1 == disks ]]; then
    grep -q 'LAB-DISKS ' "$LAST"
  else
    grep -Fq "LAB-OK $1" "$LAST"
  fi
}

step disks
MM_LAB_DISKS=$(sed -n 's/.*LAB-DISKS //p' "$LAST")
[[ -n $MM_LAB_DISKS ]]
export MM_LAB_DISKS
read -r -a DISKS <<< "$MM_LAB_DISKS"

for d in "${DISKS[@]}"; do
  [[ -b $d ]] || exit 1
done

hashes() {
  sync
  sha256sum "${DISKS[@]}"
}

state() {
  dmsetup ls | sort
  losetup -n -O NAME | sort
  awk '$5 ~ "^/(run/(mount(/|$)|dislocker-discovery-)|tmp/(inject-drivers|dryrun)(/|$))" {print $1, $5, $6}' /proc/self/mountinfo | sort
}

windows_evidence() {
  awk -v control="$C" -v full="$1" -v recovery="${MM_LAB_RECOVERY:-}" -v count="${MM_LAB_INDICES:-}" '
    /Acquiring Windows mount|Acquired Windows mount|Verified Windows (mount|repair fallback)|Released Windows mount|Windows discovery launch failed/ {
      split("", a)
      for (i = 1; i <= NF; i++) {
        split($i, pair, "=")
        a[pair[1]] = pair[2]
      }
      t = a["target"]; k = a["kind"]; id = a["mount_id"]; n = a["attempt"]
      if (!t || !k || (n != 1 && n != 2)) bad++
      if (/Acquiring Windows mount/) {
        if (state[t] || a["records"] != "0" || (n == 2) != retry[t]) bad++
        state[t] = 1
        next
      }
      if (/Windows discovery launch failed/) {
        if (state[t] != 1 || k != "discovery" || n != 1 || a["records"] != "0") bad++
        state[t] = 4
        next
      }
      if (/Released Windows mount/) {
        if (a["records"] != "0") bad++
        if (state[t] == 4) {
          if (k != "discovery" || n != 1 || (id != "\"\"" && id !~ /^[0-9]+$/)) bad++
        } else if (state[t] != 3 || id != saved[t]) bad++
        state[t] = 0
        next
      }
      if (id !~ /^[0-9]+$/ || a["records"] != 1) bad++
      if (/Acquired Windows mount/) {
        if (state[t] != 1) bad++
        saved[t] = id
        state[t] = 2
        next
      }
      if (state[t] != 2 || saved[t] != id) bad++
      state[t] = 3
      f = "," a["flags"] ","
      ro = index(f, ",ro,") > 0
      rw = index(f, ",rw,") > 0
      fallback = /Verified Windows repair fallback/
      if (ro == rw || ro != (fallback || k == "iso" || k == "discovery")) bad++
      if (!index(f, ",nodev,") || !index(f, ",nosuid,")) bad++
      if (!fallback && k != "iso" && !index(f, ",nosymfollow,")) bad++
      retry[t] = fallback
      if (fallback) {
        if (n != 1 || k !~ /^(main|decrypted|recovery)$/) bad++
        repairs++
        next
      }
      seen[k]++
      if (k == "winre" && a["index"] != seen[k]) bad++
    }
    END {
      for (t in state) if (state[t] || retry[t]) bad++
      if (seen["main"] + seen["decrypted"] != 1 || seen["iso"] != full) bad++
      if (seen["decrypted"] != seen["dislocker"]) bad++
      if (control == "clear-key" && (!seen["discovery"] || !seen["decrypted"])) bad++
      if (control == "dirty" && !repairs) bad++
      if (recovery == "yes" && !seen["recovery"]) bad++
      if (recovery == "no" && seen["recovery"]) bad++
      if (full && seen["recovery"] && control != "wof" && !seen["winre"]) bad++
      if (control == "wof" && seen["winre"]) bad++
      if (full && control != "wof" && count != "" && seen["winre"] != count) bad++
      exit bad != 0
    }' "$LAST"
}

deny_write() {
  local msg
  [[ -b $1 ]] || {
    echo "Not a block device: $1" >&2
    exit 1
  }

  # nocreat: a node that a partition re-read removed for a moment must not become a plain file.
  if msg=$(dd if=/dev/zero of="$1" bs=4096 count=1 seek=1000 \
      conv=notrunc,nocreat status=none 2>&1); then
    echo "Unexpected successful write to $1" >&2
    exit 1
  fi

  [[ $msg == *"Operation not permitted"* ]] || {
    echo "Unexpected direct-write failure: $msg" >&2
    exit 1
  }
}

if [[ $L == windows ]]; then
  : "${MM_LAB_WINDOWS_VERSION:?Windows version required}"
  echo "Using pre-provisioned disposable Windows fixture"
else
  bash ./mkguest.sh "$L" "$C"
fi

before=$(hashes)
baseline=$(state)
printf '%s\n' "$before" | tee -a "$LOG"

if [[ $C == lvm-config ]]; then
  mv "$CONF" "$SAVED"
  step reject-config
  after=$(hashes)
  [[ $before == "$after" ]]
  echo "PASS: incompatible LVM configuration refused"
  exit 0
fi

if [[ $C == killed ]]; then
  rc=0
  MM_LAB_STEP=interrupt "$B" -test.run '^TestLabPreview$' -test.v >> "$LOG" 2>&1 || rc=$?
  [[ $rc == 137 ]]
else
  step protect
fi

step check

if [[ $C != killed ]]; then
  for d in "${DISKS[@]}"; do
    deny_write "$d"
  done

  # A write attempt on a whole disk makes udev re-read its partition table; wait for the partitions.
  udevadm settle
  D=$(lsblk -dno PATH,SERIAL | awk '$2=="incus_root" {print $1}')
  [[ " $MM_LAB_DISKS " == *" $D "* ]]
  [[ -b ${D}1 ]]
  deny_write "${D}1"
fi

if [[ $C == autoactivation ]]; then
  for d in "${DISKS[@]}"; do
    nodes=$(lsblk -nrpo PATH,TYPE "$d" | awk '$2=="disk" || $2=="part" {print $1}')
    while read -r node; do
      udevadm trigger --action=add "$node"
    done <<< "$nodes"
  done

  udevadm settle
  sleep 2
  step check
  [[ $(state) == "$baseline" ]]
fi

if [[ $L == lvm || $L == lvm2 ]] && [[ $C != killed ]]; then
  step readonly-lv
  step check
fi

case "$C" in
  killed)
    ;;
  worker-disk|loop|dangling|fifo)
    case "$C" in
      worker-disk) export MM_LAB_EXPECT="it is not on an imported disk" ;;
      loop) export MM_LAB_EXPECT='Refusing fstab option "loop"' ;;
      dangling) export MM_LAB_EXPECT="Failed to open the guest /etc/fstab" ;;
      fifo) export MM_LAB_EXPECT="Refusing the guest /etc/fstab: not a regular file" ;;
    esac

    step refuse
    # Only grep status 1 proves that the conversion did not complete.
    rc=0
    grep -q "Post-migration configuration complete" "$LAST" || rc=$?
    [[ $rc == 1 ]] || {
      echo "FAIL: refusal control completed or log unreadable (grep $rc)" >&2
      exit 1
    }
    ;;
  writable-lv)
    vgchange -a y gvg
    step writable-lv
    unchanged=$(hashes)
    [[ $before == "$unchanged" ]]

    dd if=/dev/urandom of=/dev/gvg/var bs=4096 count=1 seek=10 \
      conv=notrunc,fsync status=none
    vgchange -a n gvg
    ;;
  *)
    if [[ $L == windows ]]; then
      case "$C" in
        locked)
          step windows-locked
          grep -Fq 'BitLocker without a clear key detected' "$LAST"
          ;;
        wof|wim|wim-link|wim-cancel)
          : "${MM_LAB_DRIVERS_ISO:?Windows driver ISO required}"
          step windows-clone
          windows_evidence 1
          if [[ $C != wim ]]; then grep -Fq "LAB-REFUSED $C" "$LAST"; fi
          ;;
        *)
          step windows-clone
          windows_evidence 0
          if [[ $C == agent-* || $C == *-link ]]; then
            grep -Fq "LAB-REFUSED $C" "$LAST"
          elif [[ -n ${MM_LAB_DRIVERS_ISO:-} ]]; then
            step windows
            grep -q "Successfully injected drivers" "$LAST"
            windows_evidence 1
          fi
          ;;
      esac
    else
      step linux
      # The conversion must have run to its end, not only returned without an error.
      grep -q "Post-migration configuration complete" "$LAST"
      # Every verified guest mount has the exact nodev and nosuid tokens and exactly one of ro or rw; a read-only
      # (discovery) mount is at the discovery target; the conversion verified exactly the targets of this layout.
      awk '/Verified Linux mount/ {
          n++; t = ""; f = ""
          for (i = 1; i <= NF; i++) {
            if ($i ~ /^target=/) t = substr($i, 8)
            if ($i ~ /^flags=/) f = "," substr($i, 7) ","
          }
          ro = index(f, ",ro,") > 0; rw = index(f, ",rw,") > 0
          if (!index(f, ",nodev,") || !index(f, ",nosuid,") || ro == rw) bad++
          if (ro && t != "/run/mount/target/") bad++
          if (ro) d++
        }
        END { exit !(n > 0 && d > 0 && bad == 0) }' "$LAST"
      got=$(sed -n 's/.*Verified Linux mount target=\([^ ]*\) flags=rw,.*/\1/p' "$LAST" | sort | tr '\n' ' ')
      case "$L" in
        efi) want="/run/mount/target/ /run/mount/target/boot/efi " ;;
        lvm|lvm2|mixed) want="/run/mount/target/ /run/mount/target/boot /run/mount/target/var " ;;
        *) want="/run/mount/target/ /run/mount/target/boot " ;;
      esac
      [[ $got == "$want" ]] || {
        echo "FAIL: verified conversion mounts: $got" >&2
        exit 1
      }
    fi
    ;;
esac

after=$(hashes)
printf '%s\n' "$after" | tee -a "$LOG"

if [[ $C == writable-lv ]]; then
  [[ $before != "$after" ]]
  echo "PASS: writable-LV corruption detected"
elif [[ $C == modified-reference ]]; then
  [[ $before == "$after" ]]
  modified="invalid-reference-$before"
  [[ $modified != "$after" ]]
  echo "PASS: modified reference distinguished"
else
  [[ $before == "$after" ]] || {
    echo "FAIL: imported disk contents changed" >&2
    exit 1
  }
fi

[[ $(state) == "$baseline" ]] || {
  echo "FAIL: leftover mapper, loop or mount state" >&2
  state >&2
  exit 1
}

step writable

if [[ $C == final ]]; then
  # One final-mode conversion on the disposable guest: it must run to its end and change the guest.
  if [[ $L == windows ]]; then
    step windows-final
    grep -q "Successfully injected drivers" "$LAST"
    windows_evidence 1
  else
    step linux-final
    grep -q "Post-migration configuration complete" "$LAST"
  fi
  [[ $(hashes) != "$before" ]]
  [[ $(state) == "$baseline" ]]
fi

for d in "${DISKS[@]}"; do
  [[ $(blockdev --getro "$d") == 0 ]]
done

echo "PASS: $L${C:+ $C}"
