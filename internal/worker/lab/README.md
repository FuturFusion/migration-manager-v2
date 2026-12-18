# Post-import preview lab

This lab proves that the preview after a copy pass (`PostImportClonesOnly`) leaves every imported disk byte-identical.
It runs the production path: `ImportedDisks`, `ProtectImportedDisks`, the OS entry point in clones-only mode, then
`SetImportedDisksWritable`. `run.sh` compares a SHA-256 of every imported disk before and after, checks that no
device-mapper device, loop device or mount is left, and fails on any unexpected result.

**WARNING: `mkguest.sh` and `mkwindows.sh` erase the imported disks. Run them only in a disposable VM.**

## Lab VM

- An Incus VM that runs the worker kernel (`debian-13-amd64-virtio` of FuturFusion/kernel-builds) and the worker
  packages of `worker/mkosi.conf.d` (lvm2, btrfs-progs, xfsprogs, ntfs-3g, dosfstools, rsync).
- `/etc/lvm/lvmlocal.conf` from `worker/mkosi.extra/etc/lvm/lvmlocal.conf` (no LVM autoactivation).
- Two guest disks, attached as Incus disk devices with the tag that the copy uses:

```
incus config device add <vm> root disk pool=<pool> source=<volume, 8 GiB> user.migration_source=lab-root
incus config device add <vm> disk1 disk pool=<pool> source=<volume, 4 GiB> user.migration_source=lab-disk1
```

Each dry-run clone reserves about 16 MiB of tmpfs metadata plus 3/8 byte per 4 KiB of disk, up to about 790 MiB
per disk. Destination images use additional tmpfs space for regions written during the preview.

## Build and run

```
go test -c -tags labtest -o internal/worker/lab/preview.test ./internal/worker/
# copy internal/worker/lab to the VM, then as root in that directory:
MM_LAB=1 ./run.sh <layout> [control]
```

Linux layouts (built by `mkguest.sh`): `plain` (ext4 /boot and /), `efi` (vfat ESP at /boot/efi), `lvm` (XFS root
and ext4 /var LVs), `lvm2` (a VG over both disks), `mixed` (plain root, LVM /var), `btrfs` (default subvolume @),
`btrfs5` (no default subvolume), `btrfstop` (the root directly on the top level, no subvolume), `mbr` (logical root
partition), `dirtyext4` and `dirtyxfs` (a root journal that a mount must replay).

For Windows, use the same disposable VM with wimlib-imagex and the worker tools installed. Set `MM_LAB=1`
and `MM_LAB_WINDOWS_VERSION="Server 2022"` (adjust for the disk). Run `./mkwindows.sh gpt`, `main` or `mbr` to
erase and rebuild a synthetic disk. Set `MM_LAB_RECOVERY=yes` for GPT and MBR hidden recovery or `no` for main
only. Run `./run.sh windows` without an ISO for protected clone writes. Run the synthetic link controls
`agent-dir`, `agent-file`, `main-link` and, with recovery, `recovery-link` as the second argument to run.sh.
Each must report the refusal and preserve the linked file.

With `MM_LAB_DRIVERS_ISO` pointing at the virtio ISO, use `MM_LAB_INDICES=2 ./run.sh windows wim` on GPT and
MBR. Use `windows wim-cancel` with one expected index. Rebuild with `./mkwindows.sh wim-link` for
`MM_LAB_INDICES=1 ./run.sh windows wim-link`. Repeat with a junction at Windows/INF to the empty sibling
mm-lab-target in the first image. Record the representation and the actual refusal. Investigate an unrecognized
representation separately. Do not accept a write through either link.

For full previews use disposable copies of Server 2025 and an older supported Windows installation, with the
matching version, ISO, recovery expectation and index count. Run `windows`, then `windows final` only on copies
that can be modified. Check driver and hive changes, agent settings, NIC inputs and ACLs on the final disk.
Use `windows wof` on a Server 2025 copy with WOF entries in Windows/INF. It tests an actual required destination
on the clone. Use `windows dirty` on an unclean NTFS copy, `windows locked` on a locked-only installation and
`windows clear-key` when a clear-key fixture is available. Retain the logs with mount IDs, options, attempts,
indices, release counts, refusal diagnostics and disk hashes. Run the Linux matrix again.

R4 evidence so far covers same-ID bind remounts on ntfs-3g and wimlib FUSE. Direct dislocker compatibility
remains unmeasured because a clear-key fixture was unavailable. Both dislocker paths require nosymfollow.
A required WOF destination or linked Incus-Agent directory or configuration must fail closed.

Controls:

- `writable-lv` (lvm, lvm2): the original VG is activated writable before the preview. The preview must fail with
  `ErrOriginalsUnprotected`, and a write through that LV then changes the disk (the comparison detects it).
- `autoactivation` (lvm, lvm2): udev add events on the protected disks must not activate a volume group.
- `lvm-config`: without the `lvmlocal.conf` of the image, the protection must be refused.
- `killed`: the process is killed right after the protection; the flags stay set until the writer transition.
- `modified-reference`: the comparison must tell a changed reference from the disk.

Each run ends with `PASS: <layout> [control]`.
