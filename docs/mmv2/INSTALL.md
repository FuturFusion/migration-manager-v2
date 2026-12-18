# Installing a release candidate

This document installs one release candidate (RC) of Migration Manager on a dedicated Linux VM, as a test
installation next to an existing Migration Manager. `install-rc.sh` and this file are part of the RC kit; read
`RELEASE.md` for how an RC is built.

## 1. Rules for a test next to an existing Migration Manager

- Use a new, dedicated VM and a new database. Do not copy the database of the existing Migration Manager.
- Register your own sources and targets in this installation, and use a target project of its own.
- Never put one VM in batches of both Migration Managers. Agree with the owner of the existing installation which VMs
  each one migrates.
- Keep ACME off during the test (a certificate renewal during a migration breaks the running workers).

## 2. Prerequisites

The VM:
- Debian 13 (trixie), amd64, systemd. Other distributions are refused: the daemon needs libnbd with the symbol version
  `LIBNBD_1.22`. Debian 13 has it. Ubuntu 26.04 is a later candidate: it needs a measurement and a change of this
  installer. Ubuntu 24.04 is NOT possible: its libnbd 1.20 lacks `LIBNBD_1.22`.
- Keep `/var/lib/migration-manager` and `/var/cache/migration-manager` on the file system of `/var`, not as mount
  points of their own: a rollback replaces these directories and a purge removes them.
- 4 vCPU, 8 GiB memory, 40 GiB disk (the worker image takes about 0.6 GiB, a backup takes the size of
  `/var/lib/migration-manager` plus the release).
- Synchronize the clock with NTP and unset `MIGRATION_MANAGER_DIR`. The Debian 13 cloud image has no NTP client:
  install `systemd-timesyncd` or `chrony` first.
- Preinstall Python 3, curl, OpenSSL, iproute2, util-linux, gzip and tar.
- One fixed IPv4 or IPv6 address that the management network and the worker networks reach.

Network (only the networks that need it):
- From the VM to vCenter and every ESXi host: TCP 443 and 902.
- From the VM to every Incus target: TCP 8443.
- From the worker VMs on the targets to the VM: the API port (6443 by default).
- From the operators to the VM: the API port.

vCenter role of the source user:
- The privileges that Migration Manager needs today, plus `Datastore > Low level file operations` for the OpenVDDK disk
  library. The user needs `Datastore > Browse datastore` and `Datastore > Low level file operations` on every datastore
  that holds a file of a migrated disk, also the datastores of its snapshot chain.

NFC memory of the ESXi hosts:
- Every ESXi host has a fixed NFC memory budget: 96 MiB on a fresh ESXi 8.0 or later, 48 MiB on ESXi 7.x and on many
  hosts upgraded to ESXi 8.
- Both Migration Managers read from the same hosts. Per host, keep the sum over BOTH managers of
  sessions x buffer size x buffer count below that budget, with headroom. One session uses at most 16 MiB.
- Set `host_session_limit` of the sources of this installation so that this sum holds. With the default buffers
  (64 KiB x 4 = 256 KiB per session), 16 sessions use 4 MiB.

Targets:
- The worker VM gets its NIC from the default profile of the target project, unless the batch sets a placement network.
  Check that this network reaches the API address of this VM before the first batch.
- A VLAN that reaches migrated VMs through an unmanaged Linux bridge needs VLAN filtering on that bridge, for example
  `ip link set <bridge> type bridge vlan_filtering 1`, made persistent in the host network configuration. Incus refuses
  a NIC with a VLAN on a bridge without VLAN filtering, and Migration Manager cannot read this setting of an unmanaged
  bridge before the migration.

## 3. The operator certificate

Each operator needs a separate pair. On your workstation, make a client certificate and key in the CLI
configuration directory (Linux: `~/.config/migration-manager`) BEFORE the first `remote add`; the CLI then uses
this pair instead of making a new one. Use another account if a pair already exists there.

```
mkdir -p ~/.config/migration-manager
cd ~/.config/migration-manager
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:secp384r1 -nodes \
    -keyout client.key -out client.crt -days 365 -subj "/CN=$(whoami)-migration-manager" \
    -addext "extendedKeyUsage=clientAuth"
chmod 600 client.key
openssl x509 -in client.crt -outform DER | sha256sum
```

Keep `client.key` on the workstation. Copy only `client.crt` to the VM, and give its SHA-256 (the last command) to
the installer through a second channel. For the browser, make a PKCS#12 file of the same pair with a strong export
password, protect it like the key, and import it:

```
openssl pkcs12 -export -inkey client.key -in client.crt -out client.p12
```

## 4. Verify the RC

Get the RC directory (the `kit/` of a published RC) and the trust digest that is posted for it in the private
repository. On the VM, as root:

```
cd /root/<rc id>/kit
sha256sum SHA256SUMS            # must be the posted digest
sha256sum --strict -c SHA256SUMS
```

Require a root-owned kit and both successful checks before running each RC's installer. Keep the kit and the
backups in directories that only root can change (for example under `/root`): the installer refuses a kit or a backup
below a directory that another user can change. A root-owned sticky directory such as `/tmp` is accepted as a parent
of the kit and as a higher parent of a backup; the directory that directly holds a backup must not be writable by
group or others.
For IPv6 use `[address]:6443` and `https://[address]:6443`.
The client fingerprint below is the SHA-256 of the DER encoding from section 3.

## 5. Install

```
./install-rc.sh install --digest <posted digest> --address <VM address>[:6443] \
    --worker-endpoint https://<VM address>:6443 --client-cert /root/client.crt --client-sha256 <SHA-256 of client.crt>
```

The installer checks the platform, the kit, the address, the port, the certificate and the free disk space before it
changes anything. It then installs the packages it needs, the files, the systemd unit `migration-manager`, starts the
daemon with the API closed, adds your certificate to the trusted clients, opens the API on the address, and prints the
server certificate fingerprint and the predicted worker volume name.

On the workstation:

```
migration-manager remote add rc https://<VM address>:6443 --auth-type tls
migration-manager remote switch rc
```

Compare the fingerprint that `remote add` shows with the one that the installer printed; stop on any difference.
In the browser, open `https://<VM address>:6443` with the imported certificate. Check once that a client without
a trusted certificate is refused. More operators: `./install-rc.sh trust --client-cert <their
crt> --client-sha256 <its SHA-256>`.

## 6. First migration (smoke test)

1. Add the source (with `host_session_limit` from section 2) and the target.
2. Make a batch with ONE small test VM and start it.
   Confirm that the manager receives a task update from the actual worker over the configured endpoint.
3. Check: the batch finishes; the VM runs on the target; the worker volume on the target pool has the name that the
   installer printed (`migration-worker-x86_64-<16 bytes hex>`); `journalctl -u migration-manager` has
   `migration_stage` records with the stage timings.

Check the existing Migration Manager and its jobs again, then start more batches.

## 7. Status, logs and backups

- `./install-rc.sh status` (read-only): the installed RC, the service, the file checks, the queue per state, the backups.
- Logs: `journalctl -u migration-manager`. Install and upgrade store the log level INFO and check it; this
  replaces an earlier level, also DEBUG. The `migration_stage` records of section 6 are INFO records, so keep
  the level at INFO or DEBUG.
- Every upgrade makes a backup under `/var/lib/mmv2-install/backups/`. Copy each one off the VM.
- During the test, take a daily backup of the whole VM: stop the batches, shut the VM down, back it up with your
  hypervisor, start it, run `status`. The backup holds the server key: encrypt it and limit access to it.
  Keep both kinds of backup encrypted off the VM. To restore the whole VM, power off the original,
  restore the hypervisor backup, start the restored VM and check `status` before resuming batches.
- Logs: make the journal persistent and large enough for the test (`journalctl --disk-usage`). After repeated
  start failures (systemd stops after 5 in 60 s), fix the cause, run `systemctl reset-failed migration-manager`
  and then `systemctl start migration-manager`.

## 8. Upgrade

Stop the batches first. An upgrade refuses while a migration is in one of these states: creating the VM, background
import, idle between passes, final import, post-import, worker tasks complete.

```
./install-rc.sh upgrade --digest <posted digest of the new RC>     # from the new RC's kit directory
```

It stops the daemon, backs up `/var/lib/migration-manager` and the installed release, installs the new release, starts
it, and checks that the certificate, the trust list and the network settings did not change. Run one smoke batch
(section 6) before other batches.

Use `install-rc.sh` of the newest kit for an upgrade and for a rollback. It upgrades a 0.8.4 test RC to version 2;
the upgrade backup then holds the old worker image, so that a rollback can restore it. An upgrade to another RC of the
same version works. An upgrade refuses an older version: to go back, use the rollback of section 9.

If an operation stops half-way, run the same command again with the same arguments. `status` shows the pending
operation; never edit or delete `/var/lib/mmv2-install/pending`. The only other choices are a rollback to the complete
backup of a pending upgrade, and `uninstall --purge` for a pending install. If `apt-get` reports an interrupted
`dpkg` run, run `dpkg --configure -a` and then the same command again. After an upgrade, also check that the
service starts after a reboot.

If OIDC is configured without an audience, OIDC users are refused after the upgrade until the OIDC audience is set
(see the OIDC section of `doc/reference/settings.md`). TLS client certificates are not affected.

## 9. Rollback

```
./install-rc.sh rollback --backup /var/lib/mmv2-install/backups/<backup> --accept-data-loss
```

Use only this rollback: an older migration-managerd does not start on a database that a newer build has updated (it
stops with 'schema version ... is more recent than expected ...'), so never put an older binary back by hand.

Every change after the backup is lost: batches, queue entries, sources and targets that you added after it. The
current state is kept aside under `/var/lib/mmv2-install/backups/displaced-<time>/`. Before new batches, reconcile the
target side by hand: worker volumes and VMs that the newer release made, and the power state of their source VMs.

## 10. Remove

```
./install-rc.sh uninstall            # keeps /var/lib/migration-manager and the backups
./install-rc.sh uninstall --purge    # alternative that also removes the database and cache
```

Both remove the worker image. A repeat of an interrupted command uses exactly the same arguments and needs no new
option. A rollback or a purge that replaces an interrupted operation is a new command: with the daemon stopped, it
needs `--override-drain "<reason>"`. Check that migration work has stopped first.
Neither removes packages, the existing Migration Manager, VMs or volumes on the targets, or anything in vCenter.
After a removal the daemon is stopped, so a later `--purge` needs `--override-drain "<reason>"`. To restore a
backup after `--purge`, run the rollback command of section 9 from the verified kit.

## 11. Before a customer site

The RC must pass the lab acceptance (install, a real migration with an integrity check, upgrade, rollback, removal) and
the licence clearance for delivery before it goes to a customer.

### Windows guests: the VirtIO socket driver at the first boot

The VirtIO socket driver (viosock) of virtio-win 0.1.302 and older can stop Windows with a bug check when the Incus
agent exits during a restart (virtio-win issue #1692, measured in the lab with 0.1.302; fixed upstream, but not yet in
a signed virtio-win release). Incus then leaves the VM stopped, and Windows writes no crash dump.

- When the injected socket driver is from virtio-win 0.1.302 or older, or its version cannot be read, the first boot
  installs the Incus agent after the restart for the network changes. When the network changes need no restart, it
  installs the agent in the same run.
- If a migrated Windows VM has no Incus agent after its first start, read `C:\AppData\migration-manager\first-boot.log`
  in the guest through the VM console. When it says "Restart the VM to continue the first-boot steps", restart the VM
  once. Then read the log again: if the first boot reports FAILED
  (`C:\AppData\migration-manager\first-boot-FAILED.txt`), tell support.
- Watch the later restarts of migrated Windows VMs. If a VM is stopped after a restart, start it again. Do not restart
  the Incus agent service while the VM is under load.
- Optional: set `boot.autorestart=true` on the instance only, never in a profile, and only after the migration is
  finished. Incus then tries to start the VM again after an unclean stop that the guest causes, such as a bug check,
  at most 10 times in one minute; a clean shutdown of the guest does not count. Unset it before a forced stop or a
  delete.
- When a signed virtio-win release with the upstream fix exists, update the socket driver in the migrated guests and
  the virtio-win artifact in Migration Manager.

When the registry flush is available, the first boot writes the done mark of a step only after it flushed the registry
changes of the step to disk. So a hard stop of the guest during the first boot (a power loss or a bug check) then keeps
the steps that are marked done. The flush can become unavailable during a run ("WARNING: registry flush unavailable"
in `first-boot.log`), and a hard stop can also lose the last lines of that log. So after every hard stop of a Windows
guest during its first boot, check the network settings of the VM. If `first-boot.log` says "runs counter unreadable
... counted as one run", no action is needed.

### Windows guests that earlier builds migrated

Migration Manager v0.8.4, and MMv2 builds before the fix of #115 (main `8ad4a842`), wrote Credential Guard values into
every Windows guest that they migrated: `"Enabled"=dword:00000000` under
`HKLM\SYSTEM\ControlSet001\Control\DeviceGuard\Scenarios\CredentialGuard` and under the same key in `ControlSet002`,
`"LsaCfgFlags"=dword:00000000` under `HKLM\SYSTEM\ControlSet001\Control\Lsa` and
`HKLM\SYSTEM\ControlSet002\Control\Lsa`, and `"LsaCfgFlags"=dword:00000000` under
`HKLM\SOFTWARE\Policies\Microsoft\Windows\DeviceGuard`. Since that fix a
migration keeps the Credential Guard settings of a guest as they are, also when the guest has none.

A guest that an earlier build migrated keeps those values: the new release does not repair it. Audit such guests,
restore the configuration that the guest must have, reboot it, and then check that Credential Guard runs:
`SecurityServicesRunning` of the `Win32_DeviceGuard` class contains 1. This was measured on Windows Server 2025 on
Incus 7.2; other Windows versions and a Credential Guard UEFI lock are not measured.

## 12. Source code offer

This kit contains components under the GNU General Public License (GPL) and the GNU Lesser General Public License
(LGPL).

For three years from the delivery of this kit, we will provide the following files on request.

We will provide the complete corresponding source code for every GPL or LGPL component in this kit, in the exact
versions that sbom.spdx.json lists. This includes the source of the covered Debian packages, the Linux kernel package
(linux-image-<version>-virtio-futurfusion), libnbd and its Go binding. The file worker.manifest.json lists the Debian
packages and their versions in the worker image.

The programs migration-managerd and migration-manager-worker include the LGPL libnbd Go binding. Both programs link
dynamically to libnbd0. We will also provide the object files of this build that you need to relink both programs
with a modified libnbd Go binding.

Send your request to the contact who delivered this kit to you. Include the RC ID from BUILD-INFO.json. We charge no
more than the cost of the transfer.
