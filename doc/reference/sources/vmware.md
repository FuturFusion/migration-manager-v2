# VMware sources

There are 3 types of `vmware` sources that can be registered in Migration Manager. Instance and network properties will be imported from each registered source, and periodically updated.

## Disk library

Migration Manager reads the disks of VMware VMs through a VixDiskLib library. The source setting `disk_library` selects it:

| Value      | Library                                                                         |
| :---       | :---                                                                            |
| `openvddk` | OpenVDDK, built into the worker image (default, x86-64 workers only)           |
| `vmware`   | VMware's VDDK, imported as the `sdk` [artifact](../artifacts.md)                |

Set it with `migration-manager source add --disk-library <value>` or `migration-manager source update <name> --disk-library <value>`, or in the source form of the web interface.

The library is fixed for each instance when its batch starts. A queued migration keeps its library for all of its passes, and Migration Manager never switches to the other library on its own. A source cannot be changed while its instances are part of an active batch. Migrations that were already queued when this setting was introduced keep `vmware`.

## ESXi

ESXi sources import instances and the networks that are in use by them.

### Instances

Instance properties will be automatically imported from the source once registered. Properties include the following information:

    Location path
    UUID
    Secure-boot enabled
    Legacy boot (CSM) mode
    TPM present
    Power state
    CPU count
    Memory in bytes
    Attached disks
    Attached NICs
    Existing snapshots
    Background import support
    Additional key-value config keys

```{note}
Some disks do not support snapshots. Instances with these disks will be disabled from migration by default.
This can be viewed by inspecting a disk's `supported` field in Migration Manager.
```

#### Change tracking

To enable background import, ensure the following config keys are set on the VM for each SCSI controller and volume. A reboot is required to fully enable change tracking:

    ctkEnabled
    scsi0:0.ctkEnabled

```{note}
Instances without change tracking will be restricted from migration without overridden.
Without background import, the source instance will be powered off for the entire migration, extending downtime.
```

`````{tabs}
````{group-tab} ESXi
![Example CTK configuration](/images/esxi-ctk.png)

````
````{group-tab} vCenter
![Example CTK configuration](/images/vcenter-ctk.png)

````
`````

#### Guest agent data

Some properties are contingent upon the guest agent being installed on the source VM, and the VM being powered on.

    OS name
    OS version
    Architecture
    IP addresses

```{note}
Instances missing these fields will be restricted from migrations unless overridden.
```

#### Overrides

Some instance properties including CPU/Memory sizing as well as guest agent data and key-value config can be overridden from the defaults

### Networks

The underlying networks in use by instance NICs will be recorded as well. These are broken down by type:

| Network type      | Description                  |
| :---              | :---                         |
| `standard`        | standard virtual switches    |
| `distributed`     | distributed virtual switches |
| `nsx`             | NSX-backed switches          |
| `distributed-nsx` | VLAN-backed NSX switches     |

#### Overrides

By default, migrations will expect the same network name to be present on the migration target. These fields can be overridden from the defaults:

    Target network name
    Target network NIC type (managed or bridged)
    Target network VLAN tag (bridged only)

## vCenter

All of the properties available for ESXi sources are also available for vCenter sources, with some additions:

* Tags (Imported as the `tags` instance property, and applied to migrated instances as `user.tags.{index}.{category}={tag}` config keys)
* Resource pools (Imported as key-value config with the prefix `vmware.resource_pool.`)
* NSX manager sources will be auto-imported by their IP addresses. Credentials will not be assigned by default.

### Required permissions

Migration Manager requires certain permissions in order to perform migrations:

![Example 'Migrations' role](/images/vcenter-permissions.png)

With the OpenVDDK disk library, the role also needs `Datastore > Low level file operations`, because OpenVDDK reads the disk descriptors through the datastore file service. In total, OpenVDDK uses `Datastore > Browse datastore`, `Datastore > Low level file operations` and `Virtual machine > Provisioning > Allow virtual machine download` to read the disks.

Before a migration with OpenVDDK starts, Migration Manager asks vCenter whether the source user has `Datastore > Browse datastore` and `Datastore > Low level file operations` on each datastore that holds a file of a migrated disk (including the files of its snapshot chain), and `Virtual machine > Provisioning > Allow virtual machine download` on the VM. When vCenter confirms that a privilege is missing, the instance is blocked with the reason `Missing vCenter privilege`, which names the missing privileges (up to ten) and the datastore or VM. The check becomes eligible for rechecking after 60 seconds, and the instance is unblocked when vCenter confirms the privileges. Once one import pass has spent one minute on these checks, it starts no further source check; the other sources are checked in the following passes, in turn. The connection and privilege check share a 30-second timeout, and logout has a separate 10-second timeout. Local processing can extend the elapsed time beyond these deadlines. A source check fails if vCenter returns more VM or entity records than requested, or more than 16 privilege entries for one entity. A result older than ten minutes is not used: its instances wait for the next check of their source, and a block stays. If the whole check of a source fails, for example because vCenter does not answer, Migration Manager asks that source again after five minutes, or earlier when new instances of that source are queued. If the check is inconclusive (for example, vCenter does not answer), it does not block a migration, and it does not release an instance that it blocked before. The check does not run for the VMware disk library.

### Disk transport and NFC settings

These source settings apply to both ESXi and vCenter. Omit an NFC setting or set it to `0` to use the default.

| Source property | CLI flag | Accepted values | Disk library |
| --- | --- | --- | --- |
| `transports` | `--transports` | `["nbdssl"]` (default), `["nbdssl","nbd"]` or `["nbd"]` | Both |
| `nfc_sessions` | `--nfc-sessions` | 1–16 sessions per disk (default 4, lowered where possible to fit the host limits) | OpenVDDK only |
| `nfc_requests_in_flight` | `--nfc-requests-in-flight` | 1–64 requests in flight per session | OpenVDDK only |
| `nfc_buffer_size_64kb` | `--nfc-buffer-size-64kb` | 1–32 units of 64 KiB per buffer | Both |
| `nfc_buffer_count` | `--nfc-buffer-count` | 1–16 buffers per session | Both |
| `nfc_read_ahead_kb` | `--nfc-read-ahead-kb` | 1–65536 KiB per read-ahead block, or `-1` to turn read-ahead off | OpenVDDK only |
| `nfc_read_ahead_depth` | `--nfc-read-ahead-depth` | 1–64 blocks read ahead per disk | OpenVDDK only |
| `host_session_limit` | `--host-session-limit` | NFC data sessions per ESXi host (default 16), or `-1` for no session limit | Both |
| `host_nfc_memory_limit_mib` | `--host-nfc-memory-limit-mib` | 1–4096 MiB of NFC memory per ESXi host (default 48), or `-1` for no memory budget | Both |

New and existing sources without an explicit transport setting request only NBDSSL. To prefer NBDSSL and allow fallback to NBD, use `--transports nbdssl,nbd`. To request only NBD, use `--transports nbd`.

**NBD transfers disk data in clear text.** Anyone able to observe the connection may read the disk contents.

The worker checks every transport mode that `nbdkit` reports, including reports when a disk is reopened. A stderr line longer than 8 KiB is not checked. If a reported mode is outside the allowed list, the worker attempts to stop that `nbdkit` process and fails the import without retrying. Data may already have been transferred when the report arrives. A missing report does not stop the copy, and the logs cannot establish whether disk data was encrypted on the wire. The worker logs requested NFC overrides, but the disk library may ignore them. OpenVDDK honored the requested transport list in recorded tests.

Migration Manager checks every disk copy against the NFC data session limit (`host_session_limit`, default 16) and the NFC memory budget (`host_nfc_memory_limit_mib`, default 48 MiB) of its ESXi host. The worker copies up to two disks of a VM at a time. Set either limit to `-1` to disable it. With both limits disabled, Migration Manager also skips the ESXi host lookup.

The VMware library holds one data session per disk. OpenVDDK starts with `nfc_sessions` per disk. If it is unset, OpenVDDK starts with 4 sessions per disk, lowered where possible so that two disks fit on an idle host. Earlier releases used 1 session per disk. Set `nfc_sessions` to `1` to keep that behavior. OpenVDDK can continue with fewer sessions if an additional session fails to open.

If a VM's copy would exceed either enabled limit on an idle host, and `host_session_limit` allows at least one session for each disk that the worker copies at the same time, Migration Manager first lowers OpenVDDK sessions per disk, even when you set them explicitly. If one session per disk still costs too much, it lowers the buffer count and then the buffer size in 64 KiB steps for either library. It stops as soon as the copy fits and never reduces a setting below one. If other copies of the same source are using the capacity it needs on that host, the copy waits for them to finish.

For example, two disks with four sessions each and 2048 KiB x 4 buffers need an estimated 64 MiB. At the default budget, six sessions use 48 MiB. The queue shows "NFC sessions per disk lowered from 4 to 3 to fit the 48 MiB host NFC memory limit" while the copy is pending or running. The daemon logs a warning once per admitted pass. The stored source settings stay unchanged.

Each parallel disk needs at least one data session. With a `host_session_limit` of `1`, a VM with one disk still copies, but a VM with two or more disks waits with a message that names the limit to raise.

Without the buffer settings, the ESXi host uses 64 KiB × 4 buffers per session. Buffer size × buffer count must not be more than 16 MiB per session, because the ESXi host refuses such a disk open. Migration Manager charges each NFC session its buffer size × buffer count of host NFC memory, unless a lab measurement of that buffer profile gives a value. That charge is a provisional estimate, not a proven upper bound of what the host allocates. The VMware library also opens one session per disk for its allocation queries, which is charged the same; OpenVDDK answers those queries on the disk's own sessions. The source is refused if one disk copy with one session does not fit `host_nfc_memory_limit_mib`.

The ESXi host's NFC memory is 96 MiB by default on a fresh install of ESXi 8.0 or later, and 48 MiB on ESXi 7.x and earlier. A host that was upgraded to ESXi 8 can keep 48 MiB. The vSphere API does not report the value. The default `host_nfc_memory_limit_mib` of 48 matches the smaller documented host default; set 96 only when you know that every ESXi host of the source has 96 MiB, and never more than the smallest host of the source. Other sources and other NFC clients, such as backup software, use the same host memory, and Migration Manager does not see them: lower the limit to leave room for them. A host administrator can raise the host's NFC memory: on ESXi 7.0 Update 2 and later it is the `max_memory` value of the `nfcsvc` section of the `hostd` settings in the ESXi configuration store, changed with `configstorecli`; on earlier releases it is `maxMemory` in `/etc/vmware/hostd/config.xml`. A `hostd` restart is needed. Migration Manager neither reads nor changes this value. Read-ahead uses worker memory: OpenVDDK reads ahead 2 MiB × 8 per disk by default, and block size × depth must not be more than 128 MiB per disk.

## NSX

NSX Managers can be imported as sources of type `nsx-t`. For any existing vCenter source, additional network properties such as segment paths, IP pools, and gateway and security policies will be imported.

Security tags applied to VMs in NSX are imported as the `sdn_tags` instance property, and can be used in [filters](../filters.md).
They are applied to migrated instances as `user.sdn.tags.{index}.{scope}={tag}` config keys, where the index only distinguishes tags sharing a scope.

See [VMware Aria Operations (vROps)](vrops.md) for optional monitoring integration.

## Periodic sync

All data imported from sources will be updated every 10 minutes by default. This can be configured in [system settings](../settings.md).

Once an instance is assigned to a batch, its syncing will be halted unless that instance is restricted from migration (such as missing guest-agent data or being powered off).

## TLS certificate trust

Migration Manager verifies the TLS certificate presented by a source against the system trust store.
If the source uses a certificate that isn't trusted by default, either:

* Confirm the certificate fingerprint when adding the source, which pins that exact certificate, or
* Provide the issuing CA with `migration-manager source add --trusted-ca-file <file>` or `migration-manager source update --trusted-ca-file <file>`.

When Migration Manager runs on Incus OS, the CA certificates configured at the Incus OS system security
level are trusted as well, without any additional source configuration.

Both the pinned certificate and the CA certificates are passed on to the migration worker, which doesn't
share the trust store of the system Migration Manager runs on.
