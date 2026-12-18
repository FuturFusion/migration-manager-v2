# Incus targets

[Incus](https://linuxcontainers.org/incus/) migration targets can be added as destinations for migrated instances.

## Permissions

Targets can be imported with either a TLS certificate keypair or via OIDC authentication.
Migration Manager will need permission to create storage volumes and instances using the target storage pools, projects, and networks designated as migration targets.
For the default memory check, allow reads of the server, cluster members, member resources and instances with expanded configuration across all relevant projects.
An inventory limited to some projects can miss commitments in the others.

## Existing resources

The default profile in the project designated as the migration target will be assigned to each migrated instance.
Unless the batch specifies a migration network for that target and project, Migration Manager must be able to read the project's effective `default` profile and find at least one NIC in it.
If this check fails, Migration Manager blocks the affected queue entry before import, records the placement error, and retries placement later.

An unmanaged Linux bridge that carries VLANs to migrated VMs needs `vlan_filtering=1`: Incus refuses a NIC with a VLAN on a bridge without VLAN filtering, and Migration Manager cannot read this setting of an unmanaged bridge.

Migration VMs boot from a `migration-worker-{architecture}-{digest}` storage volume, where the digest identifies the worker image and the worker binary.
When re-using a target, an existing worker volume with the same digest is re-used; a changed worker image or worker binary creates a new volume.
Older worker volumes are not removed. Delete one by hand only when no migration uses it.
A `migration-worker-{architecture}-v{version}` volume can belong to another Migration Manager installation that uses the same target.

## Configuration

| Configuration        | Description                                                        | Value(s)        | Default        |
| :---                 | :---                                                               | :---            | :---           |
| `import_limit`       | Maximum number of concurrent imports that can occur                | number          | 50             |
| `create_limit`       | Maximum number of concurrent instance creations that can occur     | number          | 10             |
| `worker_lookahead`   | Spare migration workers created before an import place is free     | number          | 0              |
| `connection_timeout` | Timeout for establishing and maintaining connections to the target | number(h/m/s)   | 5m (5 minutes) |
| `capacity_check`      | Check memory before creating a migration worker                   | `enforce`, `off` | `enforce`      |
| `host_memory_reserve` | Minimum host reserve on each member, in bytes                     | integer >= 0     | 0 (automatic)  |

## Creation of migration workers

A migration worker is a VM on the target that copies the disks of one source VM.
Migration Manager limits the number of workers that wait for an import.
For each import limit, it counts running imports, workers being created or waiting for their first import that can use a place, and workers it expects to start another copy now.
It also counts each new worker it chooses to create.
The total must fit within the limit plus the allowance from `worker_lookahead`.
The limits are the `import_limit` of the source, the `import_limit` of the target, the `sync_limit` of the batch (only for a background copy), and the `host_session_limit` and the NFC memory budget (`host_nfc_memory_limit_mib`) of the source on each ESXi host.
When either host limit applies, creation of a worker that will copy disks waits until Migration Manager has read the VM's ESXi host within the last three minutes.
Check the VM's queue status message for the reason it is waiting. A full `create_limit` can leave the previous message unchanged.

`worker_lookahead` lets Migration Manager create spare workers before an import place becomes free.
The default `0` gives no extra allowance.
With `worker_lookahead` N, the allowance is N workers for each applicable `import_limit` and `sync_limit`.
For each host limit, the allowance is N times the largest cost in NFC sessions or NFC memory among the queued VMs of the source with a valid disk policy. One allowance can cover several smaller workers.
A VM whose disk copy alone exceeds either host limit still waits, whatever the lookahead.
A spare worker starts no import above a limit; it only waits.
A worker that waits uses memory and an address on the target (about 0.85 GiB of host memory for each idle worker was measured).

A VM without background import becomes eligible for its final import once its migration window has begun, or without a window if the batch has none.
When an import or host limit applies to this VM, Migration Manager considers creating its worker at most 30 minutes before the selected window starts. VMs that can import immediately normally go first.
If the VM already has a window that has not ended, Migration Manager reuses it even if the window or batch constraint is full.
Otherwise, it applies the last batch constraint that matches the VM. A new window must have room, allow new migrations and leave enough time for `min_instance_boot_time` plus one minute.
Window capacity counts every VM assigned to that window. The constraint `max_concurrent_instances` counts the VM itself and matching VMs in final import, conversion or the `Worker tasks complete` state. A matching VM in `Idle` also counts while it holds a window that has not ended, including while it waits for its conversion during a login hold. Background imports do not count towards this constraint.
When checking these limits, Migration Manager also allows for workers it expects to start a final import or conversion.
A full constraint can delay worker creation even without migration windows. The queue status message then says that a batch constraint has reached its maximum number of concurrent instances.
Creating a worker preserves any existing window assignment and makes no new assignment. The daemon selects the window again when deciding whether to start the final import or conversion, and records a new assignment if needed.
When a failed creation returns to the queue, Migration Manager considers it after VMs without a recorded creation failure, oldest failure first. Restarting the daemon clears this ordering.

Within each group, and between VMs with a failed creation only when their failure times are equal, Migration Manager considers the VMs in the order of their predicted disk copy, by the completed background passes that are recorded when creation considers the VM: final imports first (the earliest end of the selected window first), then first copies, then repeated copies. Between final imports with the same window end and between first copies, the VM with the larger supported disk capacity goes first. Among repeated copies, the VM with the oldest completed background sync goes first. The lower queue ID decides between the remaining equal VMs. Migration Manager rechecks a changed window when the VM reaches the front of the creation order. Another VM can therefore take the last creation slot before an earlier deadline is recognized. The next pass recalculates the order from the current queue state.
For each source and ESXi host, Migration Manager can hold capacity for the highest-ranked first copy that is ready now, has no recorded creation failure, and passes every check except the free NFC sessions or NFC memory of its host. The queue status message of that VM still names the busy host resource. In each resource, only the highest-ranked waiter keeps capacity against repeated copies: repeated copies can use the capacity beyond it when they pass all other limits. When a reservation stops a copy that otherwise fits, its message names the VM in front. A hold never delays a final import or the first copy of an existing worker. While the hold lives, creation counts the predicted repeated copies of idle workers on that host, for its NFC sessions and its NFC memory, only up to the capacity that the running copies and the highest-ranked reservation in that resource leave. If the highest-ranked waiter starts copying after creation takes its snapshot, creation counts predicted repeated copies in full for that resource during this pass. Other import limits count those predicted copies in full, and the worker can still wait for other checks. A hold ends no later than the second creation pass in a row that does not refresh it; passes with nothing to create and passes that fail count. A hold can end sooner.
With the daemon setting `disable_ranked_dispatch` set to `true`, Migration Manager keeps the groups and the order of failure times, decides between the remaining equal VMs by queue ID, and holds no capacity.

If no import, sync or host limit applies to a VM, its window and batch constraint do not delay worker creation. A batch `sync_limit` applies only to background copies. Set both `host_session_limit` and `host_nfc_memory_limit_mib` to `-1` to disable the host limits.
Such a worker can still take a window or constraint place that another VM needs.
Creation still checks the source disk policy for disk copies, storage, memory when enabled, and `create_limit`.

Without a spare worker, an import that frees a place can leave it unused while Migration Manager waits for a creation pass and the next worker boots and polls. Other creation checks can make this delay longer.

To choose `worker_lookahead`, measure the replacement delay R: the time from the end of an import until the next worker polls and can start its import, including the wait for the next creation pass.
For representative small VMs with a copy duration C at L concurrent imports, try `ceil(L * R / C)`, with R and C in the same unit.
Keep the higher value only when the measured throughput improves and the target has the memory and the migration network addresses for the extra workers.

## Memory check

With `capacity_check` omitted, empty or set to `enforce`, a worker must fit on every member that the memory check includes.
Migration Manager reserves the larger of the worker's memory requirement and the guest's requirement when the guest will start.
For a guest that stays stopped, only the worker needs memory.
Workers use a 4 GiB limit, or 8 GiB for Windows and verified background imports.
For both workers and guests, Migration Manager adds 2304 MiB to the effective memory limit and rounds up to a multiple of 256 MiB.
The two worker sizes therefore require 6400 MiB and 10496 MiB respectively.
A stopped worker retains its restart requirement. Once conversion is confirmed, only the guest requirement remains.

On each member, it counts the expanded `limits.memory` of each VM that is not confirmed stopped, using 1 GiB when unset, and applies the same overhead and rounding.
A container that is not confirmed stopped contributes its memory limit when set.
Migration Manager deducts the larger of measured use and these commitments, then the outstanding memory of unfinished migrations.
The automatic host reserve is the larger of 2 GiB and 10% of the member's memory.
Set `host_memory_reserve` to a higher integer byte count to increase it. A lower setting cannot reduce it.

A VM whose worker does not fit waits, and its queue status message says why: the target has insufficient memory, or its memory cannot be read, is stale, or cannot be read with the credential of the target.
Members that are offline, evacuated, evacuating or restoring, and members with `scheduler.instance` set to `manual` or `group`, are not checked, because Incus places no new instance with no target on them.
A target whose running instances are allowed more memory than it has (a target that is overcommitted on purpose) holds every new creation.
Set `capacity_check` to `off` to create workers on such a target, or on a target whose memory cannot be read, with no memory check.

The check reads the cluster members, the resources of each member and the instances of every project that the credential of the target can see.
Memory that no limit covers, such as the host processes and containers without `limits.memory`, must stay within the host reserve; raise `host_memory_reserve` when it does not.
The check is made when the worker is created; a later change of the memory or of the power state of the VM is not checked again before its guest starts.
Each target has its own check: two targets that point to the same Incus server do not see the unfinished migrations of each other.

Only `capacity_check=off` skips the memory check. Storage and concurrency limits still apply.
The next creation pass retries a waiting entry automatically.
Preserve both settings when editing the target through the API. The built-in MMv2 web form can reset them when saving an edit.
