# MMv2 design (consensus)

Status: the agreed design, 2026-12-12, after independent proposals and one cross-review round.

## 1. Intent

MMv2 is a private fork of FuturFusion Migration Manager (upstream v0.8.4, Apache-2.0) with two goals:

1. **Legal.** Migrate VMware VMs with no VMware VDDK. OpenVDDK (Apache-2.0, drop-in `libvixDiskLib.so.8.0.3`) is built
   in and is the default. A VMware VDDK upload stays possible as an explicit fallback.
2. **Speed and scale.** Remove the MM-side limits found in an analysis of a customer wave (10 VMs, about 23 TB, 80-150
   MB/s per disk): disks of one VM copied one after another, one request at a time in the delta copy, no top-up pass
   without a window, fixed work inside the switchover, no limit per source ESXi host.

Purpose behind both: a finished, measured result that shows what AI-assisted engineering can build.

Findings and work items are GitHub issues in this repository (#1-#14 at the start).

## 2. Goals, non-goals, anti-goals

Goals:
- G1 Warm migrations of a Linux and a Windows VM with OpenVDDK, each with an initial copy, a real dirty incremental pass
  and a final pass, with no VMware VDDK file in the runtime lane; an explicit VMware fallback that also passes.
- G2 A measured comparison against stock v0.8.4 on the same fixtures and target.
- G3 Every change small, tested and reviewed by both parties.

Non-goals: HypervisorOS/IncusOS packaging; Aether changes; HotAdd and SAN transports; a write-capable library;
automatic ESXi NFC memory changes. The reusable range copier of C-PIPE is permitted (coordinator decision D1); these
stay out of #6: a disk copy over several NBD connections, a replacement of nbdcopy for full copies, and a persisted
resume of a full copy. Each of them needs its own decision after the measurements of section 8.

Anti-goals: a speed gain with an integrity mismatch; a speed gain that harms the source (no per-host limit); a silent
fallback to clear-text NBD; a library swap that still uses VMware VDDK; a nested-lab number presented as customer-scale
proof; any leak of the project.

## 3. Constraints

- Upstream v0.8.4: Go 1.26.7+, Linux + cgo for daemon and worker, SQLite with numbered schema updates; upstream
  AGENTS.md style (short comments, no excessive unit tests, `make static-analysis` and `go test -v ./...`).
- Worker image: Debian trixie (mkosi), nbdkit 1.42.3 with `nbdkit-plugin-vddk`, libnbd 1.22.2; the daemon writes the
  worker binary tarball into the image at 616448*512 (`internal/server/sys/os.go` `LoadWorkerImage`).
- OpenVDDK 0.7.6, pinned by SHA-256; LICENSE, NOTICE, THIRD-PARTY-NOTICES and SBOM shipped.
- ESXi NFC memory per host is limited: 96 MiB by default on a fresh ESXi 8.0 or later install, 48 MiB on ESXi 7.x and on
  hosts upgraded to ESXi 8 (KB 392898); set in the configuration store (`/plugins/nfcsvc/max_memory`), not readable
  through the vSphere API. The OpenVDDK authors report about 4 MiB per session with 2 MiB buffers and an unrecorded
  buffer count (16 sessions served, the 24th refused).
- OpenVDDK reads the VMDK descriptor through the datastore file service and needs Datastore.FileManagement.
- Lab: one dora host shared with a customer demo and other work; shared Incus clusters are off limits.

## 4. Lab

**L1 Target.** Dedicated `mmv2-target` VM: Ubuntu 24.04 + Incus with verified nested virtualization, proposed
10.99.0.14 (address verified against lab assignments, not only by ping). Start: 16 vCPU, 32 GiB RAM, 64 GiB system disk,
data pool on a ZFS zvol sized for the small fixtures plus validation data and snapshot headroom. Before the wave, a
combined dora resource budget (source ESXi, target guests, workers, shared workloads) is established; the wave is resized
or reduced if needed. Every test batch sets an explicit migration network.

**L2 Source.** A separate nested ESXi 8.0 U3 `mmv2-esxi` (QEMU + own systemd unit, installed from the 8.0U3 ISO with a
kickstart, evaluation mode); the demo ESXi stays unchanged. VMFS6 on a ZFS zvol, virtual NVMe first, a proven SCSI
controller if NVMe fails. Controller and NIC models are chosen only after driver support and sustained throughput are
proven. Prefer two vmxnet3 NICs; a dedicated NFC vmknic/tag only after proof that NFC traffic follows it. Cache settings
keep flush semantics and stay fixed across comparisons. Source mode decision rule: use `mmv2-esxi` as a STANDALONE ESXi
source if MM supports that (verify first); otherwise establish a vCenter arrangement whose inventory visibility meets
the privacy constraint. The shared dora vCenter is not used. This is a block-backed VMFS performance surrogate, not FC
protocol equivalence.

**L3 Lab capacity.** Before performance comparisons: measure source datastore reads, ESXi-to-worker networking and
target writes with verified tools and recorded cache conditions; take a short stock NFC reference. >=3x the stock
per-disk rate is an initial sizing target only. Validate against the fastest candidate and the aggregate demand at the
planned concurrency, with simultaneous source reads and target writes, while watching dora storage, CPU, memory and
network. A limiting lab component means lower concurrency or a result labelled lab-limited.

**L4 Data.** Deterministic seeded data with a declared compressibility mix, separately identified sparse and zero
regions; ZFS compression and dedup settings of every test zvol recorded (incompressible data or compression off where
the storage work must be real).

**L5 Fixtures.** L-small (Linux, 64 GiB disk, 16 GiB data); W-single (Windows Server, 256 GiB, 96 GiB data); W-multi
(Windows, OS + 3 x 64 GiB data disks); W-tail (Windows, 1 TiB, 640 GiB data); the wave (4 W-single, 4 W-multi, 2 W-tail)
only after the admission and resource gates pass. Load levels: idle, 1 MiB/s, 4 MiB/s, one non-converging case.
W-tail is evidence for 1 TiB, not for a 5 TB customer disk.

**L6 Restore and CBT lineage.** Restoring a fixture resets the matching MM migration state; one stale/invalid change-ID
case is tested; its acceptable outcome is a clear failure or a verified safe full recopy, never an empty delta that
reports success.

## 5. Changes

**C-INST (#9).** Stage timings first: structured append-only events (run, migration, disk, pass IDs; duration; outcome;
changed and copied bytes) around shutdown, snapshot, per-disk copy, each pass, dry run, conversion and the success
report. No schema change. A telemetry failure never fails a migration, but a run with missing critical timestamps cannot
support a performance claim.

**C-LIB (#1, #2).** OpenVDDK 0.7.6 pinned at `/usr/lib/openvddk/0.7.6/` in the worker image (x86-64) with notices and
SBOM; not under `/opt`, because the worker mounts a tmpfs on `/opt` at boot. Source setting
`disk_library = openvddk (default) | vmware`; the SDK artifact is required only for `vmware`; the worker resolves the
library folder explicitly (for `vmware`, the single folder holding `lib64/libvixDiskLib.so.8`, `.7` or `.6`), fails
clearly when the selected provider is missing, and never switches providers on its own. The provider is resolved when
the queue entry is created, persisted on it (entries from before the change keep `vmware`) and used for all passes.
Profile, worker image and selected SDK artifact are frozen for a qualification run by the run procedure; their identities
are recorded in an external run manifest. The loaded library identity (mapped file, SHA-256, and the OpenVDDK version or
the SDK artifact revision) is logged once per nbdkit process, that is per disk and pass; it identifies the library bytes
and the artifact revision, not the worker image, the injected worker binary or the profile. Every new worker image passes
a build-and-boot check of the injection layout before use.

**C-PROFILE (#4).** For `openvddk`, the worker passes an nbdkit `config=` file only when the resolved policy has NFC
overrides. For `vmware`, the worker always passes a `vddk.conf` that sets `tmpDirectory` to the absolute path of a
private `vddk-tmp` directory created for that nbdkit process (#211). Any resolved NFC overrides go in the same file.
OpenVDDK-specific keys are written only for `openvddk`. Default
buffers; `nfc_sessions` unset = `DefaultOpenVDDKNFCSessions` per disk for `openvddk`, 4 since the #463 T2 rows (the default is lowered to fit the host limits; the session count multiplies the host charge, C-HOST); MMv2 transport `nbdssl` only, `nbd` an explicit logged option; comparisons use matched
transport lists, plus an exact-stock comparator (both host caps -1, `nfc_sessions` 1). MMv2's defaults of the NFC settings are one per-library table in
shared/api, applied in Resolve (`openvddk`: `nfc_sessions` = `DefaultOpenVDDKNFCSessions`; all else zero: the library or host defaults apply). For an
unset `nfc_sessions`, `VMwareProperties.DiskPolicy` lowers that default where possible so that a pass of `MaxParallelDisks` disks fits
`host_session_limit` and `host_nfc_memory_limit_mib` alone, never below 1; the daemon and the worker resolve with it.
The host buffers of one session (size x count) are refused above 16 MiB, the read-ahead of one disk above 128 MiB.

**C-PREFLIGHT (#3, #13).** Before an OpenVDDK batch starts: Datastore.Browse, Datastore.FileManagement and
VirtualMachine.Provisioning.GetVmFiles on their applicable objects and inheritance scopes (established with a dedicated
test role, not assumed to be datastore objects); missing privileges block the instance with a clear reason. No extra
probe session: the initial warm copy proves credentials, provider and transport while the source runs; a path that shuts
the source down before its first read gets a pre-shutdown read or is out of the demo. Authentication failures never
cause repeated credential attempts. The worker network is checked too (#13).

**C-RANK (#248).** The dispatch decides the command of a poll first, then admits a disk copy in one place: invalid
policy, oversized and unknown host never start and never reserve; then the hard limits of every bucket (source and target
import places, batch background places, host sessions, host NFC memory in KiB) from one scan of the running copies; then
the head-only reservation of the planner core (docs/mmv2/PLANNER.md 2.1-2.2, 3.3). Waiters live in daemon memory, change
only after the poll transaction commits, and expire 30 s after the last poll; a restart starts with none. The daemon
setting `disable_ranked_dispatch` turns ranking and reservations off live (an escape for support). The worker command
carries the resolved per-VM policy explicitly (PLANNER 2.3).

**C-HOST (#8).** Per-ESXi-host admission, atomic at dispatch, from persisted queue state; a dispatched pass is charged
its peak requested NFC sessions (initial copy, top-ups, final import) until its readers are confirmed closed. Source property
`host_session_limit`: not set or 0 = 16 sessions per host, -1 = no session limit, below -1 is refused. 16 is the count
measured as served with 2 MiB buffers and an unrecorded buffer count (the 24th session was refused), and it lets a few
large VMs copy in parallel as stock does; change it only by measurement per buffer profile (matrix F). The default limit
of 16 sessions assumes an NFC memory footprint of about 4 MiB or less per session; larger buffer counts can invalidate
this assumption even with 2 MiB buffers. Source property `host_nfc_memory_limit_mib` (#195): not set or 0 = 48 MiB per
host (the smaller documented host default: ESXi 7.x and upgraded ESXi 8), -1 = no memory budget, 1-4096 otherwise; a source whose one-disk,
one-session pass exceeds it is refused. Both -1 = no host admission and no host reads (the exact-stock comparator).
Charge of a pass = sessions per disk x parallel disks, and NFC memory = (those sessions + query sessions per disk x
parallel disks) x the memory of one session: the lab-measured value of the effective buffer profile, else buffer size x
count (provisional, not a proven bound); query sessions per disk = 0 for `openvddk` (it answers allocation queries on the
disk's own NFC connection over NBD/NBDSSL) and 1 for `vmware`. Sessions per disk come from the disk policy of the
source, resolved for the disk library stored on the queue entry: the resolved `nfc_sessions` for `openvddk` (`DefaultOpenVDDKNFCSessions` when not
set, lowered as in C-PROFILE), always 1 for `vmware`. The stored charge stays in sessions; the memory of a running pass is
priced from its stored sessions with the source's current buffers, which is exact because a source cannot change while one
of its batches runs and no buffer default changes; a later change of a buffer default needs the stored profile (#248 P4)
first. Parallel disks = min(disks of the VM, `internal.MaxParallelDisks`), because the worker copies up to that
many disks of a VM at the same time, with one NBD connection per disk, and closes the reader of each disk when that disk
is done (C-PAR, #5). A pass whose disk policy is not valid for its stored library is not dispatched: the entry waits with
a message, also when the host limit is off. The charge and the host are stored on the queue entry in the write that dispatches the pass, and they count
while the entry is in the background or final import phase; the terminal worker response ends the phase and with it the
charge. A pass that does not fit leaves the entry unchanged with a wait message; a pass larger than the limit waits; the message shows the
product and the remedies: a lower `nfc_sessions` when it is above 1 and the limit allows at least one session per
parallel disk, or a higher limit only after measurement for the buffer profile. A source can be changed only when none of
its instances is in a batch that is Running, Stopped or in Error, so such an entry waits until its batch ends or the
entry is removed. No fairness order and no leases. Host identity: a daemon task reads `runtime.host` of the VMs
of running batches every 60 s, with one property request per source on one session per source, and stores it on the
entry with the read time; a pass whose host is unknown or was read more than 3 minutes ago waits. A source that fails
is tried again with a growing wait, and a source that refuses the login is not tried again until it is changed; while
the source is not readable, running passes keep their charge; a failed read, or a VM that the source does not report, keeps its last read host, and a new pass waits once that read is more than 3 minutes old or when no host is known. Hosts are counted per source (source
name, host ID): the same vCenter registered as two sources is not supported. An in-flight pass from before this change
has no charge: it counts one session per parallel disk on every host of its source until its host is read. Lab source placement pinned;
after a daemon restart or lost worker contact, charges stay until readers are reconciled (stop and clean lab workers is
an acceptable recovery). No separate reservation table: the queue state carries this. Residuals: (1) a worker keeps the
source properties of its first command; after a permitted source edit, a later pass of that worker can open the older
`nfc_sessions`, while the daemon charges the new value (a lower new value is an undercharge, a higher one an overcharge). (2) a pass dispatched
between #4 and #168 with `nfc_sessions` above 1 keeps its low stored charge until it ends; lab runs start from a clean
queue.

**Silent workers (#163).** Each active command sends a heartbeat every 10 seconds with a 5-second deadline. Every
dispatch of an active command, a re-send included, gets a new execution identifier after its commit; the worker sends
it back with every response, and the daemon checks it in the update transaction and refuses a response of an older
execution. After a daemon start the first identifier of an accepted update is adopted. A restart or stop by the watchdog
revokes the identifier: every update is refused until a new dispatch. An older worker omits the identifier and cannot
tell two executions of the same command apart. An active command whose worker sent no heartbeat since the daemon start
or since its VM was created gets the long limits (60 and 120 minutes). While it delivers a terminal report, an execution
that had a heartbeat keeps sending heartbeats without `progress` (contact, and no progress for the #266 rule) until the
daemon answers it finally, until the end of the 5-minute delivery budget of an import, or for a post-import report until
15 minutes after the delivery started; the post-import retries go on after that (#240). An execution with no heartbeat,
for example a conversion that failed before its RUNNING was accepted, sends none.

The worker watchdog checks the entries in BACKGROUND_IMPORT, FINAL_IMPORT, POST_IMPORT and IDLE at every stage (an idle
worker polls, and its polls count as contact), in running and stopped batches, and waits 10 seconds between passes: a
worker that never makes contact must not keep the place of its ESXi host in the creation forecast (#271). The window
deadline rewinds a final import to IDLE/FINAL without contact, so an IDLE/FINAL visit counts its silence from its first
observation at the earliest, made by a revalidated read outside any owned operation; when a decision is due, a final
command that started and ended between two passes starts a new interval. After 5 minutes of silence it restarts the
worker once (a stopped VM only when it boots the worker only). After 15 minutes of silence, when the restart fails, or
at the limit of the conversion (never restarted), it checks the owner of the worker VM, claims the recovery in
`queue.worker_recovery_since` and stops the worker (service stop, then a forced VM stop if the service stop fails, each
bounded by 30 seconds); a missing VM counts as stopped. The claim keeps the phase and the host charge until the stop is
confirmed. After the stop the entry is ERROR; only after the cutover (a prepared final import, a conversion or an entry
waiting for it), with `Placement.Running` true, no pending power check and no restore suppression, the same column means
that the watchdog starts the source restore at once: it powers the source on when it observes it off, and retries a
failed attempt. A stop after silence keeps its cause (for example "No contact from the migration worker for 15m0s. Check
worker startup and network connectivity.", with the measured silence and the quoted error of a failed restart) in front
of every later message of the recovery, also after a daemon restart. The restore counts as done when the source was
observed ON for 10 minutes; the observation starts at the first ON and starts again after an observed OFF or a daemon
restart. This sampling cannot rule out a later guest shutdown. While the column is set, commands, updates, cancel,
delete, batch reset, batch delete, the window reset and the power overrides are refused.

Daemon restarts renew unclaimed silence intervals; scheduling, lock waits and unavailable control planes can delay the
recovery.

Queue cancel and batch reset allow two minutes per copying member for the worker lookup and the graceful service stop.
An unconfirmed stop leaves that member uncanceled. Batch reset processes the members serially and can be run again
after an incomplete reset.
While target cleanup is owed, queue cancel and batch reset restore the source only if the current pass confirms the
target VM is absent or deleted (#446). A subsequent volume cleanup failure still permits restoration.

**Workers still in contact (#266).** Only HEARTBEAT can carry `progress`. Version 1 reports the current
operation's `stage` and an explicit execution-local `sequence` (zero is valid). Older daemons can ignore the
member. An absent member, missing sequence, unknown version or incompatible stage leaves contact handling
intact and disarms stall recovery until a supported heartbeat establishes a fresh baseline.

The daemon times the first supported sample and each increase using its own clock. A duplicate confirms
the current value. A lower sequence or a different stage at the same sequence confirms nothing. Each new
execution gets the full stage allowance even if its first sequence is positive. Distinct operations can
reuse a stage, including preparation after preclean and copy after a snapshot task.

| Stage | Warn after | Recover after | Healthy work that may exceed the limit |
| --- | ---: | ---: | --- |
| `prepare` | 30 min | 60 min | Connection, generation, SDK setup, power-off, instance and disk preparation under contention |
| `vcenter_task` | 60 min | 240 min | Submitting or waiting for snapshot preclean, creation, removal or consolidation |
| `copy` | 15 min | 30 min | Copy setup, sparse scanning, slow writes and final draining |
| `preview` | 60 min | 240 min | Clone-only post-import work on a large guest |
| `convert` | 60 min | 240 min | Authorized OS conversion, especially large Windows guests |
| `sync` | 15 min | 60 min | Flushing dirty filesystems on congested storage |

These provisional limits need lab validation, including uninterruptible I/O during stop. Each operation can
trigger false recovery while its internals are opaque. The watchdog warns once per unchanged episode.
Pending source restoration, an existing claim, import dispatch exhaustion and silence take precedence. Stall recovery needs
recent contact and a supported unchanged heartbeat at or beyond the deadline. Under the exclusive lock the
watchdog reloads the entry and rechecks the visit, claim, execution, generation, progress and deadline.
Advancement cancels the decision. A newer identical sample still confirms it. The queue service records each
observation under its lock when it accepts the heartbeat, with the time of that acceptance, so the observations
of one execution keep the commit order; a confirmation never moves backwards.

Every entry into a step, newly acknowledged cursor reports and non-important copy callbacks count.
The worker counts each callback before logging and mailbox delivery, including equal percentages, equal
positions after writes, sparse advances and nbdcopy start and completion. Snapshot announcements, polling,
timers, RUNNING messages and report retries add nothing. This relies on the current libnbd producers.
Reassess the predicate before adding unrelated non-important callbacks. Range issuance can precede completion,
and one busy disk can hide a blocked disk.

**Replay delays detection by its own duration.** Each `retryImport` permits three final attempts (two replays)
or five background attempts (four replays). The one-minute final and ten-minute background recovery budgets
cover cleanup and waits. Active attempts have no corresponding time bound. A retry enters its steps again; each
entry and each replayed callback counts, so the daemon always applies the limit of the current step, and replay
can continue beyond the budget. Copy recovery first becomes eligible 30 minutes
after the last qualifying advancement observed by the daemon, subject to confirmation, scheduling and recheck.

One in-memory visit is keyed by queue entry, token identity, migration status and import stage. The watchdog
can attempt three stall restarts in BACKGROUND_IMPORT, one in FINAL_IMPORT and none in POST_IMPORT. A failed
attempt consumes a slot. Replacement, adoption, revocation, replay and genuine progress preserve consumption.
A second final stall therefore goes straight to claim and stop even after substantial copying. Silence restarts
and command issuance have independent accounting. Further confirmed stalls use the same ownership, boot,
claim-before-stop and conditional restoration rules as silence. An unconfirmed stop retains the claim, phase
and host charge. The cap guarantees neither a maximum outage nor successful restoration.

A fresh dispatch (not a re-send) starts a new visit, also when the same tuple returns. Daemon restart loses all
observations and consumption. An already running conversion has no stall rule after a daemon restart: its
heartbeats cannot establish its execution (only its accepted RUNNING can), so silence alone covers it.
IDLE and COMPLETE have no stall rule.

**Repeated import commands (#361).** A re-send renews the stall baseline. To bound repeated dispatches,
the daemon counts committed import commands per instance and visit, including the first admission. The
effective phase and import stage after admission determine the visit, including for top-ups and diversions.
`importDispatchCaps` permits three FINAL_IMPORT commands and six BACKGROUND_IMPORT commands. The daemon
refuses the fourth or seventh eligible request before cursor delivery. POST_IMPORT has no dispatch limit.

Reaching the limit leaves the last execution valid. Only another eligible request marks the visit exhausted.
The mark survives rollback of the refusal and later increases to the limit. Refusals give no command contact.
Progress, retries within a worker, revocation and watchdog restarts leave the count alone. A committed
re-dispatch after a restart consumes one allowance. IDLE replies and failed transactions consume none.

The watchdog handles pending restoration and existing claims first, then exhaustion before silence or stall.
It checks exhaustion again under the exclusive daemon worker lock, even for a suspected silence or stall; command
issuance and worker updates hold that lock shared.
A committed completion or a new visit can invalidate the scan. For a still exhausted import it checks ownership
and commits the stage 2 claim under that lock without a restart, regardless of contact or progress. The stop
must be confirmed before ERROR. Only a final import whose source ran needs restoration. The claim sentence
stays in front of every later recovery message: a stop retry, ERROR and the source restore.

This bounds unrefunded import dispatches while the daemon retains the visit. The daemon rejects overlapping
polls for the same instance and refunds a committed import dispatch if the handler fails before returning the
command (#405). Lost replies, including failures during rendering or delivery, and completion reports that never
commit can exhaust it without a worker crash. A daemon restart loses unclaimed counts and marks. A committed
claim survives. Failed ownership checks, unconfirmed stops and unavailable sources can delay recovery.

**Worker creation (#273).** In one transaction the forecast counts running copies, then visits outstanding workers
by ascending queue ID using current instances. It defers outstanding disk charges so that each worker awaiting a
subsequent copy is checked against the same running copies. It immediately projects each eligible final import or
conversion once into the dispatch resolver's batch view. All stored assignments count. Reusing a live assignment costs
no extra place, while replacing an expired one takes a place in the new window. Constraint matches use peer instances
even without windows, where a successful empty selection passes the window check and a 404 means a constraint is full.
A first final import qualifies for projection when its selected window starts no more than 30 minutes ahead or no
windows are configured. Limited first-final creations use the same rule. Warm finals and COMPLETE conversions require a
begun window or a successful selection without configured windows. They share a budget of 2,048 estimated constraint
evaluations per pass. Each prepared constrained lookup costs the constraint count plus one plus persisted and projected
peers. A lookup that exceeds the remaining budget is skipped. A guarded final can divert to a background copy or stop
without taking a new window place. Any stored assignment still counts. Conversion needs no disk place and can run after
the batch stops. Admission sorts once, refreshes affected selections at the head and reinserts a worker if its
priority changes. It checks applicable windows, disk policy and import capacity, storage, memory and creation slots
before acquiring ownership and reserving resources. Unlimited workers can still take a place ahead of limited peers.
The forecast takes no worker lock and reads no worker contact. Dispatch decides again at poll time. Each forecast
evaluates a constraint expression once per instance (a matcher that getNextWindow takes from the forecast's view only;
the dispatch keeps Instance.MatchesCriteria), because every evaluation compiles the expression and a pass resolves the
same instances many times. Measure `admitCreations` on mmv2-build with 400 entries and stubbed capacity reads against a
one-second p95 target (`MMV2_MEASURE_ADMISSION=1`, `TestMeasureAdmission`; every measured disk is in a pool, so the
storage gate reads its pool in every pass). On 2026-12-15, p95 ranged from 112 to 205 ms across the eight scenarios. A
comparable run of five scenarios (one final-only batch, 400 entries, storage included) gave p95 96-207 ms with #273 and,
on main b945bdf1 before #273, 2.00-2.41 s in B1, B3, B4 and B5 and 136 ms in B11.

**Creation holds (#248).** Creation reads the ranking setting, generation and holds under the queue service's
worker lock before admission. It ranks within the existing groups. Only an otherwise eligible first copy
waiting for host capacity can hold the host. Once per held source/host bucket, the forecast caps the predicted repeats
of idle workers at the capacity that the running copies (floating copies included) and the need of the head of the
bucket leave; the snapshot carries that need (`HeadNeeds`, the best-ranked fresh waiter or hold, as the dispatch
head rule keeps it), and every other charge counts in full.
It keeps memory in bytes and converts the head need from KiB to bytes at this boundary.
After commit, creation publishes under the same lock. A rollback or a change of generation leaves the pass
unpublished. While ranking stays enabled in the same generation, every `beginImports` pass ages the holds, also one
with nothing to create and one that fails, so that a hold that no pass refreshes cannot keep its host from repeated
passes while passes fail.
See [the planner](PLANNER.md#26-creation-of-workers).

**Storage pools per VM (#420, #431).** A batch keeps one default storage pool; a VM can get its own pool per disk through
the stock batch placement scriptlet (`set_pool`), which Aether generates from its confirmation screen. The creation
admission checks the free space of the target pools before it creates a VM: the VM's need per pool must fit in
total - used - promised - margin, with margin = max(10 GiB, 5 % of the pool). The need is the size of its supported disks
on that pool, plus 500 MiB once for the config volume that Incus creates when the first disk (the root disk) maps to that
pool and the pool is thick. A pool is thick when its driver is `lvmcluster`, or `lvm` with `lvm.use_thinpool` set to
`false`, `0`, `no` or `off` (case-insensitive): it takes the full size of a volume when the VM is created (measured,
R_420); every other pool counts as thin. Promised is the need of every admitted entry on that target and pool: "Creating
new VM" and unknown statuses always, and the statuses with an existing VM (background import, idle, waiting for other
imports, final import, post-import), plus the VMs admitted earlier in the same pass. On a thick pool, the statuses with an
existing VM are left out of the promise on a member that reports used space above zero; a member that reports no used
space (Incus leaves out a used space of 0) keeps them promised. For each entry, target and pool, the gate takes the
larger charge of the two reads, separately with and without this credit. The qcow2 metadata of `lvmcluster` (about
0.015 % of a disk) and the rounding of LVM extents are left to the margin; many small volumes or large extents can use it
up. Writes outside MMv2 after the read can use free space, and pools that share one file system, zpool or volume group
promise against the same free space. A first disk that is not supported is a separate placement issue: its bytes are not
counted even when it is mapped, and without a mapping there is no config charge. A local
pool must fit on every cluster member on which Incus can place an instance with no target (Incus chooses the member; a
member that is offline, evacuated, evacuating or restoring, or has `scheduler.instance` set to `manual` or `group`, is
not checked). The pool space is read
before the admission transaction (no remote call inside a transaction); the entries are read before that pool read and
again in the transaction, and each entry is charged per pool with the larger charge of the two reads, so an entry that
changes status after the pool read keeps its charge. A VM that does not fit, or whose pool cannot be read, waits with
the reason, and the check comes before the creation-slot check. Only a target whose implementation cannot read pool
space (a test mock) is exempt; a read failure or a missing result holds the creations on that pool. The targets are read
at the same time, each within one deadline, so a target that hangs delays the admission by at most that deadline; within
a target, a read that hangs until the deadline also holds the target's later pools for that pass (the safe direction).

**Memory per target (#228).** The creation pass reads each target once alongside the pool reads (30-s deadline).
Each target's read and commitment calculation finish before the admission transaction. The pass reads unfinished
entries before the remote reads and again inside that transaction. On each member, free = total - host reserve -
max(used, committed) - pending. The reserve is max(2 GiB, 10 % of total, host_memory_reserve in bytes).

For a VM, G(limit) adds 2304 MiB and rounds up to a multiple of 256 MiB. A VM commits G(expanded limits.memory),
using the Incus default of 1 GiB when unset. A container commits its limit or zero if unset. Measured use includes
unlimited containers. A confirmed stop releases the commitment. An instance with unknown location counts on every
readable member. Instances on skipped members add no commitment. A failed or denied read, a snapshot older than
60 seconds or an unknown running commitment holds creations only on that target. As for insufficient memory, the
wait names the reason and the capacity_check=off escape. The default is enforce.

R is G(effective guest memory) if the guest will start and zero otherwise. W applies G to the worker limit, giving
6400 MiB for 4 GiB or 10496 MiB for 8 GiB. Windows and verified background imports use 8 GiB. A candidate must fit
max(current R, current W, prepared W) on every member, since Incus chooses the member. The transaction reads current
overrides, but the prepared instance determines the worker we create. Admission reserves the same maximum on every
member for the pass.

Pending covers entries from "Creating new VM" until guest configuration, including conflicts after a completed copy.
Join by owner key or, for older instances without the key, by the owner derived from the token and UUID. A local
`migration-worker-<arch>-v0.8.4` device identifies a worker regardless of architecture spelling or volume source. Keep
G(its expanded limit) even while stopped. A stopped worker with an unset or unreadable limit, or an instance without
expanded configuration, contributes 10496 MiB of potential demand. A running worker with a rendered but unset limit
retains the 3328 MiB default charge. Percentages use the member total, the largest charge over readable members for
an unknown location, or the fallback on a skipped member. Absolute limits survive a skipped member.

For each observation use the maximum of R, W and the largest worker demand seen for the owner. Only a unique VM
on a readable member earns credit. If it has expanded configuration and no local worker device, conversion is
confirmed and only R remains. Subtract that VM's commitment on its member, floored at zero. An unresolved owner
(including a container match or multiple matches) needs the full maximum everywhere. For each target, queue ID and
member keep the larger pending amount after each observation's join and subtraction. Finished guests count only
through their own commitments. A transaction failure discards the budget and releases the creation slots and owners
acquired by that pass. A target changed since preparation is deferred until the next pass.

Residuals include memory outside instance limits, other workloads started after the read, guests hidden after a
credential change, and autostart after a reboot. Later memory or power increases, including overrides, the final
power check and the final source refresh, need the first-final check in increment 5. MMv2's own web target form
rebuilds the properties on edit and can drop both settings. The production workflow uses Aether. Two targets that point
to the same Incus server have separate budgets. Each sees the other's instances, but neither sees the other's
unfinished entries or reservations for the pass.

**C-PAR (#5, #11).** Bounded parallel disks per VM (start 2); one central signal handler, no per-call `os.Exit(1)`;
the first failure cancels and awaits siblings; conversion-bearing copies stay serial; per-disk change-ID writes unchanged.

**C-PIPE (#6). Bounded asynchronous range copying.** Incremental and final CBT copies use a generic range-list copier
on one NBD connection per disk. Normalize, validate and coalesce changed ranges before issuing bounded asynchronous
reads. Write successful, nonoverlapping requests in completion order.

Bound outstanding reads and memory independently. Each buffer remains exclusively owned until its read and write have
completed or been safely terminated. Validate export and target geometry, direct-I/O alignment, request limits and
terminal coverage.

Reject malformed CBT pagination and incomplete writes. Propagate read, write, synchronization and close failures. On
failure, stop admission, safely terminate outstanding operations and await active writers.

Advance the per-disk change ID only after all writes, the agreed target durability operation and checked resource
finalization succeed.

Keep range copying independent of CBT and cursor persistence. A future segmented full-copy implementation may establish
durable segment boundaries and persist a contiguous high-water offset associated with the originating snapshot. Before
completion, it must reconcile previously copied segments against CBT changes since that snapshot.

C-PIPE details:
- Shape: package `internal/migratekit/rangecopy` (pure Go: page planning, limits, the copier); the libnbd adapter and
  the descriptor preflight stay in `vmware_nbdkit`. One goroutine owns the libnbd handle, submits `AioPread` and drives
  `Poll` (at most 20 ms per call); one writer goroutine; K reads in flight and K+1 buffers in one anonymous memory
  mapping of at most 128 MiB per disk, padding included. Start values: K = 4, 2 MiB requests, no gap coalescing
  (only overlapping and adjacent ranges merge). The full copy with nbdcopy is unchanged. The 2 MiB request follows
  the nbdkit VDDK plugin manual, which keeps VDDK requests at 2 MiB or less: very large requests, especially on
  parallel connections, can make the ESXi NFC service fail to allocate memory ("Failed to allocate").
- Sizing: H = min(32 MiB, server maximum), or 32 MiB when the server advertises none; the quantum Q is the least common
  multiple of the server minimum, the target logical block size and the direct-I/O offset alignment; the request size
  is the largest multiple of Q within min(H, preferred size), or Q when Q is larger; Q above H, a capacity that is not
  a multiple of Q, an export size that differs from the snapshot capacity, or a smaller target is rejected. There is no
  padding, no truncation and no buffered fallback.
- CBT pages: reject a gap (page start above the requested offset), a page that does not advance, a page or area
  outside the capacity, a non-positive length and an overflow. A page start below the requested offset and an area
  outside its page are accepted with a warning. Nothing is subtracted across pages: each page batch is drained (all
  reads done, all writes acknowledged) before the next query, so a range that two pages report is written twice, in
  sequence, from the same snapshot. `written_bytes` shows that cost.
- Commit order: all writes acknowledged and counted, writer joined, cancellation check, `fsync` of the target, checked
  close of the libnbd handle and the target, buffers released, cancellation check, then the change ID. The change ID
  file is replaced atomically (temporary file in the same directory, then rename). An empty change ID after a
  conversion invalidates the cursor and is written even after a cancellation.
- Failure: the first cause is kept; admission stops; completed reads that did not start their write are discarded; the
  active write returns; the handle is closed without waiting for reads in flight; the buffers are unmapped only after
  that close and the end of the writer; the old change ID stays. A blocked target write is not interrupted.
- K and sessions: the start value of K does not depend on the OpenVDDK session count. The effective read parallelism
  is bounded by K, by the 16 nbdkit request threads and by the sessions of the library; the production values come
  from matrix C x E. A disk copy over several NBD connections is excluded from #6 only; matrix B, C and E decide it.
- Lab override (not a customer setting): the worker reads `MMV2_LAB_COPY_INFLIGHT` (1-16) and
  `MMV2_LAB_COPY_REQUEST_MIB` (1-32) once; an invalid value keeps the default and logs a warning. Set them in a lab
  run with a systemd runtime drop-in (`/run/systemd/system/migration-manager-worker.service.d/*.conf`) and a service
  restart. The values pass the sizing rules and the pool ceiling (K = 16 with 16 MiB gives an effective K of 7).
- Events (#9): the incremental `disk_copy` end event carries `changed_bytes` (sum of the reported areas),
  `written_bytes` (bytes the target accepted, alignment expansion and repeats included), `bytes_state`, the effective
  `inflight` and `request_bytes`, `slot_wait_ns` (the reader side waited for a free buffer: the writer limits) and
  `writer_idle_ns` (the writer waited for a completed read: the source limits). Compare runs by effective settings.
- Later work, not in #6: a segmented full copy also needs hole skipping and a zero or discard operation on the target,
  with verified zero semantics on a target that held data, before it is compared with nbdcopy. A resumed full copy
  needs proven CBT coverage of all changes since the oldest snapshot of its copied segments; without it, or with an
  invalid change ID, it restarts in full. A segment offset is published only after the flush of that segment.

**C-TOPUP (#7).** `precutover_topup = off | bounded`, default off for comparisons, on in the demo.
Bounded mode does not apply to configured windows.
It allows up to N completed extra passes (default 2), including interval resyncs while blocked
by a constraint. Stop early only when an extra pass reports less than the threshold (default 2 GiB) of logical changed
data, an upper bound that can over-count after a retry. An unknown measurement consumes a pass. The count persists
across daemon restarts. Final import waits for the running pass to complete and for admission. A failed pass blocks
cutover. At final dispatch report "converged", "convergence not confirmed" or "convergence unknown".
Neither knob guarantees a downtime bound.

While waiting for a selected migration window, an interval resync requires a full interval since the last successful
background copy finished and at least the final sync limit remaining before the window starts. The limit governs
dispatch. The copy may finish after the window starts.

**C-WAITS (#10).** No change to the post-final dry run or the fixed waits until C-INST shows their share; then a separate
proposal.

**Other findings:** #12 (snapshot removal not awaited) and #14 (nbdkit plugin end-of-life) are fixed on their own.

## 6. Acceptance

- Workloads, metrics and thresholds frozen before tests. Baseline primary timings within +-10% of their median;
  instrumentation overhead <= 5%.
- A PERFORMANCE change is kept at >= 15% median gain in its declared primary metric, every paired comparison improved,
  <= 5% median regression in other declared primary metrics; other trade-offs are declared before the test.
- Library replacement, packaging and safety controls pass functional/correctness gates instead of a speed gain; their
  measured cost is reported.
- Zero unexplained integrity mismatches, missing disks, duplicate active guest identities or false success reports.
- Three paired repetitions for single-disk and small-fixture comparisons, alternated order, all results published. Wave
  runs (1-2) are descriptive integration evidence only.
- C-PIPE (#6) lab acceptance on the worker image and disposable targets: real CBT answers of the lab ESXi checked
  against the page rules; a copy interrupted (cancellation during real AIO, a killed worker) and retried against a newer
  snapshot gives a target identical to that snapshot, unchanged regions and the disk tail included; the cursor file is
  either the old or the new change ID after a kill during its replacement; the target `fsync` reaches the device flush
  through the Incus storage stack.

## 7. Integrity

- Seeded manifests; an identifiable, immutable final source snapshot retained through verification; access to it and to
  the pre-conversion target established before the procedure is accepted.
- Dedicated correctness runs: every copied disk compared with the final source snapshot before conversion or boot.
- After conversion and boot: expected files, disk and volume availability (Windows data volumes online), application
  records, service readiness, with declared conversion exceptions.
- Downtime runs: an external acknowledged-write witness tied to the guest's durability operation; the target holds
  every acknowledged write through the last acknowledged sequence. Verification reads reported apart from performance.

## 8. Measurement

Per run: identity (revisions, image/library/plugin digests, profile, fixture seed, placement), work (virtual, populated,
allocated, changed per pass, read/written, retries), time (queue, admission, preparation, snapshot, each disk/pass,
shutdown, final copy, dry run, conversion, boot, readiness), resources (process CPU/RAM, worker network, source and target
storage, dora contention), outcome (integrity, loaded library, actual transport, sessions, errors, cleanup). MiB/s
throughout; logical, changed-byte and wire throughput kept apart; downtime bounded by the last source response and the
first verified target response at 1 s probe resolution.

Single-disk matrix (same snapshot, worker, plugin, transport, sink): A one reader each library; B two independent
readers on disjoint ranges; C OpenVDDK 2 then 4 sessions; D sessions x buffers; E changed-range workload; F increasing
admitted concurrency (after C-HOST); G accepted profiles under load and in the final copy. 8-16 sessions only after lower
settings pass. No ESXi NFC memory change in the primary comparison. The MTV NFC AIO setting (16/4) is a separate
cold-copy experiment.

Matrix E for C-PIPE (#6): reads in flight K = 1, 2, 4, 8, 16; request size 1, 2, 4 and 16 MiB at least at the chosen K
(the 4 and 16 MiB runs also check the ESXi NFC "Failed to allocate" refusal);
a dense and a scattered delta; both libraries; for OpenVDDK also 1, 2 and 4 sessions (matrix C). The synchronous loop
of v0.8.4 is a separate baseline, and the cost of the new `fsync` is reported apart. Two reference numbers come from
the same disk and snapshot in the same report: the nbdcopy full-copy rate (a reference, not a proven ceiling) and
matrix B. Each run records the effective `inflight` and `request_bytes` and the two wait counters of its events.

## 9. Order

1. Prior-art review (section 11); private lab placement, standalone-ESXi support check, media/licence, combined resource budget; provision `mmv2-esxi`
   and `mmv2-target` at small-fixture scale; verify nesting, storage, networking.
2. Component measurements, stock v0.8.4 install, short stock NFC reference; L3 capacity checks, fixture restore and
   integrity checks, small-fixture baseline; matrix A-E at bounded session counts.
3. C-INST, overhead verified against unmodified stock.
4. C-LIB, C-PROFILE, C-PREFLIGHT; worker image check; G1 (Linux + Windows, real delta, no VMware file; VMware fallback).
5. C-HOST, C-PAR, C-PIPE, C-TOPUP one at a time, each measured; remaining matrix; the wave only after the gates.
6. Integrated demo and one controlled recovery scenario; private report with raw data, integrity results, limitations.

## 10. Failure domains

| Component | Domain / dependants | What breaks | Acceptable |
|---|---|---|---|
| dora host | every lab VM and shared work | whole experiment | scoped limitation; never cause host failure or exhaustion |
| br-svc / host network | MM, source, target paths | control and copy paths | fail safely, invalidate the run, no silent other route |
| mmv2-esxi (source) | all fixtures | reads and snapshots fail | lab-only; no effect on the demo ESXi |
| ESXi NFC service | readers on that host | session refusal (14009 / error 1) | only with C-HOST; no uncontrolled retries |
| mmv2-mm daemon + SQLite | dispatch, admission state | no new commands | restart test; charges never freed only on lost contact |
| vCenter API (host identity task) | new disk copies of that source | no new copy starts after 3 minutes; running copies continue | yes: fail closed, no login retries on a refused login |
| mmv2-target | all destinations and workers | lab migrations stop | lab failure domain, not an HA claim |
| Target control plane unavailable during cancel or reset | Members owing cleanup and restore on that target | Source restart can remain blocked indefinitely | Accept the visible outage to prevent two running copies |
| target memory read (#228) | creations on one target | denied, incomplete or stale reads leave entries waiting | retry on the next pass or explicitly disable the memory check |
| creation admission database operations | whole admission pass | Required database operations failing abort or roll back admission. Advisory read failures suppress affected projections. First-copy resolution errors retain the disk promise. Cached read errors also abort admission if a required candidate lookup encounters them. | release acquired slots and owners and rebuild budgets on retry |
| one worker | one migration | its disks stop | others continue; no false success |
| one disk reader | its disk, siblings via cancel | partial copy | VM finalization blocked until cleanup confirmed |
| range copier of one disk (C-PIPE) | that disk copy; siblings via cancel | the copy fails, the old change ID stays | yes: the cursor never covers unwritten or unflushed data |
| target flush (`fsync`) | the change ID of that disk | a flush that does not reach the device could publish a cursor over lost data | only after the lab acceptance check of the flush |
| mmv2-build | builds | no rebuild | runs never depend on it |
| probe / witness | evidence | downtime proof incomplete | run may finish, but fails the evidence gate |

After a failure in the final import, the target is not booted until recovery is explicit; source and target are never
both started automatically.

## 11. Prior art (workstream before any code; owner request)

Prior art is a DESIGN source, never code to copy (code reuse only from Apache-2.0/MIT/BSD sources, with notices).
Lessons that both parties accept become issues in this repository.

- **MigrateKit (vexxhost/migratekit, Apache-2.0, VMware -> OpenStack).** MM's `internal/migratekit` was forked from it.
  Compare MM's copy with upstream main since the fork point; review each later fix for MM relevance. Known later
  changes: CBT checkpoint invalidation before disk modification, refusal of independent disks, snapshot cleanup after a
  cancellation, OpenVDDK as the default image library, LUKS key files, config drive.
- **Forklift / Red Hat MTV (kubev2v/forklift, Apache-2.0).** Warm precopy scheduling and intervals, per-ESXi-host
  in-flight limits (MAX_VM_INFLIGHT), parallel disk transfer, VDDK/NFC AIO configuration, cutover sequence, documented
  performance limits (chapter 15 of the MTV 2.8 guide).
- **Others:** OpenNebula OneSwap (VDDK and delta migration), Apache CloudStack VMware import and virt-v2v/nbdkit VDDK
  documentation (known VDDK pitfalls), Harvester VM import, ProxCenter (warm VMware -> Proxmox with OpenVDDK).
- Output: a lessons-learned list with source links, each lesson marked "already in MM", "issue", or "not relevant".
