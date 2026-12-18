# MMv2 copy planner (v1)

Status: the agreed design of issue #248 (agreed 2026-12-13). This document
describes the design in operator and developer terms, the landing plan, and what stays open.

Landed so far: P1, the pure core in `internal/migration/copy_plan.go`, and P2: the host admission of the dispatch and
the creation forecast take the profile and the cost of a disk copy from `SelectCopyProfile` and `CopyCostOf`.

The #248 closing work (2026-12-15) is split in two lanes (`SPLIT.md` of the copyspeed lane): items 1-2 (the per-VM copy
profile and the resolved policy in the worker command, section 2.3) and item 3 (the ranked dispatch: the order of
section 2.1 and the reservation of section 2.2 at the dispatch, with the NFC memory of #195 as a bucket) by one lane;
item 4 (the creation order and the narrow creation hold of section 2.6) with #273 PR B by the other. The stored profile
and the worker capability mark (P3, P4) and the learned limit (section 2.4) are follow-ups; they are not needed while a
profile can not change during a batch.

## 1. What the planner does

A batch often holds VMs of very different sizes, and several limits apply to their disk copies at the same time: the
import limit of the source, the import limit of the target, the background limit of the batch, and the NFC session
limit of each ESXi host. Without a plan, a small copy that fits the free capacity can start again and again, and a
large copy or a final import that needs more capacity never gets its turn.

The planner gives every disk copy a rank, and it keeps free capacity for the best-ranked copy that waits. It never
admits more than the configured limits. There is no planner loop and no stored plan: each worker poll and each
creation pass makes the decision again from the stored state.

## 2. Operator view

### 2.1 Order

1. Final imports go first. The one with the earlier window end goes before the others; a final import without a window
   end goes after every final import with one. Then the VM with the larger supported disk capacity, then the lower
   queue ID.
2. First copies go next: the VM with the larger supported disk capacity first, then the lower queue ID.
3. Repeated background passes go last: the VM whose last completed background sync is the oldest first, then the lower
   queue ID.

### 2.2 Reservation

Only the best-ranked waiting copy of each resource keeps capacity. A worse-ranked copy starts only when it fits beside
that reservation. So a small copy can still use the surplus, but it does not take the capacity that the copy in front
of it needs. A copy keeps its reservation while its worker polls; the reservation ends 30 seconds after the last poll, or earlier when the ESXi host read of the copy gets too old.

A copy that can never start does not reserve capacity: a copy that needs more sessions than the host session limit, a
source with an invalid disk policy, a VM whose ESXi host is not known, and a closed window.

A wait message names the resource, and for a reservation also the VM in front and the reason: an earlier deadline, a
final import, a first copy, a larger VM, an older resync, or the queue order ("Waiting for the NFC sessions of ESXi
host "h1": reserved for VM "big-db", which goes first (first copy)"). Of two host limits that a copy exceeds at once,
the message names the sessions. The resources are the import places of the source and the target, the
background places of the batch, and the NFC sessions and the NFC memory of the ESXi host.

The daemon setting `disable_ranked_dispatch: true` turns the order and the reservations off at once, with no restart:
disk copies are then checked against the import limits and the host caps only, in the order in which the workers poll.
The change clears every reservation and creation hold.

### 2.3 Disk settings

Every copy uses the disk policy of the source, with one exception: a small VM of an OpenVDDK source that does not set
`nfc_sessions` gets the light profile, one NFC session per disk, so that more small VMs copy at the same time on one
ESXi host (`SelectVMCopyProfile`). A VM is small when its largest supported disk is at most a size limit; the limit is 0
until the lab sets it (the light profile is off). The daemon writes the resolved policy of the VM (transports and every
NFC setting) explicitly into the source of every worker command, and prices every copy with the same profile. A worker
keeps the source of its first command (one worker per VM), and the source and the disks of a VM can not change during a
batch, so every pass of the worker reads with the charged policy; no profile is stored. A worker started before a
daemon upgrade keeps its older source (section 2.5).

### 2.4 Host session limit and the learned limit

`host_session_limit` stays the limit of NFC sessions per ESXi host of a source; -1 means no host limit. When an ESXi
host ends an NFC session of an OpenVDDK copy and the worker confirms that, MMv2 lowers its own limit for that host to
one session less than the sessions that it had charged there, and never below 1. The learned limit applies only
beside other copies: a copy can still run alone on the host, up to the configured limit. The learned limit is never
raised in v1. It resets at a daemon restart, or when the host session limit of the source is changed, which is
possible only while no batch of the source is active. There is no learned limit with -1 and none for the VMware
library.

### 2.5 Upgrade the daemon between batches

A worker that started before a daemon upgrade does not get the settings in its command: it reads with the source
settings that it kept. MMv2 charges each new copy of such a worker the worst case: 16 sessions for each disk that it
copies at the same time, up to the host session limit. When that charge takes the whole configured limit (always with
the default limit of 16), these workers run one copy at a time per ESXi host, and a final import of such a worker
waits until its host is idle, so it can miss its window. No source VM is powered off for a final import that waits.
Copies with the VMware library are charged exactly.

To prevent this, upgrade the daemon between batches, not while a batch runs.

Why the worst case also without a source edit: the old worker resolves the raw source settings with its own binary,
so an upgrade that changes how defaults resolve gives another policy with no edit at all. A source edit cannot happen
while a batch of the source is active, and after a batch reset and a new start each queue entry has a new secret, so a
surviving old worker fails the token check and gets no new copy.

### 2.6 Creation of workers

Workers that either need no window check for creation or have a selected window that has begun come first, then
those near a window, then retries by oldest failure.
Ties follow section 2.1 using the first disk command and any window already selected. A final import
without a window check has no deadline. A new selection at the head can change the order.

Only the best first copy per source and ESXi host can hold capacity. It must be ready now, have no failed
attempt and pass every check except free host capacity. A hold takes no creation slot, pool space or target
memory. It protects the limited host resources only against repeated passes. Other first copies and final
imports can start. Two passes without a refresh remove the hold, also passes with nothing to create and passes that fail.

Once per held source/host bucket, the forecast caps the predicted repeats of idle workers at the capacity that the
running copies, the floating copies included, and the need of the head of the bucket leave (the best-ranked waiter or
hold, whose need the dispatch keeps from the repeated passes), for sessions and bytes separately. Every other charge
and the reservations of the pass count in full. Predicted repeats alone cannot consume the capacity protected by the head.
A smaller head or another counted promise can still leave the held first copy waiting. An idle host with another
counted promise does not refresh a hold when creation still refuses it, even when no repeat was predicted.
With `disable_ranked_dispatch: true`, queue ID breaks ties and creation uses no holds or discounts.

Storage and memory admission also apply without forecast limits. After the forecast, creation checks pools,
then the worker and guest memory requirement on every checked target member (#228), then `create_limit`.
Only an admitted creation reserves memory for the rest of the pass. A refusal leaves the entry waiting and allows
later candidates to be examined; the forecast, pool and memory refusals write their reason, and a full `create_limit`
only replaces an earlier creation wait reason.
See [the design](DESIGN.md) and the Memory check section of doc/reference/targets/incus.md.

## 3. Developer view

### 3.1 The pure core (P1)

`internal/migration/copy_plan.go` has no database access, no clock, no remote read and no lock. The callers hold
`s.workerLock` of the queue service for every access to the waiter table and the learned limits. The creation pass
takes that lock for the map access only, before and after its transaction and never inside it: the database has one
connection, and the dispatch takes the lock before it opens a transaction.

| Part | Function or type | Rule |
|---|---|---|
| Profile | `SelectCopyProfile` | The resolved source policy for the disk library, class `source`. |
| Cost | `CopyCostOf` | Sessions = sessions per disk x parallel disks (`hostSessionCost`); memory bytes 0 in v1. |
| Old workers | `UnmarkedWorkerSessions` | OpenVDDK: min(16 x parallel disks, host limit); VMware library: exact. |
| Stored profile | `EncodeCopyProfile`, `DecodeCopyProfile` | Versioned JSON; an empty string is a legacy admission. |
| Rank | `RankKey`, `NewRankKey` | The order of section 2.1; `DecidedBy` names the key that decided. |
| Waiters | `WaiterTable` | One waiter per queue entry; 30 s expiry; creation holds live for two passes; only the best hold of each bucket stays. |
| Admission | `WaiterTable.Admit` | Per bucket: need <= free - min(free, need of the head). |
| Learned limit | `LearnedHostLimits` | With a host limit and OpenVDDK only: lower to min(current, max(1, used - 1)) per (source, host). |
| Host rule | `HostSessionFit` | Fits, busy or oversized, as section 3.4 says. |

### 3.2 Stored profile

The queue entry gets a column `charged_profile` (P4): a plain string, not a JSON-mapped field, because an empty value
must load. Its value is `{"version":1,"class":"source","policy":{...}}` with the resolved disk policy.

- An empty value is a legacy admission, or the copy of an old worker. Its stored session charge and host stay in use,
  and the profile shows as unknown.
- A value that is malformed, has an unsupported version or an unknown class is an error on the entry. The daemon does
  not send the command again and does not build the profile from the source of today; the charge stays until the
  recovery path ends the copy.

### 3.3 Buckets and the head rule

The buckets are the import places of a source, the import places of a target, the background places of a batch (not
for a final import), and the sessions and the NFC memory (in KiB: a need rounded up, a free capacity rounded down) of
one ESXi host of a source. In each bucket that a candidate needs, the head is
the best-ranked fresh waiter, other than the candidate, that needs the bucket and is strictly better-ranked than the
candidate. The candidate fits when its need is at most the free capacity minus min(free capacity, need of the head).
There is one global rank, so two copies cannot hold each other.

The dispatch first decides which command the poll gets without contention, then applies the limits and the head rule
in one place (`decideCopy`): an invalid disk policy, an oversized copy and an unknown ESXi host never start and are not
waiters; then the hard limit of every bucket from one scan of the running copies; then the head rule. Each poll of an
entry replaces or removes its waiter after its transaction committed; a rollback changes no live waiter (a poll first
drops the expired waiters, which no longer count).
`PreviewHostAdmission` gives the same host decision for the next copy of an entry without any change.

### 3.4 Host rule

With the configured limit L and the sessions `used` of the other copies on the host:

- no host limit (-1): the copy fits, and nothing is learned;
- cost > L: oversized, a permanent wait, judged against L only;
- used = 0 and cost <= L: the copy fits;
- else the copy fits when used + cost <= min(L, learned limit).

The NFC memory of the host follows the same rule with the budget of the source (`host_nfc_memory_limit_mib`, #195). The
learned limit is not wired yet.

## 4. Landing plan

| Step | Content | Lands after |
|---|---|---|
| P1 | The pure core, its tests and this document. No behaviour change. | now |
| P2 | Host admission and the creation forecast call `CopyCostOf`; the numbers stay the same. | #144 PR1a and #273 PR A |
| P3 | Worker: the profile in the command, the capability mark, the profile check before power-off. | the OpenVDDK lane's delivery A |
| P4 | Schema: `queue.charged_profile`. | #144 PR3, with a coordinator key |
| P5 | The feature: prospective command first, rank, reservation, stored and delivered profile, worst-case charge of old workers, learned limit, one scan of running imports, forecast cost per entry, API, CLI, UI. | #144 PR5, the #21 delivery 3 daemon FINALIZE handoff, and P1-P4 |
| P6 | Creation: rank sort and creation hold. | #144 PR1b and PR2, and P5 |

Phase 2 has its own issues: the byte dimension and its default (#195), measured lowering and raising of the settings,
raising of the learned limit, and the target dimension (#228). The byte dimension landed with #463: `CopyCostOf` fills
`CopyCost.MemoryBytes`, the per-session memory table and the query sessions per library are in `shared/api` (the clamp of
the default in `DiskPolicy` needs them, and the worker runs it), and the dispatch and the creation forecast check the
memory budget of the source beside the session limit. The memory of a running copy is priced from its stored sessions
and the current buffers of its source; the stored profile of P4 is needed before a buffer default can change.

## 5. Limits of v1 and open items

Limits of v1:

- Head-only reservation does not limit how often one VM passes another: a head that waits on another resource lets a
  small repeated pass go before a larger one more than once. An older resync gets its turn when the competing copies
  are finite and the copies in front of it end.
- A continuous arrival of better-ranked copies, also from other batches, can keep a worse-ranked copy waiting.
- After a daemon restart the waiter table is empty: the old order applies for one poll interval.
- A learned limit can stay low after a short backup window on the host. A series of session ends can lower a host to
  one session beside other copies until the daemon restarts or the limit of the source changes.
- The host is identified per source and host ID. One registration per physical host is the supported setup.
- The charge of a copy is its peak until the copy ends: no release when a disk ends, and no lighter charge for a
  repeated pass.

Open, recorded on #248 and not in v1:

- a daemon-wide limit of workers (6.10) and a daemon-wide site limit (6.8);
- re-planning when a disk ends (the deferred part of D-7);
- adaptation to measured throughput (6.7);
- automatic lowering and raising of the disk settings (phase 2, with #195);
- the learned value of the byte budget of a host (the operator value, default 48 MiB, landed with #463);
- a datastore or pool budget, and the remaining batch-start observations of issue item 1.

Tests that belong to later steps: the replay tests of the two order limits above and of the two creation cases (P5,
P6); a creation hold whose owner waits behind a first copy with an unknown host: repeated passes in that bucket wait
until the host read succeeds, and no final import is blocked (P6); the creation pass takes no lock inside its
transaction (P6); reports that are superseded, rejected or rolled back teach no learned limit (P5).

Recorded for P5:

- The class of a rank key comes from the prospective command (final import), else from the completed passes (first
  copy when no background pass completed): one helper, so that every caller ranks the same way.
- A decoded stored profile is checked before any use, its cost included: it must pass the source validation for the
  queued library (Resolve), and its transports must not be weaker than the transports that the source allows now (no
  clear-text nbd for a source that requires nbdssl). The codec checks the class and the transports only. The stored
  value comes from the daemon's own database; a size bound on it is part of the same check.
- The free capacity that the dispatch passes to Admit for a host bucket is computed against the limit beside other
  copies (min of the configured and the learned limit), while a copy on an idle host keeps its standalone admission.
  Integration test: configured limit 4, learned limit 2, idle host, a head of cost 3 and a repeated pass of cost 1.
