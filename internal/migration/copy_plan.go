package migration

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/FuturFusion/migration-manager/shared/api"
)

// This file is the pure core of the copy planner (docs/mmv2/PLANNER.md). Nothing in it reads the database, the clock or
// a remote system, and nothing in it takes a lock. The callers hold the worker lock of the queue service
// (s.workerLock) for every access to a WaiterTable or to LearnedHostLimits. The creation pass takes that lock for the
// map access only, and never inside its transaction.

const (
	// CopyProfileClassSource is the class of a profile that is the disk policy of the source as the operator set it.
	CopyProfileClassSource = "source"

	// CopyProfileClassLight is the class of the light profile of a small VM: one NFC session per disk, so that more VMs
	// copy at the same time on one ESXi host (#248).
	CopyProfileClassLight = "light"

	// MaxPolicySessionsPerDisk is the highest nfc_sessions value that the source validation accepts. A test pins it to
	// that validation.
	MaxPolicySessionsPerDisk = 16

	// WaiterMaxAge is the time after which a dispatch waiter that did not poll again reserves no capacity. A worker
	// polls every 10 seconds, so the age covers two missed polls.
	WaiterMaxAge = 30 * time.Second

	// CreationHoldMaxPasses is the number of creation passes without a refresh after which a creation hold is dropped.
	CreationHoldMaxPasses = 2

	// copyProfileVersion is the version of the stored form of a copy profile.
	copyProfileVersion = 1
)

// lightVMMaxDiskBytes is the largest supported disk of a VM that gets the light profile when the source does not set
// nfc_sessions. 0 disables the light profile: every VM then uses the disk policy of the source. The lab sets the value
// (#248 lab cell T5, several disk size bands).
var lightVMMaxDiskBytes int64

// CopyProfile is how the worker reads the disks in one disk copy: the class that selected the policy, and the resolved
// disk policy.
type CopyProfile struct {
	Class  string
	Policy api.VMwareDiskPolicy
	fit    *copyProfileFit
}

// copyProfileFit describes a reduction for one pass. It is never part of the stored policy or the worker command.
type copyProfileFit struct {
	original      api.VMwareDiskPolicy
	effective     api.VMwareDiskPolicy
	before        CopyCost
	after         CopyCost
	sessionLimit  int
	memoryLimit   int64
	parallelDisks int
	library       api.DiskLibrary
	source        string
	vm            string
}

// SelectCopyProfile returns the profile of a new disk copy for the given disk library. In v1 every copy uses the disk
// policy of the source as the operator set it. An invalid policy returns the error of the source validation unchanged.
func SelectCopyProfile(props api.VMwareProperties, library api.DiskLibrary) (CopyProfile, error) {
	policy, err := props.DiskPolicy(library)
	if err != nil {
		return CopyProfile{}, err
	}

	return CopyProfile{Class: CopyProfileClassSource, Policy: policy}, nil
}

// SelectVMCopyProfile returns the profile of a new disk copy of the instance for the given disk library: the profile of
// SelectCopyProfile, or the light profile (one NFC session per disk) for a small VM of an OpenVDDK source that does not
// set nfc_sessions. A VM is small when it has a supported disk with a positive capacity and its largest one is at most
// lightVMMaxDiskBytes. The light profile never raises the sessions of the source policy.
// The selected policy is then fitted to the limits of an idle host.
func SelectVMCopyProfile(props api.VMwareProperties, library api.DiskLibrary, instance Instance) (CopyProfile, error) {
	profile, err := SelectCopyProfile(props, library)
	if err != nil {
		return CopyProfile{}, err
	}

	if lightVMMaxDiskBytes > 0 && library == api.DISKLIBRARY_OPENVDDK && props.NFCSessions == 0 {
		largest := largestSupportedDisk(instance)
		if largest > 0 && largest <= lightVMMaxDiskBytes {
			profile.Class = CopyProfileClassLight
			profile.Policy.NFCSessions = min(profile.Policy.NFCSessions, 1)
		}
	}

	return fitCopyProfile(props, library, instance, profile), nil
}

// fitCopyProfile reduces only the settings that keep this copy from fitting on an idle host. If even the smallest
// copy is too large, the existing admission checks report the cost of the original profile.
func fitCopyProfile(props api.VMwareProperties, library api.DiskLibrary, instance Instance, profile CopyProfile) CopyProfile {
	limit, limited := props.GetHostSessionLimit()
	parallel := hostParallelDisks(instance)
	if limited && limit < parallel {
		return profile
	}

	budget, budgeted := props.GetHostNFCMemoryLimitBytes()
	fits := func(cost CopyCost) bool {
		return (!limited || cost.Sessions <= limit) && (!budgeted || cost.MemoryBytes <= budget)
	}

	before := CopyCostOf(instance, profile, library)
	if fits(before) {
		return profile
	}

	// Keep each reduction for the next trial. Price every buffer profile separately because a measured charge can
	// differ from the buffer product.
	candidate := profile
	try := func() bool {
		after := CopyCostOf(instance, candidate, library)
		if !fits(after) {
			return false
		}

		fit := &copyProfileFit{
			original:      profile.Policy,
			effective:     candidate.Policy,
			before:        before,
			after:         after,
			parallelDisks: parallel,
			library:       library,
			source:        instance.Source,
			vm:            instance.GetName(),
		}

		if limited && before.Sessions > limit {
			fit.sessionLimit = limit
		}

		if budgeted && before.MemoryBytes > budget {
			fit.memoryLimit = budget
		}

		candidate.fit = fit
		return true
	}

	if library == api.DISKLIBRARY_OPENVDDK {
		for n := candidate.Policy.SessionsPerDisk() - 1; n >= 1; n-- {
			candidate.Policy.NFCSessions = n
			if try() {
				return candidate
			}
		}
	}

	for n := candidate.Policy.EffectiveNFCBufferCount() - 1; n >= 1; n-- {
		candidate.Policy.NFCBufferCount = n
		if try() {
			return candidate
		}
	}

	for n := int(candidate.Policy.EffectiveNFCBufferSizeBytes()>>16) - 1; n >= 1; n-- {
		candidate.Policy.NFCBufferSizeIn64KB = n
		if try() {
			return candidate
		}
	}

	return profile
}

// note names the settings that changed and the limits that the original profile exceeded.
func (f *copyProfileFit) note() string {
	var changes, limits []string
	from, to := f.original, f.effective
	if from.SessionsPerDisk() != to.SessionsPerDisk() {
		changes = append(changes, fmt.Sprintf("NFC sessions per disk lowered from %d to %d", from.SessionsPerDisk(), to.SessionsPerDisk()))
	}

	if from.EffectiveNFCBufferSizeBytes() != to.EffectiveNFCBufferSizeBytes() || from.EffectiveNFCBufferCount() != to.EffectiveNFCBufferCount() {
		changes = append(changes, fmt.Sprintf("NFC buffers lowered from %d KiB x %d to %d KiB x %d",
			from.EffectiveNFCBufferSizeBytes()>>10, from.EffectiveNFCBufferCount(), to.EffectiveNFCBufferSizeBytes()>>10, to.EffectiveNFCBufferCount()))
	}

	if f.sessionLimit > 0 {
		limits = append(limits, fmt.Sprintf("the host session limit of %d", f.sessionLimit))
	}

	if f.memoryLimit > 0 {
		limits = append(limits, fmt.Sprintf("the %d MiB host NFC memory limit", f.memoryLimit>>20))
	}

	return strings.Join(changes, " and ") + " to fit " + strings.Join(limits, " and ")
}

// largestSupportedDisk returns the capacity of the largest disk of the instance that supports migration, or 0.
func largestSupportedDisk(instance Instance) int64 {
	var largest int64
	for _, disk := range instance.Properties.Disks {
		if disk.Supported && disk.Capacity > largest {
			largest = disk.Capacity
		}
	}

	return largest
}

// CopyCost is the peak load of one disk copy on the ESXi host of its VM.
type CopyCost struct {
	// Sessions is the number of NFC data sessions that the copy holds open at most. The allocation query sessions of the
	// VMware library are counted in MemoryBytes only.
	Sessions int

	// MemoryBytes is the NFC memory of the copy on the host: its data sessions and the allocation query sessions of its
	// disks, priced by the buffer profile (api.VMwareDiskPolicy.CopyMemoryBytes).
	MemoryBytes int64
}

// CopyCostOf returns the cost of one disk copy of the instance with the given profile and the queued disk library. The
// cost is the same for a first copy, a repeated pass and a final import, and it counts until the copy ends.
func CopyCostOf(instance Instance, profile CopyProfile, library api.DiskLibrary) CopyCost {
	sessions := hostSessionCost(instance, profile.Policy.SessionsPerDisk())
	return CopyCost{
		Sessions:    sessions,
		MemoryBytes: profile.Policy.CopyMemoryBytes(library, hostParallelDisks(instance), sessions),
	}
}

// UnmarkedWorkerSessions returns the NFC sessions to charge for a new disk copy of a worker that did not send the
// capability mark. Such a worker reads with the source settings that it kept from its first connection, which the
// daemon does not know. So an OpenVDDK copy is charged the worst case of any valid policy, up to the host limit when
// the source has one. The VMware library holds one session per disk with every policy, so its charge is exact. The
// limit and limited arguments are the results of GetHostSessionLimit.
func UnmarkedWorkerSessions(instance Instance, library api.DiskLibrary, limit int, limited bool) int {
	if library == api.DISKLIBRARY_VMWARE {
		return hostSessionCost(instance, api.DefaultNFCSessions)
	}

	worst := hostSessionCost(instance, MaxPolicySessionsPerDisk)
	if limited {
		return min(worst, limit)
	}

	return worst
}

// storedCopyProfile is the stored form of a copy profile (the charged_profile value of a queue entry).
type storedCopyProfile struct {
	Version int              `json:"version"`
	Class   string           `json:"class"`
	Policy  storedDiskPolicy `json:"policy"`
}

// storedDiskPolicy is the stored form of api.VMwareDiskPolicy. It has the same fields, so a new policy field does not
// compile until the stored form has it too.
type storedDiskPolicy struct {
	Transports          []string `json:"transports"`
	NFCSessions         int      `json:"nfc_sessions"`
	NFCRequestsInFlight int      `json:"nfc_requests_in_flight"`
	NFCBufferSizeIn64KB int      `json:"nfc_buffer_size_64kb"`
	NFCBufferCount      int      `json:"nfc_buffer_count"`
	NFCReadAheadKB      int      `json:"nfc_read_ahead_kb"`
	NFCReadAheadDepth   int      `json:"nfc_read_ahead_depth"`
}

// validateCopyProfile checks that a profile can be stored and used again.
func validateCopyProfile(profile CopyProfile) error {
	if profile.Class != CopyProfileClassSource && profile.Class != CopyProfileClassLight {
		return fmt.Errorf("Unknown copy profile class %q", profile.Class)
	}

	// A resolved policy always names its transports.
	if len(profile.Policy.Transports) == 0 {
		return errors.New("Copy profile has no resolved disk policy")
	}

	return nil
}

// EncodeCopyProfile returns the stored form of the profile: a versioned JSON string.
func EncodeCopyProfile(profile CopyProfile) (string, error) {
	err := validateCopyProfile(profile)
	if err != nil {
		return "", err
	}

	data, err := json.Marshal(storedCopyProfile{Version: copyProfileVersion, Class: profile.Class, Policy: storedDiskPolicy(profile.Policy)})
	if err != nil {
		return "", fmt.Errorf("Failed to encode the copy profile: %w", err)
	}

	return string(data), nil
}

// DecodeCopyProfile reads a stored copy profile. An empty string is a legacy admission: it has no profile, and the
// result is false with no error. Malformed JSON, an unsupported version and an unknown class are errors, and the
// caller must not build the profile again from the source of today.
func DecodeCopyProfile(stored string) (CopyProfile, bool, error) {
	if stored == "" {
		return CopyProfile{}, false, nil
	}

	var head struct {
		Version int `json:"version"`
	}

	err := json.Unmarshal([]byte(stored), &head)
	if err != nil {
		return CopyProfile{}, false, fmt.Errorf("Invalid stored copy profile: %w", err)
	}

	if head.Version != copyProfileVersion {
		return CopyProfile{}, false, fmt.Errorf("Unsupported stored copy profile version %d (supported: %d)", head.Version, copyProfileVersion)
	}

	var doc storedCopyProfile

	decoder := json.NewDecoder(strings.NewReader(stored))
	decoder.DisallowUnknownFields()

	err = decoder.Decode(&doc)
	if err != nil {
		return CopyProfile{}, false, fmt.Errorf("Invalid stored copy profile: %w", err)
	}

	profile := CopyProfile{Class: doc.Class, Policy: api.VMwareDiskPolicy(doc.Policy)}

	err = validateCopyProfile(profile)
	if err != nil {
		return CopyProfile{}, false, fmt.Errorf("Invalid stored copy profile: %w", err)
	}

	return profile, true, nil
}

// RankClass is the first key of the planner order. A lower class goes first.
type RankClass int

const (
	// RankFinal is the class of a final import.
	RankFinal RankClass = iota + 1

	// RankFirstCopy is the class of the first full copy of a VM.
	RankFirstCopy

	// RankRepeatedPass is the class of a background pass after the first copy.
	RankRepeatedPass
)

// RankReason names the first rank key that decided the order of two disk copies, for wait messages.
type RankReason string

const (
	// RankReasonNone means that the two keys are equal.
	RankReasonNone RankReason = ""

	// RankReasonFinalImport means that a final import goes before a background copy.
	RankReasonFinalImport RankReason = "final import"

	// RankReasonFirstCopy means that a first copy goes before a repeated pass.
	RankReasonFirstCopy RankReason = "first copy"

	// RankReasonEarlierDeadline means that the final import with the earlier window end goes first.
	RankReasonEarlierDeadline RankReason = "earlier deadline"

	// RankReasonLargerVM means that the VM with the larger supported disk capacity goes first.
	RankReasonLargerVM RankReason = "larger VM"

	// RankReasonOlderResync means that the repeated pass with the older completed background sync goes first.
	RankReasonOlderResync RankReason = "older resync"

	// RankReasonQueueOrder means that the lower queue ID goes first.
	RankReasonQueueOrder RankReason = "queue order"
)

// RankKey is the place of one disk copy in the planner order. The dispatch reservation, the creation sort and the
// creation hold use this one order.
type RankKey struct {
	Class RankClass

	// WindowEnd is the end of the migration window of a final import. A zero time means no deadline.
	WindowEnd time.Time

	// Capacity is the supported disk capacity of the VM in bytes.
	Capacity int64

	// LastBackgroundSync is the end of the last completed background pass. A zero time is older than every other.
	LastBackgroundSync time.Time

	QueueID int64
}

// SupportedCapacity returns the sum of the capacity of the disks of the instance that support migration. A disk with a
// negative capacity counts as 0, and the sum stops at the largest int64.
func SupportedCapacity(instance Instance) int64 {
	var capacity int64
	for _, disk := range instance.Properties.Disks {
		if !disk.Supported || disk.Capacity <= 0 {
			continue
		}

		if disk.Capacity > math.MaxInt64-capacity {
			return math.MaxInt64
		}

		capacity += disk.Capacity
	}

	return capacity
}

// NewRankKey returns the rank key of a disk copy of the given class. The window is the migration window of the entry;
// only a final import uses it.
func NewRankKey(class RankClass, entry QueueEntry, instance Instance, window Window) RankKey {
	return RankKey{
		Class:              class,
		WindowEnd:          window.End,
		Capacity:           SupportedCapacity(instance),
		LastBackgroundSync: entry.LastBackgroundSync,
		QueueID:            entry.ID,
	}
}

// compareRank returns a negative number when a goes before b, a positive number when b goes before a, and 0 when the
// keys are equal. It also returns the first key that decided the order.
func compareRank(a RankKey, b RankKey) (int, RankReason) {
	if a.Class != b.Class {
		reason := RankReasonFirstCopy
		if min(a.Class, b.Class) == RankFinal {
			reason = RankReasonFinalImport
		}

		return cmp.Compare(a.Class, b.Class), reason
	}

	switch a.Class {
	case RankFinal:
		// A final import with a deadline goes before one without.
		if a.WindowEnd.IsZero() != b.WindowEnd.IsZero() {
			if b.WindowEnd.IsZero() {
				return -1, RankReasonEarlierDeadline
			}

			return 1, RankReasonEarlierDeadline
		}

		order := a.WindowEnd.Compare(b.WindowEnd)
		if order != 0 {
			return order, RankReasonEarlierDeadline
		}

		if a.Capacity != b.Capacity {
			return cmp.Compare(b.Capacity, a.Capacity), RankReasonLargerVM
		}

	case RankFirstCopy:
		if a.Capacity != b.Capacity {
			return cmp.Compare(b.Capacity, a.Capacity), RankReasonLargerVM
		}

	case RankRepeatedPass:
		// A pass that never synced is the oldest, also before a time that lies before the zero time.
		if a.LastBackgroundSync.IsZero() != b.LastBackgroundSync.IsZero() {
			if a.LastBackgroundSync.IsZero() {
				return -1, RankReasonOlderResync
			}

			return 1, RankReasonOlderResync
		}

		order := a.LastBackgroundSync.Compare(b.LastBackgroundSync)
		if order != 0 {
			return order, RankReasonOlderResync
		}
	}

	if a.QueueID != b.QueueID {
		return cmp.Compare(a.QueueID, b.QueueID), RankReasonQueueOrder
	}

	return 0, RankReasonNone
}

// Before reports whether the copy of k goes before the copy of other. The order is strict: equal keys are not before
// each other.
func (k RankKey) Before(other RankKey) bool {
	order, _ := compareRank(k, other)

	return order < 0
}

// DecidedBy returns the first rank key that decides the order of k and other, in either direction.
func (k RankKey) DecidedBy(other RankKey) RankReason {
	_, reason := compareRank(k, other)

	return reason
}

// BucketKind is a kind of limited resource that a disk copy needs.
type BucketKind string

const (
	// BucketSourceImports is the concurrent imports of a source.
	BucketSourceImports BucketKind = "source imports"

	// BucketTargetImports is the concurrent imports of a target.
	BucketTargetImports BucketKind = "target imports"

	// BucketBatchBackground is the concurrent background imports of a batch. A final import does not need it.
	BucketBatchBackground BucketKind = "batch background imports"

	// BucketHostSessions is the NFC sessions of one ESXi host of a source.
	BucketHostSessions BucketKind = "host sessions"

	// BucketHostMemory is the NFC memory of one ESXi host of a source, in KiB (MemoryKiB). Admit checks the buckets in
	// the order of their kinds, and "host sessions" sorts before "host_memory": a copy that exceeds both host limits waits
	// with the sessions message, as before the memory budget.
	BucketHostMemory BucketKind = "host_memory"
)

// Bucket is one limited resource. Scope is the name of the source, the target or the batch. Host is the ESXi host ID,
// set only for host sessions: the same host ID on another source is another bucket.
type Bucket struct {
	Kind  BucketKind
	Scope string
	Host  string
}

// SourceImportBucket returns the bucket of the import places of a source.
func SourceImportBucket(source string) Bucket {
	return Bucket{Kind: BucketSourceImports, Scope: source}
}

// TargetImportBucket returns the bucket of the import places of a target.
func TargetImportBucket(target string) Bucket {
	return Bucket{Kind: BucketTargetImports, Scope: target}
}

// BatchBackgroundBucket returns the bucket of the background import places of a batch.
func BatchBackgroundBucket(batch string) Bucket {
	return Bucket{Kind: BucketBatchBackground, Scope: batch}
}

// HostSessionsBucket returns the bucket of the NFC sessions of one ESXi host of a source.
func HostSessionsBucket(source string, host string) Bucket {
	return Bucket{Kind: BucketHostSessions, Scope: source, Host: host}
}

// HostMemoryBucket returns the bucket of the NFC memory of one ESXi host of a source. Its amounts are in KiB.
func HostMemoryBucket(source string, host string) Bucket {
	return Bucket{Kind: BucketHostMemory, Scope: source, Host: host}
}

// MemoryKiB returns a need of NFC memory in the KiB units of the host memory bucket: bytes rounded up, so that a need is
// never smaller than its bytes. A negative value counts as 0, and the result stops at the largest int.
func MemoryKiB(size int64) int {
	if size <= 0 {
		return 0
	}

	kib := size / 1024
	if size%1024 != 0 {
		kib++
	}

	return int(min(kib, int64(math.MaxInt)))
}

// FreeMemoryKiB returns the free NFC memory of a budget in the KiB units of the host memory bucket: bytes rounded down,
// so that the free capacity is never larger than its bytes. A used memory above the budget gives 0.
func FreeMemoryKiB(budget int64, used int64) int {
	if used >= budget {
		return 0
	}

	return int(min((budget-used)/1024, int64(math.MaxInt)))
}

// HostNeed returns the needs of a disk copy in the host buckets of its source and ESXi host: its NFC sessions when the
// source has a host session limit, and its NFC memory in KiB when the source has a host memory budget. The dispatch
// waiter and the creation hold of a copy use it, so that both reserve the same need. cost is CopyCostOf of the profile
// of SelectVMCopyProfile.
func HostNeed(props api.VMwareProperties, source string, host string, cost CopyCost) map[Bucket]int {
	need := map[Bucket]int{}
	_, limited := props.GetHostSessionLimit()
	if limited {
		need[HostSessionsBucket(source, host)] = cost.Sessions
	}

	_, budgeted := props.GetHostNFCMemoryLimitBytes()
	if budgeted {
		need[HostMemoryBucket(source, host)] = MemoryKiB(cost.MemoryBytes)
	}

	return need
}

// RankClassOf returns the rank class of a disk copy that the given command starts: a final import, the first copy of
// a VM with no completed background pass, or a repeated pass.
func RankClassOf(command api.WorkerCommandType, entry QueueEntry) RankClass {
	if command == api.WORKERCOMMAND_FINALIZE_IMPORT {
		return RankFinal
	}

	if entry.BackgroundPasses == 0 {
		return RankFirstCopy
	}

	return RankRepeatedPass
}

// Waiter is a disk copy that could not start because of temporary contention, and that reserves capacity against
// worse-ranked copies. A copy that can never start (an oversized copy, an invalid policy, an unknown host, a closed
// window) is not a waiter.
type Waiter struct {
	// Entry is the instance UUID of the queue entry.
	Entry uuid.UUID

	Rank RankKey

	// Need is the capacity that the copy needs in each bucket.
	Need map[Bucket]int

	// SeenAt is the time of the last poll that refused the copy. A creation hold does not use it.
	SeenAt time.Time

	// HostValidUntil is the end of the validity of the ESXi host read that the host needs of a dispatch waiter rest on,
	// zero when its needs do not depend on a host read. A creation hold does not use it.
	HostValidUntil time.Time

	// CreationHold marks a first copy whose worker does not exist yet. It reserves capacity against repeated passes
	// only. CreationPass is the creation pass that set or refreshed the hold.
	CreationHold bool
	CreationPass int64
}

// fresh reports whether the waiter still reserves capacity at the given time.
func (w Waiter) fresh(now time.Time) bool {
	if w.CreationHold {
		return true
	}

	return now.Sub(w.SeenAt) < WaiterMaxAge && (w.HostValidUntil.IsZero() || !now.After(w.HostValidUntil))
}

// waiterBefore orders two waiters by rank. Equal rank keys are ordered by entry, so that the result does not depend on
// the map order.
func waiterBefore(a Waiter, b Waiter) bool {
	order, _ := compareRank(a.Rank, b.Rank)
	if order != 0 {
		return order < 0
	}

	return bytes.Compare(a.Entry[:], b.Entry[:]) < 0
}

// WaiterTable holds at most one waiter per queue entry. It lives in daemon memory and is empty after a restart. It has
// no lock of its own: the callers hold the worker lock of the queue service.
type WaiterTable struct {
	waiters      map[uuid.UUID]Waiter
	creationPass int64
}

// NewWaiterTable returns an empty waiter table.
func NewWaiterTable() *WaiterTable {
	return &WaiterTable{waiters: map[uuid.UUID]Waiter{}}
}

// Len returns the number of waiters in the table, expired ones included.
func (t *WaiterTable) Len() int {
	return len(t.waiters)
}

// Upsert sets the waiter of its entry and replaces an earlier one.
func (t *WaiterTable) Upsert(waiter Waiter) {
	waiter.Need = maps.Clone(waiter.Need)
	t.waiters[waiter.Entry] = waiter
}

// Remove deletes the waiter of the entry, if there is one.
func (t *WaiterTable) Remove(entry uuid.UUID) {
	delete(t.waiters, entry)
}

// Clear deletes every waiter and creation hold.
func (t *WaiterTable) Clear() {
	clear(t.waiters)
}

// CreationHolds returns a copy of the creation holds in the table, in no fixed order.
func (t *WaiterTable) CreationHolds() []Waiter {
	var holds []Waiter
	for _, waiter := range t.waiters {
		if waiter.CreationHold {
			waiter.Need = maps.Clone(waiter.Need)
			holds = append(holds, waiter)
		}
	}

	return holds
}

// HeadNeed returns the entry and the need in the bucket of the best-ranked fresh waiter or creation hold that needs the
// bucket, uuid.Nil and 0 when there is none. Against a repeated pass that it outranks, this is the capacity that the
// head rule of Admit keeps free (#248, the creation forecast).
func (t *WaiterTable) HeadNeed(bucket Bucket, now time.Time) (uuid.UUID, int) {
	var best Waiter

	found := false
	for _, waiter := range t.waiters {
		if waiter.Need[bucket] <= 0 || !waiter.fresh(now) {
			continue
		}

		if !found || waiterBefore(waiter, best) {
			best = waiter
			found = true
		}
	}

	if !found {
		return uuid.Nil, 0
	}

	return best.Entry, best.Need[bucket]
}

// Expire deletes the dispatch waiters that were not seen for WaiterMaxAge. Admit ignores them also without this call.
func (t *WaiterTable) Expire(now time.Time) {
	maps.DeleteFunc(t.waiters, func(_ uuid.UUID, waiter Waiter) bool {
		return !waiter.fresh(now)
	})
}

// FinishCreationPass publishes the creation holds of one creation pass and returns the number of that pass. Each given
// waiter is set as a creation hold and so refreshed. A hold that CreationHoldMaxPasses passes did not refresh is
// dropped. Then only the best creation hold of each bucket keeps its need in that bucket, and a hold that is the best
// in no bucket is dropped. The creation pass calls this after its transaction ended.
func (t *WaiterTable) FinishCreationPass(holds []Waiter) int64 {
	t.creationPass++
	for _, hold := range holds {
		hold.CreationHold = true
		hold.CreationPass = t.creationPass
		t.Upsert(hold)
	}

	maps.DeleteFunc(t.waiters, func(_ uuid.UUID, waiter Waiter) bool {
		return waiter.CreationHold && t.creationPass-waiter.CreationPass >= CreationHoldMaxPasses
	})

	t.keepBestCreationHolds()

	return t.creationPass
}

// keepBestCreationHolds keeps, in each bucket, only the need of the best-ranked creation hold, and drops a creation
// hold that is the best in no bucket. Dispatch waiters do not change.
func (t *WaiterTable) keepBestCreationHolds() {
	best := map[Bucket]Waiter{}
	for _, waiter := range t.waiters {
		if !waiter.CreationHold {
			continue
		}

		for bucket, need := range waiter.Need {
			if need <= 0 {
				continue
			}

			current, found := best[bucket]
			if !found || waiterBefore(waiter, current) {
				best[bucket] = waiter
			}
		}
	}

	for entry, waiter := range t.waiters {
		if !waiter.CreationHold {
			continue
		}

		kept := map[Bucket]int{}
		for bucket, need := range waiter.Need {
			winner, found := best[bucket]
			if found && winner.Entry == entry {
				kept[bucket] = need
			}
		}

		if len(kept) == 0 {
			delete(t.waiters, entry)
			continue
		}

		waiter.Need = kept
		t.waiters[entry] = waiter
	}
}

// Admission is the result of WaiterTable.Admit. When the copy is refused, Bucket is the bucket that refused it, with
// the need of the copy and the free capacity there. Head is set only when the copy fits the free capacity but a
// better-ranked waiter reserves it: HeadRank is the rank of that waiter and Reason the rank key that puts it first.
type Admission struct {
	Admitted bool
	Bucket   Bucket
	Need     int
	Free     int
	Head     uuid.UUID
	HeadRank RankKey
	Reason   RankReason
}

// sortedBuckets returns the buckets of a need in a fixed order.
func sortedBuckets(need map[Bucket]int) []Bucket {
	buckets := slices.Collect(maps.Keys(need))
	slices.SortFunc(buckets, func(a Bucket, b Bucket) int {
		return cmp.Or(cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.Scope, b.Scope), cmp.Compare(a.Host, b.Host))
	})

	return buckets
}

// head returns the best-ranked fresh waiter, other than the candidate, that needs the bucket and is strictly
// better-ranked than the candidate. A creation hold counts only against a repeated pass.
func (t *WaiterTable) head(candidate Waiter, bucket Bucket, now time.Time) (Waiter, bool) {
	var best Waiter

	found := false
	for _, waiter := range t.waiters {
		if waiter.Entry == candidate.Entry || waiter.Need[bucket] <= 0 || !waiter.fresh(now) {
			continue
		}

		if waiter.CreationHold && candidate.Rank.Class != RankRepeatedPass {
			continue
		}

		if !waiter.Rank.Before(candidate.Rank) {
			continue
		}

		if !found || waiterBefore(waiter, best) {
			best = waiter
			found = true
		}
	}

	return best, found
}

// Admit decides whether the candidate copy can start now. The free argument is the free capacity of each bucket after
// the hard limits; a bucket that is not in it has no free capacity, and a need of 0 or less needs no bucket. In each
// bucket that the candidate needs, only the head keeps capacity: the candidate fits when its need is at most the free
// capacity minus min(free capacity, need of the head). A bucket without enough free capacity is reported before any
// reservation, so a refusal names a head only when the copy fits the free capacity of every bucket. Admit does not
// change the table: the caller sets or removes the waiter of the candidate together with the outcome of its
// transaction.
func (t *WaiterTable) Admit(candidate Waiter, free map[Bucket]int, now time.Time) Admission {
	buckets := sortedBuckets(candidate.Need)
	for _, bucket := range buckets {
		need := candidate.Need[bucket]
		available := max(free[bucket], 0)
		if need > 0 && need > available {
			return Admission{Bucket: bucket, Need: need, Free: available}
		}
	}

	for _, bucket := range buckets {
		need := candidate.Need[bucket]
		if need <= 0 {
			continue
		}

		available := max(free[bucket], 0)
		head, found := t.head(candidate, bucket, now)
		if !found {
			continue
		}

		protected := min(available, head.Need[bucket])
		if need > available-protected {
			return Admission{Bucket: bucket, Need: need, Free: available, Head: head.Entry, HeadRank: head.Rank, Reason: head.Rank.DecidedBy(candidate.Rank)}
		}
	}

	return Admission{Admitted: true}
}

// hostLimitKey identifies an ESXi host: hosts are counted per source.
type hostLimitKey struct {
	source string
	host   string
}

// LearnedHostLimits holds the session limits that the daemon learned from confirmed NFC session ends, per ESXi host of
// a source. A learned limit is only lowered. The values live in daemon memory and are lost at a restart. It has no
// lock of its own: the callers hold the worker lock of the queue service.
type LearnedHostLimits struct {
	limits map[hostLimitKey]int
}

// NewLearnedHostLimits returns an empty set of learned limits.
func NewLearnedHostLimits() *LearnedHostLimits {
	return &LearnedHostLimits{limits: map[hostLimitKey]int{}}
}

// Lower records a confirmed NFC session end on the host while the daemon had the given number of sessions charged to
// it, the refused copy included. The learned limit becomes min(current, max(1, used - 1)). It returns the limit and
// true, or false when nothing is learned: a source without a host limit (limited is the second result of
// GetHostSessionLimit), a copy that is not read with OpenVDDK (only OpenVDDK reports a confirmed session end), or an
// empty host.
func (l *LearnedHostLimits) Lower(source string, host string, library api.DiskLibrary, limited bool, used int) (int, bool) {
	if !limited || library != api.DISKLIBRARY_OPENVDDK || host == "" {
		return 0, false
	}

	key := hostLimitKey{source: source, host: host}

	// max(1, used - 1), written so that a used value at the lowest int cannot overflow.
	limit := 1
	if used > 2 {
		limit = used - 1
	}

	current, ok := l.limits[key]
	if ok {
		limit = min(current, limit)
	}

	l.limits[key] = limit

	return limit, true
}

// Limit returns the learned limit of the host, and false when there is none.
func (l *LearnedHostLimits) Limit(source string, host string) (int, bool) {
	limit, ok := l.limits[hostLimitKey{source: source, host: host}]

	return limit, ok
}

// ClearSource drops the learned limits of every host of the source. The caller uses it when the host session limit of
// the source changes.
func (l *LearnedHostLimits) ClearSource(source string) {
	maps.DeleteFunc(l.limits, func(key hostLimitKey, _ int) bool {
		return key.source == source
	})
}

// HostFit is the result of the host admission rule.
type HostFit int

const (
	// HostFits means that the copy can start on the host now.
	HostFits HostFit = iota + 1

	// HostBusy means that the copy waits for other copies on the host to end.
	HostBusy

	// HostOversized means that the copy exceeds the configured limit on its own. It is permanent: such a copy is not a
	// waiter.
	HostOversized
)

// HostSessionFit applies the host admission rule to a copy of the given cost, with the sessions that other copies hold
// on the host. The limit and limited arguments are the results of GetHostSessionLimit, and the learned and hasLearned
// arguments those of LearnedHostLimits.Limit. Without a host limit every copy fits and a learned limit is not used. A
// copy above the configured limit is oversized. On an idle host a copy fits up to the configured limit, because a
// learned limit counts only beside other copies. Else the copy fits when the used sessions and its cost stay within
// min(configured limit, learned limit).
func HostSessionFit(cost int, used int, limit int, limited bool, learned int, hasLearned bool) HostFit {
	if !limited {
		return HostFits
	}

	if cost > limit {
		return HostOversized
	}

	if used <= 0 {
		return HostFits
	}

	effective := limit
	if hasLearned {
		effective = min(limit, learned)
	}

	// The comparison cannot overflow: cost and effective are at most the configured limit.
	if cost > effective-used {
		return HostBusy
	}

	return HostFits
}
