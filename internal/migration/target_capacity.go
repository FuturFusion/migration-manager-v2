package migration

import (
	"fmt"
	"maps"
	"math"
	"slices"
	"time"
)

// This file is the pure core of the memory capacity check of a target (issue 228). Nothing in it reads the database,
// the clock or a remote system, and nothing in it takes a lock. A caller that shares a TargetBudget between the
// creation admission and the first final admission holds its own lock for every access. All amounts are in bytes, and
// every sum saturates: an amount that does not fit in an int64 can never fit on a member.

const (
	// CapacityCheckEnforce is the capacity_check value of a target whose memory capacity is enforced.
	CapacityCheckEnforce = "enforce"

	// CapacityCheckOff is the capacity_check value of a target that admits with no memory check, by the choice of the
	// operator. Every other value enforces.
	CapacityCheckOff = "off"

	// capacityMiB is the number of bytes in one MiB.
	capacityMiB int64 = 1 << 20

	// GuestMemoryOverhead is the memory that a running guest is charged on top of its own memory.
	GuestMemoryOverhead = 2304 * capacityMiB

	// GuestMemoryStep is the unit to which the charge of a running guest is rounded up.
	GuestMemoryStep = 256 * capacityMiB

	// HostMemoryReserveFloor is the lowest memory that the check keeps free on a member.
	HostMemoryReserveFloor = 2048 * capacityMiB

	// HostMemoryReservePercent is the part of the total memory of a member that the check keeps free.
	HostMemoryReservePercent = 10

	// CapacitySnapshotMaxAge is the age of the oldest observation of a snapshot after which the snapshot is stale.
	CapacitySnapshotMaxAge = 60 * time.Second
)

// CapacityStatus is the result of the capacity read of one target.
type CapacityStatus string

const (
	// CapacityRead is the status of a snapshot that holds the memory of every member.
	CapacityRead CapacityStatus = "read"

	// CapacityUnavailable is the status of a snapshot whose read failed. The zero value counts as unavailable too.
	CapacityUnavailable CapacityStatus = "unavailable"

	// CapacityDenied is the status of a snapshot whose read the target refused for the credential.
	CapacityDenied CapacityStatus = "permission denied"
)

// capacityAdd returns a + b for amounts that are not negative, or the largest int64 when the sum does not fit.
func capacityAdd(a int64, b int64) int64 {
	if b > math.MaxInt64-a {
		return math.MaxInt64
	}

	return a + b
}

// capacitySub returns a - b for an amount b that is not negative, or the smallest int64 when the result does not fit.
func capacitySub(a int64, b int64) int64 {
	if a < math.MinInt64+b {
		return math.MinInt64
	}

	return a - b
}

// capacityFree returns slack - common, or the smallest int64 when the result does not fit. The common amount is a
// uint64, so a sum of amounts on every member keeps its exact value up to the point where every result saturates.
func capacityFree(slack int64, common uint64) int64 {
	if common <= math.MaxInt64 {
		return capacitySub(slack, int64(common))
	}

	rest := common - math.MaxInt64
	if rest > math.MaxInt64 {
		return math.MinInt64
	}

	return capacitySub(capacitySub(slack, math.MaxInt64), int64(rest))
}

// GuestMemoryCharge returns the memory that the guest needs on its member after the conversion (G). It is 0 for a
// guest that stays stopped. The memory argument is the effective guest memory, with the overrides applied.
func GuestMemoryCharge(memoryBytes int64, running bool) int64 {
	if !running {
		return 0
	}

	need := capacityAdd(max(memoryBytes, 0), GuestMemoryOverhead)
	if need > math.MaxInt64-(GuestMemoryStep-1) {
		return math.MaxInt64
	}

	return (need + (GuestMemoryStep - 1)) / GuestMemoryStep * GuestMemoryStep
}

// HostMemoryReserve returns the memory that the check keeps free on a member with the given total memory (H). The
// operator setting can raise it and cannot lower it.
func HostMemoryReserve(totalBytes int64, settingBytes int64) int64 {
	total := max(totalBytes, 0)
	percent := total/100*HostMemoryReservePercent + total%100*HostMemoryReservePercent/100

	return max(HostMemoryReserveFloor, percent, settingBytes)
}

// ChargedPeak returns the charge of an entry before its confirmed conversion. An entry with a stored admitted peak is
// charged that peak: a guest charge that falls frees no memory, and one that rises is not counted before the first
// final admission accepts it. An entry with no stored peak (0) is charged its current charge.
func ChargedPeak(storedBytes int64, currentBytes int64) int64 {
	if storedBytes > 0 {
		return storedBytes
	}

	return currentBytes
}

// FirstFinalNeed returns what the first final admission of an entry must fit. With a stored admitted peak it is the
// rise of the effective charge above that peak, and 0 never holds. With no stored peak (0) it is the full effective
// charge, and replacement is true: the caller checks it against a budget without the own charge of the entry.
func FirstFinalNeed(storedBytes int64, effectiveBytes int64) (needBytes int64, replacement bool) {
	if storedBytes <= 0 {
		return max(effectiveBytes, 0), true
	}

	return max(max(effectiveBytes, 0)-storedBytes, 0), false
}

// RaisedPeak returns the stored peak after a change of the charge of an entry that is past its first final admission:
// max(stored, new). The peak never falls, also for an entry that had no stored peak.
func RaisedPeak(storedBytes int64, newBytes int64) int64 {
	return max(storedBytes, newBytes, 0)
}

// MemberCapacity is the observed memory of one cluster member of a target.
type MemberCapacity struct {
	Name       string
	TotalBytes int64
	UsedBytes  int64

	// CommittedBytes is the memory that the instances on the member are allowed to use. The budget takes the larger one of
	// the used and the committed memory, so that memory that an instance has not touched yet is not given away.
	CommittedBytes int64

	// ObservedAt is the time of the read of these figures.
	ObservedAt time.Time
}

// TargetCapacitySnapshot is the result of one capacity read of a target, with the settings of that target.
type TargetCapacitySnapshot struct {
	Target string

	// Check is the capacity_check setting of the target.
	Check  string
	Status CapacityStatus

	// Generation identifies the snapshot. Every debit of its budget carries it.
	Generation int64

	// HostReserveBytes is the host memory reserve setting of the target. It is 0 when the operator did not set it.
	HostReserveBytes int64
	Members          []MemberCapacity
}

// CapacityObligation is memory that an admitted queue entry can still take on a member.
type CapacityObligation struct {
	// Member is the member of the instance of the entry. An obligation with an empty or unknown member counts on every
	// member, because the target can place the instance on any of them.
	Member string

	// ChargeBytes is the charge of the entry.
	ChargeBytes int64

	// SeenBytes is the part of the charge that the observation already shows as used. It is 0 in v1.
	SeenBytes int64
}

// CapacityDebit is one reservation that an admission took from a budget.
type CapacityDebit struct {
	// Generation is the generation of the budget that the debit was taken against.
	Generation int64
	Member     string
	Bytes      int64
}

// TargetBudget is the free memory of one target for new obligations: per member the available memory, minus the host
// reserve, minus the obligations and the debits that can land on that member. An amount that counts on every member is
// kept once in common, and the member with the least free memory is kept up to date, so that Admit and Reserve do a
// fixed number of steps whatever the number of members.
type TargetBudget struct {
	target     string
	check      string
	status     CapacityStatus
	generation int64
	oldest     time.Time

	// slack is the free memory of each member before common, the sum of the amounts on every member.
	slack  map[string]int64
	common uint64

	// tightest is the member with the least slack, the first by name when several are equal.
	tightest string

	debits []CapacityDebit
}

// NewTargetBudget returns the budget of a snapshot after the given obligations. A snapshot with an empty or a repeated
// member name is unavailable: option B needs every member.
func NewTargetBudget(snapshot TargetCapacitySnapshot, obligations []CapacityObligation) *TargetBudget {
	b := &TargetBudget{
		target:     snapshot.Target,
		check:      snapshot.Check,
		status:     snapshot.Status,
		generation: snapshot.Generation,
		slack:      make(map[string]int64, len(snapshot.Members)),
	}

	for i, member := range snapshot.Members {
		_, repeated := b.slack[member.Name]
		if member.Name == "" || repeated {
			b.status = CapacityUnavailable
		}

		free := capacitySub(capacitySub(member.TotalBytes, max(member.UsedBytes, member.CommittedBytes, 0)), HostMemoryReserve(member.TotalBytes, snapshot.HostReserveBytes))
		b.slack[member.Name] = free
		if i == 0 || member.ObservedAt.Before(b.oldest) {
			b.oldest = member.ObservedAt
		}
	}

	b.findTightest()
	for _, obligation := range obligations {
		b.subtract(obligation.Member, max(max(obligation.ChargeBytes, 0)-max(obligation.SeenBytes, 0), 0))
	}

	return b
}

// findTightest sets the member with the least slack. It runs only when the budget is built.
func (b *TargetBudget) findTightest() {
	b.tightest = ""
	for i, name := range slices.Sorted(maps.Keys(b.slack)) {
		if i == 0 || b.slack[name] < b.slack[b.tightest] {
			b.tightest = name
		}
	}
}

// subtract takes an amount that is not negative from the given member, or from every member when the member is empty
// or unknown. A located amount can make its member the tightest, with the same tie rule as findTightest; an amount
// on every member keeps the order. Nothing ever adds back.
func (b *TargetBudget) subtract(member string, amount int64) {
	slack, located := b.slack[member]
	if !located || member == "" {
		if uint64(amount) > math.MaxUint64-b.common {
			b.common = math.MaxUint64
		} else {
			b.common += uint64(amount)
		}

		return
	}

	slack = capacitySub(slack, amount)
	b.slack[member] = slack
	tightest := b.slack[b.tightest]
	if slack < tightest || (slack == tightest && member < b.tightest) {
		b.tightest = member
	}
}

// free returns the free memory of a member after the common amount.
func (b *TargetBudget) free(member string) int64 {
	return capacityFree(b.slack[member], b.common)
}

// Generation returns the generation of the snapshot of the budget.
func (b *TargetBudget) Generation() int64 {
	return b.generation
}

// Enforced reports whether the budget can refuse. It is false only for the capacity_check value off.
func (b *TargetBudget) Enforced() bool {
	return b.check != CapacityCheckOff
}

// Tightest returns the member that decides for a new obligation on the given member, and its free memory. For an
// empty or unknown member that is the member with the least free memory. The result is for the log, never for a stored
// message.
func (b *TargetBudget) Tightest(member string) (string, int64) {
	_, located := b.slack[member]
	if located && member != "" {
		return member, b.free(member)
	}

	if len(b.slack) == 0 {
		return "", 0
	}

	return b.tightest, b.free(b.tightest)
}

// Admit returns why the target cannot take a new obligation of the given size now, or an empty string when it can.
// An empty member means that the target chooses the member, so the obligation must fit on every member. A need of 0
// or less always fits. The reason is stable: it has no figure that changes between passes, so a caller can store it.
func (b *TargetBudget) Admit(now time.Time, member string, needBytes int64) string {
	if !b.Enforced() || needBytes <= 0 {
		return ""
	}

	switch {
	case b.status == CapacityDenied:
		return fmt.Sprintf("target %q denies the read of its memory capacity (permission denied)", b.target)
	case b.status != CapacityRead || len(b.slack) == 0:
		return fmt.Sprintf("the memory capacity of target %q is unavailable", b.target)
	case now.Sub(b.oldest) > CapacitySnapshotMaxAge:
		return fmt.Sprintf("the memory capacity of target %q is stale", b.target)
	}

	_, slack := b.Tightest(member)
	if slack < needBytes {
		neededMiB := needBytes / capacityMiB
		if needBytes%capacityMiB != 0 {
			neededMiB++
		}

		return fmt.Sprintf("target %q has insufficient memory (needed %d MiB)", b.target, neededMiB)
	}

	return ""
}

// Reserve takes an admitted obligation from the budget and returns its debit. Nothing gives a debit back: the next
// snapshot derives the obligations again.
func (b *TargetBudget) Reserve(member string, needBytes int64) CapacityDebit {
	debit := CapacityDebit{Generation: b.generation, Member: member, Bytes: max(needBytes, 0)}
	b.Carry(debit)

	return debit
}

// Carry takes debits of an earlier budget from this budget. It is for the debits that were committed after the queue
// read of the snapshot of this budget started, so its obligations do not hold them. Each debit keeps its generation. A
// debit can never give memory back: a negative amount counts as 0.
func (b *TargetBudget) Carry(debits ...CapacityDebit) {
	for _, debit := range debits {
		debit.Bytes = max(debit.Bytes, 0)
		b.subtract(debit.Member, debit.Bytes)
		b.debits = append(b.debits, debit)
	}
}

// Debits returns the debits that the budget holds, the oldest first: its own and the carried ones. A caller that
// carries debits into a newer budget chooses the ones that the newer queue read did not see.
func (b *TargetBudget) Debits() []CapacityDebit {
	return slices.Clone(b.debits)
}
