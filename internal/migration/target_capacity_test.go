package migration

import (
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// capacityGiB is the number of bytes in one GiB.
const capacityGiB = 1024 * capacityMiB

// capacityT0 is the fixed clock of the capacity tests.
var capacityT0 = time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)

// capacityMember returns a member that was read at the given time.
func capacityMember(name string, totalGiB int64, usedGiB int64, observedAt time.Time) MemberCapacity {
	return MemberCapacity{Name: name, TotalBytes: totalGiB * capacityGiB, UsedBytes: usedGiB * capacityGiB, ObservedAt: observedAt}
}

// capacitySnapshot returns a read snapshot of an enforced target with generation 7.
func capacitySnapshot(members ...MemberCapacity) TargetCapacitySnapshot {
	return TargetCapacitySnapshot{Target: "incus01", Check: CapacityCheckEnforce, Status: CapacityRead, Generation: 7, Members: members}
}

// capacityPair returns a snapshot with member a (50 GiB free after its reserve) and member b (10 GiB free).
func capacityPair() TargetCapacitySnapshot {
	return capacitySnapshot(capacityMember("a", 100, 40, capacityT0), capacityMember("b", 20, 8, capacityT0))
}

func TestGuestMemoryCharge(t *testing.T) {
	cases := []struct {
		name    string
		memory  int64
		running bool
		guest   int64
	}{
		{name: "stopped guest", memory: 64 * capacityGiB, guest: 0},
		{name: "running guest on a step", memory: 4096 * capacityMiB, running: true, guest: 6400 * capacityMiB},
		{name: "running guest one byte over a step", memory: 4096*capacityMiB + 1, running: true, guest: 6656 * capacityMiB},
		{name: "running guest between steps", memory: 100 * capacityMiB, running: true, guest: 2560 * capacityMiB},
		{name: "running guest with no memory", memory: 0, running: true, guest: 2304 * capacityMiB},
		{name: "running guest with a negative memory", memory: -capacityGiB, running: true, guest: 2304 * capacityMiB},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.guest, GuestMemoryCharge(tc.memory, tc.running))
		})
	}
}

func TestHostMemoryReserve(t *testing.T) {
	cases := []struct {
		name    string
		total   int64
		setting int64
		reserve int64
	}{
		{name: "floor", total: 8 * capacityGiB, reserve: 2 * capacityGiB},
		{name: "floor equals ten percent", total: 20 * capacityGiB, reserve: 2 * capacityGiB},
		{name: "ten percent", total: 100 * capacityGiB, reserve: 10 * capacityGiB},
		{name: "setting raises above ten percent", total: 100 * capacityGiB, setting: 16 * capacityGiB, reserve: 16 * capacityGiB},
		{name: "setting cannot lower ten percent", total: 100 * capacityGiB, setting: 4 * capacityGiB, reserve: 10 * capacityGiB},
		{name: "setting raises above the floor", total: 8 * capacityGiB, setting: 3 * capacityGiB, reserve: 3 * capacityGiB},
		{name: "setting cannot lower the floor", total: 8 * capacityGiB, setting: capacityGiB, reserve: 2 * capacityGiB},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.reserve, HostMemoryReserve(tc.total, tc.setting))
		})
	}
}

func TestStoredPeak(t *testing.T) {
	// An entry with a stored peak is charged that peak when its charge falls and when it rises.
	require.Equal(t, 6*capacityGiB, ChargedPeak(6*capacityGiB, 2*capacityGiB))
	require.Equal(t, 6*capacityGiB, ChargedPeak(6*capacityGiB, 9*capacityGiB))
	require.Equal(t, 9*capacityGiB, ChargedPeak(0, 9*capacityGiB))

	cases := []struct {
		name        string
		stored      int64
		effective   int64
		need        int64
		replacement bool
		raised      int64
	}{
		{name: "rise", stored: 6 * capacityGiB, effective: 9 * capacityGiB, need: 3 * capacityGiB, raised: 9 * capacityGiB},
		{name: "same", stored: 6 * capacityGiB, effective: 6 * capacityGiB, need: 0, raised: 6 * capacityGiB},
		{name: "fall", stored: 6 * capacityGiB, effective: 2 * capacityGiB, need: 0, raised: 6 * capacityGiB},
		{name: "no stored peak", stored: 0, effective: 9 * capacityGiB, need: 9 * capacityGiB, replacement: true, raised: 9 * capacityGiB},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			need, replacement := FirstFinalNeed(tc.stored, tc.effective)
			require.Equal(t, tc.need, need)
			require.Equal(t, tc.replacement, replacement)
			require.Equal(t, tc.raised, RaisedPeak(tc.stored, tc.effective))
		})
	}
}

func TestTargetBudgetEquation(t *testing.T) {
	budget := NewTargetBudget(capacityPair(), nil)
	require.Equal(t, int64(7), budget.Generation())

	name, slack := budget.Tightest("a")
	require.Equal(t, "a", name)
	require.Equal(t, 50*capacityGiB, slack)

	name, slack = budget.Tightest("")
	require.Equal(t, "b", name)
	require.Equal(t, 10*capacityGiB, slack)

	// An unresolved obligation and one on an unknown member count on every member. A located one counts on its member.
	// The part that the observation already shows is not charged again, and it is never a credit.
	budget = NewTargetBudget(capacityPair(), []CapacityObligation{
		{ChargeBytes: 4 * capacityGiB},
		{Member: "a", ChargeBytes: 6 * capacityGiB},
		{Member: "gone", ChargeBytes: capacityGiB},
		{Member: "b", ChargeBytes: 3 * capacityGiB, SeenBytes: capacityGiB},
		{Member: "a", ChargeBytes: capacityGiB, SeenBytes: 2 * capacityGiB},
	})

	name, slack = budget.Tightest("a")
	require.Equal(t, "a", name)
	require.Equal(t, 39*capacityGiB, slack)

	name, slack = budget.Tightest("gone")
	require.Equal(t, "b", name)
	require.Equal(t, 3*capacityGiB, slack)

	// The host reserve setting of the target raises the reserve of every member.
	raised := capacityPair()
	raised.HostReserveBytes = 16 * capacityGiB
	budget = NewTargetBudget(raised, nil)

	_, slack = budget.Tightest("a")
	require.Equal(t, 44*capacityGiB, slack)

	_, slack = budget.Tightest("b")
	require.Equal(t, -4*capacityGiB, slack)

	// Other workloads use 50 GiB of a 100 GiB member, and 10 GiB of 60 GiB of obligations is touched. With no credit
	// the member is 30 GiB short, and the smallest new obligation does not fit.
	budget = NewTargetBudget(capacitySnapshot(capacityMember("m", 100, 60, capacityT0)), []CapacityObligation{{ChargeBytes: 60 * capacityGiB}})

	name, slack = budget.Tightest("")
	require.Equal(t, "m", name)
	require.Equal(t, -30*capacityGiB, slack)
	require.Equal(t, `target "incus01" has insufficient memory (needed 1 MiB)`, budget.Admit(capacityT0, "", 1))
}

func TestTargetBudgetTightest(t *testing.T) {
	budget := NewTargetBudget(capacitySnapshot(capacityMember("b", 20, 8, capacityT0), capacityMember("a", 20, 8, capacityT0)), nil)

	name, slack := budget.Tightest("")
	require.Equal(t, "a", name)
	require.Equal(t, 10*capacityGiB, slack)

	name, slack = NewTargetBudget(capacitySnapshot(), nil).Tightest("")
	require.Empty(t, name)
	require.Zero(t, slack)
}

func TestTargetBudgetAdmit(t *testing.T) {
	budget := NewTargetBudget(capacityPair(), nil)

	// A creation that the target places must fit on every member. One on a known member must fit there.
	require.Empty(t, budget.Admit(capacityT0, "", 10*capacityGiB))
	require.Equal(t, `target "incus01" has insufficient memory (needed 10241 MiB)`, budget.Admit(capacityT0, "", 10*capacityGiB+1))
	require.Empty(t, budget.Admit(capacityT0, "a", 50*capacityGiB))
	require.Equal(t, `target "incus01" has insufficient memory (needed 51201 MiB)`, budget.Admit(capacityT0, "a", 50*capacityGiB+1))

	// The reason does not depend on the member that decides or on its free memory.
	other := NewTargetBudget(capacitySnapshot(capacityMember("a", 100, 85, capacityT0), capacityMember("b", 20, 8, capacityT0)), nil)

	name, slack := other.Tightest("")
	require.Equal(t, "a", name)
	require.Equal(t, 5*capacityGiB, slack)
	require.Equal(t, budget.Admit(capacityT0, "", 10*capacityGiB+1), other.Admit(capacityT0, "", 10*capacityGiB+1))
}

func TestTargetBudgetAdmitStatus(t *testing.T) {
	// The oldest observation is neither the first nor the last member.
	members := []MemberCapacity{
		capacityMember("b", 20, 8, capacityT0.Add(30*time.Second)),
		capacityMember("a", 100, 40, capacityT0),
		capacityMember("c", 100, 40, capacityT0.Add(45*time.Second)),
	}

	cases := []struct {
		name    string
		status  CapacityStatus
		members []MemberCapacity
		now     time.Time
		reason  string
	}{
		{name: "read at the age limit", status: CapacityRead, members: members, now: capacityT0.Add(60 * time.Second)},
		{name: "read after the age limit", status: CapacityRead, members: members, now: capacityT0.Add(60*time.Second + 1), reason: `the memory capacity of target "incus01" is stale`},
		{name: "read with no member", status: CapacityRead, now: capacityT0, reason: `the memory capacity of target "incus01" is unavailable`},
		{name: "unavailable", status: CapacityUnavailable, members: members, now: capacityT0, reason: `the memory capacity of target "incus01" is unavailable`},
		{name: "no status", members: members, now: capacityT0, reason: `the memory capacity of target "incus01" is unavailable`},
		{name: "denied", status: CapacityDenied, members: members, now: capacityT0, reason: `target "incus01" denies the read of its memory capacity (permission denied)`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			snapshot := capacitySnapshot(tc.members...)
			snapshot.Status = tc.status

			budget := NewTargetBudget(snapshot, nil)
			require.True(t, budget.Enforced())
			require.Equal(t, tc.reason, budget.Admit(tc.now, "", capacityGiB))

			// A need of 0 never holds, whatever the snapshot is.
			require.Empty(t, budget.Admit(tc.now, "", 0))

			// A target with the check off admits everything, and it is not an enforced target.
			snapshot.Check = CapacityCheckOff
			budget = NewTargetBudget(snapshot, nil)
			require.False(t, budget.Enforced())
			require.Empty(t, budget.Admit(tc.now, "", 1000*capacityGiB))
		})
	}
}

func TestTargetBudgetReserve(t *testing.T) {
	budget := NewTargetBudget(capacityPair(), nil)

	// An unresolved creation is taken from every member, a located one from its member, and nothing is given back.
	require.Equal(t, CapacityDebit{Generation: 7, Bytes: 4 * capacityGiB}, budget.Reserve("", 4*capacityGiB))
	require.Equal(t, CapacityDebit{Generation: 7, Member: "b", Bytes: 6 * capacityGiB}, budget.Reserve("b", 6*capacityGiB))
	require.Equal(t, CapacityDebit{Generation: 7, Member: "a"}, budget.Reserve("a", -5*capacityGiB))

	name, slack := budget.Tightest("")
	require.Equal(t, "b", name)
	require.Zero(t, slack)
	require.Equal(t, `target "incus01" has insufficient memory (needed 1 MiB)`, budget.Admit(capacityT0, "", 1))
	require.Empty(t, budget.Admit(capacityT0, "a", 46*capacityGiB))
	require.NotEmpty(t, budget.Admit(capacityT0, "a", 46*capacityGiB+1))

	debits := budget.Debits()
	require.Equal(t, []CapacityDebit{
		{Generation: 7, Bytes: 4 * capacityGiB},
		{Generation: 7, Member: "b", Bytes: 6 * capacityGiB},
		{Generation: 7, Member: "a"},
	}, debits)

	// The caller cannot change the debits of the budget through the returned list.
	debits[0].Bytes = 0
	require.Equal(t, 4*capacityGiB, budget.Debits()[0].Bytes)

	// A new snapshot whose obligations do not hold the debits yet carries them over with their generation.
	snapshot := capacityPair()
	snapshot.Generation = 8

	next := NewTargetBudget(snapshot, nil)
	next.Carry(budget.Debits()...)

	_, slack = next.Tightest("a")
	require.Equal(t, 46*capacityGiB, slack)

	_, slack = next.Tightest("b")
	require.Zero(t, slack)
	require.Equal(t, CapacityDebit{Generation: 8, Bytes: capacityGiB}, next.Reserve("", capacityGiB))

	carried := next.Debits()
	require.Len(t, carried, 4)
	require.Equal(t, int64(7), carried[0].Generation)
	require.Equal(t, int64(8), carried[3].Generation)
}

func TestCapacityArithmeticSaturates(t *testing.T) {
	// A charge that does not fit in an int64 can never fit, and the reserve of a huge member does not overflow.
	require.Equal(t, int64(math.MaxInt64), GuestMemoryCharge(math.MaxInt64, true))

	// The largest multiple of the step still rounds exactly; one byte more saturates.
	top := int64(math.MaxInt64) - GuestMemoryStep + 1
	require.Equal(t, top, GuestMemoryCharge(top-GuestMemoryOverhead, true))
	require.Equal(t, top, GuestMemoryCharge(top-GuestMemoryOverhead-GuestMemoryStep+1, true))
	require.Equal(t, int64(math.MaxInt64), GuestMemoryCharge(top-GuestMemoryOverhead+1, true))
	require.Equal(t, int64(math.MaxInt64), GuestMemoryCharge(math.MaxInt64-GuestMemoryOverhead, true))
	require.Equal(t, int64(115292150460684697), HostMemoryReserve(1<<60, 0))
	require.Equal(t, int64(922337203685477580), HostMemoryReserve(math.MaxInt64, 0))
	require.Equal(t, int64(3221225472), HostMemoryReserve(30*capacityGiB+9, 0))

	budget := NewTargetBudget(capacityPair(), nil)
	require.Equal(t, `target "incus01" has insufficient memory (needed 8796093022208 MiB)`, budget.Admit(capacityT0, "", math.MaxInt64))

	// A full member stays full: two huge unresolved obligations do not wrap its free memory to a positive value.
	full := NewTargetBudget(capacitySnapshot(capacityMember("m", 20, 20, capacityT0)), []CapacityObligation{{ChargeBytes: 1 << 62}, {ChargeBytes: 1 << 62}})
	_, slack := full.Tightest("")
	require.Equal(t, int64(math.MinInt64), slack)
	require.NotEmpty(t, full.Admit(capacityT0, "", 1))
	full.Reserve("m", math.MaxInt64)
	_, slack = full.Tightest("m")
	require.Equal(t, int64(math.MinInt64), slack)

	// A carried debit never gives memory back.
	budget.Carry(CapacityDebit{Generation: 7, Member: "b", Bytes: -capacityGiB}, CapacityDebit{Generation: 7, Bytes: -capacityGiB})
	name, slack := budget.Tightest("")
	require.Equal(t, "b", name)
	require.Equal(t, 10*capacityGiB, slack)
	require.Equal(t, []CapacityDebit{{Generation: 7, Member: "b"}, {Generation: 7}}, budget.Debits())
}

func TestTargetBudgetCommonAmountIsExact(t *testing.T) {
	// Two huge amounts give the same free memory on every member as on the one located member.
	huge := []CapacityObligation{{ChargeBytes: 1 << 62}, {ChargeBytes: 1 << 62}}
	unresolved := NewTargetBudget(capacitySnapshot(capacityMember("m", 20, 13, capacityT0)), huge)
	_, slack := unresolved.Tightest("")
	require.Equal(t, int64(math.MinInt64)+5*capacityGiB, slack)

	located := NewTargetBudget(capacitySnapshot(capacityMember("m", 20, 13, capacityT0)), []CapacityObligation{{Member: "m", ChargeBytes: 1 << 62}, {Member: "m", ChargeBytes: 1 << 62}})
	_, locatedSlack := located.Tightest("m")
	require.Equal(t, slack, locatedSlack)

	zero := NewTargetBudget(capacitySnapshot(capacityMember("m", 20, 18, capacityT0)), huge)
	_, slack = zero.Tightest("")
	require.Equal(t, int64(math.MinInt64), slack)

	// More than every result can hold saturates.
	full := NewTargetBudget(capacitySnapshot(capacityMember("m", 100, 0, capacityT0)), []CapacityObligation{{ChargeBytes: math.MaxInt64}, {ChargeBytes: math.MaxInt64}, {ChargeBytes: math.MaxInt64}})
	_, slack = full.Tightest("")
	require.Equal(t, int64(math.MinInt64), slack)
}

func TestTargetBudgetMemberNames(t *testing.T) {
	// Option B needs every member: an empty or a repeated name makes the snapshot unavailable.
	for _, members := range [][]MemberCapacity{
		{capacityMember("", 100, 40, capacityT0), capacityMember("b", 20, 8, capacityT0)},
		{capacityMember("a", 100, 40, capacityT0), capacityMember("a", 20, 8, capacityT0)},
	} {
		budget := NewTargetBudget(capacitySnapshot(members...), nil)
		require.Equal(t, `the memory capacity of target "incus01" is unavailable`, budget.Admit(capacityT0, "", capacityGiB))
	}

	// A debit with no member still counts on every member, also when a member has an empty name.
	budget := NewTargetBudget(capacitySnapshot(capacityMember("", 100, 40, capacityT0), capacityMember("b", 20, 8, capacityT0)), nil)
	budget.Reserve("", 5*capacityGiB)
	name, slack := budget.Tightest("")
	require.Equal(t, "b", name)
	require.Equal(t, 5*capacityGiB, slack)
}

func TestCapacityNegativeInputs(t *testing.T) {
	// A negative used figure or credit counts as 0, and a negative charge never gives memory back.
	member := capacityMember("a", 100, 0, capacityT0)
	member.UsedBytes = -10 * capacityGiB
	budget := NewTargetBudget(capacitySnapshot(member), []CapacityObligation{
		{Member: "a", ChargeBytes: -capacityGiB},
		{Member: "a", ChargeBytes: math.MinInt64, SeenBytes: 1},
		{Member: "a", ChargeBytes: capacityGiB, SeenBytes: -capacityGiB},
	})
	_, slack := budget.Tightest("a")
	require.Equal(t, 89*capacityGiB, slack)

	need, replacement := FirstFinalNeed(0, -capacityGiB)
	require.Equal(t, int64(0), need)
	require.True(t, replacement)
}

func TestTargetBudgetTracksTheTightestMember(t *testing.T) {
	// c starts with the least free memory; located debits move the tightest member to a, then to b.
	budget := NewTargetBudget(capacitySnapshot(capacityMember("a", 100, 40, capacityT0), capacityMember("b", 100, 30, capacityT0), capacityMember("c", 100, 60, capacityT0)), nil)
	name, slack := budget.Tightest("")
	require.Equal(t, "c", name)
	require.Equal(t, 30*capacityGiB, slack)

	budget.Reserve("a", 25*capacityGiB)
	name, slack = budget.Tightest("")
	require.Equal(t, "a", name)
	require.Equal(t, 25*capacityGiB, slack)

	budget.Reserve("", 5*capacityGiB)
	budget.Reserve("b", 41*capacityGiB)
	name, slack = budget.Tightest("")
	require.Equal(t, "b", name)
	require.Equal(t, 14*capacityGiB, slack)

	// An unresolved creation must fit on the tightest member; a located one only on its own member.
	require.Empty(t, budget.Admit(capacityT0, "", 14*capacityGiB))
	require.NotEmpty(t, budget.Admit(capacityT0, "", 14*capacityGiB+1))
	require.Empty(t, budget.Admit(capacityT0, "c", 25*capacityGiB))
	require.NotEmpty(t, budget.Admit(capacityT0, "c", 25*capacityGiB+1))

	// A located debit that makes a member equal to the tightest one moves the tightest to the first name.
	tie := NewTargetBudget(capacitySnapshot(capacityMember("a", 100, 40, capacityT0), capacityMember("c", 100, 60, capacityT0), capacityMember("d", 100, 20, capacityT0)), nil)
	tie.Reserve("d", 40*capacityGiB)
	name, _ = tie.Tightest("")
	require.Equal(t, "c", name)
	tie.Reserve("a", 20*capacityGiB)
	name, slack = tie.Tightest("")
	require.Equal(t, "a", name)
	require.Equal(t, 30*capacityGiB, slack)
}

func TestTargetBudgetUnknownCheckEnforces(t *testing.T) {
	// Only the value off admits with no check: an empty or an unknown value enforces.
	for _, check := range []string{"", "bogus", "OFF", CapacityCheckEnforce} {
		snapshot := capacityPair()
		snapshot.Check = check
		budget := NewTargetBudget(snapshot, nil)
		require.True(t, budget.Enforced(), check)
		require.Equal(t, `target "incus01" has insufficient memory (needed 11264 MiB)`, budget.Admit(capacityT0, "", 11*capacityGiB), check)
	}
}
