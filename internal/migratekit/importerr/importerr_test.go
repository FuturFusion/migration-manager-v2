package importerr

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestClassify(t *testing.T) {
	plain := errors.New("plain")
	cleanup := errors.New("cleanup failed")
	transient := Mark(StageRead, Transient, plain)
	terminal := Mark(StageTarget, Terminal, plain)
	capacity := &Error{Stage: StageDisk, Disk: "a", Diagnosis: &Diagnosis{Class: Capacity}, Err: plain}

	tests := []struct {
		name string
		err  error
		want Class
	}{
		{"nil", nil, Unknown},
		{"plain", plain, Unknown},
		{"unknown mark", Mark(StageCopy, Unknown, plain), Unknown},
		{"transient", transient, Transient},
		{"terminal behind a wrap", fmt.Errorf("Plan failed: %w", terminal), Terminal},
		{"terminal joined with a cleanup error", errors.Join(terminal, cleanup), Terminal},
		{"cleanup error joined with terminal", errors.Join(cleanup, terminal), Terminal},
		{"transient then terminal", errors.Join(transient, terminal), Terminal},
		{"terminal then transient", errors.Join(terminal, transient), Terminal},
		{"transient then capacity", errors.Join(transient, capacity), Capacity},
		{"capacity then transient", errors.Join(capacity, transient), Capacity},
		{"capacity then terminal", errors.Join(capacity, terminal), Terminal},
		{"terminal then capacity", errors.Join(terminal, capacity), Terminal},
		{"plain then transient", errors.Join(plain, transient), Transient},
		{"diagnosis raises the mark", capacity, Capacity},
		{"mark above its diagnosis", &Error{Stage: StageDisk, Class: Terminal, Diagnosis: &Diagnosis{Class: Transient}, Err: plain}, Terminal},
		{"diagnosis of a start failure does not rate", &Error{Stage: StageStart, Diagnosis: &Diagnosis{Class: Terminal}, Err: plain}, Unknown},
		{"mark inside a mark", &Error{Stage: StageDisk, Disk: "a", Err: fmt.Errorf("Copy failed: %w", transient)}, Transient},
		{"join inside a wrap inside a join", errors.Join(cleanup, fmt.Errorf("Cycle failed: %w", errors.Join(transient, terminal))), Terminal},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, Classify(tc.err))
		})
	}

	require.NoError(t, Mark(StageRead, Transient, nil))
	require.ErrorIs(t, errors.Join(cleanup, fmt.Errorf("Plan failed: %w", terminal)), plain)
}

func TestErrorText(t *testing.T) {
	inner := errors.New(`Failed full copy of disk "[ds] a.vmdk"`)
	e := &Error{Stage: StageDisk, Disk: "[ds] a.vmdk", Err: inner}
	require.EqualError(t, e, inner.Error())
	require.ErrorIs(t, e, inner)

	// A diagnosis with no finding and no exit adds nothing to the text.
	e.Diagnosis = &Diagnosis{Provider: "openvddk", PID: 4711}
	require.EqualError(t, e, inner.Error())

	e.Diagnosis = &Diagnosis{Provider: "openvddk", PID: 4711, Operation: "read", Code: 14009, Class: Transient, Text: "VixDiskLib: read failed", Line: "raw line"}
	require.EqualError(t, e, inner.Error()+" [openvddk, nbdkit pid 4711, read, code 14009, class transient: VixDiskLib: read failed]")

	// The VMware library gives no code and no sentence; the raw line stays out of the text.
	e.Diagnosis = &Diagnosis{Provider: "vmware", PID: 12, Operation: "open", Line: "raw line"}
	require.EqualError(t, e, inner.Error()+" [vmware, nbdkit pid 12, open, class unknown]")
	require.False(t, strings.Contains(e.Error(), "raw line"))

	e.Diagnosis = &Diagnosis{Provider: "vmware", PID: 12, Exit: "signal: broken pipe"}
	require.EqualError(t, e, inner.Error()+" [vmware, nbdkit pid 12, class unknown, nbdkit ended by itself: signal: broken pipe]")

	for class, name := range map[Class]string{Unknown: "unknown", Transient: "transient", Capacity: "capacity", Terminal: "terminal"} {
		require.Equal(t, name, class.String())
	}
}

func TestOpenFailure(t *testing.T) {
	plain := errors.New("plain")
	disk := func(d *Diagnosis, inner error) error {
		return fmt.Errorf("Cycle failed: %w", errors.Join(&Error{Stage: StageDisk, Disk: "a", Diagnosis: d, Err: fmt.Errorf("Copy failed: %w", inner)}, errors.New("cleanup failed")))
	}

	fullCopy := Mark(StageCopy, Unknown, plain)
	connect := Mark(StageConnect, Unknown, plain)
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{"full copy, disk not opened", disk(&Diagnosis{}, fullCopy), true},
		{"delta connect, disk not opened", disk(&Diagnosis{}, connect), true},
		{"operation known, no cause", disk(&Diagnosis{Operation: "open"}, fullCopy), true},
		{"disk opened", disk(&Diagnosis{Opened: true}, fullCopy), false},
		{"no diagnosis yet", disk(nil, fullCopy), false},
		{"transient cause", disk(&Diagnosis{Class: Transient}, fullCopy), false},
		{"a code is a known cause", disk(&Diagnosis{Operation: "read", Code: 7}, fullCopy), false},
		{"terminal cause", disk(&Diagnosis{Class: Terminal}, connect), false},
		{"failure before the copy", disk(&Diagnosis{}, plain), false},
		{"target failure", disk(&Diagnosis{}, Mark(StageTarget, Unknown, plain)), false},
		{"start failure", &Error{Stage: StageStart, Disk: "a", Diagnosis: &Diagnosis{}, Err: fullCopy}, false},
		{"plain", plain, false},
		{"nil", nil, false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, OpenFailure(tc.err))
		})
	}
}

func TestFill(t *testing.T) {
	a := &Error{Stage: StageDisk, Disk: "a", Err: errors.New("a failed")}
	b := &Error{Stage: StageDisk, Disk: "b", Err: errors.New("b failed")}
	kept := &Diagnosis{PID: 1}
	c := &Error{Stage: StageDisk, Disk: "c", Diagnosis: kept, Err: errors.New("c failed")}
	plan := Mark(StagePlan, Terminal, errors.New("plan failed"))
	err := errors.Join(errors.New("cleanup failed"), fmt.Errorf("Cycle failed: %w", errors.Join(plan, b, a, c)))

	var asked []string
	Fill(err, func(disk string) *Diagnosis {
		asked = append(asked, disk)
		if disk == "a" {
			return nil
		}

		return &Diagnosis{PID: 2, Class: Capacity}
	})

	// Only a disk error with no diagnosis asks for one, by its own disk.
	require.Equal(t, []string{"b", "a"}, asked)
	require.Nil(t, a.Diagnosis)
	require.Equal(t, &Diagnosis{PID: 2, Class: Capacity}, b.Diagnosis)
	require.Same(t, kept, c.Diagnosis)
	require.Same(t, b, Disk(err))
	require.Nil(t, Disk(plan))
	require.Nil(t, Disk(nil))
}
