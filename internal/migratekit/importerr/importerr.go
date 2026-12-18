package importerr

import (
	"fmt"
	"strings"
)

// Class rates what a retry can do for a failed import attempt; the higher class wins.
type Class int

const (
	// Unknown has no rule; it is retried like Transient.
	Unknown Class = iota
	// Transient can pass; a retry can succeed.
	Transient
	// Capacity is a confirmed capacity refusal of the host.
	Capacity
	// Terminal cannot succeed; no new cycle starts.
	Terminal
)

func (c Class) String() string {
	switch c {
	case Transient:
		return "transient"
	case Capacity:
		return "capacity"
	case Terminal:
		return "terminal"
	default:
		return "unknown"
	}
}

// Stage names the step of an import attempt that failed.
type Stage string

const (
	// StagePlan is the disk plan.
	StagePlan Stage = "plan"
	// StageStart is the start of an nbdkit server; its failure is no disk open.
	StageStart Stage = "start"
	// StageDisk is the job of one disk; it carries the diagnosis of that disk.
	StageDisk Stage = "disk"
	// StageConnect is the first connection of the incremental copy or the full copy probe to its server.
	StageConnect Stage = "connect"
	// StageCopy is a full copy; its failing side is not known.
	StageCopy Stage = "copy"
	// StageRead is a read of the source disk.
	StageRead Stage = "source_read"
	// StageTarget is the target disk.
	StageTarget Stage = "target"
)

// Diagnosis is what the stderr of one nbdkit server told about its disk in one attempt.
type Diagnosis struct {
	Provider  string
	PID       int
	Operation string
	Code      int
	Class     Class
	// Text is the sentence of a matched OpenVDDK line; Line is the raw line, for the log only.
	Text string
	Line string
	// Opened reports that the server opened the disk.
	Opened   bool
	Complete bool
	// Exit is the exit status of a server that ended by itself.
	Exit string
}

// Error marks a failure of an import attempt with its stage, its class and, for a disk, its diagnosis.
type Error struct {
	Stage     Stage
	Class     Class
	Disk      string
	Diagnosis *Diagnosis
	Err       error
}

func (e *Error) Error() string {
	text := e.Err.Error()
	d := e.Diagnosis
	if d == nil || (d.Operation == "" && d.Exit == "") {
		return text
	}

	parts := []string{d.Provider, fmt.Sprintf("nbdkit pid %d", d.PID)}
	if d.Operation != "" {
		parts = append(parts, d.Operation)
	}

	if d.Code != 0 {
		parts = append(parts, fmt.Sprintf("code %d", d.Code))
	}

	parts = append(parts, "class "+d.Class.String())
	if d.Exit != "" {
		parts = append(parts, "nbdkit ended by itself: "+d.Exit)
	}

	note := strings.Join(parts, ", ")
	if d.Text != "" {
		note += ": " + d.Text
	}

	return text + " [" + note + "]"
}

func (e *Error) Unwrap() error {
	return e.Err
}

// class is the class of this mark; a start failure is no disk open, so its diagnosis does not rate it.
func (e *Error) class() Class {
	if e.Diagnosis == nil || e.Stage == StageStart {
		return e.Class
	}

	return max(e.Class, e.Diagnosis.Class)
}

// Mark wraps err with a stage and a class; nil stays nil.
func Mark(stage Stage, class Class, err error) error {
	if err == nil {
		return nil
	}

	return &Error{Stage: stage, Class: class, Err: err}
}

// walk calls visit for every mark in the tree of err, through wraps and joins.
func walk(err error, visit func(*Error)) {
	for err != nil {
		marked, ok := err.(*Error)
		if ok && marked != nil {
			visit(marked)
		}

		switch wrapped := err.(type) {
		case interface{ Unwrap() []error }:
			for _, inner := range wrapped.Unwrap() {
				walk(inner, visit)
			}

			return
		case interface{ Unwrap() error }:
			err = wrapped.Unwrap()
		default:
			return
		}
	}
}

// Classify returns the highest class in the tree of err.
func Classify(err error) Class {
	class := Unknown
	walk(err, func(e *Error) {
		class = max(class, e.class())
	})

	return class
}

// OpenFailure reports a disk copy that failed with no known cause before its server opened the disk.
func OpenFailure(err error) bool {
	found := false
	walk(err, func(e *Error) {
		if e.Stage != StageDisk || e.Diagnosis == nil || e.Diagnosis.Opened || e.Diagnosis.Code != 0 || Classify(e) != Unknown {
			return
		}

		walk(e.Err, func(inner *Error) {
			found = found || inner.Stage == StageCopy || inner.Stage == StageConnect
		})
	})

	return found
}

// Fill sets the diagnosis of every disk error in err that has none; diagnose returns nil for a disk it does not know.
func Fill(err error, diagnose func(disk string) *Diagnosis) {
	walk(err, func(e *Error) {
		if e.Disk != "" && e.Diagnosis == nil {
			e.Diagnosis = diagnose(e.Disk)
		}
	})
}

// Disk returns the first disk error in the tree of err, or nil.
func Disk(err error) *Error {
	var first *Error
	walk(err, func(e *Error) {
		if first == nil && e.Disk != "" {
			first = e
		}
	})

	return first
}
