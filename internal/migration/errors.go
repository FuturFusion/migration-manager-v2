package migration

import (
	"errors"
	"fmt"
)

var (
	ErrNotFound              = errors.New("Not found")
	ErrConstraintViolation   = errors.New("Constraint violation")
	ErrOperationNotPermitted = errors.New("Operation not permitted")

	// ErrWorkerEntryFailed is returned when a worker polls a queue entry in ERROR.
	ErrWorkerEntryFailed = fmt.Errorf("The queue entry of this worker has failed: %w", ErrOperationNotPermitted)

	// ErrEntryBusy means that another operation owns the instance or its queue entry for now; the caller can try again.
	ErrEntryBusy = errors.New("Entry busy")

	// ErrIncludeExpressionEvaluation marks a compiled expression that failed to produce a boolean.
	ErrIncludeExpressionEvaluation = errors.New("Include expression evaluation failed")

	// ErrConstraintEvaluation marks a window refusal caused by a constraint evaluation failure.
	ErrConstraintEvaluation = errors.New("Constraint evaluation failed")
)

type includeExpressionEvaluationError struct {
	error
	nonBoolean bool
}

func (includeExpressionEvaluationError) Unwrap() error {
	return ErrIncludeExpressionEvaluation
}

type ErrValidation string

func NewValidationErrf(format string, a ...any) error {
	return ErrValidation(fmt.Sprintf(format, a...))
}

func (e ErrValidation) Error() string {
	return string(e)
}

// ErrDisabled is returned when an instance is disabled.
type ErrDisabled struct {
	err    error
	reason DisabledReason
}

// Error implements error.Error.
func (e ErrDisabled) Error() string {
	return e.err.Error()
}

// Unwrap returns the wrapped error, so errors.Is and errors.As can inspect it.
func (e ErrDisabled) Unwrap() error {
	return e.err
}

// Reason returns the underlying reason for the error.
func (e ErrDisabled) Reason() DisabledReason {
	return e.reason
}

// NewDisabledErrf creates a new error using the specified reason and format.
func NewDisabledErrf(reason DisabledReason, format string, a ...any) error {
	return ErrDisabled{
		err:    fmt.Errorf(format, a...),
		reason: reason,
	}
}

// DisabledReason is the reason behind the error for a disabled instance.
type DisabledReason string

const (
	DISABLEDREASON_MANUALLY_DISABLED             DisabledReason = "Manually disabled"
	DISABLEDREASON_INVALID_HOSTNAME              DisabledReason = "Invalid hostname"
	DISABLEDREASON_UNKNOWN_OS                    DisabledReason = "Unknown OS"
	DISABLEDREASON_UNKNOWN_ARCHITECTURE          DisabledReason = "Unknown architecture"
	DISABLEDREASON_UNKNOWN_IP_ADDRESS            DisabledReason = "Unknown IP address"
	DISABLEDREASON_VERIFYING_BACKGROUND_IMPORT   DisabledReason = "Verifying background import"
	DISABLEDREASON_UNSUPPORTED_BACKGROUND_IMPORT DisabledReason = "Unsupported background import"
	DISABLEDREASON_UNSUPPORTED_DISK_SNAPSHOT     DisabledReason = "Unsupported disk snapshot"
	DISABLEDREASON_EXISTING_SNAPSHOTS            DisabledReason = "Existing snapshots"
)
