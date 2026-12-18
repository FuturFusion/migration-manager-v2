// Package logingate lets the code that logs in to a VMware source ask the migration manager for a permission first,
// and report a login that the source refused (#466).
package logingate

import (
	"context"
)

// Gate decides the logins of one worker command.
type Gate interface {
	// Before asks for the permission of one login. With a nil error the caller logs in once, and calls refused when the
	// source refused that login. With an error the caller must not log in.
	Before(ctx context.Context) (refused func(), err error)

	// Err returns the error that ends the command: a login that the source refused, or a login that was not permitted.
	// It is nil while logins are permitted.
	Err() error
}

type gateKey struct{}

// With returns a context that carries the gate of a command.
func With(ctx context.Context, gate Gate) context.Context {
	return context.WithValue(ctx, gateKey{}, gate)
}

// From returns the gate of ctx, or nil when the command has none: then every login is permitted as before.
func From(ctx context.Context) Gate {
	gate, _ := ctx.Value(gateKey{}).(Gate)
	return gate
}

// Err returns the error of the gate of ctx, or nil.
func Err(ctx context.Context) error {
	gate := From(ctx)
	if gate == nil {
		return nil
	}

	return gate.Err()
}

// HeldError is a login that the worker did not attempt, because the migration manager did not permit it.
type HeldError struct {
	Message string
}

func (e *HeldError) Error() string {
	return e.Message
}

// RefusedError is a login that the VMware source refused.
type RefusedError struct {
	Message string
}

func (e *RefusedError) Error() string {
	return e.Message
}
