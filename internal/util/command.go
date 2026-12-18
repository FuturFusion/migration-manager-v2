package util

import (
	"context"
	"errors"
	"time"

	"github.com/lxc/incus/v7/shared/subprocess"
)

// ProbeTimeout bounds one metadata lookup so a stalled device cannot block discovery indefinitely.
const ProbeTimeout = 30 * time.Second

// RunProbe preserves cancellation even when the probe reports only a process exit error.
func RunProbe(ctx context.Context, timeout time.Duration, name string, args ...string) (string, error) {
	opCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	out, err := subprocess.RunCommandContext(opCtx, name, args...)
	ctxErr := opCtx.Err()
	if ctxErr != nil {
		cause := context.Cause(opCtx)
		if cause != ctxErr {
			ctxErr = errors.Join(ctxErr, cause)
		}

		err = errors.Join(err, ctxErr)
	}

	return out, err
}
