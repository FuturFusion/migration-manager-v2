package vmware_nbdkit

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/vmware/govmomi/object"

	"github.com/FuturFusion/migration-manager/internal/migratekit/passprogress"
	"github.com/FuturFusion/migration-manager/internal/migratekit/vmware"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// ErrSnapshotRemains blocks another import attempt when recovery cannot confirm removal.
var ErrSnapshotRemains = errors.New("Migration snapshot removal could not be confirmed; it may remain on the source VM")

// ErrCreateOutcomeUnknown leaves the next pre-retry or exit sweep responsible for a late create.
var ErrCreateOutcomeUnknown = errors.New("Outcome of the migration snapshot creation is unknown")

// RecoverOptions describes the pass and any create that might still be running.
type RecoverOptions struct {
	Final     bool
	Uncertain bool
	Task      *object.Task
}

// Recovery reports the time charged to the import and what the last sweep established.
type Recovery struct {
	Elapsed    time.Duration
	Confirmed  bool // The sweep left no matching snapshots.
	Unresolved bool // An uncertain create never appeared.
}

// StartRecovery carries the rollback result without changing the failure or its classification.
type StartRecovery struct {
	Recovery
	err error
}

func (e *StartRecovery) Error() string {
	return e.err.Error()
}

func (e *StartRecovery) Unwrap() error {
	return e.err
}

type recoveryEnv struct {
	vm       string
	name     string
	now      func() time.Time
	wait     func(context.Context, time.Duration)
	sweep    func(context.Context) (int, error)
	waitTask func(context.Context, *object.Task) bool
}

// Simulator tests replace the clock while keeping the real task wait and tree sweep.
var recoveryDefaults = recoveryEnv{
	now: time.Now,
	wait: func(ctx context.Context, delay time.Duration) {
		select {
		case <-ctx.Done():
		case <-time.After(delay):
		}
	},
	waitTask: func(ctx context.Context, task *object.Task) bool {
		info, _ := vmware.WaitTask(ctx, task)
		return vmware.TaskFinished(info)
	},
}

// RecoverSnapshots retries removal of migration snapshots, including late creates.
// The deadline limits when sweeps can start. A running sweep has the same cancellation grace as Stop.
func RecoverSnapshots(ctx context.Context, vm *object.VirtualMachine, name string, opts RecoverOptions) (Recovery, error) {
	env := recoveryDefaults
	env.vm = vm.Reference().Value
	env.name = name
	env.sweep = func(ctx context.Context) (int, error) {
		return vmware.SweepSnapshots(ctx, vm, name)
	}

	return recoverWith(ctx, env, opts)
}

const observeCreate = 55 * time.Second

func nextSweep(slot time.Duration) time.Duration {
	if slot == 0 {
		return 5 * time.Second
	}

	if slot < observeCreate {
		return slot + 10*time.Second
	}

	return slot + 30*time.Second
}

func recoverWith(ctx context.Context, env recoveryEnv, opts RecoverOptions) (Recovery, error) {
	start := env.now()
	passprogress.Enter(ctx, api.WorkerStageVCenterTask)
	limit := 10 * time.Minute
	if opts.Final {
		limit = time.Minute
	}

	cleanup, stop := cleanupContext(ctx)
	defer stop()

	ctx, cancel := context.WithTimeout(cleanup, limit-env.now().Sub(start))
	defer cancel()

	if opts.Task != nil {
		taskCtx, cancelTask := context.WithTimeout(ctx, 10*time.Second)
		if env.waitTask(taskCtx, opts.Task) {
			opts.Uncertain = false
		}

		cancelTask()
	}

	var rec Recovery
	var first, last error
	for slot := time.Duration(0); slot < limit; slot = nextSweep(slot) {
		// Sweep immediately after the task wait. Slow RPCs consume intervening slots.
		delay := slot - env.now().Sub(start)
		if slot > 0 && delay < 0 {
			continue
		}

		if delay > 0 {
			env.wait(ctx, delay)
		}

		if ctx.Err() != nil || env.now().Sub(start) >= limit {
			break
		}

		found, err := env.sweep(cleanup)
		if found > 0 {
			// Even a refused removal establishes that the create arrived.
			opts.Uncertain = false
		}

		rec.Confirmed = err == nil
		if err != nil {
			if first == nil {
				first = err
			} else {
				last = err
			}

			continue
		}

		if !opts.Uncertain || env.now().Sub(start) >= observeCreate {
			break
		}
	}

	rec.Elapsed = env.now().Sub(start)
	if !rec.Confirmed {
		remains := fmt.Errorf("%w: snapshot %q on VM %s after %s", ErrSnapshotRemains, env.name, env.vm, rec.Elapsed.Round(time.Second))
		return rec, errors.Join(first, last, remains)
	}

	if opts.Uncertain {
		rec.Unresolved = true
		return rec, fmt.Errorf("%w: no snapshot %q appeared on VM %s within %s", ErrCreateOutcomeUnknown, env.name, env.vm, observeCreate)
	}

	return rec, nil
}
