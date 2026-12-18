package vmware_nbdkit

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi/object"

	"github.com/FuturFusion/migration-manager/internal/migratekit/passprogress"
	"github.com/FuturFusion/migration-manager/shared/api"
)

type recoveryClock struct {
	elapsed time.Duration
}

func (c *recoveryClock) env() recoveryEnv {
	env := recoveryDefaults
	env.now = func() time.Time { return time.Time{}.Add(c.elapsed) }
	env.wait = func(_ context.Context, delay time.Duration) { c.elapsed += delay }
	return env
}

func TestRecoverySchedule(t *testing.T) {
	for _, tc := range []struct {
		name  string
		final bool
		slots []int
	}{
		{"regular", false, []int{0, 5, 15, 25, 35, 45, 55, 85, 115, 145, 175, 205, 235, 265, 295, 325, 355, 385, 415, 445, 475, 505, 535, 565, 595}},
		{"final", true, []int{0, 5, 15, 25, 35, 45, 55}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := passprogress.New(api.WorkerStageCopy)
			ctx := passprogress.With(t.Context(), p)
			first := errors.New("First refusal")
			last := errors.New("Last refusal")
			var clock recoveryClock
			env := clock.env()
			env.name, env.vm = "migration", "vm-7"
			calls := 0
			env.sweep = func(ctx context.Context) (int, error) {
				require.NoError(t, ctx.Err())
				require.Equal(t, passprogress.Snapshot{Stage: api.WorkerStageVCenterTask, Sequence: 1}, p.Snapshot())
				require.Less(t, calls, len(tc.slots))
				require.Equal(t, time.Duration(tc.slots[calls])*time.Second, clock.elapsed)
				calls++
				switch calls {
				case 1:
					return 1, first
				case len(tc.slots):
					return 1, last
				default:
					return 1, errors.New("Still refused")
				}
			}

			rec, err := recoverWith(ctx, env, RecoverOptions{Final: tc.final})
			end := time.Duration(tc.slots[len(tc.slots)-1]) * time.Second
			require.Equal(t, len(tc.slots), calls)
			require.Equal(t, end, clock.elapsed)
			require.Equal(t, Recovery{Elapsed: end}, rec)
			require.ErrorIs(t, err, first)
			require.ErrorIs(t, err, last)
			require.ErrorIs(t, err, ErrSnapshotRemains)
			require.ErrorContains(t, err, `Migration snapshot removal could not be confirmed; it may remain on the source VM: snapshot "migration" on VM vm-7 after `+end.String())
			require.Equal(t, uint64(1), p.Snapshot().Sequence)
		})
	}
}

func TestRecoveryObservation(t *testing.T) {
	readErr := errors.New("Tree read failed")
	for _, tc := range []struct {
		name    string
		foundAt time.Duration
		found   int
		readErr error
		calls   int
		want    Recovery
	}{
		{"late snapshot", 15 * time.Second, 1, nil, 3, Recovery{Elapsed: 15 * time.Second, Confirmed: true}},
		{"two snapshots", 0, 2, nil, 1, Recovery{Confirmed: true}},
		{"empty tree", 0, 0, nil, 7, Recovery{Elapsed: 55 * time.Second, Confirmed: true, Unresolved: true}},
		{"last read failed", 0, 0, readErr, 7, Recovery{Elapsed: 55 * time.Second}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var clock recoveryClock
			env := clock.env()
			env.vm = "vm-7"
			calls := 0
			env.sweep = func(context.Context) (int, error) {
				calls++
				if tc.found > 0 && clock.elapsed == tc.foundAt {
					return tc.found, nil
				}

				if clock.elapsed == 55*time.Second {
					return 0, tc.readErr
				}

				return 0, nil
			}

			rec, err := recoverWith(t.Context(), env, RecoverOptions{Uncertain: true, Final: tc.readErr != nil})
			require.Equal(t, tc.calls, calls)
			require.Equal(t, tc.want, rec)
			switch {
			case tc.readErr != nil:
				require.ErrorIs(t, err, readErr)
				require.ErrorIs(t, err, ErrSnapshotRemains)
				require.NotErrorIs(t, err, ErrCreateOutcomeUnknown)
			case tc.want.Unresolved:
				require.ErrorIs(t, err, ErrCreateOutcomeUnknown)
				require.ErrorContains(t, err, "vm-7")
				require.NotErrorIs(t, err, ErrSnapshotRemains)
			default:
				require.NoError(t, err)
			}
		})
	}
}

func TestRecoverySlowRemoval(t *testing.T) {
	var clock recoveryClock
	env := clock.env()
	calls := 0
	env.sweep = func(context.Context) (int, error) {
		calls++
		if calls == 1 {
			clock.elapsed += 42 * time.Second
			return 1, errors.New("Removal refused")
		}

		// The snapshot disappeared before the next scheduled read.
		return 0, nil
	}

	rec, err := recoverWith(t.Context(), env, RecoverOptions{Final: true, Uncertain: true})
	require.NoError(t, err)
	require.Equal(t, 2, calls)
	require.Equal(t, Recovery{Elapsed: 45 * time.Second, Confirmed: true}, rec)
}

func TestRecoveryTask(t *testing.T) {
	for _, finished := range []bool{true, false} {
		synctest.Test(t, func(t *testing.T) {
			task := &object.Task{}
			env := recoveryDefaults
			waits, sweeps := 0, 0
			env.waitTask = func(ctx context.Context, got *object.Task) bool {
				waits++
				require.Same(t, task, got)
				deadline, ok := ctx.Deadline()
				require.True(t, ok)
				require.Equal(t, 10*time.Second, time.Until(deadline))
				if !finished {
					<-ctx.Done()
				}

				return finished
			}

			env.sweep = func(ctx context.Context) (int, error) {
				require.NoError(t, ctx.Err())
				require.Equal(t, 1, waits)
				_, ok := ctx.Deadline()
				require.False(t, ok)
				sweeps++
				return 0, nil
			}

			rec, err := recoverWith(t.Context(), env, RecoverOptions{Final: true, Uncertain: true, Task: task})
			require.Equal(t, 1, waits)
			if finished {
				require.NoError(t, err)
				require.Equal(t, 1, sweeps)
				require.Equal(t, Recovery{Confirmed: true}, rec)
				return
			}

			require.ErrorIs(t, err, ErrCreateOutcomeUnknown)
			require.Equal(t, 6, sweeps)
			require.Equal(t, Recovery{Elapsed: 55 * time.Second, Confirmed: true, Unresolved: true}, rec)
		})
	}
}

func TestRecoveryDeadline(t *testing.T) {
	failed := errors.New("Removal failed")
	for _, tc := range []struct {
		name   string
		final  bool
		cancel bool
		limit  time.Duration
		result error
	}{
		{"regular", false, false, 10 * time.Minute, nil},
		{"final", true, false, time.Minute, nil},
		{"late failure", true, false, time.Minute, failed},
		{"cancel grace", false, true, 10 * time.Minute, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if tc.cancel {
					cancel()
				}

				start := time.Now()
				env := recoveryDefaults
				env.wait = func(ctx context.Context, delay time.Duration) {
					deadline, ok := ctx.Deadline()
					require.True(t, ok)
					require.Equal(t, tc.limit, deadline.Sub(start))
					recoveryDefaults.wait(ctx, delay)
				}

				calls := 0
				env.sweep = func(ctx context.Context) (int, error) {
					require.NoError(t, ctx.Err())
					calls++
					if calls == 1 {
						return 1, errors.New("Removal refused")
					}

					// The second sweep starts at 5s and runs past the deadline unless cancelled.
					select {
					case <-ctx.Done():
						return 1, ctx.Err()
					case <-time.After(tc.limit):
						return 1, tc.result
					}
				}

				rec, err := recoverWith(ctx, env, RecoverOptions{Final: tc.final})
				require.Equal(t, 2, calls)
				elapsed := tc.limit + 5*time.Second
				cause := tc.result
				if tc.cancel {
					elapsed = time.Minute
					cause = context.Canceled
				}

				require.Equal(t, Recovery{Elapsed: elapsed, Confirmed: cause == nil}, rec)
				if cause == nil {
					require.NoError(t, err)
					return
				}

				require.ErrorIs(t, err, cause)
				require.ErrorIs(t, err, ErrSnapshotRemains)
			})
		})
	}
}
