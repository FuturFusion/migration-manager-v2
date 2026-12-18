//go:build cgo && linux

package source

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/url"
	"time"

	"github.com/google/uuid"
	"github.com/vmware/govmomi"
	"github.com/vmware/govmomi/vim25/types"

	"github.com/FuturFusion/migration-manager/internal"
	"github.com/FuturFusion/migration-manager/internal/migratekit/importerr"
	"github.com/FuturFusion/migration-manager/internal/migratekit/logingate"
	"github.com/FuturFusion/migration-manager/internal/migratekit/nbdkit"
	"github.com/FuturFusion/migration-manager/internal/migratekit/target"
	"github.com/FuturFusion/migration-manager/internal/migratekit/vmware"
	"github.com/FuturFusion/migration-manager/internal/migratekit/vmware_nbdkit"
	"github.com/FuturFusion/migration-manager/internal/stagelog"
	"github.com/FuturFusion/migration-manager/shared/api"
)

type InternalVMwareSourceSpecific struct {
	api.VMwareProperties `yaml:",inline"`

	govmomiClient *govmomi.Client
	vddkConfig    *vmware_nbdkit.VddkConfig
}

func (s *InternalVMwareSource) ImportDisks(ctx context.Context, instUUID uuid.UUID, library nbdkit.DiskLibrary, disks []api.InstancePropertiesDisk, statusCallback func(string, bool)) error {
	cfg, err := s.importVDDKConfig(library)
	if err != nil {
		return err
	}

	vm, err := s.resolveVMByInstanceUUID(ctx, instUUID)
	if err != nil {
		return err
	}

	validator := func(srcDisks []*types.VirtualDisk) error {
		return validateSourceDisks(disks, srcDisks)
	}

	// A failed attempt can leave its migration snapshot behind, even on the last attempt.
	clean := func(ctx context.Context) error {
		_, err := vmware_nbdkit.RecoverSnapshots(ctx, vm, internal.IncusSnapshotName, vmware_nbdkit.RecoverOptions{Final: target.FinalImport(ctx)})
		return err
	}

	attempt := func(ctx context.Context) error {
		servers := vmware_nbdkit.NewNbdkitServers(cfg, vm, library, statusCallback)
		span := stagelog.Begin(ctx, stagelog.Attempt)
		err := servers.MigrationCycle(ctx, validator, false)
		span.End(err)
		return err
	}

	// Occasionally connecting to VMware via nbdkit is flaky, so retry a couple of times before returning an error.
	env := retryEnv{now: time.Now, jitter: retryJitter, wait: retryWait}
	return retryImport(ctx, importPolicy(ctx), env, clean, attempt)
}

// importAttempts is the number of import cycles before the import fails.
const importAttempts = 5

// retryPolicy bounds the retries of one import; its waits are nominal, before the jitter.
type retryPolicy struct {
	attempts         int
	base             time.Duration
	ceiling          time.Duration
	capacityAttempts int
	capacityBase     time.Duration
	capacityCeiling  time.Duration
	openAttempts     int
	budget           time.Duration
}

// policyFor returns the retry policy; a final import gets a short one, because its source is powered off.
func policyFor(final bool) retryPolicy {
	if final {
		return retryPolicy{
			attempts:         3,
			base:             5 * time.Second,
			ceiling:          10 * time.Second,
			capacityAttempts: 2,
			capacityBase:     30 * time.Second,
			capacityCeiling:  30 * time.Second,
			openAttempts:     2,
			budget:           time.Minute,
		}
	}

	return retryPolicy{
		attempts:         importAttempts,
		base:             15 * time.Second,
		ceiling:          2 * time.Minute,
		capacityAttempts: 3,
		capacityBase:     2 * time.Minute,
		capacityCeiling:  4 * time.Minute,
		openAttempts:     2,
		budget:           10 * time.Minute,
	}
}

// importPolicy returns the retry policy of the pass that ctx belongs to.
func importPolicy(ctx context.Context) retryPolicy {
	return policyFor(target.FinalImport(ctx))
}

// delay returns the nominal wait after a failure: it doubles with each failure of its schedule, up to the ceiling.
func (p retryPolicy) delay(class importerr.Class, failures int, capacityFailures int) time.Duration {
	wait, ceiling, count := p.base, p.ceiling, failures
	if class == importerr.Capacity {
		wait, ceiling, count = p.capacityBase, p.capacityCeiling, capacityFailures
	}

	for range count - 1 {
		wait = min(wait*2, ceiling)
	}

	return min(wait, ceiling)
}

// retryEnv is what the retry loop takes from outside; tests replace it.
type retryEnv struct {
	now    func() time.Time
	jitter func() float64
	wait   func(context.Context, time.Duration) error
}

// retryJitter returns a factor from 0.75 to 1, so that the workers of one host do not retry in the same second.
func retryJitter() float64 {
	return 0.75 + 0.25*rand.Float64()
}

// classifyImport returns the class of a failed attempt; a refused cursor publish and the policy errors are terminal.
func classifyImport(err error, publishErr error) importerr.Class {
	if publishErr != nil || !retryable(err) {
		return importerr.Terminal
	}

	return importerr.Classify(err)
}

// failureAttrs describes a failed attempt for the log, with the diagnosis of its disk; the raw library line stays here.
func failureAttrs(attemptNumber int, class importerr.Class, err error) []slog.Attr {
	attrs := []slog.Attr{slog.Int("attempt", attemptNumber), slog.String("class", class.String()), slog.Any("error", err)}
	failed := importerr.Disk(err)
	if failed == nil {
		return attrs
	}

	attrs = append(attrs, slog.String("disk", failed.Disk), slog.String("stage", string(failed.Stage)))
	d := failed.Diagnosis
	if d == nil {
		return attrs
	}

	return append(attrs,
		slog.String("library", d.Provider),
		slog.Int("nbdkit_pid", d.PID),
		slog.String("operation", d.Operation),
		slog.Int("code", d.Code),
		slog.Bool("opened", d.Opened),
		slog.Bool("stderr_complete", d.Complete),
		slog.String("nbdkit_exit", d.Exit),
		slog.String("line", d.Line),
	)
}

// retryImport runs attempt until it succeeds, its class permits no retry, or the attempts or the recovery budget are used up.
func retryImport(ctx context.Context, p retryPolicy, env retryEnv, clean func(context.Context) error, attempt func(context.Context) error) error {
	var err error
	var spent time.Duration
	capacityFailures, openFailures := 0, 0

	// A confirmed rollback satisfies an exit, but every retry still gets a fresh sweep.
	var pending bool
	finish := func() error {
		// Do not start a new cleanup grace period after cancellation.
		if pending && ctx.Err() == nil {
			cleanErr := clean(ctx)
			if cleanErr != nil {
				return errors.Join(err, cleanErr)
			}
		}

		return err
	}

	// Charge only recovery and waits to the retry budget.
	timedClean := func() error {
		start := env.now()
		cleanErr := clean(ctx)
		spent += env.now().Sub(start)
		return cleanErr
	}

	// pause waits and charges the longer of the planned and the measured wait.
	pause := func(attemptCtx context.Context, wait time.Duration) error {
		start := env.now()
		waitErr := env.wait(attemptCtx, wait)
		spent += max(wait, env.now().Sub(start))
		return waitErr
	}

	// nextWait returns the jittered wait after a failure and whether the budget still holds it.
	nextWait := func(class importerr.Class, failures int) (time.Duration, bool) {
		wait := time.Duration(float64(p.delay(class, failures, capacityFailures)) * env.jitter())
		return wait, spent+wait <= p.budget
	}

	for i := range p.attempts {
		// A cancelled worker starts no attempt.
		if ctx.Err() != nil {
			return errors.Join(finish(), context.Cause(ctx))
		}

		if i > 0 {
			cleanErr := timedClean()
			if cleanErr != nil {
				return errors.Join(err, cleanErr)
			}

			// The removal can take long: check the worker and the budget again before the next attempt.
			if ctx.Err() != nil {
				return errors.Join(err, context.Cause(ctx))
			}

			if spent > p.budget {
				slog.Error("Recovery budget of the disk import is used up", slog.Int("attempt", i), slog.Duration("spent", spent))
				return err
			}
		}

		gateErr := logingate.Err(ctx)
		if gateErr != nil {
			err = gateErr
			return finish()
		}

		attemptCtx := stagelog.With(ctx, slog.Int("attempt", i+1))
		err = attempt(attemptCtx)
		gateErr = logingate.Err(ctx)
		if gateErr != nil {
			err = errors.Join(gateErr, err)
		}

		publishErr := target.CursorError(ctx)
		if publishErr != nil && !errors.Is(err, publishErr) {
			err = errors.Join(err, publishErr)
		}

		if err == nil {
			return nil
		}

		pending = true
		var rec *vmware_nbdkit.StartRecovery
		if errors.As(err, &rec) {
			spent += rec.Elapsed
			pending = !rec.Confirmed || rec.Unresolved
		}

		class := classifyImport(err, publishErr)
		if class == importerr.Capacity {
			capacityFailures++
		}

		// A disk that the library did not open, with no known cause, gets one more attempt in this import.
		if importerr.OpenFailure(err) {
			openFailures++
			if openFailures >= p.openAttempts {
				class = importerr.Terminal
			}
		}

		// A refused or a withheld login of any disk ends the import: no attempt logs in again (#466).
		if logingate.Err(ctx) != nil {
			class = importerr.Terminal
		}

		slog.LogAttrs(ctx, slog.LevelError, "Disk import attempt failed", failureAttrs(i+1, class, err)...)

		// A migration snapshot that a recovery could not remove ends the import: a new attempt would add one.
		if errors.Is(err, vmware_nbdkit.ErrSnapshotRemains) {
			return err
		}

		if class == importerr.Terminal {
			return finish()
		}

		// The last attempt has no wait, and a host that keeps refusing for capacity gets no further session.
		if i == p.attempts-1 || (class == importerr.Capacity && capacityFailures >= p.capacityAttempts) {
			return finish()
		}

		// A cancelled worker stops retrying.
		if ctx.Err() != nil {
			return finish()
		}

		wait, inBudget := nextWait(class, i+1)
		if !inBudget {
			slog.Error("Recovery budget of the disk import is used up", slog.Int("attempt", i+1), slog.Duration("spent", spent))
			return finish()
		}

		waitErr := pause(attemptCtx, wait)
		if waitErr != nil {
			return finish()
		}
	}

	return finish()
}

// retryWait waits before the next import attempt; it returns an error when the worker is cancelled.
func retryWait(ctx context.Context, wait time.Duration) error {
	slog.Info("Waiting before the next disk import attempt", slog.Duration("wait", wait))
	span := stagelog.Begin(ctx, stagelog.RetryWait)
	timer := time.NewTimer(wait)
	select {
	case <-ctx.Done():
		timer.Stop()
		span.End(ctx.Err())
		return ctx.Err()
	case <-timer.C:
	}

	span.End(nil)
	return nil
}

// diskValidationError marks source disks that do not match the queued instance: this import cannot succeed.
type diskValidationError struct {
	err error
}

func (e diskValidationError) Error() string {
	return e.err.Error()
}

func (e diskValidationError) Unwrap() error {
	return e.err
}

// validateSourceDisks checks the disks of the migration snapshot against the queued disks.
func validateSourceDisks(expected []api.InstancePropertiesDisk, srcDisks []*types.VirtualDisk) error {
	err := checkSourceDisks(expected, srcDisks)
	if err != nil {
		return diskValidationError{err: err}
	}

	return nil
}

func checkSourceDisks(expected []api.InstancePropertiesDisk, srcDisks []*types.VirtualDisk) error {
	if len(srcDisks) != len(expected) {
		return fmt.Errorf("Disk count changed, expected %d, found %d", len(expected), len(srcDisks))
	}

	diskMap := make(map[string]api.InstancePropertiesDisk, len(expected))
	for _, d := range expected {
		diskMap[d.Name] = d
	}

	for _, srcDisk := range srcDisks {
		diskName, _, err := vmware.IsSupportedDisk(srcDisk)
		if err != nil {
			return err
		}

		disk, ok := diskMap[diskName]
		if !ok {
			return fmt.Errorf("Unknown disk %q", diskName)
		}

		if disk.Capacity != srcDisk.CapacityInBytes {
			return fmt.Errorf("Disk capacity changed, expected %d, found %d", disk.Capacity, srcDisk.CapacityInBytes)
		}
	}

	return nil
}

// importVDDKConfig returns a copy of the VDDK config with the disk policy resolved for the queued disk library, which
// can differ from the source's current one.
func (s *InternalVMwareSource) importVDDKConfig(library nbdkit.DiskLibrary) (*vmware_nbdkit.VddkConfig, error) {
	policy, err := s.DiskPolicy(library.Provider)
	if err != nil {
		return nil, fmt.Errorf("Invalid VMware disk policy for queued library %q: %w", library.Provider, err)
	}

	if s.vddkConfig == nil {
		return nil, errors.New("Source is not connected")
	}

	cfg := *s.vddkConfig
	cfg.Policy = policy
	return &cfg, nil
}

// retryable reports whether policy permits another attempt for this queued import.
func retryable(err error) bool {
	return !errors.Is(err, nbdkit.ErrLibraryIdentity) && !errors.Is(err, nbdkit.ErrTransportPolicy) && !errors.As(err, new(diskValidationError)) && !errors.As(err, new(*target.FinalFullCopyError))
}

func (s *InternalVMwareSource) setVDDKConfig(endpointURL *url.URL, thumbprint string) {
	s.vddkConfig = &vmware_nbdkit.VddkConfig{
		Debug:       false,
		Endpoint:    endpointURL,
		Thumbprint:  thumbprint,
		Compression: nbdkit.CompressionMethod("none"),
	}
}

func (s *InternalVMwareSource) unsetVDDKConfig() {
	s.vddkConfig = nil
}
