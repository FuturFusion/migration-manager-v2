//go:build cgo && linux

package source

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi/vim25"
	"github.com/vmware/govmomi/vim25/soap"
	"github.com/vmware/govmomi/vim25/types"

	"github.com/FuturFusion/migration-manager/internal/migratekit/importerr"
	"github.com/FuturFusion/migration-manager/internal/migratekit/logingate"
	"github.com/FuturFusion/migration-manager/internal/migratekit/nbdkit"
	"github.com/FuturFusion/migration-manager/internal/migratekit/rangecopy"
	"github.com/FuturFusion/migration-manager/internal/migratekit/target"
	"github.com/FuturFusion/migration-manager/internal/migratekit/vmware"
	"github.com/FuturFusion/migration-manager/internal/migratekit/vmware_nbdkit"
	"github.com/FuturFusion/migration-manager/shared/api"
)

func TestDisconnectAfterLogoutFailure(t *testing.T) {
	s, _ := connectedInventorySource(t, "")
	require.NotNil(t, s.vddkConfig)
	client := s.govmomiClient
	hook := &methodHook{RoundTripper: client.RoundTripper}
	failure := errors.New("Logout failed")
	hook.set(func(ctx context.Context, method string, req soap.HasFault) error {
		if method == "Logout" {
			return failure
		}

		return nil
	})

	client.RoundTripper = hook
	err := s.Disconnect(t.Context())
	client.RoundTripper = hook.RoundTripper
	defer func() { _ = client.Logout(t.Context()) }()
	require.ErrorIs(t, err, failure)
	require.Nil(t, s.govmomiClient)
	require.False(t, s.isConnected)
	require.Nil(t, s.vddkConfig)
	require.ErrorContains(t, s.Disconnect(t.Context()), "Not connected")
	require.NoError(t, s.Connect(t.Context()))
}

func TestRetryable(t *testing.T) {
	require.True(t, retryable(errors.New("Temporary import failure")))
	require.False(t, retryable(fmt.Errorf("Check failed: %w", nbdkit.ErrLibraryIdentity)))
	require.False(t, retryable(fmt.Errorf("Copy failed: %w", nbdkit.ErrTransportPolicy)))
	require.False(t, retryable(errors.Join(errors.New("Interrupted"), nbdkit.ErrTransportPolicy)))

	// A validation error stays terminal behind the wrap of the start and the join with a cleanup error.
	mismatch := validateSourceDisks(nil, []*types.VirtualDisk{{}})
	require.False(t, retryable(errors.Join(fmt.Errorf("Failed to validate source disks: %w", mismatch), errors.New("Cleanup failed"))))
}

func TestRetryImport(t *testing.T) {
	cleanup := errors.New("Cleanup failed")
	removal := fmt.Errorf("Removal refused: %w", vmware_nbdkit.ErrSnapshotRemains)
	mismatch := validateSourceDisks(nil, []*types.VirtualDisk{{}})
	terminal := errors.Join(fmt.Errorf("Failed to validate source disks: %w", mismatch), cleanup)
	transient := make([]error, 0, importAttempts)
	for i := range importAttempts {
		transient = append(transient, fmt.Errorf("Temporary import failure %d", i+1))
	}

	tests := []struct {
		name     string
		results  []error
		cleanErr []error
		attempts int
		cleans   int
		waits    int
		causes   []error
		absent   []error
		last     error
	}{
		{
			name:     "no wait after the last attempt",
			results:  transient,
			attempts: 5,
			cleans:   5,
			waits:    4,
			last:     transient[4],
		},
		{
			name:     "validation error ends the retries",
			results:  []error{terminal},
			attempts: 1,
			cleans:   1,
			causes:   []error{mismatch, cleanup},
		},
		{
			name:     "an exhausted terminal removal gets no second window",
			results:  []error{terminal},
			cleanErr: []error{removal, nil},
			attempts: 1,
			cleans:   1,
			causes:   []error{mismatch, cleanup, removal, vmware_nbdkit.ErrSnapshotRemains},
		},
		{
			name:     "terminal removal is independent of the attempt number",
			results:  []error{transient[0], terminal},
			cleanErr: []error{nil, removal},
			attempts: 2,
			cleans:   2,
			waits:    1,
			causes:   []error{mismatch, removal},
			absent:   []error{transient[0]},
		},
		{
			name:     "second attempt succeeds",
			results:  []error{transient[0], nil},
			attempts: 2,
			cleans:   1,
			waits:    1,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			var attemptCtxs []context.Context
			cleans, waits := 0, 0

			// Each cleanup gets the context of the import.
			clean := func(cleanCtx context.Context) error {
				require.Same(t, ctx, cleanCtx)
				cleans++
				if cleans > len(tc.cleanErr) {
					return nil
				}

				return tc.cleanErr[cleans-1]
			}

			attempt := func(ctx context.Context) error {
				require.Less(t, len(attemptCtxs), len(tc.results))
				attemptCtxs = append(attemptCtxs, ctx)
				return tc.results[len(attemptCtxs)-1]
			}

			// Each wait gets the context of the attempt before it, which is not the context of the import.
			wait := func(waitCtx context.Context, _ time.Duration) error {
				require.Same(t, attemptCtxs[len(attemptCtxs)-1], waitCtx)
				require.NotSame(t, ctx, waitCtx)
				waits++
				return nil
			}

			err := retryImport(ctx, policyFor(false), testEnv(wait), clean, attempt)
			require.Len(t, attemptCtxs, tc.attempts)
			require.Equal(t, tc.cleans, cleans)
			require.Equal(t, tc.waits, waits)
			if tc.causes == nil && tc.last == nil {
				require.NoError(t, err)
			}

			for _, cause := range tc.causes {
				require.ErrorIs(t, err, cause)
			}

			for _, cause := range tc.absent {
				require.NotErrorIs(t, err, cause)
			}

			// The last error is returned as it is, without another wrap.
			if tc.last != nil {
				require.Same(t, tc.last, err)
			}
		})
	}
}

func TestValidateSourceDisks(t *testing.T) {
	disk := func(mode types.VirtualDiskMode, capacity int64) *types.VirtualDisk {
		backing := &types.VirtualDiskFlatVer2BackingInfo{DiskMode: string(mode)}
		backing.FileName = "[ds] vm/disk.vmdk"
		return &types.VirtualDisk{VirtualDevice: types.VirtualDevice{Backing: backing}, CapacityInBytes: capacity}
	}

	queued := []api.InstancePropertiesDisk{{Name: "[ds] vm/disk.vmdk", Capacity: 10}}
	tests := []struct {
		name     string
		expected []api.InstancePropertiesDisk
		src      []*types.VirtualDisk
		want     string
	}{
		{name: "match", expected: queued, src: []*types.VirtualDisk{disk(types.VirtualDiskModePersistent, 10)}},
		{name: "count", expected: queued, want: "Disk count changed, expected 1, found 0"},
		{name: "unknown disk", expected: []api.InstancePropertiesDisk{{Name: "[ds] vm/other.vmdk", Capacity: 10}}, src: []*types.VirtualDisk{disk(types.VirtualDiskModePersistent, 10)}, want: `Unknown disk "[ds] vm/disk.vmdk"`},
		{name: "capacity", expected: queued, src: []*types.VirtualDisk{disk(types.VirtualDiskModePersistent, 20)}, want: "Disk capacity changed, expected 10, found 20"},
		{name: "unsupported disk", expected: queued, src: []*types.VirtualDisk{disk(types.VirtualDiskModeIndependent_persistent, 10)}, want: "Disk does not support snapshots"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := validateSourceDisks(tc.expected, tc.src)
			if tc.want == "" {
				require.NoError(t, err)
				return
			}

			require.EqualError(t, err, tc.want)
			require.ErrorAs(t, err, new(diskValidationError))
		})
	}
}

func TestVMwareDiskPolicyQueuedLibrary(t *testing.T) {
	s := &InternalVMwareSource{}
	s.VMwareProperties = api.VMwareProperties{
		DiskLibrary: api.DISKLIBRARY_OPENVDDK,
		NFCSessions: 2,
	}

	queued := nbdkit.DiskLibrary{Provider: "unsupported"}

	_, err := s.DiskPolicy(s.DiskLibrary)
	require.NoError(t, err)
	_, err = s.DiskPolicy(queued.Provider)
	require.Error(t, err)
	importErr := s.ImportDisks(t.Context(), uuid.New(), queued, nil, nil)
	require.EqualError(t, importErr, fmt.Sprintf("Invalid VMware disk policy for queued library %q: %v", queued.Provider, err))

	s.DiskLibrary, queued.Provider = queued.Provider, s.DiskLibrary
	_, err = s.DiskPolicy(s.DiskLibrary)
	require.Error(t, err)
	policy, err := s.DiskPolicy(queued.Provider)
	require.NoError(t, err)
	require.Equal(t, 2, policy.NFCSessions)
	require.Equal(t, []string{"nbdssl"}, policy.Transports)
}

func TestImportDisksQueuedLibraryPolicy(t *testing.T) {
	// The policy is checked against the queued library before any vCenter call.
	s := &InternalVMwareSource{}
	s.NFCSessions = 2
	err := s.ImportDisks(context.Background(), uuid.New(), nbdkit.DiskLibrary{Provider: api.DISKLIBRARY_VMWARE}, nil, nil)
	require.ErrorContains(t, err, `Invalid VMware disk policy for queued library "vmware"`)

	s = &InternalVMwareSource{}
	s.Transports = []string{"file"}
	err = s.ImportDisks(context.Background(), uuid.New(), nbdkit.DiskLibrary{Provider: api.DISKLIBRARY_OPENVDDK}, nil, nil)
	require.ErrorContains(t, err, `Invalid VMware disk policy for queued library "openvddk"`)
}

func TestImportVDDKConfig(t *testing.T) {
	// The source now uses the VMware library, but the queued entry kept OpenVDDK: OpenVDDK settings are valid.
	s := &InternalVMwareSource{}
	s.VMwareProperties = api.VMwareProperties{DiskLibrary: api.DISKLIBRARY_VMWARE, NFCSessions: 2}
	s.vddkConfig = &vmware_nbdkit.VddkConfig{Thumbprint: "AA:BB"}

	cfg, err := s.importVDDKConfig(nbdkit.DiskLibrary{Provider: api.DISKLIBRARY_OPENVDDK})
	require.NoError(t, err)
	require.Equal(t, "AA:BB", cfg.Thumbprint)
	require.Equal(t, 2, cfg.Policy.NFCSessions)
	require.Equal(t, []string{"nbdssl"}, cfg.Policy.Transports)

	// The source config itself is not changed.
	require.Equal(t, api.VMwareDiskPolicy{}, s.vddkConfig.Policy)

	// The other direction: the source uses OpenVDDK, the queued entry kept the VMware library, so the OpenVDDK
	// settings are refused.
	s.DiskLibrary = api.DISKLIBRARY_OPENVDDK
	_, err = s.importVDDKConfig(nbdkit.DiskLibrary{Provider: api.DISKLIBRARY_VMWARE})
	require.ErrorContains(t, err, `Invalid VMware disk policy for queued library "vmware"`)
}

// A refused publish ends the import even when the error of another disk arrives first.
func TestPublishFailureStopsRetry(t *testing.T) {
	refused := errors.New("refused")
	ctx := target.WithCursors(t.Context(), nil, func(context.Context, string, string) error { return refused })
	disk := &types.VirtualDisk{}
	disk.Backing = &types.VirtualDiskFlatVer2BackingInfo{}
	d := &target.DiskTarget{Disk: disk}
	n, cleans := 0, 0
	clean := func(context.Context) error {
		cleans++
		return nil
	}

	env := testEnv(func(context.Context, time.Duration) error { return nil })
	err := retryImport(ctx, policyFor(false), env, clean, func(c context.Context) error {
		n++
		require.ErrorIs(t, d.WriteChangeID(c, &vmware.ChangeID{Value: "uuid/2"}), refused)
		return errors.New("sibling failed first")
	})
	require.ErrorIs(t, err, refused)
	require.Equal(t, 1, n)
	require.Equal(t, 1, cleans)
}

// ImportDisks resolves the VM by its instance UUID before any snapshot or disk work, and stops when the UUID names no
// VM or more than one VM.
func TestImportDisksRejectsUnresolvedUUID(t *testing.T) {
	library := nbdkit.DiskLibrary{Provider: api.DISKLIBRARY_OPENVDDK}
	runIdentityTest(t, func(ctx context.Context, c *vim25.Client, s *InternalVMwareSource, a identityTestVM, b identityTestVM, rt *methodHook) {
		s.DiskLibrary = api.DISKLIBRARY_OPENVDDK
		s.vddkConfig = &vmware_nbdkit.VddkConfig{Thumbprint: "AA:BB"}

		rt.set(nil)
		err := s.ImportDisks(ctx, uuid.New(), library, nil, nil)
		require.ErrorIs(t, err, errVMNotFound)
		require.Equal(t, []string{"FindAllByUuid"}, rt.methods())

		shareInstanceUUID(ctx, t, c, a, b)
		rt.set(nil)
		err = s.ImportDisks(ctx, a.id, library, nil, nil)
		require.ErrorIs(t, err, errVMAmbiguous)
		require.Equal(t, []string{"FindAllByUuid"}, rt.methods())

		failure := errors.New("search failed")
		rt.set(func(_ context.Context, method string, _ soap.HasFault) error {
			if method == "FindAllByUuid" {
				return failure
			}

			return nil
		})

		err = s.ImportDisks(ctx, b.id, library, nil, nil)
		require.ErrorIs(t, err, failure)
		require.Equal(t, []string{"FindAllByUuid"}, rt.methods())
	})
}

// A refused full copy ends the import after one attempt and still removes the migration snapshot.
func TestFinalFullCopyStopsRetry(t *testing.T) {
	attempts, cleans, waits := 0, 0, 0
	env := testEnv(func(context.Context, time.Duration) error {
		waits++
		return nil
	})

	err := retryImport(t.Context(), policyFor(true), env, func(context.Context) error {
		cleans++
		return nil
	}, func(context.Context) error {
		attempts++
		return fmt.Errorf("Failed to copy: %w", &target.FinalFullCopyError{Disk: "[ds] vm.vmdk", Reason: target.ReasonCBTReset})
	})

	require.ErrorAs(t, err, new(*target.FinalFullCopyError))
	require.Equal(t, 1, attempts)
	require.Equal(t, 1, cleans)
	require.Zero(t, waits)
}

func TestRetryExportSizeRefusal(t *testing.T) {
	for _, final := range []bool{false, true} {
		attempts, cleans, waits := 0, 0, 0
		env := testEnv(func(context.Context, time.Duration) error {
			waits++
			return nil
		})

		refusal := rangecopy.CheckExportSize(7680, 8192)
		err := retryImport(t.Context(), policyFor(final), env, func(context.Context) error {
			cleans++
			return nil
		}, func(context.Context) error {
			attempts++
			plan := importerr.Mark(importerr.StagePlan, importerr.Terminal, refusal)
			return &importerr.Error{Stage: importerr.StageDisk, Disk: "[ds] vm.vmdk", Diagnosis: &importerr.Diagnosis{Opened: true}, Err: plan}
		})

		require.ErrorIs(t, err, refusal)
		require.Equal(t, 1, attempts)
		require.Equal(t, 1, cleans)
		require.Zero(t, waits)
	}
}

// A wait that takes longer than planned counts with its measured time in the budget.
func TestRetryBudgetCountsMeasuredWait(t *testing.T) {
	var clock time.Time
	env := retryEnv{
		now:    func() time.Time { return clock },
		jitter: func() float64 { return 1 },
		wait: func(context.Context, time.Duration) error {
			clock = clock.Add(7 * time.Second)
			return nil
		},
	}

	// The final policy waits 5 s and has 60 s: 7 s of wait and a 54 s removal leave no room for a second attempt.
	attempts := 0
	err := retryImport(t.Context(), policyFor(true), env, func(context.Context) error {
		clock = clock.Add(54 * time.Second)
		return nil
	}, func(context.Context) error {
		attempts++
		return errors.New("Temporary import failure")
	})

	require.EqualError(t, err, "Temporary import failure")
	require.Equal(t, 1, attempts)
}

// testEnv returns a retry environment with a clock that stands still, no jitter and the given wait.
func testEnv(wait func(context.Context, time.Duration) error) retryEnv {
	return retryEnv{now: func() time.Time { return time.Time{} }, jitter: func() float64 { return 1 }, wait: wait}
}

type siblingGate struct {
	logingate.Gate
	err error
}

func (g *siblingGate) Err() error { return g.err }

func TestLateLoginRefusal(t *testing.T) {
	for _, first := range []error{nil, errors.New("another disk failed")} {
		g := &siblingGate{}
		ctx := logingate.With(t.Context(), g)
		env := testEnv(func(context.Context, time.Duration) error {
			t.Fatal("Unexpected retry")
			return nil
		})
		calls := 0
		for range 2 {
			err := retryImport(ctx, policyFor(false), env, func(context.Context) error { return nil }, func(context.Context) error {
				calls++
				g.err = importerr.Mark(importerr.StageConnect, importerr.Terminal, errors.New("refused"))
				return first
			})
			require.ErrorIs(t, err, g.err)
		}

		require.Equal(t, 1, calls)
	}
}

func TestPolicyFor(t *testing.T) {
	require.Equal(t, retryPolicy{
		attempts:         5,
		base:             15 * time.Second,
		ceiling:          120 * time.Second,
		capacityAttempts: 3,
		capacityBase:     120 * time.Second,
		capacityCeiling:  240 * time.Second,
		openAttempts:     2,
		budget:           600 * time.Second,
	}, policyFor(false))

	require.Equal(t, retryPolicy{
		attempts:         3,
		base:             5 * time.Second,
		ceiling:          10 * time.Second,
		capacityAttempts: 2,
		capacityBase:     30 * time.Second,
		capacityCeiling:  30 * time.Second,
		openAttempts:     2,
		budget:           60 * time.Second,
	}, policyFor(true))

	// Only a pass with the final-import mark gets the short policy.
	require.Equal(t, policyFor(false), importPolicy(t.Context()))
	require.Equal(t, policyFor(true), importPolicy(target.WithFinalImport(t.Context())))

	// The ceiling holds for any number of failures, and each schedule counts its own failures.
	require.Equal(t, 120*time.Second, policyFor(false).delay(importerr.Unknown, 70, 1))
	require.Equal(t, 240*time.Second, policyFor(false).delay(importerr.Capacity, 1, 70))
	require.Equal(t, 15*time.Second, policyFor(false).delay(importerr.Transient, 0, 5))
	require.Equal(t, 10*time.Second, policyFor(true).delay(importerr.Transient, 3, 0))

	for range 100 {
		factor := retryJitter()
		require.GreaterOrEqual(t, factor, 0.75)
		require.Less(t, factor, 1.0)
	}
}

func TestClassifyImport(t *testing.T) {
	refused := errors.New("refused")
	transient := importerr.Mark(importerr.StageRead, importerr.Transient, errors.New("read failed"))
	require.Equal(t, importerr.Unknown, classifyImport(errors.New("Temporary import failure"), nil))
	require.Equal(t, importerr.Transient, classifyImport(fmt.Errorf("Copy failed: %w", transient), nil))
	require.Equal(t, importerr.Terminal, classifyImport(errors.Join(transient, refused), refused))
	require.Equal(t, importerr.Terminal, classifyImport(errors.Join(transient, nbdkit.ErrTransportPolicy), nil))
	require.Equal(t, importerr.Terminal, classifyImport(fmt.Errorf("Check failed: %w", nbdkit.ErrLibraryIdentity), nil))
	require.Equal(t, importerr.Terminal, classifyImport(validateSourceDisks(nil, []*types.VirtualDisk{{}}), nil))

	// A refused full copy stays terminal beside the transient or unknown error of another disk.
	refusal := &target.FinalFullCopyError{Disk: "[ds] vm.vmdk", Reason: target.ReasonCBTReset}
	require.Equal(t, importerr.Terminal, classifyImport(errors.Join(transient, errors.New("unknown"), refusal), nil))

	// A refusal that a disk job returned stays terminal, also when the diagnosis of that disk has a higher class.
	inDisk := &importerr.Error{Stage: importerr.StageDisk, Disk: "[ds] vm.vmdk", Diagnosis: &importerr.Diagnosis{Class: importerr.Capacity}, Err: refusal}
	require.Equal(t, importerr.Terminal, classifyImport(inDisk, nil))
}

func TestRetryPolicy(t *testing.T) {
	const s = time.Second
	cleanup := errors.New("Cleanup failed")
	removal := fmt.Errorf("Removal refused: %w", vmware_nbdkit.ErrSnapshotRemains)

	// Each call returns a new error value, so the returned error can be compared with the error of one attempt.
	transient := func() error {
		return fmt.Errorf("Failed to read: %w", importerr.Mark(importerr.StageRead, importerr.Transient, errors.New("read failed")))
	}

	unknown := func() error { return errors.New("Temporary import failure") }
	disk := func(stage importerr.Stage, inner importerr.Stage, d importerr.Diagnosis) error {
		failed := &importerr.Error{Stage: stage, Disk: "[ds] vm.vmdk", Diagnosis: &d, Err: importerr.Mark(inner, importerr.Unknown, errors.New("copy failed"))}
		return errors.Join(fmt.Errorf("Cycle failed: %w", failed), cleanup)
	}

	capacity := func() error {
		return disk(importerr.StageDisk, importerr.StageCopy, importerr.Diagnosis{Opened: true, Class: importerr.Capacity})
	}

	notOpened := func() error { return disk(importerr.StageDisk, importerr.StageCopy, importerr.Diagnosis{}) }
	notStarted := func() error { return disk(importerr.StageStart, importerr.StageCopy, importerr.Diagnosis{}) }
	notBlock := func() error {
		return errors.Join(importerr.Mark(importerr.StageTarget, importerr.Terminal, errors.New("Target disk is not a block device")), cleanup)
	}

	always := func(err error) []error { return []error{err, err, err, err, err, err} }
	tests := []struct {
		name      string
		final     bool
		factor    float64
		results   []func() error
		cleanErr  []error
		cleanTime time.Duration
		attempts  int
		cleans    int
		waits     []time.Duration
		causes    []error
	}{
		{name: "transient errors use every attempt", results: []func() error{transient, transient, transient, transient, transient}, attempts: 5, cleans: 5, waits: []time.Duration{15 * s, 30 * s, 60 * s, 120 * s}},
		{name: "unknown errors are retried like transient ones", results: []func() error{unknown, unknown, unknown, unknown, unknown}, attempts: 5, cleans: 5, waits: []time.Duration{15 * s, 30 * s, 60 * s, 120 * s}},
		{name: "the jitter shortens each wait", factor: 0.75, results: []func() error{transient, unknown, transient, unknown, transient}, attempts: 5, cleans: 5, waits: []time.Duration{11250 * time.Millisecond, 22500 * time.Millisecond, 45 * s, 90 * s}},
		{name: "second attempt succeeds", results: []func() error{transient, nil}, attempts: 2, cleans: 1, waits: []time.Duration{15 * s}},
		{name: "a terminal mark ends the retries", results: []func() error{notBlock}, attempts: 1, cleans: 1, causes: []error{cleanup}},
		{name: "capacity ends after three attempts with long waits", results: []func() error{capacity, capacity, capacity, capacity}, attempts: 3, cleans: 3, waits: []time.Duration{120 * s, 240 * s}},
		{name: "capacity then success", results: []func() error{capacity, nil}, attempts: 2, cleans: 1, waits: []time.Duration{120 * s}},
		{name: "each schedule counts its own failures", results: []func() error{transient, capacity, transient, transient, transient}, attempts: 5, cleans: 5, waits: []time.Duration{15 * s, 120 * s, 60 * s, 120 * s}},
		{name: "the third capacity failure ends a mixed import", results: []func() error{capacity, transient, capacity, capacity, transient}, attempts: 4, cleans: 4, waits: []time.Duration{120 * s, 30 * s, 240 * s}},
		{name: "final import is short", final: true, results: []func() error{transient, unknown, transient, transient}, attempts: 3, cleans: 3, waits: []time.Duration{5 * s, 10 * s}},
		{name: "final import gives capacity one more attempt", final: true, results: []func() error{capacity, capacity, capacity}, attempts: 2, cleans: 2, waits: []time.Duration{30 * s}},
		{name: "final import, mixed", final: true, results: []func() error{transient, capacity, transient}, attempts: 3, cleans: 3, waits: []time.Duration{5 * s, 30 * s}},
		{name: "the second failed open with no cause is terminal", results: []func() error{notOpened, notOpened, notOpened}, attempts: 2, cleans: 2, waits: []time.Duration{15 * s}},
		{name: "failed opens are counted over the whole import", results: []func() error{notOpened, transient, transient, notOpened, transient}, attempts: 4, cleans: 4, waits: []time.Duration{15 * s, 30 * s, 60 * s}},
		{name: "final import, second failed open", final: true, results: []func() error{notOpened, notOpened, notOpened}, attempts: 2, cleans: 2, waits: []time.Duration{5 * s}},
		{name: "a failed start is no failed open", results: []func() error{notStarted, notStarted, notStarted, notStarted, notStarted}, attempts: 5, cleans: 5, waits: []time.Duration{15 * s, 30 * s, 60 * s, 120 * s}},
		{name: "the removals count in the budget, checked before the next attempt", cleanTime: 240 * s, results: []func() error{transient, transient, transient, transient, transient}, attempts: 3, cleans: 3, waits: []time.Duration{15 * s, 30 * s, 60 * s}},
		{name: "the budget is checked before a wait", cleanTime: 250 * s, results: []func() error{transient, transient, transient, transient, transient}, attempts: 3, cleans: 3, waits: []time.Duration{15 * s, 30 * s}},
		{name: "a wait that reaches the budget exactly is taken", final: true, cleanTime: 45 * s, results: []func() error{transient, transient, transient}, attempts: 2, cleans: 2, waits: []time.Duration{5 * s, 10 * s}},
		{name: "a wait above the budget is not taken", final: true, cleanTime: 46 * s, results: []func() error{transient, transient, transient}, attempts: 2, cleans: 2, waits: []time.Duration{5 * s}},
		{name: "a removal that reaches the budget exactly permits the attempt", final: true, cleanTime: 55 * s, results: []func() error{transient, transient, transient}, attempts: 2, cleans: 2, waits: []time.Duration{5 * s}},
		{name: "a removal above the budget permits no attempt", final: true, cleanTime: 56 * s, results: []func() error{transient, transient, transient}, attempts: 1, cleans: 1, waits: []time.Duration{5 * s}},
		{name: "terminal recovery gets no migration waits", results: []func() error{transient, notBlock}, cleanErr: []error{nil, removal}, attempts: 2, cleans: 2, waits: []time.Duration{15 * s}, causes: []error{cleanup, removal}},
		{name: "final terminal recovery has its own deadline", final: true, cleanTime: 55 * s, results: []func() error{notBlock}, cleanErr: always(removal), attempts: 1, cleans: 1, causes: []error{cleanup, removal}},
		{name: "terminal recovery is independent of the retry budget", cleanTime: 600 * s, results: []func() error{notBlock}, cleanErr: always(removal), attempts: 1, cleans: 1, causes: []error{cleanup, removal}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var clock time.Time
			var returned []error
			var waits []time.Duration
			cleans := 0
			env := testEnv(func(_ context.Context, wait time.Duration) error {
				waits = append(waits, wait)
				clock = clock.Add(wait)
				return nil
			})

			env.now = func() time.Time { return clock }
			if tc.factor != 0 {
				env.jitter = func() float64 { return tc.factor }
			}

			clean := func(context.Context) error {
				cleans++
				clock = clock.Add(tc.cleanTime)
				if cleans > len(tc.cleanErr) {
					return nil
				}

				return tc.cleanErr[cleans-1]
			}

			attempt := func(context.Context) error {
				require.Less(t, len(returned), len(tc.results))
				var err error
				if tc.results[len(returned)] != nil {
					err = tc.results[len(returned)]()
				}

				returned = append(returned, err)
				return err
			}

			err := retryImport(t.Context(), policyFor(tc.final), env, clean, attempt)
			require.Len(t, returned, tc.attempts)
			require.Equal(t, tc.cleans, cleans)
			require.Equal(t, tc.waits, waits)
			last := returned[len(returned)-1]
			if last == nil {
				require.NoError(t, err)
				return
			}

			// The error of the last attempt is returned as it is, unless a failed removal is joined to it.
			require.ErrorIs(t, err, last)
			if len(tc.cleanErr) == 0 {
				require.Same(t, last, err)
			}

			for _, cause := range tc.causes {
				require.ErrorIs(t, err, cause)
			}
		})
	}
}

func TestRetryImportStops(t *testing.T) {
	failure := importerr.Mark(importerr.StageRead, importerr.Transient, errors.New("read failed"))
	removal := errors.New("Snapshot removal failed")
	stopped := errors.New("worker stopped")
	tests := []struct {
		name     string
		cancelAt string
		cleanErr error
		waitErr  error
		attempts int
		cleans   int
		waits    int
		same     bool
		causes   []error
	}{
		{name: "cancelled before the import", cancelAt: "start", causes: []error{stopped}},
		{name: "cancelled in the attempt", cancelAt: "attempt", attempts: 1, same: true},
		{name: "cancelled in the wait", cancelAt: "wait", waitErr: context.Canceled, attempts: 1, waits: 1, same: true},
		{name: "cancelled after the wait", cancelAt: "wait", attempts: 1, waits: 1, causes: []error{failure, stopped}},
		{name: "cancelled in the removal", cancelAt: "clean", attempts: 1, cleans: 1, waits: 1, causes: []error{failure, stopped}},
		{name: "pre-retry recovery exhausted", cleanErr: errors.Join(removal, vmware_nbdkit.ErrSnapshotRemains), attempts: 1, cleans: 1, waits: 1, causes: []error{failure, removal, vmware_nbdkit.ErrSnapshotRemains}},
		{name: "pre-retry recovery succeeds after refusal", attempts: 2, cleans: 1, waits: 1},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			at := func(step string) {
				if tc.cancelAt == step {
					cancel(stopped)
				}
			}

			attempts, cleans, waits := 0, 0, 0
			var clock time.Time
			env := testEnv(func(context.Context, time.Duration) error {
				waits++
				at("wait")
				return tc.waitErr
			})

			env.now = func() time.Time { return clock }
			at("start")
			err := retryImport(ctx, policyFor(false), env, func(context.Context) error {
				cleans++
				at("clean")
				// One bounded clean can outlast a minute of refusals.
				clock = clock.Add(85 * time.Second)
				return tc.cleanErr
			}, func(context.Context) error {
				attempts++
				at("attempt")
				if attempts == 2 {
					return nil
				}

				return failure
			})

			require.Equal(t, tc.attempts, attempts)
			require.Equal(t, tc.cleans, cleans)
			require.Equal(t, tc.waits, waits)
			if tc.attempts == 2 {
				require.NoError(t, err)
			}

			if tc.same {
				require.Same(t, failure, err)
			}

			for _, cause := range tc.causes {
				require.ErrorIs(t, err, cause)
			}
		})
	}
}

// Supply the rollback result to errors.As while keeping the attempt error visible to the classifier.
type startFailure struct {
	error
	rec vmware_nbdkit.Recovery
}

func (e *startFailure) Unwrap() []error {
	return []error{e.error, &vmware_nbdkit.StartRecovery{Recovery: e.rec}}
}

func TestRetryImportExitRecovery(t *testing.T) {
	failure := errors.New("Start failed")
	cleanErr := fmt.Errorf("Removal refused: %w", vmware_nbdkit.ErrSnapshotRemains)
	for _, tc := range []struct {
		exit            string
		class           importerr.Class
		waits           int
		cleanUnresolved bool
	}{
		{"terminal", importerr.Terminal, 0, true},
		{"last", importerr.Transient, 0, true},
		{"capacity", importerr.Capacity, 0, true},
		{"budget", importerr.Transient, 0, true},
		{"cancel attempt", importerr.Transient, 0, false},
		{"failed wait", importerr.Transient, 1, true},
		{"cancel after wait", importerr.Transient, 1, false},
	} {
		t.Run(tc.exit, func(t *testing.T) {
			for _, unresolved := range []bool{false, true} {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				p := policyFor(true)
				switch tc.exit {
				case "last":
					p.attempts = 1
				case "capacity":
					p.capacityAttempts = 1
				case "budget":
					p.budget = 0
				}

				cause := importerr.Mark(importerr.StageStart, tc.class, failure)
				if unresolved {
					cause = errors.Join(cause, vmware_nbdkit.ErrCreateOutcomeUnknown)
				}

				start := &startFailure{error: cause, rec: vmware_nbdkit.Recovery{Confirmed: true, Unresolved: unresolved}}
				attempts, cleans, waits := 0, 0, 0
				env := testEnv(func(context.Context, time.Duration) error {
					waits++
					if tc.exit == "cancel after wait" {
						cancel()
						return nil
					}

					return errors.New("Wait interrupted")
				})

				err := retryImport(ctx, p, env, func(context.Context) error {
					cleans++
					return cleanErr
				}, func(context.Context) error {
					attempts++
					if tc.exit == "cancel attempt" {
						cancel()
					}

					return start
				})

				require.Equal(t, 1, attempts)
				require.Equal(t, tc.waits, waits)
				require.ErrorIs(t, err, failure)
				if unresolved {
					require.ErrorIs(t, err, vmware_nbdkit.ErrCreateOutcomeUnknown)
				}

				if unresolved && tc.cleanUnresolved {
					require.Equal(t, 1, cleans)
					require.ErrorIs(t, err, cleanErr)
				} else {
					require.Zero(t, cleans)
					require.NotErrorIs(t, err, cleanErr)
				}
			}
		})
	}
}

func TestRetryImportStartRecovery(t *testing.T) {
	failure := errors.New("Start failed")
	for _, tc := range []struct {
		name     string
		cause    error
		rec      vmware_nbdkit.Recovery
		attempts int
	}{
		{"blocking", errors.Join(failure, vmware_nbdkit.ErrSnapshotRemains), vmware_nbdkit.Recovery{}, 1},
		{"over budget", failure, vmware_nbdkit.Recovery{Elapsed: 56 * time.Second, Confirmed: true}, 1},
		{"exact budget", failure, vmware_nbdkit.Recovery{Elapsed: 55 * time.Second, Confirmed: true}, 2},
		{"unresolved", errors.Join(failure, vmware_nbdkit.ErrCreateOutcomeUnknown), vmware_nbdkit.Recovery{Elapsed: 55 * time.Second, Confirmed: true, Unresolved: true}, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			start := &startFailure{error: tc.cause, rec: tc.rec}
			attempts, cleans, waits := 0, 0, 0
			env := testEnv(func(_ context.Context, wait time.Duration) error {
				waits++
				require.Equal(t, 5*time.Second, wait)
				return nil
			})

			err := retryImport(t.Context(), policyFor(true), env, func(context.Context) error {
				cleans++
				require.Equal(t, 1, waits)
				return nil
			}, func(context.Context) error {
				attempts++
				if attempts == 1 {
					return start
				}

				require.Equal(t, 1, cleans)
				return nil
			})

			require.Equal(t, tc.attempts, attempts)
			require.Equal(t, tc.attempts-1, waits)
			require.Equal(t, tc.attempts-1, cleans)
			if tc.attempts == 1 {
				require.Same(t, start, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestRetryWait(t *testing.T) {
	start := time.Now()
	require.NoError(t, retryWait(t.Context(), 20*time.Millisecond))
	require.GreaterOrEqual(t, time.Since(start), 20*time.Millisecond)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	start = time.Now()
	require.ErrorIs(t, retryWait(ctx, time.Hour), context.Canceled)
	require.Less(t, time.Since(start), time.Minute)
}
