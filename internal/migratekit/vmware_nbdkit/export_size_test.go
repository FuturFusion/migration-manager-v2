package vmware_nbdkit

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi/object"
	"github.com/vmware/govmomi/vim25/types"

	"github.com/FuturFusion/migration-manager/internal/migratekit/importerr"
	"github.com/FuturFusion/migration-manager/internal/migratekit/nbdkit"
	"github.com/FuturFusion/migration-manager/internal/migratekit/passbytes"
	"github.com/FuturFusion/migration-manager/internal/migratekit/rangecopy"
	"github.com/FuturFusion/migration-manager/internal/migratekit/target"
	"github.com/FuturFusion/migration-manager/shared/api"
)

func requireMark(t *testing.T, err error, stage importerr.Stage, class importerr.Class) {
	t.Helper()
	var mark *importerr.Error
	require.ErrorAs(t, err, &mark)
	require.Equal(t, stage, mark.Stage)
	require.Equal(t, class, mark.Class)
	require.Equal(t, class, importerr.Classify(err))
}

func TestNegotiateDelta(t *testing.T) {
	want := rangecopy.DefaultSettings()
	g := rangecopy.Geometry{Capacity: 8192, ExportSize: 8192, TargetSize: 8192, LogicalBlock: 512, PageSize: 4096}
	limits, err := negotiateDelta(g, want)
	require.NoError(t, err)
	require.Equal(t, int64(512), limits.Quantum)

	for _, size := range []int64{7680, 8704} {
		g.ExportSize = size
		_, err = negotiateDelta(g, want)
		requireMark(t, err, importerr.StagePlan, importerr.Terminal)
		var refusal *rangecopy.ExportSizeError
		require.ErrorAs(t, err, &refusal)
		require.Equal(t, rangecopy.ExportSizeError{ExportSize: size, Capacity: g.Capacity}, *refusal)
	}

	// An invalid target, alignment or setting keeps the original negotiation error.
	g.ExportSize = g.Capacity
	plain := func(g rangecopy.Geometry, settings rangecopy.Settings) {
		t.Helper()
		_, expected := rangecopy.Negotiate(g, settings)
		require.Error(t, expected)
		_, err := negotiateDelta(g, settings)
		require.EqualError(t, err, expected.Error())
		require.False(t, errors.As(err, new(*importerr.Error)))
	}

	plain(g, rangecopy.Settings{})
	g.TargetSize--
	plain(g, want)
	g.TargetSize, g.DIOMemAlign = g.Capacity, 8192
	plain(g, want)
}

func TestMarkExportSizeError(t *testing.T) {
	refusal := rangecopy.CheckExportSize(7680, 8192)
	wrapped := fmt.Errorf("Failed to plan the copy: %w", refusal)
	err := markExportSizeError(wrapped)
	requireMark(t, err, importerr.StagePlan, importerr.Terminal)
	require.ErrorIs(t, err, wrapped)

	plain := errors.New(refusal.Error())
	require.Same(t, plain, markExportSizeError(plain))
}

type fakeExport struct {
	calls      []string
	uri        string
	size       uint64
	createErr  error
	connectErr error
	sizeErr    error
	closeErr   error
	onClose    func()
}

func (f *fakeExport) install(t *testing.T) {
	t.Helper()
	old := newExportProbe
	t.Cleanup(func() { newExportProbe = old })
	newExportProbe = func() (exportProbe, error) {
		f.calls = append(f.calls, "create")
		return exportProbe{
			connect: func(uri string) error {
				f.calls = append(f.calls, "connect")
				f.uri = uri
				return f.connectErr
			},
			getSize: func() (uint64, error) {
				f.calls = append(f.calls, "size")
				return f.size, f.sizeErr
			},
			close: func() error {
				f.calls = append(f.calls, "close")
				if f.onClose != nil {
					f.onClose()
				}

				return f.closeErr
			},
		}, f.createErr
	}
}

func TestProbeExportSize(t *testing.T) {
	failure := errors.New("Injected probe failure")
	closeErr := errors.New("Injected close failure")
	all := []string{"create", "connect", "size", "close"}
	for _, tc := range []struct {
		name     string
		capacity int64
		probe    fakeExport
		calls    []string
		stage    importerr.Stage
		class    importerr.Class
	}{
		{"exact", 8192, fakeExport{size: 8192}, all, "", importerr.Unknown},
		{"create", 8192, fakeExport{createErr: failure}, []string{"create"}, importerr.StagePlan, importerr.Unknown},
		{"connect", 8192, fakeExport{connectErr: failure}, []string{"create", "connect", "close"}, importerr.StageConnect, importerr.Unknown},
		{"size", 8192, fakeExport{sizeErr: failure}, all, importerr.StageRead, importerr.Unknown},
		{"close", 8192, fakeExport{size: 8192, closeErr: closeErr}, all, importerr.StagePlan, importerr.Unknown},
		{"invalid capacity", 0, fakeExport{}, all, importerr.StagePlan, importerr.Terminal},
		{"signed limit", math.MaxInt64, fakeExport{size: math.MaxInt64}, all, "", importerr.Unknown},
		{"overflow", 8192, fakeExport{size: math.MaxInt64 + 1}, all, importerr.StagePlan, importerr.Terminal},
		{"mismatch and close", 8192, fakeExport{size: 7680, closeErr: closeErr}, all, importerr.StagePlan, importerr.Terminal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &tc.probe
			f.install(t)
			err := probeExportSize("nbd+unix:///?socket=/probe", tc.capacity)
			require.Equal(t, tc.calls, f.calls)
			if tc.stage == "" {
				require.NoError(t, err)
				return
			}

			requireMark(t, err, tc.stage, tc.class)
			if f.closeErr != nil {
				require.ErrorIs(t, err, closeErr)
			}

			switch {
			case f.size > math.MaxInt64:
				require.ErrorContains(t, err, "9223372036854775808")
				require.False(t, errors.As(err, new(*rangecopy.ExportSizeError)))
			case tc.class == importerr.Terminal:
				require.ErrorAs(t, err, new(*rangecopy.ExportSizeError))
			case f.closeErr == nil:
				require.ErrorIs(t, err, failure)
			}
		})
	}
}

func fullCopyServer(t *testing.T, provider api.DiskLibrary) *NbdkitServer {
	t.Helper()
	s := testServer("[ds] a.vmdk")
	s.Disk.CapacityInBytes = 8192
	s.Disk.Backing.(*types.VirtualDiskFlatVer2BackingInfo).ChangeId = "uuid/2"
	s.Servers = &NbdkitServers{
		VirtualMachine: object.NewVirtualMachine(nil, types.ManagedObjectReference{Type: "VirtualMachine", Value: "vm-1"}),
		Servers:        []*NbdkitServer{s},
		Library:        nbdkit.DiskLibrary{Provider: provider},
	}

	policy := api.VMwareDiskPolicy{Transports: []string{"nbdssl"}}
	server, err := nbdkit.NewNbdkitBuilder().DiskPolicy(policy, provider).Build()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, server.Stop()) })
	s.Nbdkit = server
	return s
}

func TestFullCopyExportGate(t *testing.T) {
	oldCopy := runFullCopy
	t.Cleanup(func() { runFullCopy = oldCopy })
	cancelled := errors.New("Import cancelled")
	closeErr := errors.New("Probe close failed")
	probed := []string{"create", "connect", "size", "close"}
	for _, tc := range []struct {
		name     string
		provider api.DiskLibrary
		size     uint64
		before   bool
		after    bool
		closeErr error
		calls    []string
		success  bool
	}{
		{name: "exact", provider: api.DISKLIBRARY_OPENVDDK, size: 8192, calls: []string{"create", "connect", "size", "close", "copy"}, success: true},
		{name: "short", provider: api.DISKLIBRARY_OPENVDDK, size: 7680, calls: probed},
		{name: "long", provider: api.DISKLIBRARY_OPENVDDK, size: 8704, calls: probed},
		{name: "close failure", provider: api.DISKLIBRARY_OPENVDDK, size: 8192, closeErr: closeErr, calls: probed},
		{name: "cancel before probe", provider: api.DISKLIBRARY_OPENVDDK, size: 8192, before: true},
		{name: "cancel on close", provider: api.DISKLIBRARY_OPENVDDK, size: 8192, after: true, calls: probed},
		{name: "VMware", provider: api.DISKLIBRARY_VMWARE, calls: []string{"copy"}, success: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := fullCopyServer(t, tc.provider)
			device := filepath.Join(t.TempDir(), "disk")
			require.NoError(t, os.WriteFile(device, nil, 0o600))
			published := &publishCounter{Target: &target.DiskTarget{Disk: s.Disk, DeviceTarget: device}}

			// A different change ID lineage selects a full copy on a used target.
			disks := map[string]api.CursorDisk{"[ds] a.vmdk": {State: api.CursorComplete, ChangeID: "old/7"}}
			cursors := target.WithCursors(t.Context(), disks, func(context.Context, string, string) error { return nil })
			pass, counter := passbytes.With(cursors)
			counter.Incremental(512)
			ctx, cancel := context.WithCancelCause(pass)
			defer cancel(nil)

			f := &fakeExport{size: tc.size, closeErr: tc.closeErr}
			f.install(t)
			if tc.before {
				cancel(cancelled)
			}

			if tc.after {
				f.onClose = func() { cancel(cancelled) }
			}

			uri := s.Nbdkit.LibNBDExportName()
			// The retry filter of OpenVDDK asks for 4 MiB copy requests (#183).
			wantRequest := int64(0)
			if tc.provider == api.DISKLIBRARY_OPENVDDK {
				wantRequest = 4 << 20
			}

			runFullCopy = func(_ context.Context, _ string, source string, destination string, size int64, requestSize int64, clean bool, _ string, _ func(string, bool)) error {
				f.calls = append(f.calls, "copy")
				require.Equal(t, uri, source)
				require.Equal(t, device, destination)
				require.Equal(t, int64(8192), size)
				require.Equal(t, wantRequest, requestSize)
				require.False(t, clean)
				return nil
			}

			err := s.SyncToTarget(ctx, published, false, func(string, bool) {})
			require.Equal(t, tc.calls, f.calls)
			if tc.provider == api.DISKLIBRARY_OPENVDDK && !tc.before {
				require.Equal(t, uri, f.uri)
			}

			cursor, readErr := published.GetCurrentChangeID(pass)
			require.NoError(t, readErr)
			if tc.success {
				require.NoError(t, err)
				require.Equal(t, 1, published.writes)
				require.Equal(t, "uuid/2", cursor.Value)
				require.Nil(t, counter.Value())
				return
			}

			require.Zero(t, published.writes)
			require.Equal(t, "old/7", cursor.Value)
			require.NotNil(t, counter.Value())
			require.Equal(t, int64(512), *counter.Value())
			switch {
			case tc.before || tc.after:
				require.ErrorIs(t, err, cancelled)
			case tc.closeErr != nil:
				require.ErrorIs(t, err, closeErr)
				requireMark(t, err, importerr.StagePlan, importerr.Unknown)
			default:
				requireMark(t, err, importerr.StagePlan, importerr.Terminal)
				var refusal *rangecopy.ExportSizeError
				require.ErrorAs(t, err, &refusal)
				require.Equal(t, rangecopy.ExportSizeError{ExportSize: int64(tc.size), Capacity: 8192}, *refusal)
			}
		})
	}
}

func TestFullCopyProbeTransport(t *testing.T) {
	oldCopy := runFullCopy
	t.Cleanup(func() { runFullCopy = oldCopy })
	for _, mode := range []string{"nbdssl", "nbd"} {
		t.Run(mode, func(t *testing.T) {
			// The stub writes the probe's only transport report and exits without creating a pid file.
			dir := t.TempDir()
			t.Setenv("PATH", dir)
			script := "#!/bin/sh\necho 'nbdkit: vddk[1]: debug: transport mode: " + mode + "' >&2\n"
			require.NoError(t, os.WriteFile(filepath.Join(dir, "nbdkit"), []byte(script), 0o700))
			s := fullCopyServer(t, api.DISKLIBRARY_OPENVDDK)
			f := &fakeExport{size: 8192}
			f.onClose = func() {
				// Start waits for the stub's exit and the end of its stderr.
				require.Error(t, s.Nbdkit.Start())
			}

			f.install(t)
			copyErr := errors.New("Copy open failed")
			copies := 0
			runFullCopy = func(context.Context, string, string, string, int64, int64, bool, string, func(string, bool)) error {
				copies++
				return copyErr
			}

			err := s.FullCopyToTarget(t.Context(), nil, "disk", false, func(string, bool) {})
			require.Equal(t, []string{"create", "connect", "size", "close"}, f.calls)
			if mode == "nbd" {
				require.ErrorIs(t, err, nbdkit.ErrTransportPolicy)
				require.Zero(t, copies)
				return
			}

			require.Equal(t, 1, copies)
			require.ErrorIs(t, err, copyErr)
			requireMark(t, err, importerr.StageCopy, importerr.Unknown)
			failed := diskError(s.Disk, err)
			importerr.Fill(failed, diagnoseDisk(s.Servers.Servers, serverDiagnosis))
			require.True(t, importerr.Disk(failed).Diagnosis.Opened)
			require.Equal(t, importerr.Unknown, importerr.Classify(failed))
			require.False(t, importerr.OpenFailure(failed))
		})
	}
}
