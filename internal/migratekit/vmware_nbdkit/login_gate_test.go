package vmware_nbdkit

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migratekit/logingate"
	"github.com/FuturFusion/migration-manager/internal/migratekit/target"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// recordingGate permits logins and records each request in calls; deny makes it refuse them.
type recordingGate struct {
	calls *[]string
	deny  error
}

func (g recordingGate) Before(context.Context) (func(), error) {
	*g.calls = append(*g.calls, "authorize")
	if g.deny != nil {
		return nil, g.deny
	}

	return func() {}, nil
}

func (g recordingGate) Err() error {
	return g.deny
}

// A refused disk login reports the refusal, then cancels the sibling copies of the attempt with the gate error (#466).
func TestRefusalCancelsTheSiblingCopies(t *testing.T) {
	refusal := &logingate.RefusedError{Message: "refused"}
	ctx, cancel := context.WithCancelCause(t.Context())
	ctx = context.WithValue(ctx, cancelCopiesKey{}, cancel)
	reported := false
	report := cancelOnRefusal(ctx, recordingGate{calls: new([]string), deny: refusal}, func() { reported = true })
	require.NoError(t, ctx.Err())

	report()
	require.True(t, reported)
	require.ErrorIs(t, context.Cause(ctx), refusal)
}

// Each connection of a full copy asks for a permission right before it: the OpenVDDK probe and the copy separately
// (#466). A refused permission opens nothing.
func TestFullCopyAsksBeforeEachLogin(t *testing.T) {
	oldCopy := runFullCopy
	t.Cleanup(func() { runFullCopy = oldCopy })
	held := &logingate.HeldError{Message: "held"}
	for _, tc := range []struct {
		name     string
		provider api.DiskLibrary
		deny     error
		calls    []string
	}{
		{name: "OpenVDDK", provider: api.DISKLIBRARY_OPENVDDK, calls: []string{"authorize", "create", "connect", "size", "close", "authorize", "copy"}},
		{name: "VMware", provider: api.DISKLIBRARY_VMWARE, calls: []string{"authorize", "copy"}},
		{name: "denied", provider: api.DISKLIBRARY_OPENVDDK, deny: held, calls: []string{"authorize"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := fullCopyServer(t, tc.provider)
			device := filepath.Join(t.TempDir(), "disk")
			require.NoError(t, os.WriteFile(device, nil, 0o600))
			published := &publishCounter{Target: &target.DiskTarget{Disk: s.Disk, DeviceTarget: device}}
			disks := map[string]api.CursorDisk{"[ds] a.vmdk": {State: api.CursorComplete, ChangeID: "old/7"}}
			ctx := target.WithCursors(t.Context(), disks, func(context.Context, string, string) error { return nil })

			f := &fakeExport{size: 8192}
			f.install(t)
			ctx = logingate.With(ctx, recordingGate{calls: &f.calls, deny: tc.deny})
			runFullCopy = func(context.Context, string, string, string, int64, int64, bool, string, func(string, bool)) error {
				f.calls = append(f.calls, "copy")
				return nil
			}

			err := s.SyncToTarget(ctx, published, false, func(string, bool) {})
			require.Equal(t, tc.calls, f.calls)
			if tc.deny != nil {
				require.ErrorIs(t, err, held)
				return
			}

			require.NoError(t, err)
		})
	}
}
