package api

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"testing"

	incusAPI "github.com/lxc/incus/v7/shared/api"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/target"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// A volume that another owner took over after the VM delete is no longer this entry's duty (#507). Both recoveries
// retry like after any other volume failure, and the next pass, with the VM gone, removes the volumes that are still
// owned. The shape is the large-Windows one: a Windows VM with a 100 GiB root disk and two thin data disks of 5 TB and 4 TB.
func TestWorkerWrappedVolumeRefusalRetries(t *testing.T) {
	for _, tc := range []struct {
		name    string
		path    string
		foreign bool
	}{
		{name: "stranded, name freed", path: "stranded"},
		{name: "stranded, name still foreign", path: "stranded", foreign: true},
		{name: "deadline", path: "deadline"},
		{name: "deadline, name still foreign", path: "deadline", foreign: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, it := newCreationFixture(t)
			d := f.d
			ctx := t.Context()
			inst, err := d.instance.GetByUUID(ctx, f.vm1)
			require.NoError(t, err)
			inst.Properties.OS = "windows"
			inst.Properties.OSDescription = "Microsoft Windows Server 2022 (64-bit)"
			inst.Properties.Disks = []api.InstancePropertiesDisk{
				{Name: "root", Capacity: 100 << 30, Supported: true, BackgroundImportVerified: true},
				{Name: "data1", Capacity: 5_000_000_000_000, Supported: true, BackgroundImportVerified: true},
				{Name: "data2", Capacity: 4_000_000_000_000, Supported: true, BackgroundImportVerified: true},
			}

			require.NoError(t, d.instance.Update(ctx, inst, true))
			name := inst.GetName()
			q := *f.entry(t, f.vm1)
			q.Placement.StoragePools = map[string]string{"root": "default", "data1": "data", "data2": "data"}
			require.NoError(t, d.queue.Update(ctx, &q))
			owner, err := target.OwnerOf(q)
			require.NoError(t, err)

			// The first data volume has a new owner; the second one is still ours.
			refused := &target.VolumeCleanupError{Err: fmt.Errorf("Volume %q owner mismatch: %w", name+"-disk1", target.ErrOwnershipRefused)}
			owned := target.OwnedVolume{Pool: "data", Location: "member", Name: name + "-disk2"}
			remaining := []target.OwnedVolume{owned}
			var deleted []string
			var calls []any
			it.GetInstanceFunc = func(got string) (*incusAPI.Instance, string, error) {
				require.Equal(t, name, got)
				vm := &incusAPI.Instance{}
				vm.Name = got
				vm.Location = "member"
				vm.Config = map[string]string{"user.migration_owner": owner.ID}
				return vm, "", nil
			}

			it.CleanupVMFunc = func(_ context.Context, got string, gotOwner target.Owner, worker bool) error {
				require.Equal(t, name, got)
				require.Equal(t, owner, gotOwner)
				require.False(t, worker)
				return refused
			}

			it.FindOwnedVolumesFunc = func(_ context.Context, got target.Owner) ([]target.OwnedVolume, error) {
				require.Equal(t, owner, got)
				calls = append(calls, "find")
				return remaining, nil
			}

			it.DeleteOwnedVolumeFunc = func(_ context.Context, got target.Owner, vol target.OwnedVolume) error {
				require.Equal(t, owner, got)
				require.Equal(t, owned, vol)
				calls = append(calls, "delete")
				deleted = append(deleted, vol.Name)
				remaining = nil
				return nil
			}

			gone := func(string) (*incusAPI.Instance, string, error) {
				return nil, "", incusAPI.StatusErrorf(http.StatusNotFound, "gone")
			}

			if tc.path == "stranded" {
				var creation []migration.Instance
				var creationErr error
				it.CleanupCreationVolumesFunc = func(_ context.Context, got migration.Instance, _ api.Placement, gotOwner target.Owner, location string) error {
					require.Equal(t, owner, gotOwner)
					require.Empty(t, location)
					creation = append(creation, got)
					return creationErr
				}

				require.NoError(t, d.reconcileStrandedCreations(ctx, true))
				entry := f.entry(t, f.vm1)
				require.Equal(t, api.MIGRATIONSTATUS_CREATING, entry.MigrationStatus)
				require.Equal(t, strandedRetryPrefix+refused.Error(), entry.MigrationStatusMessage)
				require.Contains(t, d.strandedCreations, f.vm1)
				require.Empty(t, creation)
				require.Empty(t, deleted)
				require.Len(t, it.CleanupVMCalls(), 1)

				it.GetInstanceFunc = gone
				if tc.foreign {
					creationErr = fmt.Errorf("Volume %q owner mismatch: %w", name+"-disk1", target.ErrOwnershipRefused)
				}

				require.NoError(t, d.reconcileStrandedCreations(ctx, true))
				require.Equal(t, []string{owned.Name}, deleted)
				require.Len(t, creation, 1)
				require.Len(t, creation[0].Properties.Disks, 3)
				require.Len(t, it.CleanupVMCalls(), 1)
				require.Empty(t, d.strandedCreations)
				entry = f.entry(t, f.vm1)
				if tc.foreign {
					require.Equal(t, api.MIGRATIONSTATUS_ERROR, entry.MigrationStatus)
					require.Equal(t, strandedRefusedPrefix+creationErr.Error(), entry.MigrationStatusMessage)
				} else {
					require.Equal(t, api.MIGRATIONSTATUS_WAITING, entry.MigrationStatus)
					require.Equal(t, migration.IMPORTSTAGE_BACKGROUND, entry.ImportStage)
				}

				return
			}

			type update struct {
				status api.MigrationStatusType
				stage  migration.ImportStage
			}

			q.MigrationStatus = api.MIGRATIONSTATUS_POST_IMPORT
			q.ImportStage = migration.IMPORTSTAGE_COMPLETE
			var creationErr error
			it.CleanupCreationVolumesFunc = func(_ context.Context, got migration.Instance, placement api.Placement, gotOwner target.Owner, location string) error {
				require.Equal(t, owner, gotOwner)
				require.Equal(t, q.Placement, placement)
				require.Empty(t, location)
				require.Len(t, got.Properties.Disks, 3)
				calls = append(calls, "creation")
				return creationErr
			}

			run := func() error {
				calls = nil
				return resetDeadlineTarget(ctx, it, *inst, q, slog.Default(), func() error {
					calls = append(calls, "validate")
					return nil
				}, func() {
					calls = append(calls, "commit")
				}, func(status api.MigrationStatusType, _ string, stage migration.ImportStage, _ *string) error {
					calls = append(calls, update{status: status, stage: stage})
					return nil
				})
			}

			err = run()
			require.ErrorIs(t, err, target.ErrOwnershipRefused)
			require.Equal(t, []any{"validate"}, calls)
			require.Empty(t, deleted)
			require.Len(t, it.CleanupVMCalls(), 1)

			it.GetInstanceFunc = gone
			want := update{status: api.MIGRATIONSTATUS_WAITING, stage: migration.IMPORTSTAGE_BACKGROUND}
			if tc.foreign {
				// The replaced volume still holds the reconstructed name: the reset stops visibly instead of a creation that
				// would fail on that name again and again.
				creationErr = fmt.Errorf("Volume %q owner mismatch: %w", name+"-disk1", target.ErrOwnershipRefused)
				err = run()
				require.ErrorIs(t, err, target.ErrOwnershipRefused)
				want = update{status: api.MIGRATIONSTATUS_ERROR, stage: migration.IMPORTSTAGE_COMPLETE}
			} else {
				require.NoError(t, run())
			}

			require.Equal(t, []any{"commit", "validate", "find", "delete", "creation", want}, calls)
			require.Equal(t, []string{owned.Name}, deleted)
			require.Len(t, it.CleanupVMCalls(), 1)
		})
	}
}
