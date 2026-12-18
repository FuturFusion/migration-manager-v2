package api

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	incusAPI "github.com/lxc/incus/v7/shared/api"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/internal/target"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// A scriptlet error keeps the stored placement. An unreachable target defers configuration.
func TestFinalChecksPlacementAndTargetErrorsConcernTheirOwnEntry(t *testing.T) {
	for _, tc := range []struct {
		name      string
		scriptlet string
		targetErr error
		want      api.MigrationStatusType
	}{
		{
			// #265: a scriptlet error after the copy keeps the stored placement; it is no CONFLICT.
			name:      "scriptlet error",
			scriptlet: "def placement(instance, batch):\n\tfail('no placement')",
			want:      api.MIGRATIONSTATUS_WORKER_DONE,
		},
		{
			name:      "unreachable target",
			targetErr: errors.New("Target is down"),
			want:      api.MIGRATIONSTATUS_WORKER_DONE,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := daemonSetup(t)
			src := createInventorySource(t, d, "src")
			vm := createInventoryInstance(t, d, src.Name, "vm", "vm-1")
			batch := migration.Batch{
				Name:              "batch",
				Defaults:          api.BatchDefaults{Placement: api.BatchPlacement{Target: "tgt", TargetProject: "default", StoragePool: "default"}},
				Status:            api.BATCHSTATUS_DEFINED,
				IncludeExpression: "true",
				Config: api.BatchConfig{
					PlacementScriptlet:       tc.scriptlet,
					BackgroundSyncInterval:   api.AsDuration(10 * time.Minute),
					FinalBackgroundSyncLimit: api.AsDuration(10 * time.Minute),
				},
			}

			_, err := d.batch.Create(t.Context(), batch)
			require.NoError(t, err)

			tgt := migration.Target{Name: "tgt", TargetType: api.TARGETTYPE_INCUS, Properties: json.RawMessage(`{"endpoint": "bar", "create_limit": 5, "connection_timeout": "30s", "connectivity_status":"OK"}`)}
			_, err = d.target.Create(t.Context(), tgt)
			require.NoError(t, err)

			// Give the stored placement a distinct project in the scriptlet failure case.
			fresh := vm
			fresh.Properties.Description = "changed on the source"
			defaults := batch
			if tc.scriptlet != "" {
				defaults.Defaults.Placement.TargetProject = "stored"
			}

			defaults.Config.PlacementScriptlet = ""
			placement, err := d.batch.DeterminePlacement(t.Context(), fresh, migration.Networks{}, defaults, migration.Windows{})
			require.NoError(t, err)

			q, err := d.queue.CreateEntry(t.Context(), migration.QueueEntry{
				InstanceUUID:    vm.UUID,
				BatchName:       "batch",
				MigrationStatus: api.MIGRATIONSTATUS_WORKER_DONE,
				ImportStage:     migration.IMPORTSTAGE_FINAL,
				SecretToken:     uuid.New(),
				Placement:       *placement,
			})
			require.NoError(t, err)

			_, err = d.batch.UpdateStatusByName(t.Context(), batch.Name, api.BATCHSTATUS_RUNNING, string(api.BATCHSTATUS_RUNNING))
			require.NoError(t, err)
			state, err := d.queueHandler.GetMigrationState(t.Context(), api.BATCHSTATUS_RUNNING, api.MIGRATIONSTATUS_WORKER_DONE)
			require.NoError(t, err)
			original := state.Queue()[vm.UUID].Placement
			require.Equal(t, q.Placement.TargetProject, original.TargetProject)

			origSource := source.NewVMSource
			origTarget := target.NewTarget
			t.Cleanup(func() {
				source.NewVMSource = origSource
				target.NewTarget = origTarget
			})

			source.NewVMSource = func(api.Source) (source.Source, error) {
				return &source.SourceMock{
					TimeoutFunc: func() time.Duration { return time.Minute },
					ConnectFunc: func(context.Context) error { return nil },
					GetAllVMsFunc: func(context.Context, ...string) (migration.Instances, migration.Networks, migration.Warnings, error) {
						return migration.Instances{fresh}, nil, nil, nil
					},
					DisconnectFunc: func(context.Context) error { return nil },
				}, nil
			}

			// The target holds the migrated VM in the stored placement, so the target check passes.
			pools := []string{}
			for _, pool := range placement.StoragePools {
				pools = append(pools, pool)
			}

			target.NewTarget = func(api.Target) (target.Target, error) {
				return &target.TargetMock{
					TimeoutFunc:    func() time.Duration { return time.Second },
					GetNameFunc:    func() string { return "tgt" },
					ConnectFunc:    func(context.Context) error { return tc.targetErr },
					DisconnectFunc: func(context.Context) error { return nil },
					GetDetailsFunc: func(context.Context) (*target.IncusDetails, error) {
						return &target.IncusDetails{
							Name:                    "tgt",
							Projects:                []string{placement.TargetProject},
							StoragePools:            pools,
							NetworksByProject:       map[string][]incusAPI.Network{placement.TargetProject: {}},
							InstancesByProject:      map[string][]string{placement.TargetProject: {fresh.GetName()}},
							DefaultProfileByProject: map[string]target.DefaultProfileResult{placement.TargetProject: {HasNIC: true}},
						}, nil
					},
				}, nil
			}

			require.NoError(t, d.finalSourceAndTargetChecks(t.Context(), state))
			stored, err := d.queue.GetByInstanceUUID(t.Context(), vm.UUID)
			require.NoError(t, err)
			require.Equal(t, tc.want, stored.MigrationStatus)
			require.Equal(t, original, stored.Placement)
			if tc.targetErr != nil {
				require.NotContains(t, state.Queue(), vm.UUID)
			} else {
				require.Contains(t, state.Queue(), vm.UUID)
			}
		})
	}
}
