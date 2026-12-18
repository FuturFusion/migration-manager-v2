package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	incusAPI "github.com/lxc/incus/v7/shared/api"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/target"
	"github.com/FuturFusion/migration-manager/shared/api"
)

func TestCreateTargetVMAbsentVolumes(t *testing.T) {
	const warning = "Could not complete the search for leftover migration volumes. Continuing with target instance creation."
	const lookupFailure = `Failed to check for instance "new-vm" on target "cluster": `
	const cleanupFailure = `Failed to delete the volumes left by an earlier attempt of instance "new-vm" on target "cluster": `
	missing := incusAPI.StatusErrorf(http.StatusNotFound, "missing")
	denied := incusAPI.StatusErrorf(http.StatusForbidden, "access denied")
	incomplete := fmt.Errorf("Could not read pool data: %w", target.ErrInspectionIncomplete)
	badDefinition := errors.New("invalid disk")
	unavailable := errors.New("storage unavailable")
	busy := errors.New("volume is busy")
	invalid := migration.ErrValidation("Cannot identify target owner without a token and instance UUID")
	first := target.OwnedVolume{Pool: "data", Location: "member1", Name: "new-vm-disk2"}
	second := target.OwnedVolume{Pool: "other", Location: "member2", Name: "new-vm-disk3"}

	for _, tc := range []struct {
		name          string
		disabled      bool
		invalidOwner  bool
		definitionErr error
		lookupErr     error
		volumes       []target.OwnedVolume
		findErr       error
		deleteErr     error
		holdLock      bool
		wantCalls     []string
		wantErr       error
		wantPrefix    string
		warnings      int
	}{
		{
			name: "cleanup disabled", disabled: true, invalidOwner: true,
			wantCalls: []string{"define", "create"},
		},
		{
			name: "definition failed", definitionErr: badDefinition,
			wantCalls: []string{"define"}, wantErr: badDefinition, wantPrefix: "Failed to create instance definition: ",
		},
		{
			name: "invalid owner", invalidOwner: true,
			wantCalls: []string{"define"}, wantErr: invalid,
		},
		{
			name:      "VM present",
			wantCalls: []string{"define", "lookup", "create"},
		},
		{
			name: "lookup denied", lookupErr: denied,
			wantCalls: []string{"define", "lookup"}, wantErr: denied, wantPrefix: lookupFailure,
		},
		{
			name: "no leftovers", lookupErr: missing,
			wantCalls: []string{"define", "lookup", "find", "create"},
		},
		{
			name: "one leftover", lookupErr: missing, volumes: []target.OwnedVolume{first},
			wantCalls: []string{"define", "lookup", "find", "delete", "create"},
		},
		{
			name: "multiple pools and members", lookupErr: missing, volumes: []target.OwnedVolume{first, second}, holdLock: true,
			wantCalls: []string{"define", "lookup", "find", "delete", "delete", "create"},
		},
		{
			name: "incomplete search", lookupErr: missing, findErr: incomplete, warnings: 1,
			wantCalls: []string{"define", "lookup", "find", "create"},
		},
		{
			name: "search failed", lookupErr: missing, findErr: unavailable,
			wantCalls: []string{"define", "lookup", "find"}, wantErr: unavailable, wantPrefix: cleanupFailure,
		},
		{
			name: "search canceled", lookupErr: missing, findErr: context.Canceled,
			wantCalls: []string{"define", "lookup", "find"}, wantErr: context.Canceled, wantPrefix: cleanupFailure,
		},
		{
			name: "delete fails then succeeds", lookupErr: missing, volumes: []target.OwnedVolume{first}, deleteErr: busy,
			wantCalls: []string{"define", "lookup", "find", "delete"}, wantErr: busy, wantPrefix: cleanupFailure,
		},
		{
			name: "ownership changed", lookupErr: missing, volumes: []target.OwnedVolume{first}, deleteErr: target.ErrOwnershipRefused,
			wantCalls: []string{"define", "lookup", "find", "delete", "create"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := storageFixture(t, "")
			_, _ = startTestDaemon(t, f.d, nil, nil)
			id := f.vm(t, "source-vm", "src", "b1", true)
			entry := f.entry(t, id)
			entry.Placement.TargetProject = "project1"
			require.NoError(t, f.d.queue.Update(t.Context(), entry))
			owner, err := target.OwnerOf(*entry)
			require.NoError(t, err)
			remaining := tc.volumes
			deleteErr := tc.deleteErr

			run := func(wantErr error, prefix string, wantCalls ...string) {
				t.Helper()
				states, err := f.admit(t)
				require.NoError(t, err)
				s := states["b1"]
				require.Contains(t, s.QueueEntries, id)
				tgt := s.Targets[id]
				require.Equal(t, 1, f.d.target.GetCachedCreations(tgt.Name))
				q := s.QueueEntries[id]
				if tc.invalidOwner {
					q.SecretToken = uuid.Nil
				}

				it := newTrackedTarget(t)
				useReleaseTargets(t, it)
				it.GetNameFunc = func() string { return "cluster" }
				var calls []string
				it.CreateVMDefinitionFunc = func(migration.Instance, migration.Networks, migration.QueueEntry, string, string, api.MigrationNetworkPlacement) (incusAPI.InstancesPost, error) {
					require.Len(t, it.SetProjectCalls(), 1)
					require.Equal(t, "project1", it.SetProjectCalls()[0].Project)
					calls = append(calls, "define")
					return incusAPI.InstancesPost{Name: "new-vm"}, tc.definitionErr
				}

				it.GetInstanceFunc = func(name string) (*incusAPI.Instance, string, error) {
					require.Equal(t, "new-vm", name)
					calls = append(calls, "lookup")
					if tc.lookupErr != nil {
						return nil, "", tc.lookupErr
					}

					return &incusAPI.Instance{}, "", nil
				}

				checkVolumeCall := func(ctx context.Context, got target.Owner) {
					t.Helper()
					require.True(t, it.IsConnected())
					require.Equal(t, owner, got)
					require.Same(t, it.ConnectCalls()[0].Ctx, ctx)
					_, ok := ctx.Deadline()
					require.True(t, ok)
					require.NoError(t, ctx.Err())
				}

				it.FindOwnedVolumesFunc = func(ctx context.Context, got target.Owner) ([]target.OwnedVolume, error) {
					checkVolumeCall(ctx, got)
					calls = append(calls, "find")
					return remaining, tc.findErr
				}

				// Hold the lock until the last delete. Bound the wait if cleanup tries to take it.
				var unlock func()
				if tc.holdLock {
					vmCreateLock.Lock(tgt.Name)
					release := func() { vmCreateLock.Unlock(tgt.Name) }
					timer := time.AfterFunc(5*time.Second, release)
					unlock = sync.OnceFunc(func() {
						if timer.Stop() {
							release()
						} else {
							t.Error("Volume cleanup waited for the creation lock")
						}
					})
					defer unlock()
				}

				it.DeleteOwnedVolumeFunc = func(ctx context.Context, got target.Owner, vol target.OwnedVolume) error {
					checkVolumeCall(ctx, got)
					calls = append(calls, "delete")
					require.NotEmpty(t, remaining)
					require.Equal(t, remaining[0], vol)
					if deleteErr == nil {
						remaining = remaining[1:]
					}

					if unlock != nil && len(remaining) == 0 {
						unlock()
					}

					return deleteErr
				}

				it.CreateNewVMFunc = func(context.Context, migration.Instance, incusAPI.InstancesPost, api.Placement, string) (func(context.Context) error, func(target.Target), error) {
					calls = append(calls, "create")
					return func(context.Context) error { return nil }, func(target.Target) {}, nil
				}

				it.SetupVMFunc = func(context.Context, migration.Instance, incusAPI.InstancesPost, api.Placement) error { return nil }
				it.CheckIncusAgentFunc = func(context.Context, string) error { return nil }

				logs := captureLogs(t)
				err = f.d.createTargetVM(t.Context(), s.Batch, s.Instances[id], tgt, s.Sources[id], q, nil, s.Windows, !tc.disabled, "worker")
				require.Equal(t, wantCalls, calls)
				require.Zero(t, f.d.target.GetCachedCreations(tgt.Name))
				stored := f.entry(t, id)
				if wantErr != nil {
					require.ErrorIs(t, err, wantErr)
					message := prefix + wantErr.Error()
					require.EqualError(t, err, message)
					require.Equal(t, api.MIGRATIONSTATUS_WAITING, stored.MigrationStatus)
					require.Equal(t, message, stored.MigrationStatusMessage)
					if tc.invalidOwner {
						require.Equal(t, wantErr, err)
					}
				} else {
					require.NoError(t, err)
					require.Equal(t, api.MIGRATIONSTATUS_IDLE, stored.MigrationStatus)
					require.Same(t, it.ConnectCalls()[0].Ctx, it.CreateNewVMCalls()[0].Ctx)
				}

				require.NotContains(t, logs.String(), owner.Token)
				require.NotContains(t, logs.String(), owner.ID)
				decoder := json.NewDecoder(logs)
				warnings := 0
				for decoder.More() {
					var record map[string]any
					require.NoError(t, decoder.Decode(&record))
					if record["level"] == "WARN" && record["method"] == "createTargetVM" {
						warnings++
						require.Equal(t, warning, record["msg"])
						require.Equal(t, "new-vm", record["name"])
						require.Equal(t, "project1", record["project"])
						require.Equal(t, incomplete.Error(), record["err"])
					}
				}

				require.Equal(t, tc.warnings, warnings)
			}

			run(tc.wantErr, tc.wantPrefix, tc.wantCalls...)
			if deleteErr != nil {
				require.Equal(t, tc.volumes, remaining)
			}

			if deleteErr == busy {
				deleteErr = nil
				run(nil, "", "define", "lookup", "find", "delete", "create")
			}

			if deleteErr == nil {
				require.Empty(t, remaining)
			}
		})
	}
}
