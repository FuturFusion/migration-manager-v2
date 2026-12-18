package migration_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/migration/repo/mock"
	"github.com/FuturFusion/migration-manager/shared/api"
)

func TestInstanceOverrideArchitecture548(t *testing.T) {
	tests := []struct {
		name   string
		arch   string
		denied bool
	}{
		{name: "internal parent", arch: "x/../y", denied: true},
		{name: "leading parent", arch: "../x", denied: true},
		{name: "uppercase", arch: "X86_64", denied: true},
		{name: "trailing separator", arch: "x86_64/", denied: true},
		{name: "x86_64", arch: "x86_64"},
		{name: "aarch64", arch: "aarch64"},
		{name: "amd64 alias", arch: "amd64"},
		{name: "remove override", arch: ""},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			instance := migration.Instance{
				UUID: uuidA, Source: "one",
				Properties: api.InstanceProperties{Location: "/one", OS: "ubuntu", OSDescription: "Ubuntu 24.04", InstancePropertiesConfigurable: api.InstancePropertiesConfigurable{Name: "one"}},
			}

			instance.Overrides.Architecture = "i686"
			repo := &mock.InstanceRepoMock{
				GetByUUIDFunc: func(ctx context.Context, id uuid.UUID) (*migration.Instance, error) {
					return &instance, nil
				},
				GetQueueEntryByUUIDFunc: func(ctx context.Context, id uuid.UUID) (*migration.QueueEntry, error) {
					return nil, migration.ErrNotFound
				},
				GetBatchesByUUIDFunc: func(ctx context.Context, id uuid.UUID) (migration.Batches, error) {
					return nil, nil
				},
				UpdateFunc: func(ctx context.Context, in migration.Instance) error {
					return nil
				},
			}

			svc := migration.NewInstanceService(repo)
			overrides := api.InstanceOverride{
				InstancePropertiesConfigurable: api.InstancePropertiesConfigurable{Architecture: tc.arch},
			}

			err := svc.UpdateOverride(context.Background(), uuidA, overrides)
			if tc.denied {
				var validationErr migration.ErrValidation
				require.ErrorAs(t, err, &validationErr)
				require.ErrorContains(t, err, fmt.Sprintf("Invalid instance override, architecture %q is not supported", tc.arch))
				require.Empty(t, repo.GetByUUIDCalls())
				require.Empty(t, repo.UpdateCalls())
				return
			}

			require.NoError(t, err)
			calls := repo.UpdateCalls()
			require.Len(t, calls, 1)
			require.Equal(t, tc.arch, calls[0].Instance.Overrides.Architecture)
		})
	}
}
