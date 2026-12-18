package migration_test

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	endpointMock "github.com/FuturFusion/migration-manager/internal/migration/endpoint/mock"
	"github.com/FuturFusion/migration-manager/internal/migration/repo/mock"
	"github.com/FuturFusion/migration-manager/shared/api"
)

func TestSourceService_PrepareUpdateDoesTheRemoteWork(t *testing.T) {
	var checks, updates int
	status := api.EXTERNALCONNECTIVITYSTATUS_OK
	repo := &mock.SourceRepoMock{
		UpdateFunc: func(ctx context.Context, name string, in migration.Source) error {
			updates++
			return nil
		},
	}

	src := migration.Source{
		ID:         1,
		Name:       "one",
		SourceType: api.SOURCETYPE_VMWARE,
		Properties: json.RawMessage(`{"endpoint":"endpoint.url","username":"user","password":"pass"}`),
		EndpointFunc: func(api.Source) (migration.SourceEndpoint, error) {
			return &endpointMock.SourceEndpointMock{
				ConnectFunc: func(ctx context.Context) error { return nil },
				DoBasicConnectivityCheckFunc: func() (api.ExternalConnectivityStatus, *x509.Certificate) {
					checks++
					return status, nil
				},
			}, nil
		},
	}

	sourceSvc := migration.NewSourceService(repo)

	// PrepareUpdate checks the endpoint and stores nothing.
	require.NoError(t, sourceSvc.PrepareUpdate(context.Background(), &src))
	require.Equal(t, 1, checks)
	require.Equal(t, 0, updates)
	require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_OK, src.GetExternalConnectivityStatus())

	// Update stores the source and makes no remote call.
	require.NoError(t, sourceSvc.Update(context.Background(), src.Name, &src, nil))
	require.Equal(t, 1, checks)
	require.Equal(t, 1, updates)

	// PrepareUpdate resets an earlier good status and checks the endpoint again.
	status = api.EXTERNALCONNECTIVITYSTATUS_CANNOT_CONNECT
	require.NoError(t, sourceSvc.PrepareUpdate(context.Background(), &src))
	require.Equal(t, 2, checks)
	require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_CANNOT_CONNECT, src.GetExternalConnectivityStatus())

	// PrepareUpdate refuses an invalid source before any remote call.
	invalid := src
	invalid.Name = ""
	require.Error(t, sourceSvc.PrepareUpdate(context.Background(), &invalid))
	require.Equal(t, 2, checks)
}

func TestTargetService_PrepareUpdateDoesTheRemoteWork(t *testing.T) {
	var checks, updates int
	status := api.EXTERNALCONNECTIVITYSTATUS_OK
	repo := &mock.TargetRepoMock{
		UpdateFunc: func(ctx context.Context, name string, in migration.Target) error {
			updates++
			return nil
		},
	}

	tgt := migration.Target{
		ID:         1,
		Name:       "one",
		TargetType: api.TARGETTYPE_INCUS,
		Properties: json.RawMessage(`{"endpoint": "endpoint.url", "tls_client_key": "key", "tls_client_cert": "cert", "connection_timeout": "10m"}`),
		EndpointFunc: func(api.Target) (migration.TargetEndpoint, error) {
			return &endpointMock.TargetEndpointMock{
				DisconnectFunc:             func(context.Context) error { return nil },
				ConnectFunc:                func(ctx context.Context) error { return nil },
				IsWaitingForOIDCTokensFunc: func() bool { return false },
				DoBasicConnectivityCheckFunc: func() (api.ExternalConnectivityStatus, *x509.Certificate) {
					checks++
					return status, nil
				},
			}, nil
		},
	}

	targetSvc := migration.NewTargetService(repo)

	// PrepareUpdate checks the endpoint and stores nothing.
	require.NoError(t, targetSvc.PrepareUpdate(context.Background(), &tgt))
	require.Equal(t, 1, checks)
	require.Equal(t, 0, updates)
	require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_OK, tgt.GetExternalConnectivityStatus())

	// Update stores the target and makes no remote call.
	require.NoError(t, targetSvc.Update(context.Background(), tgt.Name, &tgt))
	require.Equal(t, 1, checks)
	require.Equal(t, 1, updates)

	// PrepareUpdate resets an earlier good status and checks the endpoint again.
	status = api.EXTERNALCONNECTIVITYSTATUS_CANNOT_CONNECT
	require.NoError(t, targetSvc.PrepareUpdate(context.Background(), &tgt))
	require.Equal(t, 2, checks)
	require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_CANNOT_CONNECT, tgt.GetExternalConnectivityStatus())
}
