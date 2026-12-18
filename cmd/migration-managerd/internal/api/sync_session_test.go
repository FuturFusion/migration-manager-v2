package api

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"net/url"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi"
	"github.com/vmware/govmomi/property"
	"github.com/vmware/govmomi/simulator"
	"github.com/vmware/govmomi/vim25/mo"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/internal/testcert"
	"github.com/FuturFusion/migration-manager/shared/api"
)

type observedSource struct {
	source.Source
	observe func()
}

func (s observedSource) GetAllVMs(ctx context.Context, ids ...string) (migration.Instances, migration.Networks, migration.Warnings, error) {
	s.observe()
	return s.Source.GetAllVMs(ctx, ids...)
}

func TestVMwareSourceSessions(t *testing.T) {
	ctx := t.Context()
	model := simulator.VPX()
	model.Machine = 0
	require.NoError(t, model.Create())
	defer model.Remove()

	cert, err := tls.X509KeyPair(testcert.LocalhostCert, testcert.LocalhostKey)
	require.NoError(t, err)
	model.Service.TLS = &tls.Config{Certificates: []tls.Certificate{cert}}
	model.Service.Listen = &url.URL{Host: "127.0.0.1:0", User: url.UserPassword("user", "pass")}
	server := model.Service.NewServer()
	defer server.Close()

	observer, err := govmomi.NewClient(ctx, server.URL, true)
	require.NoError(t, err)
	defer func() { require.NoError(t, observer.Logout(ctx)) }()

	sessions := func() []string {
		t.Helper()
		var manager mo.SessionManager
		err := property.DefaultCollector(observer.Client).RetrieveOne(ctx, *observer.ServiceContent.SessionManager, []string{"sessionList"}, &manager)
		require.NoError(t, err)
		keys := make([]string, 0, len(manager.SessionList))
		for _, session := range manager.SessionList {
			keys = append(keys, session.Key)
		}

		return keys
	}

	baseline := sessions()
	require.NotEmpty(t, baseline)

	endpoint := *server.URL
	endpoint.User = nil
	props, err := json.Marshal(api.VMwareProperties{
		Endpoint:                            endpoint.String(),
		Username:                            "user",
		Password:                            "pass",
		ServerCertificate:                   cert.Certificate[0],
		TrustedServerCertificateFingerprint: testcert.LocalhostCertFingerprint,
		ConnectivityStatus:                  api.EXTERNALCONNECTIVITYSTATUS_OK,
	})
	require.NoError(t, err)
	d := daemonSetup(t)
	src, err := d.source.Create(ctx, migration.Source{Name: "vc", SourceType: api.SOURCETYPE_VMWARE, Properties: props})
	require.NoError(t, err)

	client, err := source.NewVMSource(src.ToAPI())
	require.NoError(t, err)
	closer, ok := client.(interface{ Close() })
	require.True(t, ok)
	closer.Close()
	require.ElementsMatch(t, baseline, sessions())
	require.NoError(t, client.Connect(ctx))
	require.Len(t, sessions(), len(baseline)+1)
	closer.Close()
	require.False(t, client.IsConnected())
	require.ElementsMatch(t, baseline, sessions())

	original := source.NewVMSource
	t.Cleanup(func() { source.NewVMSource = original })
	observations := 0
	source.NewVMSource = func(s api.Source) (source.Source, error) {
		client, err := original(s)
		if err != nil {
			return nil, err
		}

		return observedSource{client, func() {
			require.Len(t, sessions(), len(baseline)+1)
			observations++
		}}, nil
	}

	for i := range 3 {
		require.NoError(t, d.syncOneSource(ctx, src))
		require.Equal(t, 2*i+1, observations)
		require.ElementsMatch(t, baseline, sessions())
		require.NoError(t, d.trySyncAllSources(ctx))
		require.Equal(t, 2*i+2, observations)
		require.ElementsMatch(t, baseline, sessions())
	}
}
