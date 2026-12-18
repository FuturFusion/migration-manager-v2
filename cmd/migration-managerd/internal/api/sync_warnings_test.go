package api

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/migration/endpoint/mock"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// createStatusSource creates a source with the connectivity status. A status other than OK comes from the basic
// connectivity check of the endpoint.
func createStatusSource(t *testing.T, d *Daemon, name string, sourceType api.SourceType, status api.ExternalConnectivityStatus) migration.Source {
	t.Helper()

	props, err := json.Marshal(map[string]string{
		"endpoint":            "https://" + name,
		"username":            "admin",
		"password":            "secret",
		"connectivity_status": string(status),
	})
	require.NoError(t, err)

	src, err := d.source.Create(t.Context(), migration.Source{
		Name:       name,
		SourceType: sourceType,
		Properties: props,
		EndpointFunc: func(api.Source) (migration.SourceEndpoint, error) {
			return &mock.SourceEndpointMock{
				DoBasicConnectivityCheckFunc: func() (api.ExternalConnectivityStatus, *x509.Certificate) { return status, nil },
			}, nil
		},
	})
	require.NoError(t, err)
	require.Equal(t, status, src.GetExternalConnectivityStatus())

	return src
}

// sourceUnavailable returns the messages of the SourceUnavailable warnings by entity.
func sourceUnavailable(t *testing.T, d *Daemon) map[string][]string {
	t.Helper()

	out := map[string][]string{}
	for _, w := range syncWarningsMatching(t, d, func(w migration.Warning) bool { return w.Type == api.SourceUnavailable }) {
		require.Equal(t, 1, w.Count, w.Entity)
		out[w.Entity] = append(out[w.Entity], w.Messages...)
	}

	return out
}

func TestSyncAllSourcesWarnsAboutUnavailableSources(t *testing.T) {
	origSource := source.NewVMSource
	t.Cleanup(func() { source.NewVMSource = origSource })

	d := daemonSetup(t)
	createStatusSource(t, d, "vc-ok", api.SOURCETYPE_VMWARE, api.EXTERNALCONNECTIVITYSTATUS_OK)
	createStatusSource(t, d, "vc-down", api.SOURCETYPE_VMWARE, api.EXTERNALCONNECTIVITYSTATUS_CANNOT_CONNECT)
	createStatusSource(t, d, "vc-refused", api.SOURCETYPE_VMWARE, api.EXTERNALCONNECTIVITYSTATUS_AUTH_ERROR)
	createStatusSource(t, d, "nsx-auth", api.SOURCETYPE_NSX_T, api.EXTERNALCONNECTIVITYSTATUS_AUTH_ERROR)

	// A login-refused source keeps its warnings unchanged.
	_, err := d.warning.Emit(t.Context(), migration.NewSyncWarning(api.InstanceImportFailed, "vc-refused", "earlier warning"))
	require.NoError(t, err)

	vm := createInventoryInstance(t, d, "vc-ok", "vm1", "vm-1", "n1")
	fetched := vm
	fetched.Properties.Description = "changed on the source"
	network := createInventoryNetwork(t, d, "vc-ok", "n1", api.NetworkPlacement{})

	connect, disconnect := trackSourceConnections(t)
	source.NewVMSource = func(s api.Source) (source.Source, error) {
		require.Equal(t, "vc-ok", s.Name, "only the source with connectivity OK is fetched")
		return &source.SourceMock{
			TimeoutFunc:    func() time.Duration { return time.Minute },
			ConnectFunc:    connect,
			DisconnectFunc: disconnect,
			GetAllVMsFunc: func(context.Context, ...string) (migration.Instances, migration.Networks, migration.Warnings, error) {
				return migration.Instances{fetched}, migration.Networks{network}, nil, nil
			},
		}, nil
	}

	require.NoError(t, d.trySyncAllSources(t.Context()))

	got, err := d.instance.GetByUUID(t.Context(), vm.UUID)
	require.NoError(t, err)
	require.Equal(t, "changed on the source", got.Properties.Description)

	require.Equal(t, map[string][]string{
		"vc-down":  {`status: "Cannot connect"`},
		"nsx-auth": {`status: "Authentication error"`},
	}, sourceUnavailable(t, d))

	refused := syncWarningsMatching(t, d, func(w migration.Warning) bool { return w.Entity == "vc-refused" })
	require.Len(t, refused, 1)
	require.Equal(t, api.InstanceImportFailed, refused[0].Type)
	require.Equal(t, []string{"earlier warning"}, refused[0].Messages)
	require.Equal(t, 1, refused[0].Count)
}

func TestSyncAllSourcesPrunesTheWarningOfARecoveredSource(t *testing.T) {
	origSource := source.NewVMSource
	t.Cleanup(func() { source.NewVMSource = origSource })

	d := daemonSetup(t)
	createStatusSource(t, d, "vc-a", api.SOURCETYPE_VMWARE, api.EXTERNALCONNECTIVITYSTATUS_OK)
	createStatusSource(t, d, "vc-b", api.SOURCETYPE_VMWARE, api.EXTERNALCONNECTIVITYSTATUS_CANNOT_CONNECT)

	// At the last sync, vc-a had the status that vc-b has now.
	_, err := d.warning.Emit(t.Context(), migration.NewSyncWarning(api.SourceUnavailable, "vc-a", `status: "Cannot connect"`))
	require.NoError(t, err)

	vm := createInventoryInstance(t, d, "vc-a", "vm1", "vm-1", "n1")
	network := createInventoryNetwork(t, d, "vc-a", "n1", api.NetworkPlacement{})
	connect, disconnect := trackSourceConnections(t)
	source.NewVMSource = func(s api.Source) (source.Source, error) {
		require.Equal(t, "vc-a", s.Name)
		return &source.SourceMock{
			TimeoutFunc:    func() time.Duration { return time.Minute },
			ConnectFunc:    connect,
			DisconnectFunc: disconnect,
			GetAllVMsFunc: func(context.Context, ...string) (migration.Instances, migration.Networks, migration.Warnings, error) {
				return migration.Instances{vm}, migration.Networks{network}, nil, nil
			},
		}, nil
	}

	// No source is login-refused, so no source is skipped.
	require.NoError(t, d.trySyncAllSources(t.Context()))

	require.Equal(t, map[string][]string{"vc-b": {`status: "Cannot connect"`}}, sourceUnavailable(t, d))
}

func TestSyncAllSourcesReportsAnUnavailableVROpsSourceOnce(t *testing.T) {
	origSource := source.NewVMSource
	t.Cleanup(func() { source.NewVMSource = origSource })

	d := daemonSetup(t)
	createStatusSource(t, d, "vc-ok", api.SOURCETYPE_VMWARE, api.EXTERNALCONNECTIVITYSTATUS_OK)
	createStatusSource(t, d, "ops", api.SOURCETYPE_VROPS, api.EXTERNALCONNECTIVITYSTATUS_CANNOT_CONNECT)

	vm := createInventoryInstance(t, d, "vc-ok", "vm1", "vm-1", "n1")
	network := createInventoryNetwork(t, d, "vc-ok", "n1", api.NetworkPlacement{})
	connect, disconnect := trackSourceConnections(t)
	source.NewVMSource = func(api.Source) (source.Source, error) {
		return &source.SourceMock{
			TimeoutFunc:    func() time.Duration { return time.Minute },
			ConnectFunc:    connect,
			DisconnectFunc: disconnect,
			GetAllVMsFunc: func(context.Context, ...string) (migration.Instances, migration.Networks, migration.Warnings, error) {
				return migration.Instances{vm}, migration.Networks{network}, nil, nil
			},
		}, nil
	}

	require.NoError(t, d.trySyncAllSources(t.Context()))

	// The vROps monitoring reports the status; the source filter does not report it a second time.
	status := 0
	for _, w := range syncWarningsMatching(t, d, func(w migration.Warning) bool { return w.Type == api.SourceUnavailable && w.Entity == "ops" }) {
		for _, msg := range w.Messages {
			if msg == `status: "Cannot connect"` {
				status += w.Count
			}
		}
	}

	require.Equal(t, 1, status)
}

func TestSyncOneSourceWarnsUnderTheUnavailableNSXSource(t *testing.T) {
	origSource := source.NewVMSource
	t.Cleanup(func() { source.NewVMSource = origSource })

	d := daemonSetup(t)
	src := createInventorySource(t, d, "src")
	createStatusSource(t, d, "nsx-auth", api.SOURCETYPE_NSX_T, api.EXTERNALCONNECTIVITYSTATUS_AUTH_ERROR)

	vm := createInventoryInstance(t, d, "src", "vm1", "vm-1", "n-1")
	props, err := json.Marshal(map[string]string{"segment_id": "/infra/segments/one"})
	require.NoError(t, err)
	network := migration.Network{
		UUID:             uuid.New(),
		Type:             api.NETWORKTYPE_VMWARE_DISTRIBUTED_NSX,
		SourceSpecificID: "n-1",
		Location:         "/net/n-1",
		Source:           "src",
		Properties:       props,
	}

	connect, disconnect := trackSourceConnections(t)
	origLookup := asVMwareForLookup
	t.Cleanup(func() { asVMwareForLookup = origLookup })
	asVMwareForLookup = func(source.Source) (nsxManagerReader, bool) {
		return managerReaderFunc(func(context.Context) (string, error) { return "", nil }), true
	}

	source.NewVMSource = func(api.Source) (source.Source, error) {
		return &source.SourceMock{
			TimeoutFunc:    func() time.Duration { return time.Minute },
			ConnectFunc:    connect,
			DisconnectFunc: disconnect,
			GetAllVMsFunc: func(context.Context, ...string) (migration.Instances, migration.Networks, migration.Warnings, error) {
				return migration.Instances{vm}, migration.Networks{network}, nil, nil
			},
		}, nil
	}

	require.NoError(t, d.syncOneSource(t.Context(), src))

	require.Equal(t, map[string][]string{"nsx-auth": {`status: "Authentication error"`}}, sourceUnavailable(t, d))
}
