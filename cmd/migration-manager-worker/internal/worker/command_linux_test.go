package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/server/response"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/internal/worker"
	"github.com/FuturFusion/migration-manager/shared/api"
)

func TestConnectSourceRetriesAfterFailure(t *testing.T) {
	original := source.NewVMSource
	t.Cleanup(func() { source.NewVMSource = original })

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = response.SyncResponse(true, api.Instance{}).Render(w)
	}))
	defer server.Close()
	endpoint, err := url.Parse(server.URL)
	require.NoError(t, err)
	w := &Worker{endpoint: endpoint, uuid: "vm"}
	failure := errors.New("Connection failed")
	var clients []*source.SourceMock
	source.NewVMSource = func(api.Source) (source.Source, error) {
		client := &source.SourceMock{ConnectFunc: func(context.Context) error {
			require.Nil(t, w.source)
			if len(clients) == 1 {
				return failure
			}

			return nil
		}}
		clients = append(clients, client)
		return client, nil
	}

	raw, err := json.Marshal(api.Source{SourceType: api.SOURCETYPE_VMWARE})
	require.NoError(t, err)
	cmd := api.WorkerCommand{Command: api.WORKERCOMMAND_POST_IMPORT, SourceType: api.SOURCETYPE_VMWARE, Source: raw}
	require.ErrorIs(t, w.postImportTasks(t.Context(), cmd, worker.PostImportClonesOnly), failure)
	require.Nil(t, w.source)
	// The next pass connects again; what the preview does after the connection is not part of this test.
	_ = w.postImportTasks(t.Context(), cmd, worker.PostImportClonesOnly)
	require.Len(t, clients, 2)
	require.Len(t, clients[0].ConnectCalls(), 1)
	require.Len(t, clients[1].ConnectCalls(), 1)
	require.Same(t, clients[1], w.source)
}

// commandTestUUID is the instance UUID of the test workers that must get past the UUID check.
const commandTestUUID = "4f1d7d8e-0d3a-4d55-9a26-8c2c7d6a2b11"

func TestWorkerCommandFailures(t *testing.T) {
	tests := []struct {
		name    string
		command api.WorkerCommandType
	}{
		{"background connect", api.WORKERCOMMAND_IMPORT_DISKS},
		{"final connect", api.WORKERCOMMAND_FINALIZE_IMPORT},
		{"conversion", api.WORKERCOMMAND_POST_IMPORT},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			var updates []api.WorkerResponse
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/1.0/instances/" + commandTestUUID:
					_ = response.SyncResponse(true, api.Instance{}).Render(w)
				case "/internal/worker/" + commandTestUUID + "/:update":
					var update api.WorkerResponse
					err := json.NewDecoder(r.Body).Decode(&update)
					if err != nil {
						t.Error(err)
						_ = response.BadRequest(err).Render(w)
						return
					}

					mu.Lock()
					updates = append(updates, update)
					mu.Unlock()
					_ = response.EmptySyncResponse.Render(w)
				default:
					t.Errorf("Unexpected request %s", r.URL.Path)
					http.NotFound(w, r)
				}
			}))
			defer server.Close()

			endpoint, err := url.Parse(server.URL)
			require.NoError(t, err)
			worker := &Worker{endpoint: endpoint, uuid: commandTestUUID, logFile: filepath.Join(t.TempDir(), "worker.log")}
			cmd := api.WorkerCommand{Command: tc.command}
			if cmd.Command == api.WORKERCOMMAND_POST_IMPORT {
				// Fail inside the real conversion before touching the guest.
				worker.source = &source.SourceMock{}
				cmd.OSType = api.OSTYPE_FORTIGATE
				cmd.IncusAgent = &api.IncusAgentConfig{Features: &api.IncusAgentFeatures{}}
				done, err := worker.doPostImportTasks(context.Background(), cmd)
				require.Error(t, err)
				require.True(t, done)
			} else {
				// Missing source JSON fails before the first RUNNING update.
				reported, err := worker.importDisks(context.Background(), cmd)
				require.Error(t, err)
				require.False(t, reported)
			}

			mu.Lock()
			defer mu.Unlock()
			if cmd.Command == api.WORKERCOMMAND_POST_IMPORT {
				require.Len(t, updates, 2)
				require.Equal(t, cmd.Command, updates[0].Command)
				require.Equal(t, api.WORKERRESPONSE_RUNNING, updates[0].Status)
				require.Equal(t, "Cannot configure Incus agent on Fortigate", updates[1].StatusMessage)
			} else {
				require.Len(t, updates, 1)
			}

			last := updates[len(updates)-1]
			require.Equal(t, cmd.Command, last.Command)
			require.Equal(t, api.WORKERRESPONSE_FAILED, last.Status)
		})
	}
}

// A worker whose user.migration.uuid is not a UUID fails the import before any source call: it never powers off,
// cleans up or reads a VM that it could not identify.
func TestImportDisksRejectsInvalidWorkerUUID(t *testing.T) {
	original := source.NewVMSource
	t.Cleanup(func() { source.NewVMSource = original })
	source.NewVMSource = func(api.Source) (source.Source, error) {
		t.Error("The worker connected to the source")
		return nil, errors.New("Unexpected source connection")
	}

	for _, id := range []string{"", "vm"} {
		for _, command := range []api.WorkerCommandType{api.WORKERCOMMAND_IMPORT_DISKS, api.WORKERCOMMAND_FINALIZE_IMPORT} {
			for _, connected := range []bool{false, true} {
				t.Run(fmt.Sprintf("%q/%v/connected=%v", id, command, connected), func(t *testing.T) {
					var mu sync.Mutex
					var updates []api.WorkerResponse
					server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						if r.URL.Path != "/internal/worker/"+id+"/:update" {
							t.Errorf("Unexpected request %s", r.URL.Path)
							http.NotFound(w, r)
							return
						}

						var update api.WorkerResponse
						err := json.NewDecoder(r.Body).Decode(&update)
						if err != nil {
							t.Error(err)
							_ = response.BadRequest(err).Render(w)
							return
						}

						mu.Lock()
						updates = append(updates, update)
						mu.Unlock()
						_ = response.EmptySyncResponse.Render(w)
					}))
					defer server.Close()

					endpoint, err := url.Parse(server.URL)
					require.NoError(t, err)
					w := &Worker{endpoint: endpoint, uuid: id, logFile: filepath.Join(t.TempDir(), "worker.log")}
					if connected {
						// Every call of a mock without a function panics: the source is not used.
						w.source = &source.SourceMock{}
					}

					raw, err := json.Marshal(api.Source{SourceType: api.SOURCETYPE_VMWARE})
					require.NoError(t, err)
					cmd := api.WorkerCommand{Command: command, Location: "/dc/vm/" + commandTestUUID, SourceType: api.SOURCETYPE_VMWARE, Source: raw, DiskLibrary: api.DISKLIBRARY_OPENVDDK}
					reported, err := w.importDisks(t.Context(), cmd)
					require.ErrorContains(t, err, "Invalid user.migration.uuid")
					require.False(t, reported)

					mu.Lock()
					defer mu.Unlock()
					require.Len(t, updates, 1)
					require.Equal(t, api.WORKERRESPONSE_FAILED, updates[0].Status)
					require.Contains(t, updates[0].StatusMessage, "Invalid user.migration.uuid")
				})
			}
		}
	}
}

// The generation check stays the first check of an import: a worker of another migration generation reports that,
// also when its instance UUID is not valid.
func TestImportDisksChecksGenerationBeforeUUID(t *testing.T) {
	original := source.NewVMSource
	t.Cleanup(func() { source.NewVMSource = original })
	source.NewVMSource = func(api.Source) (source.Source, error) {
		t.Error("The worker connected to the source")
		return nil, errors.New("Unexpected source connection")
	}

	var mu sync.Mutex
	var updates []api.WorkerResponse
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/1.0/config/user.migration.generation":
			_, _ = w.Write([]byte("other-generation"))
		case "/internal/worker/vm/:update":
			var update api.WorkerResponse
			err := json.NewDecoder(r.Body).Decode(&update)
			if err != nil {
				t.Error(err)
				_ = response.BadRequest(err).Render(w)
				return
			}

			mu.Lock()
			updates = append(updates, update)
			mu.Unlock()
			_ = response.EmptySyncResponse.Render(w)
		default:
			t.Errorf("Unexpected request %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	endpoint, err := url.Parse(server.URL)
	require.NoError(t, err)
	incusClient := &http.Client{Transport: &http.Transport{
		DialContext: func(ctx context.Context, network string, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, network, server.Listener.Addr().String())
		},
	}}

	w := &Worker{endpoint: endpoint, incusClient: incusClient, uuid: "vm", logFile: filepath.Join(t.TempDir(), "worker.log")}
	cmd := api.WorkerCommand{Command: api.WORKERCOMMAND_FINALIZE_IMPORT, Cursor: &api.Cursor{Generation: "this-generation"}}
	reported, err := w.importDisks(t.Context(), cmd)
	require.EqualError(t, err, "The worker VM does not match the migration generation")
	require.False(t, reported)

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, updates, 1)
	require.Equal(t, api.WORKERRESPONSE_FAILED, updates[0].Status)
	require.Equal(t, "The worker VM does not match the migration generation", updates[0].StatusMessage)
}
