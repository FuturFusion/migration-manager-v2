package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/server/response"
	"github.com/FuturFusion/migration-manager/internal/source"
	internalWorker "github.com/FuturFusion/migration-manager/internal/worker"
	"github.com/FuturFusion/migration-manager/shared/api"
)

func sourceCommand(t *testing.T, raw string) api.WorkerCommand {
	t.Helper()
	src := api.Source{
		SourcePut:  api.SourcePut{Name: "src", Properties: json.RawMessage(raw)},
		SourceType: api.SOURCETYPE_VMWARE,
	}

	data, err := json.Marshal(src)
	require.NoError(t, err)
	return api.WorkerCommand{SourceType: src.SourceType, Source: data}
}

func TestWorkerSourceReuse(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(logger) })

	var passwords []string
	var clients []*source.SourceMock
	var connects, disconnects int
	w := &Worker{}
	w.newSource = func(src api.Source) (source.Source, error) {
		var props api.VMwareProperties
		require.NoError(t, json.Unmarshal(src.Properties, &props))
		passwords = append(passwords, props.Password)
		client := &source.SourceMock{
			ConnectFunc: func(context.Context) error {
				connects++
				return nil
			},
			DisconnectFunc: func(ctx context.Context) error {
				require.Nil(t, w.source)
				require.False(t, w.connected.valid)
				require.NoError(t, ctx.Err())
				deadline, ok := ctx.Deadline()
				require.True(t, ok)
				require.LessOrEqual(t, time.Until(deadline), 10*time.Second)
				disconnects++
				return errors.New("private logout detail")
			},
		}

		clients = append(clients, client)
		return client, nil
	}

	ctx := t.Context()
	cmd := sourceCommand(t, `{"endpoint":"vc","username":"u","password":"old","connectivity_status":"OK"}`)
	require.NoError(t, w.ensureSourceConnected(ctx, cmd))
	require.NoError(t, w.ensureSourceConnected(ctx, cmd))
	cmd = sourceCommand(t, `{"password":"old","username":"u","endpoint":"vc","connectivity_status":"unknown"}`)
	require.NoError(t, w.ensureSourceConnected(ctx, cmd))
	require.Same(t, clients[0], w.source)
	require.Equal(t, 1, connects)
	require.Zero(t, disconnects)

	changed := sourceCommand(t, `{"endpoint":"vc","username":"u","password":"new"}`)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	require.NoError(t, w.ensureSourceConnected(canceled, changed))
	require.NoError(t, w.ensureSourceConnected(ctx, changed))
	require.Same(t, clients[1], w.source)
	require.Equal(t, 2, connects)
	require.Equal(t, 1, disconnects)
	require.Equal(t, []string{"old", "new"}, passwords)
	require.Contains(t, logs.String(), "Failed to disconnect the previous VMware source")
	require.NotContains(t, logs.String(), "private logout detail")

	user := sourceCommand(t, `{"endpoint":"vc","username":"other","password":"new"}`)
	require.NoError(t, w.ensureSourceConnected(ctx, user))
	trust := sourceCommand(t, `{"endpoint":"vc","username":"other","password":"new","trusted_server_certificate":"YWJj"}`)
	require.NoError(t, w.ensureSourceConnected(ctx, trust))
	require.Equal(t, 4, connects)
	require.Equal(t, 3, disconnects)
}

func TestWorkerSourceValidation(t *testing.T) {
	cmd := sourceCommand(t, `{"endpoint":"vc"}`)
	other := cmd
	other.SourceType = api.SOURCETYPE_NSX_T
	unsupported, err := json.Marshal(api.Source{SourceType: api.SOURCETYPE_NSX_T})
	require.NoError(t, err)
	for _, invalid := range []api.WorkerCommand{
		other,
		{SourceType: api.SOURCETYPE_NSX_T, Source: unsupported},
		{SourceType: api.SOURCETYPE_VMWARE, Source: json.RawMessage(`{`)},
		sourceCommand(t, `{"nfc_sessions":"bad"}`),
	} {
		w := &Worker{newSource: func(api.Source) (source.Source, error) {
			t.Fatal("invalid command reached the source factory")
			return nil, nil
		}}

		require.Error(t, w.ensureSourceConnected(t.Context(), invalid))
		require.Nil(t, w.source)
	}
}

func TestWorkerSourceReplacementFailure(t *testing.T) {
	for _, stage := range []string{"construct", "connect"} {
		t.Run(stage, func(t *testing.T) {
			ctx := t.Context()
			failed := errors.New("replacement failed")
			calls, logouts := 0, 0
			w := &Worker{}
			w.newSource = func(api.Source) (source.Source, error) {
				calls++
				if calls == 2 && stage == "construct" {
					return nil, failed
				}

				return &source.SourceMock{
					ConnectFunc: func(context.Context) error {
						if calls == 2 {
							return failed
						}

						return nil
					},
					DisconnectFunc: func(context.Context) error {
						logouts++
						return nil
					},
				}, nil
			}

			first := sourceCommand(t, `{"endpoint":"vc","username":"u","password":"old"}`)
			next := sourceCommand(t, `{"endpoint":"vc","username":"u","password":"new"}`)
			require.NoError(t, w.ensureSourceConnected(ctx, first))
			require.ErrorIs(t, w.ensureSourceConnected(ctx, next), failed)
			require.Nil(t, w.source)
			require.False(t, w.connected.valid)
			require.Equal(t, 1, logouts)
			require.NoError(t, w.ensureSourceConnected(ctx, next))
			require.NoError(t, w.ensureSourceConnected(ctx, next))
			require.Equal(t, 3, calls)
			require.Equal(t, 1, logouts)
		})
	}
}

func TestWorkerSourceSites(t *testing.T) {
	for _, site := range []string{"import", "preview", "conversion"} {
		t.Run(site, func(t *testing.T) {
			var mu sync.Mutex
			var reports []string
			server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
				data, _ := io.ReadAll(r.Body)
				mu.Lock()
				reports = append(reports, string(data))
				mu.Unlock()
				_ = response.EmptySyncResponse.Render(rw)
			}))

			t.Cleanup(server.Close)
			endpoint, err := url.Parse(server.URL)
			require.NoError(t, err)
			w := &Worker{endpoint: endpoint, uuid: uuid.NewString(), logFile: filepath.Join(t.TempDir(), "worker.log")}
			ctx := t.Context()
			failed := errors.New("replacement failed")
			attempts := 0
			w.newSource = func(api.Source) (source.Source, error) {
				attempts++
				if attempts > 1 {
					return nil, failed
				}

				return &source.SourceMock{
					ConnectFunc:    func(context.Context) error { return nil },
					DisconnectFunc: func(context.Context) error { return nil },
				}, nil
			}

			first := sourceCommand(t, `{"endpoint":"vc","username":"u","password":"old"}`)
			require.NoError(t, w.ensureSourceConnected(ctx, first))
			next := sourceCommand(t, `{"endpoint":"vc","username":"u","password":"new"}`)
			var done bool
			switch site {
			case "import":
				next.Command = api.WORKERCOMMAND_IMPORT_DISKS
				done, err = w.importDisks(ctx, next)
			case "preview":
				err = w.runPostImportTasks(ctx, next, internalWorker.PostImportClonesOnly)
			case "conversion":
				next.Command = api.WORKERCOMMAND_POST_IMPORT
				done, err = w.doPostImportTasks(ctx, next)
			}

			require.ErrorIs(t, err, failed)
			require.False(t, done)
			require.Nil(t, w.source)
			require.Equal(t, 2, attempts)
			mu.Lock()
			defer mu.Unlock()
			if site == "preview" {
				require.Empty(t, reports)
			} else {
				require.Len(t, reports, 1)
				require.Contains(t, reports[0], failed.Error())
				require.NotContains(t, reports[0], "Performing final migration tasks")
			}
		})
	}
}

// A source that WithSource injected serves every command: only a source that ensureSourceConnected connected is
// compared with the command and replaced.
func TestWorkerSourceInjected(t *testing.T) {
	injected := &source.SourceMock{}
	w := &Worker{newSource: func(api.Source) (source.Source, error) {
		t.Fatal("an injected source was replaced")
		return nil, nil
	}}

	require.NoError(t, WithSource(injected)(w))
	cmd := sourceCommand(t, `{"endpoint":"vc","username":"u","password":"new"}`)
	require.NoError(t, w.ensureSourceConnected(t.Context(), cmd))
	require.NoError(t, w.ensureSourceConnected(t.Context(), api.WorkerCommand{}))
	require.Same(t, injected, w.source)
}
