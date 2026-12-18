package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migratekit/passprogress"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/shared/api"
)

func readUpdate(t *testing.T, r *http.Request) (api.WorkerResponse, []byte) {
	t.Helper()

	var update api.WorkerResponse
	body, err := io.ReadAll(r.Body)
	if err != nil || json.Unmarshal(body, &update) != nil {
		t.Error("Invalid worker update")
	}

	// A nil pointer alone cannot distinguish an absent field from JSON null.
	if update.Progress == nil && bytes.Contains(body, []byte(`"progress"`)) {
		t.Error("Unexpected progress key")
	}

	return update, body
}

func deliveryResponse(code int) *http.Response {
	resp := progressResponse("{}")
	resp.StatusCode = code
	return resp
}

type deliveryLog struct {
	start   time.Time
	beats   []time.Duration
	reports [][]byte

	onHeartbeat func(context.Context) *http.Response
	onReport    func(context.Context) *http.Response
}

func (d *deliveryLog) worker(t *testing.T, command api.WorkerCommandType, want api.WorkerResponseType) *Worker {
	t.Helper()

	d.start = time.Now()
	return progressWorker(command, func(r *http.Request) (*http.Response, error) {
		if r.Method != http.MethodPost {
			t.Errorf("Unexpected request to %s", r.URL.Path)
			return deliveryResponse(http.StatusBadRequest), nil
		}

		update, body := readUpdate(t, r)
		if update.Command != command || update.ExecutionID != "execution" || update.Progress != nil {
			t.Errorf("Wrong delivery envelope %s", body)
		}

		var resp *http.Response
		switch update.Status {
		case api.WORKERRESPONSE_HEARTBEAT:
			d.beats = append(d.beats, time.Since(d.start))
			if d.onHeartbeat == nil {
				return progressResponse("{}"), nil
			}

			resp = d.onHeartbeat(r.Context())
		case want:
			d.reports = append(d.reports, body)
			resp = d.onReport(r.Context())
		default:
			t.Errorf("Unexpected status %d", update.Status)
			return deliveryResponse(http.StatusBadRequest), nil
		}

		if resp == nil {
			return nil, r.Context().Err()
		}

		return resp, nil
	})
}

func (d *deliveryLog) failFirstAfter(hold time.Duration) {
	d.onReport = func(context.Context) *http.Response {
		if len(d.reports) == 1 {
			time.Sleep(hold)
			return deliveryResponse(http.StatusServiceUnavailable)
		}

		return progressResponse("{}")
	}
}

// Kills a worker that stops contact during an attempt or its backoff.
func TestTerminalDeliveryContact(t *testing.T) {
	delay := terminalRetryDelay
	terminalRetryDelay = 12 * time.Second
	t.Cleanup(func() { terminalRetryDelay = delay })

	for _, command := range []api.WorkerCommandType{api.WORKERCOMMAND_IMPORT_DISKS, api.WORKERCOMMAND_FINALIZE_IMPORT, api.WORKERCOMMAND_POST_IMPORT} {
		for _, status := range []api.WorkerResponseType{api.WORKERRESPONSE_SUCCESS, api.WORKERRESPONSE_FAILED} {
			t.Run(fmt.Sprintf("%d/%d", command, status), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					d := &deliveryLog{}
					d.failFirstAfter(11 * time.Second)
					w := d.worker(t, command, status)
					ctx := passprogress.With(t.Context(), passprogress.New(api.WorkerStageCopy))
					w.startHeartbeat(ctx)
					var err error
					if status == api.WORKERRESPONSE_FAILED {
						err = w.sendErrorResponse(ctx, errors.New("copy failed"))
					} else {
						err = w.sendStatusResponse(ctx, status, "done")
					}

					require.NoError(t, err)
					require.Nil(t, w.heartbeatStop)
					require.Len(t, d.reports, 2)
					require.Equal(t, d.reports[0], d.reports[1])
					require.Equal(t, 23*time.Second, time.Since(d.start))
					time.Sleep(2 * heartbeatInterval)
					synctest.Wait()
					require.Equal(t, []time.Duration{10 * time.Second, 20 * time.Second}, d.beats)
				})
			})
		}
	}
}

// Kills eligibility based on a previous tick instead of registration.
func TestTerminalDeliveryContactBeforeFirstWorkTick(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		updates := make(chan api.WorkerResponse, 8)
		w := progressWorker(api.WORKERCOMMAND_POST_IMPORT, func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodGet {
				return progressResponse(`{"metadata":{}}`), nil
			}

			update, _ := readUpdate(t, r)
			updates <- update
			if update.Status == api.WORKERRESPONSE_SUCCESS {
				time.Sleep(heartbeatInterval + time.Second)
			}

			return progressResponse("{}"), nil
		})
		w.diskGuard = &progressGuard{}
		w.syncFilesystems = func() {}

		done, err := w.doPostImportTasks(t.Context(), api.WorkerCommand{Command: w.command})
		require.NoError(t, err)
		require.True(t, done)
		require.Len(t, updates, 3)
		require.Equal(t, api.WORKERRESPONSE_RUNNING, (<-updates).Status)
		require.Equal(t, api.WORKERRESPONSE_SUCCESS, (<-updates).Status)
		contact := <-updates
		require.Equal(t, api.WORKERRESPONSE_HEARTBEAT, contact.Status)
		require.Nil(t, contact.Progress)
		require.Nil(t, w.heartbeatStop)
	})
}

type deliveryBody func()

func (b deliveryBody) Read([]byte) (int, error) {
	b()
	return 0, io.EOF
}

// Kills a worker that drains the body before joining the heartbeat.
func TestTerminalDeliveryContactStops(t *testing.T) {
	for _, code := range []int{http.StatusOK, http.StatusUnauthorized, http.StatusFound} {
		t.Run(http.StatusText(code), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var canceled, drain time.Duration
				d := &deliveryLog{}
				d.onHeartbeat = func(ctx context.Context) *http.Response {
					<-ctx.Done()
					canceled = time.Since(d.start)
					time.Sleep(time.Second)
					return nil
				}

				d.onReport = func(context.Context) *http.Response {
					if len(d.reports) > 1 {
						return progressResponse("{}")
					}

					time.Sleep(11 * time.Second)
					resp := deliveryResponse(code)
					resp.Body = io.NopCloser(deliveryBody(func() {
						drain = time.Since(d.start)
						time.Sleep(11 * time.Second)
					}))

					return resp
				}

				w := d.worker(t, api.WORKERCOMMAND_POST_IMPORT, api.WORKERRESPONSE_SUCCESS)
				w.startHeartbeat(t.Context())
				err := w.sendStatusResponse(t.Context(), api.WORKERRESPONSE_SUCCESS, "done")
				if code == http.StatusOK {
					require.NoError(t, err)
				} else {
					require.ErrorContains(t, err, fmt.Sprint(code))
				}

				require.Equal(t, 11*time.Second, canceled)
				require.Equal(t, 12*time.Second, drain)
				require.Len(t, d.reports, 1)
				require.Len(t, d.beats, 1)
				require.Nil(t, w.heartbeatStop)
			})
		})
	}
}

// Kills a worker that renews contact or bounds conversion retries.
func TestPostImportDeliveryContactBound(t *testing.T) {
	testContactDeadline(t, api.WORKERCOMMAND_POST_IMPORT, 15*time.Minute)
}

// Kills contact that outlives the import budget.
func TestImportDeliveryContactDeadline(t *testing.T) {
	for _, command := range []api.WorkerCommandType{api.WORKERCOMMAND_IMPORT_DISKS, api.WORKERCOMMAND_FINALIZE_IMPORT} {
		t.Run(fmt.Sprint(command), func(t *testing.T) {
			testContactDeadline(t, command, 5*time.Minute)
		})
	}
}

func testContactDeadline(t *testing.T, command api.WorkerCommandType, limit time.Duration) {
	t.Helper()

	synctest.Test(t, func(t *testing.T) {
		// Ticks at 299s and 897s put the last request across each deadline.
		interval := heartbeatInterval
		heartbeatInterval = 13 * time.Second
		t.Cleanup(func() { heartbeatInterval = interval })

		var ended time.Duration
		d := &deliveryLog{}
		d.onHeartbeat = func(ctx context.Context) *http.Response {
			elapsed := time.Since(d.start)
			deadline, _ := ctx.Deadline()
			if time.Until(deadline) != min(5*time.Second, limit-elapsed) {
				t.Errorf("Wrong heartbeat deadline at %v", elapsed)
			}

			if elapsed+5*time.Second > limit {
				<-ctx.Done()
				ended = time.Since(d.start)
				return nil
			}

			return progressResponse("{}")
		}

		late := 0
		postImport := command == api.WORKERCOMMAND_POST_IMPORT
		d.onReport = func(ctx context.Context) *http.Response {
			elapsed := time.Since(d.start)
			if elapsed >= limit {
				late++
				if late == 2 {
					return progressResponse("{}")
				}
			}

			if !postImport && elapsed+terminalReportTimeout > limit {
				deadline, _ := ctx.Deadline()
				if !deadline.Equal(d.start.Add(limit)) {
					t.Error("Wrong import deadline")
				}

				<-ctx.Done()
				return nil
			}

			return deliveryResponse(http.StatusInternalServerError)
		}

		ctx, cancel := context.WithTimeout(t.Context(), limit+2*time.Minute)
		defer cancel()

		w := d.worker(t, command, api.WORKERRESPONSE_SUCCESS)
		w.startHeartbeat(ctx)
		err := w.sendStatusResponse(ctx, api.WORKERRESPONSE_SUCCESS, "done")
		require.NoError(t, ctx.Err())
		if postImport {
			require.NoError(t, err)
			require.Equal(t, 2, late)
		} else {
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.Equal(t, limit, time.Since(d.start))
			require.Zero(t, late)
		}

		require.Nil(t, w.heartbeatStop)
		require.Greater(t, len(d.reports), 2)
		time.Sleep(2 * heartbeatInterval)
		synctest.Wait()
		require.Len(t, d.beats, int(limit/heartbeatInterval))
		require.Equal(t, limit, ended)
	})
}

type delayedCancelContext struct {
	context.Context
	deadline time.Time
}

func (c delayedCancelContext) Deadline() (time.Time, bool) {
	return c.deadline, true
}

// Kills a loop that checks only cancellation after a tick and skips the explicit deadline check.
func TestHeartbeatDeadlineBeforeCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := &deliveryLog{}
		w := d.worker(t, api.WORKERCOMMAND_IMPORT_DISKS, api.WORKERRESPONSE_SUCCESS)
		ctx, cancel := context.WithTimeout(t.Context(), 22*time.Second)
		defer cancel()

		deadline := d.start.Add(20 * time.Second)
		w.startHeartbeat(delayedCancelContext{Context: ctx, deadline: deadline})
		time.Sleep(21 * time.Second)
		synctest.Wait()
		w.stopHeartbeat()
		require.NoError(t, ctx.Err())
		require.Equal(t, []time.Duration{10 * time.Second}, d.beats)
	})
}

// Kills a worker that detaches contact or cancels the terminal request.
func TestDeliveryContactShutdown(t *testing.T) {
	for _, phase := range []string{"before", "attempt", "backoff"} {
		t.Run(phase, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				t.Cleanup(cancel)

				var ended time.Duration
				d := &deliveryLog{}
				w := d.worker(t, api.WORKERCOMMAND_IMPORT_DISKS, api.WORKERRESPONSE_SUCCESS)
				d.onHeartbeat = func(req context.Context) *http.Response {
					<-req.Done()
					ended = time.Since(d.start)
					return nil
				}

				d.onReport = func(req context.Context) *http.Response {
					if phase == "before" {
						require.Nil(t, w.heartbeatStop)
					}

					if phase == "backoff" {
						// Shutdown falls halfway through the first one-second backoff.
						time.Sleep(10500 * time.Millisecond)
						return deliveryResponse(http.StatusServiceUnavailable)
					}

					<-req.Done()
					return nil
				}

				w.startHeartbeat(ctx)
				if phase == "before" {
					cancel()
				} else {
					time.AfterFunc(11*time.Second, cancel)
				}

				require.False(t, w.reportSuccess(ctx, "done", nil))
				require.True(t, w.Interrupted())
				require.Nil(t, w.heartbeatStop)
				require.Len(t, d.reports, 1)
				if phase == "before" {
					require.Empty(t, d.beats)
				} else {
					require.Len(t, d.beats, 1)
					require.Equal(t, 11*time.Second, ended)
				}

				if phase == "backoff" {
					require.Equal(t, 11*time.Second, time.Since(d.start))
				} else {
					require.Equal(t, terminalReportTimeout, time.Since(d.start))
				}
			})
		})
	}
}

// Kills a worker that starts contact for every FAILED report.
func TestPreAuthorizationFailureHasNoContact(t *testing.T) {
	for _, phase := range []string{"generation", "connection"} {
		t.Run(phase, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				connectErr := errors.New("source unavailable")
				var connects int
				orig := source.NewVMSource
				t.Cleanup(func() { source.NewVMSource = orig })
				source.NewVMSource = func(api.Source) (source.Source, error) {
					return &source.SourceMock{ConnectFunc: func(context.Context) error {
						connects++
						return connectErr
					}}, nil
				}

				d := &deliveryLog{}
				d.failFirstAfter(2*heartbeatInterval + time.Second)
				w := d.worker(t, api.WORKERCOMMAND_POST_IMPORT, api.WORKERRESPONSE_FAILED)
				w.source = nil
				src, err := json.Marshal(api.Source{SourceType: api.SOURCETYPE_VMWARE})
				require.NoError(t, err)
				cmd := api.WorkerCommand{Command: w.command, ExecutionID: w.executionID, SourceType: api.SOURCETYPE_VMWARE, Source: src}
				if phase == "generation" {
					cmd.Cursor = &api.Cursor{Generation: "expected"}
					w.incusClient = &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
						return progressResponse("other"), nil
					})}
				}

				done, err := w.doPostImportTasks(t.Context(), cmd)
				require.False(t, done)
				if phase == "generation" {
					require.ErrorContains(t, err, "does not match the migration generation")
					require.Zero(t, connects)
				} else {
					require.ErrorIs(t, err, connectErr)
					require.Equal(t, 1, connects)
				}

				require.Len(t, d.reports, 2)
				require.Empty(t, d.beats)
				require.Nil(t, w.heartbeatStop)
			})
		})
	}
}

// Kills a worker that treats a heartbeat refusal as a terminal refusal.
func TestDeliveryHeartbeatRefusalDoesNotDecideReport(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := &deliveryLog{}
		d.failFirstAfter(2*heartbeatInterval + time.Second)
		d.onHeartbeat = func(context.Context) *http.Response {
			if len(d.beats) == 1 {
				return deliveryResponse(http.StatusConflict)
			}

			return progressResponse("{}")
		}

		w := d.worker(t, api.WORKERCOMMAND_POST_IMPORT, api.WORKERRESPONSE_SUCCESS)
		w.startHeartbeat(t.Context())
		require.NoError(t, w.sendStatusResponse(t.Context(), api.WORKERRESPONSE_SUCCESS, "done"))
		require.Len(t, d.reports, 2)
		require.Len(t, d.beats, 2)
		require.Nil(t, w.heartbeatStop)
	})
}
