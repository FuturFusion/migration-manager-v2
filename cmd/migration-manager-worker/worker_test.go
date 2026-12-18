package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	incusAPI "github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/osinfo"
	"github.com/lxc/incus/v7/shared/subprocess"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/cmd/migration-manager-worker/internal/worker"
	"github.com/FuturFusion/migration-manager/internal/logger"
	"github.com/FuturFusion/migration-manager/internal/migratekit/nbdkit"
	"github.com/FuturFusion/migration-manager/internal/migratekit/passbytes"
	"github.com/FuturFusion/migration-manager/internal/server/response"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/internal/workertoken"
	"github.com/FuturFusion/migration-manager/shared/api"
)

const uuidA = "ced6491e-b614-11ef-a01b-677fcc190026"

// tokenSentinel is the worker token; it must never appear in a stage event.
const tokenSentinel = "tok-sentinel-7f3a"

var errGracefulEndOfTest = fmt.Errorf("graceful end of test")

// passDiskGuard stands in for the kernel guard of the imported disks: the test VM has no Incus guest API.
type passDiskGuard struct{}

func (passDiskGuard) ImportedDisks(context.Context, api.Instance) ([]string, error) {
	return []string{"/dev/test-disk"}, nil
}

func (passDiskGuard) Protect(context.Context, []string) error { return nil }

func (passDiskGuard) SetWritable([]string) error { return nil }

func int64Ptr(v int64) *int64 {
	return &v
}

var errWorkerStopped = fmt.Errorf("worker stopped by a signal")

var errTestTimedOut = fmt.Errorf("test case timed out")

type instanceDetails struct {
	Location      string
	OSType        api.OSType
	Distro        osinfo.Distro
	DistroVersion string
	DiskLibrary   api.DiskLibrary
}

func TestNewWorker(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{}`))
	}))
	defer ts.Close()

	tests := []struct {
		name     string
		endpoint string

		assertErr require.ErrorAssertionFunc
	}{
		{
			name:     "success",
			endpoint: ts.URL,

			assertErr: require.NoError,
		},
		{
			name:     "error - invalid endpoint",
			endpoint: "http://invalid{}endpoint/",

			assertErr: require.Error,
		},
		{
			name:     "error - unreachable endpoint",
			endpoint: "invalid.endpoint.local",

			assertErr: require.Error,
		},
	}

	for _, tc := range tests {
		var devincus *httptest.Server //nolint:staticcheck
		devincus = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(tc.endpoint))
		}))

		testURL, err := url.Parse(devincus.URL)
		require.NoError(t, err)
		client := &http.Client{
			Transport: &http.Transport{
				DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
					if strings.Contains(addr, "unix.socket") {
						addr = testURL.Host
					}

					return net.Dial("tcp", addr)
				},
			},
		}

		t.Run(tc.name, func(t *testing.T) {
			_, err := worker.NewWorker(context.Background(), client, "/tmp/foo")
			tc.assertErr(t, err)
		})

		devincus.Close()
	}
}

func TestRun(t *testing.T) {
	tests := []struct {
		name                       string
		migrationManagerdResponses []func(instanceSpec instanceDetails, cancel context.CancelCauseFunc, w http.ResponseWriter, r *http.Request)
		instanceSpec               instanceDetails
		sourceDeleteVMSnapshotErr  error
		sourceImportDisksErr       error
		sourcePowerOffVMErr        error
		progressInFlight           bool
		interruptImport            bool
		failSuccessReport          bool
		rejectSuccessReport        bool
		idleSleep                  time.Duration
		sourceChangedBytes         []int64
		sourceFullCopy             bool
		generations                []string
		wantImports                int

		wantWorkerResponses []api.WorkerResponseType
		wantChangedBytes    *int64
		wantInterrupted     bool
		wantStageEnds       []string
		wantEndOfTestCause  error
		wantMissingOpenVDDK bool
	}{
		{
			name: "success - idle",
			migrationManagerdResponses: []func(instanceSpec instanceDetails, cancel context.CancelCauseFunc, w http.ResponseWriter, r *http.Request){
				workerCommandResponse(api.WORKERCOMMAND_IDLE, false), // newWorker connectivity test
				workerCommandResponse(api.WORKERCOMMAND_IDLE, false),
				workerCommandResponse(api.WORKERCOMMAND_IDLE, true),
			},

			wantEndOfTestCause: errGracefulEndOfTest,
		},
		{
			name: "success - import disks",
			migrationManagerdResponses: []func(instanceSpec instanceDetails, cancel context.CancelCauseFunc, w http.ResponseWriter, r *http.Request){
				workerCommandResponse(api.WORKERCOMMAND_IDLE, false), // newWorker connectivity test
				workerCommandResponse(api.WORKERCOMMAND_IMPORT_DISKS, false),
				workerCommandResponse(api.WORKERCOMMAND_IDLE, true),
			},

			wantWorkerResponses: []api.WorkerResponseType{
				api.WORKERRESPONSE_SUCCESS,
			},
			wantStageEnds:      []string{"sdk_artifact:ok", "snapshot_preclean:ok", "import:ok", "instance_get:ok", "dry_run:ok", "report_request:ok", "report:ok", "pass:ok"},
			wantEndOfTestCause: errGracefulEndOfTest,
		},
		{
			name: "success - import disks waits for the progress update in flight",
			migrationManagerdResponses: []func(instanceSpec instanceDetails, cancel context.CancelCauseFunc, w http.ResponseWriter, r *http.Request){
				workerCommandResponse(api.WORKERCOMMAND_IDLE, false), // newWorker connectivity test
				workerCommandResponse(api.WORKERCOMMAND_IMPORT_DISKS, false),
				workerCommandResponse(api.WORKERCOMMAND_IDLE, false), // instance lookup before the import
				workerCommandResponse(api.WORKERCOMMAND_IDLE, false), // instance lookup of the dry run
				workerCommandResponse(api.WORKERCOMMAND_IDLE, true),
			},
			progressInFlight: true,

			wantWorkerResponses: []api.WorkerResponseType{
				api.WORKERRESPONSE_RUNNING,
				api.WORKERRESPONSE_SUCCESS,
			},
			wantEndOfTestCause: errGracefulEndOfTest,
		},
		{
			name: "shutdown - import disks interrupted",
			migrationManagerdResponses: []func(instanceSpec instanceDetails, cancel context.CancelCauseFunc, w http.ResponseWriter, r *http.Request){
				workerCommandResponse(api.WORKERCOMMAND_IDLE, false), // newWorker connectivity test
				workerCommandResponse(api.WORKERCOMMAND_IMPORT_DISKS, false),
				workerCommandResponse(api.WORKERCOMMAND_IDLE, false),
			},
			interruptImport: true,

			wantInterrupted:    true,
			wantEndOfTestCause: errWorkerStopped,
		},
		{
			name: "shutdown - success report fails during a shutdown",
			migrationManagerdResponses: []func(instanceSpec instanceDetails, cancel context.CancelCauseFunc, w http.ResponseWriter, r *http.Request){
				workerCommandResponse(api.WORKERCOMMAND_IDLE, false), // newWorker connectivity test
				workerCommandResponse(api.WORKERCOMMAND_IMPORT_DISKS, false),
				workerCommandResponse(api.WORKERCOMMAND_IDLE, true),
			},
			// The daemon cancels the run context while it fails the success report.
			failSuccessReport: true,

			wantWorkerResponses: []api.WorkerResponseType{
				api.WORKERRESPONSE_SUCCESS,
			},
			wantInterrupted:    true,
			wantEndOfTestCause: errGracefulEndOfTest,
		},
		{
			name: "shutdown - finalize import interrupted",
			migrationManagerdResponses: []func(instanceSpec instanceDetails, cancel context.CancelCauseFunc, w http.ResponseWriter, r *http.Request){
				workerCommandResponse(api.WORKERCOMMAND_IDLE, false), // newWorker connectivity test
				workerCommandResponse(api.WORKERCOMMAND_FINALIZE_IMPORT, false),
				workerCommandResponse(api.WORKERCOMMAND_IDLE, false),
			},
			interruptImport: true,

			wantInterrupted:    true,
			wantEndOfTestCause: errWorkerStopped,
		},
		{
			name: "redelivery omits changed bytes and the next command rechecks the generation",
			migrationManagerdResponses: []func(instanceSpec instanceDetails, cancel context.CancelCauseFunc, w http.ResponseWriter, r *http.Request){
				workerCommandResponse(api.WORKERCOMMAND_IDLE, false),
				workerCommandResponse(api.WORKERCOMMAND_IMPORT_DISKS, false, &api.Cursor{Seq: 2, Generation: uuidA, Deliveries: 2}),
				workerCommandResponse(api.WORKERCOMMAND_IDLE, false), // Instance lookup for the copy.
				workerCommandResponse(api.WORKERCOMMAND_IDLE, false), // Instance lookup for the preview.
				workerCommandResponse(api.WORKERCOMMAND_FINALIZE_IMPORT, false, &api.Cursor{Seq: 3, Generation: uuidA, Deliveries: 1}),
				workerCommandResponse(api.WORKERCOMMAND_IDLE, true),
			},
			generations:        []string{uuidA, "replacement"},
			wantImports:        1,
			sourceChangedBytes: []int64{23},
			wantWorkerResponses: []api.WorkerResponseType{
				api.WORKERRESPONSE_CURSOR, api.WORKERRESPONSE_CURSOR, api.WORKERRESPONSE_SUCCESS, api.WORKERRESPONSE_FAILED,
			},
			wantEndOfTestCause: errGracefulEndOfTest,
		},
		{
			name: "a missing generation stops conversion even if the error body matches",
			migrationManagerdResponses: []func(instanceSpec instanceDetails, cancel context.CancelCauseFunc, w http.ResponseWriter, r *http.Request){
				workerCommandResponse(api.WORKERCOMMAND_IDLE, false),
				workerCommandResponse(api.WORKERCOMMAND_POST_IMPORT, false, &api.Cursor{Seq: 4, Generation: uuidA}),
				workerCommandResponse(api.WORKERCOMMAND_IDLE, true),
			},
			generations:         []string{"404"},
			wantWorkerResponses: []api.WorkerResponseType{api.WORKERRESPONSE_FAILED},
			wantEndOfTestCause:  errGracefulEndOfTest,
		},
		{
			name: "an empty generation stops conversion",
			migrationManagerdResponses: []func(instanceSpec instanceDetails, cancel context.CancelCauseFunc, w http.ResponseWriter, r *http.Request){
				workerCommandResponse(api.WORKERCOMMAND_IDLE, false),
				workerCommandResponse(api.WORKERCOMMAND_POST_IMPORT, false, &api.Cursor{Seq: 4}),
				workerCommandResponse(api.WORKERCOMMAND_IDLE, true),
			},
			generations:         []string{""},
			wantWorkerResponses: []api.WorkerResponseType{api.WORKERRESPONSE_FAILED},
			wantEndOfTestCause:  errGracefulEndOfTest,
		},
		{
			name: "success - import disks reports the changed bytes of the pass",
			migrationManagerdResponses: []func(instanceSpec instanceDetails, cancel context.CancelCauseFunc, w http.ResponseWriter, r *http.Request){
				workerCommandResponse(api.WORKERCOMMAND_IDLE, false), // newWorker connectivity test
				workerCommandResponse(api.WORKERCOMMAND_IMPORT_DISKS, false),
				workerCommandResponse(api.WORKERCOMMAND_IDLE, true),
			},
			sourceChangedBytes: []int64{100, 23},

			wantWorkerResponses: []api.WorkerResponseType{
				api.WORKERRESPONSE_SUCCESS,
			},
			wantChangedBytes:   int64Ptr(123),
			wantEndOfTestCause: errGracefulEndOfTest,
		},
		{
			name: "success - two import passes report their own changed bytes",
			migrationManagerdResponses: []func(instanceSpec instanceDetails, cancel context.CancelCauseFunc, w http.ResponseWriter, r *http.Request){
				workerCommandResponse(api.WORKERCOMMAND_IDLE, false), // newWorker connectivity test
				workerCommandResponse(api.WORKERCOMMAND_IMPORT_DISKS, false),
				workerCommandResponse(api.WORKERCOMMAND_IDLE, false), // instance lookup before the import
				workerCommandResponse(api.WORKERCOMMAND_IDLE, false), // instance lookup of the dry run
				workerCommandResponse(api.WORKERCOMMAND_IMPORT_DISKS, false),
				workerCommandResponse(api.WORKERCOMMAND_IDLE, false), // instance lookup before the import
				workerCommandResponse(api.WORKERCOMMAND_IDLE, false), // instance lookup of the dry run
				workerCommandResponse(api.WORKERCOMMAND_IDLE, true),
			},
			sourceChangedBytes: []int64{100, 23},

			wantWorkerResponses: []api.WorkerResponseType{
				api.WORKERRESPONSE_SUCCESS,
				api.WORKERRESPONSE_SUCCESS,
			},
			wantChangedBytes:   int64Ptr(123),
			wantEndOfTestCause: errGracefulEndOfTest,
		},
		{
			name: "success - an import pass with no changes reports zero",
			migrationManagerdResponses: []func(instanceSpec instanceDetails, cancel context.CancelCauseFunc, w http.ResponseWriter, r *http.Request){
				workerCommandResponse(api.WORKERCOMMAND_IDLE, false), // newWorker connectivity test
				workerCommandResponse(api.WORKERCOMMAND_IMPORT_DISKS, false),
				workerCommandResponse(api.WORKERCOMMAND_IDLE, true),
			},
			sourceChangedBytes: []int64{0, 0},

			wantWorkerResponses: []api.WorkerResponseType{
				api.WORKERRESPONSE_SUCCESS,
			},
			wantChangedBytes:   int64Ptr(0),
			wantEndOfTestCause: errGracefulEndOfTest,
		},
		{
			name: "error - a measured import with a failed dry run reports FAILED without changed bytes",
			migrationManagerdResponses: []func(instanceSpec instanceDetails, cancel context.CancelCauseFunc, w http.ResponseWriter, r *http.Request){
				workerCommandResponse(api.WORKERCOMMAND_IDLE, false), // newWorker connectivity test
				workerCommandResponse(api.WORKERCOMMAND_IMPORT_DISKS, false),
				workerCommandResponse(api.WORKERCOMMAND_IDLE, false), // instance lookup before the import
				workerCommandResponse(api.WORKERCOMMAND_IDLE, false), // instance lookup of the dry run
				workerCommandResponse(api.WORKERCOMMAND_IDLE, true),
			},
			instanceSpec: instanceDetails{
				OSType:        api.OSTYPE_WINDOWS,
				Distro:        osinfo.OtherDistro,
				DistroVersion: "invalid",
			},
			sourceChangedBytes: []int64{100},

			wantWorkerResponses: []api.WorkerResponseType{
				api.WORKERRESPONSE_FAILED,
			},
			wantStageEnds:      []string{"sdk_artifact:ok", "snapshot_preclean:ok", "import:ok", "instance_get:ok", "artifact:error", "dry_run:error", "report_request:ok", "report:ok", "pass:error"},
			wantEndOfTestCause: errGracefulEndOfTest,
		},
		{
			name: "success - finalize import reports the changed bytes of the pass",
			migrationManagerdResponses: []func(instanceSpec instanceDetails, cancel context.CancelCauseFunc, w http.ResponseWriter, r *http.Request){
				workerCommandResponse(api.WORKERCOMMAND_IDLE, false), // newWorker connectivity test
				workerCommandResponse(api.WORKERCOMMAND_FINALIZE_IMPORT, false),
				workerCommandResponse(api.WORKERCOMMAND_IDLE, true),
			},
			sourceChangedBytes: []int64{7},

			wantWorkerResponses: []api.WorkerResponseType{
				api.WORKERRESPONSE_SUCCESS,
			},
			wantChangedBytes:   int64Ptr(7),
			wantEndOfTestCause: errGracefulEndOfTest,
		},
		{
			name: "success - import disks with a full copy has unknown changed bytes",
			migrationManagerdResponses: []func(instanceSpec instanceDetails, cancel context.CancelCauseFunc, w http.ResponseWriter, r *http.Request){
				workerCommandResponse(api.WORKERCOMMAND_IDLE, false), // newWorker connectivity test
				workerCommandResponse(api.WORKERCOMMAND_FINALIZE_IMPORT, false),
				workerCommandResponse(api.WORKERCOMMAND_IDLE, true),
			},
			sourceChangedBytes: []int64{100},
			sourceFullCopy:     true,

			wantWorkerResponses: []api.WorkerResponseType{
				api.WORKERRESPONSE_SUCCESS,
			},
			wantEndOfTestCause: errGracefulEndOfTest,
		},
		{
			name: "success - finalize import",
			migrationManagerdResponses: []func(instanceSpec instanceDetails, cancel context.CancelCauseFunc, w http.ResponseWriter, r *http.Request){
				workerCommandResponse(api.WORKERCOMMAND_IDLE, false), // newWorker connectivity test
				workerCommandResponse(api.WORKERCOMMAND_FINALIZE_IMPORT, false),
				workerCommandResponse(api.WORKERCOMMAND_IDLE, true),
			},

			wantWorkerResponses: []api.WorkerResponseType{
				api.WORKERRESPONSE_SUCCESS,
			},
			wantStageEnds:      []string{"sdk_artifact:ok", "power_off:ok", "snapshot_preclean:ok", "import:ok", "instance_get:ok", "dry_run:ok", "report_request:ok", "report:ok", "pass:ok"},
			wantEndOfTestCause: errGracefulEndOfTest, // if finalize import is successful, the worker ends it self gracefully, so no cause is given.
		},
		{
			name: "success - post- import",
			migrationManagerdResponses: []func(instanceSpec instanceDetails, cancel context.CancelCauseFunc, w http.ResponseWriter, r *http.Request){
				workerCommandResponse(api.WORKERCOMMAND_IDLE, false), // newWorker connectivity test
				workerCommandResponse(api.WORKERCOMMAND_POST_IMPORT, false),
				workerCommandResponse(api.WORKERCOMMAND_IDLE, true), // the instance lookup ends the test when the worker returns
			},

			wantWorkerResponses: []api.WorkerResponseType{
				api.WORKERRESPONSE_RUNNING,
				api.WORKERRESPONSE_SUCCESS,
			},
			wantStageEnds:      []string{"conversion_ack:ok", "instance_get:ok", "conversion:ok", "fs_sync:ok", "report_request:ok", "report:ok", "pass:ok"},
			wantEndOfTestCause: errGracefulEndOfTest, // if finalize import is successful, the worker ends it self gracefully, so no cause is given.
		},
		// With an idle sleep of one hour, only a poll that skips the idle wait ends the case before its time limit.
		{
			name: "success - a reported final copy asks for the next command at once",
			migrationManagerdResponses: []func(instanceSpec instanceDetails, cancel context.CancelCauseFunc, w http.ResponseWriter, r *http.Request){
				workerCommandResponse(api.WORKERCOMMAND_IDLE, false), // newWorker connectivity test
				workerCommandResponse(api.WORKERCOMMAND_FINALIZE_IMPORT, false),
				workerCommandResponse(api.WORKERCOMMAND_IDLE, true),
			},
			idleSleep: time.Hour,

			wantWorkerResponses: []api.WorkerResponseType{
				api.WORKERRESPONSE_SUCCESS,
			},
			wantEndOfTestCause: errGracefulEndOfTest,
		},
		{
			name: "idle wait - after an IDLE answer",
			migrationManagerdResponses: []func(instanceSpec instanceDetails, cancel context.CancelCauseFunc, w http.ResponseWriter, r *http.Request){
				workerCommandResponse(api.WORKERCOMMAND_IDLE, false), // newWorker connectivity test
				workerCommandResponse(api.WORKERCOMMAND_IDLE, false),
				workerCommandResponse(api.WORKERCOMMAND_IDLE, true),
			},
			idleSleep: time.Hour,

			wantEndOfTestCause: errTestTimedOut,
		},
		{
			name: "idle wait - after a failed final copy",
			migrationManagerdResponses: []func(instanceSpec instanceDetails, cancel context.CancelCauseFunc, w http.ResponseWriter, r *http.Request){
				workerCommandResponse(api.WORKERCOMMAND_IDLE, false), // newWorker connectivity test
				workerCommandResponse(api.WORKERCOMMAND_FINALIZE_IMPORT, false),
				workerCommandResponse(api.WORKERCOMMAND_IDLE, true),
			},
			sourcePowerOffVMErr: fmt.Errorf("boom!"),
			idleSleep:           time.Hour,

			wantWorkerResponses: []api.WorkerResponseType{
				api.WORKERRESPONSE_FAILED,
			},
			wantEndOfTestCause: errTestTimedOut,
		},
		{
			name: "idle wait - after a final copy whose success report did not arrive",
			migrationManagerdResponses: []func(instanceSpec instanceDetails, cancel context.CancelCauseFunc, w http.ResponseWriter, r *http.Request){
				workerCommandResponse(api.WORKERCOMMAND_IDLE, false), // newWorker connectivity test
				workerCommandResponse(api.WORKERCOMMAND_FINALIZE_IMPORT, false),
				workerCommandResponse(api.WORKERCOMMAND_IDLE, true),
			},
			rejectSuccessReport: true,
			idleSleep:           time.Hour,

			wantWorkerResponses: []api.WorkerResponseType{
				api.WORKERRESPONSE_SUCCESS,
			},
			wantEndOfTestCause: errTestTimedOut,
		},
		{
			name: "idle wait - after a second reported final copy in a row",
			migrationManagerdResponses: []func(instanceSpec instanceDetails, cancel context.CancelCauseFunc, w http.ResponseWriter, r *http.Request){
				workerCommandResponse(api.WORKERCOMMAND_IDLE, false), // newWorker connectivity test
				workerCommandResponse(api.WORKERCOMMAND_FINALIZE_IMPORT, false),
				workerCommandResponse(api.WORKERCOMMAND_IDLE, false), // instance lookup before the import
				workerCommandResponse(api.WORKERCOMMAND_IDLE, false), // instance lookup of the dry run
				workerCommandResponse(api.WORKERCOMMAND_FINALIZE_IMPORT, false),
				workerCommandResponse(api.WORKERCOMMAND_IDLE, false), // instance lookup before the import
				workerCommandResponse(api.WORKERCOMMAND_IDLE, false), // instance lookup of the dry run
				workerCommandResponse(api.WORKERCOMMAND_IDLE, true),
			},
			// The first reported final copy skips the idle wait; the second one in a row does not.
			idleSleep: time.Hour,

			wantWorkerResponses: []api.WorkerResponseType{
				api.WORKERRESPONSE_SUCCESS,
				api.WORKERRESPONSE_SUCCESS,
			},
			wantEndOfTestCause: errTestTimedOut,
		},
		{
			name: "idle wait - after a reported background copy",
			migrationManagerdResponses: []func(instanceSpec instanceDetails, cancel context.CancelCauseFunc, w http.ResponseWriter, r *http.Request){
				workerCommandResponse(api.WORKERCOMMAND_IDLE, false), // newWorker connectivity test
				workerCommandResponse(api.WORKERCOMMAND_IMPORT_DISKS, false),
				workerCommandResponse(api.WORKERCOMMAND_IDLE, true),
			},
			idleSleep: time.Hour,

			wantWorkerResponses: []api.WorkerResponseType{
				api.WORKERRESPONSE_SUCCESS,
			},
			wantEndOfTestCause: errTestTimedOut,
		},
		// FIXME: currently hard to test due to the hard coded file system access for the injecting of drivers.
		// {
		// 	name: "success - finalize import for windows",
		// 	migrationManagerdResponses: []func(instanceSpec instanceDetails, cancel context.CancelCauseFunc, w http.ResponseWriter, r *http.Request){
		// 		workerCommandResponse(api.WORKERCOMMAND_IDLE, false), // newWorker connectivity test
		// 		workerCommandResponse(api.WORKERCOMMAND_FINALIZE_IMPORT, false),
		// 	},
		// 	instanceSpec: instanceDetails{
		// 		OS:        "Windows",
		// 		OSVersion: "Server 2022",
		// 	},

		// 	wantWorkerResponses: []api.WorkerResponseType{
		// 		api.WORKERRESPONSE_RUNNING,
		// 		api.WORKERRESPONSE_SUCCESS,
		// 	},
		// 	wantEndOfTestCause: nil, // if finalize import is successful, the worker ends it self gracefully, so no cause is given.
		// },
		// FIXME: currently hard to test due to the hard coded file system access for post migration.
		// {
		// 	name: "success - finalize import for centos",
		// 	migrationManagerdResponses: []func(instanceSpec instanceDetails, cancel context.CancelCauseFunc, w http.ResponseWriter, r *http.Request){
		// 		workerCommandResponse(api.WORKERCOMMAND_IDLE, false), // newWorker connectivity test
		// 		workerCommandResponse(api.WORKERCOMMAND_FINALIZE_IMPORT, false),
		// 	},
		// 	instanceSpec: instanceDetails{
		// 		OS: "centos",
		// 	},

		// 	wantWorkerResponses: []api.WorkerResponseType{
		// 		api.WORKERRESPONSE_RUNNING,
		// 		api.WORKERRESPONSE_SUCCESS,
		// 	},
		// 	wantEndOfTestCause: nil, // if finalize import is successful, the worker ends it self gracefully, so no cause is given.
		// },
		{
			name: "error - unknown command is ignored gracefully",
			migrationManagerdResponses: []func(instanceSpec instanceDetails, cancel context.CancelCauseFunc, w http.ResponseWriter, r *http.Request){
				workerCommandResponse(api.WORKERCOMMAND_IDLE, false), // newWorker connectivity test
				workerCommandResponse(-1, false),                     // invalid command
				workerCommandResponse(api.WORKERCOMMAND_IDLE, true),
			},

			wantStageEnds:      []string{"pass:error"},
			wantEndOfTestCause: errGracefulEndOfTest,
		},
		{
			name: "error - invalid response from migration-managerd is ignored gracefully",
			migrationManagerdResponses: []func(instanceSpec instanceDetails, cancel context.CancelCauseFunc, w http.ResponseWriter, r *http.Request){
				workerCommandResponse(api.WORKERCOMMAND_IDLE, false), // newWorker connectivity test
				func(_ instanceDetails, _ context.CancelCauseFunc, w http.ResponseWriter, _ *http.Request) {
					_, _ = w.Write([]byte(`{`)) // invalid JSON
				},
				workerCommandResponse(api.WORKERCOMMAND_IDLE, true),
			},

			wantEndOfTestCause: errGracefulEndOfTest,
		},
		{
			name: "error - invalid metadata from migration-managerd is ignored gracefully",
			migrationManagerdResponses: []func(instanceSpec instanceDetails, cancel context.CancelCauseFunc, w http.ResponseWriter, r *http.Request){
				workerCommandResponse(api.WORKERCOMMAND_IDLE, false), // newWorker connectivity test
				func(_ instanceDetails, cancel context.CancelCauseFunc, w http.ResponseWriter, _ *http.Request) {
					resp := incusAPI.Response{
						Type:       incusAPI.SyncResponse,
						Status:     incusAPI.Success.String(),
						StatusCode: int(incusAPI.Success),
						Metadata:   json.RawMessage(`{"command": true}`), // boolean value is invalid for "command", string is expected.
					}

					err := json.NewEncoder(w).Encode(resp)
					if err != nil {
						cancel(fmt.Errorf("commandResponse failed: %w", err))
					}
				},
				workerCommandResponse(api.WORKERCOMMAND_IDLE, true),
			},

			wantEndOfTestCause: errGracefulEndOfTest,
		},
		{
			name: "error - import disks delete VM snapshot error",
			migrationManagerdResponses: []func(instanceSpec instanceDetails, cancel context.CancelCauseFunc, w http.ResponseWriter, r *http.Request){
				workerCommandResponse(api.WORKERCOMMAND_IDLE, false), // newWorker connectivity test
				workerCommandResponse(api.WORKERCOMMAND_IMPORT_DISKS, false),
				workerCommandResponse(api.WORKERCOMMAND_IDLE, true),
			},
			sourceDeleteVMSnapshotErr: fmt.Errorf("boom!"),

			wantWorkerResponses: []api.WorkerResponseType{
				api.WORKERRESPONSE_FAILED,
			},
			wantEndOfTestCause: errGracefulEndOfTest,
		},
		{
			name: "error - finalize import power off vm error",
			migrationManagerdResponses: []func(instanceSpec instanceDetails, cancel context.CancelCauseFunc, w http.ResponseWriter, r *http.Request){
				workerCommandResponse(api.WORKERCOMMAND_IDLE, false), // newWorker connectivity test
				workerCommandResponse(api.WORKERCOMMAND_FINALIZE_IMPORT, false),
				workerCommandResponse(api.WORKERCOMMAND_IDLE, true),
			},
			sourcePowerOffVMErr: fmt.Errorf("boom!"),

			wantWorkerResponses: []api.WorkerResponseType{
				api.WORKERRESPONSE_FAILED,
			},
			wantStageEnds:      []string{"sdk_artifact:ok", "power_off:error", "report_request:ok", "report:ok", "pass:error"},
			wantEndOfTestCause: errGracefulEndOfTest,
		},
		{
			name: "error - finalize import disks delete VM snapshot error",
			migrationManagerdResponses: []func(instanceSpec instanceDetails, cancel context.CancelCauseFunc, w http.ResponseWriter, r *http.Request){
				workerCommandResponse(api.WORKERCOMMAND_IDLE, false), // newWorker connectivity test
				workerCommandResponse(api.WORKERCOMMAND_FINALIZE_IMPORT, false),
				workerCommandResponse(api.WORKERCOMMAND_IDLE, true),
			},
			sourceDeleteVMSnapshotErr: fmt.Errorf("boom!"),

			wantWorkerResponses: []api.WorkerResponseType{
				api.WORKERRESPONSE_FAILED,
			},
			wantEndOfTestCause: errGracefulEndOfTest,
		},
		{
			name: "error - finalize import without the built-in OpenVDDK fails before touching the source",
			migrationManagerdResponses: []func(instanceSpec instanceDetails, cancel context.CancelCauseFunc, w http.ResponseWriter, r *http.Request){
				workerCommandResponse(api.WORKERCOMMAND_IDLE, false), // newWorker connectivity test
				workerCommandResponse(api.WORKERCOMMAND_FINALIZE_IMPORT, false),
				workerCommandResponse(api.WORKERCOMMAND_IDLE, true),
			},
			instanceSpec: instanceDetails{DiskLibrary: api.DISKLIBRARY_OPENVDDK},

			wantWorkerResponses: []api.WorkerResponseType{
				api.WORKERRESPONSE_FAILED,
			},
			wantEndOfTestCause:  errGracefulEndOfTest,
			wantMissingOpenVDDK: true,
		},
		{
			name: "error - post import unknown version of windows",
			migrationManagerdResponses: []func(instanceSpec instanceDetails, cancel context.CancelCauseFunc, w http.ResponseWriter, r *http.Request){
				workerCommandResponse(api.WORKERCOMMAND_IDLE, false), // newWorker connectivity test
				workerCommandResponse(api.WORKERCOMMAND_POST_IMPORT, false),
				workerCommandResponse(api.WORKERCOMMAND_IDLE, true),
			},
			instanceSpec: instanceDetails{
				OSType:        api.OSTYPE_WINDOWS,
				Distro:        osinfo.OtherDistro,
				DistroVersion: "invalid",
			},

			wantWorkerResponses: []api.WorkerResponseType{
				api.WORKERRESPONSE_RUNNING,
				api.WORKERRESPONSE_FAILED,
			},
			wantStageEnds:      []string{"conversion_ack:ok", "instance_get:ok", "artifact:error", "conversion:error", "report_request:ok", "report:ok", "pass:error"},
			wantEndOfTestCause: errGracefulEndOfTest,
		},
	}

	// Enable logging if tests are executed in verbose mode.
	if testing.Verbose() {
		_, err := logger.InitLogger("", true, true)
		require.NoError(t, err)
	}

	// The built-in default handler writes through the log package and cannot be wrapped.
	next := slog.DiscardHandler
	if testing.Verbose() {
		next = slog.Default().Handler()
	}

	// Capture stage events while keeping the configured output.
	events := &stageCapture{next: next, store: &stageStore{}}
	oldLogger := slog.Default()
	slog.SetDefault(slog.New(events))
	defer slog.SetDefault(oldLogger)

	// The source calls of all cases, to prove that the UUID checks below ran.
	var ranCases, powerOffs, cleanups, imports int
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ranCases++
			// Context with cancel cause is used to end tests on error and return the
			// cause. For the expected "end of test case", errGracefulEndOfTest is
			// returned.
			ctx, cancel := context.WithCancelCause(context.Background())
			defer cancel(fmt.Errorf("deferred cancel"))
			events.reset()

			if len(tc.migrationManagerdResponses) == 0 {
				t.Fatal("invalid test case, at least on migration-managerd response is required")
			}

			if tc.wantMissingOpenVDDK {
				_, err := os.Stat(filepath.Join(nbdkit.OpenVDDKPath, "lib64", "libvixDiskLib.so.8"))
				if err == nil {
					t.Skip("The built-in OpenVDDK library is installed")
				}

				require.ErrorIs(t, err, os.ErrNotExist)
			}

			failure := make(chan string, 1)

			sdkArtifactUUID := uuid.New()
			sdkLastUpdated := time.Now().UTC()
			artifactDir, err := os.MkdirTemp("/tmp", "migration-test-artifacts")
			require.NoError(t, err)
			artifactResponseDir, err := os.MkdirTemp("/tmp", "migration-test-artifacts-response")
			require.NoError(t, err)

			defer func() {
				_ = os.RemoveAll(artifactDir)
				_ = os.RemoveAll(artifactResponseDir)
			}()

			// Create migration-managerd double.
			runningArrived := make(chan struct{})
			var arrivedOnce sync.Once
			var inFlight atomic.Int32
			var overtaken, terminalSeen atomic.Bool
			var successMu sync.Mutex
			var successChanged []*int64
			var stopped, polledAfterStop atomic.Bool
			var updates atomic.Int32
			wantUpdates := len(tc.wantWorkerResponses)

			// The worker ends a request when its context ends, so only a command poll ends the test at once. The end that
			// another request signals waits until the worker returns: a post-import pass ends the worker by itself.
			var endMu sync.Mutex
			var deferredEnd error
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				values := r.Header.Values(workertoken.Header)
				if len(values) != 1 || values[0] != tokenSentinel {
					cancel(fmt.Errorf("Expected one worker token header"))
					return
				}

				if r.URL.Query().Has("secret") {
					cancel(fmt.Errorf("Unexpected worker token query parameter"))
					return
				}

				switch r.RequestURI {
				case "/1.0":
					if r.Method != http.MethodGet {
						cancel(fmt.Errorf("Unsupported method %q", r.Method))
						return
					}

					fallthrough
				case fmt.Sprintf("/1.0/instances/%s?instance=%s", uuidA, uuidA):
					if r.Method != http.MethodGet {
						cancel(fmt.Errorf("Unsupported method %q", r.Method))
						return
					}

					fallthrough
				case fmt.Sprintf("/internal/worker/%s/:command", uuidA):
					if stopped.Load() {
						polledAfterStop.Store(true)
					}

					if !strings.HasPrefix(r.RequestURI, "/1.0") {
						if r.Method != http.MethodPost {
							cancel(fmt.Errorf("Unsupported method %q", r.Method))
							return
						}
					}

					end := cancel
					if !strings.HasSuffix(r.URL.Path, "/:command") {
						end = func(cause error) {
							endMu.Lock()
							defer endMu.Unlock()
							if deferredEnd == nil {
								deferredEnd = cause
							}
						}
					}

					if len(tc.migrationManagerdResponses) == 1 {
						tc.migrationManagerdResponses[0](tc.instanceSpec, end, w, r)
						return
					}

					respFunc := tc.migrationManagerdResponses[0]
					tc.migrationManagerdResponses = tc.migrationManagerdResponses[1:]

					respFunc(tc.instanceSpec, end, w, r)
				case fmt.Sprintf("/internal/worker/%s/:update", uuidA):
					if r.Method != http.MethodPost {
						cancel(fmt.Errorf("Unsupported method %q", r.Method))
						return
					}

					updates.Add(1)
					var resp api.WorkerResponse
					err := json.NewDecoder(r.Body).Decode(&resp)
					if err != nil {
						cancel(fmt.Errorf("API response decode: %w", err))
						return
					}

					defer r.Body.Close()

					// Only a SUCCESS of a disk import carries the changed bytes of the pass.
					if resp.Status == api.WORKERRESPONSE_SUCCESS {
						successMu.Lock()
						successChanged = append(successChanged, resp.ChangedBytes)
						successMu.Unlock()
					} else if resp.ChangedBytes != nil {
						cancel(fmt.Errorf("worker response %d carries changed bytes", resp.Status))
						return
					}

					// A terminal status must not overtake a progress update that is still being handled.
					if tc.progressInFlight {
						switch resp.Status {
						case api.WORKERRESPONSE_RUNNING:
							inFlight.Add(1)
							arrivedOnce.Do(func() { close(runningArrived) })
							time.Sleep(300 * time.Millisecond)
							inFlight.Add(-1)
						case api.WORKERRESPONSE_SUCCESS, api.WORKERRESPONSE_FAILED:
							terminalSeen.Store(true)
							if inFlight.Load() > 0 {
								overtaken.Store(true)
							}
						}
					}

					if len(tc.wantWorkerResponses) == 0 {
						cancel(fmt.Errorf("want worker responses queue already drained, got: %d", resp.Status))
						return
					}

					wantResponse := tc.wantWorkerResponses[0]
					tc.wantWorkerResponses = tc.wantWorkerResponses[1:]

					if wantResponse != resp.Status {
						cancel(fmt.Errorf("expected worker response: %d, got: %d (%s)", wantResponse, resp.Status, resp.StatusMessage))
					}

					if resp.Status == api.WORKERRESPONSE_CURSOR && resp.Cursor != nil {
						_ = response.SyncResponse(true, api.CursorAck(*resp.Cursor)).Render(w)
						return
					}

					if tc.wantMissingOpenVDDK && resp.Status == api.WORKERRESPONSE_FAILED {
						failure <- resp.StatusMessage
					}

					// The daemon refuses the success report for good (a 4xx is not retried) and the worker keeps running.
					if tc.rejectSuccessReport && resp.Status == api.WORKERRESPONSE_SUCCESS {
						w.WriteHeader(http.StatusConflict)
						_, _ = w.Write([]byte(`{"type":"error","error_code":409,"error":"daemon refused"}`))
						return
					}

					if tc.failSuccessReport && resp.Status == api.WORKERRESPONSE_SUCCESS {
						cancel(errGracefulEndOfTest)
						w.WriteHeader(http.StatusInternalServerError)
						_, _ = w.Write([]byte(`{"type":"error","error_code":500,"error":"daemon failed"}`))
						return
					}

					_, _ = w.Write([]byte(`{}`))
				case fmt.Sprintf("/1.0/artifacts?instance=%s", uuidA):
					if r.Method != http.MethodGet {
						cancel(fmt.Errorf("Unsupported method %q", r.Method))
						return
					}

					err := response.SyncResponse(true, []api.Artifact{{
						ArtifactPost: api.ArtifactPost{
							Type:        api.ARTIFACTTYPE_SDK,
							ArtifactPut: api.ArtifactPut{SourceType: api.SOURCETYPE_VMWARE},
						},
						UUID:        sdkArtifactUUID,
						LastUpdated: sdkLastUpdated,
						Files:       []string{"vmware-sdk.tar.gz"},
					}}).Render(w)
					if err != nil {
						cancel(fmt.Errorf("Response error: %w", err))
						return
					}

				case fmt.Sprintf("/1.0/artifacts/%s/files/vmware-sdk.tar.gz?instance=%s", sdkArtifactUUID, uuidA):
					if r.Method != http.MethodGet {
						cancel(fmt.Errorf("Unsupported method %q", r.Method))
						return
					}

					// This API will return a tarball containing a directory named after the artifact UUID, containing only the vmware-sdk tarball.
					tarPath := filepath.Join(artifactResponseDir, sdkArtifactUUID.String(), "vmware-sdk.tar.gz")
					_ = os.MkdirAll(filepath.Dir(tarPath), 0o755)

					// Ensure the files don't survive past the API call.
					defer func() { _ = os.RemoveAll(filepath.Dir(tarPath)) }()

					// Make a tarball with a placeholder library, as the worker unpacks it and looks for the library.
					sdkDir := filepath.Join(artifactResponseDir, "sdk")
					libDir := filepath.Join(sdkDir, "vmware-vix-disklib-distrib", "lib64")
					_ = os.MkdirAll(libDir, 0o755)
					_ = os.WriteFile(filepath.Join(libDir, "libvixDiskLib.so.8"), []byte("placeholder"), 0o644)
					defer func() { _ = os.RemoveAll(sdkDir) }()

					_, err := subprocess.RunCommand("tar", "-czf", tarPath, "-C", sdkDir, "vmware-vix-disklib-distrib")
					if err != nil {
						cancel(fmt.Errorf("Dummy tarball error: %w", err))
						return
					}

					err = response.FileResponse(r, []response.FileResponseEntry{{Path: tarPath}}, nil).Render(w)
					if err != nil {
						cancel(fmt.Errorf("Response error: %w", err))
						return
					}

				default:
					cancel(fmt.Errorf("Unsupported request %q", r.RequestURI))
					return
				}
			}))
			defer ts.Close()

			var generationReads atomic.Int32
			var devincus *httptest.Server //nolint:staticcheck
			devincus = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.RequestURI {
				case "/1.0/config/user.migration.endpoint":
					_, _ = w.Write([]byte(ts.URL))
				case "/1.0/config/user.migration.uuid":
					_, _ = w.Write([]byte(uuidA))
				case "/1.0/config/user.migration.token":
					_, _ = w.Write([]byte(tokenSentinel))
				case "/1.0/config/user.migration.generation":
					i := int(generationReads.Add(1)) - 1
					if i >= len(tc.generations) || tc.generations[i] == "404" {
						w.WriteHeader(http.StatusNotFound)
						_, _ = w.Write([]byte(uuidA))
						return
					}

					_, _ = w.Write([]byte(tc.generations[i]))
				}
			}))

			defer devincus.Close()

			testURL, err := url.Parse(devincus.URL)
			require.NoError(t, err)
			client := &http.Client{
				Transport: &http.Transport{
					DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
						if strings.Contains(addr, "unix.socket") {
							addr = testURL.Host
						}

						return net.Dial("tcp", addr)
					},
				},
			}

			source := &source.SourceMock{
				DeleteVMSnapshotFunc: func(ctx context.Context, instUUID uuid.UUID, snapshotName string) error {
					if instUUID != uuid.MustParse(uuidA) {
						t.Errorf("Snapshot cleanup of VM %q, want the worker's instance UUID %q", instUUID, uuidA)
					}

					return tc.sourceDeleteVMSnapshotErr
				},
				ImportDisksFunc: func(ctx context.Context, instUUID uuid.UUID, library nbdkit.DiskLibrary, disks []api.InstancePropertiesDisk, statusCallback func(string, bool)) error {
					if instUUID != uuid.MustParse(uuidA) {
						t.Errorf("Disk import of VM %q, want the worker's instance UUID %q", instUUID, uuidA)
					}

					if library.Provider != api.DISKLIBRARY_VMWARE || library.ArtifactUUID != sdkArtifactUUID || !library.ArtifactLastUpdated.Equal(sdkLastUpdated) {
						t.Errorf("Unexpected VMware disk library: %+v", library)
					}

					// A shutdown signal arrives while the disks are copied.
					if tc.interruptImport {
						stopped.Store(true)
						cancel(errWorkerStopped)
						return context.Cause(ctx)
					}

					// The disk copies of the pass record their changed bytes.
					for _, n := range tc.sourceChangedBytes {
						passbytes.From(ctx).Incremental(n)
					}

					if tc.sourceFullCopy {
						passbytes.From(ctx).Unknown()
					}

					// Return while the progress update is still being handled by the daemon.
					if tc.progressInFlight {
						statusCallback("Importing disk", true)
						select {
						case <-runningArrived:
						case <-time.After(time.Second):
						}
					}

					return tc.sourceImportDisksErr
				},
				PowerOffVMFunc: func(ctx context.Context, instUUID uuid.UUID) error {
					if instUUID != uuid.MustParse(uuidA) {
						t.Errorf("Power-off of VM %q, want the worker's instance UUID %q", instUUID, uuidA)
					}

					return tc.sourcePowerOffVMErr
				},
			}

			// No need to wait for a long time during tests. An interrupted import gets no idle sleep at all, so that the
			// idle timer and the cancellation are both ready: only the interruption check stops another poll.
			idleSleep := time.Microsecond
			if tc.interruptImport {
				idleSleep = 0
			}

			if tc.idleSleep != 0 {
				idleSleep = tc.idleSleep
			}

			// The post-import pass flushes through the worker: a real unix.Sync would wait for every file system of the
			// shared test host and outlast the time limit of the case (#341).
			var syncs atomic.Int32
			worker, err := worker.NewWorker(context.Background(), client,
				// Inject source into worker.
				"/tmp/foo",
				worker.WithSource(source),
				worker.WithIdleSleep(idleSleep),
				worker.WithDiskGuard(passDiskGuard{}),
				worker.WithVMwareSDKRoot(filepath.Join(t.TempDir(), "vmware")),
				worker.WithFilesystemSync(func() { syncs.Add(1) }),
			)
			require.NoError(t, err)

			runCtx := &idleWaitContext{Context: ctx, interrupted: worker.Interrupted}
			wg := sync.WaitGroup{}
			wg.Add(1)

			// Start system under test.
			go func() {
				defer wg.Done()
				worker.Run(runCtx)
			}()

			// Make sure our test does not run forever if we mess up.
			go func() {
				t := time.NewTimer(1 * time.Second)
				defer t.Stop()

				select {
				case <-t.C:
					cancel(errTestTimedOut)
				case <-ctx.Done():
				}
			}()

			wg.Wait()

			// Every source call names the worker's instance UUID (user.migration.uuid), never the command location.
			for _, call := range source.PowerOffVMCalls() {
				require.Equal(t, uuid.MustParse(uuidA), call.InstUUID)
			}

			for _, call := range source.DeleteVMSnapshotCalls() {
				require.Equal(t, uuid.MustParse(uuidA), call.InstUUID)
			}

			for _, call := range source.ImportDisksCalls() {
				require.Equal(t, uuid.MustParse(uuidA), call.InstUUID)
			}

			powerOffs += len(source.PowerOffVMCalls())
			cleanups += len(source.DeleteVMSnapshotCalls())
			imports += len(source.ImportDisksCalls())

			// A worker that returned by itself ends the test with the end that a request signalled.
			endMu.Lock()
			if deferredEnd != nil {
				cancel(deferredEnd)
			}

			endMu.Unlock()

			require.ErrorIs(t, context.Cause(ctx), tc.wantEndOfTestCause)

			// Only a completed post-import pass flushes, and only once.
			wantSyncs := int32(0)
			if slices.Contains(tc.wantStageEnds, "fs_sync:ok") {
				wantSyncs = 1
			}

			require.Equal(t, wantSyncs, syncs.Load())
			require.Equal(t, len(tc.generations), int(generationReads.Load()))
			if len(tc.generations) > 0 {
				require.Equal(t, wantUpdates, int(updates.Load()))
				require.Empty(t, source.PowerOffVMCalls())
				require.Len(t, source.DeleteVMSnapshotCalls(), tc.wantImports)
				require.Len(t, source.ImportDisksCalls(), tc.wantImports)
			}

			// Every SUCCESS of the case carries the same value: a command never inherits the count of an earlier one.
			successMu.Lock()
			for _, got := range successChanged {
				require.Equal(t, tc.wantChangedBytes, got)
			}

			successMu.Unlock()
			require.Equal(t, tc.wantInterrupted, worker.Interrupted())
			require.False(t, runCtx.waited.Load(), "an interrupted worker must not wait to poll again")
			if tc.interruptImport {
				require.Zero(t, updates.Load(), "an interrupted import must not report")
				require.False(t, polledAfterStop.Load(), "an interrupted worker must not poll again")
			}

			if tc.progressInFlight {
				select {
				case <-runningArrived:
				default:
					t.Fatal("No progress update reached the daemon")
				}

				require.True(t, terminalSeen.Load())
				require.False(t, overtaken.Load(), "terminal status overtook a progress update in flight")
			}

			if tc.wantMissingOpenVDDK {
				require.Len(t, failure, 1)
				require.Contains(t, <-failure, fmt.Sprintf("Built-in OpenVDDK %s is missing from %q:", nbdkit.OpenVDDKVersion, nbdkit.OpenVDDKPath))
				require.Empty(t, source.PowerOffVMCalls())
				require.Empty(t, source.DeleteVMSnapshotCalls())
				require.Empty(t, source.ImportDisksCalls())
			}

			ends := []string{}
			passIDs := map[any]bool{}
			runIDs := map[any]bool{}
			open := map[any]any{}
			records := events.take()
			for _, rec := range records {
				raws, ok := rec["_raw"].([]string)
				require.True(t, ok)
				for _, raw := range raws {
					require.NotContains(t, raw, "secret=")
					require.NotContains(t, raw, tokenSentinel)
				}

				require.Equal(t, uuidA, rec["migration_id"])
				require.NotEmpty(t, rec["run_id"])
				require.NotEmpty(t, rec["pass_id"])
				passIDs[rec["pass_id"]] = true
				runIDs[rec["run_id"]] = true
				require.NotNil(t, rec["seq"])
				require.NotNil(t, rec["span_id"])
				for _, v := range rec {
					require.NotContains(t, fmt.Sprint(v), tokenSentinel)
				}

				switch rec["phase"] {
				case "start":
					require.Equal(t, rec["seq"], rec["span_id"])
					require.NotContains(t, open, rec["span_id"])
					open[rec["span_id"]] = rec["stage"]
				case "end":
					require.Equal(t, open[rec["span_id"]], rec["stage"], "end without a matching start")
					delete(open, rec["span_id"])
					ends = append(ends, fmt.Sprintf("%v:%v", rec["stage"], rec["outcome"]))
				default:
					t.Fatalf("Unexpected phase %v", rec["phase"])
				}
			}

			require.Empty(t, open, "start without an end")
			if len(records) > 0 {
				require.Len(t, runIDs, 1)
			}

			if tc.wantStageEnds != nil {
				require.Equal(t, tc.wantStageEnds, ends)
				require.Len(t, passIDs, 1)
			}

			_ = os.RemoveAll(artifactDir)
			_ = os.Remove(artifactResponseDir)
		})
	}

	// A -run filter can select cases without these calls.
	if ranCases == len(tests) {
		require.Positive(t, powerOffs)
		require.Positive(t, cleanups)
		require.Positive(t, imports)
	}
}

// idleWaitContext records a wait of the worker's idle loop after an interruption: the loop asks for Done only in its
// idle select, also when the cancellation wins that select.
type idleWaitContext struct {
	context.Context
	interrupted func() bool
	waited      atomic.Bool
}

func (c *idleWaitContext) Done() <-chan struct{} {
	if c.interrupted() {
		c.waited.Store(true)
	}

	return c.Context.Done()
}

func workerCommandResponse(command api.WorkerCommandType, signalEndOfTest bool, cursor ...*api.Cursor) func(instanceSpec instanceDetails, cancel context.CancelCauseFunc, w http.ResponseWriter, r *http.Request) {
	return func(instanceSpec instanceDetails, cancel context.CancelCauseFunc, w http.ResponseWriter, r *http.Request) {
		library := instanceSpec.DiskLibrary
		if library == "" {
			library = api.DISKLIBRARY_VMWARE
		}

		cmd := api.WorkerCommand{
			Command:             command,
			OSType:              instanceSpec.OSType,
			Distribution:        instanceSpec.Distro,
			DistributionVersion: instanceSpec.DistroVersion,
			Location:            instanceSpec.Location,
			Architecture:        "x86_64",
			SourceType:          api.SOURCETYPE_VMWARE,
			DiskLibrary:         library,
		}

		if len(cursor) > 0 {
			cmd.Cursor = cursor[0]
		}

		metadata, err := json.Marshal(cmd)
		if err != nil {
			cancel(fmt.Errorf("commandResponse failed: %w", err))
		}

		resp := incusAPI.Response{
			Type:       incusAPI.SyncResponse,
			Status:     incusAPI.Success.String(),
			StatusCode: int(incusAPI.Success),
			Metadata:   metadata,
		}

		err = json.NewEncoder(w).Encode(resp)
		if err != nil {
			cancel(fmt.Errorf("commandResponse failed: %w", err))
		}

		if signalEndOfTest {
			cancel(errGracefulEndOfTest)
		}
	}
}

// stageCapture records the stage events and passes every record on to the next handler.
type stageCapture struct {
	next  slog.Handler
	store *stageStore
}

// stageStore is shared by a capture and the handlers derived from it.
type stageStore struct {
	mu   sync.Mutex
	recs []map[string]any
}

func (c *stageCapture) Enabled(ctx context.Context, level slog.Level) bool {
	return level >= slog.LevelInfo || c.next.Enabled(ctx, level)
}

func (c *stageCapture) Handle(ctx context.Context, r slog.Record) error {
	if r.Message == "migration_stage" {
		m := map[string]any{}
		raw := []string{}
		r.Attrs(func(a slog.Attr) bool {
			m[a.Key] = a.Value.Any()
			raw = append(raw, a.String())
			return true
		})

		m["_raw"] = raw

		c.store.mu.Lock()
		c.store.recs = append(c.store.recs, m)
		c.store.mu.Unlock()
	}

	if !c.next.Enabled(ctx, r.Level) {
		return nil
	}

	return c.next.Handle(ctx, r)
}

func (c *stageCapture) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &stageCapture{next: c.next.WithAttrs(attrs), store: c.store}
}

func (c *stageCapture) WithGroup(name string) slog.Handler {
	return &stageCapture{next: c.next.WithGroup(name), store: c.store}
}

func (c *stageCapture) reset() {
	c.store.mu.Lock()
	defer c.store.mu.Unlock()
	c.store.recs = nil
}

func (c *stageCapture) take() []map[string]any {
	c.store.mu.Lock()
	defer c.store.mu.Unlock()
	return c.store.recs
}
