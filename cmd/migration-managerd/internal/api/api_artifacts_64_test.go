package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/workertoken"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// artifactLockTestWait bounds every wait of the artifact lock tests.
const artifactLockTestWait = 10 * time.Second

// artifactLockQuiet is how long a test watches for a read that must not happen while a lock is held.
const artifactLockQuiet = 300 * time.Millisecond

type artifactLockTestEnv struct {
	d            *Daemon
	admin        *http.Client
	worker       *http.Client
	serverURL    string
	workerQuery  string
	workerHeader map[string]string
}

func newArtifactLockTestEnv(t *testing.T) artifactLockTestEnv {
	t.Helper()

	d := daemonSetup(t)
	t.Cleanup(func() { require.NoError(t, d.db.Close()) })
	close(d.migrationCh)

	instanceUUID := uuid.New()
	secret := uuid.New()
	d.queue = workerTokenQueue{
		QueueService: d.queue,
		entries: map[uuid.UUID]migration.QueueEntry{
			instanceUUID: {InstanceUUID: instanceUUID, SecretToken: secret},
		},
	}

	client, serverURL := startTestDaemon(t, d, []APIEndpoint{artifactsCmd, artifactCmd, artifactFilesCmd, artifactFileCmd}, nil)
	transport, ok := client.Transport.(*http.Transport)
	require.True(t, ok)
	workerTransport := transport.Clone()
	workerTransport.TLSClientConfig.Certificates = nil
	t.Cleanup(workerTransport.CloseIdleConnections)

	return artifactLockTestEnv{
		d:            d,
		admin:        client,
		worker:       &http.Client{Transport: workerTransport, Timeout: artifactLockTestWait},
		serverURL:    serverURL,
		workerQuery:  "?instance=" + instanceUUID.String(),
		workerHeader: map[string]string{workertoken.Header: secret.String()},
	}
}

func (e artifactLockTestEnv) artifactURL(id uuid.UUID) string {
	return e.serverURL + "/1.0/artifacts/" + id.String()
}

type artifactLockResult struct {
	status int
	body   string
	err    error
}

// artifactLockRequest sends one request. It never calls the testing package, so it can run in a goroutine.
func artifactLockRequest(client *http.Client, method string, target string, body io.Reader, headers map[string]string) artifactLockResult {
	req, err := http.NewRequest(method, target, body)
	if err != nil {
		return artifactLockResult{err: err}
	}

	for key, value := range headers {
		req.Header.Set(key, value)
	}

	resp, err := client.Do(req)
	if err != nil {
		return artifactLockResult{err: err}
	}

	defer resp.Body.Close()
	content, err := io.ReadAll(resp.Body)
	return artifactLockResult{status: resp.StatusCode, body: string(content), err: err}
}

func startArtifactLockRequest(client *http.Client, method string, target string, body io.Reader) <-chan artifactLockResult {
	results := make(chan artifactLockResult, 1)
	go func() { results <- artifactLockRequest(client, method, target, body, nil) }()
	return results
}

// requireArtifactUnlocked fails when the lock of the artifact stays taken. It takes the lock in its own goroutine, so
// a kept lock blocks only that goroutine, never an HTTP handler that the cleanup of the test server waits for.
func requireArtifactUnlocked(t *testing.T, id uuid.UUID) {
	t.Helper()

	free := make(chan struct{})
	go func() {
		artifactLock.Lock(id)
		artifactLock.Unlock(id)
		close(free)
	}()

	select {
	case <-free:
	case <-time.After(artifactLockTestWait):
		require.FailNow(t, "The lock of the artifact stays taken")
	}
}

func waitArtifactLockResult(t *testing.T, results <-chan artifactLockResult) artifactLockResult {
	t.Helper()

	select {
	case res := <-results:
		require.NoError(t, res.err)
		return res
	case <-time.After(artifactLockTestWait):
		require.FailNow(t, "The request did not finish in time")
		return artifactLockResult{}
	}
}

// startPausedUpload starts an upload of the default file of the artifact and returns when the daemon has created the
// part file, so the upload handler holds the lock of the artifact. finish sends the rest of the body and returns the
// answer of the upload.
func startPausedUpload(t *testing.T, env artifactLockTestEnv, id uuid.UUID, fileName string, firstPart string) func(rest string) artifactLockResult {
	t.Helper()

	reader, writer := io.Pipe()
	t.Cleanup(func() { _ = writer.CloseWithError(errors.New("Test ended")) })
	done := startArtifactLockRequest(env.admin, http.MethodPost, env.artifactURL(id)+"/files", reader)
	firstWritten := make(chan error, 1)
	go func() {
		_, err := writer.Write([]byte(firstPart))
		firstWritten <- err
	}()

	partPath := filepath.Join(env.d.artifact.FileDirectory(id), fileName+".part")
	require.Eventually(t, func() bool {
		_, err := os.Stat(partPath)
		return err == nil
	}, artifactLockTestWait, 10*time.Millisecond, "The upload did not start to write its part file")

	return func(rest string) artifactLockResult {
		t.Helper()

		select {
		case err := <-firstWritten:
			require.NoError(t, err)
		case <-time.After(artifactLockTestWait):
			require.FailNow(t, "The daemon did not read the first part of the upload")
		}

		timer := time.AfterFunc(artifactLockTestWait, func() {
			_ = reader.CloseWithError(errors.New("Timed out writing the upload body"))
		})
		defer timer.Stop()

		_, err := writer.Write([]byte(rest))
		require.NoError(t, err)
		require.NoError(t, writer.Close())
		return waitArtifactLockResult(t, done)
	}
}

// artifactLockRecorder counts the artifact reads of the handlers, and can hold the next read until it is released.
type artifactLockRecorder struct {
	migration.ArtifactService

	gets atomic.Int64

	mu      sync.Mutex
	gate    chan struct{}
	entered chan struct{}
}

func (r *artifactLockRecorder) GetByUUID(ctx context.Context, id uuid.UUID) (*migration.Artifact, error) {
	r.gets.Add(1)

	r.mu.Lock()
	gate, entered := r.gate, r.entered
	r.gate, r.entered = nil, nil
	r.mu.Unlock()

	if gate != nil {
		close(entered)
		<-gate
	}

	return r.ArtifactService.GetByUUID(ctx, id)
}

// holdNextGet makes the next GetByUUID wait until release is called. entered is closed when that read starts.
func (r *artifactLockRecorder) holdNextGet() (entered <-chan struct{}, release func()) {
	gate := make(chan struct{})
	in := make(chan struct{})
	r.mu.Lock()
	r.gate, r.entered = gate, in
	r.mu.Unlock()

	var once sync.Once
	return in, func() { once.Do(func() { close(gate) }) }
}

func createLockTestSDK(t *testing.T, d *Daemon) migration.Artifact {
	t.Helper()

	art, err := d.artifact.Create(t.Context(), migration.Artifact{
		UUID:       uuid.New(),
		Type:       api.ARTIFACTTYPE_SDK,
		Properties: api.ArtifactPut{SourceType: api.SOURCETYPE_VMWARE, Description: "SDK"},
	})
	require.NoError(t, err)
	return art
}

// TestArtifactUploadDoesNotBlockAnotherArtifact is the shape of a migration of a Windows VM: while an operator uploads
// another artifact, the worker lists the artifacts and downloads the Windows driver ISO.
func TestArtifactUploadDoesNotBlockAnotherArtifact(t *testing.T) {
	env := newArtifactLockTestEnv(t)

	driver, err := env.d.artifact.Create(t.Context(), migration.Artifact{
		UUID: uuid.New(),
		Type: api.ARTIFACTTYPE_DRIVER,
		Properties: api.ArtifactPut{
			OS:            api.OSTYPE_WINDOWS,
			Architectures: []string{"x86_64"},
			Versions:      []string{"Server 2022"},
		},
	})
	require.NoError(t, err)

	const driverFile = "virtio-win.iso"
	const driverContent = "virtio-win driver ISO content"
	require.NoError(t, env.d.artifact.WriteFile(driver.UUID, driverFile, io.NopCloser(strings.NewReader(driverContent))))

	sdk := createLockTestSDK(t, env.d)
	finish := startPausedUpload(t, env, sdk.UUID, "vmware-sdk.tar.gz", "first part, ")

	list := artifactLockRequest(env.worker, http.MethodGet, env.serverURL+"/1.0/artifacts"+env.workerQuery, nil, env.workerHeader)
	require.NoError(t, list.err)
	require.Equal(t, http.StatusOK, list.status, list.body)
	require.Contains(t, list.body, driver.UUID.String())

	download := artifactLockRequest(env.worker, http.MethodGet, env.artifactURL(driver.UUID)+"/files/"+driverFile+env.workerQuery, nil, env.workerHeader)
	require.NoError(t, download.err, "The driver download waited for the upload of another artifact")
	require.Equal(t, http.StatusOK, download.status, download.body)
	require.Equal(t, driverContent, download.body)

	upload := finish("second part")
	require.Equal(t, http.StatusOK, upload.status, upload.body)

	requireArtifactUnlocked(t, sdk.UUID)
	content, err := os.ReadFile(filepath.Join(env.d.artifact.FileDirectory(sdk.UUID), "vmware-sdk.tar.gz"))
	require.NoError(t, err)
	require.Equal(t, "first part, second part", string(content))
}

// TestArtifactFileGetWaitsForTheUploadOfThatArtifact checks that a download reads the artifact only after an upload of
// the same artifact has ended, so it finds the file of a first upload.
func TestArtifactFileGetWaitsForTheUploadOfThatArtifact(t *testing.T) {
	env := newArtifactLockTestEnv(t)
	sdk := createLockTestSDK(t, env.d)
	recorder := &artifactLockRecorder{ArtifactService: env.d.artifact}
	env.d.artifact = recorder

	finish := startPausedUpload(t, env, sdk.UUID, "vmware-sdk.tar.gz", "first upload ")
	before := recorder.gets.Load()
	get := startArtifactLockRequest(env.admin, http.MethodGet, env.artifactURL(sdk.UUID)+"/files/vmware-sdk.tar.gz", nil)

	require.Never(t, func() bool { return recorder.gets.Load() != before }, artifactLockQuiet, 10*time.Millisecond,
		"The download read the artifact while an upload of it held the lock")

	upload := finish("of the SDK")
	require.Equal(t, http.StatusOK, upload.status, upload.body)

	res := waitArtifactLockResult(t, get)
	require.Equal(t, http.StatusOK, res.status, res.body)
	require.Equal(t, "first upload of the SDK", res.body)
	requireArtifactUnlocked(t, sdk.UUID)
}

// TestArtifactHandlersReadUnderTheLock checks that a request that waits for a delete of the same artifact reads the
// artifact only after the delete, so it finds it gone and changes nothing.
func TestArtifactHandlersReadUnderTheLock(t *testing.T) {
	update, err := json.Marshal(api.ArtifactPut{SourceType: api.SOURCETYPE_VMWARE, Description: "changed"})
	require.NoError(t, err)

	tests := []struct {
		name   string
		method string
		suffix string
		body   string
	}{
		{name: "update", method: http.MethodPut, body: string(update)},
		{name: "upload", method: http.MethodPost, suffix: "/files", body: "late SDK content"},
		{name: "file get", method: http.MethodGet, suffix: "/files/vmware-sdk.tar.gz"},
		{name: "file delete", method: http.MethodDelete, suffix: "/files/vmware-sdk.tar.gz"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			env := newArtifactLockTestEnv(t)
			sdk := createLockTestSDK(t, env.d)
			recorder := &artifactLockRecorder{ArtifactService: env.d.artifact}
			env.d.artifact = recorder

			entered, release := recorder.holdNextGet()
			t.Cleanup(release)
			deleted := startArtifactLockRequest(env.admin, http.MethodDelete, env.artifactURL(sdk.UUID), nil)
			select {
			case <-entered:
			case <-time.After(artifactLockTestWait):
				require.FailNow(t, "The delete did not read the artifact")
			}

			before := recorder.gets.Load()
			other := startArtifactLockRequest(env.admin, tc.method, env.artifactURL(sdk.UUID)+tc.suffix, strings.NewReader(tc.body))
			require.Never(t, func() bool { return recorder.gets.Load() != before }, artifactLockQuiet, 10*time.Millisecond,
				"The request read the artifact while a delete of it held the lock")

			release()
			res := waitArtifactLockResult(t, deleted)
			require.Equal(t, http.StatusOK, res.status, res.body)

			res = waitArtifactLockResult(t, other)
			require.Equal(t, http.StatusBadRequest, res.status, res.body)
			requireArtifactUnlocked(t, sdk.UUID)

			_, err := env.d.artifact.GetByUUID(t.Context(), sdk.UUID)
			require.ErrorIs(t, err, migration.ErrNotFound)
			_, err = os.Stat(env.d.artifact.FileDirectory(sdk.UUID))
			require.True(t, os.IsNotExist(err), "A request wrote into the deleted artifact: %v", err)
		})
	}
}

// TestArtifactLockIsReleased runs every locking handler on one artifact, one after another, and checks after each
// request that the lock of the artifact is free.
func TestArtifactLockIsReleased(t *testing.T) {
	env := newArtifactLockTestEnv(t)
	sdk := createLockTestSDK(t, env.d)
	update, err := json.Marshal(api.ArtifactPut{SourceType: api.SOURCETYPE_VMWARE, Description: "changed"})
	require.NoError(t, err)

	artifactURL := env.artifactURL(sdk.UUID)
	fileURL := artifactURL + "/files/vmware-sdk.tar.gz"
	steps := []struct {
		name       string
		method     string
		target     string
		body       string
		wantStatus int
		wantBody   string
	}{
		{name: "update", method: http.MethodPut, target: artifactURL, body: string(update), wantStatus: http.StatusOK},
		{name: "upload", method: http.MethodPost, target: artifactURL + "/files", body: "SDK content", wantStatus: http.StatusOK},
		{name: "file get", method: http.MethodGet, target: fileURL, wantStatus: http.StatusOK, wantBody: "SDK content"},
		{name: "file delete", method: http.MethodDelete, target: fileURL, wantStatus: http.StatusOK},
		{name: "missing file get", method: http.MethodGet, target: fileURL, wantStatus: http.StatusNotFound},
		{name: "delete", method: http.MethodDelete, target: artifactURL, wantStatus: http.StatusOK},
		{name: "update of the deleted artifact", method: http.MethodPut, target: artifactURL, body: string(update), wantStatus: http.StatusBadRequest},
	}

	for _, step := range steps {
		res := waitArtifactLockResult(t, startArtifactLockRequest(env.admin, step.method, step.target, strings.NewReader(step.body)))
		require.Equal(t, step.wantStatus, res.status, "%s: %s", step.name, res.body)
		if step.wantBody != "" {
			require.Equal(t, step.wantBody, res.body, step.name)
		}

		requireArtifactUnlocked(t, sdk.UUID)
	}
}
