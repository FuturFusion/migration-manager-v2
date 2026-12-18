//go:build linux

package target

import (
	"context"
	"errors"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"runtime/debug"
	"slices"
	"strings"
	"testing"

	incus "github.com/lxc/incus/v7/client"
	incusAPI "github.com/lxc/incus/v7/shared/api"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/server/sys"
	"github.com/FuturFusion/migration-manager/internal/util"
)

type backupPathTestIncus struct {
	incus.InstanceServer
	t         *testing.T
	poolName  string
	paths     []string
	createErr error
	volumes   []incusAPI.StorageVolume
}

func (c *backupPathTestIncus) GetStoragePoolVolumes(string) ([]incusAPI.StorageVolume, error) {
	return c.volumes, nil
}

func (c *backupPathTestIncus) GetStoragePool(string) (*incusAPI.StoragePool, string, error) {
	return &incusAPI.StoragePool{Name: c.poolName, Driver: "dir"}, "", nil
}

func (c *backupPathTestIncus) GetServer() (*incusAPI.Server, string, error) {
	return &incusAPI.Server{
		Environment: incusAPI.ServerEnvironment{
			StorageSupportedDrivers: []incusAPI.ServerStorageDriverInfo{
				{Name: "dir", Remote: false},
			},
		},
	}, "", nil
}

func (c *backupPathTestIncus) IsClustered() bool {
	return false
}

func (c *backupPathTestIncus) CreateStoragePoolVolumeFromBackup(_ string, args incus.StorageVolumeBackupArgs) (incus.Operation, error) {
	f, ok := args.BackupFile.(*os.File)
	require.True(c.t, ok, "backup reader must be an *os.File")
	c.paths = append(c.paths, f.Name())
	_, err := f.Stat()
	require.NoError(c.t, err)
	require.NoError(c.t, f.Close())
	if c.createErr != nil {
		return nil, c.createErr
	}

	c.volumes = append(c.volumes, incusAPI.StorageVolume{Type: "custom", Name: args.Name})
	return testOperation{}, nil
}

func requireWorkerBackupRemoved(t *testing.T, path string) {
	t.Helper()
	dir := filepath.Dir(path)
	require.Equal(t, filepath.Clean(util.CachePath()), filepath.Dir(dir))
	require.True(t, strings.HasPrefix(filepath.Base(dir), sys.WorkerImageBuildPrefix))
	require.Equal(t, "worker.tar.gz", filepath.Base(path))
	_, err := os.Stat(dir)
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestCreateStoragePoolVolumeFromBackupLocalPath(t *testing.T) {
	root := t.TempDir()
	t.Setenv("MIGRATION_MANAGER_DIR", root)
	require.NoError(t, os.MkdirAll(util.CachePath(), 0o700))
	imagePath := writeCheckedWorkerImage(t, root, []byte("worker image"))

	escapeDir := filepath.Join(root, "escaped")
	client := &backupPathTestIncus{t: t, poolName: "../../../escaped/x"}
	target := &InternalIncusTarget{incusClient: client}
	target.Name = "target"

	for i := 0; i < 2; i++ {
		// Each build starts from a pool without the volume.
		client.volumes = nil
		require.NoError(t, target.CreateStoragePoolVolumeFromBackup(context.Background(), "pool", imagePath, "x86_64", "worker"))
		require.Len(t, client.paths, i+1)
		requireWorkerBackupRemoved(t, client.paths[i])
	}

	require.NotEqual(t, filepath.Dir(client.paths[0]), filepath.Dir(client.paths[1]))

	client.volumes = nil
	client.createErr = errors.New("create failed")
	err := target.CreateStoragePoolVolumeFromBackup(context.Background(), "pool", imagePath, "x86_64", "worker")
	require.ErrorIs(t, err, client.createErr)
	require.Len(t, client.paths, 3)
	requireWorkerBackupRemoved(t, client.paths[2])

	_, err = os.Stat(escapeDir)
	require.ErrorIs(t, err, os.ErrNotExist)
	entries, err := os.ReadDir(util.CachePath())
	require.NoError(t, err)
	require.Empty(t, entries)

	err = target.CreateStoragePoolVolumeFromBackup(context.Background(), "pool", filepath.Join(root, "missing.img"), "x86_64", "worker")
	require.ErrorIs(t, err, os.ErrNotExist)
	require.Len(t, client.paths, 3)
	entries, err = os.ReadDir(util.CachePath())
	require.NoError(t, err)
	require.Empty(t, entries)
}

// openPaths returns the targets of the open file descriptors of the test process.
func openPaths(t *testing.T) []string {
	t.Helper()

	entries, err := os.ReadDir("/proc/self/fd")
	if errors.Is(err, fs.ErrNotExist) {
		t.Skip("No /proc/self/fd")
	}

	require.NoError(t, err)
	paths := make([]string, 0, len(entries))
	for _, e := range entries {
		path, err := os.Readlink(filepath.Join("/proc/self/fd", e.Name()))
		if errors.Is(err, fs.ErrNotExist) {
			// The descriptor of the directory read itself is closed by now.
			continue
		}

		require.NoError(t, err)
		paths = append(paths, path)
	}

	return paths
}

func TestCreateIncusBackupClosesImage(t *testing.T) {
	// Without automatic garbage collection, no finalizer can close a leaked file before the checks.
	defer debug.SetGCPercent(debug.SetGCPercent(-1))

	root := t.TempDir()
	imagePath := writeCheckedWorkerImage(t, root, []byte("worker image"))

	// procfs shows the resolved path.
	resolved, err := filepath.EvalSymlinks(imagePath)
	require.NoError(t, err)

	// The check finds an open image.
	f, err := os.Open(imagePath)
	require.NoError(t, err)
	require.Contains(t, openPaths(t), resolved)
	require.NoError(t, f.Close())
	require.NotContains(t, openPaths(t), resolved)

	pool := &incusAPI.StoragePool{Name: "pool", Driver: "dir"}

	// Success: the image is closed when the backup is built.
	require.NoError(t, createIncusBackup(context.Background(), filepath.Join(root, "backup.tar.gz"), imagePath, pool, "worker"))
	require.NotContains(t, openPaths(t), resolved)

	// An error after the image was opened (the backup folder does not exist): the image is closed too.
	err = createIncusBackup(context.Background(), filepath.Join(root, "missing", "backup.tar.gz"), imagePath, pool, "worker")
	require.Error(t, err)
	require.NotContains(t, openPaths(t), resolved)
}

// clusterBackupIncus is a cluster with one pool; each member (or "" for a shared pool) has scripted results.
type clusterBackupIncus struct {
	incus.InstanceServer
	members   []string
	shared    bool
	present   map[string]bool
	submitErr map[string]error
	waitErr   map[string]error
	submits   []string
	waits     []string
	files     []*os.File
	others    []incusAPI.StorageVolume

	// lateDone imports the volume of a member even when its wait fails; onUseTarget runs in UseTarget.
	lateDone    map[string]bool
	onUseTarget func()
}

func (c *clusterBackupIncus) GetStoragePool(string) (*incusAPI.StoragePool, string, error) {
	return &incusAPI.StoragePool{Name: "pool", Driver: "dir"}, "", nil
}

func (c *clusterBackupIncus) GetServer() (*incusAPI.Server, string, error) {
	return &incusAPI.Server{Environment: incusAPI.ServerEnvironment{StorageSupportedDrivers: []incusAPI.ServerStorageDriverInfo{{Name: "dir", Remote: c.shared}}}}, "", nil
}

func (c *clusterBackupIncus) IsClustered() bool {
	return true
}

func (c *clusterBackupIncus) GetClusterMemberNames() ([]string, error) {
	return c.members, nil
}

func (c *clusterBackupIncus) GetStoragePoolVolumes(string) ([]incusAPI.StorageVolume, error) {
	volumes := slices.Clone(c.others)
	for _, member := range append([]string{""}, c.members...) {
		if c.present[member] {
			volumes = append(volumes, incusAPI.StorageVolume{Type: "custom", Name: "worker", Location: member})
		}
	}

	return volumes, nil
}

func (c *clusterBackupIncus) UseTarget(member string) incus.InstanceServer {
	if c.onUseTarget != nil {
		c.onUseTarget()
	}

	return &clusterMemberIncus{cluster: c, member: member}
}

func (c *clusterBackupIncus) CreateStoragePoolVolumeFromBackup(pool string, args incus.StorageVolumeBackupArgs) (incus.Operation, error) {
	return (&clusterMemberIncus{cluster: c}).CreateStoragePoolVolumeFromBackup(pool, args)
}

type clusterMemberIncus struct {
	incus.InstanceServer
	cluster *clusterBackupIncus
	member  string
}

func (m *clusterMemberIncus) CreateStoragePoolVolumeFromBackup(_ string, args incus.StorageVolumeBackupArgs) (incus.Operation, error) {
	f, ok := args.BackupFile.(*os.File)
	if ok {
		m.cluster.files = append(m.cluster.files, f)
	}

	m.cluster.submits = append(m.cluster.submits, m.member)
	err := m.cluster.submitErr[m.member]
	if err != nil {
		return nil, err
	}

	return &clusterOperation{member: m}, nil
}

type clusterOperation struct {
	incus.Operation
	member *clusterMemberIncus
}

func (op *clusterOperation) WaitContext(context.Context) error {
	c := op.member.cluster
	c.waits = append(c.waits, op.member.member)
	err := c.waitErr[op.member.member]
	if err == nil || c.lateDone[op.member.member] {
		c.present[op.member.member] = true
	}

	return err
}

func newWorkerImage(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	t.Setenv("MIGRATION_MANAGER_DIR", root)
	require.NoError(t, os.MkdirAll(util.CachePath(), 0o700))
	imagePath := writeCheckedWorkerImage(t, root, []byte("worker image"))

	return imagePath
}

func TestCreateWorkerVolumeOnEveryMember(t *testing.T) {
	imagePath := newWorkerImage(t)
	submitErr := errors.New("submit refused")
	waitErr := errors.New("import failed")
	client := &clusterBackupIncus{
		members:   []string{"d", "c", "b", "a"},
		present:   map[string]bool{},
		submitErr: map[string]error{"b": submitErr},
		waitErr:   map[string]error{"a": waitErr, "c": waitErr},
	}

	target := &InternalIncusTarget{incusClient: client}

	// A cancelled context submits nothing, also when it ends during the first submission.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, target.CreateStoragePoolVolumeFromBackup(ctx, "pool", imagePath, "x86_64", "worker"), context.Canceled)
	ctx, cancel = context.WithCancel(context.Background())
	client.onUseTarget = cancel
	require.ErrorIs(t, target.CreateStoragePoolVolumeFromBackup(ctx, "pool", imagePath, "x86_64", "worker"), context.Canceled)
	require.Empty(t, client.submits)
	client.onUseTarget = nil

	// A failed member neither stops the other submits nor the waits; the error names every failed member.
	err := target.CreateStoragePoolVolumeFromBackup(context.Background(), "pool", imagePath, "x86_64", "worker")
	require.ErrorIs(t, err, submitErr)
	require.ErrorIs(t, err, waitErr)
	require.ErrorContains(t, err, `Failed to wait for worker volume "worker" on member "a"`)
	require.ErrorContains(t, err, `Failed to submit worker volume "worker" on member "b"`)
	require.ErrorContains(t, err, `Failed to wait for worker volume "worker" on member "c"`)
	require.Equal(t, []string{"a", "b", "c", "d"}, client.submits)
	require.Equal(t, []string{"a", "c", "d"}, client.waits)
	for _, f := range client.files {
		_, err := f.Stat()
		require.ErrorIs(t, err, os.ErrClosed)
	}

	complete, err := target.WorkerVolumeComplete(context.Background(), "pool", "worker")
	require.NoError(t, err)
	require.False(t, complete)

	// A retry imports only on the members that lack the volume.
	client.submits, client.waits = nil, nil
	client.submitErr, client.waitErr = nil, nil
	require.NoError(t, target.CreateStoragePoolVolumeFromBackup(context.Background(), "pool", imagePath, "x86_64", "worker"))
	require.Equal(t, []string{"a", "b", "c"}, client.submits)
	complete, err = target.WorkerVolumeComplete(context.Background(), "pool", "worker")
	require.NoError(t, err)
	require.True(t, complete)

	// A complete volume is not built again: a missing image is never read.
	client.submits = nil
	require.NoError(t, target.CreateStoragePoolVolumeFromBackup(context.Background(), "pool", filepath.Join(t.TempDir(), "missing.img"), "x86_64", "worker"))
	require.Empty(t, client.submits)
}

func TestCreateWorkerVolumeSharedPool(t *testing.T) {
	imagePath := newWorkerImage(t)
	client := &clusterBackupIncus{members: []string{"a", "b"}, shared: true, present: map[string]bool{}}
	target := &InternalIncusTarget{incusClient: client}

	// A shared pool of a cluster holds one volume for every member.
	require.NoError(t, target.CreateStoragePoolVolumeFromBackup(context.Background(), "pool", imagePath, "x86_64", "worker"))
	require.Equal(t, []string{""}, client.submits)
	require.Equal(t, []string{""}, client.waits)
	complete, err := target.WorkerVolumeComplete(context.Background(), "pool", "worker")
	require.NoError(t, err)
	require.True(t, complete)
}

func TestWorkerVolumeComplete(t *testing.T) {
	client := &clusterBackupIncus{
		members: []string{"a", "b"},
		present: map[string]bool{"a": true},
		others: []incusAPI.StorageVolume{
			{Type: "custom", Name: "other", Location: "b"},
			{Type: "virtual-machine", Name: "worker", Location: "b"},
		},
	}

	target := &InternalIncusTarget{incusClient: client}

	// Another volume on member b does not count.
	complete, err := target.WorkerVolumeComplete(context.Background(), "pool", "worker")
	require.NoError(t, err)
	require.False(t, complete)

	client.present["b"] = true
	complete, err = target.WorkerVolumeComplete(context.Background(), "pool", "worker")
	require.NoError(t, err)
	require.True(t, complete)

	// A volume of a local pool without a member is refused.
	client.others = append(client.others, incusAPI.StorageVolume{Type: "custom", Name: "worker"})
	_, err = target.WorkerVolumeComplete(context.Background(), "pool", "worker")
	require.ErrorContains(t, err, "has no cluster member")

	// A single server needs the volume once.
	single := &backupPathTestIncus{t: t, poolName: "pool"}
	target = &InternalIncusTarget{incusClient: single}
	complete, err = target.WorkerVolumeComplete(context.Background(), "pool", "worker")
	require.NoError(t, err)
	require.False(t, complete)

	single.volumes = []incusAPI.StorageVolume{{Type: "custom", Name: "worker"}}
	complete, err = target.WorkerVolumeComplete(context.Background(), "pool", "worker")
	require.NoError(t, err)
	require.True(t, complete)
}

func TestCreateWorkerVolumeWaitNotFound(t *testing.T) {
	imagePath := newWorkerImage(t)
	notFound := incusAPI.StatusErrorf(http.StatusNotFound, "Operation not found")
	client := &clusterBackupIncus{
		members:   []string{"b", "a"},
		present:   map[string]bool{},
		submitErr: map[string]error{"b": errors.New("submit refused")},
		waitErr:   map[string]error{"a": notFound},
	}

	target := &InternalIncusTarget{incusClient: client}

	// A vanished operation counts only when the volume is there; the errors come in member order.
	err := target.CreateStoragePoolVolumeFromBackup(context.Background(), "pool", imagePath, "x86_64", "worker")
	require.EqualError(t, err, `Worker volume "worker" is missing on member "a" after import`+"\n"+`Failed to submit worker volume "worker" on member "b": submit refused`)

	// The import finished and its operation was gone before the wait: the volume is there, so it counts.
	client.submitErr = nil
	client.lateDone = map[string]bool{"a": true}
	require.NoError(t, target.CreateStoragePoolVolumeFromBackup(context.Background(), "pool", imagePath, "x86_64", "worker"))
	require.Equal(t, []string{"a", "b", "a", "b"}, client.submits)
}
