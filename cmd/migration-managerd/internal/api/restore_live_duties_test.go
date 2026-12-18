package api

import (
	"database/sql"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/server/sys"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// A duty committed after the restore admission refuses the restore at start: the live state stays (#454).
func TestRestoreBackupLiveDuties(t *testing.T) {
	for _, tc := range []struct {
		name        string
		status      api.MigrationStatusType
		obligations int
		recovery    sql.NullTime
	}{
		{"cleanup", api.MIGRATIONSTATUS_CANCELED, migration.CleanupOwed, sql.NullTime{}},
		{"source recovery", api.MIGRATIONSTATUS_ERROR, 0, sql.NullTime{Time: time.Now().UTC(), Valid: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newWatchdogFixture(t)
			t.Cleanup(func() { require.NoError(t, f.d.db.Close()) })

			f.closePair(t, api.MIGRATIONSTATUS_FINISHED, api.MIGRATIONSTATUS_ERROR)
			f.setEntry(t, f.vm3, tc.status, migration.IMPORTSTAGE_COMPLETE, false)

			root := t.TempDir()
			d := &Daemon{os: &sys.OS{VarDir: filepath.Join(root, "var"), DatabaseDir: f.d.db.Dir, CacheDir: t.TempDir()}}
			require.NoError(t, os.MkdirAll(d.os.VarDir, 0o755))
			backup := filepath.Join(d.os.CacheDir, "backup.tar.gz")
			sentinel := filepath.Join(d.os.VarDir, "sentinel")
			require.NoError(t, os.WriteFile(backup, []byte("dummy backup"), 0o600))
			require.NoError(t, os.WriteFile(sentinel, []byte("live"), 0o600))

			// The duty commits after the upload, before the replacement daemon starts.
			q := f.entry(t, f.vm3)
			q.Obligations = tc.obligations
			q.WorkerRecoverySince = tc.recovery
			require.NoError(t, f.d.queue.Update(t.Context(), q))
			before := f.entry(t, f.vm3)
			require.NoError(t, f.d.db.Close())

			changed, err := d.restoreBackup(t.Context())
			require.EqualError(t, err, "Restore refused: the live queue still owes a cleanup or a source recovery; the live state was kept, upload the backup again after the recovery completes")
			require.False(t, changed)
			require.NoFileExists(t, backup)

			// No stage was made next to the live tree, and the live tree is unchanged.
			entries, err := os.ReadDir(root)
			require.NoError(t, err)
			require.Len(t, entries, 1)
			data, err := os.ReadFile(sentinel)
			require.NoError(t, err)
			require.Equal(t, "live", string(data))

			// Nothing is staged any more.
			changed, err = d.restoreBackup(t.Context())
			require.NoError(t, err)
			require.False(t, changed)

			f.d = daemonSetupAt(t, d.os.DatabaseDir)
			require.Equal(t, before, f.entry(t, f.vm3))
		})
	}
}

// The live duty check reads only the duty columns that the schema has (#454).
func TestLiveQueueHasDuties(t *testing.T) {
	t.Run("no database", func(t *testing.T) {
		dir := t.TempDir()
		pending, err := liveQueueHasDuties(t.Context(), dir)
		require.NoError(t, err)
		require.False(t, pending)
		require.NoFileExists(t, filepath.Join(dir, "local.db"))
	})

	for _, tc := range []struct {
		name  string
		setup string
		want  bool
	}{
		{"no queue", `CREATE TABLE other (id INTEGER)`, false},
		{"neither column", `CREATE TABLE queue (id INTEGER)`, false},
		{"recovery only, clean", `CREATE TABLE queue (worker_recovery_since DATETIME); INSERT INTO queue VALUES (NULL)`, false},
		{"recovery only, claimed", `CREATE TABLE queue (worker_recovery_since DATETIME); INSERT INTO queue VALUES ('2026-01-01 00:00:00')`, true},
		{"obligations only", `CREATE TABLE queue (obligations INTEGER); INSERT INTO queue VALUES (0), (4)`, true},
		{"both columns, clean", `CREATE TABLE queue (obligations INTEGER, worker_recovery_since DATETIME); INSERT INTO queue VALUES (0, NULL)`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			conn, err := sql.Open("sqlite3_with_fk", filepath.Join(dir, "local.db"))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, conn.Close()) })

			_, err = conn.ExecContext(t.Context(), tc.setup)
			require.NoError(t, err)

			pending, err := liveQueueHasDuties(t.Context(), dir)
			require.NoError(t, err)
			require.Equal(t, tc.want, pending)
		})
	}
}

// A live database that cannot be read refuses the restore and stays as it is (#454).
func TestRestoreBackupUnreadableLiveQueue(t *testing.T) {
	root := t.TempDir()
	dbDir := filepath.Join(root, "database")
	require.NoError(t, os.MkdirAll(dbDir, 0o755))
	path := filepath.Join(dbDir, "local.db")
	invalid := []byte("not a SQLite database")
	require.NoError(t, os.WriteFile(path, invalid, 0o600))

	_, err := liveQueueHasDuties(t.Context(), dbDir)
	require.Error(t, err)

	d := &Daemon{os: &sys.OS{VarDir: filepath.Join(root, "var"), DatabaseDir: dbDir, CacheDir: t.TempDir()}}
	require.NoError(t, os.MkdirAll(d.os.VarDir, 0o755))
	backup := filepath.Join(d.os.CacheDir, "backup.tar.gz")
	require.NoError(t, os.WriteFile(backup, []byte("dummy backup"), 0o600))

	_, err = d.restoreBackup(t.Context())
	require.ErrorContains(t, err, "Restore refused: the live queue could not be read")
	require.NoFileExists(t, backup)

	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, invalid, data)

	_, err = d.restoreBackup(t.Context())
	require.NoError(t, err)
}
