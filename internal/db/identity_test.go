//go:build linux && cgo

package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/db/schema"
	dbdriver "github.com/FuturFusion/migration-manager/internal/db/sqlite"
)

func openIdentityDB(t *testing.T) (*sql.DB, string) {
	t.Helper()

	dir := t.TempDir()
	db, err := dbdriver.Open(dir)
	require.NoError(t, err)

	t.Cleanup(func() { _ = db.Close() })

	return db, dir
}

// rawUpTo applies the raw updates 1..version without the MMv2 history, as a stock build does (and, above the
// upstream base, as an MMv2 build from before the history did). An entry in replace stands for the update of that
// version.
func rawUpTo(t *testing.T, db *sql.DB, version int, replace map[int]schema.Update) {
	t.Helper()

	steps := map[int]schema.Update{}
	for v := 1; v <= version; v++ {
		update, ok := replace[v]
		if !ok {
			update = updates[v]
		}

		steps[v] = update
	}

	_, _, err := schema.NewFromMap(steps).Ensure(db)
	require.NoError(t, err)
}

// readTestHistory returns the MMv2 history, or nil when the table does not exist.
func readTestHistory(t *testing.T, db *sql.DB) map[int]string {
	t.Helper()

	var history map[int]string
	err := withTestTx(db, func(ctx context.Context, tx *sql.Tx) error {
		exists, err := historyExists(ctx, tx)
		if err != nil || !exists {
			return err
		}

		history, err = readHistory(ctx, tx)
		return err
	})
	require.NoError(t, err)

	return history
}

func testSchemaVersion(t *testing.T, db *sql.DB) int {
	t.Helper()

	var version int
	err := db.QueryRow("SELECT MAX(version) FROM schema").Scan(&version)
	require.NoError(t, err)

	return version
}

func withTestTx(db *sql.DB, f func(context.Context, *sql.Tx) error) error {
	tx, err := db.Begin()
	if err != nil {
		return err
	}

	err = f(context.Background(), tx)
	if err != nil {
		_ = tx.Rollback()
		return err
	}

	return tx.Commit()
}

func TestIdentityReleasedIDsNeverChange(t *testing.T) {
	released := map[int]string{
		20: "upstream:v0.8.4:1-20",
		21: "mmv2:queue-disk-library",
		22: "mmv2:queue-source-host-charge",
		23: "mmv2:queue-background-passes",
		24: "mmv2:queue-worker-recovery",
		25: "mmv2:queue-disk-copy-cursors",
	}

	for version, id := range released {
		require.Equal(t, id, identities[version], "schema version %d", version)
	}
}

func TestIdentityManifest(t *testing.T) {
	require.Equal(t, "upstream:v0.8.4:1-20", identities[upstreamBase])
	require.Len(t, identities, MaxSupportedSchema()-upstreamBase+1)

	seen := map[string]bool{}
	for version := upstreamBase; version <= MaxSupportedSchema(); version++ {
		id := identities[version]
		require.NotEmpty(t, id, "schema version %d has no id", version)
		require.False(t, seen[id], "id %q is used twice", id)
		seen[id] = true
	}
}

func TestIdentityFreshDatabase(t *testing.T) {
	db, dir := openIdentityDB(t)

	_, _, err := EnsureSchema(db, dir)
	require.NoError(t, err)
	require.Equal(t, MaxSupportedSchema(), testSchemaVersion(t, db))
	require.Equal(t, expectedHistory(MaxSupportedSchema()), readTestHistory(t, db))

	_, changed, err := EnsureSchema(db, dir)
	require.NoError(t, err)
	require.False(t, changed)
	require.Equal(t, expectedHistory(MaxSupportedSchema()), readTestHistory(t, db))
}

func TestIdentityStockUpgrade(t *testing.T) {
	for version := 1; version <= upstreamBase; version++ {
		db, dir := openIdentityDB(t)
		rawUpTo(t, db, version, nil)
		require.Nil(t, readTestHistory(t, db))

		_, changed, err := EnsureSchema(db, dir)
		require.NoError(t, err, "version %d", version)
		require.True(t, changed)
		require.Equal(t, MaxSupportedSchema(), testSchemaVersion(t, db))
		require.Equal(t, expectedHistory(MaxSupportedSchema()), readTestHistory(t, db), "version %d", version)
		require.FileExists(t, filepath.Join(dir, "local.db.bak"))

		// The stock backup holds the stock database at its starting version.
		require.Equal(t, version, backupVersion(t, filepath.Join(dir, "local.db.v0.8.4.bak")), "version %d", version)
	}
}

// stockDatabaseFile writes a stock database at the given version to path.
func stockDatabaseFile(t *testing.T, path string, version int) {
	t.Helper()

	db, dir := openIdentityDB(t)
	rawUpTo(t, db, version, nil)
	require.NoError(t, db.Close())

	data, err := os.ReadFile(filepath.Join(dir, "local.db"))
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, data, 0o600))
}

// markedUpTo builds a database update by update up to the version, through the wrapped updates, so that it has the
// MMv2 schema history of a build of that version.
func markedUpTo(t *testing.T, db *sql.DB, version int) {
	t.Helper()

	steps := map[int]schema.Update{}
	for v := 1; v <= version; v++ {
		steps[v] = updates[v]
	}

	s := schema.NewFromMap(withIdentities(steps))
	s.Check(checkIdentity)
	_, _, err := s.Ensure(db)
	require.NoError(t, err)
	require.Equal(t, expectedHistory(version), readTestHistory(t, db))
}

func TestIdentityStockBackupIsNeverOverwritten(t *testing.T) {
	for _, version := range []int{upstreamBase, upstreamBase + 1} {
		for _, kept := range []int{1, 10, upstreamBase} {
			db, dir := openIdentityDB(t)
			if version > upstreamBase {
				markedUpTo(t, db, version)
			} else {
				rawUpTo(t, db, version, nil)
			}

			stockPath := filepath.Join(dir, "local.db.v0.8.4.bak")
			stockDatabaseFile(t, stockPath, kept)
			before, err := os.ReadFile(stockPath)
			require.NoError(t, err)

			_, _, err = EnsureSchema(db, dir)
			require.NoError(t, err, "version %d, kept backup %d", version, kept)

			after, err := os.ReadFile(stockPath)
			require.NoError(t, err)
			require.Equal(t, before, after, "version %d, kept backup %d", version, kept)
			require.FileExists(t, filepath.Join(dir, "local.db.bak"))
		}
	}
}

func TestIdentityStockUpgradeWithAPatch(t *testing.T) {
	db, dir := openIdentityDB(t)
	rawUpTo(t, db, upstreamBase, nil)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "patch.local.sql"), []byte("SELECT 1;"), 0o600))

	_, _, err := EnsureSchema(db, dir)
	require.NoError(t, err)
	require.Equal(t, expectedHistory(MaxSupportedSchema()), readTestHistory(t, db))
	require.Equal(t, upstreamBase, backupVersion(t, filepath.Join(dir, "local.db.bak")))
	require.Equal(t, upstreamBase, backupVersion(t, filepath.Join(dir, "local.db.v0.8.4.bak")))
}

func TestIdentityStockBackupIsPrivate(t *testing.T) {
	for _, mask := range []int{0o022, 0o200} {
		for _, mode := range []os.FileMode{0o600, 0o644} {
			db, dir := openIdentityDB(t)
			rawUpTo(t, db, upstreamBase, nil)
			require.NoError(t, os.Chmod(filepath.Join(dir, "local.db"), mode))

			// A partial temporary file from an earlier crash is replaced.
			stockPath := filepath.Join(dir, "local.db.v0.8.4.bak")
			require.NoError(t, os.WriteFile(stockPath+".tmp", []byte("partial"), 0o644))

			old := syscall.Umask(mask)
			_, _, err := EnsureSchema(db, dir)
			syscall.Umask(old)
			require.NoError(t, err, "umask %o, database mode %v", mask, mode)

			fi, err := os.Stat(stockPath)
			require.NoError(t, err)
			require.Equal(t, os.FileMode(0o600), fi.Mode().Perm(), "umask %o, database mode %v", mask, mode)
			require.Equal(t, upstreamBase, backupVersion(t, stockPath))
			require.NoFileExists(t, stockPath+".tmp")
		}
	}
}

func TestIdentityStockBackupBeforeTheFirstStockUpdate(t *testing.T) {
	// Update 20 fails: a database at 19 already has its permanent backup when that update runs.
	orig := updates[upstreamBase]
	t.Cleanup(func() { updates[upstreamBase] = orig })
	updates[upstreamBase] = func(context.Context, *sql.Tx) error {
		return errors.New("broken stock update")
	}

	db, dir := openIdentityDB(t)
	rawUpTo(t, db, upstreamBase-1, nil)

	_, _, err := EnsureSchema(db, dir)
	require.ErrorContains(t, err, "broken stock update")
	require.Equal(t, upstreamBase-1, testSchemaVersion(t, db))
	require.Equal(t, upstreamBase-1, backupVersion(t, filepath.Join(dir, "local.db.v0.8.4.bak")))

	// An invalid existing backup is refused before that update.
	db, dir = openIdentityDB(t)
	rawUpTo(t, db, upstreamBase-1, nil)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "local.db.v0.8.4.bak"), []byte("earlier stock backup"), 0o600))

	_, _, err = EnsureSchema(db, dir)
	require.ErrorContains(t, err, "is not a stock Migration Manager database")
	require.Equal(t, upstreamBase-1, testSchemaVersion(t, db))
}

func TestIdentityStockBackupDirectoryIsSynced(t *testing.T) {
	db, dir := openIdentityDB(t)
	rawUpTo(t, db, upstreamBase, nil)

	old := syncDirectory
	t.Cleanup(func() { syncDirectory = old })

	// The first start publishes the backup, but the directory sync fails: no update runs.
	syncDirectory = func(string) error {
		return errors.New("directory sync failed")
	}

	_, _, err := EnsureSchema(db, dir)
	require.ErrorContains(t, err, "directory sync failed")
	require.Equal(t, upstreamBase, testSchemaVersion(t, db))
	require.FileExists(t, filepath.Join(dir, "local.db.v0.8.4.bak"))

	// The next start finds that backup; its directory sync fails too: still no update.
	_, _, err = EnsureSchema(db, dir)
	require.ErrorContains(t, err, "directory sync failed")
	require.Equal(t, upstreamBase, testSchemaVersion(t, db))

	// The start after that syncs the directory once before the updates.
	var synced []string
	syncDirectory = func(d string) error {
		synced = append(synced, d)
		return nil
	}

	_, _, err = EnsureSchema(db, dir)
	require.NoError(t, err)
	require.Equal(t, []string{dir}, synced)
	require.Equal(t, MaxSupportedSchema(), testSchemaVersion(t, db))
}

func TestIdentityStockBackupHoldsTheDatabaseBeforeThePatch(t *testing.T) {
	db, dir := openIdentityDB(t)
	rawUpTo(t, db, upstreamBase, nil)

	// A patch that writes far more than the page cache, so that SQLite spills uncommitted pages into local.db.
	patch := `CREATE TABLE patch_big (x BLOB);
WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < 3000) INSERT INTO patch_big SELECT randomblob(8192) FROM c;
`
	require.NoError(t, os.WriteFile(filepath.Join(dir, "patch.local.sql"), []byte(patch), 0o600))

	_, _, err := EnsureSchema(db, dir)
	require.NoError(t, err)

	// The permanent backup is the snapshot from before the patch: the same bytes as the rolling backup.
	rolling, err := os.ReadFile(filepath.Join(dir, "local.db.bak"))
	require.NoError(t, err)
	stock, err := os.ReadFile(filepath.Join(dir, "local.db.v0.8.4.bak"))
	require.NoError(t, err)
	require.Equal(t, rolling, stock)

	backup := openBackupCopy(t, filepath.Join(dir, "local.db.v0.8.4.bak"))
	var result string
	require.NoError(t, backup.QueryRow(`PRAGMA integrity_check`).Scan(&result))
	require.Equal(t, "ok", result)

	var tables int
	require.NoError(t, backup.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE name = 'patch_big'`).Scan(&tables))
	require.Equal(t, 0, tables)
	require.Equal(t, upstreamBase, testSchemaVersion(t, backup))
}

func TestIdentityRefusesAnInvalidStockBackup(t *testing.T) {
	// A version above 0 writes a database at that version; else the content is written as it is.
	cases := map[string]struct {
		content []byte
		version int
	}{
		"text":          {content: []byte("earlier stock backup")},
		"empty":         {content: []byte{}},
		"mmv2 database": {version: upstreamBase + 1},
	}

	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			db, dir := openIdentityDB(t)
			rawUpTo(t, db, upstreamBase, nil)

			stockPath := filepath.Join(dir, "local.db.v0.8.4.bak")
			if c.version > 0 {
				stockDatabaseFile(t, stockPath, c.version)
			} else {
				require.NoError(t, os.WriteFile(stockPath, c.content, 0o600))
			}

			before, err := os.ReadFile(stockPath)
			require.NoError(t, err)

			_, _, err = EnsureSchema(db, dir)
			require.ErrorContains(t, err, "is not a stock Migration Manager database")
			require.Equal(t, upstreamBase, testSchemaVersion(t, db))
			require.Nil(t, readTestHistory(t, db))

			after, err := os.ReadFile(stockPath)
			require.NoError(t, err)
			require.Equal(t, before, after)
		})
	}
}

// openBackupCopy opens a copy of a database backup; the copy is closed at the end of the test.
func openBackupCopy(t *testing.T, path string) *sql.DB {
	t.Helper()

	data, err := os.ReadFile(path)
	require.NoError(t, err)

	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "local.db"), data, 0o600))

	db, err := dbdriver.Open(dir)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	return db
}

// backupVersion opens a copy of a database backup and returns its schema version.
func backupVersion(t *testing.T, path string) int {
	t.Helper()

	data, err := os.ReadFile(path)
	require.NoError(t, err)

	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "local.db"), data, 0o600))

	db, err := dbdriver.Open(dir)
	require.NoError(t, err)

	defer func() { _ = db.Close() }()

	return testSchemaVersion(t, db)
}

// Schema 28 gives existing and new queue entries no failure record, no suppression and no inferred restore duty, and
// stores each of its columns (#236).
func TestQueueFailureRecoverySchema(t *testing.T) {
	for _, version := range []int{0, 27} {
		t.Run(fmt.Sprintf("from-%d", version), func(t *testing.T) {
			db, dir := openIdentityDB(t)
			ctx := t.Context()
			if version == 0 {
				_, _, err := EnsureSchema(db, dir)
				require.NoError(t, err)
			} else {
				markedUpTo(t, db, version)
			}

			_, err := db.ExecContext(ctx, `
INSERT INTO sources (id, name, source_type, properties) VALUES (1, 's', 'vmware', '{}');
INSERT INTO instances (id, uuid, last_update_from_source, source_id, overrides, properties)
VALUES (1, 'i', CURRENT_TIMESTAMP, 1, '{}', '{}');
INSERT INTO batches (id, name, status, status_message, include_expression, constraints, start_date, defaults, config)
VALUES (1, 'b', 'Running', '', 'true', '[]', CURRENT_TIMESTAMP, '{}', '{}');
INSERT INTO queue (instance_id, batch_id, migration_status, migration_status_message, import_stage,
                   secret_token, last_worker_status, placement, last_background_sync)
VALUES (1, 1, 'Error', 'failed', 'final', '', 0, '{"running":true}', CURRENT_TIMESTAMP);`)
			require.NoError(t, err)
			_, _, err = EnsureSchema(db, dir)
			require.NoError(t, err)
			require.Equal(t, "mmv2:queue-failure-recovery", readTestHistory(t, db)[28])

			check := func(flag bool, id string, command int) {
				t.Helper()
				var suppressed bool
				var execution string
				var cmd, bits int
				err := db.QueryRowContext(ctx, `SELECT final_restore_suppressed, failed_execution_id,
failed_command, obligations FROM queue`).Scan(&suppressed, &execution, &cmd, &bits)
				require.NoError(t, err)
				require.Equal(t, flag, suppressed)
				require.Equal(t, id, execution)
				require.Equal(t, command, cmd)
				require.Zero(t, bits)
			}

			check(false, "", 0)
			_, err = db.ExecContext(ctx, `UPDATE queue SET final_restore_suppressed=1, failed_execution_id='copy',
failed_command=2`)
			require.NoError(t, err)
			check(true, "copy", 2)
		})
	}
}

func TestIdentityUpgradesAMarkedOlderDatabase(t *testing.T) {
	db, dir := openIdentityDB(t)

	// A database that an earlier build with the history created update by update, one update before this build.
	markedUpTo(t, db, MaxSupportedSchema()-1)

	_, changed, err := EnsureSchema(db, dir)
	require.NoError(t, err)
	require.True(t, changed)
	require.Equal(t, expectedHistory(MaxSupportedSchema()), readTestHistory(t, db))

	// An MMv2 database is not a stock database: no stock backup.
	require.FileExists(t, filepath.Join(dir, "local.db.bak"))
	require.NoFileExists(t, filepath.Join(dir, "local.db.v0.8.4.bak"))
}

func TestIdentityRefusesUnmarkedMMv2Databases(t *testing.T) {
	// An update 21 of another build, without MMv2's columns.
	foreign := func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `CREATE TABLE upstream_feature (id INTEGER PRIMARY KEY)`)
		return err
	}

	type unmarked struct {
		version int
		replace map[int]schema.Update
		file    bool
	}

	var cases []unmarked
	for version := upstreamBase + 1; version <= MaxSupportedSchema(); version++ {
		// The file of the removed adoption path has no meaning: the result is the same with and without it.
		cases = append(cases, unmarked{version: version}, unmarked{version: version, file: true})
	}

	cases = append(cases, unmarked{version: upstreamBase + 1, replace: map[int]schema.Update{upstreamBase + 1: foreign}})

	for _, c := range cases {
		want := fmt.Sprintf("The database is at schema version %d without an MMv2 schema history; it may come from another Migration Manager build. Restore local.db.bak, or use the build that made it", c.version)
		for _, entry := range []string{"EnsureSchema", "Schema"} {
			t.Run(fmt.Sprintf("%d-file-%v-foreign-%v-%s", c.version, c.file, c.replace != nil, entry), func(t *testing.T) {
				db, dir := openIdentityDB(t)
				rawUpTo(t, db, c.version, c.replace)
				legacy := filepath.Join(dir, "adopt-mmv2-schema")
				var before os.FileInfo
				if c.file {
					require.NoError(t, os.WriteFile(legacy, []byte("lab"), 0o600))
					var err error
					before, err = os.Lstat(legacy)
					require.NoError(t, err)
				}

				var err error
				if entry == "EnsureSchema" {
					_, _, err = EnsureSchema(db, dir)
				} else {
					_, _, err = Schema().Ensure(db)
				}

				require.ErrorContains(t, err, want)
				require.Equal(t, c.version, testSchemaVersion(t, db))
				require.Nil(t, readTestHistory(t, db))
				require.NoFileExists(t, filepath.Join(dir, "local.db.bak"))
				require.NoFileExists(t, filepath.Join(dir, "local.db.v0.8.4.bak"))
				// The file of the removed adoption path is never created, changed or replaced.
				after, err := os.Lstat(legacy)
				if c.file {
					require.NoError(t, err)
					require.True(t, os.SameFile(before, after))
					require.Equal(t, before.Mode(), after.Mode())
					require.Equal(t, before.ModTime(), after.ModTime())
					data, err := os.ReadFile(legacy)
					require.NoError(t, err)
					require.Equal(t, "lab", string(data))
				} else {
					require.ErrorIs(t, err, os.ErrNotExist)
				}

				err = withTestTx(db, func(ctx context.Context, tx *sql.Tx) error {
					return checkIdentity(ctx, c.version, tx)
				})
				require.EqualError(t, err, want)
			})
		}
	}
}

func TestIdentityStockUpgradeRollsBackWithAFailedUpdate(t *testing.T) {
	db, _ := openIdentityDB(t)
	rawUpTo(t, db, upstreamBase, nil)

	// Update 21 records the history; update 22 fails: the whole start rolls back, the history included.
	steps := map[int]schema.Update{}
	for v := 1; v <= upstreamBase+1; v++ {
		steps[v] = updates[v]
	}

	steps[upstreamBase+2] = func(context.Context, *sql.Tx) error { return errors.New("broken update") }

	s := schema.NewFromMap(withIdentities(steps))
	s.Check(checkIdentity)
	_, _, err := s.Ensure(db)
	require.ErrorContains(t, err, "broken update")
	require.Equal(t, upstreamBase, testSchemaVersion(t, db))
	require.Nil(t, readTestHistory(t, db))
}

func TestIdentityNoStockBackupWithoutAStockUpdate(t *testing.T) {
	db, dir := openIdentityDB(t)

	_, _, err := EnsureSchema(db, dir)
	require.NoError(t, err)
	require.NoFileExists(t, filepath.Join(dir, "local.db.bak"))
	require.NoFileExists(t, filepath.Join(dir, "local.db.v0.8.4.bak"))

	// A start that runs only the patch file (hook version -1) makes the rolling backup, not the stock backup.
	require.NoError(t, os.WriteFile(filepath.Join(dir, "patch.local.sql"), []byte("SELECT 1;"), 0o600))

	_, _, err = EnsureSchema(db, dir)
	require.NoError(t, err)
	require.FileExists(t, filepath.Join(dir, "local.db.bak"))
	require.NoFileExists(t, filepath.Join(dir, "local.db.v0.8.4.bak"))
}

func TestIdentityRefusesWrongHistory(t *testing.T) {
	cases := map[string]string{
		"missing row":      `DELETE FROM mmv2_schema_history WHERE version = 22`,
		"other id":         `UPDATE mmv2_schema_history SET update_id = 'upstream:21' WHERE version = 21`,
		"missing base row": `DELETE FROM mmv2_schema_history WHERE version = 20`,
		"other base id":    `UPDATE mmv2_schema_history SET update_id = 'upstream:v0.9.0:1-20' WHERE version = 20`,
		"extra row":        `INSERT INTO mmv2_schema_history (version, update_id) VALUES (99, 'mmv2:unknown')`,
		"empty history":    `DELETE FROM mmv2_schema_history`,
	}

	for name, statement := range cases {
		t.Run(name, func(t *testing.T) {
			db, dir := openIdentityDB(t)
			_, _, err := EnsureSchema(db, dir)
			require.NoError(t, err)

			_, err = db.Exec(statement)
			require.NoError(t, err)

			_, _, err = EnsureSchema(db, dir)
			require.ErrorContains(t, err, "MMv2 schema history of the database")
		})
	}
}

func TestIdentityKeepsTheNewerDatabaseRefusal(t *testing.T) {
	db, dir := openIdentityDB(t)
	_, _, err := EnsureSchema(db, dir)
	require.NoError(t, err)

	// A newer build wrote its update and its history row.
	_, err = db.Exec(`INSERT INTO schema (version, updated_at) VALUES (?, strftime("%s"))`, MaxSupportedSchema()+1)
	require.NoError(t, err)
	_, err = db.Exec(`INSERT INTO mmv2_schema_history (version, update_id) VALUES (?, 'mmv2:a-later-update')`, MaxSupportedSchema()+1)
	require.NoError(t, err)

	_, _, err = EnsureSchema(db, dir)
	require.ErrorContains(t, err, "more recent than expected")
}

func TestIdentityRefusesAStockVersionWithAHistory(t *testing.T) {
	cases := map[string]string{
		"empty history": "",
		"base row":      `INSERT INTO mmv2_schema_history (version, update_id) VALUES (20, 'upstream:v0.8.4:1-20')`,
	}

	for name, statement := range cases {
		for version := 1; version <= upstreamBase; version++ {
			db, dir := openIdentityDB(t)
			rawUpTo(t, db, version, nil)

			_, err := db.Exec(historyTable)
			require.NoError(t, err)

			if statement != "" {
				_, err = db.Exec(statement)
				require.NoError(t, err)
			}

			before := readTestHistory(t, db)

			_, _, err = EnsureSchema(db, dir)
			require.ErrorContains(t, err, "already has an MMv2 schema history", "%s at version %d", name, version)
			require.Equal(t, version, testSchemaVersion(t, db))
			require.Equal(t, before, readTestHistory(t, db))
		}
	}
}

func TestIdentityRefusesAWrongOlderHistory(t *testing.T) {
	db, dir := openIdentityDB(t)

	// A marked database one update before this build whose row for 22 is not MMv2's: refused before the last update.
	markedUpTo(t, db, MaxSupportedSchema()-1)

	_, err := db.Exec(`UPDATE mmv2_schema_history SET update_id = 'mmv2:other' WHERE version = 22`)
	require.NoError(t, err)

	before := readTestHistory(t, db)

	_, _, err = EnsureSchema(db, dir)
	require.ErrorContains(t, err, "MMv2 schema history of the database")
	require.Equal(t, MaxSupportedSchema()-1, testSchemaVersion(t, db))
	require.Equal(t, before, readTestHistory(t, db))
}
