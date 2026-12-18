//go:build linux && cgo

package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/FuturFusion/migration-manager/internal/db/schema"
)

// upstreamBase is the last schema update of the stock Migration Manager v0.8.4. Updates up to it are the shared
// upstream history; every later update is MMv2's own.
const upstreamBase = 20

// identities names the upstream base and every MMv2 update. An id never changes and is never reused; a new schema
// update adds its id here in the same change.
var identities = map[int]string{
	20: "upstream:v0.8.4:1-20",
	21: "mmv2:queue-disk-library",
	22: "mmv2:queue-source-host-charge",
	23: "mmv2:queue-background-passes",
	24: "mmv2:queue-worker-recovery",
	25: "mmv2:queue-disk-copy-cursors",
	26: "mmv2:queue-final-guard-diverted",
	27: "mmv2:queue-obligations",
	28: "mmv2:queue-failure-recovery",
	29: "mmv2:queue-worker-park",
	30: "mmv2:queue-heartbeat-capable",
}

// expectedHistory returns the history rows that a database at the given version must hold.
func expectedHistory(current int) map[int]string {
	rows := map[int]string{}
	if current <= upstreamBase {
		return rows
	}

	for version := upstreamBase; version <= current; version++ {
		rows[version] = identities[version]
	}

	return rows
}

func historyExists(ctx context.Context, tx *sql.Tx) (bool, error) {
	var count int
	err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'mmv2_schema_history'`).Scan(&count)
	if err != nil {
		return false, fmt.Errorf("Failed to look for the MMv2 schema history: %w", err)
	}

	return count == 1, nil
}

// historyTable is the MMv2 schema history. The schema dump leaves it out, as it leaves out the `schema` table.
const historyTable = `
CREATE TABLE IF NOT EXISTS mmv2_schema_history (
    version   INTEGER PRIMARY KEY,
    update_id TEXT NOT NULL UNIQUE
)`

func createHistory(ctx context.Context, tx *sql.Tx) error {
	_, err := tx.ExecContext(ctx, historyTable)
	if err != nil {
		return fmt.Errorf("Failed to create the MMv2 schema history: %w", err)
	}

	return nil
}

func writeHistory(ctx context.Context, tx *sql.Tx, from int, to int) error {
	for version := from; version <= to; version++ {
		_, err := tx.ExecContext(ctx, `INSERT INTO mmv2_schema_history (version, update_id) VALUES (?, ?)`, version, identities[version])
		if err != nil {
			return fmt.Errorf("Failed to record schema version %d in the MMv2 schema history: %w", version, err)
		}
	}

	return nil
}

func readHistory(ctx context.Context, tx *sql.Tx) (map[int]string, error) {
	rows, err := tx.QueryContext(ctx, `SELECT version, update_id FROM mmv2_schema_history`)
	if err != nil {
		return nil, fmt.Errorf("Failed to read the MMv2 schema history: %w", err)
	}

	defer func() { _ = rows.Close() }()

	history := map[int]string{}
	for rows.Next() {
		var version int
		var id string
		err := rows.Scan(&version, &id)
		if err != nil {
			return nil, fmt.Errorf("Failed to read the MMv2 schema history: %w", err)
		}

		history[version] = id
	}

	err = rows.Err()
	if err != nil {
		return nil, fmt.Errorf("Failed to read the MMv2 schema history: %w", err)
	}

	return history, nil
}

// keepStockBackup copies the stock database to path+".v0.8.4.bak" as a new private file (mode 0600, whatever the
// umask and the mode of the database), through a temporary file and a rename, so that a crash never leaves a
// partial backup under the final name. Its source is the rolling backup path+".bak" that the same start made before
// any change (before the optional patch file), never the live database inside the schema transaction.
func keepStockBackup(path string) error {
	source := path + ".bak"
	dest := path + ".v0.8.4.bak"
	tmp := dest + ".tmp"

	err := os.Remove(tmp)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}

	src, err := os.Open(source)
	if err != nil {
		return err
	}

	defer func() { _ = src.Close() }()

	out, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}

	err = out.Chmod(0o600)
	if err == nil {
		_, err = io.Copy(out, src)
	}

	if err == nil {
		err = out.Sync()
	}

	closeErr := out.Close()
	if err == nil {
		err = closeErr
	}

	if err == nil {
		err = os.Rename(tmp, dest)
	}

	if err != nil {
		_ = os.Remove(tmp)
		return err
	}

	// The new name must survive a power loss before any update commits.
	return syncDirectory(filepath.Dir(dest))
}

// syncDirectory makes the entries of a directory durable. It is a variable so that a test can observe and fail it.
var syncDirectory = func(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}

	err = d.Sync()
	closeErr := d.Close()
	if err == nil {
		err = closeErr
	}

	return err
}

// checkStockBackup refuses an existing stock backup that is not a stock database, so that an update of a stock
// database never runs without a way back.
func checkStockBackup(path string) error {
	refused := fmt.Errorf("%s is not a stock Migration Manager database (schema version 1 to %d); move it away and start again", path, upstreamBase)
	backup, err := sql.Open("sqlite3_with_fk", "file:"+path+"?mode=ro")
	if err != nil {
		return refused
	}

	defer func() { _ = backup.Close() }()

	var version int
	err = backup.QueryRow(`SELECT MAX(version) FROM schema`).Scan(&version)
	if err != nil || version < 1 || version > upstreamBase {
		return refused
	}

	return nil
}

// checkIdentity is the schema check: it runs inside the schema transaction before any update and refuses a database
// whose history after the upstream base is not MMv2's. A refusal rolls the transaction back.
func checkIdentity(ctx context.Context, current int, tx *sql.Tx) error {
	if current > MaxSupportedSchema() {
		// The schema framework refuses a newer database with its own message.
		return nil
	}

	exists, err := historyExists(ctx, tx)
	if err != nil {
		return err
	}

	if current == 0 {
		// An empty database: the fresh schema (identityFreshSQL) or the updates write the history.
		if exists {
			return fmt.Errorf("The empty database already has an MMv2 schema history")
		}

		return nil
	}

	if exists && current <= upstreamBase {
		// Only update 21 and the fresh schema create the history, so a database at a stock version never has one.
		return fmt.Errorf("The database is at the stock schema version %d but already has an MMv2 schema history; restore local.db.bak", current)
	}

	if !exists {
		if current <= upstreamBase {
			// The stock history: the MMv2 updates record themselves.
			return nil
		}

		// MMv2 builds record the history since 8d78cfe5; above the upstream base, a database without it is refused.
		return fmt.Errorf("The database is at schema version %d without an MMv2 schema history; it may come from another Migration Manager build. Restore local.db.bak, or use the build that made it", current)
	}

	history, err := readHistory(ctx, tx)
	if err != nil {
		return err
	}

	want := expectedHistory(current)
	for version := range history {
		_, ok := want[version]
		if !ok {
			return fmt.Errorf("The MMv2 schema history of the database has version %d, which this database at schema version %d cannot have", version, current)
		}
	}

	for version, id := range want {
		if history[version] != id {
			return fmt.Errorf("The MMv2 schema history of the database does not match this build at schema version %d (expected %q, found %q)", version, id, history[version])
		}
	}

	return nil
}

// identityFreshSQL creates the history of a fresh database at the newest version; it follows the fresh schema in the
// same statement.
func identityFreshSQL() string {
	statements := []string{historyTable}

	for version := upstreamBase; version <= MaxSupportedSchema(); version++ {
		id := strings.ReplaceAll(identities[version], "'", "''")
		statements = append(statements, fmt.Sprintf("INSERT INTO mmv2_schema_history (version, update_id) VALUES (%d, '%s')", version, id))
	}

	return ";\n" + strings.Join(statements, ";\n") + ";\n"
}

// withIdentities wraps every MMv2 update so that it records its id in the same transaction. The raw updates stay
// unchanged, so the generated fresh schema does not hold the history table.
func withIdentities(updates map[int]schema.Update) map[int]schema.Update {
	wrapped := make(map[int]schema.Update, len(updates))
	for version, update := range updates {
		if version <= upstreamBase {
			wrapped[version] = update
			continue
		}

		wrapped[version] = func(ctx context.Context, tx *sql.Tx) error {
			err := update(ctx, tx)
			if err != nil {
				return err
			}

			from := version
			if version == upstreamBase+1 {
				err := createHistory(ctx, tx)
				if err != nil {
					return err
				}

				from = upstreamBase
			}

			return writeHistory(ctx, tx, from, version)
		}
	}

	return wrapped
}
