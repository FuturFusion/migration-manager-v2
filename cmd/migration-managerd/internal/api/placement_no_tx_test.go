package api

import (
	"context"
	"database/sql"
	"encoding/json"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/transaction"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// probeScriptlet logs the line that dbProbe answers, and sets no placement of its own.
const probeScriptlet = `
def placement(instance, batch):
	log_info('db-probe')`

// dbProbe answers each scriptlet log line "db-probe" with a database read that waits at most one second. The database
// has one connection, so the read fails when the scriptlet runs while a transaction holds that connection.
type dbProbe struct {
	db *sql.DB

	// hook, if set, runs after each probe read, while the scriptlet waits for the log line to return.
	hook func()

	mu   sync.Mutex
	runs int
	errs []error
}

func (p *dbProbe) Enabled(context.Context, slog.Level) bool {
	return true
}

func (p *dbProbe) Handle(_ context.Context, r slog.Record) error {
	if !strings.Contains(r.Message, "db-probe") {
		return nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	var one int
	err := p.db.QueryRowContext(ctx, "SELECT 1").Scan(&one)

	p.mu.Lock()
	p.runs++
	if err != nil {
		p.errs = append(p.errs, err)
	}

	p.mu.Unlock()

	if p.hook != nil {
		p.hook()
	}

	return nil
}

func (p *dbProbe) WithAttrs([]slog.Attr) slog.Handler {
	return p
}

func (p *dbProbe) WithGroup(string) slog.Handler {
	return p
}

// requireNoWait asserts that the scriptlet ran, and that no run found the database connection taken.
func (p *dbProbe) requireNoWait(t *testing.T) {
	t.Helper()

	p.mu.Lock()
	defer p.mu.Unlock()
	require.Positive(t, p.runs, "the placement scriptlet did not run")
	require.Empty(t, p.errs, "the placement scriptlet ran while a transaction held the database connection")
}

// installDBProbe makes the default logger, which the placement scriptlet uses, answer with dbProbe for this test.
func installDBProbe(t *testing.T, db *sql.DB) *dbProbe {
	t.Helper()

	p := &dbProbe{db: db}
	orig := slog.Default()
	slog.SetDefault(slog.New(p))
	t.Cleanup(func() { slog.SetDefault(orig) })

	return p
}

// cancelEntry returns a hook that cancels the queue entry of the instance.
func cancelEntry(instUUID uuid.UUID) func(t *testing.T, d *Daemon) {
	return func(t *testing.T, d *Daemon) {
		t.Helper()

		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()

		q, err := d.queue.GetByInstanceUUID(ctx, instUUID)
		if err == nil {
			_, err = d.queue.UpdateStatusByUUID(ctx, instUUID, api.MIGRATIONSTATUS_CANCELED, "Canceled by the test", q.ImportStage, q.GetWindowName())
		}

		assert.NoError(t, err)
	}
}

// changeInstance returns a hook that changes an override of the instance.
func changeInstance(instUUID uuid.UUID) func(t *testing.T, d *Daemon) {
	return func(t *testing.T, d *Daemon) {
		t.Helper()

		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()

		inst, err := d.instance.GetByUUID(ctx, instUUID)
		if err == nil {
			inst.Overrides.Comment = "changed by the test"
			err = d.instance.Update(ctx, inst, true)
		}

		assert.NoError(t, err)
	}
}

// seedScriptletBatch creates a source, a target, one instance and a defined batch that holds it, with the probe
// placement scriptlet.
func seedScriptletBatch(t *testing.T, d *Daemon) migration.Instance {
	t.Helper()

	src := migration.Source{Name: "src", SourceType: api.SOURCETYPE_VMWARE, Properties: json.RawMessage(`{"endpoint": "bar", "username":"u", "password":"p", "connectivity_status":"OK"}`)}
	_, err := d.source.Create(d.ShutdownCtx, src)
	require.NoError(t, err)

	tgt := migration.Target{Name: "tgt", TargetType: api.TARGETTYPE_INCUS, Properties: json.RawMessage(`{"endpoint": "bar", "create_limit": 5, "connection_timeout": "30s", "connectivity_status":"OK"}`)}
	_, err = d.target.Create(d.ShutdownCtx, tgt)
	require.NoError(t, err)

	inst := migration.Instance{
		UUID:                 uuid.New(),
		Source:               src.Name,
		SourceType:           src.SourceType,
		LastUpdateFromSource: time.Now(),
		Properties: api.InstanceProperties{
			InstancePropertiesConfigurable: api.InstancePropertiesConfigurable{Name: "vm1"},
			Location:                       "/vm1",
			Disks:                          []api.InstancePropertiesDisk{{Name: "vm1_disk_1", Capacity: 1024 * 1024 * 1024, Supported: true, BackgroundImportVerified: true}},
		},
	}

	_, err = d.instance.Create(d.ShutdownCtx, inst)
	require.NoError(t, err)

	batch := migration.Batch{
		Name: "b1",
		Defaults: api.BatchDefaults{
			Placement: api.BatchPlacement{Target: "tgt", TargetProject: "default", StoragePool: "default"},
		},
		Status:            api.BATCHSTATUS_DEFINED,
		IncludeExpression: "true",
		Config: api.BatchConfig{
			PlacementScriptlet:       probeScriptlet,
			BackgroundSyncInterval:   api.AsDuration(10 * time.Minute),
			FinalBackgroundSyncLimit: api.AsDuration(10 * time.Minute),
		},
	}

	_, err = d.batch.Create(d.ShutdownCtx, batch)
	require.NoError(t, err)

	return inst
}

// #238: the batch start runs the placement scriptlet with no open transaction.
func TestStartBatchByNameRunsTheScriptletWithNoOpenTransaction(t *testing.T) {
	d := daemonSetup(t)
	inst := seedScriptletBatch(t, d)

	probe := installDBProbe(t, d.db.DB)
	_, err := d.batch.StartBatchByName(t.Context(), "b1", d.window, d.network, d.queue)
	require.NoError(t, err)
	probe.requireNoWait(t)

	// The start queued the instance with the placement of the scriptlet run.
	q, err := d.queue.GetByInstanceUUID(d.ShutdownCtx, inst.UUID)
	require.NoError(t, err)
	require.Equal(t, "tgt", q.Placement.TargetName)
}

// #238: a retry runs the placement scriptlet with no open transaction, and then writes the new placement.
func TestRetryRunsTheScriptletWithNoOpenTransaction(t *testing.T) {
	d := daemonSetup(t)
	inst := seedScriptletBatch(t, d)

	_, err := d.batch.StartBatchByName(t.Context(), "b1", d.window, d.network, d.queue)
	require.NoError(t, err)
	q, err := d.queue.GetByInstanceUUID(d.ShutdownCtx, inst.UUID)
	require.NoError(t, err)
	q.MigrationStatus = api.MIGRATIONSTATUS_CANCELED
	require.NoError(t, d.queue.Update(d.ShutdownCtx, q))

	probe := installDBProbe(t, d.db.DB)
	_, err = d.queue.RetryByUUID(t.Context(), inst.UUID, d.network)
	require.NoError(t, err)
	probe.requireNoWait(t)

	// The retry queued the instance again.
	q, err = d.queue.GetByInstanceUUID(d.ShutdownCtx, inst.UUID)
	require.NoError(t, err)
	require.NotEqual(t, api.MIGRATIONSTATUS_CANCELED, q.MigrationStatus)
}

// The batch start refuses to queue with placements that were computed from inputs that changed while the scriptlets ran.
func TestStartBatchByNameRefusesInputsThatChangeDuringTheScriptlet(t *testing.T) {
	d := daemonSetup(t)
	inst := seedScriptletBatch(t, d)

	probe := installDBProbe(t, d.db.DB)
	var changed sync.Once
	probe.hook = func() {
		changed.Do(func() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()

			current, err := d.instance.GetByUUID(ctx, inst.UUID)
			if err == nil {
				current.Overrides.Comment = "changed"
				err = d.instance.Update(ctx, current, true)
			}

			assert.NoError(t, err)
		})
	}

	_, err := d.batch.StartBatchByName(t.Context(), "b1", d.window, d.network, d.queue)
	require.ErrorIs(t, err, migration.ErrOperationNotPermitted)
	probe.requireNoWait(t)

	_, err = d.queue.GetByInstanceUUID(d.ShutdownCtx, inst.UUID)
	require.ErrorIs(t, err, migration.ErrNotFound)
}

// A retry refuses to write a placement that was computed from inputs that changed while the scriptlet ran.
func TestApplyRetryRefusesChangedInputs(t *testing.T) {
	d := daemonSetup(t)
	inst := seedScriptletBatch(t, d)

	_, err := d.batch.StartBatchByName(t.Context(), "b1", d.window, d.network, d.queue)
	require.NoError(t, err)
	q, err := d.queue.GetByInstanceUUID(d.ShutdownCtx, inst.UUID)
	require.NoError(t, err)
	q.MigrationStatus = api.MIGRATIONSTATUS_CANCELED
	require.NoError(t, d.queue.Update(d.ShutdownCtx, q))

	plan, err := d.queue.PrepareRetry(t.Context(), inst.UUID, d.network)
	require.NoError(t, err)

	// The instance changes between the scriptlet and the write.
	current, err := d.instance.GetByUUID(d.ShutdownCtx, inst.UUID)
	require.NoError(t, err)
	current.Overrides.Comment = "changed"
	require.NoError(t, d.instance.Update(d.ShutdownCtx, current, true))

	_, err = d.queue.ApplyRetry(t.Context(), plan, d.network)
	require.ErrorIs(t, err, migration.ErrOperationNotPermitted)

	q, err = d.queue.GetByInstanceUUID(d.ShutdownCtx, inst.UUID)
	require.NoError(t, err)
	require.Equal(t, api.MIGRATIONSTATUS_CANCELED, q.MigrationStatus)
}

func TestApplyRetryRefusesSupersededPlan(t *testing.T) {
	d := daemonSetup(t)
	inst := seedScriptletBatch(t, d)
	_, err := d.batch.StartBatchByName(t.Context(), "b1", d.window, d.network, d.queue)
	require.NoError(t, err)
	q, err := d.queue.GetByInstanceUUID(t.Context(), inst.UUID)
	require.NoError(t, err)
	q.MigrationStatus = api.MIGRATIONSTATUS_CANCELED
	require.NoError(t, d.queue.Update(t.Context(), q))

	plan, err := d.queue.PrepareRetry(t.Context(), inst.UUID, d.network)
	require.NoError(t, err)
	_, err = d.queue.RetryByUUID(t.Context(), inst.UUID, d.network)
	require.NoError(t, err)
	_, err = d.queue.ApplyRetry(t.Context(), plan, d.network)
	require.ErrorIs(t, err, migration.ErrOperationNotPermitted)
	require.ErrorContains(t, err, "try again")
}

// The batch start, the retry and the reassessment refuse a caller that holds a transaction: the scriptlet and the
// source calls must not run inside it.
func TestScriptletCallersRefuseAnOpenTransaction(t *testing.T) {
	d := daemonSetup(t)
	inst := seedScriptletBatch(t, d)

	err := transaction.Do(t.Context(), func(ctx context.Context) error {
		_, err := d.batch.StartBatchByName(ctx, "b1", d.window, d.network, d.queue)
		require.ErrorContains(t, err, "transaction")

		_, err = d.reassessBlockedInstances(ctx, new([]loginKey))
		require.ErrorContains(t, err, "transaction")
		return nil
	})
	require.NoError(t, err)

	// A canceled entry that a retry would accept outside a transaction.
	_, err = d.batch.StartBatchByName(t.Context(), "b1", d.window, d.network, d.queue)
	require.NoError(t, err)
	q, err := d.queue.GetByInstanceUUID(d.ShutdownCtx, inst.UUID)
	require.NoError(t, err)
	q.MigrationStatus = api.MIGRATIONSTATUS_CANCELED
	require.NoError(t, d.queue.Update(d.ShutdownCtx, q))

	err = transaction.Do(t.Context(), func(ctx context.Context) error {
		_, err := d.queue.PrepareRetry(ctx, inst.UUID, d.network)
		require.ErrorContains(t, err, "transaction")
		return nil
	})
	require.NoError(t, err)

	_, err = d.queue.PrepareRetry(t.Context(), inst.UUID, d.network)
	require.NoError(t, err)
}
