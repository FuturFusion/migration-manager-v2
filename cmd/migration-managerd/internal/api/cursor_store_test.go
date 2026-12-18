package api

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/target"
	"github.com/FuturFusion/migration-manager/shared/api"
)

func TestQueueCursors(t *testing.T) {
	ctx := t.Context()
	f := newAdmissionFixture(t, "")
	f.source(t, "src", `{"endpoint":"bar","username":"u","password":"p","host_session_limit":4}`)
	f.batch(t, "batch", time.Time{})
	id := f.vm(t, "vm", "src", "batch", true)
	qid := f.entry(t, id).ID
	svc := f.d.queue
	db := f.d.db.DB

	exec := func(query string, args ...any) {
		t.Helper()
		_, err := db.ExecContext(ctx, query, args...)
		require.NoError(t, err)
	}

	// This test checks sequences and deliveries; its seeded cursors are not valid, so the final-import guard is off.
	exec(`UPDATE batches SET config = json_set(config, '$.allow_full_copy_at_finalize', json('true')) WHERE name = 'batch'`)

	seed := func() {
		t.Helper()
		exec(`INSERT INTO queue_cursors (queue_id, source_disk, version, state, change_id, generation, revision, publish_seq)
SELECT id, 'root', 1, 'COMPLETE', 'change', cursor_generation, 1, cursor_seq FROM queue WHERE id = ?
UNION ALL SELECT id, 'data', 1, 'INVALID', '', cursor_generation, 1, cursor_seq FROM queue WHERE id = ?`, qid, qid)
	}

	check := func(generation string, seq, deliveries, rows int) {
		t.Helper()
		var gotGeneration string
		var gotSeq, gotDeliveries, gotRows, preview int
		err := db.QueryRowContext(ctx, `SELECT cursor_generation, cursor_seq, cursor_deliveries, cursor_preview,
    (SELECT count(*) FROM queue_cursors WHERE queue_id = queue.id) FROM queue WHERE id = ?`, qid).
			Scan(&gotGeneration, &gotSeq, &gotDeliveries, &preview, &gotRows)
		require.NoError(t, err)
		require.Equal(t, generation, gotGeneration)
		require.Equal(t, seq, gotSeq)
		require.Equal(t, deliveries, gotDeliveries)
		require.Equal(t, rows, gotRows)
		require.Zero(t, preview)
	}

	// Fail either side of the transaction to catch a clear moved before or after the status change.
	rollback := func(generation string, seq, deliveries int, action func() error) {
		t.Helper()
		before := f.entry(t, id)
		for _, event := range []string{"UPDATE OF migration_status ON queue", "DELETE ON queue_cursors"} {
			exec("CREATE TRIGGER reject_write BEFORE " + event + " BEGIN SELECT RAISE(ABORT, 'injected failure'); END")
			require.ErrorContains(t, action(), "injected failure")
			exec("DROP TRIGGER reject_write")
			require.Equal(t, before, f.entry(t, id))
			check(generation, seq, deliveries, 2)
		}
	}

	exec("UPDATE queue SET cursor_preview = 1 WHERE id = ?", qid)
	state, err := f.admit(t)
	require.NoError(t, err)
	first := state["batch"].QueueEntries[id].CursorGeneration
	require.NoError(t, uuid.Validate(first))
	check(first, 1, 0, 0)
	seed()
	_, err = svc.UpdateStatusByUUID(ctx, id, api.MIGRATIONSTATUS_CREATING, "retry cleanup", migration.IMPORTSTAGE_BACKGROUND, nil)
	require.NoError(t, err)
	check(first, 1, 0, 2)
	f.failCreation(t, state, "batch", id)
	rollback(first, 1, 0, func() error {
		_, err := f.admit(t)
		return err
	})
	state, err = f.admit(t)
	require.NoError(t, err)
	b := state["batch"]
	entry := b.QueueEntries[id]
	generation := entry.CursorGeneration
	require.NoError(t, uuid.Validate(generation))
	require.NotEqual(t, first, generation)
	check(generation, 2, 0, 0)
	tgt := target.InternalIncusTarget{InternalTarget: target.NewInternalTarget(b.Targets[id].ToAPI(), "6.0")}
	def, err := tgt.CreateVMDefinition(b.Instances[id], nil, entry, "", "", api.MigrationNetworkPlacement{})
	require.NoError(t, err)
	require.Equal(t, generation, def.Config["user.migration.generation"])

	poll := func(want api.WorkerCommandType, seq, deliveries, rows int) migration.WorkerCommand {
		t.Helper()
		cmd, err := issueTestCommand(ctx, svc, id)
		require.NoError(t, err)
		require.Equal(t, want, cmd.Command)
		check(generation, seq, deliveries, rows)
		if want == api.WORKERCOMMAND_IDLE {
			require.Nil(t, cmd.Cursor)
		} else {
			require.Equal(t, &api.Cursor{Seq: int64(seq), Generation: generation, Deliveries: int64(deliveries), Disks: map[string]api.CursorDisk{}}, cmd.Cursor)
		}

		return cmd
	}

	success := func(cmd migration.WorkerCommand) {
		t.Helper()
		changed := int64(42)
		_, err := svc.ProcessWorkerUpdate(ctx, id, api.WorkerResponse{
			Command: cmd.Command, ExecutionID: cmd.ExecutionID, Status: api.WORKERRESPONSE_SUCCESS, ChangedBytes: &changed,
		})
		require.NoError(t, err)
	}

	_, err = svc.UpdateStatusByUUID(ctx, id, api.MIGRATIONSTATUS_IDLE, "ready", migration.IMPORTSTAGE_BACKGROUND, nil)
	require.NoError(t, err)

	// The host read of the VM is too old: the poll waits for a new one.
	require.NoError(t, svc.UpdateSourceHosts(ctx, map[uuid.UUID]string{id: "host"}, time.Now().UTC().Add(-time.Hour)))
	poll(api.WORKERCOMMAND_IDLE, 2, 0, 0)
	require.NoError(t, svc.UpdateSourceHosts(ctx, map[uuid.UUID]string{id: "host"}, time.Now().UTC()))
	seed()
	success(poll(api.WORKERCOMMAND_IMPORT_DISKS, 3, 1, 2))
	next := f.entry(t, id)
	require.True(t, next.LastPassChangedBytes.Valid)
	require.Equal(t, int64(42), next.LastPassChangedBytes.Int64)
	next.ImportStage = migration.IMPORTSTAGE_BACKGROUND
	require.NoError(t, svc.Update(ctx, next))
	exec("UPDATE queue SET cursor_preview = 1 WHERE id = ?", qid)
	poll(api.WORKERCOMMAND_IMPORT_DISKS, 4, 1, 0)
	seed()
	stale := f.entry(t, id)
	cmd := poll(api.WORKERCOMMAND_IMPORT_DISKS, 5, 2, 2)
	require.NoError(t, svc.Update(ctx, stale))
	check(generation, 5, 2, 2)
	success(cmd)
	require.False(t, f.entry(t, id).LastPassChangedBytes.Valid)
	poll(api.WORKERCOMMAND_FINALIZE_IMPORT, 6, 1, 2)
	success(poll(api.WORKERCOMMAND_FINALIZE_IMPORT, 7, 2, 2))

	rollback(generation, 7, 2, func() error {
		_, err := issueTestCommand(ctx, svc, id)
		return err
	})
	exec("UPDATE queue SET cursor_preview = 1 WHERE id = ?", qid)
	poll(api.WORKERCOMMAND_POST_IMPORT, 8, 2, 0)
	// A conversion sent again keeps the cursor; after its accepted RUNNING it is not sent again.
	resent := poll(api.WORKERCOMMAND_POST_IMPORT, 8, 2, 0)
	_, err = svc.ProcessWorkerUpdate(ctx, id, api.WorkerResponse{Command: resent.Command, ExecutionID: resent.ExecutionID, Status: api.WORKERRESPONSE_RUNNING})
	require.NoError(t, err)
	_, err = issueTestCommand(ctx, svc, id)
	require.Error(t, err)
	check(generation, 8, 2, 0)

	seed()
	cancel := func() error {
		_, _, err := svc.CancelByUUID(ctx, id)
		return err
	}

	rollback(generation, 8, 2, cancel)
	require.NoError(t, cancel())
	check(generation, 9, 2, 0)

	seed()
	retry := func() error {
		_, err := svc.RetryByUUID(ctx, id, f.d.network)
		return err
	}

	rollback(generation, 9, 2, retry)
	require.NoError(t, retry())
	check(generation, 10, 2, 0)
}

func TestCursorReports(t *testing.T) {
	ctx := t.Context()
	f := newAdmissionFixture(t, "")
	f.source(t, "src", admissionNoLimitSource)
	f.batch(t, "batch", time.Time{})
	id := f.vm(t, "vm", "src", "batch", true)
	state, err := f.admit(t)
	require.NoError(t, err)
	generation := state["batch"].QueueEntries[id].CursorGeneration
	svc := f.d.queue
	_, err = svc.UpdateStatusByUUID(ctx, id, api.MIGRATIONSTATUS_IDLE, "ready", migration.IMPORTSTAGE_BACKGROUND, nil)
	require.NoError(t, err)

	close(f.d.migrationCh)
	path := "/internal/worker/" + id.String()
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, path+"/:command", nil)
	req.SetPathValue("uuid", id.String())
	rec := httptest.NewRecorder()
	require.NoError(t, workerCommandPost(f.d, req).Render(rec))
	require.Equal(t, http.StatusOK, rec.Code)
	var result struct {
		Metadata api.WorkerCommand `json:"metadata"`
	}

	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &result))
	cmd := result.Metadata
	require.Equal(t, api.WORKERCOMMAND_IMPORT_DISKS, cmd.Command)
	require.Equal(t, &api.Cursor{Seq: 2, Generation: generation, Deliveries: 1, Disks: map[string]api.CursorDisk{}}, cmd.Cursor)

	inst, err := f.d.instance.GetByUUID(ctx, id)
	require.NoError(t, err)
	inst.Properties.Disks = []api.InstancePropertiesDisk{{Name: "root"}, {Name: "skip"}, {Name: "data", Supported: true}}
	require.NoError(t, f.d.instance.Update(ctx, inst, true))
	before := f.entry(t, id)
	report := api.CursorReport{Operation: api.CursorPublish, Generation: generation, Seq: 2, SourceDisk: "root", ChangeID: "disk/1"}
	update := api.WorkerResponse{Command: cmd.Command, ExecutionID: cmd.ExecutionID, Status: api.WORKERRESPONSE_CURSOR, Cursor: &report}
	refuse := func(t *testing.T, r api.WorkerResponse) {
		t.Helper()
		_, err := svc.ProcessWorkerUpdate(ctx, id, r)
		require.ErrorIs(t, err, migration.ErrOperationNotPermitted)
	}

	for _, tc := range []struct {
		name string
		edit func(*api.WorkerResponse)
	}{
		{"missing report", func(r *api.WorkerResponse) { r.Cursor = nil }},
		{"operation", func(r *api.WorkerResponse) { r.Cursor.Operation = "OTHER" }},
		{"sequence", func(r *api.WorkerResponse) { r.Cursor.Seq-- }},
		{"generation", func(r *api.WorkerResponse) { r.Cursor.Generation = "old" }},
		{"execution", func(r *api.WorkerResponse) { r.ExecutionID = "old" }},
		{"no execution", func(r *api.WorkerResponse) { r.ExecutionID = "" }},
		{"command", func(r *api.WorkerResponse) { r.Command = api.WORKERCOMMAND_FINALIZE_IMPORT }},
		{"unknown disk", func(r *api.WorkerResponse) { r.Cursor.SourceDisk = "missing" }},
		{"excluded disk", func(r *api.WorkerResponse) { r.Cursor.SourceDisk = "skip" }},
		{"change ID", func(r *api.WorkerResponse) { r.Cursor.ChangeID = "bad" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, payload := update, report
			r.Cursor = &payload
			tc.edit(&r)
			refuse(t, r)
		})
	}

	q := *before
	q.WorkerRecoverySince = sql.NullTime{Time: time.Now().UTC(), Valid: true}
	require.NoError(t, svc.Update(ctx, &q))
	refuse(t, update)
	q = *before
	q.MigrationStatus = api.MIGRATIONSTATUS_POST_IMPORT
	require.NoError(t, svc.Update(ctx, &q))
	postImport := update
	postImport.Command = api.WORKERCOMMAND_POST_IMPORT
	refuse(t, postImport)
	require.NoError(t, svc.Update(ctx, before))

	db := f.d.db.DB
	exec := func(query string, args ...any) {
		t.Helper()
		_, err := db.ExecContext(ctx, query, args...)
		require.NoError(t, err)
	}

	require.False(t, before.HeartbeatCapable)
	want := *before
	post := func(ok bool) {
		t.Helper()
		f.d.queueHandler.RemoveFromCache(id)
		body, err := json.Marshal(update)
		require.NoError(t, err)
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, path+"/:update", bytes.NewReader(body))
		req.SetPathValue("uuid", id.String())
		rec := httptest.NewRecorder()
		require.NoError(t, workerUpdatePost(f.d, req).Render(rec))
		require.Equal(t, ok, rec.Code == http.StatusOK, rec.Body.String())
		require.Equal(t, ok, f.d.queueHandler.HeartbeatSeen(id))
		require.Equal(t, !ok, f.d.queueHandler.LastWorkerUpdate(id).IsZero())
		want.HeartbeatCapable = want.HeartbeatCapable || ok
		require.Equal(t, &want, f.entry(t, id))
		if ok {
			var reply struct {
				Metadata api.CursorAck `json:"metadata"`
			}

			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &reply))
			require.Equal(t, api.CursorAck(report), reply.Metadata)
		}
	}

	// Fail at commit, after the publish statement succeeded.
	exec("CREATE TABLE commit_failure (id INTEGER REFERENCES queue(id) DEFERRABLE INITIALLY DEFERRED)")
	exec("CREATE TRIGGER fail_commit AFTER INSERT ON queue_cursors BEGIN INSERT INTO commit_failure VALUES (-1); END")
	post(false)
	exec("DROP TRIGGER fail_commit")
	post(true)
	exec("CREATE TRIGGER no_insert BEFORE INSERT ON queue_cursors BEGIN SELECT RAISE(ABORT, 'repeat'); END")
	exec("CREATE TRIGGER no_update BEFORE UPDATE ON queue_cursors BEGIN SELECT RAISE(ABORT, 'repeat'); END")
	post(true)
	exec("DROP TRIGGER no_insert")
	exec("DROP TRIGGER no_update")

	checkDisk := func(state string, revision int) {
		t.Helper()
		var gotState, change, gen string
		var rev int
		var seq int64
		err := db.QueryRowContext(ctx, `SELECT state, change_id, generation, revision, publish_seq
FROM queue_cursors WHERE queue_id = ? AND source_disk = ?`, before.ID, report.SourceDisk).Scan(&gotState, &change, &gen, &rev, &seq)
		require.NoError(t, err)
		require.Equal(t, []any{state, report.ChangeID, generation, revision, report.Seq}, []any{gotState, change, gen, rev, seq})
	}

	checkDisk("COMPLETE", 1)
	report.ChangeID = ""
	post(true)
	checkDisk("INVALID", 2)
	report.SourceDisk, report.ChangeID = "data", "data/2"
	post(true)
	exec(`INSERT INTO queue_cursors (queue_id, source_disk, state, change_id, generation, version, revision, publish_seq)
VALUES (?, 'old', 'COMPLETE', 'old/1', 'previous', 1, 1, 1), (?, 'partial', 'PARTIAL', 'disk/1', ?, 1, 1, 1)`, before.ID, before.ID, generation)
	report = api.CursorReport{Operation: api.CursorPreviewBegin, Generation: generation, Seq: 2}
	post(true)
	report.Operation = api.CursorPreviewEnd
	post(true)
	next, err := issueTestCommand(ctx, svc, id)
	require.NoError(t, err)
	require.Equal(t, &api.Cursor{Seq: 3, Generation: generation, Deliveries: 2, Disks: map[string]api.CursorDisk{
		"data": {State: api.CursorComplete, ChangeID: "data/2"},
	}}, next.Cursor)

	update.ExecutionID = next.ExecutionID
	post(false)
	report = api.CursorReport{Operation: api.CursorPublish, Generation: generation, Seq: 3, SourceDisk: "data", ChangeID: "data/2"}
	post(true)
	checkDisk("COMPLETE", 2)
	report = api.CursorReport{Operation: api.CursorPreviewBegin, Generation: generation, Seq: 3}
	post(true)
	checkPreview := func(seq, mark, rows int) {
		t.Helper()
		var gotSeq, gotMark, count int
		err := db.QueryRowContext(ctx, `SELECT cursor_seq, cursor_preview,
    (SELECT count(*) FROM queue_cursors WHERE queue_id = queue.id) FROM queue WHERE id = ?`, before.ID).Scan(&gotSeq, &gotMark, &count)
		require.NoError(t, err)
		require.Equal(t, []int{seq, mark, rows}, []int{gotSeq, gotMark, count})
	}

	checkPreview(3, 1, 4)
	exec("CREATE TRIGGER fail_delivery BEFORE UPDATE OF cursor_deliveries ON queue BEGIN SELECT RAISE(ABORT, 'delivery'); END")
	_, err = issueTestCommand(ctx, svc, id)
	require.ErrorContains(t, err, "delivery")
	exec("DROP TRIGGER fail_delivery")
	checkPreview(3, 1, 4)
	next, err = issueTestCommand(ctx, svc, id)
	require.NoError(t, err)
	require.Equal(t, &api.Cursor{Seq: 4, Generation: generation, Deliveries: 3, Disks: map[string]api.CursorDisk{}}, next.Cursor)
	checkPreview(4, 0, 0)
	update.ExecutionID, report.Seq = next.ExecutionID, 4
	svc.RevokeWorkerExecution(id)
	refuse(t, update)
}
