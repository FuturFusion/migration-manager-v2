package migration

import (
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/shared/api"
)

func issueTestImport(e *workerExecutions, id uuid.UUID, visit WorkerVisit) string {
	execution := e.issue(id)
	e.chargeDispatch(id, visit, execution)

	return execution
}

func TestImportDispatchLimits(t *testing.T) {
	tests := []struct {
		status api.MigrationStatusType
		stage  ImportStage
		limit  int
	}{
		{api.MIGRATIONSTATUS_FINAL_IMPORT, IMPORTSTAGE_FINAL, 3},
		{api.MIGRATIONSTATUS_BACKGROUND_IMPORT, IMPORTSTAGE_BACKGROUND, 6},
	}

	for _, tc := range tests {
		t.Run(string(tc.status), func(t *testing.T) {
			e := newWorkerExecutions()
			id := uuid.New()
			v := WorkerVisit{EntryID: 1, SecretToken: uuid.New(), MigrationStatus: tc.status, ImportStage: tc.stage}
			var last string
			for i := range tc.limit {
				n, refused := e.refuseDispatch(id, v)
				require.False(t, refused)
				require.Equal(t, i, n)
				last = issueTestImport(e, id, v)
			}

			n, marked := e.dispatchesExhausted(id, v)
			require.Equal(t, tc.limit, n)
			require.False(t, marked)

			for range 2 {
				n, refused := e.refuseDispatch(id, v)
				require.Equal(t, tc.limit, n)
				require.True(t, refused)
				require.False(t, e.refundDispatch(id, last))
			}
		})
	}
}

func TestImportDispatchRefund(t *testing.T) {
	id := uuid.New()
	v := WorkerVisit{EntryID: 1, SecretToken: uuid.New(), MigrationStatus: api.MIGRATIONSTATUS_FINAL_IMPORT, ImportStage: IMPORTSTAGE_FINAL}
	check := func(t *testing.T, e *workerExecutions, want int) {
		t.Helper()

		count, marked := e.dispatchesExhausted(id, v)
		require.Equal(t, want, count)
		require.False(t, marked)
	}

	t.Run("current execution only once", func(t *testing.T) {
		e := newWorkerExecutions()
		e.consumeStallRestart(id, v)
		first := issueTestImport(e, id, v)
		second := issueTestImport(e, id, v)
		require.False(t, e.refundDispatch(id, ""))
		require.False(t, e.refundDispatch(id, first))
		check(t, e, 2)

		require.True(t, e.refundDispatch(id, second))
		require.False(t, e.refundDispatch(id, second))
		require.True(t, e.known(id, second))
		require.Equal(t, 1, e.stallRestarts(id, v))
		check(t, e, 1)
	})

	t.Run("newer uncharged execution", func(t *testing.T) {
		e := newWorkerExecutions()
		charged := issueTestImport(e, id, v)
		current := e.issue(id)
		require.False(t, e.refundDispatch(id, charged))
		require.False(t, e.refundDispatch(id, current))
		check(t, e, 1)
	})

	t.Run("revoked", func(t *testing.T) {
		e := newWorkerExecutions()
		execution := issueTestImport(e, id, v)
		e.revoke(id)
		require.False(t, e.refundDispatch(id, execution))
		check(t, e, 1)
	})

	t.Run("unknown", func(t *testing.T) {
		e := newWorkerExecutions()
		require.False(t, e.refundDispatch(id, uuid.NewString()))
		execution := e.issue(id)
		require.False(t, e.refundDispatch(id, execution))
		check(t, e, 0)
	})

	t.Run("fresh visit with the same tuple", func(t *testing.T) {
		e := newWorkerExecutions()
		old := issueTestImport(e, id, v)
		e.startVisit(id)
		require.False(t, e.refundDispatch(id, old))
		current := issueTestImport(e, id, v)
		require.False(t, e.refundDispatch(id, old))
		check(t, e, 1)
		require.True(t, e.refundDispatch(id, current))
		require.True(t, e.known(id, current))
		check(t, e, 0)
	})
}

func TestImportDispatchVisit(t *testing.T) {
	e := newWorkerExecutions()
	id := uuid.New()
	v := WorkerVisit{EntryID: 1, SecretToken: uuid.New(), MigrationStatus: api.MIGRATIONSTATUS_FINAL_IMPORT, ImportStage: IMPORTSTAGE_FINAL}
	e.consumeStallRestart(id, v)
	for range 3 {
		issueTestImport(e, id, v)
	}

	_, refused := e.refuseDispatch(id, v)
	require.True(t, refused)
	require.Equal(t, 1, e.stallRestarts(id, v))

	// Each part of the key matters. A stale lookup or allowance check cannot evict the marked record.
	others := []WorkerVisit{v, v, v, v}
	others[0].EntryID++
	others[1].SecretToken = uuid.New()
	others[2].MigrationStatus = api.MIGRATIONSTATUS_BACKGROUND_IMPORT
	others[3].ImportStage = IMPORTSTAGE_BACKGROUND
	for _, other := range others {
		n, marked := e.dispatchesExhausted(id, other)
		require.Zero(t, n)
		require.False(t, marked)
		_, refused = e.refuseDispatch(id, other)
		require.False(t, refused)
	}

	n, marked := e.dispatchesExhausted(uuid.New(), v)
	require.Zero(t, n)
	require.False(t, marked)

	exec := e.issue(id)
	e.observe(id, exec, api.WORKERCOMMAND_FINALIZE_IMPORT, v, workerProgressOf(api.WorkerStageCopy, 1), time.Now())
	e.observe(id, exec, api.WORKERCOMMAND_FINALIZE_IMPORT, v, workerProgressOf(api.WorkerStageCopy, 2), time.Now())
	e.revoke(id)
	e.consumeStallRestart(id, v)
	n, marked = e.dispatchesExhausted(id, v)
	require.Equal(t, 3, n)
	require.True(t, marked)
	require.Equal(t, 2, e.stallRestarts(id, v))

	e.startVisit(id)
	n, marked = e.dispatchesExhausted(id, v)
	require.Zero(t, n)
	require.False(t, marked)
	require.Zero(t, e.stallRestarts(id, v))

	issueTestImport(e, id, v)
	e.consumeStallRestart(id, v)
	issueTestImport(e, id, others[0])
	n, marked = e.dispatchesExhausted(id, others[0])
	require.Equal(t, 1, n)
	require.False(t, marked)
	require.Zero(t, e.stallRestarts(id, others[0]))
}

func TestImportDispatchCapChange(t *testing.T) {
	original := importDispatchCaps
	t.Cleanup(func() { importDispatchCaps = original })
	importDispatchCaps = map[api.MigrationStatusType]int{api.MIGRATIONSTATUS_FINAL_IMPORT: 0}

	e := newWorkerExecutions()
	id := uuid.New()
	v := WorkerVisit{EntryID: 1, MigrationStatus: api.MIGRATIONSTATUS_FINAL_IMPORT}
	issueTestImport(e, id, v)
	for _, limit := range []int{0, -1, 2} {
		importDispatchCaps[v.MigrationStatus] = limit
		_, refused := e.refuseDispatch(id, v)
		require.False(t, refused)
	}

	delete(importDispatchCaps, v.MigrationStatus)
	_, refused := e.refuseDispatch(id, v)
	require.False(t, refused)

	importDispatchCaps[v.MigrationStatus] = 1
	n, marked := e.dispatchesExhausted(id, v)
	require.Equal(t, 1, n)
	require.False(t, marked)
	_, refused = e.refuseDispatch(id, v)
	require.True(t, refused)

	importDispatchCaps[v.MigrationStatus] = 10
	n, refused = e.refuseDispatch(id, v)
	require.True(t, refused)
	require.Equal(t, 1, n)
}

func TestImportCommandPublication(t *testing.T) {
	s := NewQueueService(nil, nil, nil, nil, nil, nil, nil)
	id := uuid.New()
	v := WorkerVisit{EntryID: 1, SecretToken: uuid.New(), MigrationStatus: api.MIGRATIONSTATUS_FINAL_IMPORT, ImportStage: IMPORTSTAGE_FINAL}
	publish := func(command api.WorkerCommandType, fresh bool, commitErr error) (WorkerCommand, error) {
		s.workerLock.Lock()
		defer s.workerLock.Unlock()

		return s.publishWorkerCommand(id, WorkerCommand{Command: command}, workerAdmission{visit: v, fresh: fresh}, commitErr)
	}

	first, err := publish(api.WORKERCOMMAND_FINALIZE_IMPORT, true, nil)
	require.NoError(t, err)
	require.NotEmpty(t, first.ExecutionID)
	s.ConsumeStallRestart(id, v)
	unchanged := func() {
		t.Helper()

		count, marked := s.DispatchesExhausted(id, v)
		require.Equal(t, 1, count)
		require.False(t, marked)
		require.Equal(t, 1, s.StallRestarts(id, v))
		require.True(t, s.executions.known(id, first.ExecutionID))
	}

	// Deliver the commit error with a fully populated tentative admission.
	for _, fresh := range []bool{false, true} {
		failure := errors.New("commit failed")
		cmd, err := publish(api.WORKERCOMMAND_FINALIZE_IMPORT, fresh, failure)
		require.ErrorIs(t, err, failure)
		require.Empty(t, cmd.ExecutionID)
		unchanged()
	}

	for _, command := range []api.WorkerCommandType{api.WORKERCOMMAND_IDLE, api.WORKERCOMMAND_UNKNOWN} {
		cmd, err := publish(command, true, nil)
		require.NoError(t, err)
		require.Empty(t, cmd.ExecutionID)
		require.False(t, s.executions.refundDispatch(id, cmd.ExecutionID))
		unchanged()
	}

	_, err = publish(api.WORKERCOMMAND_FINALIZE_IMPORT, false, nil)
	require.NoError(t, err)
	count, marked := s.DispatchesExhausted(id, v)
	require.Equal(t, 2, count)
	require.False(t, marked)

	v.MigrationStatus, v.ImportStage = api.MIGRATIONSTATUS_POST_IMPORT, IMPORTSTAGE_COMPLETE
	for _, fresh := range []bool{true, false} {
		cmd, err := publish(api.WORKERCOMMAND_POST_IMPORT, fresh, nil)
		require.NoError(t, err)
		require.NotEmpty(t, cmd.ExecutionID)
		require.False(t, s.executions.refundDispatch(id, cmd.ExecutionID))
		count, marked = s.DispatchesExhausted(id, v)
		require.Zero(t, count)
		require.False(t, marked)
	}
}
