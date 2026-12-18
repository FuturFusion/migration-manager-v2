package migration

import (
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/shared/api"
)

// TestPublishWorkerCommandWaiter checks that the waiter of an entry follows only the committed outcome of its poll.
func TestPublishWorkerCommandWaiter(t *testing.T) {
	s := NewQueueService(nil, nil, nil, nil, nil, nil, nil)
	id := uuid.UUID{1}
	waiter := Waiter{Entry: id, Rank: RankKey{Class: RankFirstCopy, Capacity: 1}, Need: map[Bucket]int{HostSessionsBucket("src", "host-1"): 2}, SeenAt: time.Now().UTC()}
	idle := WorkerCommand{Command: api.WORKERCOMMAND_IDLE}
	rollback := errors.New("commit failed")

	// A failed commit adds no waiter and removes none.
	_, err := s.publishWorkerCommand(id, idle, workerAdmission{waiter: &waiter}, rollback)
	require.ErrorIs(t, err, rollback)
	require.Zero(t, s.waiters.Len())

	_, err = s.publishWorkerCommand(id, idle, workerAdmission{waiter: &waiter}, nil)
	require.NoError(t, err)
	require.Equal(t, 1, s.waiters.Len())

	_, err = s.publishWorkerCommand(id, idle, workerAdmission{}, rollback)
	require.ErrorIs(t, err, rollback)
	require.Equal(t, 1, s.waiters.Len())

	// A committed outcome without a waiter removes it: an IDLE, a disk copy or another command.
	for _, command := range []api.WorkerCommandType{api.WORKERCOMMAND_IDLE, api.WORKERCOMMAND_IMPORT_DISKS, api.WORKERCOMMAND_POST_IMPORT} {
		s.waiters.Upsert(waiter)
		_, err = s.publishWorkerCommand(id, WorkerCommand{Command: command}, workerAdmission{}, nil)
		require.NoError(t, err)
		require.Zero(t, s.waiters.Len(), command)
	}

	// With the ranked dispatch off a waiting copy keeps no waiter.
	s.SetRankedDispatch(false)
	_, err = s.publishWorkerCommand(id, idle, workerAdmission{waiter: &waiter}, nil)
	require.NoError(t, err)
	require.Zero(t, s.waiters.Len())

	// A new service, as after a restart, starts with no waiter.
	require.Zero(t, NewQueueService(nil, nil, nil, nil, nil, nil, nil).waiters.Len())
}
