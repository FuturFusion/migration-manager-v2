package migration_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/shared/api"
)

func Test466StoredAndReplaced(t *testing.T) {
	ctx := t.Context()
	fx := forecastSnapshot()
	q, _ := fx.vm("src", 1, true, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_BACKGROUND_IMPORT})
	props := map[string]string{"src": `{"connectivity_status":"Authentication error"}`}
	var sourceID int64
	sources := &SourceServiceMock{GetByNameFunc: func(ctx context.Context, name string) (*migration.Source, error) {
		src, err := (forecastSources{properties: props}).GetByName(ctx, name)
		if err != nil {
			return nil, err
		}

		src.ID = sourceID
		return src, nil
	}}
	repo := progressRepo(&q)
	var contact restoreContact
	batches := &BatchServiceMock{GetByNameFunc: func(context.Context, string) (*migration.Batch, error) {
		return &migration.Batch{Status: api.BATCHSTATUS_RUNNING}, nil
	}}
	svc := migration.NewQueueService(repo, cursorStub{}, batches, forecastInstances{instances: fx.instances}, sources, nil, nil,
		migration.WithWorkerContact(func() migration.WorkerContact { return &contact }))
	begin := func() migration.WorkerPoll {
		t.Helper()
		p, err := svc.BeginWorkerPoll(ctx, q.InstanceUUID)
		require.NoError(t, err)
		t.Cleanup(p.Abort)
		return p
	}

	p := begin()
	require.Equal(t, migration.WorkerCommand{Command: api.WORKERCOMMAND_IDLE}, p.Command())
	require.Empty(t, contact.updates)
	require.NoError(t, p.Complete(ctx))
	require.Len(t, contact.updates, 1)
	require.Zero(t, contact.heartbeats)
	require.Len(t, repo.UpdateCalls(), 1)

	props["src"] = "{}"
	p = begin()
	require.Equal(t, api.WORKERCOMMAND_IMPORT_DISKS, p.Command().Command)
	props["src"] = "{ }"
	require.ErrorIs(t, p.Complete(ctx), migration.ErrOperationNotPermitted)
	p.Abort()
	require.Len(t, contact.updates, 1)

	p = begin()
	sourceID++
	require.ErrorIs(t, p.Complete(ctx), migration.ErrOperationNotPermitted)
	p.Abort()

	p = begin()
	cmd := p.Command()
	require.NoError(t, cmd.Source.AddCACertificates([]string{"system CA"}))
	require.NotEqual(t, cmd.Source.Properties, p.Command().Source.Properties)
	require.NoError(t, p.Complete(ctx))
	require.Len(t, contact.updates, 2)
}

// TestPreviewHostAdmission_RefusedSource checks that the preview of an entry whose source refused the login gives no
// copy, as the poll gives no command, so KeepWaiter keeps no reservation for it (#466).
func TestPreviewHostAdmission_RefusedSource(t *testing.T) {
	now := time.Now().UTC()
	for _, refused := range []bool{false, true} {
		props := `{}`
		if refused {
			props = `{"connectivity_status":"Authentication error"}`
		}

		fx := &forecastFixture{sources: map[string]string{"src": props}, targets: map[string]string{"tgt": `{}`}}
		entry, _ := fx.vm("src", 1, true, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_IDLE, ImportStage: migration.IMPORTSTAGE_BACKGROUND, SourceHost: "host-1", SourceHostReadAt: now})
		svc, ok := fx.service(t).(migration.QueueService)
		require.True(t, ok)

		decision, err := svc.PreviewHostAdmission(context.Background(), entry.InstanceUUID)
		require.NoError(t, err)
		if refused {
			require.Equal(t, migration.HostDecisionNoCopy, decision.Kind)
			continue
		}

		require.Equal(t, migration.HostDecisionFits, decision.Kind)
		require.Equal(t, api.WORKERCOMMAND_IMPORT_DISKS, decision.Command)
	}
}
