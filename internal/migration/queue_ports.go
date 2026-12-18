package migration

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/FuturFusion/migration-manager/shared/api"
)

//go:generate go run github.com/matryer/moq -fmt goimports -pkg migration_test -out queue_service_mock_gen_test.go -rm . QueueService

type QueueService interface {
	CreateEntry(ctx context.Context, queue QueueEntry) (QueueEntry, error)
	ReserveInstance(ctx context.Context, id uuid.UUID, kind OwnerKind) (*Owner, error)
	ReleaseInstance(owner *Owner)
	AcquireEntries(ctx context.Context, kind OwnerKind, ids ...uuid.UUID) ([]*Owner, error)
	ReleaseEntries(owners []*Owner)
	EntryBusy(id uuid.UUID) error
	GetAll(ctx context.Context) (QueueEntries, error)
	GetAllByState(ctx context.Context, status ...api.MigrationStatusType) (QueueEntries, error)
	GetAllByBatch(ctx context.Context, batch string) (QueueEntries, error)
	GetAllByBatchAndState(ctx context.Context, batch string, status ...api.MigrationStatusType) (QueueEntries, error)
	GetAllNeedingImport(ctx context.Context, batch string, importStage ImportStage) (QueueEntries, error)
	GetByInstanceUUID(ctx context.Context, id uuid.UUID) (*QueueEntry, error)
	Update(ctx context.Context, entry *QueueEntry) error
	DeleteByUUID(ctx context.Context, id uuid.UUID) error
	BeginCancellation(ctx context.Context, id uuid.UUID, kind OwnerKind) (*Cancellation, error)
	CancelByUUID(ctx context.Context, id uuid.UUID) (*QueueEntry, bool, error)
	RetryByUUID(ctx context.Context, id uuid.UUID, networkSvc NetworkService) (*QueueEntry, error)
	PrepareRetry(ctx context.Context, id uuid.UUID, networkSvc NetworkService) (*RetryPlan, error)
	ApplyRetry(ctx context.Context, plan *RetryPlan, networkSvc NetworkService) (*QueueEntry, error)
	CompleteErrorRestore(ctx context.Context, owner *Owner, observed QueueEntry) error
	DeleteAllByBatch(ctx context.Context, batch string) error

	UpdateStatusByUUID(ctx context.Context, id uuid.UUID, status api.MigrationStatusType, statusMessage string, importStage ImportStage, windowID *string) (*QueueEntry, error)
	UpdatePlacementByUUID(ctx context.Context, id uuid.UUID, placement api.Placement) (*QueueEntry, error)
	UpdateSourceHosts(ctx context.Context, hosts map[uuid.UUID]string, readAt time.Time) error

	BeginWorkerPoll(ctx context.Context, id uuid.UUID) (WorkerPoll, error)
	ProcessWorkerUpdate(ctx context.Context, id uuid.UUID, workerResp api.WorkerResponse) (QueueEntry, error)
	CheckWorkerLogin(ctx context.Context, id uuid.UUID, req api.WorkerLoginRequest, decide func(WorkerLoginState) error) error
	Watchdog(observed QueueEntry) *Watchdog
	Parking() *WorkerParking
	RevokeWorkerExecution(id uuid.UUID)
	GetNextWindow(ctx context.Context, q QueueEntry) (*Window, error)
	GetNextWindowConfigured(ctx context.Context, q QueueEntry) (*Window, bool, error)
	NewCreationForecast(ctx context.Context) (*CreationForecast, error)

	// The ranked dispatch of the planner (#248).
	PreviewHostAdmission(ctx context.Context, id uuid.UUID) (HostDecision, error)
	KeepWaiter(ctx context.Context, id uuid.UUID, visit WorkerVisit, seq int64) (HostDecision, error)
	SetRankedDispatch(enabled bool)
	CreationHoldSnapshot() CreationHoldSnapshot
	FinishCreationPass(generation int64, holds []Waiter)
}

// WorkerPoll holds a command until completion. Always defer Abort after a successful begin.
type WorkerPoll interface {
	Command() WorkerCommand
	PowerCheckPending() bool

	// PowerCheckFailed stores the wait message if needed when the final power check fails.
	// It records ordinary contact only after commit.
	// The poll stays open. The caller must still abort it.
	PowerCheckFailed(ctx context.Context) error

	MergePower(ctx context.Context, running bool) error
	Complete(ctx context.Context) error
	Abort()
}

// CursorRepo owns the cursor columns independently of whole queue entry updates.
type CursorRepo interface {
	Get(ctx context.Context, queueID int64) (QueueCursor, error)
	RecordDelivery(ctx context.Context, queueID int64, resend, invalidated bool) error
	Deliveries(ctx context.Context, queueID int64) (int64, error)
	Invalidate(ctx context.Context, queueID int64, newGeneration string) error
	Complete(ctx context.Context, queueID int64, generation string) (map[string]string, error)
	Publish(ctx context.Context, disk DiskCursor) error
	SetPreview(ctx context.Context, queueID int64, open bool) error
	SetPark(ctx context.Context, queueID int64, seq int64) error
	ClearPark(ctx context.Context, queueID int64, seq int64) error
}

//go:generate go run github.com/matryer/moq -fmt goimports -pkg mock -out repo/mock/queue_repo_mock_gen.go -rm . QueueRepo
//go:generate go run github.com/hexdigest/gowrap/cmd/gowrap gen -g -i QueueRepo -t ../logger/slog.gotmpl -o ./repo/middleware/queue_slog_gen.go
// disabled go:generate go run github.com/hexdigest/gowrap/cmd/gowrap gen -g -i QueueRepo -t prometheus -o ./repo/middleware/queue_prometheus_gen.go

type QueueRepo interface {
	Create(ctx context.Context, queue QueueEntry) (int64, error)
	GetAll(ctx context.Context) (QueueEntries, error)
	GetAllByState(ctx context.Context, status ...api.MigrationStatusType) (QueueEntries, error)
	GetAllByBatch(ctx context.Context, batch string) (QueueEntries, error)
	GetAllByBatchAndState(ctx context.Context, batch string, statuses ...api.MigrationStatusType) (QueueEntries, error)
	GetAllNeedingImport(ctx context.Context, batch string, importStage ImportStage) (QueueEntries, error)
	GetByInstanceUUID(ctx context.Context, id uuid.UUID) (*QueueEntry, error)
	Update(ctx context.Context, entry QueueEntry) error
	MarkHeartbeatCapable(ctx context.Context, queueID int64) error
	DeleteByUUID(ctx context.Context, id uuid.UUID) error
	DeleteAllByBatch(ctx context.Context, batch string) error
}
