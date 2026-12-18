package migration

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/lxc/incus/v7/shared/osinfo"

	"github.com/FuturFusion/migration-manager/internal"
	"github.com/FuturFusion/migration-manager/shared/api"
)

type QueueEntry struct {
	ID                     int64
	InstanceUUID           uuid.UUID `db:"primary=yes&join=instances.uuid"`
	BatchName              string    `db:"join=batches.name"`
	SecretToken            uuid.UUID
	ImportStage            ImportStage
	MigrationStatus        api.MigrationStatusType
	MigrationStatusMessage string
	LastWorkerStatus       api.WorkerResponseType
	LastBackgroundSync     time.Time

	MigrationWindowName sql.NullString `db:"leftjoin=migration_windows.name"`

	Placement api.Placement `db:"marshal=json"`

	DiskLibrary api.DiskLibrary

	// SourceHost is the ESXi host of the source VM (its managed object ID), as the daemon last read it at SourceHostReadAt.
	SourceHost       string
	SourceHostReadAt time.Time

	// ChargedHost and ChargedSessions are the ESXi host and the NFC sessions of the dispatched disk copy. They are set
	// when the copy is dispatched and count while the entry is in BACKGROUND_IMPORT or FINAL_IMPORT.
	ChargedHost     string
	ChargedSessions int

	// BackgroundPasses counts the background imports that completed in this migration attempt, the first full copy
	// included. LastPassChangedBytes is the changed bytes that the worker reported for the last of them: an upper bound,
	// and not valid when the worker did not know it.
	BackgroundPasses     int
	LastPassChangedBytes sql.NullInt64

	// FinalGuardDiverted marks the one corrective background pass of the final-import guard in this migration attempt.
	FinalGuardDiverted bool

	// WorkerRecoverySince is set when the worker watchdog claims the recovery of a silent worker. While the entry is
	// still in its migration phase, the claim means that the worker stop is not confirmed yet: no command, update,
	// cancel or window reset applies to the entry. In ERROR it means that the source VM must still be powered on again.
	WorkerRecoverySince sql.NullTime

	Obligations            int
	FinalPowerCheckPending bool

	// FinalRestoreSuppressed records a cutover that never powered the source off: no restore follows it (#61).
	FinalRestoreSuppressed bool

	// FailedExecutionID and FailedCommand identify the accepted FAILED report of the attempt, so that a repeat of the
	// same report gets the same answer with no new effect, also after a daemon restart (#236).
	FailedExecutionID string
	FailedCommand     api.WorkerCommandType

	// HeartbeatCapable records an accepted heartbeat or cursor report for the lifetime of this worker VM (#470).
	HeartbeatCapable bool `json:"-"`

	// Recovery is returned only to the handler that must run recovery itself. It holds the entry: the handler
	// releases it.
	Recovery *Owner `db:"ignore" json:"-"`

	// Only the entry returned by creation admission carries the generation to the VM definition.
	CursorGeneration string `db:"ignore" json:"-"`
}

const (
	CleanupOwed = 1 << iota
	RequireWorkerVolume
	RestoreOwed
)

const PendingCancellation = "canceled; the daemon retries the remaining cleanup or restore"

// SourceRecoveryPending is the operator text of an ERROR entry whose source restore is still owed (#236).
const SourceRecoveryPending = "Source recovery pending. The daemon retries the restore."

func (q QueueEntry) CheckObligations() error {
	if q.Obligations != 0 && q.MigrationStatus == api.MIGRATIONSTATUS_ERROR {
		return fmt.Errorf("Instance %q: %s: %w", q.InstanceUUID, SourceRecoveryPending, ErrOperationNotPermitted)
	}

	if q.Obligations != 0 {
		return fmt.Errorf("Instance %q: %s: %w", q.InstanceUUID, PendingCancellation, ErrOperationNotPermitted)
	}

	return nil
}

type QueueEntries []QueueEntry

type CursorState = api.CursorState

const (
	CursorInvalid  = api.CursorInvalid
	CursorComplete = api.CursorComplete
	CursorPartial  = api.CursorPartial
)

type QueueCursor struct {
	Seq        int64
	Generation string
	Deliveries int64
	Preview    bool
	ParkSeq    sql.NullInt64
}

// Parked reports whether the stop intent belongs to the current delivery.
func (c QueueCursor) Parked() bool {
	return c.ParkSeq.Valid && c.ParkSeq.Int64 == c.Seq
}

// DiskCursor is the cursor of one source disk of a queue entry; a missing cursor is invalid.
type DiskCursor struct {
	QueueID    int64
	SourceDisk string
	Version    int64
	State      CursorState
	ChangeID   string
	Generation string
	Revision   int64
	HighWater  sql.NullInt64
	PublishSeq int64
}

const (
	// SourceHostMaxAge is the age after which a read of the ESXi host of a VM is no longer used for a new disk copy.
	SourceHostMaxAge = 3 * time.Minute

	// legacySessionsPerDisk is the NFC sessions per disk reader of a running copy without a stored session count. Such a
	// copy was dispatched before the host limit existed, when every disk reader held one NFC session.
	legacySessionsPerDisk = 1
)

// hostSessionCost returns the NFC sessions that one disk copy of the instance holds open on its ESXi host at most, for
// the given sessions per disk. The worker copies up to internal.MaxParallelDisks disks of a VM at the same time and
// closes the reader of each disk when that disk is done.
func hostSessionCost(instance Instance, sessionsPerDisk int) int {
	return sessionsPerDisk * hostParallelDisks(instance)
}

// hostParallelDisks returns the number of disks of the instance that the worker copies at the same time.
func hostParallelDisks(instance Instance) int {
	return min(len(instance.Properties.Disks), internal.MaxParallelDisks)
}

// OwnerID returns the stable target owner for this migration attempt.
func (q QueueEntry) OwnerID() (string, error) {
	if q.SecretToken == uuid.Nil || q.InstanceUUID == uuid.Nil {
		return "", NewValidationErrf("Cannot identify target owner without a token and instance UUID")
	}

	data := append([]byte("migration-manager/target-owner/v1\x00"), q.SecretToken[:]...)
	data = append(data, q.InstanceUUID[:]...)
	return fmt.Sprintf("v1:%x", sha256.Sum256(data)), nil
}

// WorkerCommand describes a migration operation and its guest configuration.
type WorkerCommand struct {
	Command       api.WorkerCommandType
	Location      string
	SourceType    api.SourceType
	Source        Source
	Distro        osinfo.Distro
	DistroVersion string
	OSType        api.OSType
	Architecture  string
	DiskLibrary   api.DiskLibrary

	IncusAgent *api.IncusAgentConfig

	// ExecutionID identifies this execution of an active command; empty for IDLE.
	ExecutionID string

	Cursor *api.Cursor

	// ForbidFullCopy tells the worker that this final pass must not copy any disk in full.
	ForbidFullCopy bool

	// PostImportResend marks a conversion that is sent again; it is not on the wire, and its delivery is no contact.
	PostImportResend bool `json:"-"`
}

// ClearPowerCheckWait restores the final import message if the entry still shows the power check wait.
func (q *QueueEntry) ClearPowerCheckWait() {
	if q.MigrationStatusMessage == PowerCheckWaitMessage {
		q.MigrationStatusMessage = string(api.MIGRATIONSTATUS_FINAL_IMPORT)
	}
}

// NormalizeFinalPower runs after choosing the next phase, before persisting it.
func (q *QueueEntry) NormalizeFinalPower() {
	if !q.FinalPowerCheckPending || q.MigrationStatus == api.MIGRATIONSTATUS_FINAL_IMPORT {
		return
	}

	// A rewind can lead to a reset long after this phase has disappeared.
	if q.MigrationStatus == api.MIGRATIONSTATUS_ERROR || q.MigrationStatus == api.MIGRATIONSTATUS_WAITING ||
		(q.MigrationStatus == api.MIGRATIONSTATUS_IDLE && q.ImportStage == IMPORTSTAGE_FINAL) {
		q.FinalRestoreSuppressed = true
	}

	q.FinalPowerCheckPending = false
}

// ShouldRestoreSource applies the common power checks before creating a restore duty.
func (q QueueEntry) ShouldRestoreSource() bool {
	return q.Placement.Running && !q.FinalPowerCheckPending && !q.FinalRestoreSuppressed
}

// WorkerRecoveryClaimed reports whether the worker watchdog claimed the entry and has not confirmed the worker stop.
func (q QueueEntry) WorkerRecoveryClaimed() bool {
	return q.WorkerRecoverySince.Valid && q.MigrationStatus != api.MIGRATIONSTATUS_ERROR
}

// ErrorRestoreOwed reports an ERROR entry whose source restore is owed after a failed migration (#236). A claimed
// entry belongs to the worker watchdog's own restore.
func (q QueueEntry) ErrorRestoreOwed() bool {
	return q.MigrationStatus == api.MIGRATIONSTATUS_ERROR && q.Obligations&RestoreOwed != 0 && !q.WorkerRecoverySince.Valid
}

// SourceRestorePending reports whether the worker watchdog must still power on the source VM of a failed entry.
func (q QueueEntry) SourceRestorePending() bool {
	return q.WorkerRecoverySince.Valid && q.MigrationStatus == api.MIGRATIONSTATUS_ERROR
}

func (q QueueEntry) IsMigrating() bool {
	switch q.MigrationStatus {
	case
		api.MIGRATIONSTATUS_CREATING,
		api.MIGRATIONSTATUS_BACKGROUND_IMPORT,
		api.MIGRATIONSTATUS_IDLE,
		api.MIGRATIONSTATUS_FINAL_IMPORT,
		api.MIGRATIONSTATUS_POST_IMPORT,
		api.MIGRATIONSTATUS_WORKER_DONE:
		return true
	default:
		return false
	}
}

// StatusBeforeMigrationWindow returns whether the migration status of the queue entry places it before a migration window can be assigned.
func (q QueueEntry) StatusBeforeMigrationWindow() bool {
	switch q.MigrationStatus {
	case api.MIGRATIONSTATUS_BACKGROUND_IMPORT,
		api.MIGRATIONSTATUS_BLOCKED,
		api.MIGRATIONSTATUS_CREATING,
		api.MIGRATIONSTATUS_IDLE,
		api.MIGRATIONSTATUS_WAITING:
		return true
	default:
		return false
	}
}

// StatusBeforePlacement returns whether the migration status of the queue entry places it before it has finalized its target placement.
func (q QueueEntry) StatusBeforePlacement() bool {
	switch q.MigrationStatus {
	case api.MIGRATIONSTATUS_BLOCKED, api.MIGRATIONSTATUS_WAITING, api.MIGRATIONSTATUS_CREATING:
		return true
	case api.MIGRATIONSTATUS_CONFLICT:
		return q.ImportStage != IMPORTSTAGE_COMPLETE
	}

	return false
}

// IsCommitted returns whether the queue entry is past the point of no return (the source VM has been powered off, or is about to be by some concurrent task).
func (q QueueEntry) IsCommitted() bool {
	switch q.MigrationStatus {
	case api.MIGRATIONSTATUS_BLOCKED,
		api.MIGRATIONSTATUS_CANCELED,
		api.MIGRATIONSTATUS_CREATING,
		api.MIGRATIONSTATUS_ERROR,
		api.MIGRATIONSTATUS_FINISHED,
		api.MIGRATIONSTATUS_WAITING,
		api.MIGRATIONSTATUS_BACKGROUND_IMPORT:
		return false
	case api.MIGRATIONSTATUS_FINAL_IMPORT,
		api.MIGRATIONSTATUS_POST_IMPORT,
		api.MIGRATIONSTATUS_WORKER_DONE:
		return true
	case api.MIGRATIONSTATUS_IDLE, api.MIGRATIONSTATUS_CONFLICT:
		// We can be idle for many reasons:
		// - waiting for background import (not committed, import stage is 'background')
		// - waiting for migration window after background import (not committed, import stage is 'final' or 'background' if background import is not supported)
		// - window has started, but waiting for concurrent import limit (not committed, import stage is 'final', or 'background' if background import is not supported)
		// - waiting for post-migration steps (committed, import stage is 'complete')
		return q.ImportStage == IMPORTSTAGE_COMPLETE
	}

	return true
}

type ImportStage string

const (
	IMPORTSTAGE_BACKGROUND ImportStage = "background"
	IMPORTSTAGE_FINAL      ImportStage = "final"
	IMPORTSTAGE_COMPLETE   ImportStage = "complete"
)

func (m ImportStage) Validate() error {
	switch m {
	case IMPORTSTAGE_BACKGROUND:
	case IMPORTSTAGE_FINAL:
	case IMPORTSTAGE_COMPLETE:
	default:
		return fmt.Errorf("%s is not a valid migration import stage", m)
	}

	return nil
}

func (q QueueEntry) Validate() error {
	if q.InstanceUUID == uuid.Nil {
		return NewValidationErrf("Invalid instance, UUID can not be empty")
	}

	if q.BatchName == "" {
		return NewValidationErrf("Invalid queue entry, batch name can not be empty")
	}

	if q.SecretToken == uuid.Nil {
		return NewValidationErrf("Invalid queue entry, token can not be empty")
	}

	err := q.MigrationStatus.Validate()
	if err != nil {
		return NewValidationErrf("Invalid migration status: %v", err)
	}

	p := q.Placement
	if p.TargetName == "" {
		return NewValidationErrf("Target name cannot be empty")
	}

	if p.TargetProject == "" {
		return NewValidationErrf("Target project cannot be empty")
	}

	if len(p.StoragePools) < 1 {
		return NewValidationErrf("No storage pool defined")
	}

	if p.Networks == nil {
		return NewValidationErrf("No network defined")
	}

	return nil
}

func (q QueueEntry) GetWindowName() *string {
	if q.MigrationWindowName.Valid {
		id := q.MigrationWindowName.String
		return &id
	}

	return nil
}

func (q QueueEntry) ToAPI(instanceName string, lastWorkerUpdate time.Time, migrationWindow Window) api.QueueEntry {
	var lastPassChangedBytes *int64
	if q.LastPassChangedBytes.Valid {
		changed := q.LastPassChangedBytes.Int64
		lastPassChangedBytes = &changed
	}

	return api.QueueEntry{
		InstanceUUID:           q.InstanceUUID,
		MigrationStatus:        q.MigrationStatus,
		MigrationStatusMessage: q.MigrationStatusMessage,
		BatchName:              q.BatchName,
		InstanceName:           instanceName,
		LastWorkerResponse:     lastWorkerUpdate,
		MigrationWindow:        migrationWindow.ToAPI(),
		BackgroundPasses:       q.BackgroundPasses,
		LastPassChangedBytes:   lastPassChangedBytes,

		Placement:   q.Placement,
		DiskLibrary: q.DiskLibrary,
	}
}

// ColdMigrationMark marks a queue entry whose final import copies every disk in full with the source VM powered off.
const ColdMigrationMark = "cold migration: full copy at cutover"

// ColdMigration reports whether the next final import of the entry copies every disk in full; it is a hint for the queue views only.
func (q QueueEntry) ColdMigration(inst Instance) bool {
	switch q.MigrationStatus {
	case api.MIGRATIONSTATUS_WAITING, api.MIGRATIONSTATUS_CREATING:
		// A new target follows, so the pass count is not yet its own.
		return !inst.Properties.SupportsBackgroundImport()
	case api.MIGRATIONSTATUS_IDLE:
		background := q.ImportStage == IMPORTSTAGE_BACKGROUND && inst.Properties.SupportsBackgroundImport()
		return q.ImportStage != IMPORTSTAGE_COMPLETE && q.BackgroundPasses == 0 && !background
	default:
		return false
	}
}

// QueueViewSources returns a lookup for one queue view. Cache failed reads too, so a missing source costs at most
// one lookup per request and never prevents the queue from being displayed. The properties are decoded as the dispatch
// and the creation forecast decode them.
func QueueViewSources(ctx context.Context, sources SourceService) func(string) *api.VMwareProperties {
	cache := make(map[string]*api.VMwareProperties)
	return func(name string) *api.VMwareProperties {
		props, ok := cache[name]
		if ok || sources == nil {
			return props
		}

		source, err := sources.GetByName(ctx, name)
		if err == nil && source != nil && source.SourceType == api.SOURCETYPE_VMWARE {
			var decoded api.VMwareProperties
			if json.Unmarshal(source.Properties, &decoded) == nil {
				props = &decoded
			}
		}

		cache[name] = props
		return props
	}
}

// ToAPIViewWithSource adds a fit note after any cold-migration mark while a disk copy is pending or running.
func (q QueueEntry) ToAPIViewWithSource(inst Instance, lastWorkerUpdate time.Time, migrationWindow Window, lookup func(string) *api.VMwareProperties) api.QueueEntry {
	entry := q.ToAPIView(inst, lastWorkerUpdate, migrationWindow)
	switch q.MigrationStatus {
	case api.MIGRATIONSTATUS_WAITING, api.MIGRATIONSTATUS_CREATING, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, api.MIGRATIONSTATUS_FINAL_IMPORT:
	case api.MIGRATIONSTATUS_IDLE:
		if q.ImportStage == IMPORTSTAGE_COMPLETE {
			return entry
		}

	default:
		return entry
	}

	props := lookup(inst.Source)
	if props != nil {
		profile, err := SelectVMCopyProfile(*props, q.DiskLibrary, inst)
		if err == nil && profile.fit != nil {
			entry.MigrationStatusMessage += " (" + profile.fit.note() + ")"
		}
	}

	return entry
}

// ToAPIView returns the entry for the queue views, with the cold-migration mark after its status message.
func (q QueueEntry) ToAPIView(inst Instance, lastWorkerUpdate time.Time, migrationWindow Window) api.QueueEntry {
	entry := q.ToAPI(inst.GetName(), lastWorkerUpdate, migrationWindow)
	if q.ColdMigration(inst) {
		entry.MigrationStatusMessage += " (" + ColdMigrationMark + ")"
	}

	return entry
}
