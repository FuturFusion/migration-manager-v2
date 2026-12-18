package api

import (
	"encoding/json"

	"github.com/lxc/incus/v7/shared/osinfo"
)

type WorkerCommandType int

const (
	WORKERCOMMAND_UNKNOWN WorkerCommandType = iota
	WORKERCOMMAND_IDLE
	WORKERCOMMAND_IMPORT_DISKS
	WORKERCOMMAND_FINALIZE_IMPORT
	WORKERCOMMAND_POST_IMPORT
)

type WorkerResponseType int

const (
	WORKERRESPONSE_UNKNOWN WorkerResponseType = iota
	WORKERRESPONSE_RUNNING
	WORKERRESPONSE_SUCCESS
	WORKERRESPONSE_FAILED

	// WORKERRESPONSE_HEARTBEAT shows that the worker still runs its command. It changes nothing in the queue entry.
	WORKERRESPONSE_HEARTBEAT

	// WORKERRESPONSE_CURSOR reports disk progress without advancing the migration.
	WORKERRESPONSE_CURSOR
)

// WorkerProgressVersion is the version of the WorkerProgress contract.
const WorkerProgressVersion = 1

// The steps of a worker command that WorkerProgress names; each has its own stall limit in the migration manager.
const (
	WorkerStagePrepare     = "prepare"
	WorkerStageVCenterTask = "vcenter_task"
	WorkerStageCopy        = "copy"
	WorkerStagePreview     = "preview"
	WorkerStageConvert     = "convert"
	WorkerStageSync        = "sync"
)

// WorkerProgress is the progress of the active command of a worker. Only a heartbeat carries it.
type WorkerProgress struct {
	// Version is the version of this contract.
	// Example: 1
	Version uint8 `json:"version" yaml:"version"`

	// Stage is the step that the command runs.
	// Example: copy
	Stage string `json:"stage" yaml:"stage"`

	// Sequence counts the progress events of the execution: it only grows. nil means unknown; 0 is valid.
	// Example: 42
	Sequence *uint64 `json:"sequence" yaml:"sequence"`
}

// CursorState is the state of the cursor of one source disk.
type CursorState string

const (
	CursorInvalid  CursorState = "INVALID"
	CursorComplete CursorState = "COMPLETE"
	CursorPartial  CursorState = "PARTIAL"
)

// CursorDisk is the cursor of one source disk that a command carries.
type CursorDisk struct {
	State    CursorState `json:"state" yaml:"state"`
	ChangeID string      `json:"change_id" yaml:"change_id"`
}

// Cursor binds the worker's disk records to one command delivery and target VM.
type Cursor struct {
	Seq        int64                 `json:"seq" yaml:"seq"`
	Generation string                `json:"generation" yaml:"generation"`
	Deliveries int64                 `json:"deliveries" yaml:"deliveries"`
	Disks      map[string]CursorDisk `json:"disks" yaml:"disks"`
}

// CursorOperation is the operation of a cursor report.
type CursorOperation string

const (
	CursorPublish      CursorOperation = "PUBLISH"
	CursorPreviewBegin CursorOperation = "PREVIEW_BEGIN"
	CursorPreviewEnd   CursorOperation = "PREVIEW_END"
)

// CursorReport is a cursor report of a worker; seq and generation are those of its command.
type CursorReport struct {
	Operation  CursorOperation `json:"operation" yaml:"operation"`
	Seq        int64           `json:"seq" yaml:"seq"`
	Generation string          `json:"generation" yaml:"generation"`
	SourceDisk string          `json:"source_disk,omitempty" yaml:"source_disk,omitempty"`
	ChangeID   string          `json:"change_id" yaml:"change_id"`
}

// CursorAck echoes the committed report in the update response metadata.
type CursorAck CursorReport

// WorkerCommand defines a command sent from the migration manager to a worker.
type WorkerCommand struct {
	// The command for the worker to execute
	// Example: WORKERCOMMAND_IMPORT_DISKS
	Command WorkerCommandType `json:"command" yaml:"command"`

	// Internal path to the instance
	// Example: /SHF/vm/Migration Tests/DebianTest
	Location string `json:"location" yaml:"location"`

	// SourceType declares the type of the worker and is used as a hint to
	// correctly process the details provided in Source.
	SourceType SourceType `json:"sourceType" yaml:"sourceType"`

	// Source for the worker to fetch VM metadata and/or disk from.
	Source json.RawMessage `json:"source" yaml:"source"`

	// Operating system type
	// Example: linux
	OSType OSType `json:"os_type" yaml:"os_type"`

	// Distribution name used for specific post-migration handling.
	// Example: "RHEL"
	Distribution osinfo.Distro `json:"distribution" yaml:"distribution"`

	// Distribution version used for specific post-migration handling.
	// Example: 7
	DistributionVersion string `json:"distribution_version" yaml:"distribution_version"`

	// Architecture of the instance
	// Example: x86_64
	Architecture string `json:"architecture" yaml:"architecture"`

	// Resolved Incus agent settings for the migrated guest.
	IncusAgent *IncusAgentConfig `json:"incus_agent" yaml:"incus_agent"`

	// Disk library to read the source disks with
	// Example: openvddk
	DiskLibrary DiskLibrary `json:"disk_library" yaml:"disk_library"`

	// Identifier of this execution of the command. The worker sends it back with every response for the command; an
	// older worker omits it.
	// Example: 3c1c4c9e-0c4d-4f43-9d37-5c8ed2f7f6f1
	ExecutionID string `json:"execution_id,omitempty" yaml:"execution_id,omitempty"`

	// A nil cursor selects legacy worker storage.
	Cursor *Cursor `json:"cursor,omitempty" yaml:"cursor,omitempty"`

	// The final pass must not start a full copy of any disk.
	ForbidFullCopy bool `json:"forbid_full_copy,omitempty" yaml:"forbid_full_copy,omitempty"`

	// LoginGate asks the worker to get a permission of the migration manager before each login to the VMware source
	// (#466). An older migration manager omits it, and the worker then logs in without a permission.
	LoginGate bool `json:"login_gate,omitempty" yaml:"login_gate,omitempty"`
}

// WorkerResponse defines a response received from a worker.
type WorkerResponse struct {
	// The command being reported. Older workers omit this field.
	Command WorkerCommandType `json:"command,omitempty" yaml:"command,omitempty"`

	// The execution identifier of the command, as the migration manager sent it. Older workers omit this field.
	// Example: 3c1c4c9e-0c4d-4f43-9d37-5c8ed2f7f6f1
	ExecutionID string `json:"execution_id,omitempty" yaml:"execution_id,omitempty"`

	// The status of the command the work is/was executing.
	// Example: WORKERRESPONSE_RUNNING
	Status WorkerResponseType `json:"status" yaml:"status"`

	// A free-form string to provide additional information about the command status
	// Example: "Migration 25% complete"
	StatusMessage string `json:"status_message" yaml:"status_message"`

	// Additional data included with the response.
	Metadata []byte `json:"metadata" yaml:"metadata"`

	// The changed bytes of a disk import pass, sent with its SUCCESS: the sum of the changed bytes that change tracking
	// reported for every completed disk copy of the pass, in every attempt. It is an upper bound that can over-count
	// after a retry and never under-counts. nil means unknown (any full or conversion copy, or nothing measured); 0
	// means no changes. Every other response omits it.
	// Example: 1073741824
	ChangedBytes *int64 `json:"changed_bytes,omitempty" yaml:"changed_bytes,omitempty"`

	// Only WORKERRESPONSE_CURSOR carries a report.
	Cursor *CursorReport `json:"cursor,omitempty" yaml:"cursor,omitempty"`

	// Only WORKERRESPONSE_HEARTBEAT carries the progress of the command. Older workers omit it.
	Progress *WorkerProgress `json:"progress,omitempty" yaml:"progress,omitempty"`

	// RefusedLoginGrants names the login permissions whose login the VMware source refused. Only
	// WORKERRESPONSE_FAILED carries them, at most WorkerLoginMaxGrants (#466).
	RefusedLoginGrants []string `json:"refused_login_grants,omitempty" yaml:"refused_login_grants,omitempty"`
}

// The actions of a worker login request (#466).
const (
	// WorkerLoginAuthorize asks for the permission of one login to the VMware source.
	WorkerLoginAuthorize = "authorize"

	// WorkerLoginRefused reports that the VMware source refused a login of a permission.
	WorkerLoginRefused = "refused"
)

// The results of a worker login request (#466).
const (
	// WorkerLoginAllow permits one login; the refusal of that login can be reported with its grant.
	WorkerLoginAllow = "allow"

	// WorkerLoginAllowUnbound permits one login of an execution whose source the migration manager does not know (after
	// its restart); a refusal of that login cannot be recorded.
	WorkerLoginAllowUnbound = "allow_unbound"

	// WorkerLoginHeld refuses the login: the source refused a login with these credentials.
	WorkerLoginHeld = "held"

	// WorkerLoginChanged refuses the login: the source credentials changed after the command started.
	WorkerLoginChanged = "changed"

	// WorkerLoginDenied refuses the login: the command is no longer current.
	WorkerLoginDenied = "denied"

	// WorkerLoginPublished means that the migration manager now holds the logins of the source. It makes no claim about
	// the database write.
	WorkerLoginPublished = "published"

	// WorkerLoginDuplicate means that the refusal of this grant was already handled.
	WorkerLoginDuplicate = "duplicate"

	// WorkerLoginStale means that the refusal no longer applies to the current credentials of the source.
	WorkerLoginStale = "stale"

	// WorkerLoginUnbound means that the migration manager does not know the grant.
	WorkerLoginUnbound = "unbound"
)

// WorkerLoginMaxGrants is the largest number of refused grants in one report.
const WorkerLoginMaxGrants = 128

// WorkerLoginRequest is a request of a worker about a login to its VMware source (#466).
type WorkerLoginRequest struct {
	// Action is WorkerLoginAuthorize or WorkerLoginRefused.
	Action string `json:"action" yaml:"action"`

	// Command and ExecutionID name the command that asks for a permission.
	Command     WorkerCommandType `json:"command,omitempty" yaml:"command,omitempty"`
	ExecutionID string            `json:"execution_id,omitempty" yaml:"execution_id,omitempty"`

	// GrantID names the permission whose login the source refused.
	GrantID string `json:"grant_id,omitempty" yaml:"grant_id,omitempty"`
}

// WorkerLoginAnswer is the answer to a WorkerLoginRequest (#466).
type WorkerLoginAnswer struct {
	// Result is one of the WorkerLogin results.
	Result string `json:"result" yaml:"result"`

	// GrantID identifies the permission of an allowed login.
	GrantID string `json:"grant_id,omitempty" yaml:"grant_id,omitempty"`

	// BootID identifies the run of the migration manager that answered.
	BootID string `json:"boot_id,omitempty" yaml:"boot_id,omitempty"`

	// Started counts the saves of the source that started in this run; Committed is the largest count of a save that
	// completed.
	Started   uint64 `json:"started" yaml:"started"`
	Committed uint64 `json:"committed" yaml:"committed"`
}

// The texts that a worker shows when it does not log in, or when the source refused its login (#466).
const (
	WorkerLoginRefusedText = "VMware source refused the login of the migration worker. If the password was restored in vCenter, re-save the source unchanged. Otherwise update the source credentials and save."
	WorkerLoginHeldText    = "The migration manager holds the logins of this VMware source, because the source refused a login. If the password was restored in vCenter, re-save the source unchanged. Otherwise update the source credentials and save."
	WorkerLoginChangedText = "The source credentials changed after this command started. The worker does not log in with the old credentials. Retry the migration."
	WorkerLoginDeniedText  = "The migration worker could not get permission to log in to the VMware source."

	// WorkerLoginSourceOffText follows the text of a final import or a post-import command.
	WorkerLoginSourceOffText = " The source VM may be off."
)
