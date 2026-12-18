package migration

import (
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"
)

// OwnerKind names the operation that owns an instance and its queue entry.
type OwnerKind string

const (
	// OwnerAdmin is an administrative action on the source VM of an instance that is not queued, for example a power
	// change: no batch start may queue the instance and no delete may remove it while the action runs.
	OwnerAdmin OwnerKind = "admin"

	// OwnerCancel is a queue cancel, from the stop of its worker to the end of its target cleanup and source restore.
	OwnerCancel OwnerKind = "cancel"

	// OwnerReset is a batch reset, for each entry of the batch, until its cleanup and source restores end.
	OwnerReset OwnerKind = "reset"

	// OwnerCreate is the import pass, from the admission of an entry to the end of its worker creation and its failure
	// cleanup.
	OwnerCreate OwnerKind = "create"

	// OwnerFinalize is the finalizer, from the final source and target checks to the end of the configuration, the
	// failure recovery or the deadline reset of an entry.
	OwnerFinalize OwnerKind = "finalize"

	OwnerReconcile OwnerKind = "reconcile"

	OwnerDispatch  OwnerKind = "dispatch"
	OwnerFinalPrep OwnerKind = "finalprep"
	OwnerWatchdog  OwnerKind = "watchdog"
	OwnerPark      OwnerKind = "park"

	// OwnerRecovery is the source restore that a failed migration owes (#236), from the FAILED report or the watchdog
	// pass to the end of one restore observation.
	OwnerRecovery OwnerKind = "recovery"
)

// Owner is the capability of the operation that owns an instance. Only the holder of this value can release it.
type Owner struct {
	ID       uuid.UUID
	Kind     OwnerKind
	Acquired time.Time

	// Protected by the queue service's workerLock.
	stopping     bool
	recoveryOwed bool
	recovering   bool
}

// EntryOwners records which operation owns an instance and its queue entry. Nobody waits for an owner: a conflicting
// caller gets ErrEntryBusy and tries again later. A nil *EntryOwners has no owners and grants every acquisition.
type EntryOwners struct {
	mu     sync.Mutex
	owners map[uuid.UUID]*Owner

	workerLock sync.Mutex
	recover    func(*Owner)
}

// NewEntryOwners returns an empty owner registry.
func NewEntryOwners() *EntryOwners {
	return &EntryOwners{owners: map[uuid.UUID]*Owner{}}
}

// NewRecoveringEntryOwners runs a deferred worker recovery before releasing an entry. The recovery gets the owner,
// which still holds the entry while it runs.
func NewRecoveringEntryOwners(recoverSource func(*Owner)) *EntryOwners {
	o := NewEntryOwners()
	o.recover = recoverSource
	return o
}

func (o *EntryOwners) current(id uuid.UUID) *Owner {
	if o == nil {
		return nil
	}

	o.mu.Lock()
	defer o.mu.Unlock()
	return o.owners[id]
}

// Len returns the number of owners in the registry.
func (o *EntryOwners) Len() int {
	if o == nil {
		return 0
	}

	o.mu.Lock()
	defer o.mu.Unlock()

	return len(o.owners)
}

// TryAcquire gives the instance to an operation of the given kind, or returns ErrEntryBusy when another operation owns
// it.
func (o *EntryOwners) TryAcquire(id uuid.UUID, kind OwnerKind) (*Owner, error) {
	owner := &Owner{ID: id, Kind: kind, Acquired: time.Now().UTC()}
	if o == nil {
		return owner, nil
	}

	o.mu.Lock()
	defer o.mu.Unlock()

	err := o.busyLocked(id)
	if err != nil {
		return nil, err
	}

	o.owners[id] = owner
	return owner, nil
}

// TryAcquireAll gives every instance of ids to one operation of the given kind, or none of them: on a conflict it
// returns ErrEntryBusy and acquires nothing.
func (o *EntryOwners) TryAcquireAll(ids []uuid.UUID, kind OwnerKind) ([]*Owner, error) {
	owners := make([]*Owner, 0, len(ids))
	if o == nil {
		for _, id := range ids {
			owners = append(owners, &Owner{ID: id, Kind: kind, Acquired: time.Now().UTC()})
		}

		return owners, nil
	}

	o.mu.Lock()
	defer o.mu.Unlock()

	for _, id := range ids {
		err := o.busyLocked(id)
		if err != nil {
			return nil, err
		}
	}

	now := time.Now().UTC()
	for _, id := range ids {
		_, held := o.owners[id]
		if held {
			// The same instance twice in ids gets one owner.
			continue
		}

		owner := &Owner{ID: id, Kind: kind, Acquired: now}
		o.owners[id] = owner
		owners = append(owners, owner)
	}

	return owners, nil
}

// ReleaseAll ends the ownership of each owner, as Release does.
func (o *EntryOwners) ReleaseAll(owners []*Owner) {
	for _, owner := range owners {
		o.Release(owner)
	}
}

// Release ends the ownership of owner. It does nothing for a nil owner or for an owner that no longer holds the
// instance.
func (o *EntryOwners) Release(owner *Owner) {
	if o == nil || owner == nil {
		return
	}

	// The ERROR commit and the decision about who owes recovery are one section.
	o.workerLock.Lock()
	defer o.workerLock.Unlock()
	o.finishLocked(owner)
}

// finishLocked keeps ownership across deferred recovery, dropping the service lock around remote work.
func (o *EntryOwners) finishLocked(owner *Owner) {
	if o == nil || owner == nil || !o.Holds(owner) || owner.recovering {
		return
	}

	for owner.recoveryOwed && o.recover != nil {
		owner.recovering = true
		owner.recoveryOwed = false
		func() {
			o.workerLock.Unlock()
			defer o.workerLock.Lock()
			o.recover(owner)
		}()
		owner.recovering = false
	}

	o.releaseLocked(owner)
}

func (o *EntryOwners) releaseLocked(owner *Owner) {
	if o == nil || owner == nil {
		return
	}

	o.mu.Lock()
	defer o.mu.Unlock()

	if o.owners[owner.ID] == owner {
		delete(o.owners, owner.ID)
	}
}

// Holds reports whether owner still holds its instance. It is false for a nil owner and for an owner that was released
// or replaced. A nil registry holds every owner.
func (o *EntryOwners) Holds(owner *Owner) bool {
	if owner == nil {
		return false
	}

	if o == nil {
		return true
	}

	o.mu.Lock()
	defer o.mu.Unlock()

	return o.owners[owner.ID] == owner
}

// Busy returns an error that wraps ErrEntryBusy when an operation owns the instance, else nil. It never waits.
func (o *EntryOwners) Busy(id uuid.UUID) error {
	return o.BusyExcept(id, "")
}

// BusyExcept permits a waiter refresh during the operation of the given kind.
func (o *EntryOwners) BusyExcept(id uuid.UUID, kind OwnerKind) error {
	if o == nil {
		return nil
	}

	o.mu.Lock()
	defer o.mu.Unlock()

	held := o.owners[id]
	if kind != "" && held != nil && held.Kind == kind {
		return nil
	}

	return o.busyLocked(id)
}

func (o *EntryOwners) busyLocked(id uuid.UUID) error {
	held, ok := o.owners[id]
	if !ok {
		return nil
	}

	return fmt.Errorf("Instance %q is in use by another operation (%s, since %s); try again later: %w", id, held.Kind, held.Acquired.Format(time.RFC3339), ErrEntryBusy)
}
