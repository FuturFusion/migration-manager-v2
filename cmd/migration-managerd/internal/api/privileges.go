package api

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/queue"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/internal/transaction"
	"github.com/FuturFusion/migration-manager/internal/util"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// privilegeRecheckInterval is the age at which a privilege check result is asked again from vCenter.
const privilegeRecheckInterval = time.Minute

// privilegeRetryInterval is the age at which a source whose whole check failed is asked again. A newly queued
// instance, or an instance whose record no longer matches, makes its source due at once.
const privilegeRetryInterval = 5 * time.Minute

// privilegeCheckTimeout limits the check of one source, so that an unreachable vCenter does not hold the import pass
// for its full connection timeout.
const privilegeCheckTimeout = 30 * time.Second

// privilegeLogoutTimeout limits the logout after a privilege check.
const privilegeLogoutTimeout = 10 * time.Second

// privilegeMaxAge is the age after which a result is no longer used: its entries stay out of the selection until
// their source is checked again, and a stored denial stays.
const privilegeMaxAge = 10 * time.Minute

// privilegePassBudget limits the time that one import pass spends on vCenter privilege checks. When it is used, the
// other due sources are checked in a later pass; their entries without a usable result stay out of the selection.
var privilegePassBudget = time.Minute

// privilegeNow is the clock of the privilege cache (replaced in tests).
var privilegeNow = time.Now

// privilegeKey identifies what a privilege check result applies to.
type privilegeKey struct {
	source  string
	library api.DiskLibrary
	vm      string

	// config is a hash of the stored source properties: a change of the endpoint or the credentials makes the
	// result unusable. It is never logged.
	config [sha256.Size]byte
}

// privilegeRecord is the last privilege check result for one instance.
type privilegeRecord struct {
	key     privilegeKey
	check   source.PrivilegeCheck
	checked time.Time

	// failed is true when the check of the whole source failed.
	failed bool

	// refused is true when the source refused the login of the check; the entry is held until it is checked again.
	refused bool
}

// privilegeCache holds the privilege check results by instance UUID.
type privilegeCache struct {
	mu      sync.Mutex
	records map[uuid.UUID]privilegeRecord

	finalLoginOnce sync.Once
	finalLogins    interface {
		Lock(string)
		Unlock(string)
	}

	// Shared by all three tasks. A true value means a status write is in progress.
	pending map[loginKey]bool

	// pendingID maps credentials with a zero entry ID to the first observation of the current refusal.
	// Renewals change pendingGen but keep the same ID in pending and in queued writes.
	pendingID map[loginKey]uint64

	// refusals counts the observed refusals; pendingGen holds, per waiting refusal, the count at its last observation.
	// A save clears a waiting refusal only when no refusal of those credentials came since the save began (#386).
	refusals   uint64
	pendingGen map[loginKey]uint64

	// workerObs holds, per waiting refusal that only workers reported, the largest save count of the permissions of
	// those logins. A refusal that a daemon login saw has no entry (#466).
	workerObs map[loginKey]uint64

	// saves counts the saves of each source in this run; grants holds the login permissions of the workers by instance;
	// boot identifies this run (#466).
	saves  map[string]*sourceSaves
	grants map[uuid.UUID][]*loginGrant
	boot   string

	// saveLocks orders a worker refusal write against the start of a save of the same source (#466).
	saveLocksOnce sync.Once
	saveLocks     interface {
		Lock(string)
		Unlock(string)
	}

	// lastSource is the source that was checked last; the next pass starts after it, so that every due source is
	// reached in turn when the pass budget is short.
	lastSource string
}

type loginKey struct {
	name       string
	properties string
	entryID    uint64
}

var errLoginSkipped = errors.New("Login skipped, because the source refused a login with these credentials or it changed")

// Both ways to recover a refused VMware login are available during active batches.
const blockedLoginRefused = blockedReasonLogin + ": automatic logins are suspended. If the password was restored in vCenter, re-save the source unchanged. If the username or password changed, update the source credentials and save. Both actions are allowed while batches run."

func (d *Daemon) loginRefused(src migration.Source) bool {
	return src.SourceType == api.SOURCETYPE_VMWARE &&
		(src.GetExternalConnectivityStatus() == api.EXTERNALCONNECTIVITYSTATUS_AUTH_ERROR || d.loginPending(src))
}

// pendingKey returns the current entry for these credentials. The caller holds cache.mu.
func (cache *privilegeCache) pendingKey(src migration.Source) loginKey {
	key := loginKey{name: src.Name, properties: string(src.Properties)}
	key.entryID = cache.pendingID[key]
	return key
}

func (d *Daemon) loginPending(src migration.Source) bool {
	cache := &d.privileges
	cache.mu.Lock()
	defer cache.mu.Unlock()

	_, pending := cache.pending[cache.pendingKey(src)]
	return pending
}

// pendingRefusals returns the refusals that wait for their write now, with their generation. A save takes them
// before it tests the credentials.
func (d *Daemon) pendingRefusals() map[loginKey]uint64 {
	cache := &d.privileges
	cache.mu.Lock()
	defer cache.mu.Unlock()

	return cache.pendingRefusalsLocked()
}

// pendingRefusalsLocked is pendingRefusals for a caller that holds cache.mu.
func (cache *privilegeCache) pendingRefusalsLocked() map[loginKey]uint64 {
	keys := make(map[loginKey]uint64, len(cache.pending))
	for key := range cache.pending {
		keys[key] = cache.pendingGen[key]
	}

	return keys
}

// clearLoginRefusal drops the waiting refusal of exactly the saved credentials when it already waited before the save
// tested them and no refusal of them came since: the test proved that refusal stale. A refusal that came during the
// save is newer and stays (#386).
func (d *Daemon) clearLoginRefusal(src migration.Source, before map[loginKey]uint64) {
	cache := &d.privileges
	cache.mu.Lock()
	defer cache.mu.Unlock()

	cache.clearLoginRefusalLocked(src, before, 0)
}

// clearLoginRefusalLocked is clearLoginRefusal for a caller that holds cache.mu. A save that started at count started
// also drops a refusal that only workers reported for logins permitted before that start (#466).
func (cache *privilegeCache) clearLoginRefusalLocked(src migration.Source, before map[loginKey]uint64, started uint64) {
	key := cache.pendingKey(src)
	gen, ok := before[key]
	if ok && cache.pendingGen[key] == gen {
		cache.removeRefusal(key)
		return
	}

	obs, workerOnly := cache.workerObs[key]
	if workerOnly && obs < started {
		cache.removeRefusal(key)
	}
}

// removeRefusal drops the current entry and its credential lookup. The caller holds cache.mu.
func (cache *privilegeCache) removeRefusal(key loginKey) {
	delete(cache.pending, key)
	delete(cache.pendingGen, key)
	delete(cache.workerObs, key)
	key.entryID = 0
	delete(cache.pendingID, key)
}

const (
	loginStale      = "The source changed, is missing or is no longer a VMware source. No login was attempted."
	loginReadFailed = "The manager could not read the current source from the database. No login was attempted."
)

func validLoginSnapshot(name string, src migration.Source) bool {
	return name != "" && src.Name == name && src.SourceType == api.SOURCETYPE_VMWARE
}

// Check the original snapshot again at the last opportunity before Connect.
func (d *Daemon) allowLogin(ctx context.Context, src migration.Source) bool {
	return d.checkLogin(ctx, src) == nil
}

// checkLogin returns errLoginSkipped when the login must not happen, and another error when the stored source cannot
// be read; a privilege check treats the second one as an inconclusive check.
func (d *Daemon) checkLogin(ctx context.Context, src migration.Source) error {
	// Keep a concurrent refusal pending through the second check (#517).
	var hold string
	err := transaction.Do(ctx, func(txCtx context.Context) error {
		hold = d.loginHold(txCtx, src)
		return nil
	})
	if err != nil {
		hold = loginReadFailed
	}

	switch hold {
	case "":
		return nil
	case loginReadFailed:
		slog.Warn("Cannot check source before automatic login", slog.String("source", src.Name))
		return errors.New("Cannot read the current source before login")
	default:
		return errLoginSkipped
	}
}

// loginHold returns the reason to skip a login, or an empty string to allow it.
func (d *Daemon) loginHold(ctx context.Context, src migration.Source) string {
	if !validLoginSnapshot(src.Name, src) {
		return loginStale
	}

	if d.loginPending(src) {
		return blockedLoginRefused
	}

	current, err := d.source.GetByName(ctx, src.Name)
	if err != nil {
		if errors.Is(err, migration.ErrNotFound) {
			return loginStale
		}

		return loginReadFailed
	}

	if current == nil || !validLoginSnapshot(src.Name, *current) {
		return loginStale
	}

	// Recording a refusal also changes the stored properties.
	if current.GetExternalConnectivityStatus() == api.EXTERNALCONNECTIVITYSTATUS_AUTH_ERROR {
		return blockedLoginRefused
	}

	if !bytes.Equal(current.Properties, src.Properties) {
		return loginStale
	}

	if d.loginPending(src) {
		return blockedLoginRefused
	}

	return ""
}

// A login deadline can pass before its timer cancels the context.
func finalLoginContextErr(ctx context.Context) error {
	err := ctx.Err()
	deadline, ok := ctx.Deadline()
	if err == nil && ok && !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}

	return err
}

// lockFinalLogin leaves the source locked only when the caller may Connect.
func (d *Daemon) lockFinalLogin(ctx context.Context, src migration.Source) (string, error) {
	cache := &d.privileges
	cache.finalLoginOnce.Do(func() {
		locks := util.NewIDLock[string]()
		cache.finalLogins = &locks
	})
	cache.finalLogins.Lock(src.Name)
	err := finalLoginContextErr(ctx)
	if err != nil {
		cache.finalLogins.Unlock(src.Name)
		return "", err
	}

	var hold string
	err = transaction.Do(ctx, func(txCtx context.Context) error {
		hold = d.loginHold(txCtx, src)
		return nil
	})
	if err != nil {
		hold = loginReadFailed
	}

	if hold != "" {
		cache.finalLogins.Unlock(src.Name)
		return hold, nil
	}

	err = finalLoginContextErr(ctx)
	if err != nil {
		cache.finalLogins.Unlock(src.Name)
	}

	return "", err
}

// failedFinalLogin publishes a refusal before releasing other finalizers, then stores it outside the lock.
func (d *Daemon) failedFinalLogin(ctx context.Context, src migration.Source, task string, err error) bool {
	if !source.LoginRefused(err) {
		d.privileges.finalLogins.Unlock(src.Name)
		return false
	}

	key, fresh := d.publishLoginRefusal(src)
	d.privileges.finalLogins.Unlock(src.Name)
	if fresh {
		writeCtx, cancel := context.WithTimeout(ctx, workerRecoveryLookupTimeout)
		d.storeRefusal(writeCtx, key, task)
		cancel()
	}

	return true
}

// Publish before writing so even a failed write blocks all three tasks.
func (d *Daemon) recordLoginRefusal(ctx context.Context, src migration.Source, task string) {
	key, fresh := d.publishLoginRefusal(src)
	if fresh {
		d.storeRefusal(ctx, key, task)
	}
}

// publishLoginRefusal holds every automatic login with these credentials and marks the cached privilege results of
// the source as refused. It returns false when the refusal is already known.
func (d *Daemon) publishLoginRefusal(src migration.Source) (loginKey, bool) {
	cache := &d.privileges
	cache.mu.Lock()
	if cache.pendingGen == nil {
		cache.pendingGen = make(map[loginKey]uint64)
	}

	cache.refusals++
	key := cache.pendingKey(src)
	writing, known := cache.pending[key]
	if known {
		cache.pendingGen[key] = cache.refusals

		// A daemon login now saw the refusal too: it is written at once, also during a save (#466).
		_, workerOnly := cache.workerObs[key]
		delete(cache.workerObs, key)
		claim := workerOnly && !writing
		if claim {
			cache.pending[key] = true
		}

		cache.mu.Unlock()
		return key, claim
	}

	key = cache.addRefusalLocked(src, key)
	cache.pending[key] = true
	cache.mu.Unlock()
	return key, true
}

// addRefusalLocked starts a waiting refusal of src under key (the result of pendingKey) and marks the cached privilege
// results of the source as refused. The caller holds cache.mu and sets pending[key]; it returns the key with its entry
// ID.
func (cache *privilegeCache) addRefusalLocked(src migration.Source, key loginKey) loginKey {
	if cache.pending == nil {
		cache.pending = make(map[loginKey]bool)
	}

	if cache.pendingID == nil {
		cache.pendingID = make(map[loginKey]uint64)
	}

	if cache.pendingGen == nil {
		cache.pendingGen = make(map[loginKey]uint64)
	}

	cache.pendingID[key] = cache.refusals
	key.entryID = cache.refusals
	cache.pendingGen[key] = cache.refusals
	config := sha256.Sum256(src.Properties)
	for id, rec := range cache.records {
		if rec.key.source == src.Name && rec.key.config == config {
			rec.refused = true
			cache.records[id] = rec
		}
	}

	return key
}

// publishWorkerRefusalLocked publishes a refusal that a worker reported for a login permitted at save count started.
// It never renews the generation of a waiting refusal, so that the #386 rule of a save is not changed by a worker
// report. It returns true when the caller writes the refusal now: not while a save of the source runs (#466). The caller
// holds cache.mu.
func (cache *privilegeCache) publishWorkerRefusalLocked(src migration.Source, started uint64) (loginKey, bool) {
	key := cache.pendingKey(src)
	_, known := cache.pending[key]
	if known {
		obs, workerOnly := cache.workerObs[key]
		if workerOnly && started > obs {
			cache.workerObs[key] = started
		}

		return key, false
	}

	cache.refusals++
	key = cache.addRefusalLocked(src, key)
	if cache.workerObs == nil {
		cache.workerObs = make(map[loginKey]uint64)
	}

	cache.workerObs[key] = started
	write := !cache.saveRunningLocked(src.Name)
	cache.pending[key] = write
	return key, write
}

func (d *Daemon) storeRefusal(ctx context.Context, key loginKey, task string) {
	// A save can clear this entry while the write is queued or while the service is running.
	original := []byte(key.properties)
	cache := &d.privileges
	cache.mu.Lock()
	if !cache.pending[key] {
		cache.mu.Unlock()
		return
	}

	_, workerOnly := cache.workerObs[key]
	cache.mu.Unlock()

	// A refusal that only workers reported is not written while a save of its source runs: the write would change the
	// source under the save. The save lock keeps a save from starting during the write (#466).
	if workerOnly {
		locks := cache.sourceSaveLocks()
		locks.Lock(key.name)
		defer locks.Unlock(key.name)

		cache.mu.Lock()
		_, workerOnly = cache.workerObs[key]
		if !cache.pending[key] || (workerOnly && cache.saveRunningLocked(key.name)) {
			if cache.pending[key] {
				cache.pending[key] = false
			}

			cache.mu.Unlock()
			return
		}

		cache.mu.Unlock()
	}

	changed, err := d.source.MarkLoginRefused(ctx, key.name, original)

	cache.mu.Lock()
	if cache.pending[key] {
		if err != nil {
			cache.pending[key] = false
		} else {
			cache.removeRefusal(key)
		}
	}

	cache.mu.Unlock()

	if task != "" && (changed || err != nil) {
		slog.Error("VMware login refused, automatic logins suspended until the source is updated", slog.String("source", key.name), slog.String("task", task), slog.Bool("persisted", changed && err == nil))
	}
}

func (d *Daemon) retryRefusals(ctx context.Context) {
	cache := &d.privileges
	cache.mu.Lock()
	keys := make([]loginKey, 0, len(cache.pending))
	for key, writing := range cache.pending {
		// A refusal that only workers reported waits for the end of a running save of its source (#466).
		_, workerOnly := cache.workerObs[key]
		deferred := workerOnly && cache.saveRunningLocked(key.name)
		if !writing && !deferred {
			cache.pending[key] = true
			keys = append(keys, key)
		}
	}

	cache.mu.Unlock()

	for _, key := range keys {
		d.storeRefusal(ctx, key, "")
	}
}

func privilegeKeyFor(q migration.QueueEntry, inst migration.Instance, src migration.Source) privilegeKey {
	return privilegeKey{source: src.Name, library: q.DiskLibrary, vm: inst.Properties.SourceSpecificID, config: sha256.Sum256(src.Properties)}
}

// privilegeCandidate reports whether the privilege check applies to a queue entry.
func privilegeCandidate(q migration.QueueEntry, src migration.Source, srcOK bool) bool {
	return q.DiskLibrary == api.DISKLIBRARY_OPENVDDK && srcOK && src.SourceType == api.SOURCETYPE_VMWARE
}

// checkSourcePrivileges asks vCenter, outside any database transaction, whether the source users hold the privileges
// that OpenVDDK needs for the queued instances, and keeps the results in the daemon's privilege cache.
func (d *Daemon) checkSourcePrivileges(ctx context.Context) error {
	var state map[string]queue.MigrationState
	err := transaction.Do(ctx, func(ctx context.Context) error {
		var err error
		state, err = d.queueHandler.GetMigrationState(ctx, api.BATCHSTATUS_RUNNING, api.MIGRATIONSTATUS_BLOCKED, api.MIGRATIONSTATUS_WAITING)
		return err
	})
	if err != nil {
		return fmt.Errorf("Failed to fetch blocked and waiting migration state: %w", err)
	}

	d.refreshPrivileges(ctx, state)
	return nil
}

// refreshPrivileges asks vCenter again for every source with a candidate that has no current result.
func (d *Daemon) refreshPrivileges(ctx context.Context, state map[string]queue.MigrationState) {
	d.retryRefusals(ctx)

	type candidate struct {
		inst migration.Instance
		key  privilegeKey
	}

	sources := map[string]migration.Source{}
	candidates := map[string][]candidate{}
	sourceNames := []string{}
	seen := map[uuid.UUID]bool{}
	for _, s := range state {
		for instUUID, q := range s.QueueEntries {
			src, srcOK := s.Sources[instUUID]
			if !privilegeCandidate(q, src, srcOK) || d.loginRefused(src) {
				continue
			}

			inst := s.Instances[instUUID]
			if candidates[src.Name] == nil {
				sources[src.Name] = src
				sourceNames = append(sourceNames, src.Name)
			}

			candidates[src.Name] = append(candidates[src.Name], candidate{inst: inst, key: privilegeKeyFor(q, inst, src)})
			seen[instUUID] = true
		}
	}

	// Sources and their candidates in a fixed order, so that the queries and the logs do not depend on map order.
	slices.Sort(sourceNames)
	for _, name := range sourceNames {
		slices.SortFunc(candidates[name], func(a, b candidate) int {
			return bytes.Compare(a.inst.UUID[:], b.inst.UUID[:])
		})
	}

	now := privilegeNow()
	due := []string{}
	d.privileges.mu.Lock()
	for instUUID := range d.privileges.records {
		if !seen[instUUID] {
			delete(d.privileges.records, instUUID)
		}
	}

	for _, name := range sourceNames {
		for _, c := range candidates[name] {
			rec, ok := d.privileges.records[c.inst.UUID]
			interval := privilegeRecheckInterval
			if rec.failed {
				interval = privilegeRetryInterval
			}

			if !ok || rec.refused || rec.key != c.key || now.Sub(rec.checked) >= interval {
				due = append(due, name)
				break
			}
		}
	}

	// Start after the source that was checked last (due is in name order).
	for k, name := range due {
		if name > d.privileges.lastSource {
			due = append(due[k:], due[:k]...)
			break
		}
	}

	d.privileges.mu.Unlock()

	start := time.Now()
	for i, name := range due {
		if i > 0 && time.Since(start) >= privilegePassBudget {
			slog.Warn("vCenter privilege checks took too long; the other sources are checked in a later pass", slog.Int("sources", len(due)-i))
			break
		}

		instances := make(migration.Instances, 0, len(candidates[name]))
		for _, c := range candidates[name] {
			instances = append(instances, c.inst)
		}

		results, err := d.querySourcePrivileges(ctx, sources[name], instances)
		if errors.Is(err, errLoginSkipped) {
			d.privileges.mu.Lock()
			d.privileges.lastSource = name
			d.privileges.mu.Unlock()
			continue
		}

		// The refusal is logged once, when it is recorded.
		refused := source.LoginRefused(err)
		checked := privilegeNow()
		indeterminate := 0
		reason := ""
		records := make(map[uuid.UUID]privilegeRecord, len(candidates[name]))
		for _, c := range candidates[name] {
			check, ok := results[c.inst.UUID]
			if err != nil {
				check = source.PrivilegeCheck{Outcome: source.PrivilegesIndeterminate, Detail: err.Error()}
			} else if !ok {
				check = source.PrivilegeCheck{Outcome: source.PrivilegesIndeterminate, Detail: "no result"}
			}

			if check.Outcome == source.PrivilegesIndeterminate && !refused {
				indeterminate++
				if reason == "" {
					reason = check.Detail
				}

				slog.Debug("vCenter privilege check is inconclusive", slog.String("source", name), slog.String("location", c.inst.Properties.Location), slog.String("reason", check.Detail))
			}

			records[c.inst.UUID] = privilegeRecord{key: c.key, check: check, checked: checked, failed: err != nil, refused: refused}
		}

		if indeterminate > 0 {
			slog.Warn("Could not check the vCenter privileges for OpenVDDK", slog.String("source", name), slog.Int("instances", indeterminate), slog.String("reason", reason))
		}

		d.privileges.mu.Lock()
		if d.privileges.records == nil {
			d.privileges.records = map[uuid.UUID]privilegeRecord{}
		}

		for instUUID, rec := range records {
			d.privileges.records[instUUID] = rec
		}

		d.privileges.lastSource = name

		d.privileges.mu.Unlock()
	}
}

// querySourcePrivileges connects to one source and checks the privileges of its instances.
func (d *Daemon) querySourcePrivileges(ctx context.Context, src migration.Source, instances migration.Instances) (map[uuid.UUID]source.PrivilegeCheck, error) {
	is, err := source.NewVMSource(src.ToAPI())
	if err != nil {
		return nil, fmt.Errorf("Failed to parse source: %w", err)
	}

	checker, ok := is.(source.PrivilegeChecker)
	if !ok {
		return nil, fmt.Errorf("Source type %q cannot check privileges", src.SourceType)
	}

	ctx, cancel := context.WithTimeout(ctx, min(is.Timeout(), privilegeCheckTimeout))
	defer cancel()

	err = d.checkLogin(ctx, src)
	if err != nil {
		return nil, err
	}

	err = is.Connect(ctx)
	if err != nil {
		if source.LoginRefused(err) {
			d.recordLoginRefusal(ctx, src, "privileges")
		}

		return nil, fmt.Errorf("Failed to connect: %w", err)
	}

	defer func() {
		logoutCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), min(is.Timeout(), privilegeLogoutTimeout))
		defer cancel()

		err := is.Disconnect(logoutCtx)
		if err != nil {
			slog.Warn("Failed to log out after the vCenter privilege check", slog.String("source", src.Name), slog.Any("error", err))
		}
	}()

	return checker.CheckDiskLibraryPrivileges(ctx, api.DISKLIBRARY_OPENVDDK, instances)
}

// usablePrivilegeRecord returns the cached result that applies to the queue entry.
func (d *Daemon) usablePrivilegeRecord(q migration.QueueEntry, inst migration.Instance, src migration.Source, srcOK bool) (privilegeRecord, bool) {
	if !privilegeCandidate(q, src, srcOK) || d.loginPending(src) {
		return privilegeRecord{}, false
	}

	d.privileges.mu.Lock()
	defer d.privileges.mu.Unlock()

	rec, ok := d.privileges.records[q.InstanceUUID]
	if !ok || rec.key != privilegeKeyFor(q, inst, src) || privilegeNow().Sub(rec.checked) >= privilegeMaxAge {
		return privilegeRecord{}, false
	}

	return rec, true
}

// privilegeDenial returns the privilege block line for a queue entry, or "" when the privileges do not block it.
// A denial already stored on a blocked entry stays until vCenter confirms the privileges.
func (d *Daemon) privilegeDenial(q migration.QueueEntry, inst migration.Instance, src migration.Source, srcOK bool) string {
	if q.DiskLibrary != api.DISKLIBRARY_OPENVDDK {
		return ""
	}

	if srcOK && d.loginRefused(src) {
		return blockedLoginRefused
	}

	rec, ok := d.usablePrivilegeRecord(q, inst, src, srcOK)
	if ok && rec.refused {
		return blockedLoginRefused
	}

	if ok {
		switch rec.check.Outcome {
		case source.PrivilegesDenied:
			return blockedReasonPrivilege + ": " + rec.check.Detail
		case source.PrivilegesGranted:
			return ""
		}
	}

	if q.MigrationStatus == api.MIGRATIONSTATUS_BLOCKED {
		first, _, _ := strings.Cut(q.MigrationStatusMessage, "\n")
		if strings.HasPrefix(first, blockedReasonPrivilege+":") {
			return first
		}
	}

	return ""
}

// combineBlockReasons puts a privilege denial first, so that it stays recorded while a local error is also shown.
func combineBlockReasons(denial, local string) string {
	if denial == "" {
		return local
	}

	if local == "" {
		return denial
	}

	return denial + "\n" + local
}

// dropUncheckedEntries skips refused sources and OpenVDDK entries without a usable privilege check.
func (d *Daemon) dropUncheckedEntries(state map[string]queue.MigrationState) {
	for batchName, s := range state {
		for instUUID, q := range s.QueueEntries {
			src, srcOK := s.Sources[instUUID]
			if !srcOK || !d.loginRefused(src) {
				if q.DiskLibrary != api.DISKLIBRARY_OPENVDDK {
					continue
				}

				rec, ok := d.usablePrivilegeRecord(q, s.Instances[instUUID], src, srcOK)
				if ok && rec.check.Outcome != source.PrivilegesDenied && !rec.refused {
					continue
				}
			}

			delete(s.QueueEntries, instUUID)
			delete(s.Instances, instUUID)
			delete(s.Sources, instUUID)
			delete(s.Targets, instUUID)
		}

		if len(s.QueueEntries) == 0 {
			delete(state, batchName)
		}
	}
}
