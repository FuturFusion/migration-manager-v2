package api

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/FuturFusion/migration-manager/internal/logger"
	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/internal/transaction"
	"github.com/FuturFusion/migration-manager/shared/api"
)

const (
	// sourceHostInterval is the time between two reads of the ESXi hosts of the queued VMs. It must stay well below
	// migration.SourceHostMaxAge, or new disk copies wait for a host.
	sourceHostInterval = time.Minute

	// sourceHostTimeout limits the connect and the read of one source, so that a slow source does not hold up the others.
	sourceHostTimeout = 30 * time.Second

	// A source that fails twice in a row is tried again after sourceHostRetryMin. Each further failure doubles the
	// wait, up to sourceHostRetryMax.
	sourceHostRetryMin = 2 * time.Minute
	sourceHostRetryMax = time.Hour
)

// sourceHostReader is the state of the host reads of one source. Only the source host task uses it.
type sourceHostReader struct {
	// properties are the source properties that this state belongs to. A changed source starts with a new state.
	properties string

	// client holds the one session of the task on the source. It is nil when not connected.
	client source.Source

	failures   int
	retryAt    time.Time
	authFailed bool
}

// sourceHostRetryDelay returns the wait before the next attempt after the given number of failures in a row. The
// first failure is tried again on the next run, so that one lost request does not make the known hosts too old.
func sourceHostRetryDelay(failures int) time.Duration {
	if failures < 2 {
		return 0
	}

	delay := sourceHostRetryMin
	for i := 2; i < failures && delay < sourceHostRetryMax; i++ {
		delay *= 2
	}

	return min(delay, sourceHostRetryMax)
}

// needsSourceHost returns whether a disk copy of the queue entry can start or runs, so that the ESXi host of its VM
// must be known.
func needsSourceHost(q migration.QueueEntry) bool {
	if q.ImportStage == migration.IMPORTSTAGE_COMPLETE {
		return false
	}

	switch q.MigrationStatus {
	case api.MIGRATIONSTATUS_WAITING,
		api.MIGRATIONSTATUS_CREATING,
		api.MIGRATIONSTATUS_IDLE,
		api.MIGRATIONSTATUS_BACKGROUND_IMPORT,
		api.MIGRATIONSTATUS_FINAL_IMPORT:
		return true
	default:
		return false
	}
}

// readSourceHosts reads the ESXi host of each VM that waits for or runs a disk copy in a running batch, and stores it
// on the queue entry of the VM. The admission of a disk copy needs a recent host. Each source gets one property
// request per run, on one session that stays open between runs. A source that fails is not tried on every run, and a
// source that refuses the login is not tried again until it changes.
func (d *Daemon) readSourceHosts(ctx context.Context) error {
	d.retryRefusals(ctx)

	// Source name -> source specific ID of the VM -> instance UUID.
	vmsBySource := map[string]map[string]uuid.UUID{}
	sourcesByName := map[string]migration.Source{}
	err := transaction.Do(ctx, func(ctx context.Context) error {
		batches, err := d.batch.GetAllNamesByState(ctx, api.BATCHSTATUS_RUNNING)
		if err != nil {
			return fmt.Errorf("Failed to get running batches: %w", err)
		}

		entries, err := d.queue.GetAll(ctx)
		if err != nil {
			return fmt.Errorf("Failed to get queue entries: %w", err)
		}

		wanted := migration.QueueEntries{}
		for _, q := range entries {
			if needsSourceHost(q) && slices.Contains(batches, q.BatchName) {
				wanted = append(wanted, q)
			}
		}

		instances, err := d.instance.GetAllQueued(ctx, wanted)
		if err != nil {
			return fmt.Errorf("Failed to get queued instances: %w", err)
		}

		for _, inst := range instances {
			if inst.Properties.SourceSpecificID == "" {
				continue
			}

			if vmsBySource[inst.Source] == nil {
				vmsBySource[inst.Source] = map[string]uuid.UUID{}
			}

			vmsBySource[inst.Source][inst.Properties.SourceSpecificID] = inst.UUID
		}

		sources, err := d.source.GetAll(ctx, api.SOURCETYPE_VMWARE)
		if err != nil {
			return fmt.Errorf("Failed to get sources: %w", err)
		}

		for _, src := range sources {
			sourcesByName[src.Name] = src
		}

		return nil
	})
	if err != nil {
		return err
	}

	if d.sourceHostReaders == nil {
		d.sourceHostReaders = map[string]*sourceHostReader{}
	}

	// Close the sessions that have no VM to read, and forget the state of removed or changed sources.
	for name, reader := range d.sourceHostReaders {
		src, ok := sourcesByName[name]
		changed := !ok || string(src.Properties) != reader.properties
		if changed || len(vmsBySource[name]) == 0 {
			d.closeSourceHostReader(ctx, name, reader)
		}

		if changed {
			delete(d.sourceHostReaders, name)
		}
	}

	type sourceJob struct {
		name   string
		src    migration.Source
		reader *sourceHostReader
		vms    map[string]uuid.UUID
	}

	var errs []error
	jobs := []sourceJob{}
	for name, vms := range vmsBySource {
		src, ok := sourcesByName[name]
		if !ok {
			continue
		}

		log := slog.With(slog.String("source", name))
		if src.GetExternalConnectivityStatus() != api.EXTERNALCONNECTIVITYSTATUS_OK || d.loginPending(src) {
			log.Debug("Skipping VM host read for unreachable source")
			continue
		}

		// A source without a host limit and without a memory budget needs no hosts: no login for it.
		// GetVMwareProperties writes defaults into the source it is called on, so call it on a copy: the reader state
		// is keyed by the stored properties.
		srcCopy := src
		props, err := srcCopy.GetVMwareProperties()
		if err != nil {
			errs = append(errs, fmt.Errorf("Failed to get the properties of source %q: %w", name, err))
			continue
		}

		// A changed source lost its reader above, so no session of the task can be open here.
		if !props.HostAdmissionLimited() {
			continue
		}

		reader, ok := d.sourceHostReaders[name]
		if !ok {
			reader = &sourceHostReader{properties: string(src.Properties)}
			d.sourceHostReaders[name] = reader
		}

		// A successful save can restore identical properties between two reads.
		if reader.authFailed {
			reader.authFailed = false
			reader.failures = 0
			reader.retryAt = time.Time{}
		}

		if time.Now().Before(reader.retryAt) {
			continue
		}

		jobs = append(jobs, sourceJob{name: name, src: src, reader: reader, vms: vms})
	}

	// Read the sources in parallel, so that a slow source does not make the hosts of the other sources too old. Each
	// goroutine uses only the reader of its own source.
	results := make(chan error, len(jobs))
	for _, job := range jobs {
		go func() {
			results <- d.readHostsOfSource(ctx, job.name, job.src, job.reader, job.vms)
		}()
	}

	for range jobs {
		err := <-results
		if err != nil {
			errs = append(errs, err)
		}
	}

	return errors.Join(errs...)
}

// readHostsOfSource reads the hosts of the given VMs from one source and stores them. Only the goroutine of the source
// uses its reader.
func (d *Daemon) readHostsOfSource(ctx context.Context, name string, src migration.Source, reader *sourceHostReader, vms map[string]uuid.UUID) error {
	log := slog.With(slog.String("source", name))
	ids := make([]string, 0, len(vms))
	for id := range vms {
		ids = append(ids, id)
	}

	slices.Sort(ids)

	// The hosts are as old as the start of the request.
	readAt := time.Now().UTC()
	hosts, loginFailed, err := d.readSourceHostsFrom(ctx, src, reader, ids)
	if errors.Is(err, errLoginSkipped) {
		return nil
	}

	if err != nil {
		reader.failures++
		reader.retryAt = time.Now().Add(sourceHostRetryDelay(reader.failures))

		// Never repeat a login that the source refused. A failed read on an open session is not a refused login.
		if loginFailed && source.LoginRefused(err) {
			reader.authFailed = true
			d.recordLoginRefusal(ctx, src, "hosts")
			return nil
		}

		return fmt.Errorf("Failed to read the VM hosts of source %q: %w", name, err)
	}

	reader.failures = 0
	reader.retryAt = time.Time{}

	hostsByUUID := make(map[uuid.UUID]string, len(hosts))
	missing := []string{}
	for _, id := range ids {
		host := hosts[id]
		if host == "" {
			missing = append(missing, id)
			continue
		}

		hostsByUUID[vms[id]] = host
	}

	if len(missing) > 0 {
		log.Warn("The source reported no ESXi host for queued VMs, their disk copies wait", slog.Any("vms", missing))
	}

	err = d.queue.UpdateSourceHosts(ctx, hostsByUUID, readAt)
	if err != nil {
		return fmt.Errorf("Failed to store the VM hosts of source %q: %w", name, err)
	}

	return nil
}

// readSourceHostsFrom reads the hosts of the given VMs from one source. It connects only if the task has no session on
// the source. After a failed read the session is closed, so that the next attempt starts with a new one. loginFailed
// tells whether the error came from the login.
func (d *Daemon) readSourceHostsFrom(ctx context.Context, src migration.Source, reader *sourceHostReader, ids []string) (_ map[string]string, loginFailed bool, _ error) {
	ctx, cancel := context.WithTimeout(ctx, sourceHostTimeout)
	defer cancel()

	if reader.client == nil {
		client, err := source.NewVMSource(src.ToAPI())
		if err != nil {
			return nil, false, err
		}

		if !d.allowLogin(ctx, src) {
			return nil, false, errLoginSkipped
		}

		err = client.Connect(ctx)
		if err != nil {
			return nil, true, fmt.Errorf("Failed to connect: %w", err)
		}

		reader.client = client
	}

	hosts, err := reader.client.GetVMHosts(ctx, ids)
	if err != nil {
		d.closeSourceHostReader(ctx, src.Name, reader)
		return nil, false, err
	}

	return hosts, false, nil
}

// closeSourceHostReader logs the task out of the source, if it has a session there.
func (d *Daemon) closeSourceHostReader(ctx context.Context, name string, reader *sourceHostReader) {
	if reader.client == nil {
		return
	}

	// Log out also when the task context has ended.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()

	err := reader.client.Disconnect(ctx)
	if err != nil {
		slog.Warn("Failed to disconnect from source after reading VM hosts", slog.String("source", name), logger.Err(err))
	}

	reader.client = nil
}
