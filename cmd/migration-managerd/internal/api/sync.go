package api

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/lxc/incus/v7/shared/osarch"

	internalAPI "github.com/FuturFusion/migration-manager/internal/api"
	"github.com/FuturFusion/migration-manager/internal/logger"
	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/internal/transaction"
	"github.com/FuturFusion/migration-manager/shared/api"
	"github.com/FuturFusion/migration-manager/shared/api/event"
)

// syncLock ensures source syncing is sequential.
var syncLock sync.Mutex

// inventoryRead identifies the source configuration and start order of one VMware collection.
type inventoryRead struct {
	source   migration.Source
	sequence uint64
}

func (d *Daemon) nextInventoryRead(src migration.Source) inventoryRead {
	src.Properties = bytes.Clone(src.Properties)

	return inventoryRead{
		source:   src,
		sequence: d.inventorySeq.Add(1),
	}
}

func (d *Daemon) syncActiveBatches(ctx context.Context) error {
	var entries migration.QueueEntries
	err := transaction.Do(ctx, func(ctx context.Context) error {
		var err error
		entries, err = d.queue.GetAllByState(ctx, api.MIGRATIONSTATUS_CREATING, api.MIGRATIONSTATUS_BACKGROUND_IMPORT, api.MIGRATIONSTATUS_FINAL_IMPORT, api.MIGRATIONSTATUS_POST_IMPORT, api.MIGRATIONSTATUS_IDLE)
		if err != nil {
			return fmt.Errorf("Failed to get the queue entries after a restart: %w", err)
		}

		return nil
	})
	if err != nil {
		return err
	}

	// Every entry whose worker the watchdog watches gets a fresh silence interval, also in a stopped batch. Stopped
	// batches can also have interrupted creations.
	workerUpdates := map[uuid.UUID]time.Time{}
	var creating migration.QueueEntries
	now := time.Now().UTC()
	for _, q := range entries {
		if q.MigrationStatus == api.MIGRATIONSTATUS_CREATING {
			creating = append(creating, q)
		}

		if watchedPhase(q) && !q.WorkerRecoverySince.Valid {
			workerUpdates[q.InstanceUUID] = now
		}
	}

	err = d.target.InitCreateCache(map[string]int{})
	if err != nil {
		return fmt.Errorf("Failed to initialize target create cache: %w", err)
	}

	err = d.queueHandler.InitWorkerCache(workerUpdates)
	if err != nil {
		return fmt.Errorf("Failed to initialize worker update cache: %w", err)
	}

	stranded := make(map[uuid.UUID]struct{}, len(creating))
	for _, q := range creating {
		stranded[q.InstanceUUID] = struct{}{}
	}

	d.strandedCreationsMu.Lock()
	d.strandedCreations = stranded
	d.strandedCreationsMu.Unlock()
	return nil
}

// A failed inventory read is not evidence of a failed login.
func (d *Daemon) syncLoginRefused(ctx context.Context, src migration.Source, err error) bool {
	if !source.LoginRefused(err) {
		return false
	}

	d.recordLoginRefusal(ctx, src, "sync")
	return true
}

// Keep skipped sources' warnings without emitting or incrementing them again. Prune one source at a time: in the
// whole sync scope, a message of one source keeps the same message of another source.
func (d *Daemon) pruneSyncWarnings(ctx context.Context, warnings migration.Warnings, skipped map[string]bool) error {
	scope := api.WarningScopeSync()
	existing, err := d.warning.GetAll(ctx)
	if err != nil {
		return err
	}

	for _, w := range existing {
		if skipped[w.Entity] || !scope.Match(w.ToAPI()) {
			continue
		}

		entityScope := scope
		entityScope.Entity = w.Entity
		err = d.warning.RemoveStale(ctx, entityScope, warnings)
		if err != nil {
			return err
		}

		skipped[w.Entity] = true
	}

	return nil
}

// trySyncAllSources connects to each source in the database and updates the in-memory record of all networks and instances.
// skipNonResponsiveSources - If true, if a connection to a source returns an error, syncing from that source will be skipped.
func (d *Daemon) trySyncAllSources(ctx context.Context) (_err error) {
	log := slog.With(slog.String("method", "syncAllSources"))
	log.Info("Syncing all sources")
	d.retryRefusals(ctx)
	skipped := map[string]bool{}
	// The IDs of the sources whose collection was skipped or superseded: the warning cleanup keeps the warnings of
	// their current names, also after a rename during the sync (#415).
	keptSourceIDs := map[int64]bool{}
	warnings := migration.Warnings{}
	vmSourcesByName := map[string]migration.Source{}
	networkSourcesByName := map[string]migration.Source{}
	var sources migration.Sources
	err := transaction.Do(ctx, func(ctx context.Context) error {
		// Get the list of configured sources.
		var err error
		sources, err = d.source.GetAll(ctx)
		if err != nil {
			return fmt.Errorf("Failed to get all sources: %w", err)
		}

		for _, src := range sources {
			if d.loginRefused(src) {
				skipped[src.Name] = true
				continue
			}

			status := src.GetExternalConnectivityStatus()
			if status != api.EXTERNALCONNECTIVITYSTATUS_OK {
				// A vROps source reports its own status when its monitoring is applied.
				if src.SourceType != api.SOURCETYPE_VROPS {
					warnings = append(warnings, migration.NewSyncWarning(api.SourceUnavailable, src.Name, fmt.Sprintf("status: %q", status)))
				}

				log.Warn("Skipping instance sync for unreachable source", slog.String("name", src.Name))
				continue
			}

			d.syncCache.Write(src.Name, struct{}{}, nil)

			if slices.Contains(api.VMSourceTypes(), src.SourceType) {
				vmSourcesByName[src.Name] = src
			}

			if slices.Contains(api.NetworkSourceTypes(), src.SourceType) {
				networkSourcesByName[src.Name] = src
			}
		}

		return nil
	})
	if err != nil {
		return err
	}

	defer func() { _ = d.syncCache.Replace(map[string]struct{}{}) }()

	defer func() {
		err := transaction.Do(ctx, func(ctx context.Context) error {
			// If this sync succeeded, then prune warning messages and remove resolved ones.
			if _err == nil {
				// A skipped or superseded source may have been renamed since the source list was read.
				if len(keptSourceIDs) > 0 {
					currentSources, err := d.source.GetAll(ctx)
					if err != nil {
						return fmt.Errorf("Failed to get sources for warning cleanup: %w", err)
					}

					for _, src := range currentSources {
						if keptSourceIDs[src.ID] {
							skipped[src.Name] = true
						}
					}
				}

				log.Info("Cleaning up stale warnings")
				err := d.pruneSyncWarnings(ctx, warnings, skipped)
				if err != nil {
					return fmt.Errorf("Failed to clean up warnings: %w", err)
				}
			}

			if len(warnings) > 0 {
				log.Info("Emitting warnings", slog.Int("warnings", len(warnings)))
			}

			for _, w := range warnings {
				_, err := d.warning.Emit(ctx, w)
				if err != nil {
					return fmt.Errorf("Failed to trigger warning: %w", err)
				}
			}

			return nil
		})
		if err != nil {
			log.Error("Failed to update sync warnings", slog.Any("error", err))
		}
	}()

	reads := map[string]inventoryRead{}
	networksBySrc := map[string]map[string]migration.Network{}
	instancesBySrc := map[string]map[uuid.UUID]migration.Instance{}
	failedIDsBySrc := map[string]map[string]struct{}{}
	for _, src := range vmSourcesByName {
		original := src
		props, err := src.GetVMwareProperties()
		if err != nil {
			return err
		}

		log := log.With(slog.String("source", src.Name))

		if !d.allowLogin(ctx, original) {
			skipped[src.Name] = true
			keptSourceIDs[src.ID] = true
			continue
		}

		timeoutCtx, cancel := context.WithTimeout(ctx, props.ConnectionTimeout.Duration)
		read := d.nextInventoryRead(original)
		srcNetworks, srcInstances, failedIDs, importWarnings, err := fetchVMWareSourceData(timeoutCtx, src)
		cancel()
		if err != nil {
			warnings = append(warnings, migration.NewSyncWarning(api.InstanceImportFailed, src.Name, err.Error()))
			if !d.syncLoginRefused(ctx, original, err) {
				log.Error("Failed to fetch records from source", logger.Err(err))
			}

			continue
		}

		warnings = append(warnings, importWarnings...)

		reads[src.Name] = read
		networksBySrc[src.Name] = srcNetworks
		instancesBySrc[src.Name] = srcInstances
		failedIDsBySrc[src.Name] = failedIDs
	}

	for _, src := range networkSourcesByName {
		props, err := src.GetNSXProperties()
		if err != nil {
			return err
		}

		ctx, cancel := context.WithTimeout(ctx, props.ConnectionTimeout.Duration)
		_, err = fetchNSXSourceData(ctx, src, vmSourcesByName, networksBySrc)
		if err != nil {
			cancel()
			warnings = append(warnings, migration.NewSyncWarning(api.NetworkImportFailed, src.Name, err.Error()))
			log.Error("Failed to fetch records from source", logger.Err(err))
			continue
		}

		cancel()
	}

	for srcName, networks := range networksBySrc {
		for _, net := range networks {
			if net.Type == api.NETWORKTYPE_VMWARE_NSX || net.Type == api.NETWORKTYPE_VMWARE_DISTRIBUTED_NSX {
				var props internalAPI.NSXNetworkProperties
				err := json.Unmarshal(net.Properties, &props)
				if err != nil {
					return err
				}

				if props.Segment.Name == "" {
					warnings = append(warnings, migration.NewSyncWarning(api.InstanceMissingNetworkSource, srcName, fmt.Sprintf("No NSX source for network %q", net.Location)))
				}
			}
		}
	}

	vropsSources, err := d.source.GetAll(ctx, api.SOURCETYPE_VROPS)
	if err != nil {
		return err
	}

	vropsWarnings := applyVROpsMonitoring(ctx, vropsSources, instancesBySrc)
	warnings = append(warnings, vropsWarnings...)

	err = applySDNTags(instancesBySrc, networksBySrc)
	if err != nil {
		return err
	}

	srcWarnings, superseded, err := d.syncSourceData(ctx, reads, instancesBySrc, networksBySrc, failedIDsBySrc, vropsSources)
	for name := range superseded {
		skipped[name] = true
		keptSourceIDs[reads[name].source.ID] = true
		log.Info("Skipping superseded VMware inventory", slog.String("source", name))
	}

	warnings = slices.DeleteFunc(warnings, func(w migration.Warning) bool {
		return superseded[w.Entity]
	})
	warnings = append(warnings, srcWarnings...)

	if err != nil {
		for srcName := range reads {
			if superseded[srcName] {
				continue
			}

			warnings = append(warnings, migration.NewSyncWarning(api.InstanceImportFailed, srcName, fmt.Sprintf("Failed to update records: %v", err)))
		}

		return err
	}

	return nil
}

// syncSourceData fetches instance and network data from the source and updates our database records.
func (d *Daemon) syncOneSource(ctx context.Context, src migration.Source) error {
	if src.SourceType == api.SOURCETYPE_VROPS {
		return d.syncVROpsSource(ctx, src)
	}

	d.retryRefusals(ctx)
	original := src
	if src.GetExternalConnectivityStatus() != api.EXTERNALCONNECTIVITYSTATUS_OK || d.loginPending(src) {
		return fmt.Errorf("Cannot sync source %q: %w", src.Name, errLoginSkipped)
	}

	slog.Info("Syncing source", slog.String("source", src.Name))
	d.syncCache.Write(src.Name, struct{}{}, nil)
	defer d.syncCache.Delete(src.Name)

	nsxSources, err := d.source.GetAll(ctx, api.SOURCETYPE_NSX_T)
	if err != nil {
		return fmt.Errorf("Failed to retrieve %q sources: %w", api.SOURCETYPE_NSX_T, err)
	}

	props, err := src.GetVMwareProperties()
	if err != nil {
		return err
	}

	// The VMware inventory has its own deadline. Each NSX candidate and the NSX manager lookup get their own below.
	vmCtx, cancelVM := context.WithTimeout(ctx, props.ConnectionTimeout.Duration)

	err = d.checkLogin(vmCtx, original)
	if err != nil {
		cancelVM()
		return fmt.Errorf("Cannot sync source %q: %w", src.Name, err)
	}

	skipped := false
	warnings := migration.Warnings{}
	defer func() {
		if skipped {
			return
		}

		err := transaction.Do(ctx, func(ctx context.Context) error {
			sourceScope := api.WarningScopeSync()
			sourceScope.Entity = src.Name
			err := d.warning.RemoveStale(ctx, sourceScope, warnings)
			if err != nil {
				return fmt.Errorf("Failed to clean up warnings: %w", err)
			}

			for _, w := range warnings {
				_, err := d.warning.Emit(ctx, w)
				if err != nil {
					return fmt.Errorf("Failed to trigger warning: %w", err)
				}
			}

			return nil
		})
		if err != nil {
			slog.Error("Failed to update sync warnings", slog.Any("error", err))
		}
	}()

	read := d.nextInventoryRead(original)
	srcNetworks, srcInstances, failedIDs, importWarnings, err := fetchVMWareSourceData(vmCtx, src)
	cancelVM()
	if err != nil {
		d.syncLoginRefused(ctx, original, err)
		warnings = append(warnings, migration.NewSyncWarning(api.InstanceImportFailed, src.Name, err.Error()))
		return err
	}

	warnings = append(warnings, importWarnings...)

	sourcesByName := map[string]migration.Source{src.Name: src}
	instancesBySrc := map[string]map[uuid.UUID]migration.Instance{src.Name: srcInstances}
	networksBySrc := map[string]map[string]migration.Network{src.Name: srcNetworks}
	failedIDsBySrc := map[string]map[string]struct{}{src.Name: failedIDs}

	syncNSX := false
	for _, net := range srcNetworks {
		if net.Type == api.NETWORKTYPE_VMWARE_NSX || net.Type == api.NETWORKTYPE_VMWARE_DISTRIBUTED_NSX {
			syncNSX = true
			break
		}
	}

	var nsxIP string
	if syncNSX {
		var matchingNSXSource bool
		for _, nsxSource := range nsxSources {
			nsxStatus := nsxSource.GetExternalConnectivityStatus()
			if nsxStatus != api.EXTERNALCONNECTIVITYSTATUS_OK {
				warnings = append(warnings, migration.NewSyncWarning(api.SourceUnavailable, nsxSource.Name, fmt.Sprintf("status: %q", nsxStatus)))
				continue
			}

			nsxProps, err := nsxSource.GetNSXProperties()
			if err == nil {
				nsxCtx, cancelNSX := context.WithTimeout(ctx, nsxProps.ConnectionTimeout.Duration)
				matchingNSXSource, err = fetchNSXForOneSource(nsxCtx, nsxSource, sourcesByName, networksBySrc)
				cancelNSX()
			}

			if err != nil {
				warnings = append(warnings, migration.NewSyncWarning(api.NetworkImportFailed, src.Name, err.Error()))
				return fmt.Errorf("Failed to fetch network properties from NSX: %w", err)
			}

			if matchingNSXSource {
				break
			}
		}

		// If there are no matching NSX sources, try to see if any exist, and record them.
		if !matchingNSXSource {
			for _, net := range srcNetworks {
				if net.Type == api.NETWORKTYPE_VMWARE_NSX || net.Type == api.NETWORKTYPE_VMWARE_DISTRIBUTED_NSX {
					var props internalAPI.NSXNetworkProperties
					err := json.Unmarshal(net.Properties, &props)
					if err != nil {
						return err
					}

					if props.Segment.Name == "" {
						warnings = append(warnings, migration.NewSyncWarning(api.InstanceMissingNetworkSource, src.Name, fmt.Sprintf("No NSX source for network %q", net.Location)))
					}
				}
			}

			vmwareSrc, err := source.NewVMSource(src.ToAPI())
			if err != nil {
				return fmt.Errorf("Failed to convert source %q to %q source: %w", src.Name, src.SourceType, err)
			}

			err = d.checkLogin(ctx, original)
			if err != nil {
				skipped = true
				return fmt.Errorf("Cannot sync source %q: %w", src.Name, err)
			}

			lookupCtx, cancelLookup := context.WithTimeout(ctx, props.ConnectionTimeout.Duration)
			defer cancelLookup()

			err = vmwareSrc.Connect(lookupCtx)
			if err != nil {
				if source.LoginRefused(err) {
					d.recordLoginRefusal(ctx, original, "sync")
					warnings = append(warnings, migration.NewSyncWarning(api.InstanceImportFailed, src.Name, err.Error()))
				}

				return fmt.Errorf("Failed to connect to source %q: %w", src.Name, err)
			}

			defer disconnectSource(ctx, vmwareSrc, "the NSX manager lookup")

			internalSrc, ok := asVMwareForLookup(vmwareSrc)
			if !ok {
				return fmt.Errorf("Invalid underlying source %q type %T", src.Name, vmwareSrc)
			}

			nsxIP, err = internalSrc.GetNSXManagerIP(lookupCtx)
			if err != nil {
				return fmt.Errorf("Failed to look for NSX Managers for source %q: %w", src.Name, err)
			}
		}
	}

	vropsSources, vropsErr := d.source.GetAll(ctx, api.SOURCETYPE_VROPS)
	if vropsErr != nil {
		return vropsErr
	}

	warnings = append(warnings, applyVROpsMonitoring(ctx, vropsSources, instancesBySrc)...)

	err = applySDNTags(instancesBySrc, networksBySrc)
	if err != nil {
		return err
	}

	// Only record a discovered NSX manager after its VMware inventory commits.
	srcWarnings, superseded, err := d.syncSourceData(
		ctx,
		map[string]inventoryRead{src.Name: read},
		instancesBySrc,
		networksBySrc,
		failedIDsBySrc,
		vropsSources,
	)
	if superseded[src.Name] {
		skipped = true
		slog.Info("Skipping superseded VMware inventory", slog.String("source", src.Name))
	}

	if err != nil {
		return err
	}

	if skipped {
		return nil
	}

	warnings = append(warnings, srcWarnings...)

	return d.recordNSXManager(ctx, nsxIP, src.Name)
}

// recordNSXManager adds a basic source entry with AUTH ERROR for an NSX Manager that a VMware source reported and that
// no source records yet, hinting to the user to set up its authentication. The placeholder has no credentials, so its
// creation makes no remote call. A source of that name that appears meanwhile is kept.
func (d *Daemon) recordNSXManager(ctx context.Context, nsxIP string, vmwareSource string) error {
	nsxURL, err := url.Parse(nsxIP)
	if err != nil || nsxURL.String() == "" {
		return nil
	}

	props := api.VMwareProperties{
		Endpoint:           nsxIP,
		ConnectivityStatus: api.EXTERNALCONNECTIVITYSTATUS_AUTH_ERROR,
	}

	b, err := json.Marshal(props)
	if err != nil {
		return fmt.Errorf("Failed to marshal source properties: %w", err)
	}

	_, err = d.source.GetByName(ctx, nsxURL.Hostname())
	if err == nil {
		return nil
	}

	if !errors.Is(err, migration.ErrNotFound) {
		return err
	}

	_, err = d.source.Create(ctx, migration.Source{
		Name:       nsxURL.Hostname(),
		SourceType: api.SOURCETYPE_NSX_T,
		Properties: b,
		EndpointFunc: func(s api.Source) (migration.SourceEndpoint, error) {
			return source.NewInternalNSXSourceFrom(s)
		},
	})
	if err != nil && !errors.Is(err, migration.ErrConstraintViolation) {
		return fmt.Errorf("Failed to record %q source for %q source %q: %w", api.SOURCETYPE_NSX_T, api.SOURCETYPE_VMWARE, vmwareSource, err)
	}

	return nil
}

// inventorySourceCurrent checks the collected VMware configuration inside the apply transaction.
func (d *Daemon) inventorySourceCurrent(ctx context.Context, collected migration.Source) (bool, error) {
	current, err := d.source.GetByName(ctx, collected.Name)
	if errors.Is(err, migration.ErrNotFound) {
		return false, nil
	}

	if err != nil {
		return false, err
	}

	return current.ID == collected.ID &&
		current.Name == collected.Name &&
		current.SourceType == api.SOURCETYPE_VMWARE &&
		current.SourceType == collected.SourceType &&
		bytes.Equal(current.Properties, collected.Properties), nil
}

// syncSourceData applies current VMware inventories and returns the names of superseded collections.
// failedIDsBySrc holds, per source, the VMs that the source listed but that failed to import: their records are kept unchanged.
func (d *Daemon) syncSourceData(
	ctx context.Context,
	reads map[string]inventoryRead,
	instancesBySrc map[string]map[uuid.UUID]migration.Instance,
	networksBySrc map[string]map[string]migration.Network,
	failedIDsBySrc map[string]map[string]struct{},
	monitoringSources migration.Sources,
) (migration.Warnings, map[string]bool, error) {
	// The sync lock comes before the transaction, in every caller (#80).
	if transaction.InTransaction(ctx) {
		return nil, map[string]bool{}, fmt.Errorf("Source data must be synced outside a transaction")
	}

	syncLock.Lock()
	defer syncLock.Unlock()

	superseded := map[string]bool{}
	candidates := make(map[string]inventoryRead, len(instancesBySrc))
	for name := range instancesBySrc {
		candidates[name] = reads[name]
	}

	for name := range networksBySrc {
		candidates[name] = reads[name]
	}

	for name := range failedIDsBySrc {
		candidates[name] = reads[name]
	}

	for name, read := range candidates {
		if name == "" || read.source.Name != name || read.source.ID <= 0 || read.sequence == 0 {
			return nil, superseded, fmt.Errorf("Missing or invalid inventory read for source %q", name)
		}
	}

	supersede := func(name string) {
		superseded[name] = true
		delete(candidates, name)
		delete(instancesBySrc, name)
		delete(networksBySrc, name)
		delete(failedIDsBySrc, name)
	}

	for name, read := range candidates {
		if read.sequence <= d.inventoryApplied[read.source.ID] {
			supersede(name)
		}
	}

	// With no inventory at all, the transaction still validates the monitoring sources.
	if len(superseded) > 0 && len(candidates) == 0 {
		return nil, superseded, nil
	}

	warnings := migration.Warnings{}
	err := transaction.Do(ctx, func(ctx context.Context) error {
		for name, read := range candidates {
			current, err := d.inventorySourceCurrent(ctx, read.source)
			if err != nil {
				return err
			}

			if !current {
				supersede(name)
			}
		}

		if len(superseded) > 0 && len(candidates) == 0 {
			return nil
		}

		configuredSources := map[string]migration.Source{}
		validMonitoringSources := map[string]bool{}
		if len(monitoringSources) > 0 {
			var err error
			configuredSources, err = d.configuredVROpsSources(ctx)
			if err != nil {
				return err
			}

			for _, src := range monitoringSources {
				err = validateVROpsSource(src, configuredSources)
				if err != nil {
					warnings = append(warnings, migration.NewSyncWarning(api.SourceUnavailable, src.Name, err.Error()))
					continue
				}

				validMonitoringSources[src.Name] = true
			}
		}

		migratingInstances, err := d.instance.GetAllInRunningBatches(ctx)
		if err != nil {
			return fmt.Errorf("Failed to get unassigned internal instance records: %w", err)
		}

		instanceIsMigrating := make(map[uuid.UUID]bool, len(migratingInstances))
		for _, inst := range migratingInstances {
			instanceIsMigrating[inst.UUID] = true
		}

		// The snapshot rule applies only before the worker exists: the record of an entry whose worker runs is not opened by
		// it, whatever the status of its batch.
		entries, err := d.queue.GetAll(ctx)
		if err != nil {
			return fmt.Errorf("Failed to get queue entries: %w", err)
		}

		entryInFlight := map[uuid.UUID]bool{}
		for _, q := range entries {
			entryInFlight[q.InstanceUUID] = q.IsMigrating()
		}

		// Generate UUIDs for networks.
		dbNetworksBySrc := map[string]migration.Networks{}
		for srcName, srcNetworks := range networksBySrc {
			dbNetworksBySrc[srcName], err = d.network.GetAllBySource(ctx, srcName)
			if err != nil {
				return fmt.Errorf("Failed to get internal network records for source %q: %w", srcName, err)
			}

			dbNetworksByID := map[string]migration.Network{}
			netUUIDsByID := map[string]uuid.UUID{}
			for _, net := range dbNetworksBySrc[srcName] {
				dbNetworksByID[net.SourceSpecificID] = net
				netUUIDsByID[net.SourceSpecificID] = net.UUID
			}

			// Generate a UUID for each newly discovered network.
			for _, srcNet := range srcNetworks {
				dbNet, ok := dbNetworksByID[srcNet.SourceSpecificID]
				if ok {
					srcNet.UUID = dbNet.UUID
				} else {
					srcNet.UUID, err = uuid.NewRandom()
					if err != nil {
						return fmt.Errorf("Failed to generate UUID for network %q in source %q: %w", srcNet.Location, srcName, err)
					}

					netUUIDsByID[srcNet.SourceSpecificID] = srcNet.UUID
				}

				networksBySrc[srcName][srcNet.SourceSpecificID] = srcNet
			}

			// Update instances NICs with the network UUID too.
			for _, inst := range instancesBySrc[srcName] {
				for i, nic := range inst.Properties.NICs {
					netUUID, ok := netUUIDsByID[nic.SourceSpecificID]
					if ok {
						inst.Properties.NICs[i].UUID = netUUID
					}
				}

				instancesBySrc[srcName][inst.UUID] = inst
			}
		}

		// Networks of kept instance records, per source. They must not be deleted while a kept record uses them.
		keptNetworkIDsBySrc := map[string]map[string]bool{}

		// Sync instances before networks so we can prune networks according to the most up-to-date information.
		var pending []instanceImports
		for srcName, srcInstances := range instancesBySrc {
			// Ensure we only compare instances in the same source.
			existingInstances := map[uuid.UUID]migration.Instance{}
			allInstances, err := d.instance.GetAllBySource(ctx, srcName)
			if err != nil {
				return fmt.Errorf("Failed to get internal instance records for source %q: %w", srcName, err)
			}

			keptNetworkIDs := map[string]bool{}
			retained := 0
			for _, inst := range allInstances {
				// The VM is still on the source, but it failed to import: keep its record unchanged.
				// This check comes first, so that the networks of a kept record in a running batch are kept too.
				_, fetched := srcInstances[inst.UUID]
				_, failed := failedIDsBySrc[srcName][inst.Properties.SourceSpecificID]
				if !fetched && failed {
					retained++
					for _, nic := range inst.Properties.NICs {
						keptNetworkIDs[nic.SourceSpecificID] = true
					}

					continue
				}

				// If the instance is already assigned to a running batch, then omit it from consideration, unless it is disabled.
				if instanceIsMigrating[inst.UUID] && inst.DisabledReason(api.InstanceRestrictionOverride{AllowExistingSnapshots: entryInFlight[inst.UUID]}) == nil {
					delete(srcInstances, inst.UUID)
					continue
				}

				existingInstances[inst.UUID] = inst
			}

			keptNetworkIDsBySrc[srcName] = keptNetworkIDs
			if retained > 0 {
				warnings = append(warnings, migration.NewSyncWarning(api.InstanceImportFailed, srcName, fmt.Sprintf("Kept %d existing instance records because their VMs failed to import", retained)))
			}

			warnings = append(warnings, filterVROpsMonitoring(srcInstances, existingInstances, validMonitoringSources, configuredSources)...)
			srcWarnings, err := d.syncInstancesFromSource(ctx, srcName, d.instance, existingInstances, srcInstances, keptNetworkIDs)
			if err != nil {
				return fmt.Errorf("Failed to sync instances from %q: %w", srcName, err)
			}

			warnings = append(warnings, srcWarnings...)

			imports := instanceImports{source: srcName}
			for id := range srcInstances {
				_, ok := existingInstances[id]
				if !ok {
					imports.ids = append(imports.ids, id)
				}
			}

			if len(imports.ids) > 0 {
				pending = append(pending, imports)
			}
		}

		// A UUID can move only after every source has finished its deletes and updates.
		duplicateWarnings, err := d.createMissingInstances(ctx, pending, instancesBySrc)
		if err != nil {
			return err
		}

		warnings = append(warnings, duplicateWarnings...)

		for srcName, srcNetworks := range networksBySrc {
			// Ensure we only compare networks in the same source.
			existingNetworks := map[string]migration.Network{}

			allInstancesBySrc, err := d.instance.GetAllBySource(ctx, srcName)
			if err != nil {
				return fmt.Errorf("Failed to get all instances in source %q: %w", srcName, err)
			}

			// Build maps to make comparison easier.
			assignedNetworksByName := map[string]migration.Network{}
			for _, net := range migration.FilterUsedNetworks(dbNetworksBySrc[srcName], migratingInstances) {
				assignedNetworksByName[net.SourceSpecificID] = net
			}

			usedNetworksByName := map[string]migration.Network{}
			for _, net := range migration.FilterUsedNetworks(dbNetworksBySrc[srcName], allInstancesBySrc) {
				usedNetworksByName[net.SourceSpecificID] = net
			}

			for _, dbNetwork := range dbNetworksBySrc[srcName] {
				// If the network is already assigned to a batch, or has no instances using it, then omit it from consideration.
				_, netHasQueuedInstance := assignedNetworksByName[dbNetwork.SourceSpecificID]
				_, netHasInstance := usedNetworksByName[dbNetwork.SourceSpecificID]
				if netHasQueuedInstance || !netHasInstance {
					_, ok := srcNetworks[dbNetwork.SourceSpecificID]
					if ok {
						delete(srcNetworks, dbNetwork.SourceSpecificID)
					}

					continue
				}

				// If a kept instance record uses the network, but no imported VM does, then don't delete it.
				srcNet, ok := srcNetworks[dbNetwork.SourceSpecificID]
				if !ok && keptNetworkIDsBySrc[srcName][dbNetwork.SourceSpecificID] {
					continue
				}

				// If the network data came from the instance, but we already have a network record from an NSX source, then don't overwrite it.
				// We may get here if NSX somehow returns an error in this sync, but not in an earlier one.
				if ok && slices.Contains([]api.NetworkType{api.NETWORKTYPE_VMWARE_NSX, api.NETWORKTYPE_VMWARE_DISTRIBUTED_NSX}, dbNetwork.Type) {
					var existingProps internalAPI.NSXNetworkProperties
					err := json.Unmarshal(dbNetwork.Properties, &existingProps)
					if err != nil {
						return err
					}

					var newProps internalAPI.VCenterNetworkProperties
					err = json.Unmarshal(srcNet.Properties, &newProps)
					if err != nil {
						return err
					}

					if existingProps.Segment.Name != "" && newProps.SegmentPath != "" {
						slog.Info("Not syncing NSX network due to missing NSX configuration", slog.String("source", dbNetwork.Source), slog.String("identifier", dbNetwork.SourceSpecificID), slog.String("location", dbNetwork.Location))
						// Also remove the source network entry so that the network is ignored.
						_, ok := srcNetworks[dbNetwork.SourceSpecificID]
						if ok {
							delete(srcNetworks, dbNetwork.SourceSpecificID)
						}

						continue
					}
				}

				existingNetworks[dbNetwork.SourceSpecificID] = dbNetwork
			}

			err = d.syncNetworksFromSource(ctx, srcName, d.network, existingNetworks, srcNetworks)
			if err != nil {
				return fmt.Errorf("Failed to sync networks from %q: %w", srcName, err)
			}
		}

		return nil
	})
	if err != nil {
		// A duplicate warning can name an owner whose creation just rolled back.
		return nil, superseded, err
	}

	if d.inventoryApplied == nil {
		d.inventoryApplied = make(map[int64]uint64)
	}

	for _, read := range candidates {
		d.inventoryApplied[read.source.ID] = read.sequence
	}

	return warnings, superseded, nil
}

// syncNetworksFromSource updates migration manager's internal record of networks from the source.
func (d *Daemon) syncNetworksFromSource(ctx context.Context, sourceName string, n migration.NetworkService, existingNetworks map[string]migration.Network, srcNetworks map[string]migration.Network) error {
	log := slog.With(
		slog.String("method", "syncNetworksFromSource"),
		slog.String("source", sourceName),
	)

	for name, network := range existingNetworks {
		srcNet, ok := srcNetworks[name]
		if !ok {
			// Delete the instances that don't exist on the source.
			log.Info("Deleting instance with no source record")
			err := n.DeleteByNameAndSource(ctx, name, network.Source)
			if err != nil {
				return err
			}

			apiNet, err := network.ToAPI()
			if err != nil {
				return err
			}

			d.logHandler.SendLifecycle(ctx, event.NewNetworkEvent(event.NetworkRemoved, nil, *apiNet, apiNet.UUID))

			continue
		}

		networkUpdated := false
		if network.Location != srcNet.Location {
			network.Location = srcNet.Location
			networkUpdated = true
		}

		if network.Type != srcNet.Type {
			network.Type = srcNet.Type
			networkUpdated = true
		}

		if !bytes.Equal(network.Properties, srcNet.Properties) {
			network.Properties = srcNet.Properties
			networkUpdated = true
		}

		if networkUpdated {
			log.Info("Syncing changes to network from source")
			err := n.Update(ctx, &network)
			if err != nil {
				return fmt.Errorf("Failed to update network: %w", err)
			}

			apiNet, err := network.ToAPI()
			if err != nil {
				return err
			}

			d.logHandler.SendLifecycle(ctx, event.NewNetworkEvent(event.NetworkModified, nil, *apiNet, apiNet.UUID))
		}
	}

	// Create any missing networks.
	for name, network := range srcNetworks {
		_, ok := existingNetworks[name]
		if !ok {
			log := log.With(slog.String("network_id", network.SourceSpecificID), slog.String("network", network.Location))
			log.Info("Recording new network detected on source")
			newNet, err := n.Create(ctx, network)
			if err != nil {
				return fmt.Errorf("Failed to create network %q (%q): %w", network.SourceSpecificID, network.Location, err)
			}

			apiNet, err := newNet.ToAPI()
			if err != nil {
				return err
			}

			d.logHandler.SendLifecycle(ctx, event.NewNetworkEvent(event.NetworkImported, nil, *apiNet, apiNet.UUID))
		}
	}

	return nil
}

// syncInstancesFromSource updates or deletes existing instances from the source. The source network
// IDs of a record whose delete is refused go into keptNetworkIDs, so that the network sync keeps those networks.
func (d *Daemon) syncInstancesFromSource(ctx context.Context, sourceName string, i migration.InstanceService, existingInstances map[uuid.UUID]migration.Instance, srcInstances map[uuid.UUID]migration.Instance, keptNetworkIDs map[string]bool) (migration.Warnings, error) {
	log := slog.With(
		slog.String("method", "syncInstancesFromSource"),
		slog.String("source", sourceName),
	)

	warnings := migration.Warnings{}
	for instUUID, inst := range existingInstances {
		log := log.With(slog.Any("uuid", instUUID), slog.String("location", inst.Properties.Location))

		srcInst, ok := srcInstances[instUUID]
		if !ok {
			// Delete the instances that don't exist on the source.
			log.Info("Deleting instance with no source record")
			err := i.DeleteByUUID(ctx, instUUID)
			// A refused delete (the instance is in use, also only for now) keeps the record for a later sync.
			if err != nil && !errors.Is(err, migration.ErrOperationNotPermitted) && !errors.Is(err, migration.ErrEntryBusy) {
				return nil, fmt.Errorf("Failed to delete instance %q: %w", instUUID, err)
			}

			if err != nil {
				// The record stays, so the networks that it uses stay too, as for a VM that failed to import.
				for _, nic := range inst.Properties.NICs {
					keptNetworkIDs[nic.SourceSpecificID] = true
				}

				log.Error("Failed to delete instance", slog.Any("error", err))
			} else {
				d.logHandler.SendLifecycle(ctx, event.NewInstanceEvent(event.InstanceRemoved, nil, inst.ToAPI(), inst.UUID))
			}

			continue
		}

		log.Debug("Comparing instance")

		instanceIncomplete := false
		if srcInst.Properties.Architecture == "" || srcInst.Properties.OS == "" || srcInst.Properties.OSDescription == "" {
			instanceIncomplete = true
		}

		for _, nic := range srcInst.Properties.NICs {
			if nic.IPv4Address == "" {
				instanceIncomplete = true
				break
			}
		}

		if instanceIncomplete {
			warnings = append(warnings, migration.NewSyncWarning(api.InstanceIncomplete, inst.Source, fmt.Sprintf("%q has incomplete properties. Ensure VM is powered on and guest agent is running", inst.Properties.Location)))
		}

		inst, instanceUpdated := inst.ApplyUpdates(srcInst)
		if instanceUpdated {
			log.Info("Syncing changes to instance from source")
			inst.LastUpdateFromSource = srcInst.LastUpdateFromSource
			err := i.Update(ctx, &inst, false)
			if err != nil && !errors.Is(err, migration.ErrOperationNotPermitted) {
				return nil, fmt.Errorf("Failed to update instance %q: %w", inst.Properties.Location, err)
			}

			if err != nil {
				log.Error("Failed to update instance", slog.Any("error", err))
			} else {
				d.logHandler.SendLifecycle(ctx, event.NewInstanceEvent(event.InstanceModified, nil, inst.ToAPI(), inst.UUID))
			}
		}
	}

	return warnings, nil
}

type instanceImports struct {
	source string
	ids    []uuid.UUID
}

// createMissingInstances records the new instances after every source of the sync finished its deletes and updates. A
// recorded UUID keeps its record; an unrecorded UUID goes to the first source by name (#71).
func (d *Daemon) createMissingInstances(ctx context.Context, pending []instanceImports, instancesBySrc map[string]map[uuid.UUID]migration.Instance) (migration.Warnings, error) {
	if len(pending) == 0 {
		return nil, nil
	}

	ids, err := d.instance.GetAllUUIDs(ctx)
	if err != nil {
		return nil, fmt.Errorf("Failed to get recorded instance UUIDs: %w", err)
	}

	recorded := make(map[uuid.UUID]bool, len(ids))
	for _, id := range ids {
		recorded[id] = true
	}

	// Only unrecorded UUIDs are claimed in source name order.
	slices.SortFunc(pending, func(a, b instanceImports) int {
		return cmp.Compare(a.source, b.source)
	})

	var warnings migration.Warnings
	for _, imports := range pending {
		srcName := imports.source
		log := slog.With(slog.String("method", "createMissingInstances"), slog.String("source", srcName))
		for _, id := range imports.ids {
			inst := instancesBySrc[srcName][id]
			if recorded[id] {
				existing, err := d.instance.GetByUUID(ctx, id)
				if err != nil {
					return nil, fmt.Errorf("Failed to get recorded instance %q: %w", id, err)
				}

				msg := fmt.Sprintf("Duplicate UUIDs: %q. Skipped instance %q on source %q, keeping instance %q on source %q", inst.UUID.String(), inst.Properties.Location, srcName, existing.Properties.Location, existing.Source)
				warnings = append(warnings, migration.NewSyncWarning(api.InstanceImportFailed, srcName, msg))

				slog.Warn("Detected instance with duplicate UUID on different sources. Update instance configuration on one source to register both instances",
					slog.String("source_recorded", existing.Source),
					slog.String("location_recorded", existing.Properties.Location),
					slog.String("source_ignored", srcName),
					slog.String("location_ignored", inst.Properties.Location))
				continue
			}

			log := log.With(
				slog.String("location", inst.Properties.Location),
				slog.Any("uuid", inst.UUID),
			)

			// Set fallback architecture.
			if inst.Properties.Architecture == "" {
				inst.Properties.Architecture = osarch.ArchitectureDefault
				log.Debug("Unable to determine architecture; Using fallback", slog.String("architecture", osarch.ArchitectureDefault))
			}

			log.Info("Recording new instance detected on source")
			newInst, err := d.instance.Create(ctx, inst)
			if err != nil {
				return nil, fmt.Errorf("Failed to create instance %q (%q) from source %q: %w", inst.UUID.String(), inst.Properties.Location, srcName, err)
			}

			recorded[newInst.UUID] = true
			d.logHandler.SendLifecycle(ctx, event.NewInstanceEvent(event.InstanceImported, nil, newInst.ToAPI(), newInst.UUID))
		}
	}

	return warnings, nil
}

// applySDNTags records the SDN tags of each source's networks in the properties of that source's instances.
func applySDNTags(instancesBySrc map[string]map[uuid.UUID]migration.Instance, networksBySrc map[string]map[string]migration.Network) error {
	for srcName, instances := range instancesBySrc {
		networks := make(migration.Networks, 0, len(networksBySrc[srcName]))
		for _, net := range networksBySrc[srcName] {
			networks = append(networks, net)
		}

		tagsByInstance, err := networks.SDNTags()
		if err != nil {
			return fmt.Errorf("Failed to determine SDN tags for source %q: %w", srcName, err)
		}

		// Leave the recorded tags alone if the source has no SDN data in this sync.
		if tagsByInstance == nil {
			continue
		}

		for instUUID, inst := range instances {
			inst.Properties.SDNTags = tagsByInstance[inst.UUID]
			if inst.Properties.SDNTags == nil {
				inst.Properties.SDNTags = []api.InstancePropertiesSDNTag{}
			}

			instances[instUUID] = inst
		}
	}

	return nil
}

// fetchNSXForOneSource fetches the NSX data of one candidate for the single-source sync. Tests replace it.
var fetchNSXForOneSource = fetchNSXSourceData

// nsxManagerReader reads the address of the NSX manager that a vCenter registers.
type nsxManagerReader interface {
	GetNSXManagerIP(ctx context.Context) (string, error)
}

// asVMwareForLookup returns the VMware source of the NSX manager lookup; only an internal VMware source qualifies.
// Tests replace it.
var asVMwareForLookup = func(src source.Source) (nsxManagerReader, bool) {
	s, ok := src.(*source.InternalVMwareSource)
	return s, ok
}

// nsxSyncClient is the part of the NSX source that the network enrichment of the sync uses.
type nsxSyncClient interface {
	Connect(ctx context.Context) error
	Close()
	GetComputeManagers(ctx context.Context) ([]internalAPI.NSXComputeManager, error)
	GetSegments(ctx context.Context, populateData bool) ([]internalAPI.NSXSegment, error)
	GetVMs(ctx context.Context) ([]internalAPI.NSXVirtualMachine, error)
	AddSegmentData(ctx context.Context, segment *internalAPI.NSXSegment, vms []internalAPI.NSXVirtualMachine) (*internalAPI.NSXSegment, error)
	GetTransportZone(ctx context.Context, zoneUUID uuid.UUID) (*internalAPI.NSXTransportZone, error)
}

// newNSXSyncClient builds the NSX source of the network enrichment. Tests replace it.
var newNSXSyncClient = func(src api.Source) (nsxSyncClient, error) {
	return source.NewInternalNSXSourceFrom(src)
}

// fetchNSXSourceData enriches the networks of the vCenters that the NSX manager manages with its segment and transport
// zone data. It changes networksBySrc only when every lookup succeeded. It returns false when no vCenter that the NSX
// manager manages has NSX networks.
func fetchNSXSourceData(ctx context.Context, src migration.Source, vcenterSources map[string]migration.Source, networksBySrc map[string]map[string]migration.Network) (bool, error) {
	log := slog.With(
		slog.String("method", "fetchNSXSourceData"),
		slog.String("source", src.Name),
	)

	log.Debug("Fetching NSX data for source")
	apiSrc := src.ToAPI()
	s, err := newNSXSyncClient(apiSrc)
	if err != nil {
		return false, fmt.Errorf("Failed to create NSX source from source %q: %w", src.Name, err)
	}

	defer s.Close()

	err = s.Connect(ctx)
	if err != nil {
		return false, fmt.Errorf("Failed to connect to source %q: %w", src.Name, err)
	}

	vcenters, err := s.GetComputeManagers(ctx)
	if err != nil {
		return false, fmt.Errorf("Failed to fetch compute managers from source %q: %w", src.Name, err)
	}

	// Collect all vcenter compute managers.
	vcentersByURL := map[string]internalAPI.NSXComputeManager{}
	for _, vcenter := range vcenters {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}

		if vcenter.Type == "vCenter" {
			vcentersByURL[vcenter.Server] = vcenter
		}
	}

	// Only the networks of the vCenters that this NSX manager manages can take its segments. If one of them has NSX
	// networks, then fetch all the NSX segments.
	managed := map[string]bool{}
	var fetchSegments bool
	for _, vcenter := range vcenterSources {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}

		var props api.VMwareProperties
		err := json.Unmarshal(vcenter.Properties, &props)
		if err != nil {
			return false, err
		}

		vcURL, err := url.Parse(props.Endpoint)
		if err != nil {
			return false, fmt.Errorf("Failed to parse vCenter URL: %q", props.Endpoint)
		}

		_, ok := vcentersByURL[vcURL.Host]
		if !ok {
			continue
		}

		log.Info("Detected a vCenter in use by the NSX source", slog.String("vcenter", vcenter.Name))
		managed[vcenter.Name] = true
		if fetchSegments {
			continue
		}

		for _, network := range networksBySrc[vcenter.Name] {
			if ctx.Err() != nil {
				return false, ctx.Err()
			}

			if network.Type == api.NETWORKTYPE_VMWARE_NSX || network.Type == api.NETWORKTYPE_VMWARE_DISTRIBUTED_NSX {
				fetchSegments = true
				log.Info("Detected networks in use by the NSX source", slog.String("vcenter", vcenter.Name), slog.String("network", network.Location))
				break
			}
		}
	}

	if !fetchSegments {
		return false, nil
	}

	segments, err := s.GetSegments(ctx, false)
	if err != nil {
		return false, err
	}

	vms, err := s.GetVMs(ctx)
	if err != nil {
		return false, err
	}

	if len(segments) == 0 {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}

		return true, nil
	}

	type networkRef struct {
		sourceName string
		name       string
		zoneUUID   uuid.UUID
	}

	// Decode each network of the managed vCenters once, and index it by its segment path.
	refsByPath := map[string][]networkRef{}
	for sourceName := range managed {
		for name, network := range networksBySrc[sourceName] {
			if ctx.Err() != nil {
				return false, ctx.Err()
			}

			var vcProps internalAPI.VCenterNetworkProperties
			err := json.Unmarshal(network.Properties, &vcProps)
			if err != nil {
				return false, err
			}

			if vcProps.SegmentPath == "" {
				continue
			}

			refsByPath[vcProps.SegmentPath] = append(refsByPath[vcProps.SegmentPath], networkRef{sourceName: sourceName, name: name, zoneUUID: vcProps.TransportZoneUUID})
		}
	}

	type networkUpdate struct {
		ref        networkRef
		properties []byte
	}

	// Stage the enriched properties, and publish them only when every lookup of this NSX manager succeeded.
	pending := make([]networkUpdate, 0, len(refsByPath))
	for _, baseSegment := range segments {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}

		refs := refsByPath[baseSegment.Path]
		if len(refs) == 0 {
			continue
		}

		// A path that the segment list holds twice is expanded once.
		delete(refsByPath, baseSegment.Path)
		segment, err := s.AddSegmentData(ctx, &baseSegment, vms)
		if err != nil {
			return false, err
		}

		for _, ref := range refs {
			if ctx.Err() != nil {
				return false, ctx.Err()
			}

			network := networksBySrc[ref.sourceName][ref.name]
			log.Info("Recording NSX segment data", slog.String("segment", segment.Path), slog.String("network", network.Location))
			nsxProps := internalAPI.NSXNetworkProperties{
				Source:  apiSrc.Name,
				Segment: *segment,
			}

			if ref.zoneUUID != uuid.Nil {
				log.Info("Recording NSX transport zone data", slog.String("zone", ref.zoneUUID.String()), slog.String("network", network.Location))
				zone, err := s.GetTransportZone(ctx, ref.zoneUUID)
				if err != nil {
					return false, err
				}

				nsxProps.TransportZone = *zone
			}

			b, err := json.Marshal(nsxProps)
			if err != nil {
				return false, err
			}

			pending = append(pending, networkUpdate{ref: ref, properties: b})
		}
	}

	if ctx.Err() != nil {
		return false, ctx.Err()
	}

	for _, update := range pending {
		network := networksBySrc[update.ref.sourceName][update.ref.name]
		network.Properties = update.properties
		networksBySrc[update.ref.sourceName][update.ref.name] = network
	}

	return true, nil
}

// fetchVMWareSourceData connects to a VMWare source and returns the resources we care about, keyed by their unique identifiers.
// It also returns the VMs that the source listed but that failed to import.
func fetchVMWareSourceData(ctx context.Context, src migration.Source) (map[string]migration.Network, map[uuid.UUID]migration.Instance, map[string]struct{}, migration.Warnings, error) {
	slog.Debug("Fetching VMware data for source", slog.String("source", src.Name))
	s, err := source.NewVMSource(src.ToAPI())
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("Failed to create VMwareSource from source: %w", err)
	}

	err = s.Connect(ctx)
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("Failed to connect to source: %w", err)
	}

	defer disconnectSource(ctx, s, "a source inventory")

	var failedIDs map[string]struct{}
	instances, allNetworks, warnings, err := s.GetAllVMs(ctx)
	var incompleteErr *source.IncompleteInventoryError
	if errors.As(err, &incompleteErr) {
		failedIDs = incompleteErr.SourceSpecificIDs
		err = nil
	}

	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("Failed to get VMs: %w", err)
	}

	// Only record networks that are actually in use by detected VMs.
	networks := migration.FilterUsedNetworks(allNetworks, instances)

	networkMap := make(map[string]migration.Network, len(networks))
	instanceMap := make(map[uuid.UUID]migration.Instance, len(instances))

	for _, network := range networks {
		networkMap[network.SourceSpecificID] = network
	}

	for _, inst := range instances {
		existing, ok := instanceMap[inst.UUID]
		if ok {
			log := slog.With(
				slog.String("source", src.Name),
				slog.String("location_recorded", existing.Properties.Location),
				slog.String("location_ignored", inst.Properties.Location))

			msg := fmt.Sprintf("Duplicate UUIDs: %q. Skipped instance %q, keeping instance %q", inst.UUID.String(), inst.Properties.Location, existing.Properties.Location)
			warnings = append(warnings, migration.NewSyncWarning(api.InstanceImportFailed, src.Name, msg))
			log.Warn("Detected instance with duplicate UUID. Update instance configuration on source to register this instance")
			continue
		}

		instanceMap[inst.UUID] = inst
	}

	return networkMap, instanceMap, failedIDs, warnings, nil
}
