package source

import (
	"cmp"
	"context"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/lxc/incus/v7/shared/osarch"
	"github.com/lxc/incus/v7/shared/osinfo"
	incusTLS "github.com/lxc/incus/v7/shared/tls"
	"github.com/vmware/govmomi/fault"
	"github.com/vmware/govmomi/find"
	"github.com/vmware/govmomi/object"
	"github.com/vmware/govmomi/property"
	"github.com/vmware/govmomi/vapi/rest"
	"github.com/vmware/govmomi/vapi/tags"
	"github.com/vmware/govmomi/view"
	"github.com/vmware/govmomi/vim25/mo"
	"github.com/vmware/govmomi/vim25/soap"
	"github.com/vmware/govmomi/vim25/types"
	"golang.org/x/sync/errgroup"

	internalAPI "github.com/FuturFusion/migration-manager/internal/api"
	"github.com/FuturFusion/migration-manager/internal/migratekit/vmware"
	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/properties"
	"github.com/FuturFusion/migration-manager/internal/ptr"
	"github.com/FuturFusion/migration-manager/internal/util"
	"github.com/FuturFusion/migration-manager/shared/api"
)

type InternalVMwareSource struct {
	InternalSource               `yaml:",inline"`
	InternalVMwareSourceSpecific `yaml:",inline"`
}

var _ Source = &InternalVMwareSource{}

var NewVMSource = func(s api.Source) (Source, error) {
	switch s.SourceType {
	case api.SOURCETYPE_VMWARE:
		return newInternalVMwareSourceFrom(s)
	default:
		return nil, fmt.Errorf("Unknown source type %q", s.SourceType)
	}
}

func newInternalVMwareSourceFrom(apiSource api.Source) (*InternalVMwareSource, error) {
	if apiSource.SourceType != api.SOURCETYPE_VMWARE {
		return nil, errors.New("Source is not of type VMware")
	}

	var connProperties api.VMwareProperties

	err := json.Unmarshal(apiSource.Properties, &connProperties)
	if err != nil {
		return nil, err
	}

	connProperties.SetDefaults()
	connProperties.TrustedServerCACertificates = append(connProperties.TrustedServerCACertificates, util.SystemCACertificates()...)

	return &InternalVMwareSource{
		InternalSource: InternalSource{
			Source:            apiSource,
			connectionTimeout: connProperties.ConnectionTimeout.Duration,
		},
		InternalVMwareSourceSpecific: InternalVMwareSourceSpecific{
			VMwareProperties: connProperties,
		},
	}, nil
}

func (s *InternalVMwareSource) Connect(ctx context.Context) error {
	if s.isConnected {
		return fmt.Errorf("Already connected to endpoint %q", s.Endpoint)
	}

	endpointURL, err := soap.ParseURL(s.Endpoint)
	if err != nil {
		return err
	}

	if endpointURL == nil {
		return fmt.Errorf("invalid endpoint: %s", s.Endpoint)
	}

	endpointURL.User = url.UserPassword(s.Username, s.Password)

	var serverCert *x509.Certificate

	if len(s.ServerCertificate) > 0 {
		serverCert, err = x509.ParseCertificate(s.ServerCertificate)
		if err != nil {
			return err
		}
	}

	// Unset TLS server certificate if configured but doesn't match the provided trusted fingerprint.
	if serverCert != nil && incusTLS.CertFingerprint(serverCert) != strings.ToLower(strings.ReplaceAll(s.TrustedServerCertificateFingerprint, ":", "")) {
		serverCert = nil
	}

	tlsConfig, err := util.TLSClientConfig(serverCert, s.TrustedServerCACertificates)
	if err != nil {
		return err
	}

	s.govmomiClient, err = soapWithKeepalive(ctx, endpointURL, tlsConfig)
	if err != nil {
		return err
	}

	thumbprint, err := vmware.GetEndpointThumbprint(ctx, endpointURL)
	if err != nil {
		// The login above succeeded, but the source is not connected, so Disconnect would not log out.
		logoutCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), min(s.Timeout(), 10*time.Second))
		logoutErr := s.govmomiClient.Logout(logoutCtx)
		cancel()
		if logoutErr != nil {
			slog.Warn("Failed to log out after a failed connection", slog.String("source", s.Name), slog.Any("error", logoutErr))
		}

		s.govmomiClient = nil
		return err
	}

	s.setVDDKConfig(endpointURL, thumbprint)

	s.version = s.govmomiClient.ServiceContent.About.Version
	s.isESXI = s.govmomiClient.ServiceContent.About.ApiType == "HostAgent"

	s.isConnected = true
	return nil
}

func (s *InternalVMwareSource) DoBasicConnectivityCheck() (api.ExternalConnectivityStatus, *x509.Certificate) {
	status, cert := util.DoBasicConnectivityCheck(s.Endpoint, s.TrustedServerCertificateFingerprint, s.TrustedServerCACertificates)

	// A certificate that the trusted fingerprint approved (status OK) replaces an older one, so that the Connect of this
	// check uses it; any other presented certificate is only recorded when none is set.
	if cert != nil && (s.ServerCertificate == nil || status == api.EXTERNALCONNECTIVITYSTATUS_OK) {
		s.ServerCertificate = cert.Raw
	}

	return status, cert
}

func (s *InternalVMwareSource) Disconnect(ctx context.Context) error {
	if !s.isConnected {
		return fmt.Errorf("Not connected to endpoint %q", s.Endpoint)
	}

	// The source is disconnected also when the logout fails: the keepalive has stopped before the logout request.
	err := s.govmomiClient.Logout(ctx)
	s.govmomiClient = nil
	s.unsetVDDKConfig()
	s.isConnected = false
	return err
}

// Close logs out of a connected source. The connection test of the source service calls it after Connect.
func (s *InternalVMwareSource) Close() {
	if !s.isConnected {
		return
	}

	ctx, cancel := s.logoutContext(context.Background())
	defer cancel()

	err := s.Disconnect(ctx)
	if err != nil {
		slog.Warn("Failed to log out after the connection test", slog.String("source", s.Name), slog.Any("error", err))
	}
}

// logoutContext returns a context for a logout or a release that is not cancelled with ctx and ends after at most
// 10 seconds.
func (s *InternalVMwareSource) logoutContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), min(s.Timeout(), 10*time.Second))
}

func (s *InternalVMwareSource) WithAdditionalRootCertificate(rootCert *x509.Certificate) {
	s.ServerCertificate = rootCert.Raw
}

func (s *InternalVMwareSource) GetNSXManagerIP(ctx context.Context) (string, error) {
	if s.isESXI {
		return "", nil
	}

	collector := property.DefaultCollector(s.govmomiClient.Client)
	var out mo.ExtensionManager
	err := collector.RetrieveOne(ctx, *s.govmomiClient.ServiceContent.ExtensionManager, nil, &out)
	if err != nil {
		return "", fmt.Errorf("Failed to retrieve NSX manager details: %w", err)
	}

	var managerIP string
	for _, extension := range out.ExtensionList {
		if extension.Key == "com.vmware.nsx.management.nsxt" {
			for _, server := range extension.Server {
				if server.Type == "VIP" {
					continue
				}

				managerIP = server.Url
				break
			}
		}
	}

	return managerIP, nil
}

func IsVMwareNotFoundErr(err error) bool {
	var notFoundErr *find.NotFoundError
	return err != nil && (errors.Is(err, errVMNotFound) || errors.As(err, &notFoundErr))
}

var (
	// errVMNotFound marks an instance UUID that no VM of the source has.
	errVMNotFound = errors.New("No VM found")

	// errVMAmbiguous marks an instance UUID that more than one VM of the source has.
	errVMAmbiguous = errors.New("More than one VM found")
)

// resolveVMByInstanceUUID returns the one VM of the source with the instance UUID. It never selects a VM by name or
// inventory path, and it refuses when no VM or more than one VM has the UUID.
func (s *InternalVMwareSource) resolveVMByInstanceUUID(ctx context.Context, id uuid.UUID) (*object.VirtualMachine, error) {
	refs, err := object.NewSearchIndex(s.govmomiClient.Client).FindAllByUuid(ctx, nil, id.String(), true, ptr.To(true))
	if err != nil {
		return nil, fmt.Errorf("Failed to find VM with instance UUID %q on source %q: %w", id, s.Name, err)
	}

	switch len(refs) {
	case 0:
		return nil, fmt.Errorf("%w with instance UUID %q on source %q", errVMNotFound, id, s.Name)
	case 1:
	default:
		return nil, fmt.Errorf("%w with instance UUID %q on source %q (%d matches); refusing to act on any of them", errVMAmbiguous, id, s.Name, len(refs))
	}

	vm, ok := refs[0].(*object.VirtualMachine)
	if !ok {
		return nil, fmt.Errorf("Object with instance UUID %q on source %q is not a virtual machine", id, s.Name)
	}

	return vm, nil
}

// IncompleteInventoryError reports VMs that GetAllVMs listed but could not import.
// GetAllVMs returns it together with the instances, networks and warnings that it did import.
type IncompleteInventoryError struct {
	// SourceSpecificIDs holds the managed object references of the VMs that failed to import.
	SourceSpecificIDs map[string]struct{}
}

func (e *IncompleteInventoryError) Error() string {
	return fmt.Sprintf("Failed to import %d VMs from the source", len(e.SourceSpecificIDs))
}

// managedObject is a finder result with a managed object reference.
type managedObject interface {
	Reference() types.ManagedObjectReference
}

// uniqueRefs returns the items without repeated managed objects (same type and value), keeping the first occurrence
// and the order. It returns a new slice and never changes items.
func uniqueRefs[T managedObject](items []T) []T {
	seen := make(map[types.ManagedObjectReference]bool, len(items))
	unique := make([]T, 0, len(items))
	for _, item := range items {
		ref := item.Reference()
		key := types.ManagedObjectReference{Type: ref.Type, Value: ref.Value}
		if seen[key] {
			continue
		}

		seen[key] = true
		unique = append(unique, item)
	}

	return unique
}

func (s *InternalVMwareSource) GetAllVMs(ctx context.Context, sourceSpecificIDs ...string) (migration.Instances, migration.Networks, migration.Warnings, error) {
	log := slog.With(slog.String("source", s.Name))
	vms := migration.Instances{}

	warnings := migration.Warnings{}
	finder := find.NewFinder(s.govmomiClient.Client)
	paths := []string{"/..."}

	if len(s.Datacenters) > 0 {
		paths = s.Datacenters
	}

	vmRefs := []*object.VirtualMachine{}
	netRefs := []object.NetworkReference{}
	datastoreRefs := []*object.Datastore{}
	for _, p := range paths {
		var notFoundErr *find.NotFoundError
		log.Debug("Fetching VMs from source")
		pathVMs, err := finder.VirtualMachineList(ctx, p)
		if err != nil {
			if !errors.As(err, &notFoundErr) {
				return nil, nil, nil, err
			}

			// The finder gives the same error for an empty path and for a path that does not exist.
			scope := strings.TrimSuffix(p, "/...")
			if scope != "" {
				elems, err := finder.ManagedObjectList(ctx, scope)
				if err != nil {
					return nil, nil, nil, fmt.Errorf("Failed to look up configured path %q: %w", scope, err)
				}

				if len(elems) == 0 {
					return nil, nil, nil, fmt.Errorf("Configured path %q was not found on the source", scope)
				}
			}

			log.Warn("Registered source has no VMs in path", slog.String("path", p))
		}

		log.Debug("Fetching networks from source")
		pathNets, err := finder.NetworkList(ctx, p)
		if err != nil {
			if !errors.As(err, &notFoundErr) {
				return nil, nil, nil, err
			}

			log.Warn("Registered source has no networks in path", slog.String("path", p))
		}

		log.Debug("Fetching datastores from source")
		pathDatastores, err := finder.DatastoreList(ctx, p)
		if err != nil {
			if !errors.As(err, &notFoundErr) {
				return nil, nil, nil, err
			}

			log.Warn("Registered source has no datastores in path", slog.String("path", p))
		}

		vmRefs = append(vmRefs, pathVMs...)
		netRefs = append(netRefs, pathNets...)
		datastoreRefs = append(datastoreRefs, pathDatastores...)
	}

	// Overlapping configured paths list the same objects more than once. netRefs keeps every entry in finder order:
	// when different networks share an ID, a later entry decides the location, and the container view converts each
	// network object once anyway.
	vmRefs = uniqueRefs(vmRefs)
	datastoreRefs = uniqueRefs(datastoreRefs)

	if len(vmRefs) == 0 {
		log.Warn("No VMs were found on the source")
		return vms, migration.Networks{}, nil, nil
	}

	if len(datastoreRefs) == 0 || len(netRefs) == 0 {
		return nil, nil, nil, fmt.Errorf("Source inventory is incomplete: found %d VMs, but %d datastores and %d networks", len(vmRefs), len(datastoreRefs), len(uniqueRefs(netRefs)))
	}

	// Only the reference and the inventory path of each listed network: no vCenter call per network. The finder order
	// decides the location of an ID that several selected networks share.
	selected := make([]selectedNetwork, 0, len(netRefs))
	for _, n := range netRefs {
		selected = append(selected, selectedNetwork{ref: newNetworkRef(n.Reference()), location: n.GetInventoryPath()})
	}

	networks, networkLocationsByID, networkWarnings, err := s.getAllNetworks(ctx, selected)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("Failed to get all network data: %w", err)
	}

	warnings = append(warnings, networkWarnings...)

	var catMap map[string]string
	var tc *tags.Manager
	if !s.isESXI {
		c := rest.NewClient(s.govmomiClient.Client)
		log.Debug("Connecting to vCenter REST API")
		err := c.Login(ctx, url.UserPassword(s.Username, s.Password))
		if err != nil {
			return nil, nil, nil, fmt.Errorf("Failed to login to REST API: %w", err)
		}

		// The REST session is separate from the SOAP session, so a logout of the source does not end it.
		defer func() {
			logoutCtx, cancel := s.logoutContext(ctx)
			defer cancel()

			err := c.Logout(logoutCtx)
			if err != nil {
				log.Warn("Failed to log out of the REST API", slog.Any("error", err))
			}
		}()

		tc = tags.NewManager(c)
		log.Debug("Fetching vCenter categories")
		allCats, err := tc.GetCategories(ctx)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("No tag categories found: %w", err)
		}

		catMap = make(map[string]string, len(allCats))
		for _, cat := range allCats {
			catMap[cat.ID] = cat.Name
		}
	}

	grp := errgroup.Group{}
	grp.SetLimit(s.SyncLimit)

	// To protect concurrent appends to vms, warnings and failedIDs.
	var appendMutex sync.Mutex

	// The VMs that the source listed but that failed to import, for an unfiltered call.
	failedIDs := map[string]struct{}{}

	filter := map[string]bool{}
	for _, id := range sourceSpecificIDs {
		filter[id] = true
	}

	for _, vm := range vmRefs {
		// Filter VMs, if a filter is supplied.
		if len(sourceSpecificIDs) > 0 && !filter[vm.Reference().String()] {
			continue
		}

		grp.Go(func() error {
			inst, warningType, err := s.getVM(ctx, vm, tc, networkLocationsByID, catMap)

			appendMutex.Lock()
			defer appendMutex.Unlock()

			if err != nil {
				if errors.Is(err, context.DeadlineExceeded) {
					if ctx.Err() != nil {
						err = fmt.Errorf("Source connection timeout (%s) exceeded: %w", s.Timeout(), err)
					} else {
						err = fmt.Errorf("Import timeout (%s) exceeded: %w", s.SyncTimeout, err)
					}
				}

				// Only return an error if we got no warning hint.
				if warningType == "" {
					return err
				}

				warnings = append(warnings, migration.NewSyncWarning(warningType, s.Name, err.Error()))
				if len(sourceSpecificIDs) == 0 && warningType == api.InstanceImportFailed {
					failedIDs[vm.Reference().String()] = struct{}{}
				}
			}

			if inst != nil {
				vms = append(vms, *inst)
			}

			return nil
		})
	}

	err = grp.Wait()
	if err != nil {
		return nil, nil, warnings, err
	}

	// When the source context ends, the remaining VMs fail one by one, so the result is not a complete inventory.
	if ctx.Err() != nil {
		return nil, nil, warnings, fmt.Errorf("Failed to import all VMs before the source context ended: %w", ctx.Err())
	}

	if len(failedIDs) > 0 {
		return vms, networks, warnings, &IncompleteInventoryError{SourceSpecificIDs: failedIDs}
	}

	return vms, networks, warnings, nil
}

func (s *InternalVMwareSource) getVM(ctx context.Context, vm *object.VirtualMachine, tc *tags.Manager, networkLocationsByID map[string]string, catMap map[string]string) (*migration.Instance, api.WarningType, error) {
	ctx, cancel := context.WithTimeout(ctx, s.SyncTimeout.Duration)
	defer cancel()

	log := slog.With(slog.String("location", vm.InventoryPath), slog.String("source", s.Name), slog.String("method", "getVM"))
	// Ignore any vCLS instances.
	if strings.HasPrefix(vm.Name(), "vCLS-") {
		log.Info("Ignoring vCLS tagged VM")
		return nil, api.InstanceIgnored, fmt.Errorf("Not importing vCLS tagged VM %q", vm.InventoryPath)
	}

	var vmProperties mo.VirtualMachine
	log.Debug("Importing VM")
	err := vm.Properties(ctx, vm.Reference(), []string{}, &vmProperties)
	if err != nil {
		return nil, api.InstanceImportFailed, fmt.Errorf("Failed to fetch VMware properties for VM %q: %w", vm.InventoryPath, err)
	}

	// A listed VM without configuration cannot be imported.
	if vmProperties.Config == nil {
		return nil, api.InstanceImportFailed, fmt.Errorf("Not importing VM with empty source config %q", vm.InventoryPath)
	}

	// Skip VM templates.
	if vmProperties.Config.Template {
		return nil, api.InstanceIgnored, fmt.Errorf("Not importing VM tagged as a template %q", vm.InventoryPath)
	}

	vmProps, err := s.getVMProperties(vm, vmProperties, networkLocationsByID)
	if err != nil {
		// Dump the VM properties to the cache dir on errors.
		fileName := filepath.Join(util.CachePath(), strings.ReplaceAll(vm.InventoryPath, "/", "_"))
		_ = writeVMPropertyDump(fileName, vmProperties)

		log.Error("Failed to record vm properties", slog.Any("error", err))

		return nil, api.InstanceImportFailed, fmt.Errorf("Failed to record properties for VM %q: %w", vm.InventoryPath, err)
	}

	if vmProps.Description == "VMware vCenter Server Appliance" {
		log.Info("Ignoring vCenter Server tagged VM")
		return nil, api.InstanceIgnored, fmt.Errorf("Not importing VM tagged as vCenter appliance %q", vm.InventoryPath)
	}

	if !s.isESXI {
		log.Debug("Fetching vCenter tags")
		vmTags, err := tc.GetAttachedTags(ctx, vm.Reference())
		if err != nil {
			return nil, api.InstanceImportFailed, fmt.Errorf("Failed to import tags for VM %q: %w", vm.InventoryPath, err)
		}

		for _, tag := range vmTags {
			if tag.Name == "" {
				continue
			}

			vmProps.Tags = append(vmProps.Tags, api.InstancePropertiesTag{Category: catMap[tag.CategoryID], Tag: tag.Name})
		}

		// vCenter doesn't guarantee a tag order, so sort them to keep syncs and target config keys stable.
		slices.SortFunc(vmProps.Tags, func(a api.InstancePropertiesTag, b api.InstancePropertiesTag) int {
			return cmp.Or(cmp.Compare(a.Category, b.Category), cmp.Compare(a.Tag, b.Tag))
		})

		// Guarding against VMs with no resource pool.
		if vmProperties.ResourcePool != nil {
			// VMware returns an error if the VM happens to not have resource pools, so we only return early if there was a context deadline error.
			log.Debug("Fetching VM resource pool name")

			var pool mo.ResourcePool
			err = property.DefaultCollector(s.govmomiClient.Client).RetrieveOne(ctx, *vmProperties.ResourcePool, []string{"name"}, &pool)
			if err != nil {
				log.Error("Failed determine resource pool name for VM", slog.Any("error", err))
				if errors.Is(err, context.DeadlineExceeded) {
					return nil, api.InstanceImportFailed, fmt.Errorf("Failed to fetch resource pool names for VM %q: %w", vm.InventoryPath, err)
				}
			} else {
				resourcePoolKey := fmt.Sprintf("%s.resource_pool", s.SourceType)
				vmProps.Config[resourcePoolKey] = pool.Name
			}
		}
	}

	vmProps.SourceSpecificID = vm.Reference().String()
	inst := migration.Instance{
		UUID:                 vmProps.UUID,
		Source:               s.Name,
		SourceType:           s.SourceType,
		LastUpdateFromSource: time.Now().UTC(),
		Properties:           *vmProps,
	}

	if inst.GetOSType(false) == api.OSTYPE_WINDOWS {
		osVer := inst.Properties.OSDescription
		if osVer == "" {
			osVer = inst.Properties.OSTemplate
		}

		_, err := osinfo.ToWindowsVersion(osVer)
		if err != nil {
			return nil, api.InstanceImportFailed, fmt.Errorf("Failed to determine OS distribution version %q for Windows VM %q: %w", inst.Properties.OSDescription, inst.Properties.Location, err)
		}
	}

	err = inst.DisabledReason(api.InstanceRestrictionOverride{})
	if err != nil {
		// Return the instance as this should not be a fatal error.
		return &inst, api.InstanceCannotMigrate, fmt.Errorf("%q: %w", inst.Properties.Location, err)
	}

	return &inst, "", nil
}

// networkRef is the identity of a network managed object in one vCenter: its type and value.
type networkRef struct {
	typ   string
	value string
}

func newNetworkRef(ref types.ManagedObjectReference) networkRef {
	return networkRef{typ: ref.Type, value: ref.Value}
}

// selectedNetwork is a network that the configured paths list, with its inventory path.
type selectedNetwork struct {
	ref      networkRef
	location string
}

func (s *InternalVMwareSource) getAllNetworks(ctx context.Context, selected []selectedNetwork) (migration.Networks, map[string]string, migration.Warnings, error) {
	log := slog.With(slog.String("source", s.Name))

	if len(selected) == 0 {
		log.Warn("No networks were imported from the source")

		return migration.Networks{}, map[string]string{}, nil, nil
	}

	v := view.NewManager(s.govmomiClient.Client)
	objType := []string{"Network"}
	log.Debug("Fetching network managed objects")
	c, err := v.CreateContainerView(ctx, s.govmomiClient.ServiceContent.RootFolder, objType, true)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("Failed to create container view for %s: %w", s.Name, err)
	}

	defer func() {
		destroyCtx, cancel := s.logoutContext(ctx)
		defer cancel()

		err := c.Destroy(destroyCtx)
		if err != nil {
			log.Warn("Failed to destroy the network container view", slog.Any("error", err))
		}
	}()

	var results []any
	log.Debug("Retrieving additional network data")
	err = c.Retrieve(ctx, objType, nil, &results)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("Failed to retrieve networks from %q: %w", s.Name, err)
	}

	return s.networksFromView(results, selected)
}

// networksFromView converts the objects of the root network view and returns the networks, the location of each
// network ID (as VM NIC backings use it) and the warnings. Pass 1 reads the ID of every selected object, pass 2 gives
// each ID the location of the LAST selected network with that ID in finder order, so every record and NIC with that
// ID gets the same location, and pass 3 converts the selected objects.
func (s *InternalVMwareSource) networksFromView(results []any, selected []selectedNetwork) (migration.Networks, map[string]string, migration.Warnings, error) {
	networkRefs := make(map[networkRef]bool, len(selected))
	for _, sel := range selected {
		networkRefs[sel.ref] = true
	}

	idByRef := make(map[networkRef]string, len(selected))
	for _, obj := range results {
		ref, ok := networkObjectRef(obj)
		if !ok || !networkRefs[ref] {
			continue
		}

		id, err := networkObjectID(obj)
		if err != nil {
			return nil, nil, nil, err
		}

		idByRef[ref] = id
	}

	networkLocationsByID := make(map[string]string, len(idByRef))
	for _, sel := range selected {
		id, ok := idByRef[sel.ref]
		if !ok {
			continue
		}

		networkLocationsByID[id] = sel.location
	}

	networksInUse := migration.Networks{}
	networkWarnings := migration.Warnings{}
	for _, obj := range results {
		network, warning, err := s.vcenterNetwork(obj, networkLocationsByID, networkRefs)
		if err != nil {
			return nil, nil, nil, err
		}

		if warning != nil {
			networkWarnings = append(networkWarnings, *warning)
		}

		if network != nil {
			networksInUse = append(networksInUse, *network)
		}
	}

	return networksInUse, networkLocationsByID, networkWarnings, nil
}

// networkObjectRef returns the reference of a network object of the view; ok is false for any other object.
func networkObjectRef(obj any) (networkRef, bool) {
	switch t := obj.(type) {
	case mo.Network:
		return newNetworkRef(t.Self), true
	case mo.DistributedVirtualPortgroup:
		return newNetworkRef(t.Self), true
	case mo.OpaqueNetwork:
		return newNetworkRef(t.Self), true
	default:
		return networkRef{}, false
	}
}

// networkObjectID returns the ID that VM NIC backings use for a network object of the view, with spaces replaced as in
// the NIC properties. An opaque network without a valid summary is an error.
func networkObjectID(obj any) (string, error) {
	var id string
	switch t := obj.(type) {
	case mo.Network:
		id = t.Summary.GetNetworkSummary().Network.Value
	case mo.DistributedVirtualPortgroup:
		id = t.Key
	case mo.OpaqueNetwork:
		summary, ok := t.Summary.(*types.OpaqueNetworkSummary)
		if !ok || summary == nil {
			return "", fmt.Errorf("Opaque network %q has an unexpected summary type %T", t.Name, t.Summary)
		}

		id = summary.OpaqueNetworkId
	}

	return strings.ReplaceAll(id, " ", "_"), nil
}

// vcenterNetwork converts one object of the root network view. Check its reference before reading other fields
// so malformed data outside the configured paths cannot fail the inventory. Keep a network with a malformed
// optional NSX value and warn about the omitted property. Omitting the network itself can cause the sync to
// delete its stored record.
func (s *InternalVMwareSource) vcenterNetwork(obj any, networkLocationsByID map[string]string, networkRefs map[networkRef]bool) (*migration.Network, *migration.Warning, error) {
	ref, ok := networkObjectRef(obj)
	if !ok || !networkRefs[ref] {
		return nil, nil, nil
	}

	id, err := networkObjectID(obj)
	if err != nil {
		return nil, nil, err
	}

	var netType api.NetworkType
	var props internalAPI.VCenterNetworkProperties
	var missing, reason string

	switch t := obj.(type) {
	case mo.Network:
		netType = api.NETWORKTYPE_VMWARE_STANDARD
	case mo.DistributedVirtualPortgroup:
		netType = api.NETWORKTYPE_VMWARE_DISTRIBUTED
		vmwareDVS, ok := t.Config.DefaultPortConfig.(*types.VMwareDVSPortSetting)
		if ok {
			switch t := vmwareDVS.Vlan.(type) {
			case *types.VmwareDistributedVirtualSwitchTrunkVlanSpec:
				ranges := []string{}
				for _, v := range t.VlanId {
					ranges = append(ranges, fmt.Sprintf("%d-%d", v.Start, v.End))
				}

				if len(ranges) > 0 {
					props.VlanRanges = ranges
				}

			case *types.VmwareDistributedVirtualSwitchVlanIdSpec:
				props.VlanID = int(t.VlanId)
			}
		}

		if t.Config.BackingType == "nsx" {
			netType = api.NETWORKTYPE_VMWARE_DISTRIBUTED_NSX
			props.SegmentPath = t.Config.SegmentId

			// An empty transport zone UUID is an absent value.
			if t.Config.TransportZoneUuid != "" {
				zone, err := uuid.Parse(t.Config.TransportZoneUuid)
				if err != nil {
					missing = "NSX transport zone"
					reason = fmt.Sprintf("the transport zone UUID %q is not valid", t.Config.TransportZoneUuid)
				} else {
					props.TransportZoneUUID = zone
				}
			}
		}

	case mo.OpaqueNetwork:
		segmentPath, _, err := extraConfigString(t.ExtraConfig, "com.vmware.opaquenetwork.segment.path")
		if err != nil {
			missing = "NSX segment path"
			reason = err.Error()
		} else {
			props.SegmentPath = segmentPath
		}

		netType = api.NETWORKTYPE_VMWARE_NSX
	}

	location := networkLocationsByID[id]
	if location == "" {
		return nil, nil, nil
	}

	b, err := json.Marshal(props)
	if err != nil {
		return nil, nil, err
	}

	network := &migration.Network{
		SourceSpecificID: id,
		Type:             netType,
		Location:         location,
		Source:           s.Name,
		Properties:       b,
	}

	if missing == "" {
		return network, nil, nil
	}

	warning := migration.NewSyncWarning(api.NetworkImportFailed, s.Name, fmt.Sprintf("Network %q was kept without its %s: %s", location, missing, reason))

	return network, &warning, nil
}

func (s *InternalVMwareSource) Dump(ctx context.Context) error {
	log := slog.With(slog.String("source", s.Name))

	dumpDir := util.CachePath(s.Name + "_dump")
	err := os.RemoveAll(dumpDir)
	if err != nil {
		return err
	}

	err = os.MkdirAll(dumpDir, 0o700)
	if err != nil {
		return err
	}

	finder := find.NewFinder(s.govmomiClient.Client)
	paths := []string{"/..."}

	if len(s.Datacenters) > 0 {
		paths = s.Datacenters
	}

	vmRefs := []*object.VirtualMachine{}
	for _, p := range paths {
		var notFoundErr *find.NotFoundError
		log.Debug("Fetching VMs from source")
		pathVMs, err := finder.VirtualMachineList(ctx, p)
		if err != nil {
			if !errors.As(err, &notFoundErr) {
				return err
			}

			log.Warn("Registered source has no VMs in path", slog.String("path", p))
		}

		vmRefs = append(vmRefs, pathVMs...)
	}

	vmRefs = uniqueRefs(vmRefs)
	if len(vmRefs) == 0 {
		return fmt.Errorf("No VMs found on the source")
	}

	for _, vm := range vmRefs {
		log := slog.With(slog.String("location", vm.InventoryPath), slog.String("source", s.Name))
		// Ignore any vCLS instances.
		if strings.HasPrefix(vm.Name(), "vCLS-") {
			log.Info("Ignoring vCLS tagged VM")
			continue
		}

		ctx, cancel := context.WithTimeout(ctx, s.SyncTimeout.Duration)
		var vmProperties mo.VirtualMachine
		err := vm.Properties(ctx, vm.Reference(), []string{}, &vmProperties)
		cancel()
		if err != nil {
			return fmt.Errorf("Failed to fetch VMware properties for VM %q: %w", vm.InventoryPath, err)
		}

		// If a VM has no configuration, then it's just a stub, so skip it.
		if vmProperties.Config == nil {
			log.Info("Skipping VM with no configuration")
			continue
		}

		// Skip VM templates.
		if vmProperties.Config.Template {
			log.Info("Skipping VM template")
			continue
		}

		fileName := filepath.Join(dumpDir, strings.ReplaceAll(vm.InventoryPath, "/", "_"))
		err = writeVMPropertyDump(fileName, vmProperties)
		if err != nil {
			log.Error("Failed to write VM properties", slog.Any("error", err))
			continue
		}
	}

	return nil
}

type RawVMwareVM = mo.VirtualMachine

// DumpVM returns the raw VMware properties for a single VM, identified by its UUID.
func (s *InternalVMwareSource) DumpVM(ctx context.Context, id uuid.UUID) (vm RawVMwareVM, err error) {
	log := slog.With(slog.String("source", s.Name), slog.String("uuid", id.String()))

	vmObj, err := s.resolveVMByInstanceUUID(ctx, id)
	if err != nil {
		return vm, err
	}

	ctx, cancel := context.WithTimeout(ctx, s.SyncTimeout.Duration)
	defer cancel()

	err = vmObj.Properties(ctx, vmObj.Reference(), []string{}, &vm)
	if err != nil {
		return vm, fmt.Errorf("Failed to fetch VMware properties for VM %q: %w", id, err)
	}

	log.Debug("Dumped VM properties")

	return vm, nil
}

// EnableBackgroundImport powers off the VM, deletes all snapshots, then turns on change tracking and powers back on the VM, if it was initially powered on.
func (s *InternalVMwareSource) EnableBackgroundImport(ctx context.Context, instUUID uuid.UUID) (retErr error) {
	log := slog.With(slog.String("method", "EnableBackgroundImport"), slog.String("uuid", instUUID.String()))

	vm, err := s.resolveVMByInstanceUUID(ctx, instUUID)
	if err != nil {
		return err
	}

	var props mo.VirtualMachine
	err = vm.Properties(ctx, vm.Reference(), []string{}, &props)
	if err != nil {
		return fmt.Errorf("Failed to fetch VMware properties for VM %q: %w", instUUID, err)
	}

	if props.Config == nil || props.Config.Template {
		log.Debug("Skipping template")
		return nil
	}

	// Compile keys for every supported disk on every controller.
	controllerKeys, err := changeTrackingKeys(props.Config.Hardware.Device)
	if err != nil {
		return fmt.Errorf("Cannot enable background import for VM %q: %w", instUUID, err)
	}

	if len(controllerKeys) == 0 {
		log.Info("Unable to determine if any disks are eligible for change tracking")
		return nil
	}

	// Restore the original power state on every exit after the power-off, also when the caller's context ends.
	state := props.Summary.Runtime.PowerState
	switch state {
	case types.VirtualMachinePowerStatePoweredOn:
		defer func() {
			powerCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Minute)
			defer cancel()

			log.Debug("Powering on VM")
			err := s.powerOnVM(powerCtx, vm)
			if err != nil {
				retErr = errors.Join(retErr, fmt.Errorf("Failed to power on VM %q again: %w", instUUID, err))
			}
		}()

	case types.VirtualMachinePowerStatePoweredOff:
		// Leave the VM powered off.
	default:
		return fmt.Errorf("Cannot enable background import for VM %q in power state %q", instUUID, state)
	}

	log.Debug("Powering Off VM")
	err = s.powerOffVM(ctx, vm)
	if err != nil {
		return fmt.Errorf("Failed to power off VM %q: %w", instUUID, err)
	}

	log.Debug("Removing all existing snapshots")
	t, err := vm.RemoveAllSnapshot(ctx, ptr.To(true))
	if err != nil {
		return fmt.Errorf("Failed to remove all existing snapshots for VM %q: %w", instUUID, err)
	}

	err = t.Wait(ctx)
	if err != nil {
		return fmt.Errorf("Failed to wait for snapshot removal task for VM %q: %w", instUUID, err)
	}

	// Reset only the keys that are enabled again below, so that disks this function does not handle keep their setting.
	controllerKeys = append(controllerKeys, "ctkEnabled")
	newCfg := []types.BaseOptionValue{}
	for _, cfg := range props.Config.ExtraConfig {
		if slices.Contains(controllerKeys, cfg.GetOptionValue().Key) {
			log.Debug("Disabling existing key", slog.String("key", cfg.GetOptionValue().Key))
			newCfg = append(newCfg, &types.OptionValue{Key: cfg.GetOptionValue().Key, Value: "FALSE"})
		}
	}

	// Apply the disabled config on its own in case VMware does anything special internally to disable &re-enable ctk.
	if len(newCfg) > 0 {
		task, err := vm.Reconfigure(ctx, types.VirtualMachineConfigSpec{ExtraConfig: newCfg})
		if err != nil {
			return err
		}

		err = task.Wait(ctx)
		if err != nil {
			return err
		}
	}

	newCfg = []types.BaseOptionValue{}
	for _, c := range controllerKeys {
		log.Debug("Applying new key", slog.String("key", c))
		newCfg = append(newCfg, &types.OptionValue{Key: c, Value: "TRUE"})
	}

	task, err := vm.Reconfigure(ctx, types.VirtualMachineConfigSpec{ExtraConfig: newCfg})
	if err != nil {
		return err
	}

	err = task.Wait(ctx)
	if err != nil {
		return err
	}

	// VMware can ignore an extra config value without an error, so check that every key is now enabled.
	var updated mo.VirtualMachine
	err = vm.Properties(ctx, vm.Reference(), []string{"config.extraConfig"}, &updated)
	if err != nil {
		return fmt.Errorf("Failed to read the change tracking keys of VM %q: %w", instUUID, err)
	}

	values := map[string]string{}
	if updated.Config != nil {
		for _, cfg := range updated.Config.ExtraConfig {
			value, ok := cfg.GetOptionValue().Value.(string)
			if ok {
				values[cfg.GetOptionValue().Key] = value
			}
		}
	}

	for _, key := range controllerKeys {
		if !strings.EqualFold(values[key], "TRUE") {
			return fmt.Errorf("Change tracking key %q of VM %q is not enabled after the update", key, instUUID)
		}
	}

	return nil
}

// changeTrackingKeys returns the change tracking key of every disk that can be migrated, for example "scsi0:0.ctkEnabled".
// It refuses a supported disk whose controller or unit number it cannot determine.
func changeTrackingKeys(devices []types.BaseVirtualDevice) ([]string, error) {
	controllers := map[int32]types.BaseVirtualDevice{}
	for _, dev := range devices {
		_, ok := dev.(types.BaseVirtualController)
		if ok {
			controllers[dev.GetVirtualDevice().Key] = dev
		}
	}

	keys := []string{}
	for _, dev := range devices {
		disk, ok := dev.(*types.VirtualDisk)
		if !ok {
			continue
		}

		diskName, _, err := vmware.IsSupportedDisk(disk)
		if err != nil {
			slog.Info("Skipping unsupported disk", slog.String("disk", diskName), slog.Any("error", err))
			continue
		}

		if disk.UnitNumber == nil {
			return nil, fmt.Errorf("Disk %q has no unit number", diskName)
		}

		ctl, ok := controllers[disk.ControllerKey]
		if !ok {
			return nil, fmt.Errorf("Controller %d of disk %q was not found", disk.ControllerKey, diskName)
		}

		var prefix string
		switch ctl.(type) {
		case types.BaseVirtualSCSIController:
			prefix = "scsi"
		case types.BaseVirtualSATAController:
			prefix = "sata"
		case *types.VirtualNVMEController:
			prefix = "nvme"
		case *types.VirtualIDEController:
			prefix = "ide"
		default:
			return nil, fmt.Errorf("Disk %q is on an unsupported controller type %T", diskName, ctl)
		}

		bus := ctl.(types.BaseVirtualController).GetVirtualController().BusNumber
		keys = append(keys, fmt.Sprintf("%s%d:%d.ctkEnabled", prefix, bus, *disk.UnitNumber))
	}

	return keys, nil
}

// GetBackgroundImport returns the background import support property of an instance by its UUID.
func (s *InternalVMwareSource) GetBackgroundImport(ctx context.Context, instUUID uuid.UUID) (bool, error) {
	vmObj, err := s.resolveVMByInstanceUUID(ctx, instUUID)
	if err != nil {
		return false, err
	}

	props, err := properties.Definitions(s.SourceType, s.version)
	if err != nil {
		return false, err
	}

	info, err := props.Get(properties.InstanceBackgroundImport)
	if err != nil {
		return false, err
	}

	var vm mo.VirtualMachine
	err = vmObj.Properties(ctx, vmObj.Reference(), []string{info.Key}, &vm)
	if err != nil {
		return false, err
	}

	return *vm.Config.ChangeTrackingEnabled, nil
}

// VerifyBackgroundImport checks each supported disk for each VM for a corresponding ctk file for each VM that reports to support background import.
// Returns the updated instance objects.
func (s *InternalVMwareSource) VerifyBackgroundImport(ctx context.Context, instances migration.Instances) (migration.Instances, error) {
	log := slog.With(slog.String("source", s.Name))
	log.Info("Verifying background import support")

	ctx, cancel := context.WithTimeout(ctx, s.Timeout())
	defer cancel()

	// Prepare the disks and instances that we care about so we don't query vCenter unecessarily.
	candidateInsts := map[uuid.UUID]map[string]struct{}{}
	for _, inst := range instances {
		if inst.Properties.BackgroundImport {
			candidateDisks := map[string]struct{}{}
			for _, disk := range inst.Properties.Disks {
				if disk.Supported && !disk.BackgroundImportVerified {
					candidateDisks[disk.Name] = struct{}{}
				}
			}

			if len(candidateDisks) > 0 {
				candidateInsts[inst.UUID] = candidateDisks
			}
		}
	}

	if len(candidateInsts) == 0 {
		return nil, nil
	}

	updatedInstances := migration.Instances{}
	for _, inst := range instances {
		candidateDisks, ok := candidateInsts[inst.UUID]
		if !ok {
			continue
		}

		// When the overall time limit ends, the remaining VMs are checked next time.
		if ctx.Err() != nil {
			break
		}

		log := log.With(slog.String("location", inst.Properties.Location))

		// Only the datastores of the VM itself: datastore names are unique per datacenter, but not across datacenters.
		lookupCtx, lookupCancel := context.WithTimeout(ctx, s.SyncTimeout.Duration)
		datastores, err := s.vmDatastores(lookupCtx, inst.UUID)
		lookupCancel()
		if err != nil {
			log.Warn("Failed to find the datastores of the VM, background import support stays unverified", slog.Any("error", err))
			continue
		}

		// Set the flags on a copy: the caller's instance must not change unless the outcome for the VM is final.
		disks := slices.Clone(inst.Properties.Disks)
		final := true
		for i, disk := range disks {
			_, ok := candidateDisks[disk.Name]
			if !ok {
				continue
			}

			var dsPath object.DatastorePath
			diskPath, isVMDK := "", false
			if dsPath.FromString(disk.Name) {
				diskPath, isVMDK = strings.CutSuffix(dsPath.Path, ".vmdk")
			}

			datastore, found := datastores[dsPath.Datastore]
			if !isVMDK || !found {
				log.Warn("Failed to find datastore for disk, background import support stays unverified", slog.String("disk", disk.Name))
				final = false
				break
			}

			ctkFile := diskPath + "-ctk.vmdk"
			log.Debug("Fetching datastore file", slog.String("disk", disk.Name), slog.String("file", ctkFile))

			// Use the per VM sync timeout as checking the datastore is an expensive call.
			statCtx, statCancel := context.WithTimeout(ctx, s.SyncTimeout.Duration)
			_, err := datastore.Stat(statCtx, ctkFile)
			statCancel()
			if err != nil {
				// Only a search that found no ctk file proves that the disk has no change tracking.
				var missing object.DatastoreNoSuchFileError
				if errors.As(err, &missing) {
					log.Warn("Disk has no ctk file, background import is not supported", slog.String("disk", disk.Name), slog.String("datastore", datastore.InventoryPath), slog.String("file", ctkFile))
					inst.Properties.BackgroundImport = false
				} else {
					log.Warn("Failed to check the ctk file, background import support stays unverified", slog.String("disk", disk.Name), slog.String("datastore", datastore.InventoryPath), slog.String("file", ctkFile), slog.Any("error", err))
					final = false
				}

				break
			}

			disks[i].BackgroundImportVerified = true
		}

		if !final {
			continue
		}

		inst.Properties.Disks = disks
		updatedInstances = append(updatedInstances, inst)
	}

	err := ctx.Err()
	if errors.Is(err, context.Canceled) {
		return nil, err
	}

	if err != nil {
		log.Warn("Background import verification is incomplete, the remaining VMs are checked next time", slog.Any("error", err))
	}

	return updatedInstances, nil
}

// vmDatastores returns the datastores that the VM with the given instance UUID uses, by name.
func (s *InternalVMwareSource) vmDatastores(ctx context.Context, instUUID uuid.UUID) (map[string]*object.Datastore, error) {
	vm, err := s.resolveVMByInstanceUUID(ctx, instUUID)
	if err != nil {
		return nil, err
	}

	var props mo.VirtualMachine
	err = vm.Properties(ctx, vm.Reference(), []string{"datastore"}, &props)
	if err != nil {
		return nil, err
	}

	stores := []mo.Datastore{}
	if len(props.Datastore) > 0 {
		err = property.DefaultCollector(s.govmomiClient.Client).Retrieve(ctx, props.Datastore, []string{"name"}, &stores)
		if err != nil {
			return nil, err
		}
	}

	datastores := make(map[string]*object.Datastore, len(stores))
	for _, store := range stores {
		datastore := object.NewDatastore(s.govmomiClient.Client, store.Reference())

		// Name and Path of the datastore use its inventory path, so a relative file path gets the "[name]" prefix.
		datastore.InventoryPath = store.Name
		datastores[store.Name] = datastore
	}

	return datastores, nil
}

func (s *InternalVMwareSource) DeleteVMSnapshot(ctx context.Context, instUUID uuid.UUID, snapshotName string) error {
	vm, err := s.resolveVMByInstanceUUID(ctx, instUUID)
	if err != nil {
		return err
	}

	return vmware.RemoveSnapshots(ctx, vm, snapshotName)
}

// GetVMHosts returns the managed object ID of the ESXi host of each given VM, keyed by the source specific ID of the VM.
// It reads the hosts of all VMs with one property request. If a VM no longer exists, that request fails as a whole, and
// the VMs are read one by one instead.
func (s *InternalVMwareSource) GetVMHosts(ctx context.Context, sourceSpecificIDs []string) (map[string]string, error) {
	idsByValue := make(map[string]string, len(sourceSpecificIDs))
	refs := make([]types.ManagedObjectReference, 0, len(sourceSpecificIDs))
	for _, id := range sourceSpecificIDs {
		var ref types.ManagedObjectReference
		if !ref.FromString(id) || ref.Type != "VirtualMachine" || ref.Value == "" {
			continue
		}

		_, ok := idsByValue[ref.Value]
		if ok {
			continue
		}

		idsByValue[ref.Value] = id
		refs = append(refs, ref)
	}

	hosts := make(map[string]string, len(refs))
	if len(refs) == 0 {
		return hosts, nil
	}

	addHosts := func(vms []mo.VirtualMachine) {
		for _, vm := range vms {
			id, ok := idsByValue[vm.Self.Value]
			if ok && vm.Runtime.Host != nil && vm.Runtime.Host.Value != "" {
				hosts[id] = vm.Runtime.Host.Value
			}
		}
	}

	collector := property.DefaultCollector(s.govmomiClient.Client)

	for {
		var vms []mo.VirtualMachine
		err := collector.Retrieve(ctx, refs, []string{"runtime.host"}, &vms)
		if err == nil {
			addHosts(vms)
			return hosts, nil
		}

		if !fault.Is(err, &types.ManagedObjectNotFound{}) {
			return nil, fmt.Errorf("Failed to read the hosts of %d VMs: %w", len(refs), err)
		}

		// The fault names the VM that no longer exists: leave it out and ask again, so that a removed VM costs one more
		// request, not one request per VM. If the fault names no VM of the request, read the VMs one by one.
		var notFound *types.ManagedObjectNotFound
		_, ok := fault.As(err, &notFound)
		if !ok || notFound == nil {
			break
		}

		index := slices.IndexFunc(refs, func(ref types.ManagedObjectReference) bool {
			return ref.Type == notFound.Obj.Type && ref.Value == notFound.Obj.Value
		})
		if index < 0 {
			break
		}

		refs = slices.Delete(refs, index, index+1)
		if len(refs) == 0 {
			return hosts, nil
		}
	}

	for _, ref := range refs {
		var vm mo.VirtualMachine
		err := collector.RetrieveOne(ctx, ref, []string{"runtime.host"}, &vm)
		if err != nil {
			if fault.Is(err, &types.ManagedObjectNotFound{}) {
				continue
			}

			return nil, fmt.Errorf("Failed to read the host of VM %q: %w", ref.Value, err)
		}

		addHosts([]mo.VirtualMachine{vm})
	}

	return hosts, nil
}

func (s *InternalVMwareSource) IsRunning(ctx context.Context, instUUID uuid.UUID) (bool, error) {
	vm, err := s.resolveVMByInstanceUUID(ctx, instUUID)
	if err != nil {
		return false, err
	}

	// Get the VM's current power state.
	state, err := vm.PowerState(ctx)
	if err != nil {
		return false, err
	}

	return state == types.VirtualMachinePowerStatePoweredOn, nil
}

func (s *InternalVMwareSource) PowerOnVM(ctx context.Context, instUUID uuid.UUID) error {
	vm, err := s.resolveVMByInstanceUUID(ctx, instUUID)
	if err != nil {
		return err
	}

	return s.powerOnVM(ctx, vm)
}

func (s *InternalVMwareSource) powerOnVM(ctx context.Context, vm *object.VirtualMachine) error {
	// Get the VM's current power state.
	state, err := vm.PowerState(ctx)
	if err != nil {
		return err
	}

	// Don't do anything if the VM is already powered off.
	if state == types.VirtualMachinePowerStatePoweredOn {
		return nil
	}

	// Another power-on operation may have succeeded after we started, but before we ended.
	// In such cases, if we return an error, we should re-check the VM state before erroring out.
	tryPowerOn := func() error {
		task, err := vm.PowerOn(ctx)
		if err != nil {
			return fmt.Errorf("Failed to power on VM: %w", err)
		}

		err = task.Wait(ctx)
		if err != nil {
			return fmt.Errorf("Failed to wait for power-n task: %w", err)
		}

		return nil
	}

	err = tryPowerOn()
	if err != nil {
		state, err2 := vm.PowerState(ctx)
		if err2 != nil {
			slog.Error("Failed to check power state", slog.Any("error", err2))
			return err
		}

		if state == types.VirtualMachinePowerStatePoweredOn {
			return nil
		}

		return err
	}

	return nil
}

func (s *InternalVMwareSource) PowerOffVM(ctx context.Context, instUUID uuid.UUID) error {
	vm, err := s.resolveVMByInstanceUUID(ctx, instUUID)
	if err != nil {
		return err
	}

	return s.powerOffVM(ctx, vm)
}

func (s *InternalVMwareSource) powerOffVM(ctx context.Context, vm *object.VirtualMachine) error {
	// The source connection timeout limits the shutdown attempt if the guest ignores the request.
	attemptCtx, cancel := context.WithTimeout(ctx, s.connectionTimeout)
	defer cancel()

	// Get the VM's current power state.
	state, err := vm.PowerState(attemptCtx)
	if err != nil {
		return err
	}

	// Don't do anything if the VM is already powered off.
	if state == types.VirtualMachinePowerStatePoweredOff {
		return nil
	}

	// Another shutdown operation may have succeeded after we started, but before we ended.
	// In such cases, if we return an error, we should re-check the VM state before erroring out.
	tryShutdown := func() error {
		// Attempt a clean shutdown if guest tools are installed in the VM.
		err = vm.ShutdownGuest(attemptCtx)
		if err != nil {
			if !fault.Is(err, &types.ToolsUnavailable{}) {
				return fmt.Errorf("Failed to shutdown guest: %w", err)
			}

			// If guest tools aren't available, fall back to hard power off.
			task, err := vm.PowerOff(attemptCtx)
			if err != nil {
				return fmt.Errorf("Failed to power off VM: %w", err)
			}

			err = task.Wait(attemptCtx)
			if err != nil {
				return fmt.Errorf("Failed to wait for power-off task: %w", err)
			}
		}

		// Wait until the VM has powered off.
		err = vm.WaitForPowerState(attemptCtx, types.VirtualMachinePowerStatePoweredOff)
		if err == nil {
			// govmomi can return nil for a cancelled wait (property/collector.go:284-290).
			err = attemptCtx.Err()
		}

		if err != nil {
			return fmt.Errorf("Failed to wait for VM to confirm off state: %w", err)
		}

		return nil
	}

	err = tryShutdown()
	if err != nil {
		// Decide before the check below whether the time limit of the shutdown ended while the caller still waits.
		timedOut := attemptCtx.Err() == context.DeadlineExceeded && ctx.Err() == nil

		// There appears to be a race on the VMware side where a VM will be internally considered "off" but the VM power state checked below will not reflect this.
		// It is not sufficient to just check against all running tasks, as the corresponding task has already completed too.
		if strings.HasSuffix(err.Error(), "The attempted operation cannot be performed in the current state (Powered off)") {
			return nil
		}

		// Check the power state again in case we got turned off by another task already.
		checkCtx, checkCancel := context.WithTimeout(ctx, s.connectionTimeout)
		defer checkCancel()

		state, err2 := vm.PowerState(checkCtx)
		if err2 != nil {
			slog.Error("Failed to check power state", slog.Any("error", err2))
		} else if state == types.VirtualMachinePowerStatePoweredOff {
			return nil
		}

		if timedOut {
			return fmt.Errorf("Could not confirm that the source VM was powered off within %s (source connection_timeout). The VM may still shut down later. Check its power state in vSphere before retrying: %w", s.connectionTimeout, err)
		}

		return err
	}

	return nil
}

func (s *InternalVMwareSource) getVMProperties(vm *object.VirtualMachine, vmProperties mo.VirtualMachine, networkLocationsByID map[string]string) (*api.InstanceProperties, error) {
	log := slog.With(slog.String("source", s.Name), slog.String("location", vm.InventoryPath))
	b, err := json.Marshal(vmProperties)
	if err != nil {
		return nil, err
	}

	var rawObj map[string]any
	err = json.Unmarshal(b, &rawObj)
	if err != nil {
		return nil, err
	}

	props, err := properties.Definitions(s.SourceType, s.version)
	if err != nil {
		return nil, err
	}

	_, linkLocal4, err := net.ParseCIDR("169.254.0.0/16")
	if err != nil {
		return nil, err
	}

	_, linkLocal6, err := net.ParseCIDR("fe80::/10")
	if err != nil {
		return nil, err
	}

	unsupportedDisks := map[string]bool{}
	for defName, info := range props.GetAll() {
		switch info.Type {
		case properties.TypeVMInfo:
			if defName == properties.InstanceLocation {
				err := props.Add(defName, vm.InventoryPath)
				if err != nil {
					return nil, err
				}
			}

		case properties.TypeGuestInfo:
			if vmProperties.Config.ExtraConfig == nil {
				continue
			}

			err := s.getVMExtraConfig(vmProperties, &props, defName, info)
			if err != nil {
				return nil, err
			}

		case properties.TypeVMProperty:
			obj, err := getPropFromKeys(info.Key, rawObj)
			if err != nil {
				if defName == properties.InstanceDescription || defName == properties.InstanceConfig {
					// The description and attribute keys have the omitempty tag, so we may not find it.
					continue
				}

				return nil, err
			}

			val, err := parseValue(defName, obj)
			if err != nil {
				return nil, err
			}

			if defName == properties.InstanceConfig {
				val, err = parseAttribute(vmProperties, val)
				if err != nil {
					return nil, err
				}
			}

			err = props.Add(defName, val)
			if err != nil {
				return nil, err
			}

		case properties.TypeVMPropertySnapshot:
			if vmProperties.Snapshot == nil {
				continue
			}

			for _, snap := range vmProperties.Snapshot.RootSnapshotList {
				subProps, err := s.getDeviceProperties(snap, &props, defName)
				if err != nil {
					return nil, fmt.Errorf("Failed to get %q properties: %w", defName.String(), err)
				}

				err = props.Add(defName, *subProps)
				if err != nil {
					return nil, fmt.Errorf("Failed to apply %q properties: %w", defName.String(), err)
				}
			}

		case properties.TypeVMPropertyEthernet:
			for _, dev := range vmProperties.Config.Hardware.Device {
				eth, ok := dev.(types.BaseVirtualEthernetCard)
				if !ok {
					continue
				}

				subProps, err := s.getDeviceProperties(eth, &props, defName)
				if err != nil {
					return nil, fmt.Errorf("Failed to get %q properties: %w", defName.String(), err)
				}

				val, err := subProps.GetValue(properties.InstanceNICSourceSpecificID)
				if err != nil {
					return nil, err
				}

				str, ok := val.(string)
				if !ok {
					return nil, fmt.Errorf("Unexpected network ID value: %v", val)
				}

				var netLocation string
				for id, location := range networkLocationsByID {
					if id == str {
						netLocation = location
						err := subProps.Add(properties.InstanceNICLocation, location)
						if err != nil {
							return nil, err
						}

						break
					}
				}

				if netLocation == "" {
					return nil, fmt.Errorf("Unable to find network for network ID %q", str)
				}

				// A guest record belongs to the card with the same MAC address. Several cards can share a network or a
				// network name, so the network never identifies the adapter.
				// A card MAC that does not parse must match no record: ParseMAC returns nil, and two nil MACs are equal.
				cardMAC, _ := net.ParseMAC(eth.GetVirtualEthernetCard().MacAddress)

				var ipv4, ipv6 string
				for _, netInfo := range vmProperties.Guest.Net {
					if cardMAC == nil || netInfo.IpConfig == nil || netInfo.IpConfig.IpAddress == nil {
						continue
					}

					guestMAC, _ := net.ParseMAC(netInfo.MacAddress)
					if !slices.Equal(guestMAC, cardMAC) {
						continue
					}

					for _, ip := range netInfo.IpConfig.IpAddress {
						parsed := net.ParseIP(ip.IpAddress)
						if parsed == nil {
							continue
						}

						if parsed.To4() != nil && ipv4 == "" && !linkLocal4.Contains(parsed) {
							ipv4 = parsed.String()
						} else if parsed.To4() == nil && ipv6 == "" && !linkLocal6.Contains(parsed) {
							ipv6 = parsed.String()
						}
					}
				}

				if ipv4 != "" {
					err := subProps.Add(properties.InstanceNICIPv4Address, ipv4)
					if err != nil {
						return nil, err
					}
				}

				if ipv6 != "" {
					err := subProps.Add(properties.InstanceNICIPv6Address, ipv6)
					if err != nil {
						return nil, err
					}
				}

				err = props.Add(defName, *subProps)
				if err != nil {
					return nil, fmt.Errorf("Failed to apply %q properties: %w", defName.String(), err)
				}
			}

		case properties.TypeVMPropertyDisk:
			for _, dev := range vmProperties.Config.Hardware.Device {
				disk, ok := dev.(*types.VirtualDisk)
				if !ok {
					continue
				}

				diskName, _, err := vmware.IsSupportedDisk(disk)
				if err != nil {
					log.Warn("VM contains a disk that does not support migration. This disk can not be migrated with the VM", slog.String("disk", diskName), slog.Any("error", err))
					unsupportedDisks[diskName] = true
				}

				subProps, err := s.getDeviceProperties(disk, &props, defName)
				if err != nil {
					return nil, fmt.Errorf("Failed to get %q properties: %w", defName.String(), err)
				}

				// Get the base disk name in case it has a snapshot suffix.
				err = subProps.Add(properties.InstanceDiskName, diskName)
				if err != nil {
					return nil, fmt.Errorf("Failed to set disk name property to %q: %w", diskName, err)
				}

				err = props.Add(defName, *subProps)
				if err != nil {
					return nil, fmt.Errorf("Failed to apply %q properties: %w", defName.String(), err)
				}
			}

		default:
			return nil, fmt.Errorf("Property type %q is not supported by %s version %s", info.Type, s.SourceType, s.version)
		}
	}

	return props.ToAPI(unsupportedDisks)
}

// redactedValue replaces sensitive values in VM property dumps.
const redactedValue = "[redacted]"

// vmPropertyDumpCopy returns a copy of the VM properties for a diagnostic dump. Every extra config value is redacted
// except the guest OS report that the property extraction reads, and every vApp property value and OVF section is
// redacted. The input is not changed.
func vmPropertyDumpCopy(vmProperties mo.VirtualMachine) mo.VirtualMachine {
	// Configuration issue events can carry a reconfiguration spec with extra config and vApp values.
	vmProperties.ConfigIssue = nil

	if vmProperties.Config == nil {
		return vmProperties
	}

	config := *vmProperties.Config
	config.ExtraConfig = make([]types.BaseOptionValue, 0, len(vmProperties.Config.ExtraConfig))
	for _, v := range vmProperties.Config.ExtraConfig {
		if isNilPointer(v) || v.GetOptionValue() == nil {
			continue
		}

		option := *v.GetOptionValue()
		if option.Key != "guestInfo.detailed.data" {
			option.Value = redactedValue
		}

		config.ExtraConfig = append(config.ExtraConfig, &option)
	}

	if !isNilPointer(config.VAppConfig) && config.VAppConfig.GetVmConfigInfo() != nil {
		vAppConfig := *config.VAppConfig.GetVmConfigInfo()
		vAppConfig.Property = slices.Clone(vAppConfig.Property)
		for i := range vAppConfig.Property {
			if vAppConfig.Property[i].Value != "" {
				vAppConfig.Property[i].Value = redactedValue
			}

			if vAppConfig.Property[i].DefaultValue != "" {
				vAppConfig.Property[i].DefaultValue = redactedValue
			}
		}

		vAppConfig.OvfSection = slices.Clone(vAppConfig.OvfSection)
		for i := range vAppConfig.OvfSection {
			vAppConfig.OvfSection[i].Contents = redactedValue
		}

		config.VAppConfig = &vAppConfig
	}

	vmProperties.Config = &config
	return vmProperties
}

// writeVMPropertyDump writes the sanitized VM properties to a file that only the owner can read.
func writeVMPropertyDump(fileName string, vmProperties mo.VirtualMachine) error {
	b, err := json.Marshal(vmPropertyDumpCopy(vmProperties))
	if err != nil {
		return err
	}

	// Write a private new file and rename it over the old one: a reader that opened an old, world-readable dump keeps
	// reading the old content only.
	f, err := os.CreateTemp(filepath.Dir(fileName), ".vm-property-dump-*")
	if err != nil {
		return err
	}

	tempName := f.Name()
	defer func() { _ = os.Remove(tempName) }()

	err = f.Chmod(0o600)
	if err != nil {
		return errors.Join(err, f.Close())
	}

	_, err = f.Write(b)
	err = errors.Join(err, f.Close())
	if err != nil {
		return err
	}

	return os.Rename(tempName, fileName)
}

func (s *InternalVMwareSource) getVMExtraConfig(vmProperties mo.VirtualMachine, props *properties.RawPropertySet[api.SourceType], defName properties.Name, info properties.PropertyInfo) error {
	switch defName {
	case properties.InstanceOS:
		value, _, err := extraConfigString(vmProperties.Config.ExtraConfig, info.Key)
		if err != nil {
			return err
		}

		var distroName string
		matches := regexp.MustCompile(`distroName='([^']*)'`).FindStringSubmatch(value)
		if matches != nil {
			distroName = matches[1]
		}

		return props.Add(defName, distroName)
	case properties.InstanceOSDescription:
		value, _, err := extraConfigString(vmProperties.Config.ExtraConfig, info.Key)
		if err != nil {
			return err
		}

		var prettyName string
		matches := regexp.MustCompile(`prettyName='([^']*)'`).FindStringSubmatch(value)
		if matches != nil {
			prettyName = matches[1]
		}

		return props.Add(defName, prettyName)
	case properties.InstanceArchitecture:
		value, _, err := extraConfigString(vmProperties.Config.ExtraConfig, info.Key)
		if err != nil {
			return err
		}

		var arch, bits string
		matches := regexp.MustCompile(`architecture='([^']*)' bitness='(\d+)'`).FindStringSubmatch(value)
		if matches != nil {
			arch = matches[1]
			bits = matches[2]
		}

		arch, err = parseArchitecture(arch, bits)
		if err != nil {
			return err
		}

		return props.Add(defName, arch)
	}

	return nil
}

// isNilPointer reports whether v is nil or holds a nil pointer of any type, also of a type that embeds a vSphere data
// object, so that no method is called on it.
func isNilPointer(v any) bool {
	if v == nil {
		return true
	}

	rv := reflect.ValueOf(v)
	return rv.Kind() == reflect.Pointer && rv.IsNil()
}

// extraConfigString returns the string value of the first option with the given key, and whether the key exists.
// Elements without an option value carry no key and are skipped. A value that is not a string is an error; the error
// names the key and the value type, never the value itself.
func extraConfigString(options []types.BaseOptionValue, key string) (string, bool, error) {
	for _, v := range options {
		if isNilPointer(v) {
			continue
		}

		option := v.GetOptionValue()
		if option == nil || option.Key != key {
			continue
		}

		value, ok := option.Value.(string)
		if !ok {
			return "", true, fmt.Errorf("Option %q has a value of type %T, expected a string", key, option.Value)
		}

		return value, true, nil
	}

	return "", false, nil
}

func parseArchitecture(archName string, archBits string) (string, error) {
	archID := osarch.ARCH_UNKNOWN
	switch archName {
	case "X86":
		switch archBits {
		case "64":
			archID = osarch.ARCH_64BIT_INTEL_X86
		case "32":
			archID = osarch.ARCH_32BIT_INTEL_X86
		}

	case "Arm":
		switch archBits {
		case "64":
			archID = osarch.ARCH_64BIT_ARMV8_LITTLE_ENDIAN
		case "32":
			archID = osarch.ARCH_32BIT_ARMV8_LITTLE_ENDIAN
		}
	}

	if archID == osarch.ARCH_UNKNOWN {
		return "", nil
	}

	arch, err := osarch.ArchitectureName(archID)
	if err != nil {
		return "", err
	}

	return arch, nil
}

func (s *InternalVMwareSource) getDeviceProperties(device any, props *properties.RawPropertySet[api.SourceType], defName properties.Name) (*properties.RawPropertySet[api.SourceType], error) {
	diskHasSubProperty := func(subProp properties.Name, device *types.VirtualDisk) bool {
		if subProp == properties.InstanceDiskShared {
			// Not every disk type supports sharing.
			_, ok1 := device.GetVirtualDevice().Backing.(*types.VirtualDiskFlatVer2BackingInfo)
			_, ok2 := device.GetVirtualDevice().Backing.(*types.VirtualDiskRawDiskVer2BackingInfo)

			return ok1 || ok2
		}

		return true
	}

	nicHasSubProperty := func(subProp properties.Name) bool {
		// The network name and IPs will be applied later.
		return !slices.Contains([]properties.Name{properties.InstanceNICLocation, properties.InstanceNICIPv4Address, properties.InstanceNICIPv6Address}, subProp)
	}

	b, err := json.Marshal(device)
	if err != nil {
		return nil, err
	}

	var rawObj map[string]any
	err = json.Unmarshal(b, &rawObj)
	if err != nil {
		return nil, err
	}

	subProps, err := props.GetSubProperties(defName)
	if err != nil {
		return nil, err
	}

	for key, info := range subProps.GetAll() {
		switch defName {
		case properties.InstanceDisks:
			disk, ok := device.(*types.VirtualDisk)
			if !ok {
				return nil, fmt.Errorf("Invalid disk type: %v", device)
			}

			if !diskHasSubProperty(key, disk) {
				continue
			}

		case properties.InstanceNICs:
			_, ok := device.(types.BaseVirtualEthernetCard)
			if !ok {
				return nil, fmt.Errorf("Invalid NIC type: %v", device)
			}

			if !nicHasSubProperty(key) {
				continue
			}
		}

		obj, err := getPropFromKeys(info.Key, rawObj)
		if err != nil {
			return nil, err
		}

		value, err := parseValue(key, obj)
		if err != nil {
			return nil, err
		}

		err = subProps.Add(key, value)
		if err != nil {
			return nil, err
		}
	}

	return &subProps, nil
}

// parseValue handles necessary transformation from the VMware property value to the more generic Migration Manager representation.
func parseValue(propName properties.Name, value any) (any, error) {
	switch propName {
	case properties.InstanceName:
		strVal, ok := value.(string)
		if !ok {
			return nil, fmt.Errorf("%q value %v must be a string", propName.String(), value)
		}

		nonalpha := regexp.MustCompile(`[^\-a-zA-Z0-9]+`)
		return nonalpha.ReplaceAllString(strVal, ""), nil
	case properties.InstanceLegacyBoot:
		strVal, ok := value.(string)
		if !ok {
			return nil, fmt.Errorf("%q value %v must be a string", propName.String(), value)
		}

		return strVal == string(types.GuestOsDescriptorFirmwareTypeBios), nil
	case properties.InstanceMemory:
		intVal, ok := value.(float64)
		if !ok {
			return nil, fmt.Errorf("%q value %v must be a number", propName.String(), value)
		}

		return int64(intVal) * 1024 * 1024, nil
	case properties.InstanceDiskCapacity:
		intVal, ok := value.(float64)
		if !ok {
			return nil, fmt.Errorf("%q value %v must be a number", propName.String(), value)
		}

		return int64(intVal), nil
	case properties.InstanceDiskShared:
		strVal, ok := value.(string)
		if !ok {
			return nil, fmt.Errorf("%q value %v must be a string", propName.String(), value)
		}

		return strVal == string(types.VirtualDiskSharingSharingMultiWriter), nil
	case properties.InstanceUUID:
		strVal, ok := value.(string)
		if !ok {
			return nil, fmt.Errorf("%q value %v must be a string", propName.String(), value)
		}

		return uuid.Parse(strVal)
	case properties.InstanceNICSourceSpecificID:
		strVal, ok := value.(string)
		if !ok {
			return nil, fmt.Errorf("%q value %v must be a string", propName.String(), value)
		}

		return strings.ReplaceAll(strVal, " ", "_"), nil
	case properties.InstanceRunning:
		strVal, ok := value.(string)
		if !ok {
			return nil, fmt.Errorf("%q value %v must be a string", propName.String(), value)
		}

		return strVal == string(types.VirtualMachinePowerStatePoweredOn), nil
	default:
		return value, nil
	}
}

func parseAttribute(vmProperties mo.VirtualMachine, value any) (map[string]string, error) {
	var attributes []types.CustomFieldStringValue
	b, err := json.Marshal(value)
	if err != nil {
		return nil, fmt.Errorf("Failed to marshal attributes: %w", err)
	}

	err = json.Unmarshal(b, &attributes)
	if err != nil {
		return nil, fmt.Errorf("Failed to unmarshal attributes: %w", err)
	}

	config := map[string]string{}
	for _, entry := range attributes {
		for _, field := range vmProperties.AvailableField {
			if entry.Key != field.Key {
				continue
			}

			fieldType := "global"
			if field.ManagedObjectType != "" {
				fieldType = field.ManagedObjectType
			}

			config["attribute."+fieldType+"."+field.Name] = entry.Value
		}
	}

	return config, nil
}

// getPropFromKeys iterates over the keys in the keyset (delimited by '.'),
// assuming each nested object is a map[string]any, and returning the final object.
func getPropFromKeys(keySets string, obj any) (any, error) {
	getMapValue := func(key string, obj any) (any, error) {
		valMap, ok := obj.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("No object found for the key %q", key)
		}

		value, ok := valMap[key]
		if !ok {
			return nil, fmt.Errorf("Object does not contain key %q", key)
		}

		return value, nil
	}

	var err error
	for _, keySet := range strings.Split(keySets, ",") {
		objCopy := obj
		keys := strings.Split(keySet, ".")
		for _, key := range keys {
			var val any
			val, err = getMapValue(key, objCopy)
			if err != nil {
				err = fmt.Errorf("Failed to find value for key set %q: %w", keySet, err)
				break
			}

			objCopy = val
		}

		if err == nil {
			return objCopy, nil
		}
	}

	if err != nil {
		return nil, err
	}

	return nil, fmt.Errorf("No object found for any of %v", keySets)
}
