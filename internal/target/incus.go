package target

import (
	"context"
	"crypto/sha256"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	incus "github.com/lxc/incus/v7/client"
	incusAPI "github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/osarch"
	"github.com/lxc/incus/v7/shared/osinfo"
	"github.com/lxc/incus/v7/shared/revert"
	incusTLS "github.com/lxc/incus/v7/shared/tls"
	"gopkg.in/yaml.v3"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/properties"
	"github.com/FuturFusion/migration-manager/internal/server/sys"
	"github.com/FuturFusion/migration-manager/internal/stagelog"
	"github.com/FuturFusion/migration-manager/internal/util"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// DefaultConnectionTimeout is the default timeout for connecting to an Incus target.
const DefaultConnectionTimeout = 5 * time.Minute

type InternalIncusTarget struct {
	InternalTarget      `yaml:",inline"`
	api.IncusProperties `yaml:",inline"`

	incusConnectionArgs *incus.ConnectionArgs
	incusClient         incus.InstanceServer
	project             string
}

var _ Target = &InternalIncusTarget{}

var NewTarget = func(t api.Target) (Target, error) {
	switch t.TargetType {
	case api.TARGETTYPE_INCUS:
		return newInternalIncusTargetFrom(t)
	default:
		return nil, fmt.Errorf("Unknown target type %q", t.TargetType)
	}
}

func newInternalIncusTargetFrom(apiTarget api.Target) (*InternalIncusTarget, error) {
	if apiTarget.TargetType != api.TARGETTYPE_INCUS {
		return nil, errors.New("Target is not of type Incus")
	}

	var connProperties api.IncusProperties

	err := json.Unmarshal(apiTarget.Properties, &connProperties)
	if err != nil {
		return nil, err
	}

	connTimeout := DefaultConnectionTimeout
	if connProperties.ConnectionTimeout != (api.Duration{}) {
		connTimeout = connProperties.ConnectionTimeout.Duration
	}

	return &InternalIncusTarget{
		InternalTarget: InternalTarget{
			Target:            apiTarget,
			connectionTimeout: connTimeout,
		},
		IncusProperties: connProperties,
	}, nil
}

func (t *InternalIncusTarget) Connect(ctx context.Context) error {
	if t.isConnected {
		return fmt.Errorf("Already connected to endpoint %q", t.Endpoint)
	}

	args, client, err := t.client(ctx)
	if err != nil {
		return err
	}

	return t.finishConnect(args, client)
}

// finishConnect checks a new client and completes the connection. A client that does not become connected is released
// here, because Disconnect refuses a target that is not connected.
func (t *InternalIncusTarget) finishConnect(args *incus.ConnectionArgs, client incus.InstanceServer) error {
	t.incusConnectionArgs = args
	t.incusClient = client
	defer func() {
		if !t.isConnected {
			client.Disconnect()
			t.incusConnectionArgs = nil
			t.incusClient = nil
		}
	}()

	// Do a quick check to see if our authentication was accepted by the server.
	srv, _, err := client.GetServer()
	if err != nil {
		return err
	}

	if srv.Auth != "trusted" {
		return fmt.Errorf("Failed to connect to endpoint %q: not authorized", t.Endpoint)
	}

	// Save the OIDC tokens.
	if args.AuthType == incusAPI.AuthenticationMethodOIDC {
		pi, ok := client.(*incus.ProtocolIncus)
		if !ok {
			return fmt.Errorf("Server != ProtocolIncus")
		}

		t.OIDCTokens = pi.GetOIDCTokens()
		t.Properties = t.GetProperties()
	}

	t.version = srv.Environment.ServerVersion
	t.isConnected = true
	return nil
}

func (t *InternalIncusTarget) client(ctx context.Context) (*incus.ConnectionArgs, incus.InstanceServer, error) {
	authType := incusAPI.AuthenticationMethodTLS
	if t.TLSClientKey == "" {
		authType = incusAPI.AuthenticationMethodOIDC
	}

	incusConnectionArgs := &incus.ConnectionArgs{
		AuthType:           authType,
		TLSClientKey:       t.TLSClientKey,
		TLSClientCert:      t.TLSClientCert,
		OIDCTokens:         t.OIDCTokens,
		OIDCNonInteractive: true,
		Proxy:              func(r *http.Request) (*url.URL, error) { return nil, nil },
	}

	var serverCert *x509.Certificate
	var err error

	if len(t.ServerCertificate) > 0 {
		serverCert, err = x509.ParseCertificate(t.ServerCertificate)
		if err != nil {
			return nil, nil, err
		}
	}

	// Set expected TLS server certificate if configured and matches the provided trusted fingerprint.
	if serverCert != nil && incusTLS.CertFingerprint(serverCert) == strings.ToLower(strings.ReplaceAll(t.TrustedServerCertificateFingerprint, ":", "")) {
		incusConnectionArgs.TLSServerCert = api.Certificate{Certificate: serverCert}.String()
	}

	client, err := incus.ConnectIncusWithContext(ctx, t.Endpoint, incusConnectionArgs)
	if err != nil {
		return nil, nil, err
	}

	return incusConnectionArgs, client, nil
}

func (t *InternalIncusTarget) DoBasicConnectivityCheck() (api.ExternalConnectivityStatus, *x509.Certificate) {
	status, cert := util.DoBasicConnectivityCheck(t.Endpoint, t.TrustedServerCertificateFingerprint, nil)
	if cert != nil && t.ServerCertificate == nil {
		// We got an untrusted certificate; if one hasn't already been set, add it to this target.
		t.ServerCertificate = cert.Raw
	}

	return status, cert
}

func (t *InternalIncusTarget) Disconnect(ctx context.Context) error {
	if !t.isConnected {
		return fmt.Errorf("Not connected to endpoint %q", t.Endpoint)
	}

	t.incusClient.Disconnect()

	t.incusConnectionArgs = nil
	t.incusClient = nil
	t.isConnected = false
	return nil
}

func (t *InternalIncusTarget) WithAdditionalRootCertificate(rootCert *x509.Certificate) {
	t.ServerCertificate = rootCert.Raw
}

func (t *InternalIncusTarget) SetClientTLSCredentials(key string, cert string) error {
	if t.isConnected {
		return fmt.Errorf("Cannot change client TLS key/cert after connecting")
	}

	t.TLSClientKey = key
	t.TLSClientCert = cert
	return nil
}

func (t *InternalIncusTarget) IsWaitingForOIDCTokens() bool {
	return t.TLSClientKey == "" && t.OIDCTokens == nil
}

func (t *InternalIncusTarget) GetProperties() json.RawMessage {
	content, _ := json.Marshal(t)

	connProperties := api.IncusProperties{}
	_ = json.Unmarshal(content, &connProperties)

	ret, _ := json.Marshal(connProperties)

	return ret
}

func (t *InternalIncusTarget) SetProject(project string) error {
	if !t.isConnected {
		return fmt.Errorf("Cannot change project before connecting")
	}

	t.incusClient = t.incusClient.UseProject(project)
	t.project = project

	return nil
}

// SetPostMigrationVMConfig stops the target instance and applies post-migration configuration before restarting it.
func (t *InternalIncusTarget) SetPostMigrationVMConfig(ctx context.Context, i migration.Instance, q migration.QueueEntry) error {
	props := i.Properties
	props.Apply(i.Overrides.InstancePropertiesConfigurable)

	defs, err := properties.Definitions(t.TargetType, t.version)
	if err != nil {
		return err
	}

	nicDefs, err := defs.GetSubProperties(properties.InstanceNICs)
	if err != nil {
		return err
	}

	owner, err := OwnerOf(q)
	if err != nil {
		return err
	}

	getInstance := func(operation string) (*incusAPI.Instance, string, error) {
		def, etag, err := t.GetInstance(i.GetName())
		if err != nil {
			return nil, "", fmt.Errorf("Failed to get configuration for instance %q on target %q: %w", i.GetName(), t.GetName(), err)
		}

		_, err = owner.CheckVM(def.Config, operation, i.GetName(), q.Placement.TargetProject, t.GetName())
		return def, etag, err
	}

	apiDef, etag, err := getInstance("finalize")
	if err != nil {
		return err
	}

	// The stage events of the finalize steps carry the migration ID; they never change the result.
	stageCtx := stagelog.With(ctx, slog.String("migration_id", i.UUID.String()))

	if apiDef.Status == "Running" {
		// Stop the instance.
		span := stagelog.Begin(stageCtx, stagelog.TargetStop)
		err = t.StopVM(ctx, i.GetName(), true)
		span.End(err)
		if err != nil {
			return fmt.Errorf("Failed to stop instance %q on target %q: %w", i.GetName(), t.GetName(), err)
		}

		apiDef, etag, err = getInstance("update")
		if err != nil {
			return err
		}
	}

	apiDef.Config[ownerKey] = owner.ID

	// Clear migration.stateful=false before starting the VM.
	delete(apiDef.Config, "migration.stateful")

	// Delete any pre-existing NICs.
	for name, dev := range apiDef.Devices {
		if dev["type"] == "nic" {
			delete(apiDef.Devices, name)
		}
	}

	for idx, nic := range props.NICs {
		nicDeviceName := fmt.Sprintf("eth%d", idx)
		netCfg, ok := q.Placement.Networks[nic.HardwareAddress]
		if !ok {
			return fmt.Errorf("No network placement found for NIC %q for instance %q on target %q", nic.HardwareAddress, i.GetName(), t.GetName())
		}

		// Don't inherit any previous config for the NIC.
		apiDef.Devices[nicDeviceName] = map[string]string{}

		switch netCfg.NICType {
		case api.INCUSNICTYPE_BRIDGED, api.INCUSNICTYPE_PHYSICAL:
			network, _, err := t.incusClient.GetNetwork(netCfg.Network)
			if err != nil && !incusAPI.StatusErrorCheck(err, http.StatusNotFound) {
				return err
			}

			if network != nil && network.Config["vlan.ingress"] != "" {
				apiDef.Devices[nicDeviceName]["security.mac_filtering"] = "true"
			}

			// If the nictype is physical, allow either managed type: physical or unmanaged nictype: physical.
			if network != nil && network.Type == string(api.INCUSNICTYPE_PHYSICAL) && netCfg.NICType == api.INCUSNICTYPE_PHYSICAL {
				// Recheck the VLAN against the current network config before linking the device.
				if !physicalNICVLANAllowed(network, netCfg.VlanID) {
					return fmt.Errorf("Cannot apply VLAN %q with nictype %q on target network %q (type %q)", netCfg.VlanID, netCfg.NICType, netCfg.Network, network.Type)
				}

				apiDef.Devices[nicDeviceName]["network"] = netCfg.Network
			} else {
				apiDef.Devices[nicDeviceName]["nictype"] = string(netCfg.NICType)
				apiDef.Devices[nicDeviceName]["parent"] = netCfg.Network

				key, _, err := parseNICVLAN(netCfg.VlanID)
				if err != nil {
					return err
				}

				if key != "" {
					apiDef.Devices[nicDeviceName][key] = netCfg.VlanID
				}
			}

		case api.INCUSNICTYPE_MANAGED:
			apiDef.Devices[nicDeviceName]["network"] = netCfg.Network
			if nic.IPv4Address != "" {
				network, _, err := t.incusClient.GetNetwork(netCfg.Network)
				if err != nil {
					return fmt.Errorf("Failed to fetch network configuration from target %q: %w", t.GetName(), err)
				}

				// Don't set ipv4 address for physical networks.
				if slices.Contains([]string{"bridge", "ovn"}, network.Type) {
					ipv4Info, err := nicDefs.Get(properties.InstanceNICIPv4Address)
					if err != nil {
						return err
					}

					apiDef.Devices[nicDeviceName][ipv4Info.Key] = nic.IPv4Address
				}
			}
		}

		// Set a few forced overrides.
		apiDef.Devices[nicDeviceName]["type"] = "nic"
		apiDef.Devices[nicDeviceName]["name"] = nicDeviceName

		hwAddrInfo, err := nicDefs.Get(properties.InstanceNICHardwareAddress)
		if err != nil {
			return err
		}

		apiDef.Devices[nicDeviceName][hwAddrInfo.Key] = nic.HardwareAddress
	}

	// Remove the migration ISO image.
	removeWorkerDevice(apiDef.Devices, i.GetArchitecture())
	apiDef.Profiles = []string{"default"}

	if !util.InTestingMode() {
		// Unset user.migration keys.
		for k := range apiDef.Config {
			if strings.HasPrefix(k, "user.migration.") {
				apiDef.Config[k] = ""
			}
		}
	}

	// Handle RHEL (and derivative) specific completion steps.
	osType := i.GetOSType(true)
	distro, distroVer := i.GetDistribution(true)
	if osType != osinfo.Linux {
		apiDef.Config["image.os"] = string(osType)
	} else {
		apiDef.Config["image.os"] = string(distro)
	}

	apiDef.Config["image.release"] = distroVer
	supportsVioSCSI, _, _ := osinfo.GetOSQemuCompatibility(osType, distro, distroVer)
	needsAgentDisk := (osType == api.OSTYPE_LINUX && distro.IsRHELDerivative()) || osType == api.OSTYPE_WINDOWS

	// Incus attaches a disk without io.bus to virtio-scsi, which this guest has no driver for. Every migrated disk
	// carries user.migration_source; the worker needs virtio-scsi to find them, so the bus changes only here.
	if !supportsVioSCSI {
		for _, dev := range apiDef.Devices {
			if dev["type"] == "disk" && dev["user.migration_source"] != "" {
				dev["io.bus"] = "virtio-blk"
			}
		}
	}

	if needsAgentDisk {
		apiDef.Devices["agent"] = map[string]string{
			"type":   "disk",
			"source": "agent:config",
		}
	}

	// Set the instance's UUID copied from the source.
	apiDef.Config["volatile.uuid"] = props.UUID.String()
	apiDef.Config["volatile.uuid.generation"] = props.UUID.String()

	// Drop tags recorded by an earlier migration, as their indexes may no longer match the current ones.
	for k := range apiDef.Config {
		if strings.HasPrefix(k, migration.SDNTagsKeyPrefix+".") || strings.HasPrefix(k, migration.TagsKeyPrefix+".") {
			delete(apiDef.Config, k)
		}
	}

	// Record the SDN tags imported from the source.
	maps.Copy(apiDef.Config, i.SDNTagConfig())

	// Record the tags imported from the source.
	maps.Copy(apiDef.Config, i.TagConfig())

	// Apply CPU and memory limits.
	for name, info := range defs.GetAll() {
		switch name {
		case properties.InstanceCPUs:
			apiDef.Config[info.Key] = fmt.Sprintf("%d", props.CPUs)
		case properties.InstanceMemory:
			apiDef.Config[info.Key] = fmt.Sprintf("%dB", props.Memory)
		case properties.InstanceLegacyBoot:
			apiDef.Config[info.Key] = strconv.FormatBool(props.LegacyBoot)
		case properties.InstanceSecureBoot:
			apiDef.Config[info.Key] = strconv.FormatBool(props.SecureBoot)
		}
	}

	if i.Properties.TPM {
		apiDef.Config["migration.stateful"] = "false"
		apiDef.Devices["vtpm"] = map[string]string{
			"type": "tpm",
			"path": "/dev/tpm0",
		}
	}

	if i.Properties.LegacyBoot {
		secBootInfo, err := defs.Get(properties.InstanceSecureBoot)
		if err != nil {
			return err
		}

		apiDef.Config[secBootInfo.Key] = "false"
	}

	// Update the instance in Incus.
	updateSpan := stagelog.Begin(stageCtx, stagelog.TargetUpdate)
	op, err := t.UpdateInstance(i.GetName(), apiDef.Writable(), etag)
	if err != nil {
		updateSpan.End(err)
		return fmt.Errorf("Failed to update instance %q on target %q: %w", i.GetName(), t.GetName(), err)
	}

	err = op.WaitContext(ctx)
	updateSpan.End(err)
	if err != nil {
		return fmt.Errorf("Failed to wait for update to instance %q on target %q: %w", i.GetName(), t.GetName(), err)
	}

	// Only start the VM if it was initially running.
	if q.Placement.Running {
		span := stagelog.Begin(stageCtx, stagelog.TargetStart)
		_, _, err = getInstance("start")
		if err != nil {
			span.End(err)
			return err
		}

		err = t.StartVM(ctx, i.GetName())
		span.End(err)
		if err != nil {
			return fmt.Errorf("Failed to start instance %q on target %q: %w", i.GetName(), t.GetName(), err)
		}
	} else {
		stagelog.Point(stageCtx, stagelog.TargetStartSkipped)
	}

	return nil
}

func (t *InternalIncusTarget) fillInitialProperties(instance incusAPI.InstancesPost, inst migration.Instance, storagePool string, defs properties.RawPropertySet[api.TargetType]) (incusAPI.InstancesPost, error) {
	diskDefs, err := defs.GetSubProperties(properties.InstanceDisks)
	if err != nil {
		return incusAPI.InstancesPost{}, err
	}

	p := inst.Properties
	p.Apply(inst.Overrides.InstancePropertiesConfigurable)

	instance.Config = map[string]string{}
	for name, info := range defs.GetAll() {
		switch name {
		case properties.InstanceCPUs:
			instance.Config[info.Key] = "2"
		case properties.InstanceMemory:
			// The memory check charges the same limit (#228).
			instance.Config[info.Key] = fmt.Sprintf("%dGiB", migration.WorkerMemoryLimit(inst)/(1<<30))

		case properties.InstanceLegacyBoot:
			instance.Config[info.Key] = "false"
		case properties.InstanceSecureBoot:
			instance.Config[info.Key] = "false"
		case properties.InstanceArchitecture:
			instance.Config[info.Key] = p.Architecture
			instance.Architecture = p.Architecture
		case properties.InstanceDescription:
			instance.Config[info.Key] = p.Description
			instance.Description = p.Description
		case properties.InstanceOSDescription:
			instance.Config[info.Key] = p.OSDescription
			if p.OSDescription == "" {
				instance.Config[info.Key] = p.OSTemplate
			}
		}
	}

	// The worker is always linux.
	instance.Config["image.os"] = string(api.OSTYPE_LINUX)

	// Fallback to x86_64 if no architecture property was found.
	if p.Architecture == "" {
		info, err := defs.Get(properties.InstanceArchitecture)
		if err != nil {
			return incusAPI.InstancesPost{}, err
		}

		instance.Config[info.Key] = osarch.ArchitectureDefault
		instance.Architecture = instance.Config[info.Key]
	}

	// Set default description if no description property was found.
	if p.Description == "" {
		info, err := defs.Get(properties.InstanceDescription)
		if err != nil {
			return incusAPI.InstancesPost{}, err
		}

		instance.Config[info.Key] = "Auto-imported from VMware"
		instance.Description = instance.Config[info.Key]
	}

	if len(p.Disks) == 0 {
		return incusAPI.InstancesPost{}, fmt.Errorf("Instance missing root disk")
	}

	sizeDef, err := diskDefs.Get(properties.InstanceDiskCapacity)
	if err != nil {
		return incusAPI.InstancesPost{}, err
	}

	instance.Devices = map[string]map[string]string{
		"root": {
			"path":                  "/",
			"pool":                  storagePool,
			"type":                  "disk",
			"user.migration_source": p.Disks[0].Name,
			sizeDef.Key:             strconv.Itoa(int(p.Disks[0].Capacity)) + "B",
		},
	}

	return instance, nil
}

func (t *InternalIncusTarget) CreateVMDefinition(instanceDef migration.Instance, usedNetworks migration.Networks, q migration.QueueEntry, fingerprint string, endpoint string, targetNetwork api.MigrationNetworkPlacement) (incusAPI.InstancesPost, error) {
	// During migration, the worker uses an explicit migration NIC when a migration network is configured for this target and project. Otherwise, it relies on the effective default profile for a NIC.
	// Final network setup is performed just before restarting into the migrated VM.

	ret := incusAPI.InstancesPost{
		Name: instanceDef.GetName(),
		Source: incusAPI.InstanceSource{
			Type: "none",
		},
		Type: incusAPI.InstanceTypeVM,
	}

	props := instanceDef.Properties
	props.Apply(instanceDef.Overrides.InstancePropertiesConfigurable)

	defs, err := properties.Definitions(t.TargetType, t.version)
	if err != nil {
		return incusAPI.InstancesPost{}, err
	}

	if len(instanceDef.Properties.Disks) < 1 {
		return incusAPI.InstancesPost{}, fmt.Errorf("Instance %q has no disks", props.Location)
	}

	rootDisk := instanceDef.Properties.Disks[0]
	ret, err = t.fillInitialProperties(ret, instanceDef, q.Placement.StoragePools[rootDisk.Name], defs)
	if err != nil {
		return incusAPI.InstancesPost{}, err
	}

	hwaddrs := []string{}
	for _, nic := range instanceDef.Properties.NICs {
		hwaddrs = append(hwaddrs, nic.HardwareAddress)
	}

	// Set migration.stateful = false during migration.
	ret.Config["migration.stateful"] = "false"

	id, err := q.OwnerID()
	if err != nil {
		return incusAPI.InstancesPost{}, err
	}

	// This config key will persist to indicate that this VM was migrated through migration manager.
	ret.Config["user.migration_source"] = instanceDef.Source
	ret.Config[ownerKey] = id

	ret.Config["user.migration.hwaddrs"] = strings.Join(hwaddrs, " ")
	ret.Config["user.migration.source_type"] = "VMware"
	ret.Config["user.migration.source"] = instanceDef.Source
	ret.Config["user.migration.token"] = q.SecretToken.String()
	ret.Config["user.migration.fingerprint"] = fingerprint
	ret.Config["user.migration.endpoint"] = endpoint
	ret.Config["user.migration.uuid"] = instanceDef.UUID.String()
	ret.Config["user.migration.generation"] = q.CursorGeneration

	if targetNetwork != (api.MigrationNetworkPlacement{}) {
		ret.Devices["eth0"] = map[string]string{"name": "eth0", "type": "nic"}
		if targetNetwork.NICType == api.INCUSNICTYPE_MANAGED {
			ret.Devices["eth0"]["network"] = targetNetwork.Network
		} else {
			network, _, err := t.incusClient.GetNetwork(targetNetwork.Network)
			if err != nil && !incusAPI.StatusErrorCheck(err, http.StatusNotFound) {
				return incusAPI.InstancesPost{}, fmt.Errorf("Failed to check target network details for %q: %w", targetNetwork.Network, err)
			}

			if network != nil && network.Config["vlan.ingress"] != "" {
				ret.Devices["eth0"]["security.mac_filtering"] = "true"
			}

			ret.Devices["eth0"]["nictype"] = string(targetNetwork.NICType)
			ret.Devices["eth0"]["parent"] = targetNetwork.Network

			key, _, err := parseNICVLAN(targetNetwork.VlanID)
			if err != nil {
				return incusAPI.InstancesPost{}, err
			}

			if key != "" {
				ret.Devices["eth0"][key] = targetNetwork.VlanID
			}
		}
	}

	return ret, nil
}

// removeWorkerDevice removes the worker volume device from the devices of a migrated VM.
func removeWorkerDevice(devices map[string]map[string]string, arch string) {
	delete(devices, util.WorkerDevice(arch))
}

func (t *InternalIncusTarget) CreateNewVM(ctx context.Context, instDef migration.Instance, apiDef incusAPI.InstancesPost, placement api.Placement, bootISOImage string) (func(context.Context) error, func(t Target), error) {
	reverter := revert.New()
	defer reverter.Fail()

	if len(instDef.Properties.Disks) < 1 {
		return nil, nil, fmt.Errorf("Instance %q has no disks", instDef.Properties.Location)
	}

	rootPool := placement.StoragePools[instDef.Properties.Disks[0].Name]
	// Attach bootable ISO to run migration of this VM.
	apiDef.Devices[util.WorkerDevice(instDef.GetArchitecture())] = map[string]string{
		"type":          "disk",
		"pool":          rootPool,
		"source":        bootISOImage,
		"boot.priority": "10",
		"readonly":      "true",
		"io.bus":        "virtio-blk",
	}

	// Create the instance.
	op, err := t.incusClient.CreateInstance(apiDef)
	if err != nil {
		return nil, nil, err
	}

	owner := ownerFromDefinition(apiDef)
	cleanup := func(t Target) {
		err := t.CleanupVM(context.Background(), apiDef.Name, owner, true)
		if errors.Is(err, ErrOwnershipRefused) {
			slog.Warn("Cleanup refused after instance creation failed", slog.String("name", apiDef.Name), slog.Any("error", err))
		} else if err != nil {
			slog.Error("Failed to clean up instance after error", slog.String("name", apiDef.Name), slog.Any("error", err))
		}
	}

	return op.WaitContext, cleanup, nil
}

// CleanupCreationVolumes deletes the owned custom volumes that SetupVM creates for the extra disks of the instance, also
// when they were not attached yet. The names are derived as SetupVM derives them. A volume that does not exist is
// skipped; a volume of another owner is refused.
func (t *InternalIncusTarget) CleanupCreationVolumes(ctx context.Context, instDef migration.Instance, placement api.Placement, owner Owner, location string) error {
	props := instDef.Properties
	props.Apply(instDef.Overrides.InstancePropertiesConfigurable)
	if len(props.Disks) < 2 {
		return nil
	}

	client := t.incusClient
	if location != "" {
		client = client.UseTarget(location)
	}

	name := instDef.GetName()
	for i, disk := range props.Disks[1:] {
		if !disk.Supported {
			continue
		}

		err := ctx.Err()
		if err != nil {
			return err
		}

		pool := placement.StoragePools[disk.Name]
		diskName := fmt.Sprintf("%s-disk%d", name, i+1)
		err = t.deleteOwnedVolumeContext(ctx, client, pool, diskName, owner)
		if err != nil {
			return err
		}
	}

	return nil
}

func (t *InternalIncusTarget) SetupVM(ctx context.Context, instDef migration.Instance, apiDef incusAPI.InstancesPost, placement api.Placement) error {
	reverter := revert.New()
	defer reverter.Fail()
	props := instDef.Properties
	props.Apply(instDef.Overrides.InstancePropertiesConfigurable)
	// After the scheduler places the instance, get its target and create storage volumes on that member.
	if len(props.Disks) > 1 {
		instInfo, etag, err := t.incusClient.GetInstance(apiDef.Name)
		if err != nil {
			return err
		}

		owner := ownerFromDefinition(apiDef)
		_, err = owner.CheckVM(instInfo.Config, "set up", apiDef.Name, placement.TargetProject, t.GetName())
		if err != nil {
			return err
		}

		tgtClient := t.incusClient.UseTarget(instInfo.Location)
		defaultDiskDef := map[string]string{
			"type":      "disk",
			"dependent": "true",
		}

		// Create volumes for the remaining disks.
		for i, disk := range props.Disks[1:] {
			if !disk.Supported {
				continue
			}

			storagePool := placement.StoragePools[disk.Name]
			defaultDiskDef["pool"] = storagePool
			diskKey := fmt.Sprintf("disk%d", i+1)
			diskName := apiDef.Name + "-" + diskKey

			err := tgtClient.CreateStoragePoolVolume(storagePool, incusAPI.StorageVolumesPost{
				StorageVolumePut: incusAPI.StorageVolumePut{
					Description: fmt.Sprintf("Migrated disk (%s)", disk.Name),
					Config: map[string]string{
						"size":   fmt.Sprintf("%dB", disk.Capacity),
						ownerKey: owner.ID,
					},
				},
				Name:        diskName,
				Type:        "custom",
				ContentType: "block",
			})
			if err != nil {
				return err
			}

			// Only roll back volumes successfully created by this request.
			reverter.Add(func() {
				log := slog.With(slog.String("volume", diskName), slog.String("pool", storagePool), slog.String("instance", instInfo.Name), slog.String("target", t.GetName()))
				client := tgtClient
				if ctx.Err() != nil {
					cleanupCtx, cancel := context.WithTimeout(context.Background(), t.Timeout())
					defer cancel()

					_, c, err := t.client(cleanupCtx)
					if err != nil {
						log.Error("Failed to get client", slog.Any("error", err))
						return
					}

					defer c.Disconnect()
					client = c.UseProject(placement.TargetProject).UseTarget(instInfo.Location)
				}

				err := t.deleteOwnedVolume(client, storagePool, diskName, owner)
				if err != nil {
					log.Error("Failed to clean up storage volume after error", slog.Any("error", err))
				}
			})

			instInfo.Devices[diskKey] = map[string]string{}
			for k, v := range defaultDiskDef {
				instInfo.Devices[diskKey][k] = v
			}

			instInfo.Devices[diskKey]["user.migration_source"] = disk.Name
			instInfo.Devices[diskKey]["source"] = diskName
		}

		op, err := tgtClient.UpdateInstance(instInfo.Name, instInfo.InstancePut, etag)
		if err != nil {
			return err
		}

		err = op.WaitContext(ctx)
		if err != nil {
			return err
		}
	}

	reverter.Success()

	return nil
}

type CleanupResult int

const (
	CleanupDone CleanupResult = iota
	CleanupUncertain
	CleanupRetry
)

// VolumeCleanupError preserves the cause for callers that check ownership,
// but the instance has already gone. Its refusal must not suppress restore.
type VolumeCleanupError struct{ Err error }

func (e *VolumeCleanupError) Error() string { return e.Err.Error() }
func (e *VolumeCleanupError) Unwrap() error { return e.Err }

func CleanupOutcome(err error) CleanupResult {
	if err == nil {
		return CleanupDone
	}

	var deleted *VolumeCleanupError
	if !errors.As(err, &deleted) && errors.Is(err, ErrOwnershipRefused) {
		return CleanupUncertain
	}

	return CleanupRetry
}

// CleanupAbsentVMVolumes removes volumes left by this attempt after the caller confirmed the VM is gone: a partial
// instance delete, or a failed volume delete after the instance delete, can leave them, and then nothing references
// them. A volume whose owner changed after the search is not deleted and is no longer this owner's duty. A failed
// delete does not stop the others; incomplete inspection and delete failures are returned.
func CleanupAbsentVMVolumes(ctx context.Context, t Target, owner Owner) error {
	if owner.ID == "" {
		return nil
	}

	volumes, err := t.FindOwnedVolumes(ctx, owner)
	if err != nil {
		return &VolumeCleanupError{Err: err}
	}

	var errs error
	for _, vol := range volumes {
		err := t.DeleteOwnedVolume(ctx, owner, vol)
		if err != nil && !errors.Is(err, ErrOwnershipRefused) {
			errs = errors.Join(errs, err)
		}
	}

	if errs != nil {
		return &VolumeCleanupError{Err: errs}
	}

	return nil
}

// CleanupVM verifies ownership before deleting the VM and its volumes.
func (t *InternalIncusTarget) CleanupVM(ctx context.Context, name string, owner Owner, requireWorkerVolume bool) error {
	instInfo, _, err := t.GetInstance(name)
	if incusAPI.StatusErrorCheck(err, http.StatusNotFound) {
		return CleanupAbsentVMVolumes(ctx, t, owner)
	}

	if err != nil {
		return fmt.Errorf("Failed to get target instance %q config: %w", name, err)
	}

	legacy, err := owner.CheckVM(instInfo.Config, "clean up", name, t.project, t.GetName())
	if err != nil {
		return err
	}

	// If requireWorkerVolume is set, ensure the worker volume is attached to the VM before attempting to delete it.
	if requireWorkerVolume && instInfo.Devices[util.WorkerDevice(instInfo.Architecture)] == nil {
		return fmt.Errorf("Instance %q has no worker device: %w", name, ErrOwnershipRefused)
	}

	// Incus deletes dependent volumes when deleting the instance.
	type volume struct {
		pool string
		name string
	}

	preflightVolumes := func(inst *incusAPI.Instance, legacy bool) (incus.InstanceServer, map[volume]bool, error) {
		candidates := map[volume]bool{}
		tgtClient := t.incusClient.UseTarget(inst.Location)
		devices := map[string]map[string]string{}
		maps.Copy(devices, inst.Devices)
		maps.Copy(devices, inst.ExpandedDevices)

		var missing *volume
		var rootPool string
		roots := 0
		for _, dev := range devices {
			if dev["type"] != "disk" {
				continue
			}

			if dev["path"] == "/" {
				roots++
				rootPool = dev["pool"]
			}

			if dev["source"] == "" || dev["pool"] == "" {
				continue
			}

			marked := dev["user.migration_source"] != ""
			dependent := slices.Contains([]string{"true", "1", "yes", "on"}, strings.ToLower(dev["dependent"]))
			if !marked && !dependent {
				continue
			}

			vol := volume{pool: dev["pool"], name: strings.TrimPrefix(dev["source"], "custom/")}
			err := t.checkVolumeOwner(tgtClient, vol.pool, vol.name, owner, legacy && marked && dependent)
			if incusAPI.StatusErrorCheck(err, http.StatusNotFound) {
				if dependent {
					missing = &vol
				}

				continue
			}

			if err != nil {
				return nil, nil, fmt.Errorf("Failed to verify volume %q on pool %q for instance %q: %w", vol.name, vol.pool, name, err)
			}

			candidates[vol] = true
		}

		if missing == nil {
			return tgtClient, candidates, nil
		}

		// With a marked VM, every surviving volume above passed the strict owner check.
		// A missing VM volume on its member confirms the partial delete.
		if !legacy && inst.Status == "Stopped" && roots == 1 && rootPool != "" {
			_, _, err := tgtClient.GetStoragePoolVolume(rootPool, "virtual-machine", name)
			if incusAPI.StatusErrorCheck(err, http.StatusNotFound) {
				return tgtClient, candidates, nil
			}

			if err != nil {
				return nil, nil, fmt.Errorf("Failed to check instance volume %q on pool %q: %w", name, rootPool, err)
			}
		}

		return nil, nil, fmt.Errorf("%w: cannot verify missing dependent volume %q on pool %q of instance %q in project %q on target %q", ErrOwnershipRefused, missing.name, missing.pool, name, t.project, t.GetName())
	}

	_, _, err = preflightVolumes(instInfo, legacy)
	if err != nil {
		return err
	}

	if instInfo.Status == "Running" {
		err := t.StopVM(ctx, name, true)
		if err != nil {
			return fmt.Errorf("Failed to stop target instance %q: %w", name, err)
		}
	}

	current, _, err := t.GetInstance(name)
	if incusAPI.StatusErrorCheck(err, http.StatusNotFound) {
		return CleanupAbsentVMVolumes(ctx, t, owner)
	}

	if err != nil {
		return fmt.Errorf("Failed to recheck target instance %q before deletion: %w", name, err)
	}

	legacy, err = owner.CheckVM(current.Config, "clean up", name, t.project, t.GetName())
	if err != nil {
		return err
	}

	if requireWorkerVolume && current.Devices[util.WorkerDevice(current.Architecture)] == nil {
		return fmt.Errorf("Instance %q has no worker device: %w", name, ErrOwnershipRefused)
	}

	tgtClient, candidates, err := preflightVolumes(current, legacy)
	if err != nil {
		return err
	}

	// Without the VM volume record, Incus skips dependent deletion. If another party recreates
	// <vm>-diskN between this last check and the end of the delete, devicesRemove can clear its
	// dependent flag. A future Incus that still runs the dependent loop could delete it too.
	op, err := t.incusClient.DeleteInstance(name)
	if err != nil {
		return fmt.Errorf("Failed to send delete request for instance %q: %w", name, err)
	}

	err = op.WaitContext(ctx)
	if err != nil {
		return fmt.Errorf("Failed to wait for delete operation for instance %q: %w", name, err)
	}

	for vol := range candidates {
		err := t.deleteOwnedVolume(tgtClient, vol.pool, vol.name, owner)
		if err != nil {
			return &VolumeCleanupError{Err: err}
		}
	}

	return nil
}

func (t *InternalIncusTarget) DeleteVM(ctx context.Context, name string) error {
	op, err := t.incusClient.DeleteInstance(name)
	if err != nil {
		return err
	}

	return op.WaitContext(ctx)
}

func (t *InternalIncusTarget) StartVM(ctx context.Context, name string) error {
	req := incusAPI.InstanceStatePut{
		Action:   "start",
		Timeout:  -1,
		Force:    false,
		Stateful: false,
	}

	op, err := t.incusClient.UpdateInstanceState(name, req, "")
	if err != nil {
		return err
	}

	return op.WaitContext(ctx)
}

func (t *InternalIncusTarget) StopVM(ctx context.Context, name string, force bool) error {
	req := incusAPI.InstanceStatePut{
		Action:   "stop",
		Timeout:  -1,
		Force:    force,
		Stateful: false,
	}

	op, err := t.incusClient.UpdateInstanceState(name, req, "")
	if err != nil {
		return err
	}

	return op.WaitContext(ctx)
}

func (t *InternalIncusTarget) PushFile(instanceName string, file string, destDir string) error {
	fi, err := os.Lstat(file)
	if err != nil {
		return err
	}

	// Resolve symlinks if needed.
	actualFile := file
	if fi.Mode()&os.ModeSymlink != 0 {
		actualFile, err = os.Readlink(file)
		if err != nil {
			return err
		}
	}

	f, err := os.Open(actualFile)
	if err != nil {
		return err
	}

	args := incus.InstanceFileArgs{
		UID:     0,
		GID:     0,
		Mode:    0o755,
		Type:    "file",
		Content: f,
	}

	// It can take a while for incus-agent to start when booting a VM, so retry for up to two minutes.
	for i := 0; i < 120; i++ {
		err = t.incusClient.CreateInstanceFile(instanceName, filepath.Join(destDir, filepath.Base(file)), args)

		if err == nil {
			// Pause a second before returning to allow things time to settle.
			time.Sleep(time.Second * 1)
			return nil
		}

		time.Sleep(time.Second * 1)
		args.Content, _ = os.Open(actualFile)
	}

	return err
}

// CheckIncusAgent repeatedly calls Exec on the instance until the context errors out, or the exec succeeds.
func (t *InternalIncusTarget) CheckIncusAgent(ctx context.Context, instanceName string) error {
	ctx, cancel := context.WithTimeout(ctx, t.Timeout())
	defer cancel()

	var err error
	for ctx.Err() == nil {
		var state *incusAPI.InstanceState
		state, _, err = t.incusClient.GetInstanceState(instanceName)

		// If there is no error, then check for agent status.
		if err == nil && state != nil {
			// Start the instance if it hasn't started for some reason.
			if state.StatusCode != incusAPI.Running {
				err = t.StartVM(ctx, instanceName)
				if err != nil {
					return fmt.Errorf("Failed to start instance %q: %w", instanceName, err)
				}
			}

			// If there are processes, then infer that the agent is running and exit.
			if state.Processes > 0 {
				return nil
			}
		}

		if incusAPI.StatusErrorCheck(err, http.StatusNotFound) {
			return fmt.Errorf("Instance failed to appear: %w", err)
		}

		// Sleep 1s to avoid spamming the agent.
		time.Sleep(time.Second)
	}

	// If we got here, then Exec still did not complete successfully, so return the error.
	if err != nil {
		return fmt.Errorf("Instance failed to start: %w", err)
	}

	return fmt.Errorf("Instance failed to start: %w", ctx.Err())
}

func (t *InternalIncusTarget) Exec(ctx context.Context, instanceName string, cmd []string) error {
	_, err := t.execInstance(ctx, instanceName, cmd)
	return err
}

// CommandStatusError indicates that execution completed without reporting exit status zero.
type CommandStatusError string

func (e CommandStatusError) Error() string {
	return string(e)
}

// ExecChecked runs a command like Exec, and also returns an error when the command does not report exit status 0.
// Incus reports a finished command as a successful operation whatever its exit status; the status is in the
// "return" metadata of the operation.
func (t *InternalIncusTarget) ExecChecked(ctx context.Context, instanceName string, cmd []string) error {
	op, err := t.execInstance(ctx, instanceName, cmd)
	if err != nil {
		return err
	}

	status, ok := op.Get().Metadata["return"].(float64)
	if !ok {
		return CommandStatusError(fmt.Sprintf("Command %q in instance %q reported no exit status", strings.Join(cmd, " "), instanceName))
	}

	if status != 0 {
		return CommandStatusError(fmt.Sprintf("Command %q in instance %q exited with status %v", strings.Join(cmd, " "), instanceName, status))
	}

	return nil
}

func (t *InternalIncusTarget) execInstance(ctx context.Context, instanceName string, cmd []string) (incus.Operation, error) {
	req := incusAPI.InstanceExecPost{
		Command:     cmd,
		WaitForWS:   true,
		Interactive: false,
	}

	args := incus.InstanceExecArgs{}

	op, err := t.incusClient.ExecInstance(instanceName, req, &args)
	if err != nil {
		return nil, err
	}

	err = op.WaitContext(ctx)
	if err != nil {
		return nil, err
	}

	return op, nil
}

func (t *InternalIncusTarget) GetInstanceNames() ([]string, error) {
	return t.incusClient.GetInstanceNames(incusAPI.InstanceTypeAny)
}

func (t *InternalIncusTarget) GetInstance(name string) (*incusAPI.Instance, string, error) {
	return t.incusClient.GetInstance(name)
}

func (t *InternalIncusTarget) GetNetworkNames() ([]string, error) {
	return t.incusClient.GetNetworkNames()
}

func (t *InternalIncusTarget) UpdateInstance(name string, instanceDef incusAPI.InstancePut, ETag string) (incus.Operation, error) {
	return t.incusClient.UpdateInstance(name, instanceDef, ETag)
}

func (t *InternalIncusTarget) GetStoragePoolVolumeNames(pool string) ([]string, error) {
	return t.incusClient.GetStoragePoolVolumeNames(pool)
}

// workerVolumePlan is where the worker volume must exist and where it is missing.
type workerVolumePlan struct {
	pool *incusAPI.StoragePool

	// missing holds the cluster members that lack the volume; "" stands for the pool of a shared pool or a single server.
	missing []string
}

// workerVolumePlan finds the places that need the worker volume and lack it: each cluster member for a local pool of a
// cluster, else the pool itself.
func (t *InternalIncusTarget) workerVolumePlan(ctx context.Context, poolName string, volumeName string) (*workerVolumePlan, error) {
	err := ctx.Err()
	if err != nil {
		return nil, err
	}

	verifyErr := func(err error) error {
		return fmt.Errorf("Failed to verify worker volume %q in storage pool %q: %w", volumeName, poolName, err)
	}

	pool, _, err := t.incusClient.GetStoragePool(poolName)
	if err != nil {
		return nil, verifyErr(err)
	}

	s, _, err := t.incusClient.GetServer()
	if err != nil {
		return nil, verifyErr(err)
	}

	poolIsShared := false
	for _, driver := range s.Environment.StorageSupportedDrivers {
		if driver.Name == pool.Driver {
			poolIsShared = driver.Remote
			break
		}
	}

	volumes, err := t.incusClient.GetStoragePoolVolumes(poolName)
	if err != nil {
		return nil, verifyErr(err)
	}

	perMember := !poolIsShared && t.incusClient.IsClustered()
	present := false
	locations := map[string]bool{}
	for _, vol := range volumes {
		if vol.Type != "custom" || vol.Name != volumeName {
			continue
		}

		if perMember && vol.Location == "" {
			return nil, verifyErr(errors.New("a volume has no cluster member"))
		}

		present = true
		locations[vol.Location] = true
	}

	plan := &workerVolumePlan{pool: pool}
	if !perMember {
		if !present {
			plan.missing = []string{""}
		}

		return plan, ctx.Err()
	}

	members, err := t.incusClient.GetClusterMemberNames()
	if err != nil {
		return nil, verifyErr(err)
	}

	if len(members) == 0 {
		return nil, verifyErr(errors.New("the cluster has no member"))
	}

	slices.Sort(members)
	for _, member := range members {
		if !locations[member] {
			plan.missing = append(plan.missing, member)
		}
	}

	return plan, ctx.Err()
}

// WorkerVolumeComplete reports whether every place that needs the worker volume holds it.
func (t *InternalIncusTarget) WorkerVolumeComplete(ctx context.Context, poolName string, volumeName string) (bool, error) {
	plan, err := t.workerVolumePlan(ctx, poolName, volumeName)
	if err != nil {
		return false, err
	}

	return len(plan.missing) == 0, nil
}

// workerVolumePlace names one place of a worker volume in an error; before is the word before a member.
func workerVolumePlace(poolName string, member string, before string) string {
	if member == "" {
		return fmt.Sprintf("in storage pool %q", poolName)
	}

	return fmt.Sprintf("%s member %q", before, member)
}

func (t *InternalIncusTarget) CreateStoragePoolVolumeFromBackup(ctx context.Context, poolName string, backupFilePath string, architecture string, volumeName string) error {
	plan, err := t.workerVolumePlan(ctx, poolName, volumeName)
	if err != nil {
		return err
	}

	// Places that already hold the volume are not imported again, so a retry completes a partial creation.
	if len(plan.missing) == 0 {
		return nil
	}

	// Build the backup in a private directory with a local name, so that no data of the target decides a local path,
	// and concurrent creations of worker images do not collide. The prefix lets the cache cleanup remove it after a crash.
	buildDir, err := os.MkdirTemp(util.CachePath(), sys.WorkerImageBuildPrefix)
	if err != nil {
		return err
	}

	defer func() { _ = os.RemoveAll(buildDir) }()

	backupName := filepath.Join(buildDir, "worker.tar.gz")
	err = createIncusBackup(ctx, backupName, backupFilePath, plan.pool, volumeName)
	if err != nil {
		return err
	}

	// Submit to every missing place, also after a failed one; stop only when the context ends.
	failures := map[string]error{}
	ops := map[string]incus.Operation{}
	for _, member := range plan.missing {
		if ctx.Err() != nil {
			break
		}

		f, err := os.Open(backupName)
		if err != nil {
			failures[member] = fmt.Errorf("Failed to open worker backup %s: %w", workerVolumePlace(poolName, member, "for"), err)
			continue
		}

		server := t.incusClient
		if member != "" {
			server = t.incusClient.UseTarget(member)
		}

		if ctx.Err() != nil {
			_ = f.Close()
			break
		}

		createArgs := incus.StorageVolumeBackupArgs{BackupFile: f, Name: volumeName}
		op, err := server.CreateStoragePoolVolumeFromBackup(poolName, createArgs)
		_ = f.Close()
		if err != nil {
			failures[member] = fmt.Errorf("Failed to submit worker volume %q %s: %w", volumeName, workerVolumePlace(poolName, member, "on"), err)
			continue
		}

		ops[member] = op
	}

	// Wait for every submitted import; a 404 is decided by the check below.
	for _, member := range slices.Sorted(maps.Keys(ops)) {
		err := ops[member].WaitContext(ctx)
		if err != nil && !incusAPI.StatusErrorCheck(err, http.StatusNotFound) {
			failures[member] = fmt.Errorf("Failed to wait for worker volume %q %s: %w", volumeName, workerVolumePlace(poolName, member, "on"), err)
		}
	}

	var lastErr error
	if ctx.Err() == nil {
		after, err := t.workerVolumePlan(ctx, poolName, volumeName)
		if err != nil {
			lastErr = err
		} else {
			for _, member := range after.missing {
				if failures[member] == nil {
					failures[member] = fmt.Errorf("Worker volume %q is missing %s after import", volumeName, workerVolumePlace(poolName, member, "on"))
				}
			}
		}
	}

	errs := []error{}
	for _, member := range slices.Sorted(maps.Keys(failures)) {
		errs = append(errs, failures[member])
	}

	joined := errors.Join(errs...)
	if lastErr == nil && ctx.Err() != nil && !errors.Is(joined, ctx.Err()) {
		lastErr = ctx.Err()
	}

	return errors.Join(append(errs, lastErr)...)
}

func (t *InternalIncusTarget) CreateStoragePoolVolumeFromISO(poolName string, isoFilePath string) ([]incus.Operation, error) {
	pool, _, err := t.incusClient.GetStoragePool(poolName)
	if err != nil {
		return nil, err
	}

	s, _, err := t.incusClient.GetServer()
	if err != nil {
		return nil, err
	}

	poolIsShared := false
	for _, driver := range s.Environment.StorageSupportedDrivers {
		if driver.Name == pool.Driver {
			poolIsShared = driver.Remote
			break
		}
	}

	if poolIsShared || !t.incusClient.IsClustered() {
		file, err := os.Open(isoFilePath)
		if err != nil {
			return nil, err
		}

		createArgs := incus.StorageVolumeBackupArgs{
			BackupFile: file,
			Name:       filepath.Base(isoFilePath),
		}

		op, err := t.incusClient.CreateStoragePoolVolumeFromISO(poolName, createArgs)
		if err != nil {
			return nil, err
		}

		return []incus.Operation{op}, nil
	}

	// If the pool is local-only, we have to create the volume for each member.
	members, err := t.incusClient.GetClusterMemberNames()
	if err != nil {
		return nil, err
	}

	ops := make([]incus.Operation, 0, len(members))
	for _, member := range members {
		file, err := os.Open(isoFilePath)
		if err != nil {
			return nil, err
		}

		createArgs := incus.StorageVolumeBackupArgs{BackupFile: file, Name: filepath.Base(isoFilePath)}

		target := t.incusClient.UseTarget(member)
		op, err := target.CreateStoragePoolVolumeFromISO(poolName, createArgs)
		if err != nil {
			return nil, err
		}

		ops = append(ops, op)
	}

	return ops, nil
}

type backupIndexFile struct {
	Name    string         `yaml:"name"`
	Backend string         `yaml:"backend"`
	Pool    string         `yaml:"pool"`
	Type    string         `yaml:"type"`
	Config  map[string]any `yaml:"config"`
}

// copyWorkerImage copies the worker image src of size bytes to dst, closes dst and returns the SHA-256 of the copied
// bytes. A copy of another length, or a failed read, write or close, is an error.
func copyWorkerImage(dst io.WriteCloser, src io.Reader, size int64) ([sha256.Size]byte, error) {
	h := sha256.New()
	n, err := io.Copy(dst, io.TeeReader(src, h))
	closeErr := dst.Close()
	if err != nil {
		return [sha256.Size]byte{}, err
	}

	if closeErr != nil {
		return [sha256.Size]byte{}, closeErr
	}

	if n != size {
		return [sha256.Size]byte{}, fmt.Errorf("Copied %d bytes, expected %d", n, size)
	}

	var sum [sha256.Size]byte
	copy(sum[:], h.Sum(nil))
	return sum, nil
}

// createIncusBackup creates a backup tarball at backupPath with the given imagePath, for the given pool.
func createIncusBackup(ctx context.Context, backupPath string, imagePath string, pool *incusAPI.StoragePool, volumeName string) error {
	imgFile, err := os.Open(imagePath)
	if err != nil {
		return err
	}

	defer func() { _ = imgFile.Close() }()

	// Make sure the file exists.
	imgInfo, err := imgFile.Stat()
	if err != nil {
		return err
	}

	dir := filepath.Dir(backupPath)

	// Create a temporary directory to build the backup image.
	tmpDir, err := os.MkdirTemp(dir, sys.WorkerImageBuildPrefix)
	if err != nil {
		return err
	}

	defer func() { _ = os.RemoveAll(tmpDir) }()

	// Create the backup directory.
	err = os.Mkdir(filepath.Join(tmpDir, "backup"), 0o700)
	if err != nil {
		return err
	}

	// Create the backup volume.
	volumePath := filepath.Join(tmpDir, "backup", "volume.img")
	volumeFile, err := os.Create(volumePath)
	if err != nil {
		return err
	}

	sum, err := copyWorkerImage(volumeFile, imgFile, imgInfo.Size())
	if err != nil {
		return fmt.Errorf("Failed to copy the worker image %q: %w", imagePath, err)
	}

	// Only the bytes of the complete image that was built may get the name of the worker volume.
	err = sys.CheckWorkerImageCopy(imagePath, sum)
	if err != nil {
		return err
	}

	volCfg := map[string]string{
		"size":            fmt.Sprintf("%dB", imgInfo.Size()),
		"security.shared": "true",
	}

	if pool.Driver == "lvmcluster" {
		volCfg["block.type"] = "raw"
	}

	// Create the backup index file.
	index := backupIndexFile{
		Name:    volumeName,
		Backend: pool.Driver,
		Pool:    pool.Name,
		Type:    "custom",
		Config: map[string]any{
			"volume": incusAPI.StorageVolume{
				StorageVolumePut: incusAPI.StorageVolumePut{
					Config:      volCfg,
					Description: "Temporary image for the migration-manager worker",
				},
				Name:        volumeName,
				Type:        "custom",
				ContentType: "block",
			},
		},
	}

	indexYaml, err := yaml.Marshal(index)
	if err != nil {
		return err
	}

	indexPath := filepath.Join(tmpDir, "backup", "index.yaml")
	indexFile, err := os.Create(indexPath)
	if err != nil {
		return err
	}

	defer indexFile.Close()
	_, err = indexFile.Write(indexYaml)
	if err != nil {
		return err
	}

	return util.CreateTarball(ctx, backupPath, filepath.Join(tmpDir, "backup"))
}

// DefaultProfileResult records whether a project's effective default profile contains a NIC.
type DefaultProfileResult struct {
	HasNIC bool
	Err    error
}

type IncusDetails struct {
	Name                    string
	Projects                []string
	StoragePools            []string
	NetworksByProject       map[string][]incusAPI.Network
	InstancesByProject      map[string][]string
	DefaultProfileByProject map[string]DefaultProfileResult
}

func readDefaultProfileNIC(client incus.InstanceServer) DefaultProfileResult {
	profile, _, err := client.GetProfile("default")
	if err != nil {
		return DefaultProfileResult{Err: err}
	}

	for _, device := range profile.Devices {
		if device["type"] == "nic" {
			return DefaultProfileResult{HasNIC: true}
		}
	}

	return DefaultProfileResult{}
}

// GetDetails fetches top-level details about the entities that exist on the target.
func (t *InternalIncusTarget) GetDetails(ctx context.Context) (*IncusDetails, error) {
	if !t.isConnected {
		return nil, fmt.Errorf("Not connected to endpoint %q", t.Endpoint)
	}

	projects, err := t.incusClient.GetProjectNames()
	if err != nil {
		return nil, err
	}

	pools, err := t.incusClient.GetStoragePoolNames()
	if err != nil {
		return nil, err
	}

	networksByProject := map[string][]incusAPI.Network{}
	defaultProfileByProject := make(map[string]DefaultProfileResult, len(projects))
	for _, p := range projects {
		client := t.incusClient.UseProject(p)
		networks, err := client.GetNetworks()
		if err != nil {
			return nil, err
		}

		networksByProject[p] = networks
		defaultProfileByProject[p] = readDefaultProfileNIC(client)
	}

	instancesByProject := map[string][]string{}
	for _, p := range projects {
		client := t.incusClient.UseProject(p)
		instances, err := client.GetInstanceNames(incusAPI.InstanceTypeAny)
		if err != nil {
			return nil, err
		}

		instancesByProject[p] = instances
	}

	return &IncusDetails{
		Name:                    t.GetName(),
		Projects:                projects,
		StoragePools:            pools,
		NetworksByProject:       networksByProject,
		InstancesByProject:      instancesByProject,
		DefaultProfileByProject: defaultProfileByProject,
	}, nil
}

// parseNICVLAN validates a placement VLAN and returns its Incus device key
// and whether it includes VLAN 0. An empty VLAN sets no device key.
func parseNICVLAN(vlan string) (key string, hasZero bool, err error) {
	switch vlan {
	case "":
		return "", false, nil
	case "none":
		return "vlan", false, nil
	}

	const invalidVLAN = `Invalid VLAN %q (expected "none" or a comma-separated list of IDs or start-end ranges within 0-4094 with start <= end)`

	parseID := func(value string) (int, bool) {
		id, convErr := strconv.Atoi(value)
		return id, convErr == nil && id >= 0 && id <= 4094
	}

	singleID, singleOK := parseID(vlan)
	if singleOK {
		return "vlan", singleID == 0, nil
	}

	if !strings.ContainsAny(vlan, ",-") {
		return "", false, fmt.Errorf(invalidVLAN, vlan)
	}

	for raw := range strings.SplitSeq(vlan, ",") {
		item := strings.TrimSpace(raw)
		id, ok := parseID(item)
		if ok {
			hasZero = hasZero || id == 0
			continue
		}

		parts := strings.SplitN(item, "-", 3)
		if len(parts) != 2 {
			return "", false, fmt.Errorf(invalidVLAN, vlan)
		}

		start, startOK := parseID(parts[0])
		end, endOK := parseID(parts[1])
		if !startOK || !endOK || start > end {
			return "", false, fmt.Errorf(invalidVLAN, vlan)
		}

		hasZero = hasZero || start == 0
	}

	return "vlan.tagged", hasZero, nil
}

// validateNICVLAN checks bridged and physical NIC VLANs at admission.
// Until Phase B, only a managed Open vSwitch bridge admits VLAN 0.
func validateNICVLAN(network *incusAPI.Network, nicType api.IncusNICType, vlan string, migrationNetwork bool) error {
	if nicType != api.INCUSNICTYPE_BRIDGED && nicType != api.INCUSNICTYPE_PHYSICAL {
		return nil
	}

	_, hasZero, err := parseNICVLAN(vlan)
	if err != nil {
		return err
	}

	managedOVS := network.Managed && network.Type == "bridge" && network.Config["bridge.driver"] == "openvswitch"
	if hasZero && !managedOVS {
		if migrationNetwork {
			return fmt.Errorf("Cannot apply VLAN %q on network %q because it includes VLAN 0. Configure the batch migration network with a VLAN or VLAN list that does not contain 0, or use a managed Open vSwitch bridge.", vlan, network.Name)
		}

		return fmt.Errorf("Cannot apply VLAN %q on network %q because it includes VLAN 0. Set a network placement override with a VLAN or VLAN list that does not contain 0, or place the NIC on a managed Open vSwitch bridge.", vlan, network.Name)
	}

	return nil
}

// physicalNICVLANAllowed reports whether Migration Manager admits the requested VLAN for a physical NIC.
// A bridge stays admitted for the default placement of a VMware distributed port group. Incus handles a
// native bridge parent as a bridged NIC. A managed physical network applies its own VLAN keys to the NIC,
// so those keys must exactly match the ones that Migration Manager would write.
func physicalNICVLANAllowed(network *incusAPI.Network, vlan string) bool {
	key, _, err := parseNICVLAN(vlan)
	if err != nil {
		return false
	}

	if vlan == "" || network.Type == "bridge" {
		return true
	}

	if !network.Managed || network.Type != "physical" {
		return false
	}

	// Incus imports both VLAN keys from the network. Require the same pair we would set on a bridge.
	if key == "vlan.tagged" {
		return network.Config["vlan.tagged"] == vlan && network.Config["vlan"] == ""
	}

	return network.Config["vlan"] == vlan && network.Config["vlan.tagged"] == ""
}

func CanPlaceInstance(ctx context.Context, info *IncusDetails, q migration.QueueEntry, inst api.Instance, batch api.Batch) error {
	placement := q.Placement
	if info == nil {
		return fmt.Errorf("Target %q does not exist", placement.TargetName)
	}

	if info.Name != placement.TargetName {
		return fmt.Errorf("Expected target %q but got %q", placement.TargetName, info.Name)
	}

	if !slices.Contains(info.Projects, placement.TargetProject) {
		return fmt.Errorf("Project %q does not exist on target %q", placement.TargetProject, info.Name)
	}

	instanceExists := slices.Contains(info.InstancesByProject[placement.TargetProject], inst.GetName())
	importDone := q.MigrationStatus == api.MIGRATIONSTATUS_WORKER_DONE
	if !importDone && instanceExists {
		return fmt.Errorf("Instance already exists with name %q on target %q in project %q", inst.GetName(), info.Name, placement.TargetProject)
	}

	if importDone && !instanceExists {
		return fmt.Errorf("Could not find instance with name %q on target %q in project %q", inst.GetName(), info.Name, placement.TargetProject)
	}

	hasMigrationNetwork := false
	for _, netCfg := range batch.Defaults.MigrationNetwork {
		if placement.TargetName == netCfg.Target && placement.TargetProject == netCfg.TargetProject {
			i := slices.IndexFunc(info.NetworksByProject[placement.TargetProject], func(n incusAPI.Network) bool {
				return n.Name == netCfg.Network
			})

			if i == -1 {
				return fmt.Errorf("Migration network %q not found in project %q of target %q", netCfg.Network, netCfg.TargetProject, netCfg.Target)
			}

			network := info.NetworksByProject[placement.TargetProject][i]
			err := validateNICVLAN(&network, netCfg.NICType, netCfg.VlanID, true)
			if err != nil {
				return err
			}

			if !network.Managed && netCfg.NICType == api.INCUSNICTYPE_MANAGED {
				return fmt.Errorf("Target migration network %q is not a managed network", network.Name)
			}

			if network.Managed && network.Type != "bridge" && (netCfg.NICType == api.INCUSNICTYPE_BRIDGED || netCfg.NICType == api.INCUSNICTYPE_PHYSICAL) {
				return fmt.Errorf("Target migration network %q expects nictype %q, not %q", network.Name, api.INCUSNICTYPE_MANAGED, netCfg.NICType)
			}

			// Incus accepts a per-NIC VLAN on a physical NIC only through a bridge parent.
			if netCfg.NICType == api.INCUSNICTYPE_PHYSICAL && netCfg.VlanID != "" && network.Type != "bridge" {
				return fmt.Errorf("Cannot apply VLAN %q with nictype %q on target migration network %q (type %q)", netCfg.VlanID, netCfg.NICType, network.Name, network.Type)
			}

			hasMigrationNetwork = true
		}
	}

	// A placement stored before the instance gained a NIC or a disk does not cover it; finalization and the worker
	// would fail on the missing entry, so refuse such a placement here.
	for _, nic := range inst.NICs {
		_, ok := placement.Networks[nic.HardwareAddress]
		if !ok {
			return fmt.Errorf("No network placement found for NIC %q for instance %q on target %q in project %q. Recompute the placement for the current instance inventory, for example by enabling rerun_scriptlets on the batch.", nic.HardwareAddress, inst.GetName(), info.Name, placement.TargetProject)
		}
	}

	for _, disk := range inst.Disks {
		if !disk.Supported {
			continue
		}

		if placement.StoragePools[disk.Name] == "" {
			return fmt.Errorf("No storage pool placement found for disk %q for instance %q on target %q in project %q. Recompute the placement for the current instance inventory, for example by enabling rerun_scriptlets on the batch.", disk.Name, inst.GetName(), info.Name, placement.TargetProject)
		}
	}

	for hwaddr, targetNet := range placement.Networks {
		var instNIC api.InstancePropertiesNIC
		for _, nic := range inst.NICs {
			if nic.HardwareAddress == hwaddr {
				instNIC = nic
				break
			}
		}

		var exists bool
		for _, n := range info.NetworksByProject[placement.TargetProject] {
			exists = n.Name == targetNet.Network
			if exists && targetNet.NICType == api.INCUSNICTYPE_MANAGED && slices.Contains([]string{"bridge", "ovn"}, n.Type) && instNIC.IPv4Address != "" && n.Config["ipv4.address"] != "" {
				ip := net.ParseIP(instNIC.IPv4Address)
				if ip == nil {
					return fmt.Errorf("Failed to parse instance NIC %q IP %q", instNIC.Location, instNIC.IPv4Address)
				}

				_, cidr, err := net.ParseCIDR(n.Config["ipv4.address"])
				if err != nil {
					return fmt.Errorf("Failed to parse target network %q subnet %q: %w", n.Name, n.Config["ipv4.address"], err)
				}

				if !cidr.Contains(ip) {
					return fmt.Errorf("Target network %q does not contain IP %q in subnet %q", n.Name, instNIC.IPv4Address, n.Config["ipv4.address"])
				}
			}

			if exists {
				err := validateNICVLAN(&n, targetNet.NICType, targetNet.VlanID, false)
				if err != nil {
					return err
				}

				if !n.Managed && targetNet.NICType == api.INCUSNICTYPE_MANAGED {
					return fmt.Errorf("Target network %q is not a managed network", n.Name)
				}

				if n.Managed {
					isInvalidType := false
					switch targetNet.NICType {
					case api.INCUSNICTYPE_BRIDGED:
						isInvalidType = n.Type != "bridge"
					case api.INCUSNICTYPE_PHYSICAL:
						isInvalidType = n.Type != "bridge" && n.Type != "physical"
					}

					if isInvalidType {
						return fmt.Errorf("Target network %q expects nictype %q, not %q", n.Name, api.INCUSNICTYPE_MANAGED, targetNet.NICType)
					}
				}

				// VMware distributed port groups default to nictype physical with their VLAN.
				if targetNet.NICType == api.INCUSNICTYPE_PHYSICAL && !physicalNICVLANAllowed(&n, targetNet.VlanID) {
					return fmt.Errorf("Cannot apply VLAN %q with nictype %q on target network %q (type %q)", targetNet.VlanID, targetNet.NICType, n.Name, n.Type)
				}

				// Finalization keeps the source MAC (hwaddr), which Incus accepts for a VM NIC only when it handles the NIC as bridged.
				if targetNet.NICType == api.INCUSNICTYPE_PHYSICAL {
					if !n.Managed && n.Type != "bridge" {
						return fmt.Errorf("Cannot use nictype %q with hwaddr on unmanaged target network %q (type %q). Set a network placement override to use a native bridge.", targetNet.NICType, n.Name, n.Type)
					}

					if n.Managed && n.Type == "bridge" && n.Config["bridge.driver"] == "openvswitch" {
						return fmt.Errorf("Cannot use nictype %q with hwaddr on managed Open vSwitch bridge %q. Set a network placement override to use nictype %q.", targetNet.NICType, n.Name, api.INCUSNICTYPE_BRIDGED)
					}
				}

				break
			}
		}

		if !exists {
			return fmt.Errorf("No network found with name %q on target %q in project %q", targetNet.Network, info.Name, placement.TargetProject)
		}
	}

	for _, pool := range placement.StoragePools {
		if !slices.Contains(info.StoragePools, pool) {
			return fmt.Errorf("No Storage pool found with name %q on target %q in project %q", pool, info.Name, placement.TargetProject)
		}
	}

	if !importDone && !hasMigrationNetwork {
		result, ok := info.DefaultProfileByProject[placement.TargetProject]
		if !ok {
			return fmt.Errorf("Cannot verify the migration worker's network interface in project %q on target %q. The target details contain no result for the effective default profile.", placement.TargetProject, placement.TargetName)
		}

		if result.Err != nil {
			return fmt.Errorf("Cannot verify the migration worker's network interface in project %q on target %q. Check that Migration Manager can read the effective default profile. Profile lookup failed: %w", placement.TargetProject, placement.TargetName, result.Err)
		}

		if !result.HasNIC {
			return fmt.Errorf("The migration worker would have no network interface in project %q on target %q. Add a NIC to the effective default profile or configure a migration network for this target and project before starting a batch.", placement.TargetProject, placement.TargetName)
		}
	}

	return nil
}
