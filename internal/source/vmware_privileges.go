package source

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"
	"github.com/vmware/govmomi/object"
	"github.com/vmware/govmomi/property"
	"github.com/vmware/govmomi/vim25/mo"
	"github.com/vmware/govmomi/vim25/types"

	"github.com/FuturFusion/migration-manager/internal/migratekit/vmware"
	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// PrivilegeOutcome is the result of a check of the vCenter privileges that a disk library needs.
type PrivilegeOutcome string

const (
	// PrivilegesGranted means vCenter confirmed every needed privilege.
	PrivilegesGranted PrivilegeOutcome = "granted"

	// PrivilegesDenied means vCenter confirmed that at least one needed privilege is missing.
	PrivilegesDenied PrivilegeOutcome = "denied"

	// PrivilegesIndeterminate means the check gave no complete answer.
	PrivilegesIndeterminate PrivilegeOutcome = "indeterminate"
)

// PrivilegeCheck is the result of the privilege check for one instance.
// Detail lists the missing privileges for PrivilegesDenied and the reason for PrivilegesIndeterminate.
type PrivilegeCheck struct {
	Outcome PrivilegeOutcome
	Detail  string
}

// PrivilegeChecker is implemented by sources that can check the vCenter privileges that a disk library needs.
type PrivilegeChecker interface {
	// CheckDiskLibraryPrivileges needs a connected source. An error means that no instance could be checked.
	CheckDiskLibraryPrivileges(ctx context.Context, library api.DiskLibrary, instances migration.Instances) (map[uuid.UUID]PrivilegeCheck, error)
}

var _ PrivilegeChecker = &InternalVMwareSource{}

const (
	privDatastoreBrowse = "Datastore.Browse"
	privDatastoreFiles  = "Datastore.FileManagement"
	privVMGetFiles      = "VirtualMachine.Provisioning.GetVmFiles"
)

var privilegeLabels = map[string]string{
	privDatastoreBrowse: "Datastore > Browse datastore",
	privDatastoreFiles:  "Datastore > Low level file operations",
	privVMGetFiles:      "Virtual machine > Provisioning > Allow virtual machine download",
}

// privilegePair is one privilege on one managed entity.
type privilegePair struct {
	entity types.ManagedObjectReference
	id     string
}

// diskDatastore is a datastore that holds a file of a disk, with the name that the file name gives it.
type diskDatastore struct {
	ref  types.ManagedObjectReference
	name string
}

type vmDisks struct {
	stores     []diskDatastore
	unresolved bool
}

type vmObjectDecoder func(types.ObjectContent, ...bool) (any, error)

// refKey ignores ServerGUID when matching references within one vCenter.
func refKey(ref types.ManagedObjectReference) types.ManagedObjectReference {
	return types.ManagedObjectReference{Type: ref.Type, Value: ref.Value}
}

// vmReference parses an instance's source-specific ID, written as "VirtualMachine:<value>".
func vmReference(id string) (types.ManagedObjectReference, bool) {
	var ref types.ManagedObjectReference
	if !ref.FromString(id) || ref.Type != "VirtualMachine" || ref.Value == "" {
		return types.ManagedObjectReference{}, false
	}

	return ref, true
}

// datastoreName returns the datastore name of a file name written as "[name] path".
func datastoreName(fileName string) string {
	rest, ok := strings.CutPrefix(fileName, "[")
	if !ok {
		return ""
	}

	name, _, ok := strings.Cut(rest, "]")
	if !ok {
		return ""
	}

	return name
}

// maxBackingChain is the longest backing chain that is followed. A longer chain ends with an entry without a
// datastore, so that the disk counts as unresolved.
const maxBackingChain = 256

// maxDeniedItems is the number of missing privileges that a denial names.
const maxDeniedItems = 10

// maxDetailBytes limits the length of a denial text.
const maxDetailBytes = 2048

// maxVMDevices is the longest device list of one VM that is checked. A VM with more devices counts as unresolved.
const maxVMDevices = 1024

// maxPrivilegeEntries is the largest number of privilege entries that vCenter can give for one entity.
const maxPrivilegeEntries = 16

// diskBackingFiles returns the file backing of a disk and of each of its parents.
// It handles the backing types that vmware.IsSupportedDisk accepts.
func diskBackingFiles(disk *types.VirtualDisk) []*types.VirtualDeviceFileBackingInfo {
	files := []*types.VirtualDeviceFileBackingInfo{}
	switch b := disk.Backing.(type) {
	case *types.VirtualDiskFlatVer1BackingInfo:
		for p := b; p != nil; p = p.Parent {
			if len(files) == maxBackingChain {
				return append(files, &types.VirtualDeviceFileBackingInfo{})
			}

			files = append(files, p.GetVirtualDeviceFileBackingInfo())
		}

	case *types.VirtualDiskFlatVer2BackingInfo:
		for p := b; p != nil; p = p.Parent {
			if len(files) == maxBackingChain {
				return append(files, &types.VirtualDeviceFileBackingInfo{})
			}

			files = append(files, p.GetVirtualDeviceFileBackingInfo())
		}

	case *types.VirtualDiskSeSparseBackingInfo:
		for p := b; p != nil; p = p.Parent {
			if len(files) == maxBackingChain {
				return append(files, &types.VirtualDeviceFileBackingInfo{})
			}

			files = append(files, p.GetVirtualDeviceFileBackingInfo())
		}

	case *types.VirtualDiskSparseVer1BackingInfo:
		for p := b; p != nil; p = p.Parent {
			if len(files) == maxBackingChain {
				return append(files, &types.VirtualDeviceFileBackingInfo{})
			}

			files = append(files, p.GetVirtualDeviceFileBackingInfo())
		}

	case *types.VirtualDiskSparseVer2BackingInfo:
		for p := b; p != nil; p = p.Parent {
			if len(files) == maxBackingChain {
				return append(files, &types.VirtualDeviceFileBackingInfo{})
			}

			files = append(files, p.GetVirtualDeviceFileBackingInfo())
		}

	case *types.VirtualDiskLocalPMemBackingInfo:
		files = append(files, b.GetVirtualDeviceFileBackingInfo())
	}

	return files
}

// diskDatastores returns the datastores that hold the files of the disks that Migration Manager migrates, in the order
// they are first seen. Unresolved is true when a file of such a disk has no datastore reference, or when the VM has
// more than maxVMDevices devices.
func diskDatastores(devices []types.BaseVirtualDevice) ([]diskDatastore, bool) {
	if len(devices) > maxVMDevices {
		return nil, true
	}

	stores := []diskDatastore{}
	seen := map[types.ManagedObjectReference]bool{}
	unresolved := false
	for _, dev := range devices {
		disk, ok := dev.(*types.VirtualDisk)
		if !ok || disk == nil {
			continue
		}

		_, _, err := vmware.IsSupportedDisk(disk)
		if err != nil {
			continue
		}

		files := diskBackingFiles(disk)
		if len(files) == 0 {
			unresolved = true
			continue
		}

		for _, f := range files {
			if f.Datastore == nil || f.Datastore.Type != "Datastore" || f.Datastore.Value == "" {
				unresolved = true
				continue
			}

			key := refKey(*f.Datastore)
			if seen[key] {
				continue
			}

			seen[key] = true
			name := datastoreName(f.FileName)
			if name == "" {
				name = f.Datastore.Value
			}

			stores = append(stores, diskDatastore{ref: *f.Datastore, name: name})
		}
	}

	return stores, unresolved
}

// collectVMDisks indexes only returned VMs. A property fault leaves the VM in the privilege check.
func collectVMDisks(ctx context.Context, requested map[types.ManagedObjectReference]bool, objects []types.ObjectContent, decode vmObjectDecoder) (map[types.ManagedObjectReference]vmDisks, error) {
	if len(objects) > len(requested) {
		return nil, fmt.Errorf("Invalid response: vCenter returned %d VMs, but %d were asked", len(objects), len(requested))
	}

	disksByVM := make(map[types.ManagedObjectReference]vmDisks, len(objects))
	for _, obj := range objects {
		err := ctx.Err()
		if err != nil {
			return nil, err
		}

		key := refKey(obj.Obj)
		if !requested[key] {
			continue
		}

		// A second record for one VM could replace what the first one showed: refuse the answer.
		_, seen := disksByVM[key]
		if seen {
			return nil, fmt.Errorf("Invalid response: vCenter returned VM %q twice", obj.Obj.Value)
		}

		if len(obj.MissingSet) > 0 {
			disksByVM[key] = vmDisks{unresolved: true}
			continue
		}

		value, err := decode(obj)
		if err != nil {
			return nil, fmt.Errorf("Failed to decode the disks of VM %q: %w", obj.Obj.Value, err)
		}

		vm, ok := value.(mo.VirtualMachine)
		if !ok {
			return nil, fmt.Errorf("Expected a virtual machine for %q, got %T", obj.Obj.Value, value)
		}

		if vm.Config == nil {
			disksByVM[key] = vmDisks{unresolved: true}
			continue
		}

		stores, unresolved := diskDatastores(vm.Config.Hardware.Device)
		disksByVM[key] = vmDisks{stores: stores, unresolved: unresolved}
	}

	return disksByVM, nil
}

// privilegeEntities lists returned VMs in request order, then their datastores in first-seen order.
func privilegeEntities(vmRefs []types.ManagedObjectReference, disksByVM map[types.ManagedObjectReference]vmDisks) []types.ManagedObjectReference {
	entities := make([]types.ManagedObjectReference, 0, len(vmRefs))
	for _, ref := range vmRefs {
		_, ok := disksByVM[refKey(ref)]
		if ok {
			entities = append(entities, ref)
		}
	}

	seen := map[types.ManagedObjectReference]bool{}
	for _, ref := range vmRefs {
		for _, store := range disksByVM[refKey(ref)].stores {
			key := refKey(store.ref)
			if seen[key] {
				continue
			}

			seen[key] = true
			entities = append(entities, store.ref)
		}
	}

	return entities
}

// indexPrivilegeAnswer indexes only requested entities. A false answer wins over a true one.
func indexPrivilegeAnswer(entities []types.ManagedObjectReference, answer []types.EntityPrivilege) map[privilegePair]bool {
	requested := make(map[types.ManagedObjectReference]bool, len(entities))
	for _, ref := range entities {
		requested[refKey(ref)] = true
	}

	index := map[privilegePair]bool{}
	for _, e := range answer {
		entity := refKey(e.Entity)
		if !requested[entity] {
			continue
		}

		for _, p := range e.PrivAvailability {
			_, needed := privilegeLabels[p.PrivId]
			if !needed {
				continue
			}

			key := privilegePair{entity: entity, id: p.PrivId}
			granted, ok := index[key]
			if ok && !granted {
				continue
			}

			index[key] = p.IsGranted
		}
	}

	return index
}

// maxNameBytes limits a datastore or VM name in a denial text.
const maxNameBytes = 256

// shortName returns the name, cut to maxNameBytes.
func shortName(name string) string {
	if len(name) <= maxNameBytes {
		return name
	}

	return strings.ToValidUTF8(name[:maxNameBytes], "") + "..."
}

// checkAnswerSize refuses a vCenter answer that is larger than the request can give.
func checkAnswerSize(asked int, answer []types.EntityPrivilege) error {
	if len(answer) > asked {
		return fmt.Errorf("vCenter answered for %d entities, but %d were asked", len(answer), asked)
	}

	for _, e := range answer {
		if len(e.PrivAvailability) > maxPrivilegeEntries {
			return fmt.Errorf("vCenter gave %d privilege entries for one entity", len(e.PrivAvailability))
		}
	}

	return nil
}

// evaluatePrivileges decides the result for one VM from vCenter's indexed answer. Only the denials that the
// text names are formatted.
func evaluatePrivileges(vm types.ManagedObjectReference, vmName string, stores []diskDatastore, unresolved bool, answer map[privilegePair]bool) PrivilegeCheck {
	denied := []string{}
	more := 0
	missing := false
	check := func(pair privilegePair, where func() string) {
		pair.entity = refKey(pair.entity)
		granted, ok := answer[pair]
		if !ok {
			missing = true
			return
		}

		if granted {
			return
		}

		if len(denied) == maxDeniedItems {
			more++
			return
		}

		denied = append(denied, fmt.Sprintf("%s (%s) %s", pair.id, privilegeLabels[pair.id], where()))
	}

	for _, s := range stores {
		where := func() string { return fmt.Sprintf("on datastore %q", shortName(s.name)) }
		check(privilegePair{entity: s.ref, id: privDatastoreBrowse}, where)
		check(privilegePair{entity: s.ref, id: privDatastoreFiles}, where)
	}

	check(privilegePair{entity: vm, id: privVMGetFiles}, func() string { return fmt.Sprintf("on VM %q", shortName(cmp.Or(vmName, vm.Value))) })

	if more > 0 {
		denied = append(denied, fmt.Sprintf("and %d more", more))
	}

	if len(denied) > 0 {
		detail := "OpenVDDK needs " + strings.Join(denied, "; ")
		if len(detail) > maxDetailBytes {
			detail = strings.ToValidUTF8(detail[:maxDetailBytes-3], "") + "..."
		}

		return PrivilegeCheck{Outcome: PrivilegesDenied, Detail: detail}
	}

	if unresolved {
		return PrivilegeCheck{Outcome: PrivilegesIndeterminate, Detail: "could not determine all disk datastores"}
	}

	if missing {
		return PrivilegeCheck{Outcome: PrivilegesIndeterminate, Detail: "vCenter gave no answer for a needed privilege"}
	}

	return PrivilegeCheck{Outcome: PrivilegesGranted}
}

// CheckDiskLibraryPrivileges asks vCenter whether the source user holds the privileges that the disk library needs to
// read the disks of each instance: Browse datastore and Low level file operations on each datastore that holds a disk
// file, and Allow virtual machine download on the VM. Only OpenVDDK has such a list.
func (s *InternalVMwareSource) CheckDiskLibraryPrivileges(ctx context.Context, library api.DiskLibrary, instances migration.Instances) (map[uuid.UUID]PrivilegeCheck, error) {
	if !s.isConnected {
		return nil, fmt.Errorf("Not connected to endpoint %q", s.Endpoint)
	}

	results := make(map[uuid.UUID]PrivilegeCheck, len(instances))
	if library != api.DISKLIBRARY_OPENVDDK {
		for _, inst := range instances {
			results[inst.UUID] = PrivilegeCheck{Outcome: PrivilegesGranted}
		}

		return results, nil
	}

	vmRefs := []types.ManagedObjectReference{}
	refByInstance := map[uuid.UUID]types.ManagedObjectReference{}
	locationByInstance := map[uuid.UUID]string{}
	seenVM := map[types.ManagedObjectReference]bool{}
	for _, inst := range instances {
		ref, ok := vmReference(inst.Properties.SourceSpecificID)
		if !ok {
			results[inst.UUID] = PrivilegeCheck{Outcome: PrivilegesIndeterminate, Detail: fmt.Sprintf("the VM reference %q is not valid", inst.Properties.SourceSpecificID)}
			continue
		}

		refByInstance[inst.UUID] = ref
		locationByInstance[inst.UUID] = inst.Properties.Location
		key := refKey(ref)
		if !seenVM[key] {
			seenVM[key] = true
			vmRefs = append(vmRefs, ref)
		}
	}

	if len(vmRefs) == 0 {
		return results, nil
	}

	objectSet := make([]types.ObjectSpec, len(vmRefs))
	for i, ref := range vmRefs {
		objectSet[i] = types.ObjectSpec{Obj: ref, Skip: types.NewBool(false)}
	}

	res, err := property.DefaultCollector(s.govmomiClient.Client).RetrieveProperties(ctx, types.RetrieveProperties{
		SpecSet: []types.PropertyFilterSpec{{
			ObjectSet:                     objectSet,
			PropSet:                       []types.PropertySpec{{Type: "VirtualMachine", PathSet: []string{"config.hardware.device"}}},
			ReportMissingObjectsInResults: types.NewBool(true),
		}},
	})
	if err != nil {
		return nil, fmt.Errorf("Failed to get the disks of the VMs: %w", err)
	}

	disksByVM, err := collectVMDisks(ctx, seenVM, res.Returnval, mo.ObjectContentToType)
	if err != nil {
		return nil, err
	}

	entities := privilegeEntities(vmRefs, disksByVM)
	var index map[privilegePair]bool
	if len(entities) > 0 {
		userSession, err := s.govmomiClient.SessionManager.UserSession(ctx)
		if err != nil {
			return nil, fmt.Errorf("Failed to get the user session: %w", err)
		}

		if userSession == nil {
			return nil, errors.New("Failed to get the user session: not logged in")
		}

		answer, err := object.NewAuthorizationManager(s.govmomiClient.Client).HasUserPrivilegeOnEntities(ctx, entities, userSession.UserName, []string{privDatastoreBrowse, privDatastoreFiles, privVMGetFiles})
		if err != nil {
			return nil, fmt.Errorf("Failed to check the privileges of %q: %w", userSession.UserName, err)
		}

		err = checkAnswerSize(len(entities), answer)
		if err != nil {
			return nil, err
		}

		index = indexPrivilegeAnswer(entities, answer)
	}

	for instUUID, ref := range refByInstance {
		err := ctx.Err()
		if err != nil {
			return nil, err
		}

		disks, ok := disksByVM[refKey(ref)]
		if !ok {
			results[instUUID] = PrivilegeCheck{Outcome: PrivilegesIndeterminate, Detail: "the VM was not found in vCenter"}
			continue
		}

		results[instUUID] = evaluatePrivileges(ref, locationByInstance[instUUID], disks.stores, disks.unresolved, index)
	}

	return results, nil
}
