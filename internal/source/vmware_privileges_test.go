package source

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi"
	"github.com/vmware/govmomi/find"
	"github.com/vmware/govmomi/session"
	"github.com/vmware/govmomi/simulator"
	"github.com/vmware/govmomi/vim25"
	"github.com/vmware/govmomi/vim25/methods"
	"github.com/vmware/govmomi/vim25/mo"
	"github.com/vmware/govmomi/vim25/soap"
	"github.com/vmware/govmomi/vim25/types"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/shared/api"
)

func TestVMReference(t *testing.T) {
	ref, ok := vmReference("VirtualMachine:vm-42")
	require.True(t, ok)
	require.Equal(t, types.ManagedObjectReference{Type: "VirtualMachine", Value: "vm-42"}, ref)

	for _, id := range []string{"", "vm-42", ":vm-42", "VirtualMachine:", "Datastore:vm-42", "virtualmachine:vm-42"} {
		_, ok := vmReference(id)
		require.False(t, ok, "Unexpected valid reference %q", id)
	}
}

func TestDatastoreName(t *testing.T) {
	require.Equal(t, "DS01", datastoreName("[DS01] a/b.vmdk"))
	require.Equal(t, "DS 02", datastoreName("[DS 02] a/[other].vmdk"))

	for _, path := range []string{"", "a/b.vmdk", "a/[DS01] b.vmdk", "[DS01", "[] a/b.vmdk"} {
		require.Empty(t, datastoreName(path), "Unexpected datastore for %q", path)
	}
}

func TestDiskDatastores(t *testing.T) {
	first := types.ManagedObjectReference{Type: "Datastore", Value: "datastore-2"}
	second := types.ManagedObjectReference{Type: "Datastore", Value: "datastore-1"}
	child := types.VirtualDeviceFileBackingInfo{FileName: "[snapshots] vm/disk-000001.vmdk", Datastore: &first}
	base := types.VirtualDeviceFileBackingInfo{FileName: "vm/disk.vmdk", Datastore: &second}
	want := []diskDatastore{{ref: first, name: "snapshots"}, {ref: second, name: "datastore-1"}}

	var flat1, flat2, seSparse, sparse1, sparse2 types.VirtualDisk
	flat1.Backing = &types.VirtualDiskFlatVer1BackingInfo{
		VirtualDeviceFileBackingInfo: child,
		Parent:                       &types.VirtualDiskFlatVer1BackingInfo{VirtualDeviceFileBackingInfo: base},
	}

	flat2.Backing = &types.VirtualDiskFlatVer2BackingInfo{
		VirtualDeviceFileBackingInfo: child,
		Parent:                       &types.VirtualDiskFlatVer2BackingInfo{VirtualDeviceFileBackingInfo: base},
	}

	seSparse.Backing = &types.VirtualDiskSeSparseBackingInfo{
		VirtualDeviceFileBackingInfo: child,
		Parent:                       &types.VirtualDiskSeSparseBackingInfo{VirtualDeviceFileBackingInfo: base},
	}

	sparse1.Backing = &types.VirtualDiskSparseVer1BackingInfo{
		VirtualDeviceFileBackingInfo: child,
		Parent:                       &types.VirtualDiskSparseVer1BackingInfo{VirtualDeviceFileBackingInfo: base},
	}

	sparse2.Backing = &types.VirtualDiskSparseVer2BackingInfo{
		VirtualDeviceFileBackingInfo: child,
		Parent:                       &types.VirtualDiskSparseVer2BackingInfo{VirtualDeviceFileBackingInfo: base},
	}

	for _, disk := range []*types.VirtualDisk{&flat1, &flat2, &seSparse, &sparse1, &sparse2} {
		t.Run(fmt.Sprintf("%T", disk.Backing), func(t *testing.T) {
			stores, unresolved := diskDatastores([]types.BaseVirtualDevice{disk})
			require.False(t, unresolved)
			require.Equal(t, want, stores)
		})
	}

	t.Run("LocalPMem and duplicates", func(t *testing.T) {
		var pmem types.VirtualDisk
		pmem.Backing = &types.VirtualDiskLocalPMemBackingInfo{
			VirtualDeviceFileBackingInfo: types.VirtualDeviceFileBackingInfo{FileName: "[other] vm/pmem", Datastore: &first},
		}

		stores, unresolved := diskDatastores([]types.BaseVirtualDevice{&pmem})
		require.False(t, unresolved)
		require.Equal(t, []diskDatastore{{ref: first, name: "other"}}, stores)

		stores, unresolved = diskDatastores([]types.BaseVirtualDevice{&flat2, &pmem, &sparse1})
		require.False(t, unresolved)
		require.Equal(t, want, stores)
	})

	t.Run("unsupported disks and other devices", func(t *testing.T) {
		var mapping, raw, partitioned, independent, shared types.VirtualDisk
		mapping.Backing = &types.VirtualDiskRawDiskMappingVer1BackingInfo{}
		raw.Backing = &types.VirtualDiskRawDiskVer2BackingInfo{}
		partitioned.Backing = &types.VirtualDiskPartitionedRawDiskVer2BackingInfo{}
		independent.Backing = &types.VirtualDiskFlatVer2BackingInfo{
			DiskMode: string(types.VirtualDiskModeIndependent_persistent),
		}

		shared.Backing = &types.VirtualDiskFlatVer2BackingInfo{Sharing: "sharingMultiWriter"}

		stores, unresolved := diskDatastores([]types.BaseVirtualDevice{
			flat2.GetVirtualDevice(), &mapping, &raw, &partitioned, &independent, &shared,
		})
		require.False(t, unresolved)
		require.Empty(t, stores)
		require.Empty(t, diskBackingFiles(&mapping))
	})

	t.Run("invalid parent datastore", func(t *testing.T) {
		for _, ref := range []*types.ManagedObjectReference{nil, {Type: "Datastore"}, {Type: "VirtualMachine", Value: "vm-1"}} {
			var disk types.VirtualDisk
			disk.Backing = &types.VirtualDiskFlatVer2BackingInfo{
				VirtualDeviceFileBackingInfo: child,
				Parent: &types.VirtualDiskFlatVer2BackingInfo{
					VirtualDeviceFileBackingInfo: types.VirtualDeviceFileBackingInfo{Datastore: ref},
				},
			}

			stores, unresolved := diskDatastores([]types.BaseVirtualDevice{&disk})
			require.True(t, unresolved)
			require.Equal(t, want[:1], stores)
		}
	})
}

func TestCollectVMDisks(t *testing.T) {
	faulted := types.ManagedObjectReference{Type: "VirtualMachine", Value: "vm-1"}
	healthy := types.ManagedObjectReference{Type: "VirtualMachine", Value: "vm-2"}
	noConfig := types.ManagedObjectReference{Type: "VirtualMachine", Value: "vm-3"}
	requested := map[types.ManagedObjectReference]bool{faulted: true, healthy: true, noConfig: true}
	returned := healthy
	returned.ServerGUID = "vc-1"
	store := types.ManagedObjectReference{Type: "Datastore", Value: "datastore-1", ServerGUID: "vc-1"}
	var disk types.VirtualDisk
	disk.Backing = &types.VirtualDiskFlatVer2BackingInfo{
		VirtualDeviceFileBackingInfo: types.VirtualDeviceFileBackingInfo{FileName: "[data] vm/disk.vmdk", Datastore: &store},
	}

	objects := []types.ObjectContent{
		{
			PropSet: []types.DynamicProperty{{
				Name: "config.hardware.device",
				Val:  types.ArrayOfVirtualDevice{VirtualDevice: []types.BaseVirtualDevice{&disk}},
			}},
			Obj: returned,
		},
		{
			MissingSet: []types.MissingProperty{{
				Path:  "config.hardware.device",
				Fault: types.LocalizedMethodFault{Fault: &types.NoPermission{}},
			}},
			Obj: faulted,
		},
		{Obj: noConfig},
	}

	disks, err := collectVMDisks(t.Context(), requested, objects, mo.ObjectContentToType)
	require.NoError(t, err)
	require.Equal(t, map[types.ManagedObjectReference]vmDisks{
		faulted:  {unresolved: true},
		healthy:  {stores: []diskDatastore{{ref: store, name: "data"}}},
		noConfig: {unresolved: true},
	}, disks)

	refs := []types.ManagedObjectReference{faulted, noConfig, healthy}
	require.Equal(t, []types.ManagedObjectReference{faulted, noConfig, healthy, store}, privilegeEntities(refs, disks))

	d := disks[faulted]
	download := privilegePair{entity: faulted, id: privVMGetFiles}
	answer := map[privilegePair]bool{download: true}
	got := evaluatePrivileges(faulted, "", d.stores, d.unresolved, answer)
	require.Equal(t, PrivilegeCheck{Outcome: PrivilegesIndeterminate, Detail: "could not determine all disk datastores"}, got)

	answer[download] = false
	got = evaluatePrivileges(faulted, "", d.stores, d.unresolved, answer)
	require.Equal(t, PrivilegesDenied, got.Outcome)
	require.Contains(t, got.Detail, privVMGetFiles)
}

func TestCollectVMDisksErrors(t *testing.T) {
	vm := types.ManagedObjectReference{Type: "VirtualMachine", Value: "vm-1"}
	other := types.ManagedObjectReference{Type: "VirtualMachine", Value: "vm-2"}
	requested := map[types.ManagedObjectReference]bool{vm: true}
	objects := []types.ObjectContent{{Obj: vm}, {Obj: other}}
	errDecode := errors.New("Unexpected decoder failure")
	decode := func(types.ObjectContent, ...bool) (any, error) {
		return nil, errDecode
	}

	disks, err := collectVMDisks(t.Context(), requested, objects[1:], decode)
	require.NoError(t, err)
	require.Empty(t, disks)

	_, err = collectVMDisks(t.Context(), requested, objects, decode)
	require.ErrorContains(t, err, "2 VMs, but 1 were asked")

	_, err = collectVMDisks(t.Context(), requested, objects[:1], decode)
	require.ErrorIs(t, err, errDecode)

	_, err = collectVMDisks(t.Context(), requested, objects[:1], func(types.ObjectContent, ...bool) (any, error) {
		return mo.Datastore{}, nil
	})
	require.ErrorContains(t, err, "got mo.Datastore")

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = collectVMDisks(ctx, requested, objects[:1], decode)
	require.ErrorIs(t, err, context.Canceled)
}

func TestPrivilegeReferenceKeys(t *testing.T) {
	vm := types.ManagedObjectReference{Type: "VirtualMachine", Value: "vm-1", ServerGUID: "vc-1"}
	sibling := types.ManagedObjectReference{Type: "VirtualMachine", Value: "vm-2"}
	store := types.ManagedObjectReference{Type: "Datastore", Value: "datastore-1", ServerGUID: "vc-1"}
	alias := store
	alias.ServerGUID = "vc-2"
	var disk types.VirtualDisk
	disk.Backing = &types.VirtualDiskFlatVer2BackingInfo{
		VirtualDeviceFileBackingInfo: types.VirtualDeviceFileBackingInfo{Datastore: &store},
		Parent: &types.VirtualDiskFlatVer2BackingInfo{
			VirtualDeviceFileBackingInfo: types.VirtualDeviceFileBackingInfo{Datastore: &alias},
		},
	}

	stores, unresolved := diskDatastores([]types.BaseVirtualDevice{&disk})
	require.False(t, unresolved)
	require.Equal(t, []diskDatastore{{ref: store, name: store.Value}}, stores)

	disks := map[types.ManagedObjectReference]vmDisks{
		refKey(vm): {stores: stores},
		sibling:    {stores: []diskDatastore{{ref: alias, name: alias.Value}}},
	}

	entities := privilegeEntities([]types.ManagedObjectReference{vm, sibling}, disks)
	require.Equal(t, []types.ManagedObjectReference{vm, sibling, store}, entities)

	returned := vm
	returned.ServerGUID = "vc-2"
	answer := []types.EntityPrivilege{
		{
			Entity:           types.ManagedObjectReference{Type: "Datastore", Value: "datastore-2"},
			PrivAvailability: []types.PrivilegeAvailability{{PrivId: privDatastoreBrowse, IsGranted: false}},
		},
		{
			Entity:           returned,
			PrivAvailability: []types.PrivilegeAvailability{{PrivId: privVMGetFiles, IsGranted: true}},
		},
		{
			PrivAvailability: []types.PrivilegeAvailability{
				{PrivId: privDatastoreBrowse, IsGranted: true},
				{PrivId: privDatastoreFiles, IsGranted: true},
			},
			Entity: alias,
		},
	}

	index := indexPrivilegeAnswer(entities, answer)
	require.Len(t, index, 3)
	require.Equal(t, PrivilegesGranted, evaluatePrivileges(vm, "", stores, false, index).Outcome)

	// A denial without a ServerGUID wins over the later grant for the same datastore.
	answer[0].Entity = types.ManagedObjectReference{Type: "Datastore", Value: store.Value}
	index = indexPrivilegeAnswer(entities, answer)
	got := evaluatePrivileges(vm, "", stores, false, index)
	require.Equal(t, PrivilegesDenied, got.Outcome)
	require.Contains(t, got.Detail, privDatastoreBrowse)
}

func TestEvaluatePrivileges(t *testing.T) {
	vm := types.ManagedObjectReference{Type: "VirtualMachine", Value: "vm-7"}
	a := types.ManagedObjectReference{Type: "Datastore", Value: "datastore-2"}
	b := types.ManagedObjectReference{Type: "Datastore", Value: "datastore-1"}
	stores := []diskDatastore{{ref: a, name: "alpha"}, {ref: b, name: "beta"}}
	browseA := privilegePair{entity: a, id: privDatastoreBrowse}
	filesA := privilegePair{entity: a, id: privDatastoreFiles}
	browseB := privilegePair{entity: b, id: privDatastoreBrowse}
	filesB := privilegePair{entity: b, id: privDatastoreFiles}
	download := privilegePair{entity: vm, id: privVMGetFiles}
	grants := map[privilegePair]bool{browseA: true, filesA: true, browseB: true, filesB: true, download: true}

	const (
		browseAItem = `Datastore.Browse (Datastore > Browse datastore) on datastore "alpha"`
		filesAItem  = `Datastore.FileManagement (Datastore > Low level file operations) on datastore "alpha"`
		browseBItem = `Datastore.Browse (Datastore > Browse datastore) on datastore "beta"`
		vmItem      = `VirtualMachine.Provisioning.GetVmFiles (Virtual machine > Provisioning > Allow virtual machine download) on VM "/dc/vm/app"`
	)

	check := func(unresolved bool, denials ...privilegePair) PrivilegeCheck {
		answer := maps.Clone(grants)
		for _, pair := range denials {
			answer[pair] = false
		}

		return evaluatePrivileges(vm, "/dc/vm/app", stores, unresolved, answer)
	}

	denied := func(items string) PrivilegeCheck {
		return PrivilegeCheck{Outcome: PrivilegesDenied, Detail: "OpenVDDK needs " + items}
	}

	granted := PrivilegeCheck{Outcome: PrivilegesGranted}
	unresolved := PrivilegeCheck{Outcome: PrivilegesIndeterminate, Detail: "could not determine all disk datastores"}
	missing := PrivilegeCheck{Outcome: PrivilegesIndeterminate, Detail: "vCenter gave no answer for a needed privilege"}

	require.Equal(t, granted, check(false))
	require.Equal(t, denied(browseBItem), check(false, browseB))
	require.Equal(t, denied(vmItem), check(false, download))
	require.Equal(t, denied(filesAItem+"; "+vmItem), check(false, download, filesA))
	require.Equal(t, denied(browseAItem+"; "+filesAItem+"; "+browseBItem), check(false, browseB, filesA, browseA))
	require.Equal(t, unresolved, check(true))
	require.Equal(t, denied(filesAItem), check(true, filesA))
	require.Equal(t, granted, check(false, privilegePair{entity: vm, id: privDatastoreBrowse}, privilegePair{entity: a, id: privVMGetFiles}))

	partial := maps.Clone(grants)
	delete(partial, browseB)
	require.Equal(t, missing, evaluatePrivileges(vm, "", stores, false, partial))
	require.Equal(t, unresolved, evaluatePrivileges(vm, "", stores, true, partial))
	partial[filesA] = false
	require.Equal(t, denied(filesAItem), evaluatePrivileges(vm, "", stores, false, partial))

	allow := types.EntityPrivilege{
		Entity:           vm,
		PrivAvailability: []types.PrivilegeAvailability{{PrivId: privVMGetFiles, IsGranted: true}},
	}

	deny := types.EntityPrivilege{
		Entity:           vm,
		PrivAvailability: []types.PrivilegeAvailability{{PrivId: privVMGetFiles, IsGranted: false}},
	}

	entities := []types.ManagedObjectReference{vm}
	require.Equal(t, granted, evaluatePrivileges(vm, "", nil, false, indexPrivilegeAnswer(entities, []types.EntityPrivilege{allow})))
	require.Equal(t, missing, evaluatePrivileges(vm, "", nil, false, nil))
	for _, answer := range [][]types.EntityPrivilege{{allow, deny}, {deny, allow}} {
		got := evaluatePrivileges(vm, "", nil, true, indexPrivilegeAnswer(entities, answer))
		require.Equal(t, denied(`VirtualMachine.Provisioning.GetVmFiles (Virtual machine > Provisioning > Allow virtual machine download) on VM "vm-7"`), got)
	}
}

func TestPrivilegeBounds(t *testing.T) {
	// A backing chain longer than maxBackingChain makes the disk unresolved.
	ds := types.ManagedObjectReference{Type: "Datastore", Value: "datastore-1"}
	var chain *types.VirtualDiskFlatVer2BackingInfo
	for i := 0; i <= maxBackingChain; i++ {
		chain = &types.VirtualDiskFlatVer2BackingInfo{
			VirtualDeviceFileBackingInfo: types.VirtualDeviceFileBackingInfo{FileName: "[ds1] vm/disk.vmdk", Datastore: &ds},
			Parent:                       chain,
		}
	}

	var disk types.VirtualDisk
	disk.Backing = chain
	require.Len(t, diskBackingFiles(&disk), maxBackingChain+1)
	stores, unresolved := diskDatastores([]types.BaseVirtualDevice{&disk})
	require.True(t, unresolved)
	require.Equal(t, []diskDatastore{{ref: ds, name: "ds1"}}, stores)

	// A chain of exactly maxBackingChain links is complete.
	disk.Backing = chain.Parent
	require.Len(t, diskBackingFiles(&disk), maxBackingChain)
	_, unresolved = diskDatastores([]types.BaseVirtualDevice{&disk})
	require.False(t, unresolved)

	// A denial names at most maxDeniedItems privileges.
	vm := types.ManagedObjectReference{Type: "VirtualMachine", Value: "vm-1"}
	stores = nil
	answer := map[privilegePair]bool{{entity: vm, id: privVMGetFiles}: true}
	for i := 0; i < 12; i++ {
		ref := types.ManagedObjectReference{Type: "Datastore", Value: fmt.Sprintf("datastore-%d", i)}
		stores = append(stores, diskDatastore{ref: ref, name: ref.Value})
		answer[privilegePair{entity: ref, id: privDatastoreBrowse}] = false
		answer[privilegePair{entity: ref, id: privDatastoreFiles}] = false
	}

	check := evaluatePrivileges(vm, "vm1", stores, false, answer)
	require.Equal(t, PrivilegesDenied, check.Outcome)
	require.Equal(t, maxDeniedItems, strings.Count(check.Detail, "; ")) // 10 items and the remainder note
	require.True(t, strings.HasSuffix(check.Detail, "; and 14 more"), check.Detail)

	// The denial text is limited to maxDetailBytes.
	long := []diskDatastore{}
	longAnswer := map[privilegePair]bool{{entity: vm, id: privVMGetFiles}: true}
	for i := 0; i < maxDeniedItems; i++ {
		ref := types.ManagedObjectReference{Type: "Datastore", Value: fmt.Sprintf("datastore-long-%d", i)}
		long = append(long, diskDatastore{ref: ref, name: strings.Repeat("x", 1000)})
		longAnswer[privilegePair{entity: ref, id: privDatastoreBrowse}] = false
		longAnswer[privilegePair{entity: ref, id: privDatastoreFiles}] = true
	}

	check = evaluatePrivileges(vm, "vm1", long, false, longAnswer)
	require.Equal(t, PrivilegesDenied, check.Outcome)
	require.LessOrEqual(t, len(check.Detail), maxDetailBytes)
	require.Contains(t, check.Detail, strings.Repeat("x", maxNameBytes)+"...")
	require.NotContains(t, check.Detail, strings.Repeat("x", maxNameBytes+1))
	require.True(t, strings.HasSuffix(check.Detail, "..."))

	// A VM with too many devices counts as unresolved.
	many := make([]types.BaseVirtualDevice, maxVMDevices+1)
	for i := range many {
		many[i] = &types.VirtualE1000{}
	}

	manyStores, unresolved := diskDatastores(many)
	require.Empty(t, manyStores)
	require.True(t, unresolved)
	_, unresolved = diskDatastores(many[:maxVMDevices])
	require.False(t, unresolved)

	// An answer that is larger than the request can give is refused.
	three := []types.PrivilegeAvailability{{PrivId: privDatastoreBrowse}, {PrivId: privDatastoreFiles}, {PrivId: privVMGetFiles}}
	require.NoError(t, checkAnswerSize(1, []types.EntityPrivilege{{Entity: vm, PrivAvailability: three}}))
	require.ErrorContains(t, checkAnswerSize(1, []types.EntityPrivilege{{Entity: vm}, {Entity: vm}}), "2 entities, but 1 were asked")
	require.NoError(t, checkAnswerSize(1, []types.EntityPrivilege{{Entity: vm, PrivAvailability: make([]types.PrivilegeAvailability, maxPrivilegeEntries)}}))
	require.ErrorContains(t, checkAnswerSize(1, []types.EntityPrivilege{{Entity: vm, PrivAvailability: make([]types.PrivilegeAvailability, maxPrivilegeEntries+1)}}), "17 privilege entries")

	// Privileges that were not asked for are not indexed.
	index := indexPrivilegeAnswer([]types.ManagedObjectReference{vm}, []types.EntityPrivilege{{
		Entity:           vm,
		PrivAvailability: []types.PrivilegeAvailability{{PrivId: "System.View", IsGranted: false}, {PrivId: privVMGetFiles, IsGranted: true}},
	}})
	require.Equal(t, map[privilegePair]bool{{entity: vm, id: privVMGetFiles}: true}, index)
}

func TestCheckDiskLibraryPrivilegesNoCall(t *testing.T) {
	ctx := context.Background()
	s := &InternalVMwareSource{}
	instances := migration.Instances{
		{UUID: uuid.UUID{1}, Properties: api.InstanceProperties{SourceSpecificID: "vm-1"}},
		{UUID: uuid.UUID{2}, Properties: api.InstanceProperties{SourceSpecificID: "VirtualMachine:vm-2"}},
	}

	_, err := s.CheckDiskLibraryPrivileges(ctx, "vmware", instances)
	require.Error(t, err)

	// A nil client makes an unexpected vCenter call fail immediately.
	s.isConnected = true
	checks, err := s.CheckDiskLibraryPrivileges(ctx, "vmware", instances)
	require.NoError(t, err)
	require.Equal(t, map[uuid.UUID]PrivilegeCheck{
		instances[0].UUID: {Outcome: PrivilegesGranted},
		instances[1].UUID: {Outcome: PrivilegesGranted},
	}, checks)

	checks, err = s.CheckDiskLibraryPrivileges(ctx, "openvddk", instances[:1])
	require.NoError(t, err)
	require.Equal(t, map[uuid.UUID]PrivilegeCheck{
		instances[0].UUID: {Outcome: PrivilegesIndeterminate, Detail: `the VM reference "vm-1" is not valid`},
	}, checks)

	checks, err = s.CheckDiskLibraryPrivileges(ctx, "openvddk", nil)
	require.NoError(t, err)
	require.Empty(t, checks)
}

// privilegeRecorder records the HasUserPrivilegeOnEntities requests that pass through a vim25 client.
type privilegeRecorder struct {
	soap.RoundTripper
	requests []*types.HasUserPrivilegeOnEntities
}

func (r *privilegeRecorder) RoundTrip(ctx context.Context, req, res soap.HasFault) error {
	body, ok := req.(*methods.HasUserPrivilegeOnEntitiesBody)
	if ok {
		r.requests = append(r.requests, body.Req)
	}

	return r.RoundTripper.RoundTrip(ctx, req, res)
}

func TestCheckDiskLibraryPrivilegesSimulator(t *testing.T) {
	simulator.Test(func(ctx context.Context, c *vim25.Client) {
		recorder := &privilegeRecorder{RoundTripper: c.RoundTripper}
		c.RoundTripper = recorder

		s := &InternalVMwareSource{}
		s.govmomiClient = &govmomi.Client{Client: c, SessionManager: session.NewManager(c)}
		s.isConnected = true

		vms, err := find.NewFinder(c).VirtualMachineList(ctx, "*")
		require.NoError(t, err)
		require.GreaterOrEqual(t, len(vms), 2)

		instances := make(migration.Instances, 0, 2)
		for _, vm := range vms[:2] {
			instances = append(instances, migration.Instance{UUID: uuid.New(), Properties: api.InstanceProperties{SourceSpecificID: vm.Reference().String(), Location: vm.InventoryPath}})
		}

		bad := migration.Instance{UUID: uuid.New(), Properties: api.InstanceProperties{SourceSpecificID: "vm-1"}}
		instances = append(instances, bad)

		// The VMware library has no privilege list: no vCenter call.
		results, err := s.CheckDiskLibraryPrivileges(ctx, api.DISKLIBRARY_VMWARE, instances)
		require.NoError(t, err)
		require.Len(t, results, 3)
		for _, r := range results {
			require.Equal(t, PrivilegesGranted, r.Outcome)
		}

		require.Empty(t, recorder.requests)

		results, err = s.CheckDiskLibraryPrivileges(ctx, api.DISKLIBRARY_OPENVDDK, instances)
		require.NoError(t, err)
		require.Len(t, results, 3)
		require.Equal(t, PrivilegeCheck{Outcome: PrivilegesGranted}, results[instances[0].UUID])
		require.Equal(t, PrivilegeCheck{Outcome: PrivilegesGranted}, results[instances[1].UUID])
		require.Equal(t, PrivilegesIndeterminate, results[bad.UUID].Outcome)

		// One request, for the session user, with each VM and datastore once and the three privileges.
		require.Len(t, recorder.requests, 1)
		req := recorder.requests[0]
		userSession, err := s.govmomiClient.SessionManager.UserSession(ctx)
		require.NoError(t, err)
		require.Equal(t, userSession.UserName, req.UserName)
		require.Equal(t, []string{privDatastoreBrowse, privDatastoreFiles, privVMGetFiles}, req.PrivId)
		require.Equal(t, vms[0].Reference(), req.Entities[0])
		require.Equal(t, vms[1].Reference(), req.Entities[1])
		seen := map[types.ManagedObjectReference]bool{}
		datastores := 0
		for _, e := range req.Entities {
			require.False(t, seen[e], "entity %v sent twice", e)
			seen[e] = true
			if e.Type == "Datastore" {
				datastores++
			}
		}

		require.Positive(t, datastores)

		missing := migration.Instance{UUID: uuid.New(), Properties: api.InstanceProperties{SourceSpecificID: "VirtualMachine:vm-424242"}}
		notFound := PrivilegeCheck{Outcome: PrivilegesIndeterminate, Detail: "the VM was not found in vCenter"}
		recorder.requests = nil
		results, err = s.CheckDiskLibraryPrivileges(ctx, api.DISKLIBRARY_OPENVDDK, migration.Instances{instances[0], missing, instances[1]})
		require.NoError(t, err)
		require.Equal(t, map[uuid.UUID]PrivilegeCheck{
			instances[0].UUID: {Outcome: PrivilegesGranted},
			missing.UUID:      notFound,
			instances[1].UUID: {Outcome: PrivilegesGranted},
		}, results)
		require.Len(t, recorder.requests, 1)
		require.Equal(t, req.Entities, recorder.requests[0].Entities)

		// With no returned VMs even the session lookup must be skipped.
		other := migration.Instance{UUID: uuid.New(), Properties: api.InstanceProperties{SourceSpecificID: "VirtualMachine:vm-424243"}}
		recorder.requests = nil
		s.govmomiClient.SessionManager = nil
		results, err = s.CheckDiskLibraryPrivileges(ctx, api.DISKLIBRARY_OPENVDDK, migration.Instances{missing, other})
		require.NoError(t, err)
		require.Equal(t, map[uuid.UUID]PrivilegeCheck{missing.UUID: notFound, other.UUID: notFound}, results)
		require.Empty(t, recorder.requests)

		// Only invalid references: no vCenter call.
		recorder.requests = nil
		results, err = s.CheckDiskLibraryPrivileges(ctx, api.DISKLIBRARY_OPENVDDK, migration.Instances{bad})
		require.NoError(t, err)
		require.Equal(t, PrivilegesIndeterminate, results[bad.UUID].Outcome)
		require.Empty(t, recorder.requests)

		// Not connected.
		s.isConnected = false
		_, err = s.CheckDiskLibraryPrivileges(ctx, api.DISKLIBRARY_OPENVDDK, instances)
		require.Error(t, err)
	})
}

func TestCollectVMDisksDuplicateRecords(t *testing.T) {
	vm := types.ManagedObjectReference{Type: "VirtualMachine", Value: "vm-1"}
	omitted := types.ManagedObjectReference{Type: "VirtualMachine", Value: "vm-2"}
	requested := map[types.ManagedObjectReference]bool{vm: true, omitted: true}
	store := types.ManagedObjectReference{Type: "Datastore", Value: "datastore-1"}
	var disk types.VirtualDisk
	disk.Backing = &types.VirtualDiskFlatVer2BackingInfo{
		VirtualDeviceFileBackingInfo: types.VirtualDeviceFileBackingInfo{FileName: "[data] vm/disk.vmdk", Datastore: &store},
	}

	withDisk := types.ObjectContent{
		Obj:     vm,
		PropSet: []types.DynamicProperty{{Name: "config.hardware.device", Val: types.ArrayOfVirtualDevice{VirtualDevice: []types.BaseVirtualDevice{&disk}}}},
	}

	other := vm
	other.ServerGUID = "vc-1"
	noDisks := types.ObjectContent{Obj: other, PropSet: []types.DynamicProperty{{Name: "config.hardware.device", Val: types.ArrayOfVirtualDevice{}}}}
	faulted := types.ObjectContent{Obj: other, MissingSet: []types.MissingProperty{{Path: "config.hardware.device", Fault: types.LocalizedMethodFault{Fault: &types.NoPermission{}}}}}

	// Two records for one VM (also with another ServerGUID) are refused in both orders, before either is used.
	for _, objects := range [][]types.ObjectContent{{withDisk, noDisks}, {noDisks, withDisk}, {faulted, withDisk}, {withDisk, faulted}} {
		_, err := collectVMDisks(t.Context(), requested, objects, mo.ObjectContentToType)
		require.ErrorContains(t, err, `vCenter returned VM "vm-1" twice`)
	}
}
