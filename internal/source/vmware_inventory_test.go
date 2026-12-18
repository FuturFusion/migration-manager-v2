package source

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi"
	"github.com/vmware/govmomi/find"
	"github.com/vmware/govmomi/object"
	"github.com/vmware/govmomi/simulator"
	"github.com/vmware/govmomi/vim25"
	"github.com/vmware/govmomi/vim25/methods"
	"github.com/vmware/govmomi/vim25/soap"
	"github.com/vmware/govmomi/vim25/types"

	"github.com/FuturFusion/migration-manager/internal/properties"
	"github.com/FuturFusion/migration-manager/internal/ptr"
	"github.com/FuturFusion/migration-manager/internal/util"
	"github.com/FuturFusion/migration-manager/shared/api"
)

func inventoryTestSource(t *testing.T, c *vim25.Client, datacenters ...string) *InternalVMwareSource {
	t.Helper()

	t.Setenv("MIGRATION_MANAGER_DIR", t.TempDir())
	require.NoError(t, os.MkdirAll(util.CachePath(), 0o755))
	require.NoError(t, properties.InitDefinitions())

	if len(datacenters) == 0 {
		datacenters = []string{"/..."}
	}

	s := &InternalVMwareSource{}
	s.Name = "src"
	s.SourceType = api.SOURCETYPE_VMWARE
	s.version = "8.0"
	s.isESXI = true

	// Use the default connection timeout from VMwareProperties.SetDefaults.
	s.connectionTimeout = 10 * time.Minute
	s.SyncTimeout = api.AsDuration(time.Minute)
	s.SyncLimit = 2
	s.Datacenters = datacenters
	s.govmomiClient = &govmomi.Client{Client: c}

	return s
}

// runInventoryModel runs f against a vcsim vCenter whose VMs have every property that the import reads.
func runInventoryModel(t *testing.T, f func(ctx context.Context, c *vim25.Client, model *simulator.Model)) {
	t.Helper()

	model := simulator.VPX()
	require.NoError(t, model.Run(func(ctx context.Context, c *vim25.Client) error {
		prepareInventoryVMs(t, model)
		f(ctx, c, model)
		return nil
	}))
}

// prepareInventoryVMs gives every VM of the model the properties that the import reads.
func prepareInventoryVMs(t *testing.T, model *simulator.Model) {
	t.Helper()

	for _, entity := range model.Map().All("VirtualMachine") {
		vm, ok := entity.(*simulator.VirtualMachine)
		require.True(t, ok)

		vm.Config.ChangeTrackingEnabled = ptr.To(false)
		if vm.Config.BootOptions == nil {
			vm.Config.BootOptions = &types.VirtualMachineBootOptions{}
		}

		vm.Config.BootOptions.EfiSecureBootEnabled = ptr.To(false)
		vm.Summary.Config.TpmPresent = ptr.To(false)
		vm.Capability.SecureBootSupported = ptr.To(false)
		for _, dev := range vm.Config.Hardware.Device {
			disk, ok := dev.(*types.VirtualDisk)
			if !ok {
				continue
			}

			backing, ok := disk.Backing.(*types.VirtualDiskFlatVer2BackingInfo)
			if ok {
				backing.Sharing = string(types.VirtualDiskSharingSharingNone)
			}
		}
	}
}

// breakVM makes the property extraction of the VM fail, as in TestGetVMErrorDumpIsPrivateAndSanitized.
func breakVM(ctx context.Context, t *testing.T, vm *object.VirtualMachine) {
	t.Helper()

	task, err := vm.Reconfigure(ctx, types.VirtualMachineConfigSpec{ExtraConfig: []types.BaseOptionValue{
		&types.OptionValue{Key: "guestInfo.detailed.data", Value: int32(5)},
	}})
	require.NoError(t, err)
	require.NoError(t, task.Wait(ctx))
}

func TestGetAllVMsCompleteInventory(t *testing.T) {
	runInventoryModel(t, func(ctx context.Context, c *vim25.Client, model *simulator.Model) {
		s := inventoryTestSource(t, c)

		vmRefs, err := find.NewFinder(c).VirtualMachineList(ctx, "/...")
		require.NoError(t, err)

		vms, _, _, err := s.GetAllVMs(ctx)
		require.NoError(t, err)
		require.Len(t, vms, len(vmRefs))
	})
}

func TestGetAllVMsIncompleteInventory(t *testing.T) {
	runInventoryModel(t, func(ctx context.Context, c *vim25.Client, model *simulator.Model) {
		s := inventoryTestSource(t, c)

		vmRefs, err := find.NewFinder(c).VirtualMachineList(ctx, "/...")
		require.NoError(t, err)
		require.Greater(t, len(vmRefs), 1)

		broken := vmRefs[0]
		brokenID := broken.Reference().String()
		breakVM(ctx, t, broken)

		vms, _, warnings, err := s.GetAllVMs(ctx)
		var incompleteErr *IncompleteInventoryError
		require.ErrorAs(t, err, &incompleteErr)
		require.Equal(t, map[string]struct{}{brokenID: {}}, incompleteErr.SourceSpecificIDs)
		require.Len(t, vms, len(vmRefs)-1)
		for _, vm := range vms {
			require.NotEqual(t, brokenID, vm.Properties.SourceSpecificID)
		}

		var importFailed bool
		for _, w := range warnings {
			if w.Type == api.InstanceImportFailed {
				importFailed = true
			}
		}

		require.True(t, importFailed)

		// A filtered call keeps its contract: the failure is only a warning.
		vms, _, warnings, err = s.GetAllVMs(ctx, brokenID)
		require.NoError(t, err)
		require.Empty(t, vms)
		require.Len(t, warnings, 1)
		require.Equal(t, api.InstanceImportFailed, warnings[0].Type)
	})
}

func TestGetVMNilConfigIsImportFailure(t *testing.T) {
	runInventoryModel(t, func(ctx context.Context, c *vim25.Client, model *simulator.Model) {
		s := inventoryTestSource(t, c)

		vmRefs, err := find.NewFinder(c).VirtualMachineList(ctx, "/...")
		require.NoError(t, err)
		vm := vmRefs[0]

		simVM, ok := model.Map().Get(vm.Reference()).(*simulator.VirtualMachine)
		require.True(t, ok)
		simVM.Config = nil

		inst, warningType, err := s.getVM(ctx, vm, nil, map[string]string{}, map[string]string{})
		require.ErrorContains(t, err, "empty source config")
		require.Nil(t, inst)
		require.Equal(t, api.InstanceImportFailed, warningType)
	})
}

// cancelAtVMFetch cancels the source context when the first property fetch of a VM starts.
type cancelAtVMFetch struct {
	soap.RoundTripper
	cancel context.CancelFunc
}

func (r *cancelAtVMFetch) RoundTrip(ctx context.Context, req, res soap.HasFault) error {
	body, ok := req.(*methods.RetrievePropertiesExBody)
	if ok && body.Req != nil {
		for _, spec := range body.Req.SpecSet {
			for _, obj := range spec.ObjectSet {
				if obj.Obj.Type == "VirtualMachine" {
					r.cancel()
					return ctx.Err()
				}
			}
		}
	}

	return r.RoundTripper.RoundTrip(ctx, req, res)
}

func TestGetAllVMsSourceContextEnds(t *testing.T) {
	runInventoryModel(t, func(ctx context.Context, c *vim25.Client, model *simulator.Model) {
		s := inventoryTestSource(t, c)

		srcCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		rt := c.RoundTripper
		c.RoundTripper = &cancelAtVMFetch{RoundTripper: rt, cancel: cancel}
		defer func() { c.RoundTripper = rt }()

		vms, _, _, err := s.GetAllVMs(srcCtx)
		require.ErrorIs(t, err, context.Canceled)
		require.ErrorContains(t, err, "Failed to import all VMs before the source context ended")

		var incompleteErr *IncompleteInventoryError
		require.NotErrorAs(t, err, &incompleteErr)
		require.Nil(t, vms)
	})
}

func TestGetAllVMsConfiguredPathMissing(t *testing.T) {
	runInventoryModel(t, func(ctx context.Context, c *vim25.Client, model *simulator.Model) {
		s := inventoryTestSource(t, c, "/DC0/...", "/NoSuchDC/...")
		vms, _, _, err := s.GetAllVMs(ctx)
		require.ErrorContains(t, err, `Configured path "/NoSuchDC" was not found on the source`)
		require.Nil(t, vms)

		// An existing datacenter without VMs is a valid answer.
		_, err = object.NewRootFolder(c).CreateDatacenter(ctx, "EmptyDC")
		require.NoError(t, err)

		vmRefs, err := find.NewFinder(c).VirtualMachineList(ctx, "/DC0/...")
		require.NoError(t, err)

		s = inventoryTestSource(t, c, "/DC0/...", "/EmptyDC/...")
		vms, _, _, err = s.GetAllVMs(ctx)
		require.NoError(t, err)
		require.Len(t, vms, len(vmRefs))
	})
}

func TestGetAllVMsEmptyCategories(t *testing.T) {
	// A source with no VMs is a valid, empty inventory.
	model := simulator.VPX()
	model.Machine = 0
	require.NoError(t, model.Run(func(ctx context.Context, c *vim25.Client) error {
		s := inventoryTestSource(t, c)
		vms, networks, _, err := s.GetAllVMs(ctx)
		require.NoError(t, err)
		require.Empty(t, vms)
		require.Empty(t, networks)

		return nil
	}))

	// VMs without visible datastores or networks are not a complete inventory.
	for _, datacenters := range [][]string{
		{"/DC0/vm/..."},
		{"/DC0/vm/...", "/DC0/network/..."},
		{"/DC0/vm/...", "/DC0/datastore/..."},
	} {
		runInventoryModel(t, func(ctx context.Context, c *vim25.Client, model *simulator.Model) {
			s := inventoryTestSource(t, c, datacenters...)
			vms, _, _, err := s.GetAllVMs(ctx)
			require.ErrorContains(t, err, "Source inventory is incomplete", datacenters)
			require.Nil(t, vms)
		})
	}
}
