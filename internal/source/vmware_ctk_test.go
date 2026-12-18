package source

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi/find"
	"github.com/vmware/govmomi/object"
	"github.com/vmware/govmomi/simulator"
	"github.com/vmware/govmomi/vim25"
	"github.com/vmware/govmomi/vim25/methods"
	"github.com/vmware/govmomi/vim25/mo"
	"github.com/vmware/govmomi/vim25/soap"
	"github.com/vmware/govmomi/vim25/types"

	"github.com/FuturFusion/migration-manager/internal/ptr"
)

func ctkTestDisk(key int32, controllerKey int32, unit *int32, mode types.VirtualDiskMode) *types.VirtualDisk {
	return &types.VirtualDisk{
		VirtualDevice: types.VirtualDevice{
			Key:           key,
			ControllerKey: controllerKey,
			UnitNumber:    unit,
			Backing: &types.VirtualDiskFlatVer2BackingInfo{
				VirtualDeviceFileBackingInfo: types.VirtualDeviceFileBackingInfo{FileName: "[ds] vm/disk.vmdk"},
				DiskMode:                     string(mode),
			},
		},
	}
}

// ctkTestDiskLike returns a new disk with the backing of the simulated VM's own disk: the simulator resolves the
// datastore of every disk.
func ctkTestDiskLike(t *testing.T, simVM *simulator.VirtualMachine, key int32, controllerKey int32, unit int32) *types.VirtualDisk {
	t.Helper()

	for _, dev := range simVM.Config.Hardware.Device {
		disk, ok := dev.(*types.VirtualDisk)
		if !ok {
			continue
		}

		backing, ok := disk.Backing.(*types.VirtualDiskFlatVer2BackingInfo)
		if ok {
			newBacking := *backing
			return &types.VirtualDisk{
				VirtualDevice: types.VirtualDevice{Key: key, ControllerKey: controllerKey, UnitNumber: &unit, Backing: &newBacking},
			}
		}
	}

	t.Fatal("The simulated VM has no disk")
	return nil
}

func ctkTestController(key int32, bus int32) types.VirtualController {
	return types.VirtualController{VirtualDevice: types.VirtualDevice{Key: key}, BusNumber: bus}
}

func TestChangeTrackingKeys(t *testing.T) {
	persistent := types.VirtualDiskModePersistent
	controllers := []types.BaseVirtualDevice{
		&types.ParaVirtualSCSIController{VirtualSCSIController: types.VirtualSCSIController{VirtualController: ctkTestController(1000, 0)}},
		&types.VirtualBusLogicController{VirtualSCSIController: types.VirtualSCSIController{VirtualController: ctkTestController(1001, 1)}},
		&types.VirtualAHCIController{VirtualSATAController: types.VirtualSATAController{VirtualController: ctkTestController(1002, 1)}},
		&types.VirtualNVMEController{VirtualController: ctkTestController(1003, 1)},
		&types.VirtualIDEController{VirtualController: ctkTestController(1004, 0)},
		&types.VirtualPCIController{VirtualController: ctkTestController(100, 0)},
	}

	cases := []struct {
		name     string
		disks    []types.BaseVirtualDevice
		wantKeys []string
		wantErr  string
	}{
		{
			name: "every controller type",
			disks: []types.BaseVirtualDevice{
				ctkTestDisk(2000, 1000, ptr.To[int32](0), persistent),
				ctkTestDisk(2001, 1001, ptr.To[int32](2), persistent),
				ctkTestDisk(2002, 1002, ptr.To[int32](3), persistent),
				ctkTestDisk(2003, 1003, ptr.To[int32](4), persistent),
				ctkTestDisk(2004, 1004, ptr.To[int32](1), persistent),
				ctkTestDisk(2005, 1000, ptr.To[int32](1), types.VirtualDiskModeIndependent_persistent),
			},
			wantKeys: []string{"scsi0:0.ctkEnabled", "scsi1:2.ctkEnabled", "sata1:3.ctkEnabled", "nvme1:4.ctkEnabled", "ide0:1.ctkEnabled"},
		},
		{
			name:     "only unsupported disks",
			disks:    []types.BaseVirtualDevice{ctkTestDisk(2000, 1000, ptr.To[int32](0), types.VirtualDiskModeIndependent_nonpersistent)},
			wantKeys: []string{},
		},
		{
			name:    "a supported disk without a unit number",
			disks:   []types.BaseVirtualDevice{ctkTestDisk(2000, 1000, ptr.To[int32](0), persistent), ctkTestDisk(2001, 1000, nil, persistent)},
			wantErr: "has no unit number",
		},
		{
			name:    "a supported disk on a missing controller",
			disks:   []types.BaseVirtualDevice{ctkTestDisk(2000, 9999, ptr.To[int32](0), persistent)},
			wantErr: "Controller 9999 of disk",
		},
		{
			name:    "a supported disk on an unknown controller type",
			disks:   []types.BaseVirtualDevice{ctkTestDisk(2000, 100, ptr.To[int32](0), persistent)},
			wantErr: "unsupported controller type *types.VirtualPCIController",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			keys, err := changeTrackingKeys(append(append([]types.BaseVirtualDevice{}, controllers...), tc.disks...))
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				require.Nil(t, keys)
				return
			}

			require.NoError(t, err)
			require.Equal(t, tc.wantKeys, keys)
		})
	}
}

// runChangeTrackingTest runs f with a source, the first VM of a vcsim vCenter, its instance UUID, a method hook, and a
// function that changes the simulated VM under the simulator lock.
func runChangeTrackingTest(t *testing.T, f func(ctx context.Context, s *InternalVMwareSource, vm *object.VirtualMachine, id uuid.UUID, rt *methodHook, edit func(func(*simulator.VirtualMachine)))) {
	t.Helper()

	runInventoryModel(t, func(ctx context.Context, c *vim25.Client, model *simulator.Model) {
		s := inventoryTestSource(t, c)

		vms, err := find.NewFinder(c).VirtualMachineList(ctx, "/...")
		require.NoError(t, err)
		vm := vms[0]

		var props mo.VirtualMachine
		require.NoError(t, vm.Properties(ctx, vm.Reference(), []string{"config.instanceUuid"}, &props))

		simCtx, ok := ctx.(*simulator.Context)
		require.True(t, ok)
		simVM, ok := model.Map().Get(vm.Reference()).(*simulator.VirtualMachine)
		require.True(t, ok)
		edit := func(change func(*simulator.VirtualMachine)) {
			model.Map().WithLock(simCtx, simVM, func() { change(simVM) })
		}

		rt := &methodHook{RoundTripper: c.RoundTripper}
		c.RoundTripper = rt
		defer func() { c.RoundTripper = rt.RoundTripper }()

		f(ctx, s, vm, uuid.MustParse(props.Config.InstanceUuid), rt, edit)
	})
}

func extraConfigValues(ctx context.Context, t *testing.T, vm *object.VirtualMachine) map[string]any {
	t.Helper()

	var props mo.VirtualMachine
	require.NoError(t, vm.Properties(ctx, vm.Reference(), []string{"config.extraConfig"}, &props))
	values := map[string]any{}
	for _, opt := range props.Config.ExtraConfig {
		values[opt.GetOptionValue().Key] = opt.GetOptionValue().Value
	}

	return values
}

func TestEnableBackgroundImportResetsOnlyItsKeys(t *testing.T) {
	runChangeTrackingTest(t, func(ctx context.Context, s *InternalVMwareSource, vm *object.VirtualMachine, id uuid.UUID, rt *methodHook, edit func(func(*simulator.VirtualMachine))) {
		// The VM has one supported disk (scsi0:0); scsi0:1 belongs to no disk this function handles.
		task, err := vm.Reconfigure(ctx, types.VirtualMachineConfigSpec{ExtraConfig: []types.BaseOptionValue{
			&types.OptionValue{Key: "scsi0:0.ctkEnabled", Value: "TRUE"},
			&types.OptionValue{Key: "scsi0:1.ctkEnabled", Value: "TRUE"},
			&types.OptionValue{Key: "ctkEnabled", Value: "TRUE"},
		}})
		require.NoError(t, err)
		require.NoError(t, task.Wait(ctx))

		specs := []map[string]any{}
		rt.set(func(ctx context.Context, method string, req soap.HasFault) error {
			body, ok := req.(*methods.ReconfigVM_TaskBody)
			if ok {
				spec := map[string]any{}
				for _, opt := range body.Req.Spec.ExtraConfig {
					spec[opt.GetOptionValue().Key] = opt.GetOptionValue().Value
				}

				specs = append(specs, spec)
			}

			return nil
		})

		require.NoError(t, s.EnableBackgroundImport(ctx, id))
		rt.set(nil)

		// The reset touches only the keys that are enabled again.
		require.Len(t, specs, 2)
		require.Equal(t, map[string]any{"scsi0:0.ctkEnabled": "FALSE", "ctkEnabled": "FALSE"}, specs[0])
		require.Equal(t, map[string]any{"scsi0:0.ctkEnabled": "TRUE", "ctkEnabled": "TRUE"}, specs[1])

		values := extraConfigValues(ctx, t, vm)
		require.Equal(t, "TRUE", values["scsi0:0.ctkEnabled"])
		require.Equal(t, "TRUE", values["ctkEnabled"])
		require.Equal(t, "TRUE", values["scsi0:1.ctkEnabled"])
	})
}

func TestEnableBackgroundImportCoversSATAAndNVMeDisks(t *testing.T) {
	runChangeTrackingTest(t, func(ctx context.Context, s *InternalVMwareSource, vm *object.VirtualMachine, id uuid.UUID, rt *methodHook, edit func(func(*simulator.VirtualMachine))) {
		edit(func(simVM *simulator.VirtualMachine) {
			simVM.Config.Hardware.Device = append(simVM.Config.Hardware.Device,
				&types.VirtualAHCIController{VirtualSATAController: types.VirtualSATAController{VirtualController: ctkTestController(1100, 0)}},
				&types.VirtualNVMEController{VirtualController: ctkTestController(1101, 0)},
				ctkTestDiskLike(t, simVM, 1200, 1100, 0),
				ctkTestDiskLike(t, simVM, 1201, 1101, 0),
			)
		})

		require.NoError(t, s.EnableBackgroundImport(ctx, id))

		values := extraConfigValues(ctx, t, vm)
		for _, key := range []string{"scsi0:0.ctkEnabled", "sata0:0.ctkEnabled", "nvme0:0.ctkEnabled", "ctkEnabled"} {
			require.Equal(t, "TRUE", values[key], key)
		}
	})
}

func TestEnableBackgroundImportChecksTheEnabledKeys(t *testing.T) {
	cases := []struct {
		name    string
		change  func(opts []types.BaseOptionValue) []types.BaseOptionValue
		wantErr string
	}{
		{
			name: "a disk key does not reach the VM",
			change: func(opts []types.BaseOptionValue) []types.BaseOptionValue {
				return slicesDeleteKey(opts, "scsi0:0.ctkEnabled")
			},
			wantErr: `"scsi0:0.ctkEnabled"`,
		},
		{
			name: "the global key stays disabled",
			change: func(opts []types.BaseOptionValue) []types.BaseOptionValue {
				return append(slicesDeleteKey(opts, "ctkEnabled"), &types.OptionValue{Key: "ctkEnabled", Value: "FALSE"})
			},
			wantErr: `"ctkEnabled"`,
		},
		{
			name: "the values come back in another letter case",
			change: func(opts []types.BaseOptionValue) []types.BaseOptionValue {
				changed := make([]types.BaseOptionValue, 0, len(opts))
				for _, opt := range opts {
					changed = append(changed, &types.OptionValue{Key: opt.GetOptionValue().Key, Value: "True"})
				}

				return changed
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			runChangeTrackingTest(t, func(ctx context.Context, s *InternalVMwareSource, vm *object.VirtualMachine, id uuid.UUID, rt *methodHook, edit func(func(*simulator.VirtualMachine))) {
				// The enable update succeeds, but it does not store the requested values.
				rt.set(func(ctx context.Context, method string, req soap.HasFault) error {
					body, ok := req.(*methods.ReconfigVM_TaskBody)
					if ok {
						body.Req.Spec.ExtraConfig = tc.change(body.Req.Spec.ExtraConfig)
					}

					return nil
				})

				err := s.EnableBackgroundImport(ctx, id)
				rt.set(nil)
				if tc.wantErr == "" {
					require.NoError(t, err)
				} else {
					require.ErrorContains(t, err, tc.wantErr)
				}

				require.Equal(t, types.VirtualMachinePowerStatePoweredOn, vmPowerState(ctx, t, vm))
			})
		})
	}
}

func slicesDeleteKey(opts []types.BaseOptionValue, key string) []types.BaseOptionValue {
	kept := []types.BaseOptionValue{}
	for _, opt := range opts {
		if opt.GetOptionValue().Key != key {
			kept = append(kept, opt)
		}
	}

	return kept
}

func TestEnableBackgroundImportRefusesUnknownDiskController(t *testing.T) {
	runChangeTrackingTest(t, func(ctx context.Context, s *InternalVMwareSource, vm *object.VirtualMachine, id uuid.UUID, rt *methodHook, edit func(func(*simulator.VirtualMachine))) {
		// A supported disk on the PCI controller: no change tracking key can be built for it.
		edit(func(simVM *simulator.VirtualMachine) {
			simVM.Config.Hardware.Device = append(simVM.Config.Hardware.Device, ctkTestDiskLike(t, simVM, 1300, 100, 5))
		})

		rt.set(nil)
		err := s.EnableBackgroundImport(ctx, id)
		require.ErrorContains(t, err, "unsupported controller type")
		for _, method := range []string{"ShutdownGuest", "PowerOffVM_Task", "RemoveAllSnapshots_Task", "ReconfigVM_Task"} {
			require.False(t, rt.called(method), method)
		}

		require.Equal(t, types.VirtualMachinePowerStatePoweredOn, vmPowerState(ctx, t, vm))
	})
}
