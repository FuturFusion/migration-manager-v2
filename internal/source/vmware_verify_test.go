package source

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi/find"
	"github.com/vmware/govmomi/object"
	"github.com/vmware/govmomi/simulator"
	"github.com/vmware/govmomi/vim25"
	"github.com/vmware/govmomi/vim25/mo"
	"github.com/vmware/govmomi/vim25/soap"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// verifyTestVM describes the last VM of a vcsim vCenter with two datacenters: it is in DC1, whose datastore has the same
// name (LocalDS_0) as the datastore of DC0.
type verifyTestVM struct {
	id       uuid.UUID
	disk     string
	ownDS    *object.Datastore
	otherDS  *object.Datastore
	location string

	// second is another VM in DC1, on the same datastore.
	second migration.Instance

	// client is the vSphere client of the source.
	client *vim25.Client
}

func runVerifyTest(t *testing.T, f func(ctx context.Context, s *InternalVMwareSource, vm verifyTestVM)) {
	t.Helper()

	model := simulator.VPX()
	model.Datacenter = 2
	require.NoError(t, model.Run(func(ctx context.Context, c *vim25.Client) error {
		s := inventoryTestSource(t, c)
		s.connectionTimeout = time.Minute

		finder := find.NewFinder(c)
		vms, err := finder.VirtualMachineList(ctx, "/DC1/...")
		require.NoError(t, err)
		vm := vms[len(vms)-1]

		var props mo.VirtualMachine
		require.NoError(t, vm.Properties(ctx, vm.Reference(), []string{"config.instanceUuid", "datastore"}, &props))
		require.Len(t, props.Datastore, 1)

		other, err := finder.Datastore(ctx, "/DC0/datastore/LocalDS_0")
		require.NoError(t, err)
		require.NotEqual(t, props.Datastore[0], other.Reference())

		var secondProps mo.VirtualMachine
		require.NoError(t, vms[0].Properties(ctx, vms[0].Reference(), []string{"config.instanceUuid", "datastore"}, &secondProps))
		require.Equal(t, props.Datastore, secondProps.Datastore)

		testVM := verifyTestVM{
			id:       uuid.MustParse(props.Config.InstanceUuid),
			disk:     "[LocalDS_0] " + vm.Name() + "/disk1.vmdk",
			ownDS:    object.NewDatastore(c, props.Datastore[0]),
			otherDS:  other,
			location: vm.InventoryPath,
			client:   c,
		}

		testVM.second = verifyTestInstance(verifyTestVM{id: uuid.MustParse(secondProps.Config.InstanceUuid), location: vms[0].InventoryPath}, "[LocalDS_0] "+vms[0].Name()+"/disk1.vmdk")
		f(ctx, s, testVM)

		return nil
	}))
}

func verifyTestInstance(vm verifyTestVM, disks ...string) migration.Instance {
	inst := migration.Instance{UUID: vm.id}
	inst.Properties.Location = vm.location
	inst.Properties.BackgroundImport = true
	for _, disk := range disks {
		inst.Properties.Disks = append(inst.Properties.Disks, api.InstancePropertiesDisk{Name: disk, Supported: true})
	}

	return inst
}

func uploadCTK(ctx context.Context, t *testing.T, ds *object.Datastore, disk string) {
	t.Helper()

	var path object.DatastorePath
	require.True(t, path.FromString(disk))
	ctk := strings.TrimSuffix(path.Path, ".vmdk") + "-ctk.vmdk"
	require.NoError(t, ds.Upload(ctx, strings.NewReader("ctk"), ctk, &soap.DefaultUpload))
}

func TestVerifyBackgroundImportUsesTheDatastoreOfTheVM(t *testing.T) {
	runVerifyTest(t, func(ctx context.Context, s *InternalVMwareSource, vm verifyTestVM) {
		// The ctk file is on the VM's own datastore, not on the same-named datastore of the other datacenter.
		uploadCTK(ctx, t, vm.ownDS, vm.disk)

		updated, err := s.VerifyBackgroundImport(ctx, migration.Instances{verifyTestInstance(vm, vm.disk)})
		require.NoError(t, err)
		require.Len(t, updated, 1)
		require.True(t, updated[0].Properties.BackgroundImport)
		require.True(t, updated[0].Properties.Disks[0].BackgroundImportVerified)
	})
}

func TestVerifyBackgroundImportIgnoresTheOtherDatacenter(t *testing.T) {
	runVerifyTest(t, func(ctx context.Context, s *InternalVMwareSource, vm verifyTestVM) {
		// The ctk file exists only on the same-named datastore of the other datacenter.
		uploadCTK(ctx, t, vm.otherDS, vm.disk)

		updated, err := s.VerifyBackgroundImport(ctx, migration.Instances{verifyTestInstance(vm, vm.disk)})
		require.NoError(t, err)
		require.Len(t, updated, 1)
		require.False(t, updated[0].Properties.BackgroundImport)
	})
}

func TestVerifyBackgroundImportReturnsOnlyFinalOutcomes(t *testing.T) {
	cases := []struct {
		name  string
		disks func(vm verifyTestVM) []string
		id    func(vm verifyTestVM) uuid.UUID
	}{
		{
			name:  "a verified disk and a disk on an unknown datastore",
			disks: func(vm verifyTestVM) []string { return []string{vm.disk, "[NoSuchDS] x/x.vmdk"} },
		},
		{
			name:  "a verified disk and a disk name that is not a vmdk file",
			disks: func(vm verifyTestVM) []string { return []string{vm.disk, "[LocalDS_0] x/x"} },
		},
		{
			name:  "an unknown VM",
			disks: func(vm verifyTestVM) []string { return []string{vm.disk} },
			id:    func(vm verifyTestVM) uuid.UUID { return uuid.New() },
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			runVerifyTest(t, func(ctx context.Context, s *InternalVMwareSource, vm verifyTestVM) {
				uploadCTK(ctx, t, vm.ownDS, vm.disk)

				inst := verifyTestInstance(vm, tc.disks(vm)...)
				if tc.id != nil {
					inst.UUID = tc.id(vm)
				}

				input := migration.Instances{inst}
				updated, err := s.VerifyBackgroundImport(ctx, input)
				require.NoError(t, err)
				require.Empty(t, updated)

				// The caller's instance is unchanged, also the disk that was verified.
				require.True(t, input[0].Properties.BackgroundImport)
				for _, disk := range input[0].Properties.Disks {
					require.False(t, disk.BackgroundImportVerified, disk.Name)
				}
			})
		})
	}
}

func TestVerifyBackgroundImportGoesOnAfterAnUnknownVM(t *testing.T) {
	runVerifyTest(t, func(ctx context.Context, s *InternalVMwareSource, vm verifyTestVM) {
		second := strings.TrimSuffix(vm.disk, "disk1.vmdk") + "disk2.vmdk"
		uploadCTK(ctx, t, vm.ownDS, vm.disk)
		uploadCTK(ctx, t, vm.ownDS, second)

		unknown := verifyTestInstance(vm, vm.disk)
		unknown.UUID = uuid.New()

		updated, err := s.VerifyBackgroundImport(ctx, migration.Instances{unknown, verifyTestInstance(vm, vm.disk, second)})
		require.NoError(t, err)
		require.Len(t, updated, 1)
		require.Equal(t, vm.id, updated[0].UUID)
		require.True(t, updated[0].Properties.BackgroundImport)
		require.True(t, updated[0].Properties.Disks[0].BackgroundImportVerified)
		require.True(t, updated[0].Properties.Disks[1].BackgroundImportVerified)
	})
}

// withMethodHook installs a methodHook on the client of the test VM for the duration of f.
func withMethodHook(vm verifyTestVM, f func(rt *methodHook)) {
	rt := &methodHook{RoundTripper: vm.client.RoundTripper}
	vm.client.RoundTripper = rt
	defer func() { vm.client.RoundTripper = rt.RoundTripper }()

	f(rt)
}

func TestVerifyBackgroundImportKeepsSupportForAMissingFolder(t *testing.T) {
	runVerifyTest(t, func(ctx context.Context, s *InternalVMwareSource, vm verifyTestVM) {
		// A missing folder does not prove that the disk has no ctk file.
		input := migration.Instances{verifyTestInstance(vm, "[LocalDS_0] nosuchdir/disk1.vmdk")}
		updated, err := s.VerifyBackgroundImport(ctx, input)
		require.NoError(t, err)
		require.Empty(t, updated)
		require.True(t, input[0].Properties.BackgroundImport)
	})
}

func TestVerifyBackgroundImportGoesOnAfterAFailedCheck(t *testing.T) {
	runVerifyTest(t, func(ctx context.Context, s *InternalVMwareSource, vm verifyTestVM) {
		uploadCTK(ctx, t, vm.ownDS, vm.disk)
		uploadCTK(ctx, t, vm.ownDS, vm.second.Properties.Disks[0].Name)

		withMethodHook(vm, func(rt *methodHook) {
			// The first file search fails, for example on a permission fault.
			failed := false
			rt.set(func(ctx context.Context, method string, req soap.HasFault) error {
				if method == "SearchDatastore_Task" && !failed {
					failed = true
					return errors.New("injected search failure")
				}

				return nil
			})

			updated, err := s.VerifyBackgroundImport(ctx, migration.Instances{verifyTestInstance(vm, vm.disk), vm.second})
			require.NoError(t, err)
			require.Len(t, updated, 1)
			require.Equal(t, vm.second.UUID, updated[0].UUID)
			require.True(t, updated[0].Properties.BackgroundImport)
			require.True(t, updated[0].Properties.Disks[0].BackgroundImportVerified)
		})
	})
}

func TestVerifyBackgroundImportStopsWhenCancelled(t *testing.T) {
	runVerifyTest(t, func(ctx context.Context, s *InternalVMwareSource, vm verifyTestVM) {
		uploadCTK(ctx, t, vm.ownDS, vm.disk)
		uploadCTK(ctx, t, vm.ownDS, vm.second.Properties.Disks[0].Name)

		callCtx, cancel := context.WithCancel(ctx)
		defer cancel()

		withMethodHook(vm, func(rt *methodHook) {
			rt.set(func(ctx context.Context, method string, req soap.HasFault) error {
				if method == "SearchDatastore_Task" {
					cancel()
					return ctx.Err()
				}

				return nil
			})

			updated, err := s.VerifyBackgroundImport(callCtx, migration.Instances{verifyTestInstance(vm, vm.disk), vm.second})
			require.ErrorIs(t, err, context.Canceled)
			require.Nil(t, updated)

			// The second VM is not looked up after the cancellation.
			lookups := 0
			for _, call := range rt.calls {
				if call == "FindAllByUuid" {
					lookups++
				}
			}

			require.Equal(t, 1, lookups)
		})
	})
}

func TestVerifyBackgroundImportReturnsFinalVMsAtTheDeadline(t *testing.T) {
	runVerifyTest(t, func(ctx context.Context, s *InternalVMwareSource, vm verifyTestVM) {
		uploadCTK(ctx, t, vm.ownDS, vm.disk)
		uploadCTK(ctx, t, vm.ownDS, vm.second.Properties.Disks[0].Name)

		callCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()

		withMethodHook(vm, func(rt *methodHook) {
			// The second file search lasts until the overall time limit ends.
			searches := 0
			rt.set(func(ctx context.Context, method string, req soap.HasFault) error {
				if method != "SearchDatastore_Task" {
					return nil
				}

				searches++
				if searches == 2 {
					<-ctx.Done()
					return ctx.Err()
				}

				return nil
			})

			updated, err := s.VerifyBackgroundImport(callCtx, migration.Instances{verifyTestInstance(vm, vm.disk), vm.second})
			require.NoError(t, err)
			require.Len(t, updated, 1)
			require.Equal(t, vm.id, updated[0].UUID)
			require.True(t, updated[0].Properties.Disks[0].BackgroundImportVerified)

			// The overall time limit really ended during the second search.
			require.Equal(t, 2, searches)
			require.ErrorIs(t, callCtx.Err(), context.DeadlineExceeded)
		})
	})
}

func TestVerifyBackgroundImportLimitsTheLookupOfAVM(t *testing.T) {
	runVerifyTest(t, func(ctx context.Context, s *InternalVMwareSource, vm verifyTestVM) {
		uploadCTK(ctx, t, vm.ownDS, vm.second.Properties.Disks[0].Name)

		// The overall limit is longer than the per-VM limit, so a stalled lookup must not use it up.
		s.SyncTimeout = api.AsDuration(time.Second)
		s.connectionTimeout = 10 * time.Second

		withMethodHook(vm, func(rt *methodHook) {
			lookups := 0
			rt.set(func(ctx context.Context, method string, req soap.HasFault) error {
				if method != "FindAllByUuid" {
					return nil
				}

				lookups++
				if lookups == 1 {
					<-ctx.Done()
					return ctx.Err()
				}

				return nil
			})

			updated, err := s.VerifyBackgroundImport(ctx, migration.Instances{verifyTestInstance(vm, vm.disk), vm.second})
			require.NoError(t, err)
			require.Len(t, updated, 1)
			require.Equal(t, vm.second.UUID, updated[0].UUID)
		})
	})
}
