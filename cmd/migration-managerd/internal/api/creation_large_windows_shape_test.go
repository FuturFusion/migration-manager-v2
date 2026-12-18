package api

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/shared/api"
)

func TestAdmitCreations_LargeWindowsDispatch(t *testing.T) {
	// Freeze the host reads across the permutations. The database gives these entries IDs 1, 2 and 3.
	now := time.Now().UTC().Truncate(time.Second)
	for _, order := range [][]int{{0, 1, 2}, {0, 2, 1}, {1, 0, 2}, {1, 2, 0}, {2, 0, 1}, {2, 1, 0}} {
		for _, mode := range []string{"defaults", "constrained", "escape"} {
			t.Run(fmt.Sprint(order, mode), func(t *testing.T) {
				constrained := mode != "defaults"
				// The defaults of the operator CLI: 50 imports per source and per target, 10 creations per target.
				targetProperties := ""
				source := admissionDefaultSource
				if mode == "defaults" {
					targetProperties = `, "create_limit": 10, "import_limit": 50`
					source = `{"endpoint":"bar","username":"u","password":"p","import_limit":50}`
				}

				f := newAdmissionFixture(t, targetProperties)
				f.d.queue.SetRankedDispatch(mode != "escape")
				if constrained {
					source = `{"endpoint":"bar","username":"u","password":"p","disk_library":"openvddk","host_session_limit":2}`
				}

				f.source(t, "src", source)
				f.batch(t, "b1", time.Time{})
				w := &watchdogFixture{sourceHostFixture: &sourceHostFixture{d: f.d}}
				w.mockWorkers(t)
				ids := [3]uuid.UUID{{1}, {2}, {3}}
				var initial migration.WorkerCommand
				for i, host := range []string{"A", "A", "B"} {
					name := fmt.Sprintf("win%d", i)
					id := f.vmAt(t, name, "src", "b1", true, ids[i], now)
					inst, err := f.d.instance.GetByUUID(t.Context(), id)
					require.NoError(t, err)
					inst.Properties.OS = "windows"
					inst.Properties.OSDescription = "Microsoft Windows Server 2022 (64-bit)"
					inst.Properties.Disks = []api.InstancePropertiesDisk{
						{Name: "data1", Capacity: int64(i+2) << 40, Supported: true, BackgroundImportVerified: true},
						{Name: "data2", Capacity: int64(i+3) << 40, Supported: true, BackgroundImportVerified: true},
					}

					require.NoError(t, f.d.instance.Update(t.Context(), inst, true))
					q := f.entry(t, id)
					require.Equal(t, int64(i+1), q.ID)
					require.Equal(t, api.DISKLIBRARY_OPENVDDK, q.DiskLibrary)
					q.Placement.StoragePools = map[string]string{"data1": "default", "data2": "default"}
					q.SourceHost = host
					require.NoError(t, f.d.queue.Update(t.Context(), q))
					if constrained && i == 0 {
						createIdleWorker(t, f.d, id)
						initial = f.pollCopy(t, id, api.WORKERCOMMAND_IMPORT_DISKS)
					}
				}

				// Before P5 every default start succeeded in poll order. With two sessions,
				// the repeat of 0 and the first copy of 2 started, then the first copy of 1.
				baseline := slices.Clone(order)
				if constrained {
					baseline = slices.DeleteFunc(baseline, func(i int) bool { return i == 1 })
					baseline = append(baseline, 1)
					createIdleWorker(t, f.d, ids[2])
					f.finishCopy(t, ids[0], initial)
					repeat := f.entry(t, ids[0])
					repeat.LastBackgroundSync = now
					require.NoError(t, f.d.queue.Update(t.Context(), repeat))
					if mode == "escape" {
						f.pass(t)
					} else {
						createIdleWorker(t, f.d, ids[1])
						holds := f.d.queue.CreationHoldSnapshot().Holds
						require.Len(t, holds, 1)
						require.Equal(t, ids[1], holds[0].Entry)
						require.Equal(t, 2, holds[0].Need[migration.HostSessionsBucket("src", repeat.SourceHost)])
						require.Equal(t, migration.RankFirstCopy, holds[0].Rank.Class)
						require.True(t, holds[0].Rank.Before(migration.RankKey{Class: migration.RankRepeatedPass}))
					}
				} else {
					createIdleWorker(t, f.d, ids[:]...)
					require.Empty(t, f.d.queue.CreationHoldSnapshot().Holds)
				}

				starts := make([]int, 0, 3)
				var commands [3]migration.WorkerCommand
				for round := range 2 {
					for _, i := range order {
						if mode == "escape" && i == 1 {
							continue
						}

						if mode == "constrained" && i == 0 {
							f.pollCopy(t, ids[i], api.WORKERCOMMAND_IDLE)
							message := f.entry(t, ids[i]).MigrationStatusMessage
							if commands[1].Command == api.WORKERCOMMAND_IMPORT_DISKS {
								require.Equal(t, `Waiting for other disk copies on ESXi host "A" to finish (host_session_limit 2)`, message)
							} else {
								require.Equal(t, `Waiting for the NFC sessions of ESXi host "A": reserved for VM "win1", which goes first (first copy)`, message)
							}

							continue
						}

						commands[i] = f.pollCopy(t, ids[i], api.WORKERCOMMAND_IMPORT_DISKS)
						if round == 0 {
							starts = append(starts, i)
						}
					}
				}

				for i, cmd := range commands {
					if cmd.Command == api.WORKERCOMMAND_IMPORT_DISKS {
						f.finishCopy(t, ids[i], cmd)
					}
				}

				if constrained {
					last := 0
					if mode == "escape" {
						last = 1
						createIdleWorker(t, f.d, ids[last])
					}

					cmd := f.pollCopy(t, ids[last], api.WORKERCOMMAND_IMPORT_DISKS)
					f.finishCopy(t, ids[last], cmd)
					starts = append(starts, last)
				}

				require.ElementsMatch(t, baseline, starts)
				if mode == "constrained" {
					want := slices.DeleteFunc(slices.Clone(order), func(i int) bool { return i == 0 })
					require.Equal(t, append(want, 0), starts)
				} else {
					require.Equal(t, baseline, starts)
				}
			})
		}
	}
}

// The large-Windows shape passes the disk-policy check that every candidate gets (#273): two batches without windows or
// constraints, Windows VMs with a root disk and two thin data disks of up to 5 TB, the default disk library of the
// source, with the default host limits and without any limit. Every VM gets its worker, as before.
func TestAdmitCreations_LargeWindowsShapePassesThePolicyCheck(t *testing.T) {
	for _, source := range []string{admissionDefaultSource, admissionNoLimitSource} {
		f := newAdmissionFixture(t, `, "create_limit": 10`)
		f.source(t, "src", source)
		f.batch(t, "b1", time.Time{})
		f.batch(t, "b2", time.Time{})
		ids := make([]uuid.UUID, 0, 4)
		for i, batch := range []string{"b1", "b1", "b2", "b2"} {
			name := fmt.Sprintf("win%d", i)
			id := f.vm(t, name, "src", batch, true)
			inst, err := f.d.instance.GetByUUID(t.Context(), id)
			require.NoError(t, err)
			inst.Properties.OS = "windows"
			inst.Properties.OSDescription = "Microsoft Windows Server 2022 (64-bit)"
			inst.Properties.Disks = []api.InstancePropertiesDisk{
				{Name: name + "_disk", Capacity: 100 << 30, Supported: true, BackgroundImportVerified: true},
				{Name: name + "_data1", Capacity: 5_000_000_000_000, Supported: true, BackgroundImportVerified: true},
				{Name: name + "_data2", Capacity: 4_000_000_000_000, Supported: true, BackgroundImportVerified: true},
			}

			require.NoError(t, f.d.instance.Update(t.Context(), inst, true))
			ids = append(ids, id)
		}

		forecast, err := f.d.queue.NewCreationForecast(t.Context())
		require.NoError(t, err)
		for _, id := range ids {
			inst, err := f.d.instance.GetByUUID(t.Context(), id)
			require.NoError(t, err)
			require.Empty(t, forecast.Admit(*f.entry(t, id), *inst), source)
		}

		_, err = f.admit(t)
		require.NoError(t, err)
		f.requireStatus(t, api.MIGRATIONSTATUS_CREATING, ids...)
	}
}
