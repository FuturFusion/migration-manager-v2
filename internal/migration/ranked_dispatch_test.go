package migration_test

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// rankedVM adds a VM with the given number of disks, each of the given capacity, and returns its entry.
func rankedVM(fx *forecastFixture, disks int, capacity int64, entry migration.QueueEntry) migration.QueueEntry {
	e, _ := fx.vm("src", disks, true, entry)
	inst := &fx.instances[len(fx.instances)-1]
	inst.Properties.OS = "Windows Server 2022"
	inst.Properties.Name = fmt.Sprintf("vm%d", len(fx.instances))
	for i := range inst.Properties.Disks {
		inst.Properties.Disks[i].Capacity = capacity
	}

	return e
}

// rankedPoll polls the worker of the entry once and returns the command and the stored wait message.
func rankedPoll(t *testing.T, svc migration.QueueService, id uuid.UUID) (api.WorkerCommandType, string) {
	t.Helper()

	ctx := context.Background()
	op, err := svc.BeginWorkerPoll(ctx, id)
	require.NoError(t, err)
	cmd := op.Command()
	op.Abort()

	entry, err := svc.GetByInstanceUUID(ctx, id)
	require.NoError(t, err)
	return cmd.Command, entry.MigrationStatusMessage
}

func TestBeginWorkerPoll_RankedDispatch(t *testing.T) {
	now := time.Now().UTC()
	const gib = int64(1) << 30

	// A running copy holds some of the sessions of host-1. A big VM waits for its first copy (2 sessions); the worker of a
	// small VM after its first copy wants a bounded top-up, a repeated pass (1 session).
	setup := func(t *testing.T, source string, runningSessions int) (migration.QueueService, uuid.UUID, uuid.UUID) {
		t.Helper()

		fx := &forecastFixture{sources: map[string]string{"src": source}, targets: map[string]string{"tgt": `{}`}, configs: map[string]api.BatchConfig{"b1": {PrecutoverTopup: api.PRECUTOVERTOPUP_BOUNDED}}}
		rankedVM(fx, 1, 10*gib, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_BACKGROUND_IMPORT, ChargedHost: "host-1", ChargedSessions: runningSessions})
		big := rankedVM(fx, 2, 500*gib, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_IDLE, SourceHost: "host-1", SourceHostReadAt: now})
		warm := warmEntry(now)
		warm.SourceHost = "host-1"
		small := rankedVM(fx, 1, 10*gib, warm)
		svc, ok := fx.service(t).(migration.QueueService)
		require.True(t, ok)
		return svc, big.InstanceUUID, small.InstanceUUID
	}

	t.Run("a waiting first copy keeps the last session from a repeated pass", func(t *testing.T) {
		svc, big, small := setup(t, `{"host_session_limit": 4}`, 3)

		command, message := rankedPoll(t, svc, big)
		require.Equal(t, api.WORKERCOMMAND_IDLE, command)
		require.Equal(t, `Waiting for other disk copies on ESXi host "host-1" to finish (host_session_limit 4)`, message)

		command, message = rankedPoll(t, svc, small)
		require.Equal(t, api.WORKERCOMMAND_IDLE, command)
		require.Equal(t, `Waiting for the NFC sessions of ESXi host "host-1": reserved for VM "vm2", which goes first (first copy)`, message)

		// The preview gives the same decisions and changes nothing.
		decision, err := svc.PreviewHostAdmission(context.Background(), small)
		require.NoError(t, err)
		require.Equal(t, migration.HostDecisionReserved, decision.Kind)
		require.Equal(t, big, decision.Head)
		require.Equal(t, migration.RankReasonFirstCopy, decision.Reason)
		require.Equal(t, migration.HostSessionsBucket("src", "host-1"), decision.Bucket)

		decision, err = svc.PreviewHostAdmission(context.Background(), big)
		require.NoError(t, err)
		require.Equal(t, migration.HostDecisionBusy, decision.Kind)
		require.Equal(t, 2, decision.Need)
		require.Equal(t, 1, decision.Free)

		command, _ = rankedPoll(t, svc, small)
		require.Equal(t, api.WORKERCOMMAND_IDLE, command)

		// The escape turns the ranked dispatch off at once: the repeated pass takes the last session, as before #248.
		svc.SetRankedDispatch(false)
		command, _ = rankedPoll(t, svc, small)
		require.Equal(t, api.WORKERCOMMAND_IMPORT_DISKS, command)
	})

	t.Run("without the ranked dispatch the repeated pass takes the last session", func(t *testing.T) {
		svc, big, small := setup(t, `{"host_session_limit": 4}`, 3)
		svc.SetRankedDispatch(false)

		command, _ := rankedPoll(t, svc, big)
		require.Equal(t, api.WORKERCOMMAND_IDLE, command)

		decision, err := svc.PreviewHostAdmission(context.Background(), small)
		require.NoError(t, err)
		require.Equal(t, migration.HostDecisionFits, decision.Kind)

		command, _ = rankedPoll(t, svc, small)
		require.Equal(t, api.WORKERCOMMAND_IMPORT_DISKS, command)
	})

	t.Run("turning the ranked dispatch on again starts with no waiter", func(t *testing.T) {
		svc, big, small := setup(t, `{"host_session_limit": 4}`, 3)

		command, _ := rankedPoll(t, svc, big)
		require.Equal(t, api.WORKERCOMMAND_IDLE, command)
		svc.SetRankedDispatch(false)
		svc.SetRankedDispatch(true)

		command, _ = rankedPoll(t, svc, small)
		require.Equal(t, api.WORKERCOMMAND_IMPORT_DISKS, command)
	})

	t.Run("a waiting first copy keeps NFC memory from a repeated pass", func(t *testing.T) {
		// VMware library, 2 MiB buffers, an 8 MiB budget, no session limit: the running copy holds 4 MiB, the big VM needs
		// 8 MiB (2 sessions and 2 query sessions), the small VM 4 MiB.
		svc, big, small := setup(t, `{"host_session_limit": -1, "host_nfc_memory_limit_mib": 8, "nfc_buffer_size_64kb": 32, "nfc_buffer_count": 1}`, 1)

		command, message := rankedPoll(t, svc, big)
		require.Equal(t, api.WORKERCOMMAND_IDLE, command)
		require.Equal(t, `Waiting for other disk copies on ESXi host "host-1" to finish (host_nfc_memory_limit_mib 8)`, message)

		command, message = rankedPoll(t, svc, small)
		require.Equal(t, api.WORKERCOMMAND_IDLE, command)
		require.Equal(t, `Waiting for the NFC memory of ESXi host "host-1": reserved for VM "vm2", which goes first (first copy)`, message)

		decision, err := svc.PreviewHostAdmission(context.Background(), small)
		require.NoError(t, err)
		require.Equal(t, migration.HostMemoryBucket("src", "host-1"), decision.Bucket)
		require.Equal(t, 4096, decision.Need)
		require.Equal(t, 4096, decision.Free)
	})

	t.Run("a worse-ranked copy uses the surplus beyond the reservation", func(t *testing.T) {
		// A host of 5 sessions with a running copy of 2 leaves 3: the big VM (2) starts, then the small VM (1) starts
		// beside it.
		svc, big, small := setup(t, `{"host_session_limit": 5}`, 2)

		command, _ := rankedPoll(t, svc, big)
		require.Equal(t, api.WORKERCOMMAND_IMPORT_DISKS, command)
		command, _ = rankedPoll(t, svc, small)
		require.Equal(t, api.WORKERCOMMAND_IMPORT_DISKS, command)
	})
}

// TestBeginWorkerPoll_LargeWindowsShape checks the large-Windows shape: a few big Windows VMs with two data disks each, two of them on one
// ESXi host, no migration windows, an OpenVDDK source with the default limits. For every poll order the ranked dispatch
// starts the same copies as the dispatch without ranking, also with a host limit that lets only one VM per host copy.
func TestBeginWorkerPoll_LargeWindowsShape(t *testing.T) {
	now := time.Now().UTC()
	const tib = int64(1) << 40

	// perDisk is the NFC sessions per disk of each VM: the default lowered to fit two disks into the host limit, or an
	// explicit nfc_sessions. The explicit 4 at a limit of 8 keeps one VM per host whatever the default is.
	sources := []struct {
		json    string
		limit   int
		perDisk int
	}{
		{json: `{"disk_library": "openvddk"}`, limit: 16, perDisk: min(api.DefaultOpenVDDKNFCSessions, 8)},
		{json: `{"disk_library": "openvddk", "host_session_limit": 8}`, limit: 8, perDisk: min(api.DefaultOpenVDDKNFCSessions, 4)},
		{json: `{"disk_library": "openvddk", "host_session_limit": 8, "nfc_sessions": 4}`, limit: 8, perDisk: 4},
	}

	for _, src := range sources {
		source := src.json
		for _, order := range [][]int{{0, 1, 2}, {0, 2, 1}, {1, 0, 2}, {1, 2, 0}, {2, 0, 1}, {2, 1, 0}} {
			t.Run(fmt.Sprintf("%s %v", source, order), func(t *testing.T) {
				admitted := map[bool][]int{}
				for _, ranked := range []bool{true, false} {
					fx := &forecastFixture{sources: map[string]string{"src": source}, targets: map[string]string{"tgt": `{}`}}
					ids := make([]uuid.UUID, 0, 3)
					for i, host := range []string{"host-a", "host-a", "host-b"} {
						entry := rankedVM(fx, 2, int64(i+1)*tib, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_IDLE, SourceHost: host, SourceHostReadAt: now, DiskLibrary: api.DISKLIBRARY_OPENVDDK})
						ids = append(ids, entry.InstanceUUID)
					}

					svc, ok := fx.service(t).(migration.QueueService)
					require.True(t, ok)
					svc.SetRankedDispatch(ranked)

					// Two rounds of polls in the given order; a VM whose copy started does not poll again.
					started := map[int]bool{}
					for range 2 {
						for _, i := range order {
							if started[i] {
								continue
							}

							command, _ := rankedPoll(t, svc, ids[i])
							if command == api.WORKERCOMMAND_IMPORT_DISKS {
								started[i] = true
								admitted[ranked] = append(admitted[ranked], i)
							}
						}
					}
				}

				require.Equal(t, admitted[false], admitted[true])
				slices.Sort(admitted[true])

				// Two disks per VM: host-a takes as many of its two VMs as fit its limit, host-b its one VM.
				hostA := min(2, src.limit/(2*src.perDisk))
				require.Len(t, admitted[true], hostA+1)
				require.Contains(t, admitted[true], 2)
				if hostA == 2 {
					require.Equal(t, []int{0, 1, 2}, admitted[true])
				}
			})
		}
	}
}

func Test515LargeWindowsNoConstraint(t *testing.T) {
	for _, named := range []bool{false, true} {
		t.Run(fmt.Sprintf("named=%t", named), func(t *testing.T) {
			now := time.Now().UTC()
			fx := &forecastFixture{
				sources: map[string]string{"src": `{"disk_library": "openvddk"}`},
				targets: map[string]string{"tgt": `{}`},
			}

			entry := warmEntry(now)
			entry.SourceHost = "host-a"
			entry.DiskLibrary = api.DISKLIBRARY_OPENVDDK
			requester := rankedVM(fx, 2, 1<<40, entry)
			var want migration.Window
			if named {
				want = forecastSlot("open", now.Add(-time.Hour), 2)
				fx.windows = migration.Windows{want}
				peer := entry
				peer.SourceHost = "host-b"
				peer.ImportStage = migration.IMPORTSTAGE_COMPLETE
				peer.MigrationWindowName = sql.NullString{String: want.Name, Valid: true}
				rankedVM(fx, 2, 1<<40, peer)
			}

			d := forecastDecision(t, fx.build(t), requester)
			require.Empty(t, d.Wait)
			require.Equal(t, named, d.Configured)
			require.Equal(t, &want, d.Window)
			require.True(t, d.Window.Begun())
			require.Equal(t, 1, fx.instanceReads)
			fx.poll(t, false, api.WORKERCOMMAND_FINALIZE_IMPORT)
		})
	}
}

func TestRankedDispatch_CreationHolds(t *testing.T) {
	fx := &forecastFixture{sources: map[string]string{"src": `{}`}, targets: map[string]string{"tgt": `{}`}}
	svc, ok := fx.service(t).(migration.QueueService)
	require.True(t, ok)

	bucket := migration.HostSessionsBucket("src", "host-1")
	hold := migration.Waiter{Entry: uuid.UUID{7}, Rank: migration.RankKey{Class: migration.RankFirstCopy, Capacity: 1}, Need: map[migration.Bucket]int{bucket: 4}}

	snapshot := svc.CreationHoldSnapshot()
	require.True(t, snapshot.Enabled)
	require.Empty(t, snapshot.Holds)

	// A pass of the current generation publishes its holds.
	svc.FinishCreationPass(snapshot.Generation, []migration.Waiter{hold})
	snapshot = svc.CreationHoldSnapshot()
	require.Len(t, snapshot.Holds, 1)
	require.Equal(t, hold.Entry, snapshot.Holds[0].Entry)

	// A flip of the escape clears the holds and starts a new generation: a pass that began before it publishes nothing.
	old := snapshot.Generation
	svc.SetRankedDispatch(false)
	snapshot = svc.CreationHoldSnapshot()
	require.False(t, snapshot.Enabled)
	require.Empty(t, snapshot.Holds)
	require.Greater(t, snapshot.Generation, old)
	svc.FinishCreationPass(snapshot.Generation, []migration.Waiter{hold})
	require.Empty(t, svc.CreationHoldSnapshot().Holds)

	svc.SetRankedDispatch(true)
	snapshot = svc.CreationHoldSnapshot()
	require.True(t, snapshot.Enabled)
	require.Empty(t, snapshot.Holds)
	svc.FinishCreationPass(old, []migration.Waiter{hold})
	require.Empty(t, svc.CreationHoldSnapshot().Holds)
	svc.FinishCreationPass(snapshot.Generation, []migration.Waiter{hold})
	require.Len(t, svc.CreationHoldSnapshot().Holds, 1)

	// Setting the same value again changes nothing.
	generation := svc.CreationHoldSnapshot().Generation
	svc.SetRankedDispatch(true)
	require.Equal(t, generation, svc.CreationHoldSnapshot().Generation)
	require.Len(t, svc.CreationHoldSnapshot().Holds, 1)
}

// TestKeepWaiter checks the place of a worker that does not poll (#169): KeepWaiter keeps the waiter of a final import
// that waits for host sessions, so that a worse-ranked copy does not take them meanwhile.
func TestKeepWaiter(t *testing.T) {
	now := time.Now().UTC()
	const gib = int64(1) << 30

	keep := func(svc migration.QueueService, id uuid.UUID) (migration.HostDecision, error) {
		entry, err := svc.GetByInstanceUUID(t.Context(), id)
		if err != nil {
			return migration.HostDecision{}, err
		}

		return svc.KeepWaiter(t.Context(), id, migration.VisitOf(*entry), 0)
	}

	// setupStoppable is the setup below with the small VM in a second batch "b2", so that batch "b1" of the final import
	// can stop while the small VM still runs.
	setupStoppable := func(t *testing.T) (migration.QueueService, *forecastFixture, uuid.UUID, uuid.UUID) {
		t.Helper()

		fx := &forecastFixture{sources: map[string]string{"src": `{"host_session_limit": 4}`}, targets: map[string]string{"tgt": `{}`}}
		rankedVM(fx, 1, 10*gib, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_BACKGROUND_IMPORT, ChargedHost: "host-1", ChargedSessions: 3})
		parked := warmEntry(now)
		parked.SourceHost = "host-1"
		final := rankedVM(fx, 2, 100*gib, parked)
		small := rankedVM(fx, 1, 10*gib, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_IDLE, BatchName: "b2", SourceHost: "host-1", SourceHostReadAt: now})
		svc, ok := fx.service(t).(migration.QueueService)
		require.True(t, ok)
		return svc, fx, final.InstanceUUID, small.InstanceUUID
	}

	setup := func(t *testing.T) (migration.QueueService, uuid.UUID, uuid.UUID) {
		t.Helper()

		// A running copy holds 3 of the 4 sessions of host-1; a parked final import of two disks needs 2; a small VM
		// wants its first copy (1 session).
		fx := &forecastFixture{sources: map[string]string{"src": `{"host_session_limit": 4}`}, targets: map[string]string{"tgt": `{}`}}
		rankedVM(fx, 1, 10*gib, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_BACKGROUND_IMPORT, ChargedHost: "host-1", ChargedSessions: 3})
		parked := warmEntry(now)
		parked.SourceHost = "host-1"
		final := rankedVM(fx, 2, 100*gib, parked)
		small := rankedVM(fx, 1, 10*gib, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_IDLE, SourceHost: "host-1", SourceHostReadAt: now})
		svc, ok := fx.service(t).(migration.QueueService)
		require.True(t, ok)
		return svc, final.InstanceUUID, small.InstanceUUID
	}

	t.Run("a kept waiter keeps the place of the parked final import", func(t *testing.T) {
		svc, final, small := setup(t)

		decision, err := keep(svc, final)
		require.NoError(t, err)
		require.Equal(t, migration.HostDecisionBusy, decision.Kind)
		require.Equal(t, api.WORKERCOMMAND_FINALIZE_IMPORT, decision.Command)

		command, message := rankedPoll(t, svc, small)
		require.Equal(t, api.WORKERCOMMAND_IDLE, command)
		require.Equal(t, `Waiting for the NFC sessions of ESXi host "host-1": reserved for VM "vm2", which goes first (final import)`, message)
	})

	t.Run("a kept waiter that fits protects its need while the worker starts", func(t *testing.T) {
		// Two of the four sessions are free: the parked final import fits, and a smaller first copy must not take them.
		fx := &forecastFixture{sources: map[string]string{"src": `{"host_session_limit": 4}`}, targets: map[string]string{"tgt": `{}`}}
		rankedVM(fx, 1, 10*gib, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_BACKGROUND_IMPORT, ChargedHost: "host-1", ChargedSessions: 2})
		parked := warmEntry(now)
		parked.SourceHost = "host-1"
		final := rankedVM(fx, 2, 100*gib, parked)
		small := rankedVM(fx, 1, 10*gib, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_IDLE, SourceHost: "host-1", SourceHostReadAt: now})
		svc, ok := fx.service(t).(migration.QueueService)
		require.True(t, ok)

		decision, err := keep(svc, final.InstanceUUID)
		require.NoError(t, err)
		require.Equal(t, migration.HostDecisionFits, decision.Kind)
		require.Equal(t, api.WORKERCOMMAND_FINALIZE_IMPORT, decision.Command)

		command, message := rankedPoll(t, svc, small.InstanceUUID)
		require.Equal(t, api.WORKERCOMMAND_IDLE, command)
		require.Equal(t, `Waiting for the NFC sessions of ESXi host "host-1": reserved for VM "vm2", which goes first (final import)`, message)
	})

	t.Run("a batch that stops removes the kept waiter", func(t *testing.T) {
		svc, fx, final, small := setupStoppable(t)

		decision, err := keep(svc, final)
		require.NoError(t, err)
		require.Equal(t, migration.HostDecisionBusy, decision.Kind)

		command, _ := rankedPoll(t, svc, small)
		require.Equal(t, api.WORKERCOMMAND_IDLE, command)

		fx.batchStatus = map[string]api.BatchStatusType{"b1": api.BATCHSTATUS_STOPPED}
		decision, err = svc.PreviewHostAdmission(context.Background(), final)
		require.NoError(t, err)
		require.Equal(t, migration.HostDecisionNoCopy, decision.Kind)

		decision, err = keep(svc, final)
		require.NoError(t, err)
		require.Equal(t, migration.HostDecisionNoCopy, decision.Kind)

		command, _ = rankedPoll(t, svc, small)
		require.Equal(t, api.WORKERCOMMAND_IMPORT_DISKS, command)
	})

	t.Run("without a kept waiter the small copy takes the session", func(t *testing.T) {
		svc, final, small := setup(t)

		decision, err := svc.PreviewHostAdmission(context.Background(), final)
		require.NoError(t, err)
		require.Equal(t, migration.HostDecisionBusy, decision.Kind)
		require.Equal(t, api.WORKERCOMMAND_FINALIZE_IMPORT, decision.Command)

		command, _ := rankedPoll(t, svc, small)
		require.Equal(t, api.WORKERCOMMAND_IMPORT_DISKS, command)
	})

	t.Run("the escape keeps no waiter", func(t *testing.T) {
		svc, final, small := setup(t)
		svc.SetRankedDispatch(false)

		_, err := keep(svc, final)
		require.NoError(t, err)

		command, _ := rankedPoll(t, svc, small)
		require.Equal(t, api.WORKERCOMMAND_IMPORT_DISKS, command)
	})
}

func TestParkingWaiters(t *testing.T) {
	setup := func(t *testing.T, used int) (migration.QueueService, *forecastFixture, migration.QueueEntry, uuid.UUID) {
		t.Helper()

		now := time.Now().UTC()
		fx := &forecastFixture{sources: map[string]string{"src": hostLimitFour}, targets: map[string]string{"tgt": `{}`}}
		rankedVM(fx, 1, 1<<30, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_BACKGROUND_IMPORT, ChargedHost: "h", ChargedSessions: used})
		final := rankedVM(fx, 2, 1<<30, warmEntry(now))
		small := rankedVM(fx, 1, 1<<30, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_IDLE, BatchName: "b2", SourceHost: "h", SourceHostReadAt: now})
		fx.options = []migration.QueueServiceOption{migration.WithQueueEntryOwners(migration.NewEntryOwners())}
		svc, ok := fx.service(t).(migration.QueueService)
		require.True(t, ok)
		return svc, fx, final, small.InstanceUUID
	}

	t.Run("owned polls preserve the refreshed waiter but never extend it", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			svc, _, final, small := setup(t, 3)
			ctx, id := t.Context(), final.InstanceUUID
			owners, err := svc.AcquireEntries(ctx, migration.OwnerPark, id)
			require.NoError(t, err)
			defer svc.ReleaseEntries(owners)

			preview, err := svc.PreviewHostAdmission(ctx, id)
			require.NoError(t, err)
			require.Equal(t, migration.HostDecisionNoCopy, preview.Kind)
			for i := range 14 {
				if i > 0 {
					time.Sleep(5 * time.Second)
				}

				if i%4 == 0 {
					decision, err := svc.KeepWaiter(ctx, id, migration.VisitOf(final), 0)
					require.NoError(t, err)
					require.Equal(t, migration.HostDecisionBusy, decision.Kind)
				}

				cmd, _ := rankedPoll(t, svc, id)
				require.Equal(t, api.WORKERCOMMAND_IDLE, cmd)
				cmd, message := rankedPoll(t, svc, small)
				require.Equal(t, api.WORKERCOMMAND_IDLE, cmd)
				require.Contains(t, message, "reserved for VM")
			}

			time.Sleep(25 * time.Second)
			cmd, _ := rankedPoll(t, svc, small)
			require.Equal(t, api.WORKERCOMMAND_IMPORT_DISKS, cmd)
		})
	})

	for _, cause := range []string{"reset", "stopped", "other owner", "renew with other owner"} {
		t.Run(cause, func(t *testing.T) {
			svc, fx, final, small := setup(t, 3)
			ctx, id := t.Context(), final.InstanceUUID
			_, err := svc.KeepWaiter(ctx, id, migration.VisitOf(final), 0)
			require.NoError(t, err)
			kind := migration.OwnerCancel
			switch cause {
			case "reset":
				kind = migration.OwnerPark
				fx.batchMarked = map[string]bool{"b1": true}
			case "stopped":
				kind = migration.OwnerPark
				fx.batchStatus = map[string]api.BatchStatusType{"b1": api.BATCHSTATUS_STOPPED}
			}

			owners, err := svc.AcquireEntries(ctx, kind, id)
			require.NoError(t, err)
			defer svc.ReleaseEntries(owners)

			if cause == "renew with other owner" {
				decision, err := svc.KeepWaiter(ctx, id, migration.VisitOf(final), 0)
				require.NoError(t, err)
				require.Equal(t, migration.HostDecisionNoCopy, decision.Kind)
			} else {
				cmd, _ := rankedPoll(t, svc, id)
				require.Equal(t, api.WORKERCOMMAND_IDLE, cmd)
			}

			cmd, _ := rankedPoll(t, svc, small)
			require.Equal(t, api.WORKERCOMMAND_IMPORT_DISKS, cmd)
		})
	}

	t.Run("a stale sequence cannot remove the current waiter", func(t *testing.T) {
		svc, fx, final, small := setup(t, 3)
		ctx, id := t.Context(), final.InstanceUUID
		_, err := svc.KeepWaiter(ctx, id, migration.VisitOf(final), 0)
		require.NoError(t, err)
		fx.batchStatus = map[string]api.BatchStatusType{"b1": api.BATCHSTATUS_STOPPED}
		decision, err := svc.KeepWaiter(ctx, id, migration.VisitOf(final), 1)
		require.NoError(t, err)
		require.Equal(t, migration.HostDecisionStale, decision.Kind)
		cmd, _ := rankedPoll(t, svc, small)
		require.Equal(t, api.WORKERCOMMAND_IDLE, cmd)
	})

	t.Run("the poll dispatches before a delayed renewal takes the lock", func(t *testing.T) {
		svc, _, final, small := setup(t, 1)
		ctx, id := t.Context(), final.InstanceUUID
		visit := migration.VisitOf(final)
		renew := func() (migration.HostDecision, error) {
			return svc.KeepWaiter(ctx, id, visit, 0)
		}

		_, err := renew()
		require.NoError(t, err)
		cmd, _ := rankedPoll(t, svc, id)
		require.Equal(t, api.WORKERCOMMAND_FINALIZE_IMPORT, cmd)
		decision, err := renew()
		require.NoError(t, err)
		require.Equal(t, migration.HostDecisionStale, decision.Kind)
		cmd, _ = rankedPoll(t, svc, small)
		require.Equal(t, api.WORKERCOMMAND_IMPORT_DISKS, cmd)
	})
}

// TestBeginWorkerPoll_HostLimitOrder checks the message of a copy that exceeds both host limits at once: the sessions
// message, as before the memory budget.
func TestBeginWorkerPoll_HostLimitOrder(t *testing.T) {
	now := time.Now().UTC()
	const gib = int64(1) << 30

	// VMware library, default buffers (256 KiB a session): the running copy of one disk holds 3 sessions and 1 MiB
	// (3 data and 1 query session). The new copy of two disks needs 2 sessions and 1 MiB (2 data and 2 query sessions).
	for _, ranked := range []bool{true, false} {
		fx := &forecastFixture{sources: map[string]string{"src": `{"host_session_limit": 4, "host_nfc_memory_limit_mib": 1}`}, targets: map[string]string{"tgt": `{}`}}
		rankedVM(fx, 1, 10*gib, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_BACKGROUND_IMPORT, ChargedHost: "host-1", ChargedSessions: 3})
		vm := rankedVM(fx, 2, 100*gib, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_IDLE, SourceHost: "host-1", SourceHostReadAt: now})
		svc, ok := fx.service(t).(migration.QueueService)
		require.True(t, ok)
		svc.SetRankedDispatch(ranked)

		command, message := rankedPoll(t, svc, vm.InstanceUUID)
		require.Equal(t, api.WORKERCOMMAND_IDLE, command)
		require.Equal(t, `Waiting for other disk copies on ESXi host "host-1" to finish (host_session_limit 4)`, message, "ranked %v", ranked)
	}
}

// TestPreviewHostAdmission_NoBackgroundImport checks that the preview of a VM without background import, in its
// background stage, waits for the window as the poll does.
func TestPreviewHostAdmission_NoBackgroundImport(t *testing.T) {
	now := time.Now().UTC()
	for _, begun := range []bool{false, true} {
		fx := &forecastFixture{sources: map[string]string{"src": `{}`}, targets: map[string]string{"tgt": `{}`}}
		start := now.Add(time.Hour)
		if begun {
			start = now.Add(-time.Minute)
		}

		fx.batchWindows = map[string]migration.Windows{"b1": {{Name: "w", Start: start, End: now.Add(2 * time.Hour)}}}
		entry, inst := fx.vm("src", 1, false, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_IDLE, ImportStage: migration.IMPORTSTAGE_BACKGROUND, SourceHost: "host-1", SourceHostReadAt: now})
		require.False(t, inst.Properties.SupportsBackgroundImport())
		svc, ok := fx.service(t).(migration.QueueService)
		require.True(t, ok)

		decision, err := svc.PreviewHostAdmission(context.Background(), entry.InstanceUUID)
		require.NoError(t, err)
		if begun {
			require.Equal(t, migration.HostDecisionFits, decision.Kind)
			require.Equal(t, api.WORKERCOMMAND_FINALIZE_IMPORT, decision.Command)
		} else {
			require.Equal(t, migration.HostDecisionNoCopy, decision.Kind)
		}
	}
}

// TestBeginWorkerPoll_WaiterHostRead checks that a waiter stops counting when the ESXi host read of its copy gets too
// old, also before WaiterMaxAge.
func TestBeginWorkerPoll_WaiterHostRead(t *testing.T) {
	now := time.Now().UTC()
	const gib = int64(1) << 30

	// A running copy holds 3 of the 4 sessions of host-1. The host read of the big VM stays valid for about one more
	// second; until then its waiter keeps the last session from the bounded top-up of the small VM.
	fx := &forecastFixture{sources: map[string]string{"src": `{"host_session_limit": 4}`}, targets: map[string]string{"tgt": `{}`}, configs: map[string]api.BatchConfig{"b1": {PrecutoverTopup: api.PRECUTOVERTOPUP_BOUNDED}}}
	rankedVM(fx, 1, 10*gib, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_BACKGROUND_IMPORT, ChargedHost: "host-1", ChargedSessions: 3})
	big := rankedVM(fx, 2, 500*gib, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_IDLE, SourceHost: "host-1", SourceHostReadAt: now.Add(time.Second - migration.SourceHostMaxAge)})
	warm := warmEntry(now)
	warm.SourceHost = "host-1"
	small := rankedVM(fx, 1, 10*gib, warm)
	svc, ok := fx.service(t).(migration.QueueService)
	require.True(t, ok)

	command, _ := rankedPoll(t, svc, big.InstanceUUID)
	require.Equal(t, api.WORKERCOMMAND_IDLE, command)
	command, _ = rankedPoll(t, svc, small.InstanceUUID)
	require.Equal(t, api.WORKERCOMMAND_IDLE, command)

	// The waiter of the big VM is 1.5 seconds old, far below WaiterMaxAge, but its host read is no longer valid.
	time.Sleep(1500 * time.Millisecond)
	command, _ = rankedPoll(t, svc, small.InstanceUUID)
	require.Equal(t, api.WORKERCOMMAND_IMPORT_DISKS, command)
}

// parkedCursor is the cursor stub with a valid park marker for one queue entry.
type parkedCursor struct {
	cursorStub
	id int64
}

func (c parkedCursor) Get(_ context.Context, id int64) (migration.QueueCursor, error) {
	if id == c.id {
		return migration.QueueCursor{Seq: 4, ParkSeq: sql.NullInt64{Int64: 4, Valid: true}}, nil
	}

	return migration.QueueCursor{}, nil
}

// Kills a poll of a parked entry with no owner that removes the waiter of the entry.
func TestParkingMarkerKeepsWaiter(t *testing.T) {
	now := time.Now().UTC()
	fx := &forecastFixture{sources: map[string]string{"src": hostLimitFour}, targets: map[string]string{"tgt": `{}`}}
	rankedVM(fx, 1, 1<<30, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_BACKGROUND_IMPORT, ChargedHost: "h", ChargedSessions: 3})
	final := rankedVM(fx, 2, 1<<30, warmEntry(now))
	small := rankedVM(fx, 1, 1<<30, migration.QueueEntry{MigrationStatus: api.MIGRATIONSTATUS_IDLE, BatchName: "b2", SourceHost: "h", SourceHostReadAt: now})
	fx.cursors = parkedCursor{id: final.ID}
	fx.options = []migration.QueueServiceOption{migration.WithQueueEntryOwners(migration.NewEntryOwners())}
	svc, ok := fx.service(t).(migration.QueueService)
	require.True(t, ok)

	decision, err := svc.KeepWaiter(t.Context(), final.InstanceUUID, migration.VisitOf(final), 4)
	require.NoError(t, err)
	require.Equal(t, migration.HostDecisionBusy, decision.Kind)

	command, _ := rankedPoll(t, svc, final.InstanceUUID)
	require.Equal(t, api.WORKERCOMMAND_IDLE, command)
	command, message := rankedPoll(t, svc, small.InstanceUUID)
	require.Equal(t, api.WORKERCOMMAND_IDLE, command)
	require.Contains(t, message, "which goes first")
}
