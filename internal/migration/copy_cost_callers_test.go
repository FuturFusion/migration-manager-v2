package migration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/shared/api"
)

type fitViewSources struct {
	SourceService
	reads map[string]int
}

func (s *fitViewSources) GetByName(ctx context.Context, name string) (*Source, error) {
	s.reads[name]++
	switch name {
	case "missing":
		return nil, ErrNotFound
	case "broken":
		return &Source{SourceType: api.SOURCETYPE_VMWARE, Properties: json.RawMessage(`{`)}, nil
	case "buffers":
		return &Source{Name: name, SourceType: api.SOURCETYPE_VMWARE, Properties: json.RawMessage(`{"disk_library":"openvddk","nfc_sessions":1,"nfc_buffer_size_64kb":32,"nfc_buffer_count":8,"host_nfc_memory_limit_mib":24}`)}, nil
	case "nsx":
		return &Source{Name: name, SourceType: api.SOURCETYPE_NSX_T, Properties: json.RawMessage(`{"disk_library":"openvddk","nfc_sessions":4,"nfc_buffer_size_64kb":32}`)}, nil
	default:
		return &Source{Name: name, SourceType: api.SOURCETYPE_VMWARE, Properties: json.RawMessage(`{"disk_library":"openvddk","nfc_sessions":4,"nfc_buffer_size_64kb":32}`)}, nil
	}
}

func TestCopyFitView(t *testing.T) {
	const note = " (NFC sessions per disk lowered from 4 to 3 to fit the 48 MiB host NFC memory limit)"
	sources := &fitViewSources{reads: map[string]int{}}
	lookup := QueueViewSources(t.Context(), sources)
	inst := copyPlanInstance(1, 1)
	inst.Source = "src"
	q := QueueEntry{MigrationStatusMessage: "Status", DiskLibrary: api.DISKLIBRARY_OPENVDDK}
	view := func() string {
		return q.ToAPIViewWithSource(inst, copyPlanT0, Window{}, lookup).MigrationStatusMessage
	}

	for _, status := range []api.MigrationStatusType{
		api.MIGRATIONSTATUS_BLOCKED, api.MIGRATIONSTATUS_WAITING_IMPORT, api.MIGRATIONSTATUS_POST_IMPORT,
		api.MIGRATIONSTATUS_WORKER_DONE, api.MIGRATIONSTATUS_FINISHED, api.MIGRATIONSTATUS_CANCELED,
		api.MIGRATIONSTATUS_ERROR, api.MIGRATIONSTATUS_CONFLICT,
	} {
		q.MigrationStatus = status
		require.Equal(t, "Status", view(), status)
	}

	q.MigrationStatus = api.MIGRATIONSTATUS_IDLE
	q.ImportStage = IMPORTSTAGE_COMPLETE
	require.Equal(t, "Status", view())
	require.Empty(t, sources.reads)

	q.ImportStage = IMPORTSTAGE_BACKGROUND
	for _, status := range []api.MigrationStatusType{
		api.MIGRATIONSTATUS_WAITING, api.MIGRATIONSTATUS_CREATING, api.MIGRATIONSTATUS_IDLE,
		api.MIGRATIONSTATUS_BACKGROUND_IMPORT, api.MIGRATIONSTATUS_FINAL_IMPORT,
	} {
		q.MigrationStatus = status
		base := q.ToAPIView(inst, copyPlanT0, Window{})
		require.Equal(t, base.MigrationStatusMessage+note, view(), status)
		require.Equal(t, "Status", q.MigrationStatusMessage)
	}

	q.MigrationStatus = api.MIGRATIONSTATUS_IDLE
	q.ImportStage = QueueEntry{}.ImportStage
	require.Equal(t, "Status ("+ColdMigrationMark+")"+note, view())
	require.Equal(t, 1, sources.reads["src"])

	q.MigrationStatus = api.MIGRATIONSTATUS_FINAL_IMPORT
	q.DiskLibrary = api.DISKLIBRARY_VMWARE
	require.Equal(t, "Status", view())
	q.DiskLibrary = api.DISKLIBRARY_OPENVDDK
	for _, name := range []string{"missing", "broken"} {
		inst.Source = name
		require.Equal(t, "Status", view())
		require.Equal(t, "Status", view())
		require.Equal(t, 1, sources.reads[name])
	}

	inst.Source = "buffers"
	require.Equal(t, "Status (NFC buffers lowered from 2048 KiB x 8 to 2048 KiB x 6 to fit the 24 MiB host NFC memory limit)", view())
	inst.Source = "nsx"
	require.Equal(t, "Status", view())

	inst = copyPlanInstance(1)
	inst.Source = "src"
	require.Equal(t, "Status", view())
	lookup = QueueViewSources(t.Context(), sources)
	require.Equal(t, "Status", view())
	require.Equal(t, 2, sources.reads["src"])
}

func TestCopyFitWarning(t *testing.T) {
	var output bytes.Buffer
	old := slog.Default()
	t.Cleanup(func() { slog.SetDefault(old) })
	slog.SetDefault(slog.New(slog.NewJSONHandler(&output, nil)))
	inst := copyPlanInstance(1, 1)
	inst.Source = "src"
	inst.UUID = uuid.UUID{1}
	props := api.VMwareProperties{NFCSessions: 4, NFCBufferSizeIn64KB: 32}
	profile, err := SelectVMCopyProfile(props, api.DISKLIBRARY_OPENVDDK, inst)
	require.NoError(t, err)
	require.NotNil(t, profile.fit)

	svc := queueService{}
	entry := QueueEntry{InstanceUUID: inst.UUID, DiskLibrary: api.DISKLIBRARY_OPENVDDK}
	decision, err := svc.decideCopy(t.Context(), entry, inst, props, copyLimits{}, api.WORKERCOMMAND_IMPORT_DISKS, Window{}, copyPlanT0)
	require.NoError(t, err)
	require.Equal(t, HostDecisionUnknownHost, decision.Kind)
	require.Nil(t, decision.fit)

	a := workerAdmission{fresh: true, fit: profile.fit}
	var command WorkerCommand
	command.Command = api.WORKERCOMMAND_IMPORT_DISKS
	failure := errors.New("Commit failed")
	_, err = svc.publishWorkerCommand(inst.UUID, command, a, failure)
	require.ErrorIs(t, err, failure)
	a.warnCopyFit(inst.UUID, api.WORKERCOMMAND_IDLE)
	a.fresh = false
	a.warnCopyFit(inst.UUID, command.Command)
	a.fresh = true
	workerAdmission{fresh: true}.warnCopyFit(inst.UUID, command.Command)
	require.Empty(t, output.String())

	for _, kind := range []api.WorkerCommandType{api.WORKERCOMMAND_IMPORT_DISKS, api.WORKERCOMMAND_FINALIZE_IMPORT} {
		a.warnCopyFit(inst.UUID, kind)
		require.True(t, json.Valid(output.Bytes()), "expected exactly one JSON log record")
		// The numbers are decoded as json.Number, so that they compare exactly.
		var event map[string]any
		decoder := json.NewDecoder(bytes.NewReader(output.Bytes()))
		decoder.UseNumber()
		require.NoError(t, decoder.Decode(&event))
		require.Equal(t, "WARN", event["level"])
		require.Contains(t, event["msg"], "the stored source settings are unchanged")
		require.Equal(t, inst.UUID.String(), event["instance"])
		require.Equal(t, inst.GetName(), event["vm"])
		require.Equal(t, inst.Source, event["source"])
		require.Equal(t, kind == api.WORKERCOMMAND_FINALIZE_IMPORT, event["final_import"])
		require.Equal(t, "openvddk", event["library"])
		require.Equal(t, json.Number("2"), event["parallel_disks"])
		require.Equal(t, profile.fit.note(), event["adjustment"])
		require.Equal(t, json.Number(fmt.Sprint(64<<20)), event["estimated_nfc_memory_bytes_from"])
		require.Equal(t, json.Number(fmt.Sprint(48<<20)), event["estimated_nfc_memory_bytes_to"])
		require.Equal(t, json.Number("8"), event["data_sessions_from"])
		require.Equal(t, json.Number("6"), event["data_sessions_to"])
		require.Equal(t, json.Number("48"), event["host_nfc_memory_limit_mib"])
		require.NotContains(t, event, "host_session_limit")
		output.Reset()
	}
}

// TestCopyFitWarningFields checks the fields of the fit warning for other libraries, disk counts and limits than
// TestCopyFitWarning: each field follows its own copy.
func TestCopyFitWarningFields(t *testing.T) {
	var output bytes.Buffer
	old := slog.Default()
	t.Cleanup(func() { slog.SetDefault(old) })
	slog.SetDefault(slog.New(slog.NewJSONHandler(&output, nil)))

	tests := []struct {
		name     string
		props    api.VMwareProperties
		library  api.DiskLibrary
		disks    int
		fields   map[string]any
		absent   string
		adjusted string
	}{
		{
			name:     "VMware library, three disks, a 7 MiB budget",
			props:    api.VMwareProperties{NFCBufferSizeIn64KB: 32, HostNFCMemoryLimitMiB: 7},
			library:  api.DISKLIBRARY_VMWARE,
			disks:    3,
			fields:   map[string]any{"library": "vmware", "parallel_disks": json.Number("2"), "data_sessions_from": json.Number("2"), "data_sessions_to": json.Number("2"), "estimated_nfc_memory_bytes_from": json.Number(fmt.Sprint(32 << 20)), "estimated_nfc_memory_bytes_to": json.Number(fmt.Sprint(7 << 20)), "host_nfc_memory_limit_mib": json.Number("7")},
			absent:   "host_session_limit",
			adjusted: "NFC buffers lowered from 2048 KiB x 4 to 1792 KiB x 1 to fit the 7 MiB host NFC memory limit",
		},
		{
			name:     "OpenVDDK, one disk, a session limit of 6",
			props:    api.VMwareProperties{NFCSessions: 8, HostSessionLimit: 6, HostNFCMemoryLimitMiB: -1},
			library:  api.DISKLIBRARY_OPENVDDK,
			disks:    1,
			fields:   map[string]any{"library": "openvddk", "parallel_disks": json.Number("1"), "data_sessions_from": json.Number("8"), "data_sessions_to": json.Number("6"), "estimated_nfc_memory_bytes_from": json.Number(fmt.Sprint(2 << 20)), "estimated_nfc_memory_bytes_to": json.Number(fmt.Sprint(1536 << 10)), "host_session_limit": json.Number("6")},
			absent:   "host_nfc_memory_limit_mib",
			adjusted: "NFC sessions per disk lowered from 8 to 6 to fit the host session limit of 6",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			output.Reset()
			inst := copyPlanInstance(make([]int64, tc.disks)...)
			inst.Source = "src"
			profile, err := SelectVMCopyProfile(tc.props, tc.library, inst)
			require.NoError(t, err)
			require.NotNil(t, profile.fit)

			workerAdmission{fresh: true, fit: profile.fit}.warnCopyFit(uuid.UUID{2}, api.WORKERCOMMAND_IMPORT_DISKS)
			require.True(t, json.Valid(output.Bytes()), "expected exactly one JSON log record")
			var event map[string]any
			decoder := json.NewDecoder(bytes.NewReader(output.Bytes()))
			decoder.UseNumber()
			require.NoError(t, decoder.Decode(&event))
			require.Equal(t, tc.adjusted, event["adjustment"])
			for field, want := range tc.fields {
				require.Equal(t, want, event[field], field)
			}

			require.NotContains(t, event, tc.absent)
		})
	}
}

// TestCopyCostCallers pins the numbers of the two callers of CopyCostOf: the host admission of the dispatch and the
// price of the creation forecast charge what CopyCostOf returns for the profile of the queued library, in NFC sessions
// and in NFC memory.
func TestCopyCostCallers(t *testing.T) {
	sources := []struct {
		name    string
		props   api.VMwareProperties
		library api.DiskLibrary

		// perDisk is the sessions per disk without host limits. session is the NFC memory of one session and query the
		// query sessions per disk.
		perDisk int
		session int64
		query   int

		// inherited marks a source without nfc_sessions whose OpenVDDK sessions per disk follow the host limits: only a
		// default above one session can be lowered.
		inherited bool
	}{
		{name: "VMware library", props: api.VMwareProperties{DiskLibrary: api.DISKLIBRARY_VMWARE}, library: api.DISKLIBRARY_VMWARE, perDisk: 1, session: 256 << 10, query: 1},
		{name: "VMware library with buffer settings", props: api.VMwareProperties{NFCBufferCount: 8}, library: api.DISKLIBRARY_VMWARE, perDisk: 1, session: 512 << 10, query: 1},
		{name: "OpenVDDK without nfc_sessions", props: api.VMwareProperties{}, library: api.DISKLIBRARY_OPENVDDK, perDisk: api.DefaultOpenVDDKNFCSessions, session: 256 << 10, inherited: api.DefaultOpenVDDKNFCSessions > 1},
		{name: "OpenVDDK without nfc_sessions, 2 MiB buffers", props: api.VMwareProperties{NFCBufferSizeIn64KB: 32, NFCBufferCount: 1}, library: api.DISKLIBRARY_OPENVDDK, perDisk: api.DefaultOpenVDDKNFCSessions, session: 2 << 20, inherited: api.DefaultOpenVDDKNFCSessions > 1},
		{name: "OpenVDDK with nfc_sessions 1", props: api.VMwareProperties{NFCSessions: 1}, library: api.DISKLIBRARY_OPENVDDK, perDisk: 1, session: 256 << 10},
		{name: "OpenVDDK with nfc_sessions 2", props: api.VMwareProperties{NFCSessions: 2}, library: api.DISKLIBRARY_OPENVDDK, perDisk: 2, session: 256 << 10},
		{name: "OpenVDDK with nfc_sessions 4", props: api.VMwareProperties{NFCSessions: 4}, library: api.DISKLIBRARY_OPENVDDK, perDisk: 4, session: 256 << 10},
		{name: "OpenVDDK with nfc_sessions 16", props: api.VMwareProperties{NFCSessions: 16}, library: api.DISKLIBRARY_OPENVDDK, perDisk: 16, session: 256 << 10},
		{name: "the queued library decides, not the library of the source", props: api.VMwareProperties{DiskLibrary: api.DISKLIBRARY_VMWARE, NFCSessions: 4}, library: api.DISKLIBRARY_OPENVDDK, perDisk: 4, session: 256 << 10},
	}

	// The index is the number of disks, the value the disks that a worker copies at the same time.
	for disks, parallel := range []int{0, 1, 2, 2, 2} {
		for _, tc := range sources {
			t.Run(fmt.Sprintf("%s, %d disks", tc.name, disks), func(t *testing.T) {
				want := tc.perDisk * parallel
				wantMemory := int64(want+tc.query*parallel) * tc.session

				instance := copyPlanInstance(make([]int64, disks)...)
				instance.UUID = uuid.UUID{1}
				instance.Source = "src"

				// Without host limits the sessions per disk are not lowered.
				props := tc.props
				props.HostSessionLimit = -1
				props.HostNFCMemoryLimitMiB = -1

				profile, err := SelectCopyProfile(props, tc.library)
				require.NoError(t, err)
				require.Equal(t, tc.perDisk, profile.Policy.SessionsPerDisk())

				cost := CopyCostOf(instance, profile, tc.library)
				require.Equal(t, CopyCost{Sessions: want, MemoryBytes: wantMemory}, cost)

				entry := QueueEntry{
					InstanceUUID:     instance.UUID,
					BatchName:        "b1",
					Placement:        api.Placement{TargetName: "tgt"},
					DiskLibrary:      tc.library,
					SourceHost:       "host-1",
					SourceHostReadAt: copyPlanT0,
				}

				// The dispatch. Without a host limit and a memory budget it returns the charge to store, and it reads no
				// queue state.
				svc := queueService{}
				dispatched, message, err := svc.admitHostSessions(context.Background(), entry, instance, props)
				require.NoError(t, err)
				require.Empty(t, message)
				require.Equal(t, hostCharge{host: "host-1", sessions: cost.Sessions}, dispatched)

				// A limit one below the cost is irreducible only if there is less than one session per parallel disk.
				unread := entry
				unread.SourceHostReadAt = time.Time{}
				if cost.Sessions >= 2 {
					limited := props
					limited.HostSessionLimit = cost.Sessions - 1

					charge, message, err := svc.admitHostSessions(context.Background(), unread, instance, limited)
					require.NoError(t, err)
					require.Equal(t, hostCharge{}, charge)
					if limited.HostSessionLimit < parallel {
						require.Contains(t, message, fmt.Sprintf("The disk copy needs %d NFC sessions (parallel disks: %d, sessions per disk: %d, library %q), exceeding host_session_limit %d.", cost.Sessions, parallel, tc.perDisk, tc.library, cost.Sessions-1))
					} else {
						require.Equal(t, "Waiting for the ESXi host of the VM to be read from the source", message)
						width := parallel
						if tc.inherited {
							width = api.MaxParallelDisks
						}

						fitted, err := SelectVMCopyProfile(limited, tc.library, instance)
						require.NoError(t, err)
						require.Equal(t, max(1, limited.HostSessionLimit/width), fitted.Policy.SessionsPerDisk())
					}
				}

				// Every copy here fits a budget one MiB below its cost after a session or buffer reduction.
				if cost.MemoryBytes >= 2<<20 && cost.MemoryBytes%(1<<20) == 0 {
					budgeted := props
					budgeted.HostNFCMemoryLimitMiB = int(cost.MemoryBytes>>20) - 1

					charge, message, err := svc.admitHostSessions(context.Background(), unread, instance, budgeted)
					require.NoError(t, err)
					require.Equal(t, hostCharge{}, charge)
					require.Equal(t, "Waiting for the ESXi host of the VM to be read from the source", message)
					fitted, err := SelectVMCopyProfile(budgeted, tc.library, instance)
					require.NoError(t, err)
					require.LessOrEqual(t, CopyCostOf(instance, fitted, tc.library).MemoryBytes, cost.MemoryBytes-(1<<20))
				}

				// Limits of exactly the cost: the copy is not oversized. Its host read is too old, so it waits for that
				// read and reads no queue state.
				if cost.Sessions >= 1 {
					exact := props
					exact.HostSessionLimit = cost.Sessions
					if cost.MemoryBytes%(1<<20) == 0 {
						exact.HostNFCMemoryLimitMiB = int(cost.MemoryBytes >> 20)
					}

					stale := entry
					stale.SourceHostReadAt = time.Time{}

					charge, message, err := svc.admitHostSessions(context.Background(), stale, instance, exact)
					require.NoError(t, err)
					require.Equal(t, hostCharge{}, charge)
					require.Equal(t, "Waiting for the ESXi host of the VM to be read from the source", message)
				}

				// The forecast prices what the dispatch charges, for every host limit: the profile of SelectVMCopyProfile.
				// A source with nfc_sessions changes its price with the host limit only when the fit lowers it (#592).
				for _, hostLimit := range []int{-1, 0, 4} {
					for _, memoryLimit := range []int{-1, 0, 1} {
						limits := props
						limits.HostSessionLimit = hostLimit
						limits.HostNFCMemoryLimitMiB = memoryLimit

						limitedProfile, err := SelectVMCopyProfile(limits, tc.library, instance)
						require.NoError(t, err)

						limitedCost := CopyCostOf(instance, limitedProfile, tc.library)
						fitted := limitedProfile.fit != nil
						if !tc.inherited && !fitted {
							require.Equal(t, cost, limitedCost)
						}

						forecast := &CreationForecast{asOf: copyPlanT0, sources: map[string]api.VMwareProperties{"src": limits}}

						priced, err := forecast.price(entry, instance)
						require.NoError(t, err)
						require.Equal(t, forecastCharge{source: "src", target: "tgt", batch: "b1", host: forecastHost{source: "src", host: "host-1"}, hostCost: max(1, limitedCost.Sessions), hostMemory: max(1, limitedCost.MemoryBytes)}, priced)

						// A VM without disks holds no session and no memory in the dispatch charge, and the forecast keeps
						// its minimum of one in both dimensions. Every other VM has one number in both.
						if disks == 0 {
							require.Zero(t, limitedCost.Sessions)
							require.Zero(t, limitedCost.MemoryBytes)
							require.Equal(t, 1, priced.hostCost)
							require.Equal(t, int64(1), priced.hostMemory)
						} else if !tc.inherited && !fitted {
							require.Equal(t, dispatched.sessions, priced.hostCost)
						}
					}
				}
			})
		}
	}
}

// TestCopyCostCallersRefuseAnInvalidPolicy pins that both callers still refuse a disk policy that is not valid for the
// queued library, with the error of the source validation and with or without a host limit.
func TestCopyCostCallersRefuseAnInvalidPolicy(t *testing.T) {
	cases := []struct {
		name    string
		props   api.VMwareProperties
		library api.DiskLibrary
	}{
		{name: "too many sessions", props: api.VMwareProperties{NFCSessions: 17}, library: api.DISKLIBRARY_OPENVDDK},
		{name: "sessions with the VMware library", props: api.VMwareProperties{NFCSessions: 4}, library: api.DISKLIBRARY_VMWARE},
		{name: "invalid transports", props: api.VMwareProperties{Transports: []string{"nbd", "nbdssl"}}, library: api.DISKLIBRARY_OPENVDDK},
		{name: "unknown library", props: api.VMwareProperties{}, library: api.DiskLibrary("other")},
	}

	for _, tc := range cases {
		for _, hostLimit := range []int{-1, 0, 4} {
			t.Run(fmt.Sprintf("%s, host_session_limit %d", tc.name, hostLimit), func(t *testing.T) {
				props := tc.props
				props.HostSessionLimit = hostLimit

				_, wantErr := props.DiskPolicy(tc.library)
				require.Error(t, wantErr)

				instance := copyPlanInstance(1, 1)
				instance.Source = "src"
				entry := QueueEntry{DiskLibrary: tc.library, SourceHost: "host-1", SourceHostReadAt: copyPlanT0}

				charge, message, err := queueService{}.admitHostSessions(context.Background(), entry, instance, props)
				require.NoError(t, err)
				require.Equal(t, hostCharge{}, charge)
				require.Equal(t, fmt.Sprintf("Waiting for source %q. The disk policy for queued library %q is invalid because %v. ", "src", tc.library, wantErr)+sourceChangeHint, message)

				forecast := &CreationForecast{asOf: copyPlanT0, sources: map[string]api.VMwareProperties{"src": props}}

				priced, err := forecast.price(entry, instance)
				require.EqualError(t, err, wantErr.Error())
				require.Equal(t, forecastCharge{}, priced)
			})
		}
	}
}
