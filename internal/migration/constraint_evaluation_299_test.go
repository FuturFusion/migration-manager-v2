package migration

import (
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	incusAPI "github.com/lxc/incus/v7/shared/api"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/shared/api"
)

func evaluationInstances299() (Instance, Instance) {
	bad := Instance{UUID: uuid.UUID{1}}
	bad.Properties.Name = "42"
	bad.Properties.Location = "/private/failing-vm"
	bad.Properties.Disks = []api.InstancePropertiesDisk{{Supported: true}}

	good := Instance{UUID: uuid.UUID{2}}
	good.Properties.Name = "true"
	good.Properties.Disks = []api.InstancePropertiesDisk{{Supported: true}, {Supported: true}}
	return bad, good
}

// An expression that passes the batch validation can fail when it runs for a VM, or give no boolean: such a failure
// is ErrIncludeExpressionEvaluation and keeps its text; a compile failure is not (#299).
func TestMatchesCriteria_EvaluationClassification299(t *testing.T) {
	bad, good := evaluationInstances299()
	for _, tc := range []struct {
		expression string
		prefix     string
	}{
		{"disks[1].supported == true", `Failed to run include expression "disks[1].supported == true" with instance `},
		{"fromJSON(name)", `Include expression "fromJSON(name)" does not evaluate to boolean result: `},
	} {
		t.Run(tc.expression, func(t *testing.T) {
			batch := Batch{
				Name:              "batch",
				Status:            api.BATCHSTATUS_DEFINED,
				IncludeExpression: "true",
				Constraints:       []api.BatchConstraint{{Name: "rule", IncludeExpression: tc.expression}},
				Defaults:          api.BatchDefaults{Placement: api.BatchPlacement{Target: "tgt", TargetProject: "default", StoragePool: "default"}},
				Config: api.BatchConfig{
					BackgroundSyncInterval:   api.AsDuration(time.Minute),
					FinalBackgroundSyncLimit: api.AsDuration(time.Minute),
				},
			}

			require.NoError(t, batch.Validate())

			match, err := bad.MatchesCriteria(tc.expression, false)
			require.False(t, match)
			require.ErrorIs(t, err, ErrIncludeExpressionEvaluation)
			require.NotErrorIs(t, err, ErrConstraintEvaluation)
			require.True(t, strings.HasPrefix(err.Error(), tc.prefix), "%v", err)
			require.False(t, incusAPI.StatusErrorCheck(err, http.StatusNotFound))

			match, err = good.MatchesCriteria(tc.expression, false)
			require.NoError(t, err)
			require.True(t, match)
		})
	}

	match, err := bad.MatchesCriteria("cpus ==", false)
	require.False(t, match)
	require.ErrorContains(t, err, `Failed to compile include expression "cpus =="`)
	require.NotErrorIs(t, err, ErrIncludeExpressionEvaluation)
	require.NotErrorIs(t, err, ErrConstraintEvaluation)
	require.False(t, incusAPI.StatusErrorCheck(err, http.StatusNotFound))
}

// A constraint that fails for the requester or for a counted peer gives the entry no window and a 404 that names the
// constraint, the batch and the failing VM, with no expression or VM data; the configured flag stays (#299).
func TestGetNextWindow_ConstraintEvaluation299(t *testing.T) {
	bad, good := evaluationInstances299()
	for _, tc := range []struct {
		expression string
		reason     string
	}{
		{"disks[1].supported == true", "failed at run time"},
		{"fromJSON(name)", "returned a non-boolean result"},
	} {
		rule := api.BatchConstraint{Name: "rule", IncludeExpression: tc.expression, MaxConcurrentInstances: 1}
		want := fmt.Sprintf(`constraint "rule" of batch "batch" %s for instance %q`, tc.reason, bad.UUID)
		for _, peer := range []bool{false, true} {
			q := QueueEntry{InstanceUUID: bad.UUID, BatchName: "batch", MigrationStatus: api.MIGRATIONSTATUS_IDLE}
			entries := QueueEntries{q}
			instances := Instances{bad}
			if peer {
				q.InstanceUUID = good.UUID
				other := QueueEntry{InstanceUUID: bad.UUID, BatchName: q.BatchName, MigrationStatus: api.MIGRATIONSTATUS_FINAL_IMPORT}
				entries = QueueEntries{q, other}
				instances = Instances{good, bad}
			}

			for _, configured := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/peer=%t/configured=%t", tc.expression, peer, configured), func(t *testing.T) {
					b := &forecastWindowInputs{
						batch:     Batch{Name: q.BatchName, Constraints: []api.BatchConstraint{rule}},
						entries:   entries,
						instances: instances,
					}

					if configured {
						b.windows = Windows{{Name: "open"}}
					}

					w, gotConfigured, err := windowResolver299(b).getNextWindow(t.Context(), q)
					require.Nil(t, w)
					require.Equal(t, configured, gotConfigured)
					require.True(t, incusAPI.StatusErrorCheck(err, http.StatusNotFound))
					require.ErrorIs(t, err, ErrConstraintEvaluation)
					require.EqualError(t, err, want)
					require.NotContains(t, err.Error(), tc.expression)
					require.NotContains(t, err.Error(), bad.Properties.Location)
				})
			}
		}
	}
}
