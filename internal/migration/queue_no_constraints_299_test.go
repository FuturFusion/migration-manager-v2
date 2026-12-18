package migration

import (
	"database/sql"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"
	incusAPI "github.com/lxc/incus/v7/shared/api"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/shared/api"
)

func windowResolver299(b *forecastWindowInputs) queueService {
	return queueService{
		repo:     forecastWindowQueue{inputs: b},
		instance: forecastWindowInstances{inputs: b},
		batch:    forecastWindowBatch{batch: b.batch},
		window:   forecastWindowList{windows: b.windows},
	}
}

// Without constraints the window lookup never evaluates an expression, and its answers are those of the code before
// #299: this test passes unchanged on main before the fix (the large-Windows shape has no constraints).
func TestGetNextWindow_NoConstraints299(t *testing.T) {
	now := time.Now().UTC()
	open := Window{Name: "open", Start: now.Add(-time.Hour), End: now.Add(time.Hour), Config: api.MigrationWindowConfig{Capacity: 1}}
	locked := open
	locked.Lockout = now.Add(-time.Minute)
	full := map[string]int{open.Name: 1}

	for name, constraints := range map[string][]api.BatchConstraint{"nil": nil, "empty": {}} {
		for _, tc := range []struct {
			name       string
			windows    Windows
			inUse      map[string]int
			assignment sql.NullString
			want       *Window
			configured bool
			wantErr    string
		}{
			{name: "none", want: &Window{}},
			{name: "open", windows: Windows{open}, want: &open, configured: true},
			{name: "full", windows: Windows{open}, inUse: full, configured: true, wantErr: "No available migration windows"},
			{name: "assigned", windows: Windows{locked}, inUse: full, assignment: sql.NullString{String: open.Name, Valid: true}, want: &locked, configured: true},
		} {
			t.Run(name+"/"+tc.name, func(t *testing.T) {
				q := QueueEntry{InstanceUUID: uuid.UUID{1}, BatchName: "b", MigrationStatus: api.MIGRATIONSTATUS_IDLE, MigrationWindowName: tc.assignment}
				s := windowResolver299(&forecastWindowInputs{
					batch:     Batch{Name: q.BatchName, Constraints: constraints},
					entries:   QueueEntries{q},
					instances: Instances{{UUID: q.InstanceUUID}},
					windows:   tc.windows,
					inUse:     tc.inUse,
				})
				s.windowMatch = func(Instance, string) (bool, error) {
					t.Fatal("matched a constraint on an unconstrained batch")
					return false, nil
				}

				w, configured, err := s.getNextWindow(t.Context(), q)
				require.Equal(t, tc.want, w)
				require.Equal(t, tc.configured, configured)
				require.Equal(t, tc.wantErr != "", incusAPI.StatusErrorCheck(err, http.StatusNotFound))
				if tc.wantErr == "" {
					require.NoError(t, err)
				} else {
					require.EqualError(t, err, tc.wantErr)
				}
			})
		}
	}
}
