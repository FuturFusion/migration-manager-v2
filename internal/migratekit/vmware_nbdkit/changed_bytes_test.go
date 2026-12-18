package vmware_nbdkit

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migratekit/passbytes"
)

func TestRecordCompletedCopy(t *testing.T) {
	type copyDone struct {
		fullCopy bool
		runV2V   bool
		changed  int64
	}

	seven := int64(7)
	thirty := int64(30)

	tests := []struct {
		name   string
		copies []copyDone
		want   *int64
	}{
		{name: "incremental copies add their changed bytes", copies: []copyDone{{changed: 7}, {changed: 23}}, want: &thirty},
		{name: "a full copy makes the pass unknown", copies: []copyDone{{changed: 7}, {fullCopy: true, changed: 100}}, want: nil},
		{name: "a conversion copy makes the pass unknown", copies: []copyDone{{changed: 7}, {runV2V: true, changed: 7}}, want: nil},
		{name: "a retry of a disk counts again", copies: []copyDone{{changed: 7}, {changed: 0}}, want: &seven},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx, changes := passbytes.With(context.Background())
			for _, c := range tc.copies {
				recordCompletedCopy(ctx, c.fullCopy, c.runV2V, c.changed)
			}

			require.Equal(t, tc.want, changes.Value())
		})
	}

	// A context without a counter records nothing and does not fail.
	recordCompletedCopy(context.Background(), false, false, 7)
}
