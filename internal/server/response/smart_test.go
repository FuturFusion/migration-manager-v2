package response_test

import (
	"fmt"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/server/response"
)

func TestSmartError(t *testing.T) {
	tt := []struct {
		name string
		err  error

		wantCode    int
		wantMessage string
	}{
		{
			name: "migration validation error",
			err:  migration.NewValidationErrf("foobar"),

			wantCode:    http.StatusBadRequest,
			wantMessage: "foobar",
		},
		{
			name: "busy entry",
			err:  fmt.Errorf("Instance busy: %w", migration.ErrEntryBusy),

			wantCode:    http.StatusServiceUnavailable,
			wantMessage: "Instance busy: Entry busy",
		},
		{
			name: "busy entry that also wraps a 400 error stays retryable",
			err:  fmt.Errorf("Instance busy: %w (%w)", migration.ErrOperationNotPermitted, migration.ErrEntryBusy),

			wantCode:    http.StatusServiceUnavailable,
			wantMessage: "Instance busy: Operation not permitted (Entry busy)",
		},
		{
			name: "operation not permitted",
			err:  fmt.Errorf("Refused: %w", migration.ErrOperationNotPermitted),

			wantCode:    http.StatusBadRequest,
			wantMessage: "Refused: Operation not permitted",
		},
	}

	for _, tc := range tt {
		t.Run(tc.name, func(t *testing.T) {
			resp := response.SmartError(tc.err)

			require.Equal(t, tc.wantCode, resp.Code())
			require.Equal(t, tc.wantMessage, resp.String())
		})
	}
}
