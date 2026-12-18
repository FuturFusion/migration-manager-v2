package target

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

// Only a marked pass is a final import; the mark survives the other values of the pass.
func TestFinalImport(t *testing.T) {
	ctx := context.Background()
	require.False(t, FinalImport(ctx))
	require.False(t, FinalImport(WithFullCopyForbidden(ctx)))

	final := WithFinalImport(ctx)
	require.True(t, FinalImport(final))
	require.True(t, FinalImport(WithCursors(WithFullCopyForbidden(final), nil, nil)))
	require.False(t, FullCopyForbidden(final))
}
