package cmds

import (
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/shared/api"
)

// The cold-migration warning reads the same in the API reference, the batch docs and both CLI editor headers.
func TestColdMigrationWarning(t *testing.T) {
	require.Equal(t, "VMs without background import will be powered off while all disks are copied in full. Downtime may last several hours.", api.ColdMigrationWarning)

	spec, err := os.ReadFile("../../../../doc/rest-api.yaml")
	require.NoError(t, err)
	require.Equal(t, 2, strings.Count(string(spec), api.ColdMigrationWarning))
	require.Contains(t, string(spec), "description: Allow migration of instances with no background import support. "+api.ColdMigrationWarning+"\n")
	require.Contains(t, string(spec), "description: If true, restrictions that put the VM in a blocked state, preventing migration, will be ignored. "+api.ColdMigrationWarning+"\n")

	docs, err := os.ReadFile("../../../../doc/reference/batches.md")
	require.NoError(t, err)
	require.Contains(t, string(docs), api.ColdMigrationWarning)

	require.Contains(t, (&cmdBatchEdit{}).helpTemplate(), "### "+api.ColdMigrationWarning)
	require.Contains(t, (&cmdInstanceOverrideUpdate{}).helpTemplate(), "### "+api.ColdMigrationWarning)
}

// The existing-snapshots warning reads the same in the batch docs, the UI and the CLI editor header.
func TestExistingSnapshotsWarning(t *testing.T) {
	docs, err := os.ReadFile("../../../../doc/reference/batches.md")
	require.NoError(t, err)
	require.Contains(t, string(docs), api.ExistingSnapshotsWarning)

	ui, err := os.ReadFile("../../../../ui/src/util/batch.ts")
	require.NoError(t, err)
	require.Contains(t, string(ui), api.ExistingSnapshotsWarning)

	help := (&cmdBatchEdit{}).helpTemplate()
	require.Contains(t, help, "###\n### config.instance_restriction_overrides.allow_existing_snapshots:\n### "+api.ExistingSnapshotsWarning+"\n###")
	for _, line := range strings.Split(help, "\n") {
		require.True(t, strings.HasPrefix(line, "###"), line)
	}
}
