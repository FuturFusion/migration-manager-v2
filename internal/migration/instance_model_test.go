package migration_test

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/shared/api"
)

func TestInstanceUpdateMonitoring(t *testing.T) {
	collected := time.Now().UTC()
	instance := migration.Instance{Properties: api.InstanceProperties{Monitoring: &api.InstanceMonitoring{
		Source: "ops", ResourceID: "vm", CollectedAt: collected,
		Metrics:     map[string]float64{"cpu|usage_average": 12.5},
		SampleTimes: map[string]time.Time{"cpu|usage_average": collected},
	}}}
	failed := api.InstanceMonitoring{Source: "ops", ResourceID: "vm", AttemptedAt: collected.Add(time.Minute), Error: "Refresh failed"}
	require.True(t, instance.UpdateMonitoring(failed))
	require.Equal(t, collected, instance.Properties.Monitoring.CollectedAt)
	require.InDelta(t, 12.5, instance.Properties.Monitoring.Metrics["cpu|usage_average"], 0.001)
	require.Equal(t, "Refresh failed", instance.Properties.Monitoring.Error)
	require.False(t, instance.UpdateMonitoring(failed))
	require.False(t, instance.UpdateMonitoring(api.InstanceMonitoring{Source: "ops", ResourceID: "vm", AttemptedAt: collected}))
	require.True(t, instance.UpdateMonitoring(api.InstanceMonitoring{Source: "ops", ResourceID: "vm", CollectedAt: collected.Add(time.Minute), AttemptedAt: collected.Add(2 * time.Minute)}))
	require.Empty(t, instance.Properties.Monitoring.Error)
	require.Empty(t, instance.Properties.Monitoring.Metrics)
}

func TestInstance_GetOSType(t *testing.T) {
	tests := []struct {
		name     string
		instance migration.Instance

		want api.OSType
	}{
		{
			name: "windows",
			instance: migration.Instance{
				Properties: api.InstanceProperties{OS: "Something Windows Something"},
			},

			want: api.OSTYPE_WINDOWS,
		},
		{
			name: "linux",
			instance: migration.Instance{
				Properties: api.InstanceProperties{OS: "ubuntu64Guest"},
			},

			want: api.OSTYPE_LINUX,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := tc.instance.GetOSType(true)

			require.Equal(t, tc.want, got)
		})
	}
}

func TestInstance_SDNTagConfig(t *testing.T) {
	tests := []struct {
		name string
		tags []api.InstancePropertiesSDNTag

		want map[string]string
	}{
		{
			name: "no tags",
			tags: nil,

			want: map[string]string{},
		},
		{
			name: "tags sharing a scope are indexed",
			tags: []api.InstancePropertiesSDNTag{
				{Scope: "app", Tag: "web"},
				{Scope: "app", Tag: "api"},
				{Scope: "dtap", Tag: "prod"},
			},

			want: map[string]string{
				"user.sdn.tags.0.app":  "web",
				"user.sdn.tags.1.app":  "api",
				"user.sdn.tags.0.dtap": "prod",
			},
		},
		{
			name: "scopeless tags use the tag as scope",
			tags: []api.InstancePropertiesSDNTag{{Tag: "foo"}},

			want: map[string]string{"user.sdn.tags.0.foo": "foo"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			instance := migration.Instance{Properties: api.InstanceProperties{SDNTags: tc.tags}}

			require.Equal(t, tc.want, instance.SDNTagConfig())
		})
	}
}

func TestInstance_TagConfig(t *testing.T) {
	tests := []struct {
		name string
		tags []api.InstancePropertiesTag

		want map[string]string
	}{
		{
			name: "no tags",
			tags: nil,

			want: map[string]string{},
		},
		{
			name: "tags sharing a category are indexed",
			tags: []api.InstancePropertiesTag{
				{Category: "app", Tag: "web"},
				{Category: "app", Tag: "api"},
				{Category: "dtap", Tag: "prod"},
			},

			want: map[string]string{
				"user.tags.0.app":  "web",
				"user.tags.1.app":  "api",
				"user.tags.0.dtap": "prod",
			},
		},
		{
			name: "categoryless tags use the tag as category",
			tags: []api.InstancePropertiesTag{{Tag: "foo"}},

			want: map[string]string{"user.tags.0.foo": "foo"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			instance := migration.Instance{Properties: api.InstanceProperties{Tags: tc.tags}}

			require.Equal(t, tc.want, instance.TagConfig())
		})
	}
}

func TestInstance_MatchesCriteriaTags(t *testing.T) {
	instance := migration.Instance{
		Properties: api.InstanceProperties{
			Tags: []api.InstancePropertiesTag{
				{Category: "mycategory", Tag: "tag1"},
				{Tag: "uncategorized"},
			},
		},
	}

	tests := []struct {
		expression string

		want bool
	}{
		{expression: `has_tag('mycategory', 'tag1')`, want: true},
		{expression: `has_tag('mycategory', 'tag')`, want: false},
		{expression: `has_tag('othercategory', 'tag1')`, want: false},
		{expression: `has_tag('*', 'tag1')`, want: true},
		{expression: `matches_tag('mycategory', 'tag')`, want: true},
		{expression: `matches_tag('*', 'categorized')`, want: true},
		{expression: `matches_tag('*', 'nomatch')`, want: false},
		{expression: `any(tags, .category == 'mycategory' and .tag == 'tag1')`, want: true},
		{expression: `any(tags, .tag == 'uncategorized')`, want: true},
	}

	for _, tc := range tests {
		t.Run(tc.expression, func(t *testing.T) {
			got, err := instance.MatchesCriteria(tc.expression, false)

			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestInstance_IncludeExpressionRuntimeIsolation(t *testing.T) {
	instance := migration.Instance{}

	for _, expression := range []string{
		"source",
		"path_base('tag1')",
	} {
		t.Run(expression, func(t *testing.T) {
			got, err := instance.MatchesCriteria(expression, false)

			require.False(t, got)
			require.Error(t, err)
			require.Contains(t, err.Error(),
				`Include expression "`+expression+`" does not evaluate to boolean result:`)
		})
	}

	t.Run("ordinary compiler accepts invalid path argument", func(t *testing.T) {
		_, _, err := instance.CompileIncludeExpression("path_base(1)", false)
		require.NoError(t, err)
	})
}

func TestInstance_ApplyUpdatesSDNTags(t *testing.T) {
	instance := func(tags []api.InstancePropertiesSDNTag) migration.Instance {
		return migration.Instance{
			Properties: api.InstanceProperties{
				// Set to avoid the fallback architecture counting as an update.
				InstancePropertiesConfigurable: api.InstancePropertiesConfigurable{Architecture: "x86_64"},
				SDNTags:                        tags,
			},
		}
	}

	tests := []struct {
		name     string
		recorded []api.InstancePropertiesSDNTag
		synced   []api.InstancePropertiesSDNTag

		want        []api.InstancePropertiesSDNTag
		wantUpdated bool
	}{
		{
			name:     "tags are updated",
			recorded: []api.InstancePropertiesSDNTag{{Scope: "app", Tag: "web"}},
			synced:   []api.InstancePropertiesSDNTag{{Scope: "app", Tag: "api"}},

			want:        []api.InstancePropertiesSDNTag{{Scope: "app", Tag: "api"}},
			wantUpdated: true,
		},
		{
			name:     "tags are removed when the sync reports none",
			recorded: []api.InstancePropertiesSDNTag{{Scope: "app", Tag: "web"}},
			synced:   []api.InstancePropertiesSDNTag{},

			want:        []api.InstancePropertiesSDNTag{},
			wantUpdated: true,
		},
		{
			name:     "tags are kept when the SDN manager didn't report",
			recorded: []api.InstancePropertiesSDNTag{{Scope: "app", Tag: "web"}},
			synced:   nil,

			want:        []api.InstancePropertiesSDNTag{{Scope: "app", Tag: "web"}},
			wantUpdated: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, updated := instance(tc.recorded).ApplyUpdates(instance(tc.synced))

			require.Equal(t, tc.want, got.Properties.SDNTags)
			require.Equal(t, tc.wantUpdated, updated)
		})
	}
}

// The snapshot rule blocks the warm migration of a VM with snapshots that MMv2 did not create, unless the batch allows it.
func TestInstance_DisabledReasonExistingSnapshots(t *testing.T) {
	snapshots := func(names ...string) []api.InstancePropertiesSnapshot {
		s := make([]api.InstancePropertiesSnapshot, 0, len(names))
		for _, name := range names {
			s = append(s, api.InstancePropertiesSnapshot{Name: name})
		}

		return s
	}

	base := migration.Instance{SourceType: api.SOURCETYPE_VMWARE, Properties: api.InstanceProperties{
		InstancePropertiesConfigurable: api.InstancePropertiesConfigurable{Name: "vm1", Architecture: "x86_64"},
		Location:                       "/dc/vm/vm1",
		OS:                             "os",
		OSDescription:                  "Debian",
		BackgroundImport:               true,
		Disks:                          []api.InstancePropertiesDisk{{Name: "disk0", Supported: true, BackgroundImportVerified: true}},
	}}

	tests := []struct {
		name      string
		edit      func(*migration.Instance)
		overrides api.InstanceRestrictionOverride
		reason    migration.DisabledReason // empty: not blocked
		names     string                   // the quoted names in the message
	}{
		{name: "warm VM without snapshots"},
		{name: "warm VM with a snapshot", edit: func(i *migration.Instance) { i.Properties.Snapshots = snapshots("nightly") }, reason: migration.DISABLEDREASON_EXISTING_SNAPSHOTS, names: `"nightly"`},
		{name: "cold VM with a snapshot", edit: func(i *migration.Instance) {
			i.Properties.BackgroundImport = false
			i.Properties.Snapshots = snapshots("nightly")
		}, overrides: api.InstanceRestrictionOverride{AllowNoBackgroundImport: true}},
		{name: "only the snapshot of MMv2", edit: func(i *migration.Instance) { i.Properties.Snapshots = snapshots("incusMigration") }},
		{name: "the snapshot of MMv2 and another", edit: func(i *migration.Instance) { i.Properties.Snapshots = snapshots("incusMigration", "nightly") }, reason: migration.DISABLEDREASON_EXISTING_SNAPSHOTS, names: `"nightly"`},
		{name: "another letter case", edit: func(i *migration.Instance) { i.Properties.Snapshots = snapshots("IncusMigration") }, reason: migration.DISABLEDREASON_EXISTING_SNAPSHOTS, names: `"IncusMigration"`},
		{name: "sorted names", edit: func(i *migration.Instance) { i.Properties.Snapshots = snapshots("zeta", "alpha") }, reason: migration.DISABLEDREASON_EXISTING_SNAPSHOTS, names: `"alpha", "zeta"`},
		{name: "sorted before quoting", edit: func(i *migration.Instance) { i.Properties.Snapshots = snapshots("a b", "a") }, reason: migration.DISABLEDREASON_EXISTING_SNAPSHOTS, names: `"a", "a b"`},
		{name: "a quote in a name", edit: func(i *migration.Instance) { i.Properties.Snapshots = snapshots("say \"hi\"") }, reason: migration.DISABLEDREASON_EXISTING_SNAPSHOTS, names: `"say \"hi\""`},
		{name: "batch override", edit: func(i *migration.Instance) { i.Properties.Snapshots = snapshots("nightly") }, overrides: api.InstanceRestrictionOverride{AllowExistingSnapshots: true}},
		{name: "ignored restrictions", edit: func(i *migration.Instance) {
			i.Overrides.IgnoreRestrictions = true
			i.Properties.Snapshots = snapshots("nightly")
		}},
		{name: "manually disabled first", edit: func(i *migration.Instance) {
			i.Overrides.DisableMigration = true
			i.Properties.Snapshots = snapshots("nightly")
		}, reason: migration.DISABLEDREASON_MANUALLY_DISABLED},
		{name: "unsupported disk first", edit: func(i *migration.Instance) {
			i.Properties.Disks[0].Supported = false
			i.Properties.Snapshots = snapshots("nightly")
		}, reason: migration.DISABLEDREASON_UNSUPPORTED_DISK_SNAPSHOT},
		{name: "disks not verified yet", edit: func(i *migration.Instance) {
			i.Properties.Disks[0].BackgroundImportVerified = false
			i.Properties.Snapshots = snapshots("nightly")
		}, overrides: api.InstanceRestrictionOverride{AllowNoBackgroundImport: true}, reason: migration.DISABLEDREASON_EXISTING_SNAPSHOTS, names: `"nightly"`},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			inst := base
			inst.Properties.Disks = slices.Clone(base.Properties.Disks)
			if tc.edit != nil {
				tc.edit(&inst)
			}

			err := inst.DisabledReason(tc.overrides)
			if tc.reason == "" {
				require.NoError(t, err)
				return
			}

			var disabled migration.ErrDisabled
			require.ErrorAs(t, err, &disabled)
			require.Equal(t, tc.reason, disabled.Reason())
			if tc.names != "" {
				require.Equal(t, fmt.Sprintf("Warm migration is blocked: the VM has snapshots (%s, including any snapshots beneath them). If a snapshot existed when change tracking (CBT) was enabled, background copies can miss changed data. Remove the snapshots and reset change tracking on the source VM; before the VM is queued, the Enable background import action does both (it powers the VM off during the action). The block clears after the next inventory sync. Or set the batch override allow_existing_snapshots after you confirm, for every VM of the batch with snapshots, that every snapshot was taken after CBT was last enabled.", tc.names), err.Error())
			}
		})
	}
}
