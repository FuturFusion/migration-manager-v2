package migration_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/shared/api"
)

func TestBatch_Validate(t *testing.T) {
	newBatch := func() migration.Batch {
		return migration.Batch{
			ID:                1,
			Name:              "batch1",
			Status:            api.BATCHSTATUS_DEFINED,
			IncludeExpression: "true",
			Defaults: api.BatchDefaults{
				Placement: api.BatchPlacement{
					Target:        "one",
					TargetProject: "default",
					StoragePool:   "default",
				},
			},
			Config: api.BatchConfig{
				BackgroundSyncInterval:   api.AsDuration(10 * time.Minute),
				FinalBackgroundSyncLimit: api.AsDuration(10 * time.Minute),
			},
			Constraints: []api.BatchConstraint{
				{
					Name:              "first",
					IncludeExpression: "false",
				},
			},
		}
	}

	validationError := func(fragment string) require.ErrorAssertionFunc {
		return func(tt require.TestingT, err error, a ...any) {
			var verr migration.ErrValidation
			require.ErrorAs(tt, err, &verr, a...)
			require.Contains(tt, verr.Error(), fragment, a...)
		}
	}

	tests := []struct {
		name      string
		mutate    func(*migration.Batch)
		assertErr require.ErrorAssertionFunc
	}{
		{
			name: "success",
			mutate: func(b *migration.Batch) {
				b.Constraints = append(b.Constraints, api.BatchConstraint{
					Name:              "second",
					IncludeExpression: "1 == 1",
				})
			},

			assertErr: require.NoError,
		},
		{
			name: "error - invalid constraint expression",
			mutate: func(b *migration.Batch) {
				b.Constraints[0].IncludeExpression = "("
			},

			assertErr: validationError(`Invalid constraint "(" is not a valid include expression:`),
		},
		{
			name: "error - empty constraint name",
			mutate: func(b *migration.Batch) {
				b.Constraints[0].Name = ""
			},

			assertErr: validationError(`Invalid constraint, "" is not a valid name:`),
		},
		{
			name: "error - invalid constraint name",
			mutate: func(b *migration.Batch) {
				b.Constraints[0].Name = "bad name"
			},

			assertErr: validationError(`Invalid constraint, "bad name" is not a valid name:`),
		},
		{
			name: "error - invalid batch expression",
			mutate: func(b *migration.Batch) {
				b.IncludeExpression = "("
			},

			assertErr: validationError(`Invalid batch "(" is not a valid include expression:`),
		},
		{
			name: "error - empty batch name",
			mutate: func(b *migration.Batch) {
				b.Name = ""
			},

			assertErr: validationError(`Invalid batch, "" is not a valid name:`),
		},
		{
			name: "error - invalid second constraint expression",
			mutate: func(b *migration.Batch) {
				b.Constraints = append(b.Constraints, api.BatchConstraint{
					Name:              "second",
					IncludeExpression: "true &&",
				})
			},

			assertErr: validationError(`Invalid constraint "true &&" is not a valid include expression:`),
		},
		{
			name: "error - invalid second constraint name",
			mutate: func(b *migration.Batch) {
				b.Constraints = append(b.Constraints, api.BatchConstraint{
					Name:              "bad/name",
					IncludeExpression: "1 == 1",
				})
			},

			assertErr: validationError(`Invalid constraint, "bad/name" is not a valid name:`),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			batch := newBatch()
			if tc.mutate != nil {
				tc.mutate(&batch)
			}

			err := batch.Validate()
			tc.assertErr(t, err)
		})
	}

	rejected := []struct {
		name       string
		context    string
		second     bool
		expression string
		reason     string
	}{
		{
			name:       "batch_integer",
			context:    "batch",
			expression: "1",
			reason:     "expected bool, but got int",
		},
		{
			name:       "first_string",
			context:    "constraint",
			expression: "'tag1'",
			reason:     "expected bool, but got string",
		},
		{
			name:       "second_tags",
			context:    "constraint",
			second:     true,
			expression: "tags",
			reason:     "expected bool, but got []api.InstancePropertiesTag",
		},
		{
			name:       "batch_source",
			context:    "batch",
			expression: "source",
			reason:     "expected bool, but got string",
		},
		{
			name:       "first_nil",
			context:    "constraint",
			expression: "nil",
			reason:     "expected bool, but got unknown",
		},
		{
			name:       "batch_path_base",
			context:    "batch",
			expression: "path_base('tag1')",
			reason:     "expected bool, but got string",
		},
		{
			name:       "first_path_dir",
			context:    "constraint",
			expression: "path_dir('tag1')",
			reason:     "expected bool, but got string",
		},
		{
			name:       "batch_path_base_argument",
			context:    "batch",
			expression: "path_base(1)",
			reason:     "cannot use int as argument (type string) to call path_base",
		},
		{
			name:       "second_path_base_arity",
			context:    "constraint",
			second:     true,
			expression: "path_base(source, 'x')",
			reason:     "too many arguments to call path_base",
		},
	}

	for _, tc := range rejected {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := migration.Instance{}.CompileIncludeExpression(tc.expression, false)
			require.NoError(t, err)

			batch := newBatch()
			switch {
			case tc.context == "batch":
				batch.IncludeExpression = tc.expression
			case tc.second:
				batch.Constraints = append(batch.Constraints, api.BatchConstraint{
					Name:              "second",
					IncludeExpression: tc.expression,
				})
			default:
				batch.Constraints[0].IncludeExpression = tc.expression
			}

			fragment := fmt.Sprintf(
				"Invalid %s %q is not a valid include expression: %s",
				tc.context, tc.expression, tc.reason,
			)
			validationError(fragment)(t, batch.Validate())
		})
	}

	accepted := []struct {
		name       string
		expression string
	}{
		{name: "has_tag", expression: "has_tag('mycategory', 'tag1')"},
		{name: "matches_tag", expression: "matches_tag('*', 'tag')"},
		{name: "any_tag", expression: "any(tags, .tag == 'uncategorized')"},
		{name: "path_base", expression: "path_base(source) == 'x'"},
		{name: "path_dir", expression: "path_dir(source) != ''"},
		{name: "nested_path_base", expression: "any(tags, path_base(.tag) == 'x')"},
	}

	for _, tc := range accepted {
		t.Run("accept_batch_"+tc.name, func(t *testing.T) {
			batch := newBatch()
			batch.IncludeExpression = tc.expression
			require.NoError(t, batch.Validate())
		})

		t.Run("accept_constraint_"+tc.name, func(t *testing.T) {
			batch := newBatch()
			batch.Constraints[0].IncludeExpression = tc.expression
			require.NoError(t, batch.Validate())
		})
	}
}
