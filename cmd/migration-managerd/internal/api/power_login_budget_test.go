package api

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/shared/api"
)

func usePowerLoginClock(t *testing.T, now *time.Time) {
	t.Helper()
	previous := powerLoginNow
	t.Cleanup(func() { powerLoginNow = previous })
	powerLoginNow = func() time.Time { return *now }
}

func TestFinalPowerLoginClassification(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"success", nil},
		{"refusal", refusedLogin()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Unix(1000, 0)
			usePowerLoginClock(t, &now)
			logs := captureLog(t)
			var b powerLoginBudget
			key := powerLoginKey{name: "src", id: loginIdentity{password: "private-marker"}}
			id := uuid.New()
			b.observe(key, 0, id, context.DeadlineExceeded)
			gen, until := b.admit(key)
			require.Zero(t, gen)
			require.Zero(t, until)

			timeout := fmt.Errorf("private-marker: %w", &source.LoginError{Err: context.DeadlineExceeded})
			b.observe(key, gen, id, timeout)
			charged, until := b.admit(key)
			require.NotZero(t, charged)
			require.Equal(t, now.Add(2*time.Minute), until)

			now = until
			gen, until = b.admit(key)
			require.Equal(t, charged, gen)
			require.Zero(t, until)
			b.observe(key, gen, id, errors.New("thumbprint failed"))
			gen, until = b.admit(key)
			require.Equal(t, charged, gen)
			require.Zero(t, until)

			b.observe(key, gen, id, tc.err)
			gen, until = b.admit(key)
			require.Zero(t, gen)
			require.Zero(t, until)
			require.Equal(t, 1, strings.Count(logs.String(), "level=WARN"))
			require.Contains(t, logs.String(), "source=src")
			require.Contains(t, logs.String(), id.String())
			require.NotContains(t, logs.String(), "private-marker")
		})
	}
}

func TestFinalPowerLoginBudget(t *testing.T) {
	now := time.Unix(1000, 0)
	usePowerLoginClock(t, &now)
	var b powerLoginBudget
	key := powerLoginKey{name: "src"}
	timeout := &source.LoginError{Err: context.DeadlineExceeded}

	// Two logins can start together, also at the exact end of each wait.
	for _, late := range []error{nil, refusedLogin()} {
		first, until := b.admit(key)
		require.Zero(t, until)
		second, until := b.admit(key)
		require.Zero(t, until)
		require.Equal(t, first, second)
		b.observe(key, first, uuid.New(), timeout)
		b.observe(key, second, uuid.New(), late)
		gen, until := b.admit(key)
		require.Greater(t, gen, first)
		require.Equal(t, now.Add(2*time.Minute), until)
		now = until
	}
}

func TestPowerLoginGenerationAfterSweep(t *testing.T) {
	now := time.Unix(1000, 0)
	usePowerLoginClock(t, &now)
	var b powerLoginBudget
	key := powerLoginKey{name: "src"}
	other := powerLoginKey{name: "other"}
	timeout := &source.LoginError{Err: context.DeadlineExceeded}
	b.observe(key, 0, uuid.New(), timeout)
	now = now.Add(2 * time.Minute)
	old, until := b.admit(key)
	require.NotZero(t, old)
	require.Zero(t, until)

	// A charge on another source sweeps the expired entry while this login runs.
	b.observe(other, 0, uuid.New(), timeout)
	gen, until := b.admit(key)
	require.Zero(t, gen)
	require.Zero(t, until)
	b.observe(key, gen, uuid.New(), timeout)
	b.observe(key, old, uuid.New(), nil)
	gen, until = b.admit(key)
	require.Greater(t, gen, old)
	require.Equal(t, now.Add(2*time.Minute), until)
	_, otherUntil := b.admit(other)
	require.Equal(t, until, otherUntil)
}

func TestPowerLoginIdentity(t *testing.T) {
	now := time.Unix(1000, 0)
	usePowerLoginClock(t, &now)
	var b powerLoginBudget
	src := migration.Source{Name: "src", SourceType: api.SOURCETYPE_VMWARE, Properties: []byte(`{"endpoint":"vc","username":"u","password":"old"}`)}
	old := powerLoginKeyOf(src)
	timeout := &source.LoginError{Err: context.DeadlineExceeded}
	b.observe(old, 0, uuid.New(), timeout)
	src.SetExternalConnectivityStatus(api.EXTERNALCONNECTIVITYSTATUS_AUTH_ERROR)
	_, until := b.admit(powerLoginKeyOf(src))
	require.Equal(t, now.Add(2*time.Minute), until)

	other := src
	other.Name = "other"
	_, until = b.admit(powerLoginKeyOf(other))
	require.Zero(t, until)

	src.Properties = []byte(`{"endpoint":"vc","username":"u","password":"new"}`)
	current := powerLoginKeyOf(src)
	gen, until := b.admit(current)
	require.Zero(t, gen)
	require.Zero(t, until)
	now = now.Add(time.Minute)
	b.observe(current, gen, uuid.New(), timeout)
	now = now.Add(time.Minute)
	gen, until = b.admit(old)
	require.NotZero(t, gen)
	require.Zero(t, until)
	b.observe(old, gen, uuid.New(), nil)
	_, until = b.admit(current)
	require.Equal(t, now.Add(time.Minute), until)

	for _, invalid := range []migration.Source{
		{Name: "src", SourceType: api.SOURCETYPE_NSX_T, Properties: src.Properties},
		{Name: "src", SourceType: api.SOURCETYPE_VMWARE, Properties: []byte("{")},
	} {
		key := powerLoginKeyOf(invalid)
		b.observe(key, 0, uuid.New(), timeout)
		gen, until = b.admit(key)
		require.Zero(t, gen)
		require.Zero(t, until)
	}
}
