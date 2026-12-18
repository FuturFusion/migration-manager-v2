package acme

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/server/sys"
	"github.com/FuturFusion/migration-manager/shared/api"
)

func testFilesystem(t *testing.T) *sys.OS {
	t.Helper()

	return &sys.OS{VarDir: t.TempDir(), ACMEDir: filepath.Join(t.TempDir(), "acme")}
}

func testConfig() api.SystemSecurityACME {
	return SetACMEDefaults(api.SystemSecurityACME{
		AgreeTOS: true,
		CAURL:    "https://ca.example.com/directory",
		Domain:   "new.example.com",
		Email:    "admin@example.com",
	})
}

func TestUpdateCertificateChallengeDeadline(t *testing.T) {
	want := &api.SystemCertificatePost{Cert: "cert", Key: "key"}

	t.Run("deadline of the challenge", func(t *testing.T) {
		var deadline time.Time
		start := time.Now()
		cert, err := updateCertificate(context.Background(), testFilesystem(t), testConfig(), true, func(ctx context.Context, _ string, _ api.SystemSecurityACME) (*api.SystemCertificatePost, error) {
			deadline, _ = ctx.Deadline()
			return want, nil
		})
		require.NoError(t, err)
		require.Equal(t, want, cert)
		require.WithinDuration(t, start.Add(10*time.Minute), deadline, time.Minute)
	})

	t.Run("a shorter caller deadline ends the challenge", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()

		cert, err := updateCertificate(ctx, testFilesystem(t), testConfig(), true, func(ctx context.Context, _ string, _ api.SystemSecurityACME) (*api.SystemCertificatePost, error) {
			<-ctx.Done()
			return nil, errors.New("lego was killed")
		})
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.ErrorContains(t, err, "lego was killed")
		require.Nil(t, cert)
	})

	t.Run("a cancelled caller ends the challenge", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		cert, err := updateCertificate(ctx, testFilesystem(t), testConfig(), true, func(ctx context.Context, _ string, _ api.SystemSecurityACME) (*api.SystemCertificatePost, error) {
			return nil, ctx.Err()
		})
		require.ErrorIs(t, err, context.Canceled)
		require.Nil(t, cert)
	})

	t.Run("a certificate after the deadline does not count", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()

		cert, err := updateCertificate(ctx, testFilesystem(t), testConfig(), true, func(ctx context.Context, _ string, _ api.SystemSecurityACME) (*api.SystemCertificatePost, error) {
			<-ctx.Done()
			return want, nil
		})
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Nil(t, cert)
	})

	t.Run("an ordinary error stays as it is", func(t *testing.T) {
		failure := errors.New("Failed to run lego command")
		cert, err := updateCertificate(context.Background(), testFilesystem(t), testConfig(), true, func(context.Context, string, api.SystemSecurityACME) (*api.SystemCertificatePost, error) {
			return nil, failure
		})
		require.ErrorIs(t, err, failure)
		require.EqualError(t, err, failure.Error())
		require.Nil(t, cert)
	})
}

func TestUpdateCertificateCleansUpAfterTheChallenge(t *testing.T) {
	filesystem := testFilesystem(t)
	certificates := filepath.Join(filesystem.ACMEDir, "certificates")

	_, err := updateCertificate(context.Background(), filesystem, testConfig(), true, func(_ context.Context, dir string, _ api.SystemSecurityACME) (*api.SystemCertificatePost, error) {
		require.Equal(t, filesystem.ACMEDir, dir)
		return nil, os.MkdirAll(certificates, 0o755)
	})
	require.NoError(t, err)
	require.NoDirExists(t, certificates)
}

func TestIsConfigured(t *testing.T) {
	require.True(t, IsConfigured(testConfig()))
	require.False(t, IsConfigured(api.SystemSecurityACME{}))

	missing := map[string]func(c *api.SystemSecurityACME){
		"domain":   func(c *api.SystemSecurityACME) { c.Domain = "" },
		"email":    func(c *api.SystemSecurityACME) { c.Email = "" },
		"caURL":    func(c *api.SystemSecurityACME) { c.CAURL = "" },
		"agreeTOS": func(c *api.SystemSecurityACME) { c.AgreeTOS = false },
	}

	for name, change := range missing {
		t.Run(name, func(t *testing.T) {
			cfg := testConfig()
			change(&cfg)
			require.False(t, IsConfigured(cfg))
		})
	}
}

func TestUpdateCertificateUnconfigured(t *testing.T) {
	configs := make([]api.SystemSecurityACME, 0, 5)
	configs = append(configs, api.SystemSecurityACME{})
	for _, change := range []func(c *api.SystemSecurityACME){
		func(c *api.SystemSecurityACME) { c.Domain = "" },
		func(c *api.SystemSecurityACME) { c.Email = "" },
		func(c *api.SystemSecurityACME) { c.CAURL = "" },
		func(c *api.SystemSecurityACME) { c.AgreeTOS = false },
	} {
		cfg := testConfig()
		change(&cfg)
		configs = append(configs, cfg)
	}

	for i, cfg := range configs {
		for _, force := range []bool{false, true} {
			cert, err := updateCertificate(context.Background(), testFilesystem(t), cfg, force, func(context.Context, string, api.SystemSecurityACME) (*api.SystemCertificatePost, error) {
				t.Errorf("config %d (force %t): the challenge runs for an incomplete ACME configuration", i, force)
				return nil, nil
			})
			require.NoError(t, err)
			require.Nil(t, cert)
		}
	}
}
