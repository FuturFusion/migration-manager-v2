package config_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/cmd/migration-managerd/internal/config"
	"github.com/FuturFusion/migration-manager/shared/api"
)

func TestValidateOIDCAudience(t *testing.T) {
	const (
		errAudience = "OIDC requires a configured audience"
		errOpenFGA  = "OIDC requires a fully configured OpenFGA authorization driver"
	)

	openFGA := api.SystemSecurityOpenFGA{APIURL: "https://openfga.example.test", APIToken: "placeholder-token", StoreID: "01ARZ3NDEKTSV4RRFFQ69G5FAV"}
	otherOpenFGA := openFGA
	otherOpenFGA.APIToken = "other-placeholder-token"

	withSecurity := func(oidc api.SystemSecurityOIDC, fga api.SystemSecurityOpenFGA) api.SystemConfig {
		cfg := api.SystemConfig{}
		cfg.Security.OIDC = oidc
		cfg.Security.OpenFGA = fga
		return cfg
	}

	legacyOIDC := api.SystemSecurityOIDC{Issuer: "https://issuer.example.test", ClientID: "test-client"}
	withAudience := legacyOIDC
	withAudience.Audience = "mm-api"
	otherAudience := legacyOIDC
	otherAudience.Audience = "other-api"

	changed := func(change func(*api.SystemSecurityOIDC)) api.SystemSecurityOIDC {
		oidc := legacyOIDC
		change(&oidc)
		return oidc
	}

	legacy := withSecurity(legacyOIDC, openFGA)
	legacyCertificate := legacy
	legacyCertificate.Security.TrustedTLSMetricsClientCertFingerprints = []string{"aabb"}

	tests := []struct {
		name    string
		oldCfg  api.SystemConfig
		newCfg  api.SystemConfig
		wantErr string
	}{
		{"OIDC enabled without audience", api.SystemConfig{}, legacy, errAudience},
		{"audience removed", withSecurity(withAudience, openFGA), legacy, errAudience},
		{"OIDC enabled with audience", api.SystemConfig{}, withSecurity(withAudience, openFGA), ""},
		{"audience replaced", withSecurity(withAudience, openFGA), withSecurity(otherAudience, openFGA), ""},
		{"unchanged configuration without audience", legacy, legacy, ""},
		{"unrelated change without audience", legacy, legacyCertificate, ""},
		{"issuer changed without audience", legacy, withSecurity(changed(func(o *api.SystemSecurityOIDC) { o.Issuer = "https://other.example.test" }), openFGA), errAudience},
		{"client ID changed without audience", legacy, withSecurity(changed(func(o *api.SystemSecurityOIDC) { o.ClientID = "other-client" }), openFGA), errAudience},
		{"scope changed without audience", legacy, withSecurity(changed(func(o *api.SystemSecurityOIDC) { o.Scope = "openid" }), openFGA), errAudience},
		{"claim changed without audience", legacy, withSecurity(changed(func(o *api.SystemSecurityOIDC) { o.Claim = "preferred_username" }), openFGA), errAudience},
		{"OpenFGA changed without audience", legacy, withSecurity(legacyOIDC, otherOpenFGA), errAudience},
		{"audience added", legacy, withSecurity(withAudience, openFGA), ""},
		{"OIDC disabled without audience", legacy, withSecurity(changed(func(o *api.SystemSecurityOIDC) { o.Issuer = "" }), openFGA), ""},
		{"client ID cleared without audience", legacy, withSecurity(changed(func(o *api.SystemSecurityOIDC) { o.ClientID = "" }), openFGA), ""},
		{"issuer only", api.SystemConfig{}, withSecurity(api.SystemSecurityOIDC{Issuer: "https://issuer.example.test"}, openFGA), ""},
		{"client ID only", api.SystemConfig{}, withSecurity(api.SystemSecurityOIDC{ClientID: "test-client"}, openFGA), ""},
		{"neither, unchanged", withSecurity(legacyOIDC, api.SystemSecurityOpenFGA{}), withSecurity(legacyOIDC, api.SystemSecurityOpenFGA{}), ""},
		{"neither, claim changed", withSecurity(legacyOIDC, api.SystemSecurityOpenFGA{}), withSecurity(changed(func(o *api.SystemSecurityOIDC) { o.Claim = "preferred_username" }), api.SystemSecurityOpenFGA{}), errOpenFGA},
		{"neither, OpenFGA added", withSecurity(legacyOIDC, api.SystemSecurityOpenFGA{}), legacy, errAudience},
		{"neither, audience added", withSecurity(legacyOIDC, api.SystemSecurityOpenFGA{}), withSecurity(withAudience, api.SystemSecurityOpenFGA{}), errOpenFGA},
		{"neither, both added", withSecurity(legacyOIDC, api.SystemSecurityOpenFGA{}), withSecurity(withAudience, openFGA), ""},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			newCfg, err := config.SetDefaults(tc.newCfg)
			require.NoError(t, err)
			oldCfg, err := config.SetDefaults(tc.oldCfg)
			require.NoError(t, err)

			err = config.Validate(*newCfg, *oldCfg)
			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
				return
			}

			require.NoError(t, err)
		})
	}
}
