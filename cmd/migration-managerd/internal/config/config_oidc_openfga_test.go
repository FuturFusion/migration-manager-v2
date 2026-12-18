package config_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/cmd/migration-managerd/internal/config"
	"github.com/FuturFusion/migration-manager/shared/api"
)

func TestValidateOIDCOpenFGAChanges(t *testing.T) {
	oidcOnly := api.SystemConfig{}
	oidcOnly.Security.OIDC.Issuer = "https://issuer.example.test"
	oidcOnly.Security.OIDC.ClientID = "test-client"
	oidcOnly.Security.OIDC.Audience = "mm-api"

	oidcWithOpenFGA := oidcOnly
	oidcWithOpenFGA.Security.OpenFGA.APIURL = "https://openfga.example.test"
	oidcWithOpenFGA.Security.OpenFGA.APIToken = "placeholder-token"
	oidcWithOpenFGA.Security.OpenFGA.StoreID = "01ARZ3NDEKTSV4RRFFQ69G5FAV"

	withoutAPIURL := oidcWithOpenFGA
	withoutAPIURL.Security.OpenFGA.APIURL = ""
	withoutAPIToken := oidcWithOpenFGA
	withoutAPIToken.Security.OpenFGA.APIToken = ""
	withoutStoreID := oidcWithOpenFGA
	withoutStoreID.Security.OpenFGA.StoreID = ""

	changedOIDC := oidcOnly
	changedOIDC.Security.OIDC.ClientID = "changed-client"
	changedIssuer := oidcOnly
	changedIssuer.Security.OIDC.Issuer = "https://other-issuer.example.test"
	issuerOnly := oidcOnly
	issuerOnly.Security.OIDC.ClientID = ""
	clientIDOnly := oidcOnly
	clientIDOnly.Security.OIDC.Issuer = ""

	certificateChange := oidcOnly
	certificateChange.Security.TrustedTLSMetricsClientCertFingerprints = []string{"aabb"}

	tests := []struct {
		name    string
		oldCfg  api.SystemConfig
		newCfg  api.SystemConfig
		wantErr bool
	}{
		{"unchanged OIDC-only configuration", oidcOnly, oidcOnly, false},
		{"OIDC newly enabled without OpenFGA", api.SystemConfig{}, oidcOnly, true},
		{"OIDC newly enabled with complete OpenFGA", api.SystemConfig{}, oidcWithOpenFGA, false},
		{"OpenFGA API URL removed", oidcWithOpenFGA, withoutAPIURL, true},
		{"OpenFGA API token removed", oidcWithOpenFGA, withoutAPIToken, true},
		{"OpenFGA store ID removed", oidcWithOpenFGA, withoutStoreID, true},
		{"OIDC client ID changed without OpenFGA", oidcOnly, changedOIDC, true},
		{"OIDC issuer changed without OpenFGA", oidcOnly, changedIssuer, true},
		{"OIDC disabled without OpenFGA", oidcOnly, clientIDOnly, false},
		{"OIDC issuer only", api.SystemConfig{}, issuerOnly, false},
		{"OIDC client ID only", api.SystemConfig{}, clientIDOnly, false},
		{"unrelated certificate change on OIDC-only configuration", oidcOnly, certificateChange, false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			newCfg, err := config.SetDefaults(tc.newCfg)
			require.NoError(t, err)
			oldCfg, err := config.SetDefaults(tc.oldCfg)
			require.NoError(t, err)

			err = config.Validate(*newCfg, *oldCfg)
			if tc.wantErr {
				require.ErrorContains(t, err, "OIDC requires a fully configured OpenFGA authorization driver")
				return
			}

			require.NoError(t, err)
		})
	}
}
