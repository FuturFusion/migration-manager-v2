package auth

import (
	"context"
	"net/http"
	"strings"

	"github.com/lxc/incus/v7/shared/api"
)

// WorkerUsername is the username of a request that a migration worker authenticated with its secret token.
const WorkerUsername = "migration-manager-worker"

// TLS represents a TLS authorizer.
type TLS struct {
	commonAuthorizer

	certificateFingerprints        []string
	metricsCertificateFingerprints []string
}

func (t *TLS) load(ctx context.Context, certificateFingerprints []string, opts Opts) error {
	t.certificateFingerprints = certificateFingerprints
	if len(opts.metricsCertificateFingerprints) > 0 {
		t.metricsCertificateFingerprints = opts.metricsCertificateFingerprints
	}

	return nil
}

// CheckPermission returns an error if the user does not have the given Entitlement on the given Object.
func (t *TLS) CheckPermission(ctx context.Context, r *http.Request, object Object, entitlement Entitlement) error {
	details, err := t.requestDetails(r)
	if err != nil {
		return api.StatusErrorf(http.StatusForbidden, "Failed to extract request details: %v", err)
	}

	// Always allow full access via local unix socket.
	if details.Protocol == "unix" {
		return nil
	}

	if details.Protocol != api.AuthenticationMethodTLS {
		// The TLS authorizer only knows unix and TLS clients. Every other authentication method (OIDC) needs an
		// authorization driver that decides per user, so it is refused here.
		t.logger.Warn("Authentication protocol is not compatible with authorization driver", "protocol", details.Protocol)
		if details.Protocol == api.AuthenticationMethodOIDC {
			return api.StatusErrorf(http.StatusForbidden, "OIDC users need the OpenFGA authorization driver; configure OpenFGA")
		}

		return api.StatusErrorf(http.StatusForbidden, "Authentication protocol %q is not supported by the TLS authorization driver", details.Protocol)
	}

	if details.Username == WorkerUsername {
		// The migration worker was authenticated by the secret token of its queue entry. Its routes need only view and
		// edit; it never creates or deletes anything.
		if entitlement == EntitlementCanView || entitlement == EntitlementCanEdit {
			return nil
		}

		return api.StatusErrorf(http.StatusForbidden, "The migration worker does not have entitlement %q", entitlement)
	}

	for _, fingerprint := range t.metricsCertificateFingerprints {
		canonicalFingerprint := strings.ToLower(strings.ReplaceAll(fingerprint, ":", ""))
		if canonicalFingerprint == details.Username {
			if entitlement == EntitlementCanViewMetrics {
				return nil
			}

			return api.StatusErrorf(http.StatusForbidden, "Client certificate is restricted to metrics access")
		}
	}

	for _, fingerprint := range t.certificateFingerprints {
		canonicalFingerprint := strings.ToLower(strings.ReplaceAll(fingerprint, ":", ""))
		if canonicalFingerprint == details.Username {
			// Authentication via TLS gives full, unrestricted access.
			return nil
		}
	}

	return api.StatusErrorf(http.StatusForbidden, "Client certificate not found")
}
