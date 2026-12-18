package api

import (
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strings"

	"github.com/google/uuid"
	incusAPI "github.com/lxc/incus/v7/shared/api"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/server/auth"
	"github.com/FuturFusion/migration-manager/internal/server/auth/oidc"
	tlsutil "github.com/FuturFusion/migration-manager/internal/server/util"
	"github.com/FuturFusion/migration-manager/internal/workertoken"
)

type authenticatorResponse struct {
	username string
	protocol string
	verifier *oidc.Verifier
}

type Authenticator func(d *Daemon, w http.ResponseWriter, r *http.Request) (*authenticatorResponse, error)

func unixAuthResponse() *authenticatorResponse {
	return &authenticatorResponse{protocol: "unix"}
}

func workerAuthResponse() *authenticatorResponse {
	return &authenticatorResponse{protocol: incusAPI.AuthenticationMethodTLS, username: auth.WorkerUsername}
}

func oidcAuthResponse(verifier *oidc.Verifier, username string) *authenticatorResponse {
	return &authenticatorResponse{username: username, protocol: incusAPI.AuthenticationMethodOIDC, verifier: verifier}
}

func tlsAuthResponse(username string) *authenticatorResponse {
	return &authenticatorResponse{username: username, protocol: incusAPI.AuthenticationMethodTLS}
}

// workerTokenAuthenticate returns an authenticator that attempts normal authentication, and falls back to the queue
// token of one instance. The bind function decides the instance from the route, so the token of one instance can never
// authenticate a request for another instance.
// If using token-based authentication, the request will be assumed to be coming from the migration worker.
func workerTokenAuthenticate(bind func(r *http.Request, query url.Values) (uuid.UUID, error)) Authenticator {
	return func(d *Daemon, w http.ResponseWriter, r *http.Request) (*authenticatorResponse, error) {
		resp, err := DefaultAuthenticate(d, w, r)
		if err == nil {
			return resp, nil
		}

		// Token authentication is only for network requests over TLS.
		if r.TLS == nil {
			return nil, err
		}

		slog.Debug("Default authentication failed, falling back to token authentication", slog.Any("error", err))
		err = d.checkWorkerToken(r, bind)
		if err != nil {
			var lookupErr *workerTokenLookupError
			if !errors.As(err, &lookupErr) {
				slog.Error("Failed to authenticate request with token", slog.Any("error", err))
			}

			return nil, err
		}

		return workerAuthResponse(), nil
	}
}

// workerPathAuthenticate is the authenticator of worker routes whose path names the instance.
var workerPathAuthenticate = workerTokenAuthenticate(workerPathInstance)

// workerQueryAuthenticate is the authenticator of worker routes whose path does not name the instance.
var workerQueryAuthenticate = workerTokenAuthenticate(workerQueryInstance)

// workerPathInstance returns the instance UUID of the request path. An 'instance' query parameter must name the same instance.
func workerPathInstance(r *http.Request, query url.Values) (uuid.UUID, error) {
	instanceUUID, err := uuid.Parse(r.PathValue("uuid"))
	if err != nil {
		return uuid.Nil, fmt.Errorf("Invalid instance UUID in request path: %w", err)
	}

	values := query["instance"]
	if len(values) > 1 {
		return uuid.Nil, fmt.Errorf("Only one 'instance' query parameter is allowed")
	}

	if len(values) == 1 {
		queryUUID, err := uuid.Parse(values[0])
		if err != nil || queryUUID != instanceUUID {
			return uuid.Nil, fmt.Errorf("Instance query parameter does not match the request path")
		}
	}

	return instanceUUID, nil
}

// workerQueryInstance returns the instance UUID of the required 'instance' query parameter.
func workerQueryInstance(r *http.Request, query url.Values) (uuid.UUID, error) {
	values := query["instance"]
	if len(values) != 1 {
		return uuid.Nil, fmt.Errorf("Exactly one 'instance' query parameter is required")
	}

	instanceUUID, err := uuid.Parse(values[0])
	if err != nil {
		return uuid.Nil, fmt.Errorf("Failed to parse 'instance' query parameter: %w", err)
	}

	return instanceUUID, nil
}

// DefaultAuthenticate validates an incoming http Request
// It will check over what protocol it came, what type of request it is and
// will validate the TLS certificate.
//
// This does not perform authorization, only validates authentication.
// Returns whether trusted or not, the username (or certificate fingerprint) of the trusted client, and the type of
// client that has been authenticated (unix or tls).
func DefaultAuthenticate(d *Daemon, w http.ResponseWriter, r *http.Request) (*authenticatorResponse, error) {
	resp, err := UnixAuthenticate(d, w, r)
	if err == nil {
		return resp, nil
	}

	if r.TLS == nil {
		return nil, fmt.Errorf("Bad/missing TLS on network query")
	}

	verifier := d.OIDCVerifier()
	// Check for JWT token signed by an OpenID Connect provider.
	if verifier != nil && verifier.IsRequest(r) {
		username, err := verifier.Auth(d.ShutdownCtx, w, r)
		if err != nil {
			// Ensure the OIDC headers are set if needed.
			_ = verifier.WriteHeaders(w)
			return nil, err
		}

		return oidcAuthResponse(verifier, username), nil
	}

	trustedFingerprints := d.TrustedFingerprints()
	if len(r.TLS.PeerCertificates) > 0 && r.TLS.PeerCertificates[0] != nil {
		trusted, username := tlsutil.CheckTrustState(*r.TLS.PeerCertificates[0], trustedFingerprints)
		if trusted {
			return tlsAuthResponse(username), nil
		}
	}

	return nil, fmt.Errorf("Failed to authenticate request")
}

// UnixAuthenticate only trusts unix connections, and errors if it receives a non TLS network connection.
func UnixAuthenticate(d *Daemon, w http.ResponseWriter, r *http.Request) (*authenticatorResponse, error) {
	// Local unix socket queries.
	if r.RemoteAddr == "@" && r.TLS == nil {
		return unixAuthResponse(), nil
	}

	return nil, fmt.Errorf("Request from %q is not a unix socket request", r.RemoteAddr)
}

// checkWorkerToken checks the token of a worker request against the queue entry of the instance that bind selects.
func (d *Daemon) checkWorkerToken(r *http.Request, bind func(r *http.Request, query url.Values) (uuid.UUID, error)) error {
	query, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return fmt.Errorf("Failed to parse query parameters")
	}

	instanceUUID, err := bind(r, query)
	if err != nil {
		return err
	}

	return d.checkQueueToken(r, query, instanceUUID)
}

type workerTokenLookupError struct {
	instance uuid.UUID
	err      error
}

func (e *workerTokenLookupError) Error() string {
	return "Worker token queue lookup failed"
}

func (e *workerTokenLookupError) Unwrap() error {
	return e.err
}

// Drop the detail if the cause quotes the request or a credential.
func (e *workerTokenLookupError) logCause(r *http.Request) string {
	detail := e.err.Error()
	for _, value := range []string{r.URL.EscapedPath(), r.Header.Get(workertoken.Header), r.URL.Query().Get("secret")} {
		if value != "" && strings.Contains(detail, value) {
			return "[redacted]"
		}
	}

	return detail
}

// checkQueueToken checks worker credentials against the queue entry of the given instance.
func (d *Daemon) checkQueueToken(r *http.Request, query url.Values, instanceUUID uuid.UUID) error {
	headerValues, headerPresent := r.Header[http.CanonicalHeaderKey(workertoken.Header)]
	// Remove the legacy query path only when no worker of an older image can still run.
	queryValues, queryPresent := query["secret"]
	if !headerPresent && !queryPresent {
		return fmt.Errorf("A worker token is required")
	}

	var secretUUID uuid.UUID
	if headerPresent {
		var err error
		secretUUID, err = parseWorkerToken(headerValues)
		if err != nil {
			return err
		}

		if strings.Contains(headerValues[0], ",") {
			return fmt.Errorf("Comma-combined worker token headers are not allowed")
		}
	}

	if queryPresent {
		queryUUID, err := parseWorkerToken(queryValues)
		if err != nil {
			return err
		}

		if headerPresent && secretUUID != queryUUID {
			return fmt.Errorf("Worker token header and query parameter do not match")
		}

		secretUUID = queryUUID
	}

	i, err := d.queue.GetByInstanceUUID(r.Context(), instanceUUID)
	if err != nil {
		if !errors.Is(err, migration.ErrNotFound) {
			return &workerTokenLookupError{instance: instanceUUID, err: err}
		}

		return fmt.Errorf("Failed to find queue entry for instance UUID %q: %w", instanceUUID, err)
	}

	if secretUUID != i.SecretToken {
		return fmt.Errorf("Invalid access token for instance %q", instanceUUID)
	}

	*r = *r.WithContext(migration.WithWorkerAttempt(r.Context(), secretUUID))
	return nil
}

// parseWorkerToken validates one source without including its values in errors.
func parseWorkerToken(values []string) (uuid.UUID, error) {
	if len(values) != 1 || values[0] == "" {
		return uuid.Nil, fmt.Errorf("Exactly one non-empty worker token value is required")
	}

	token, err := uuid.Parse(values[0])
	if err != nil || token == uuid.Nil {
		return uuid.Nil, fmt.Errorf("Invalid worker token value")
	}

	return token, nil
}
