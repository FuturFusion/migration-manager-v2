package api

import (
	"bytes"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"

	"github.com/zitadel/oidc/v3/pkg/oidc"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// This exact string is reserved and cannot be submitted as a new password or key.
const keepSecret = "__MM_KEEP_EXISTING_SECRET_v1__"

var errInvalidCredentials = errors.New("Invalid credential properties")

// Outstanding public validators expire on process restart.
var publicETagKey = func() [32]byte {
	var key [32]byte
	_, err := rand.Read(key[:])
	if err != nil {
		panic(err)
	}

	return key
}()

func publicSeed(kind, privateHash string) string {
	return publicSeedWithKey(publicETagKey, kind, privateHash)
}

func publicSeedWithKey(key [32]byte, kind, privateHash string) string {
	mac := hmac.New(sha256.New, key[:])
	_, _ = mac.Write([]byte(kind + "\x00" + privateHash))
	return hex.EncodeToString(mac.Sum(nil))
}

// Read keys before inserting them into the map so duplicate protected fields cannot disappear.
func credentialObject(raw json.RawMessage, protected ...string) (map[string]json.RawMessage, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	open, err := dec.Token()
	if err != nil || open != json.Delim('{') || !json.Valid(raw) {
		return nil, errInvalidCredentials
	}

	fields := make(map[string]json.RawMessage)
	for dec.More() {
		key, err := dec.Token()
		if err != nil {
			return nil, errInvalidCredentials
		}

		name, ok := key.(string)
		if !ok {
			return nil, errInvalidCredentials
		}

		for _, canonical := range protected {
			if strings.EqualFold(name, canonical) {
				name = canonical
				if fields[name] != nil {
					return nil, errInvalidCredentials
				}

				break
			}
		}

		var value json.RawMessage
		err = dec.Decode(&value)
		if err != nil {
			return nil, errInvalidCredentials
		}

		fields[name] = value
	}

	return fields, nil
}

func sourceFields(raw json.RawMessage) (map[string]json.RawMessage, string, error) {
	fields, err := credentialObject(raw, "password", "endpoint")
	if err != nil {
		return nil, "", err
	}

	var password string
	value := fields["password"]
	if value != nil && (string(value) == "null" || json.Unmarshal(value, &password) != nil) {
		return nil, "", errInvalidCredentials
	}

	return fields, password, nil
}

type targetCredentials struct {
	Endpoint      string                            `json:"endpoint"`
	TLSClientKey  string                            `json:"tls_client_key"`
	TLSClientCert string                            `json:"tls_client_cert"`
	OIDCTokens    *oidc.Tokens[*oidc.IDTokenClaims] `json:"oidc_tokens"`
}

func targetFields(raw json.RawMessage) (map[string]json.RawMessage, targetCredentials, error) {
	fields, err := credentialObject(raw, "tls_client_key", "tls_client_cert", "oidc_tokens", "endpoint")
	var props targetCredentials
	if err != nil || json.Unmarshal(raw, &props) != nil {
		return nil, targetCredentials{}, errInvalidCredentials
	}

	return fields, props, nil
}

func publicSource(src migration.Source) (api.Source, error) {
	fields, password, err := sourceFields(src.Properties)
	if err != nil {
		return api.Source{}, err
	}

	if password != "" {
		fields["password"] = json.RawMessage(`"` + keepSecret + `"`)
	}

	out := src.ToAPI()
	out.Properties, err = json.Marshal(fields)
	return out, err
}

func publicTarget(tgt migration.Target) (api.Target, error) {
	fields, props, err := targetFields(tgt.Properties)
	if err != nil {
		return api.Target{}, err
	}

	if props.TLSClientKey != "" {
		fields["tls_client_key"] = json.RawMessage(`"` + keepSecret + `"`)
	} else {
		delete(fields, "tls_client_key")
	}

	if props.OIDCTokens == nil {
		delete(fields, "oidc_tokens")
	} else {
		fields["oidc_tokens"], err = json.Marshal(oidc.Tokens[*oidc.IDTokenClaims]{IDToken: keepSecret})
		if err != nil {
			return api.Target{}, err
		}
	}

	out := tgt.ToAPI()
	out.Properties, err = json.Marshal(fields)
	return out, err
}

func sourceForEvent(src migration.Source) api.Source {
	out, err := publicSource(src)
	if err != nil {
		slog.Error("Failed to redact source lifecycle properties")
		src.Properties = json.RawMessage(`{}`)
		return src.ToAPI()
	}

	return out
}

func targetForEvent(tgt migration.Target) api.Target {
	out, err := publicTarget(tgt)
	if err != nil {
		slog.Error("Failed to redact target lifecycle properties")
		tgt.Properties = json.RawMessage(`{}`)
		return tgt.ToAPI()
	}

	return out
}

func sameSourceEndpoint(kind api.SourceType, stored, submitted json.RawMessage) bool {
	var before, after string
	if json.Unmarshal(stored, &before) != nil || json.Unmarshal(submitted, &after) != nil || before == "" || after == "" {
		return false
	}

	if kind == api.SOURCETYPE_VMWARE {
		return migration.SameVMwareEndpoint(before, after)
	}

	return before == after
}

// POST supplies no stored object, so a keep marker can never resolve on creation.
func resolveSourceProperties(kind api.SourceType, raw, stored json.RawMessage) (json.RawMessage, error) {
	fields, password, err := sourceFields(raw)
	if err != nil {
		return nil, err
	}

	if stored == nil && password == keepSecret {
		return nil, errInvalidCredentials
	}

	if stored != nil && (password == keepSecret || password == "") {
		old, previous, err := sourceFields(stored)
		if err != nil || (password == keepSecret && previous == "") {
			return nil, errInvalidCredentials
		}

		if previous != "" && !sameSourceEndpoint(kind, old["endpoint"], fields["endpoint"]) {
			return nil, errors.New("Enter the password again when changing the source endpoint.")
		}

		if old["password"] != nil && (password == keepSecret || fields["password"] == nil) {
			fields["password"] = old["password"]
		}
	}

	return json.Marshal(fields)
}

// Check the wire fields too, since the typed decoder ignores unknown members of a mixed marker.
func tokenMarker(raw json.RawMessage) (bool, error) {
	if raw == nil || string(raw) == "null" {
		return false, nil
	}

	fields, err := credentialObject(raw, "IDToken", "IDTokenClaims", "access_token", "refresh_token", "token_type", "expiry", "expires_in")
	if err != nil {
		return false, err
	}

	if string(fields["IDTokenClaims"]) == "null" {
		delete(fields, "IDTokenClaims")
	}

	for name, value := range fields {
		var s string
		err = json.Unmarshal(value, &s)
		if err == nil && s == keepSecret {
			if name != "IDToken" || len(fields) != 1 {
				return false, errInvalidCredentials
			}

			return true, nil
		}
	}

	return false, nil
}

func resolveTargetProperties(raw, stored json.RawMessage) (json.RawMessage, error) {
	fields, props, err := targetFields(raw)
	if err != nil {
		return nil, err
	}

	keepTokens, err := tokenMarker(fields["oidc_tokens"])
	if err != nil {
		return nil, err
	}

	// The CLI removes both TLS fields when switching to OIDC.
	keepKey := props.TLSClientKey == keepSecret
	retainKey := stored != nil && fields["tls_client_key"] == nil && props.TLSClientCert != ""
	if !keepKey && !retainKey && !keepTokens {
		return json.Marshal(fields)
	}

	if stored == nil {
		return nil, errInvalidCredentials
	}

	old, previous, err := targetFields(stored)
	if err != nil || (keepKey && previous.TLSClientKey == "") || (keepTokens && previous.OIDCTokens == nil) {
		return nil, errInvalidCredentials
	}

	if keepKey || (retainKey && previous.TLSClientKey != "") {
		fields["tls_client_key"] = old["tls_client_key"]
	}

	if keepTokens {
		if props.Endpoint == previous.Endpoint {
			fields["oidc_tokens"] = old["oidc_tokens"]
		} else {
			delete(fields, "oidc_tokens")
		}
	}

	return json.Marshal(fields)
}
