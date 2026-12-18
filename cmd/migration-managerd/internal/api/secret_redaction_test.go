package api

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	incusTLS "github.com/lxc/incus/v7/shared/tls"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
	"github.com/zitadel/oidc/v3/pkg/oidc"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/server/util"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/internal/target"
	"github.com/FuturFusion/migration-manager/shared/api"
	"github.com/FuturFusion/migration-manager/shared/api/event"
)

const testTokens = `{"access_token":"access-private","refresh_token":"refresh-private","IDToken":"id-private","IDTokenClaims":{"sub":"claim-private"},"expiry":"2031-01-01T00:00:00Z"}`

func secretJSON(t *testing.T, value any) string {
	t.Helper()
	b, err := json.Marshal(value)
	require.NoError(t, err)
	return string(b)
}

func secretRequest(t *testing.T, d *Daemon, method, path, body, etag string, want int) (gjson.Result, string) {
	t.Helper()
	mux := http.NewServeMux()
	for _, cmd := range []APIEndpoint{sourcesCmd, sourceCmd, sourceSyncCmd, targetsCmd, targetCmd} {
		action, err := cmd.Action(method)
		require.NoError(t, err)
		if action.Handler != nil {
			mux.HandleFunc("/1.0/"+cmd.Path, func(w http.ResponseWriter, r *http.Request) {
				assert.NoError(t, action.Handler(d, r).Render(w))
			})
		}
	}

	req := httptest.NewRequestWithContext(t.Context(), method, "/1.0/"+path, strings.NewReader(body))
	if etag != "" {
		req.Header.Set("If-Match", etag)
	}

	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	raw := rec.Body.String()
	require.Equal(t, want, rec.Code, "%s %s: %s", method, path, raw)
	if want == http.StatusPreconditionFailed || want == http.StatusInternalServerError {
		require.Equal(t, http.StatusText(want), gjson.Get(raw, "error").String())
		require.NotRegexp(t, "[0-9a-f]{64}", raw)
	}

	return gjson.Get(raw, "metadata"), rec.Header().Get("ETag")
}

func TestPublicCredentials(t *testing.T) {
	d := daemonSetup(t)
	for _, tc := range []struct {
		name string
		kind api.SourceType
		pass string
	}{
		{"vc", api.SOURCETYPE_VMWARE, "vc-private"},
		{"ops", api.SOURCETYPE_VROPS, "ops-private"},
		{"nsx", api.SOURCETYPE_NSX_T, "nsx-private"},
	} {
		props := api.VMwareProperties{Endpoint: "https://example.test", Username: "admin", Password: tc.pass}
		_, err := d.source.Create(t.Context(), migration.Source{
			Name: tc.name, SourceType: tc.kind, EndpointFunc: okSourceEndpoint,
			Properties: json.RawMessage(secretJSON(t, props)),
		})
		require.NoError(t, err)
	}

	require.NoError(t, d.recordNSXManager(t.Context(), "https://discovered", "vc"))
	for _, name := range []string{"tls", "oidc", "both", "waiting"} {
		raw := oidcTestProperties(t, func(p map[string]any) {
			if name == "oidc" || name == "waiting" {
				delete(p, "tls_client_key")
				delete(p, "tls_client_cert")
			}

			if name == "oidc" || name == "both" {
				p["oidc_tokens"] = json.RawMessage(testTokens)
			}
		})
		build, _, _ := oidcTestEndpoint()
		tgt, err := d.target.Create(t.Context(), migration.Target{
			Name: name, TargetType: api.TARGETTYPE_INCUS, Properties: raw, EndpointFunc: build,
		})
		require.NoError(t, err)
		if name == "waiting" {
			tgt.SetExternalConnectivityStatus(api.EXTERNALCONNECTIVITYSTATUS_WAITING_OIDC)
			require.NoError(t, d.target.Update(t.Context(), name, &tgt))
		}
	}

	require.Equal(t, "__MM_KEEP_EXISTING_SECRET_v1__", keepSecret)
	for _, kind := range []string{"sources", "targets"} {
		names, _ := secretRequest(t, d, "GET", kind, "", "", http.StatusOK)
		list, _ := secretRequest(t, d, "GET", kind+"?recursion=1", "", "", http.StatusOK)
		require.Len(t, names.Array(), 4)
		require.Len(t, list.Array(), 4)
		for _, item := range list.Array() {
			name := item.Get("name").String()
			path := kind + "/" + name
			require.Contains(t, names.Raw, `"/1.0/`+path+`"`)
			detail, tag := secretRequest(t, d, "GET", path, "", "", http.StatusOK)
			require.NotEmpty(t, tag)
			require.JSONEq(t, item.Raw, detail.Raw)
			require.NotContains(t, detail.Raw, "-private")
			p := detail.Get("properties")
			require.NotEmpty(t, p.Get("endpoint").String())
			if kind == "sources" {
				if name == "discovered" {
					require.Equal(t, `""`, p.Get("password").Raw)
				} else {
					require.Equal(t, keepSecret, p.Get("password").String())
					require.Equal(t, "admin", p.Get("username").String())
				}

				continue
			}

			if name == "tls" || name == "both" {
				require.Equal(t, "client-cert", p.Get("tls_client_cert").String())
				require.Equal(t, keepSecret, p.Get("tls_client_key").String())
			} else {
				require.False(t, p.Get("tls_client_key").Exists())
			}

			if name == "oidc" || name == "both" {
				require.JSONEq(t, secretJSON(t, oidc.Tokens[*oidc.IDTokenClaims]{IDToken: keepSecret}), p.Get("oidc_tokens").Raw)
			} else {
				require.False(t, p.Get("oidc_tokens").Exists())
			}
		}
	}
}

func TestNSXPublicCredentials(t *testing.T) {
	d := daemonSetup(t)
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/" {
			return
		}

		user, password, ok := r.BasicAuth()
		if !ok || user != "admin" || password != "nsx-private" {
			t.Error("NSX did not receive the stored credentials")
			w.WriteHeader(http.StatusUnauthorized)
			return
		}

		switch r.URL.Path {
		case "/api/v1/node/version":
			_, _ = w.Write([]byte(`{"product_version":"4.1"}`))
		case "/api/v1/fabric/compute-managers":
			_, _ = w.Write([]byte(`{"results":[{"server":"vc.test"}]}`))
		default:
			_, _ = w.Write([]byte(`{"results":[]}`))
		}
	}))
	defer srv.Close()

	props := api.VMwareProperties{
		Endpoint:                            srv.URL,
		Username:                            "admin",
		Password:                            "nsx-private",
		ServerCertificate:                   srv.Certificate().Raw,
		TrustedServerCertificateFingerprint: incusTLS.CertFingerprint(srv.Certificate()),
	}

	_, err := d.source.Create(t.Context(), migration.Source{
		Name: "nsx", SourceType: api.SOURCETYPE_NSX_T, EndpointFunc: okSourceEndpoint,
		Properties: json.RawMessage(secretJSON(t, props)),
	})
	require.NoError(t, err)

	const path = "sources/nsx"
	plain, first := secretRequest(t, d, "GET", path, "", "", http.StatusOK)
	require.NotEmpty(t, first)
	require.Empty(t, plain.Get("properties.compute_managers").Array())
	detail, tag := secretRequest(t, d, "GET", path+"?recursion=1", "", "", http.StatusOK)
	require.Equal(t, first, tag)
	list, _ := secretRequest(t, d, "GET", "sources?recursion=2", "", "", http.StatusOK)
	for _, item := range []gjson.Result{detail, list.Get("0")} {
		require.Equal(t, "vc.test", item.Get("properties.compute_managers.0.server").String())
		require.Equal(t, keepSecret, item.Get("properties.password").String())
		require.NotContains(t, item.Raw, "nsx-private")
	}

	secretRequest(t, d, "PUT", path, detail.Raw, tag, http.StatusCreated)
	row, err := d.source.GetByName(t.Context(), "nsx")
	require.NoError(t, err)
	require.Equal(t, "nsx-private", putProperties(t, row.Properties).Password)
}

type credentialClients struct {
	sources []api.Source
	targets []api.Target
}

func recordCredentialClients(t *testing.T) *credentialClients {
	t.Helper()
	seen := &credentialClients{}
	basic := func() (api.ExternalConnectivityStatus, *x509.Certificate) {
		return api.EXTERNALCONNECTIVITYSTATUS_OK, nil
	}

	connect := func(context.Context) error { return nil }
	installPrivilegeSource(t, func(s api.Source) (source.Source, error) {
		seen.sources = append(seen.sources, s)
		return &source.SourceMock{
			DoBasicConnectivityCheckFunc: basic,
			ConnectFunc:                  connect,
			DisconnectFunc:               connect,
			TimeoutFunc:                  func() time.Duration { return time.Second },
			GetAllVMsFunc: func(context.Context, ...string) (migration.Instances, migration.Networks, migration.Warnings, error) {
				return nil, nil, nil, nil
			},
		}, nil
	})

	build := target.NewTarget
	t.Cleanup(func() { target.NewTarget = build })
	target.NewTarget = func(tgt api.Target) (target.Target, error) {
		seen.targets = append(seen.targets, tgt)
		client, err := build(tgt)
		if err != nil {
			return nil, err
		}

		return &target.TargetMock{
			DoBasicConnectivityCheckFunc: basic,
			ConnectFunc:                  connect,
			DisconnectFunc:               connect,
			IsWaitingForOIDCTokensFunc:   client.IsWaitingForOIDCTokens,
		}, nil
	}

	return seen
}

func TestCredentialLifecycle(t *testing.T) {
	d := daemonSetup(t)
	seen := recordCredentialClients(t)
	var events []api.EventLifecycle
	d.logHandler.AddHandler(lifecycleRecorder{mu: &sync.Mutex{}, events: &events})
	const src = `{"name":"vc","source_type":"vmware","properties":{"endpoint":"vc","username":"admin","password":"pass-private"}}`
	const tgt = `{"name":"inc","target_type":"incus","properties":{"endpoint":"inc","connection_timeout":"1m","tls_client_key":"key-private","tls_client_cert":"cert","oidc_tokens":` + testTokens + `}}`
	for _, tc := range []struct {
		method string
		path   string
		body   string
		code   int
		action api.LifecycleAction
	}{
		{"POST", "sources", src, http.StatusCreated, event.SourceCreated},
		{"PUT", "sources/vc", src, http.StatusCreated, event.SourceModified},
		{"POST", "sources/vc/:sync", "", http.StatusOK, event.SourceSynced},
		{"DELETE", "sources/vc", "", http.StatusOK, event.SourceRemoved},
		{"POST", "targets", tgt, http.StatusCreated, event.TargetCreated},
		{"PUT", "targets/inc", tgt, http.StatusCreated, event.TargetModified},
		{"DELETE", "targets/inc", "", http.StatusOK, event.TargetRemoved},
	} {
		events = nil
		secretRequest(t, d, tc.method, tc.path, tc.body, "", tc.code)
		require.Len(t, events, 1)
		got := events[0]
		require.Equal(t, string(tc.action), got.Action)
		require.NotContains(t, string(got.Metadata), "-private")
		entity := gjson.ParseBytes(got.Metadata)
		if strings.HasPrefix(tc.path, "sources") {
			require.Equal(t, []string{event.SourceURI("vc")}, got.Entities)
			require.Equal(t, "vc", entity.Get("name").String())
			require.Equal(t, "vmware", entity.Get("source_type").String())
			require.Equal(t, keepSecret, entity.Get("properties.password").String())
		} else {
			require.Equal(t, []string{event.TargetURI("inc")}, got.Entities)
			require.Equal(t, "inc", entity.Get("name").String())
			require.Equal(t, "incus", entity.Get("target_type").String())
			require.Equal(t, keepSecret, entity.Get("properties.tls_client_key").String())
			require.Equal(t, keepSecret, entity.Get("properties.oidc_tokens.IDToken").String())
		}
	}

	require.NotEmpty(t, seen.sources)
	for _, s := range seen.sources {
		require.Equal(t, "pass-private", putProperties(t, s.Properties).Password)
	}

	require.Len(t, seen.targets, 2)
	for _, tgt := range seen.targets {
		require.Equal(t, "key-private", gjson.GetBytes(tgt.Properties, "tls_client_key").String())
		require.Equal(t, "refresh-private", gjson.GetBytes(tgt.Properties, "oidc_tokens.refresh_token").String())
	}
}

type credentialSources struct {
	migration.SourceService
	prepared json.RawMessage
}

func (s *credentialSources) PrepareUpdate(ctx context.Context, src *migration.Source) error {
	s.prepared = src.Properties
	src.EndpointFunc = func(api.Source) (migration.SourceEndpoint, error) {
		return &source.SourceMock{
			DoBasicConnectivityCheckFunc: func() (api.ExternalConnectivityStatus, *x509.Certificate) {
				return api.EXTERNALCONNECTIVITYSTATUS_CANNOT_CONNECT, nil
			},
		}, nil
	}

	return s.SourceService.PrepareUpdate(ctx, src)
}

const endpointChangeError = "Bad Request: Enter the password again when changing the source endpoint."

func newCredentialSource(t *testing.T, d *Daemon, kind api.SourceType, name, endpoint, password string) migration.Source {
	t.Helper()
	props := api.VMwareProperties{Endpoint: endpoint, Username: "admin", Password: password, ServerCertificate: d.serverCert.KeyPair().Certificate[0]}
	row, err := d.source.Create(t.Context(), migration.Source{
		Name: name, SourceType: kind, EndpointFunc: okSourceEndpoint,
		Properties: json.RawMessage(secretJSON(t, props)),
	})
	require.NoError(t, err)
	return row
}

func (s *credentialSources) rejectEdit(t *testing.T, d *Daemon, row migration.Source, properties, wantError string) {
	t.Helper()
	path := "sources/" + row.Name
	_, tag := secretRequest(t, d, "GET", path, "", "", http.StatusOK)
	require.NotEmpty(t, tag)
	body := secretJSON(t, api.SourcePut{Name: row.Name, Properties: json.RawMessage(properties)})
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPut, "/1.0/"+path, strings.NewReader(body))
	req.SetPathValue("name", row.Name)
	req.Header.Set("If-Match", tag)
	rec := httptest.NewRecorder()
	s.prepared = nil
	require.NoError(t, sourcePut(d, req).Render(rec))
	require.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
	require.Equal(t, wantError, gjson.Get(rec.Body.String(), "error").String())
	require.Nil(t, s.prepared)
	saved, err := s.GetByName(t.Context(), row.Name)
	require.NoError(t, err)
	require.Equal(t, row.Properties, saved.Properties)
	_, current := secretRequest(t, d, "GET", path, "", "", http.StatusOK)
	require.Equal(t, tag, current)
}

func TestSourceCredentialEdits(t *testing.T) {
	d := daemonSetup(t)
	svc := &credentialSources{SourceService: d.source}
	d.source = svc
	const (
		cedar    = "https://cedar.example.test:8443/sdk"
		maple    = "https://maple.example.test:8443/sdk"
		metricsA = "https://metrics-a.example.test"
		metricsB = "https://metrics-b.example.test"
		fabricA  = "https://fabric-a.example.test"
		fabricB  = "https://fabric-b.example.test"
	)

	for i, tc := range []struct {
		kind     api.SourceType
		endpoint string
		other    string
		password string
	}{
		{api.SOURCETYPE_VMWARE, cedar, maple, "fixture-cedar-731"},
		{api.SOURCETYPE_VMWARE, maple, cedar, "fixture-maple-264"},
		{api.SOURCETYPE_VROPS, metricsA, metricsB, "fixture-metrics-482"},
		{api.SOURCETYPE_VROPS, metricsB, metricsA, "fixture-metrics-615"},
		{api.SOURCETYPE_NSX_T, fabricA, fabricB, "fixture-fabric-956"},
		{api.SOURCETYPE_NSX_T, fabricB, fabricA, "fixture-fabric-307"},
	} {
		kind := tc.kind
		name := fmt.Sprintf("%s-%d", kind, i)
		path := "sources/" + name
		row := newCredentialSource(t, d, kind, name, tc.endpoint, tc.password)
		decoy := newCredentialSource(t, d, kind, name+"-decoy", "https://decoy.example.test", "decoy-"+name)
		for _, edit := range []struct {
			name string
			prop string
		}{
			{"marker", `,"password":"` + keepSecret + `"`},
			{"omitted", ""},
			{"empty", `,"password":""`},
		} {
			t.Run(name+"/change/"+edit.name, func(t *testing.T) {
				props := fmt.Sprintf(`{"endpoint":%q,"username":"admin"%s}`, tc.other, edit.prop)
				svc.rejectEdit(t, d, row, props, endpointChangeError)
			})
		}

		edits := []string{"marker", "CLI", "minimal", "Aether", "username", "fingerprint", "omitted", "replace", "empty", "move", "retype"}
		if kind == api.SOURCETYPE_VMWARE {
			edits = append(edits, "UI", "UI-fingerprint")
		}

		for _, edit := range edits {
			t.Run(name+"/"+edit, func(t *testing.T) {
				initial := row
				confirm := edit == "fingerprint" || edit == "UI-fingerprint"
				if confirm {
					initial.SetExternalConnectivityStatus(api.EXTERNALCONNECTIVITYSTATUS_TLS_CONFIRM_FINGERPRINT)
				}

				require.NoError(t, d.source.Update(t.Context(), name, &initial, nil))
				detail, tag := secretRequest(t, d, "GET", path, "", "", http.StatusOK)
				var obj api.Source
				require.NoError(t, json.Unmarshal([]byte(detail.Raw), &obj))
				fields := map[string]any{}
				require.NoError(t, json.Unmarshal(obj.Properties, &fields))
				require.Equal(t, keepSecret, fields["password"])
				endpoint, want := tc.endpoint, tc.password
				code := http.StatusCreated
				switch edit {
				case "CLI":
					var typed any = &api.VMwareProperties{}
					if kind == api.SOURCETYPE_VROPS {
						typed = &api.VROpsProperties{}
					}

					require.NoError(t, json.Unmarshal(obj.Properties, typed))
					obj.Properties = json.RawMessage(secretJSON(t, typed))
				case "UI":
					delete(fields, "connectivity_status")
				case "minimal":
					fields = map[string]any{"endpoint": fields["endpoint"], "username": "edited", "password": fields["password"]}
				case "Aether":
					delete(fields, "trusted_server_certificate")
					fields["username"] = "changed"
				case "username":
					fields["username"] = "reader"
				case "UI-fingerprint":
					delete(fields, "connectivity_status")
					delete(fields, "trusted_server_certificate")
					fallthrough
				case "fingerprint":
					fields["trusted_server_certificate_fingerprint"] = incusTLS.CertFingerprint(initial.GetServerCertificate())
				case "move", "retype":
					endpoint = tc.other
					if edit == "move" {
						want = "replacement-" + name
					}

					fields["endpoint"] = endpoint
					fields["password"] = want
				case "omitted":
					delete(fields, "password")
				case "replace":
					delete(fields, "password")
					want = "uppercase-" + name
					fields["PASSWORD"] = want
				case "empty":
					fields["password"] = ""
					want = ""
					if kind != api.SOURCETYPE_NSX_T {
						code = http.StatusBadRequest
					}
				}

				if edit != "CLI" {
					obj.Properties = json.RawMessage(secretJSON(t, fields))
				}

				svc.prepared = nil
				secretRequest(t, d, "PUT", path, secretJSON(t, obj.SourcePut), tag, code)
				prepared := putProperties(t, svc.prepared)
				require.Equal(t, endpoint, prepared.Endpoint)
				require.Equal(t, want, prepared.Password)
				current, err := d.source.GetByName(t.Context(), name)
				require.NoError(t, err)
				if code == http.StatusBadRequest {
					want = tc.password
				}

				saved := putProperties(t, current.Properties)
				require.Equal(t, endpoint, saved.Endpoint)
				require.Equal(t, want, saved.Password)
				require.Equal(t, fields["username"], saved.Username)
				if confirm {
					require.Equal(t, fields["trusted_server_certificate_fingerprint"], saved.TrustedServerCertificateFingerprint)
				}

				if edit == "fingerprint" || edit == "UI" {
					require.Equal(t, initial.GetServerCertificate().Raw, saved.ServerCertificate)
				}

				if edit == "Aether" || edit == "minimal" || edit == "UI-fingerprint" {
					require.Empty(t, saved.ServerCertificate)
				}

				if edit == "move" || edit == "retype" {
					updated, _ := secretRequest(t, d, "GET", path, "", "", http.StatusOK)
					require.Equal(t, endpoint, updated.Get("properties.endpoint").String())
					require.Equal(t, keepSecret, updated.Get("properties.password").String())
					require.NotContains(t, updated.Raw, tc.password)
					require.NotContains(t, updated.Raw, want)

					svc.prepared = nil
					secretRequest(t, d, "PUT", path, detail.Raw, tag, http.StatusPreconditionFailed)
					require.Nil(t, svc.prepared)
				}
			})
		}

		untouched, err := d.source.GetByName(t.Context(), decoy.Name)
		require.NoError(t, err)
		require.Equal(t, decoy.Properties, untouched.Properties)
	}
}

func TestSourceEndpointSpellings(t *testing.T) {
	d := daemonSetup(t)
	svc := &credentialSources{SourceService: d.source}
	d.source = svc
	const cedar = "https://cedar.example.test:8443/sdk"
	for _, tc := range []struct {
		name string
		kind api.SourceType
		a    string
		b    string
		same bool
	}{
		{"sdk", api.SOURCETYPE_VMWARE, cedar, "Cedar.example.test:8443", true},
		{"default", api.SOURCETYPE_VMWARE, "cedar.example.test", "https://CEDAR.example.test:443/", true},
		{"aether", api.SOURCETYPE_VMWARE, "maple.example.test", "https://maple.example.test", true},
		{"aether-sdk", api.SOURCETYPE_VMWARE, "maple.example.test", "https://maple.example.test/sdk", true},
		{"port", api.SOURCETYPE_VMWARE, cedar, "https://cedar.example.test:9443/sdk", false},
		{"scheme", api.SOURCETYPE_VMWARE, cedar, "http://cedar.example.test:8443/sdk", false},
		{"path", api.SOURCETYPE_VMWARE, cedar, "https://cedar.example.test:8443/other", false},
		{"vrops-case", api.SOURCETYPE_VROPS, "https://metrics.example.test", "https://METRICS.example.test", false},
		{"vrops-slash", api.SOURCETYPE_VROPS, "https://metrics.example.test", "https://metrics.example.test/", false},
		{"nsx-slash", api.SOURCETYPE_NSX_T, "https://fabric.example.test", "https://fabric.example.test/", false},
		{"nsx-case", api.SOURCETYPE_NSX_T, "https://fabric.example.test", "https://FABRIC.example.test", false},
	} {
		for i, pair := range [][2]string{{tc.a, tc.b}, {tc.b, tc.a}} {
			name := fmt.Sprintf("%s-%d", tc.name, i)
			t.Run(name, func(t *testing.T) {
				password := "fixture-" + name
				row := newCredentialSource(t, d, tc.kind, name, pair[0], password)
				props := fmt.Sprintf(`{"EnDpOiNt":%q,"username":"admin","password":%q}`, pair[1], keepSecret)
				if !tc.same {
					svc.rejectEdit(t, d, row, props, endpointChangeError)
					return
				}

				path := "sources/" + name
				_, tag := secretRequest(t, d, "GET", path, "", "", http.StatusOK)
				body := secretJSON(t, api.SourcePut{Name: name, Properties: json.RawMessage(props)})
				svc.prepared = nil
				secretRequest(t, d, "PUT", path, body, tag, http.StatusCreated)
				saved, err := d.source.GetByName(t.Context(), name)
				require.NoError(t, err)
				for _, raw := range []json.RawMessage{svc.prepared, saved.Properties} {
					require.Equal(t, pair[1], gjson.GetBytes(raw, "endpoint").String())
					require.Equal(t, password, gjson.GetBytes(raw, "password").String())
				}
			})
		}
	}
}

func TestSourceEndpointWire(t *testing.T) {
	d := daemonSetup(t)
	svc := &credentialSources{SourceService: d.source}
	d.source = svc
	const (
		endpoint = "https://wire.example.test"
		invalid  = "Bad Request: Invalid credential properties"
	)

	for _, kind := range []api.SourceType{api.SOURCETYPE_VMWARE, api.SOURCETYPE_VROPS, api.SOURCETYPE_NSX_T} {
		name := string(kind)
		row := newCredentialSource(t, d, kind, name, endpoint, "private-"+name)
		for _, tc := range []struct {
			name string
			prop string
			want string
		}{
			{"absent", "", endpointChangeError},
			{"null", `,"endpoint":null`, endpointChangeError},
			{"number", `,"endpoint":42`, endpointChangeError},
			{"empty", `,"endpoint":""`, endpointChangeError},
			{"mixed", `,"EnDpOiNt":"https://other.example.test"`, endpointChangeError},
			{"duplicate", `,"endpoint":"https://wire.example.test","endpoint":"https://wire.example.test"`, invalid},
			{"alias", `,"ENDPOINT":"https://other.example.test","endpoint":"https://wire.example.test"`, invalid},
			{"password", `,"endpoint":"https://wire.example.test","PASSWORD":"typed"`, invalid},
		} {
			t.Run(name+"/"+tc.name, func(t *testing.T) {
				props := fmt.Sprintf(`{"username":"admin","password":%q%s}`, keepSecret, tc.prop)
				svc.rejectEdit(t, d, row, props, tc.want)
			})
		}

		path := "sources/" + name
		_, tag := secretRequest(t, d, "GET", path, "", "", http.StatusOK)
		body := fmt.Sprintf(`{"name":%q,"properties":{"EnDpOiNt":"https://\u0077ire.example.test","username":"admin"}}`, name)
		svc.prepared = nil
		secretRequest(t, d, "PUT", path, body, tag, http.StatusCreated)
		require.Equal(t, endpoint, gjson.GetBytes(svc.prepared, "endpoint").String())
		require.False(t, gjson.GetBytes(svc.prepared, "EnDpOiNt").Exists())
		require.Equal(t, "private-"+name, putProperties(t, svc.prepared).Password)
	}

	empty := newCredentialSource(t, d, api.SOURCETYPE_NSX_T, "empty", "", "private-empty")
	svc.rejectEdit(t, d, empty, `{"endpoint":""}`, endpointChangeError)
}

func TestNSXPlaceholderEndpoint(t *testing.T) {
	d := daemonSetup(t)
	svc := &credentialSources{SourceService: d.source}
	d.source = svc
	require.NoError(t, d.recordNSXManager(t.Context(), "https://discovered", "vc"))
	row, err := d.source.GetByName(t.Context(), "discovered")
	require.NoError(t, err)
	require.Empty(t, putProperties(t, row.Properties).Password)
	svc.rejectEdit(t, d, *row, `{"endpoint":"https://other","password":"`+keepSecret+`"}`, "Bad Request: Invalid credential properties")

	const path = "sources/discovered"
	for _, props := range []string{`{"endpoint":"https://other"}`, `{"endpoint":"https://discovered","password":""}`} {
		_, tag := secretRequest(t, d, "GET", path, "", "", http.StatusOK)
		svc.prepared = nil
		secretRequest(t, d, "PUT", path, `{"name":"discovered","properties":`+props+`}`, tag, http.StatusCreated)
		saved, err := d.source.GetByName(t.Context(), row.Name)
		require.NoError(t, err)
		for _, raw := range []json.RawMessage{svc.prepared, saved.Properties} {
			got := putProperties(t, raw)
			require.Equal(t, gjson.Get(props, "endpoint").String(), got.Endpoint)
			require.Empty(t, got.Password)
		}
	}
}

func TestActiveCredentialEdits(t *testing.T) {
	for _, edit := range []string{"username", "omitted", "replace", "null certificate", "configuration", "refusal"} {
		t.Run(edit, func(t *testing.T) {
			p := newCredentialPUT(t)
			row := p.stored(t)
			p.d.recordLoginRefusal(t.Context(), row, "sync")
			row = p.stored(t)
			want := "old"
			if edit == "replace" {
				want = "new"
			}

			if edit == "refusal" {
				p.loginErr = refusedLogin()
			}

			rec := p.request(t, row, func(put *api.SourcePut) {
				fields := map[string]any{}
				require.NoError(t, json.Unmarshal(put.Properties, &fields))
				fields["username"] = "edited"
				fields["password"] = keepSecret
				delete(fields, "trusted_server_certificate")
				switch edit {
				case "omitted":
					delete(fields, "password")
				case "replace":
					fields["password"] = want
				case "null certificate":
					fields["trusted_server_certificate"] = nil
				case "configuration":
					fields["endpoint"] = "https://other.test"
				}

				put.Properties = json.RawMessage(secretJSON(t, fields))
			})
			saved := p.stored(t)
			switch edit {
			case "configuration":
				require.Equal(t, http.StatusBadRequest, rec.Code)
				require.Equal(t, endpointChangeError, gjson.Get(rec.Body.String(), "error").String())
				require.Empty(t, p.endpoints)
				require.Equal(t, row.Properties, saved.Properties)
			case "null certificate":
				require.GreaterOrEqual(t, rec.Code, http.StatusBadRequest)
				require.Contains(t, rec.Body.String(), "part of an active batch")
				require.Empty(t, p.endpoints)
				require.Equal(t, row.Properties, saved.Properties)
			case "refusal":
				require.Equal(t, http.StatusBadRequest, rec.Code)
				require.Len(t, p.endpoints, 1)
				require.Equal(t, "old", putProperties(t, p.endpoints[0].Properties).Password)
				require.Equal(t, row.Properties, saved.Properties)
				require.False(t, p.d.allowLogin(t.Context(), saved))
			default:
				require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
				require.True(t, p.d.allowLogin(t.Context(), saved))
				require.Len(t, p.endpoints, 2)
				for _, raw := range []json.RawMessage{p.endpoints[0].Properties, p.endpoints[1].Properties, saved.Properties} {
					props := putProperties(t, raw)
					require.Equal(t, want, props.Password)
					require.Equal(t, "edited", props.Username)
					require.Equal(t, []byte("abc"), props.ServerCertificate)
				}
			}
		})
	}
}

// Keep the device flow's asynchronous completion out of the next edit's fixture.
type deviceTargets struct {
	migration.TargetService
	finished chan struct{}
}

func (s deviceTargets) GetByName(ctx context.Context, name string) (*migration.Target, error) {
	if ctx == context.TODO() {
		s.finished <- struct{}{}
		return nil, migration.ErrNotFound
	}

	return s.TargetService.GetByName(ctx, name)
}

func TestTargetCredentialEdits(t *testing.T) {
	d := daemonSetup(t)
	seen := recordCredentialClients(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		base := "http://" + r.Host
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/1.0", "/changed/1.0":
			w.Header().Set("X-Incus-OIDC-issuer", base)
			w.Header().Set("X-Incus-OIDC-clientid", "test")
			w.WriteHeader(http.StatusUnauthorized)
		case "/.well-known/openid-configuration":
			_, _ = fmt.Fprintf(w, `{"issuer":"%[1]s","authorization_endpoint":"%[1]s/auth","token_endpoint":"%[1]s/token","jwks_uri":"%[1]s/keys","device_authorization_endpoint":"%[1]s/device"}`, base)
		case "/device":
			_, _ = fmt.Fprintf(w, `{"device_code":"test","user_code":"code","verification_uri":"%[1]s/login","verification_uri_complete":"%[1]s/login?code=test","expires_in":60,"interval":1}`, base)
		case "/token":
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":"access_denied"}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	modes := []struct {
		edit string
		tls  bool
		key  string
		id   string
	}{
		{"CLI TLS", true, "client-key", ""},
		{"Aether TLS", true, "client-key", ""},
		{"cert only", true, "client-key", ""},
		{"UI replace", true, "replacement", ""},
		{"null key", true, "", ""},
		{"UI switch", true, "", ""},
		{"CLI switch", true, "", ""},
		{"CLI OIDC", false, "", "id-private"},
		{"Aether OIDC", false, "", "id-private"},
		{"minimal marker", false, "", "id-private"},
		{"CLI endpoint", false, "", ""},
		{"Aether endpoint", false, "", ""},
		{"CLI reset", false, "", ""},
		{"UI omission", false, "", ""},
		{"null tokens", false, "", ""},
		{"replace tokens", false, "", "replacement"},
		{"create waiting", false, "", ""},
	}

	finished := make(chan struct{}, len(modes))
	d.target = deviceTargets{d.target, finished}
	row := oidcTestTarget(t, d, oidcTestProperties(t, nil))
	waiting := 0
	for _, tc := range modes {
		t.Run(tc.edit, func(t *testing.T) {
			row.Properties = oidcTestProperties(t, func(p map[string]any) {
				p["endpoint"] = srv.URL
				if !tc.tls {
					delete(p, "tls_client_key")
					delete(p, "tls_client_cert")
					p["oidc_tokens"] = json.RawMessage(testTokens)
				}
			})
			require.NoError(t, d.target.Update(t.Context(), "foo", row))
			detail, tag := secretRequest(t, d, "GET", "targets/foo", "", "", http.StatusOK)
			fields := map[string]any{}
			raw := []byte(detail.Get("properties").Raw)
			require.NoError(t, json.Unmarshal(raw, &fields))
			var typed api.IncusProperties
			require.NoError(t, json.Unmarshal(raw, &typed))
			if !tc.tls {
				require.NotNil(t, typed.OIDCTokens)
				require.Equal(t, keepSecret, typed.OIDCTokens.IDToken)
				require.Nil(t, typed.OIDCTokens.Token)
				require.Nil(t, typed.OIDCTokens.IDTokenClaims)
			}

			method, path, name := "PUT", "targets/foo", "foo"
			switch tc.edit {
			case "minimal marker":
				delete(fields, "oidc_tokens")
				fields["OIDC_TOKENS"] = map[string]string{"idtoken": keepSecret}
			case "cert only":
				delete(fields, "tls_client_key")
			case "UI replace":
				fields["tls_client_key"] = tc.key
			case "null key":
				fields["tls_client_key"] = nil
			case "UI switch", "UI omission":
				fields["tls_client_key"], fields["tls_client_cert"] = "", ""
				delete(fields, "oidc_tokens")
			case "CLI switch", "CLI reset":
				typed.TLSClientKey, typed.TLSClientCert, typed.OIDCTokens = "", "", nil
			case "CLI endpoint":
				typed.Endpoint += "/changed"
			case "Aether endpoint":
				fields["endpoint"] = srv.URL + "/changed"
				delete(fields, "oidc_tokens")
			case "null tokens":
				fields["oidc_tokens"] = nil
			case "replace tokens":
				fields["oidc_tokens"] = map[string]string{"IDToken": tc.id}
			case "create waiting":
				method, path, name, tag = "POST", "targets", "new", ""
				delete(fields, "oidc_tokens")
			}

			var submitted any = fields
			if strings.HasPrefix(tc.edit, "CLI") {
				submitted = typed
			}

			body := secretJSON(t, map[string]any{"name": name, "target_type": "incus", "properties": submitted})
			seen.targets = nil
			meta, _ := secretRequest(t, d, method, path, body, tag, http.StatusCreated)
			current, err := d.target.GetByName(t.Context(), name)
			require.NoError(t, err)
			require.Len(t, seen.targets, 1)
			for _, data := range []json.RawMessage{seen.targets[0].Properties, current.Properties} {
				var got api.IncusProperties
				require.NoError(t, json.Unmarshal(data, &got))
				require.Equal(t, tc.key, got.TLSClientKey)
				switch tc.id {
				case "":
					require.Nil(t, got.OIDCTokens)
				case "replacement":
					require.Equal(t, &oidc.Tokens[*oidc.IDTokenClaims]{IDToken: tc.id}, got.OIDCTokens)
				default:
					var original oidc.Tokens[*oidc.IDTokenClaims]
					require.NoError(t, json.Unmarshal([]byte(testTokens), &original))
					require.Equal(t, &original, got.OIDCTokens)
				}
			}

			if tc.id == "" && tc.key == "" {
				waiting++
				require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_WAITING_OIDC, current.GetExternalConnectivityStatus())
				require.Equal(t, srv.URL+"/login?code=test", meta.Get("OIDCURL").String())
			} else {
				require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_OK, current.GetExternalConnectivityStatus())
				require.False(t, meta.Get("OIDCURL").Exists())
			}
		})
	}

	for range waiting {
		select {
		case <-finished:
		case <-time.After(10 * time.Second):
			t.Fatal("device login did not finish")
		}
	}
}

func TestInvalidCredentialIntent(t *testing.T) {
	d := daemonSetup(t)
	seen := recordCredentialClients(t)
	src := createInventorySource(t, d, "vc")
	empty, err := d.source.Create(t.Context(), migration.Source{
		Name: "empty", SourceType: api.SOURCETYPE_NSX_T, EndpointFunc: okSourceEndpoint,
		Properties: json.RawMessage(`{"endpoint":"https://127.0.0.1:1"}`),
	})
	require.NoError(t, err)
	tgt := oidcTestTarget(t, d, oidcTestProperties(t, func(p map[string]any) {
		delete(p, "tls_client_key")
		delete(p, "tls_client_cert")
	}))
	const k = `"` + keepSecret + `"`
	for _, tc := range []struct {
		kind string
		name string
		prop string
	}{
		{"sources", "empty", `"Password":` + k},
		{"sources", "vc", `"password":null`},
		{"sources", "vc", `"password":42`},
		{"sources", "vc", `"password":"a","PASSWORD":"b"`},
		{"sources", "vc", `"password":` + k + `,"password":"b"`},
		{"targets", "foo", `"TLS_CLIENT_KEY":` + k},
		{"targets", "foo", `"oidc_tokens":{"IDToken":` + k + `}`},
		{"targets", "foo", `"oidc_tokens":{"idtoken":` + k + `,"refresh_token":"real"}`},
		{"targets", "foo", `"oidc_tokens":{"IDToken":` + k + `,"extra":true}`},
		{"targets", "foo", `"oidc_tokens":{"access_token":` + k + `}`},
		{"targets", "foo", `"oidc_tokens":{"IDToken":` + k + `,"idtoken":"real"}`},
		{"targets", "foo", `"oidc_tokens":""`},
		{"targets", "foo", `"oidc_tokens":[]`},
		{"targets", "foo", `"oidc_tokens":{"IDToken":1}`},
		{"targets", "foo", `"tls_client_key":{}`},
		{"targets", "foo", `"tls_client_key":"a","TLS_CLIENT_KEY":"b"`},
		{"targets", "foo", `"oidc_tokens":null,"OIDC_TOKENS":{}`},
		{"targets", "foo", `"tls_client_cert":"a","TLS_CLIENT_CERT":"b"`},
		{"targets", "foo", `"ENDPOINT":"different"`},
		{"targets", "foo", `"capacity_check":null`},
	} {
		for _, method := range []string{"POST", "PUT"} {
			name, path := "new", tc.kind
			if method == "PUT" {
				name, path = tc.name, path+"/"+tc.name
			}

			body := fmt.Sprintf(`{"name":%q,"source_type":"vmware","target_type":"incus","properties":{"endpoint":"http://127.0.0.1:1","connection_timeout":"1m","username":"admin",%s}}`, name, tc.prop)
			secretRequest(t, d, method, path, body, "", http.StatusBadRequest)
		}
	}

	before, err := d.target.GetByName(t.Context(), "foo")
	require.NoError(t, err)
	require.Equal(t, tgt.Properties, before.Properties)
	oidcTestUpdate(t, d, func(p map[string]any) { p["oidc_tokens"] = json.RawMessage(testTokens) })
	body := `{"name":"foo","properties":{"endpoint":"https://incus.example.test:8443","connection_timeout":"1m","oidc_tokens":{"IDToken":` + k + `,"access_token":"mixed"}}}`
	secretRequest(t, d, "PUT", "targets/foo", body, "", http.StatusBadRequest)
	require.Empty(t, seen.sources)
	require.Empty(t, seen.targets)
	rows, err := d.source.GetAll(t.Context())
	require.NoError(t, err)
	require.Len(t, rows, 2)
	for _, before := range []migration.Source{src, empty} {
		after, err := d.source.GetByName(t.Context(), before.Name)
		require.NoError(t, err)
		require.Equal(t, before.Properties, after.Properties)
	}

	targets, err := d.target.GetAll(t.Context())
	require.NoError(t, err)
	require.Len(t, targets, 1)
	require.Equal(t, "id-private", gjson.GetBytes(targets[0].Properties, "oidc_tokens.IDToken").String())
}

func TestPublicCredentialETag(t *testing.T) {
	d := daemonSetup(t)
	recordCredentialClients(t)
	createInventorySource(t, d, "vc")
	oidcTestTarget(t, d, oidcTestProperties(t, nil))
	key := [32]byte{1}
	seed := publicSeedWithKey(key, "source", "digest")
	require.NotEqual(t, seed, publicSeedWithKey([32]byte{2}, "source", "digest"))
	require.NotEqual(t, seed, publicSeedWithKey(key, "target", "digest"))

	for _, tc := range []struct {
		kind string
		path string
		from string
		to   string
	}{
		{"source", "sources/vc", "admin", "reader"},
		{"source", "sources/vc", "secret", "rotated"},
		{"target", "targets/foo", "client-cert", "other-cert"},
		{"target", "targets/foo", "client-key", "rotated"},
	} {
		obj, tag := secretRequest(t, d, "GET", tc.path, "", "", http.StatusOK)
		secretRequest(t, d, "PUT", tc.path, obj.Raw, tag, http.StatusCreated)
		obj, tag = secretRequest(t, d, "GET", tc.path, "", "", http.StatusOK)
		var stored any
		var raw json.RawMessage
		var query string
		if tc.kind == "source" {
			src, err := d.source.GetByName(t.Context(), "vc")
			require.NoError(t, err)
			stored, raw, query = src, src.Properties, "UPDATE sources SET properties = ? WHERE name = 'vc'"
		} else {
			tgt, err := d.target.GetByName(t.Context(), "foo")
			require.NoError(t, err)
			stored, raw, query = tgt, tgt.Properties, "UPDATE targets SET properties = ? WHERE name = 'foo'"
		}

		privateHash, err := util.EtagHash(stored)
		require.NoError(t, err)
		expected, err := util.EtagHash(publicSeedWithKey(publicETagKey, tc.kind, privateHash))
		require.NoError(t, err)
		require.Equal(t, `"`+expected+`"`, tag)
		require.NotContains(t, tag, privateHash)
		secretRequest(t, d, "PUT", tc.path, obj.Raw, privateHash, http.StatusPreconditionFailed)

		changed := strings.Replace(string(raw), tc.from, tc.to, 1)
		require.NotEqual(t, string(raw), changed)
		_, err = d.db.DB.ExecContext(t.Context(), query, []byte(changed))
		require.NoError(t, err)
		_, current := secretRequest(t, d, "GET", tc.path, "", "", http.StatusOK)
		require.NotEqual(t, tag, current)
		secretRequest(t, d, "PUT", tc.path, obj.Raw, tag, http.StatusPreconditionFailed)
	}
}

// TestCredentialRestoreUsesSelectedRecord keeps the distinct stored secrets of the selected record, next to decoy
// records that are created after it.
func TestCredentialRestoreUsesSelectedRecord(t *testing.T) {
	d := daemonSetup(t)
	recordCredentialClients(t)
	src := createInventorySource(t, d, "vc")
	_, err := d.db.DB.ExecContext(t.Context(), "UPDATE sources SET properties = ? WHERE name = 'vc'", []byte(strings.Replace(string(src.Properties), `"secret"`, `"vc-only-password"`, 1)))
	require.NoError(t, err)
	createInventorySource(t, d, "decoy")
	tokens := `{"access_token":"foo-only-access","refresh_token":"foo-only-refresh","IDToken":"foo-only-id","expiry":"2031-01-01T00:00:00Z"}`
	oidcTestTarget(t, d, oidcTestProperties(t, func(p map[string]any) {
		p["tls_client_key"] = "foo-only-key"
		p["oidc_tokens"] = json.RawMessage(tokens)
	}))
	endpointFunc, _, _ := oidcTestEndpoint()
	_, err = d.target.Create(t.Context(), migration.Target{Name: "decoy", TargetType: api.TARGETTYPE_INCUS, Properties: oidcTestProperties(t, func(p map[string]any) {
		p["oidc_tokens"] = json.RawMessage(testTokens)
	}), EndpointFunc: endpointFunc})
	require.NoError(t, err)

	for _, path := range []string{"sources/vc", "targets/foo"} {
		obj, tag := secretRequest(t, d, "GET", path, "", "", http.StatusOK)
		secretRequest(t, d, "PUT", path, obj.Raw, tag, http.StatusCreated)
	}

	for name, want := range map[string][]string{"vc": {"vc-only-password"}, "decoy": {`"secret"`}} {
		stored, err := d.source.GetByName(t.Context(), name)
		require.NoError(t, err)
		for _, value := range want {
			require.Contains(t, string(stored.Properties), value, name)
		}
	}

	for name, want := range map[string][]string{"foo": {"foo-only-key", "foo-only-access", "foo-only-refresh", "foo-only-id"}, "decoy": {"client-key", "access-private", "id-private"}} {
		stored, err := d.target.GetByName(t.Context(), name)
		require.NoError(t, err)
		for _, value := range want {
			require.Contains(t, string(stored.Properties), value, name)
		}
	}
}

func TestCredentialOnlyRaces(t *testing.T) {
	for _, kind := range []string{"source", "target", "callback"} {
		t.Run(kind, func(t *testing.T) {
			d := daemonSetup(t)
			entered, release := make(chan struct{}), make(chan struct{})
			basic := func() (api.ExternalConnectivityStatus, *x509.Certificate) {
				close(entered)
				<-release
				return api.EXTERNALCONNECTIVITYSTATUS_CANNOT_CONNECT, nil
			}

			useSource(t, func(_, _ func(context.Context) error) *source.SourceMock {
				return &source.SourceMock{DoBasicConnectivityCheckFunc: basic}
			})
			original := target.NewTarget
			t.Cleanup(func() { target.NewTarget = original })
			target.NewTarget = func(api.Target) (target.Target, error) {
				return &target.TargetMock{DoBasicConnectivityCheckFunc: basic}, nil
			}

			src := createInventorySource(t, d, "vc")
			tgt := oidcTestTarget(t, d, oidcTestProperties(t, func(p map[string]any) {
				delete(p, "tls_client_key")
				delete(p, "tls_client_cert")
				p["oidc_tokens"] = json.RawMessage(testTokens)
			}))
			ctx := t.Context()
			var done chan answer
			if kind == "callback" {
				binding, err := newOIDCLoginBinding(tgt, nil)
				require.NoError(t, err)
				done = make(chan answer, 1)
				go func() {
					tokens := &oidc.Tokens[*oidc.IDTokenClaims]{IDToken: "stale"}
					err := completeOIDCTargetLogin(ctx, d, "foo", binding, api.EXTERNALCONNECTIVITYSTATUS_OK, tokens, func(api.Target) (migration.TargetEndpoint, error) {
						return &target.TargetMock{DoBasicConnectivityCheckFunc: basic}, nil
					})
					done <- answer{err: err}
				}()
			} else {
				client, base := startTestDaemon(t, d, []APIEndpoint{sourceCmd, targetCmd}, nil)
				path := "targets/foo"
				if kind == "source" {
					path = "sources/vc"
				}

				obj, _ := secretRequest(t, d, "GET", path, "", "", http.StatusOK)
				done = putAsync(client, base+"/1.0/"+path, obj.Raw)
			}

			waitEntered(t, entered, release)
			if kind == "source" {
				src.Properties = json.RawMessage(strings.Replace(string(src.Properties), "secret", "newer", 1))
				require.NoError(t, d.source.Update(ctx, src.Name, &src, nil))
			} else {
				tgt.Properties = json.RawMessage(strings.Replace(string(tgt.Properties), "id-private", "newer", 1))
				require.NoError(t, d.target.Update(ctx, tgt.Name, tgt))
			}

			close(release)
			a := waitAnswer(t, done)
			if kind != "callback" {
				require.Equal(t, http.StatusPreconditionFailed, a.code, a.body)
			}

			if kind == "source" {
				row, err := d.source.GetByName(ctx, src.Name)
				require.NoError(t, err)
				require.Equal(t, "newer", putProperties(t, row.Properties).Password)
			} else {
				row, err := d.target.GetByName(ctx, tgt.Name)
				require.NoError(t, err)
				require.Equal(t, "newer", gjson.GetBytes(row.Properties, "oidc_tokens.IDToken").String())
			}
		})
	}
}

func TestCredentialProjectionIsolation(t *testing.T) {
	f := newWatchdogFixture(t)
	d := f.d
	src, err := d.source.GetByName(t.Context(), "src")
	require.NoError(t, err)
	tgt := oidcTestTarget(t, d, oidcTestProperties(t, func(p map[string]any) {
		p["oidc_tokens"] = json.RawMessage(testTokens)
	}))
	beforeSrc, beforeTgt := string(src.Properties), string(tgt.Properties)
	for range 2 {
		s, err := publicSource(*src)
		require.NoError(t, err)
		require.Equal(t, keepSecret, gjson.Get(secretJSON(t, s), "properties.password").String())
		obj, err := publicTarget(*tgt)
		require.NoError(t, err)
		require.NotContains(t, secretJSON(t, obj), "-private")
		s.Properties[0], obj.Properties[0] = '!', '!'
		require.Equal(t, beforeSrc, string(src.ToAPI().Properties))
		require.Equal(t, beforeTgt, string(tgt.ToAPI().Properties))
	}

	close(d.migrationCh)
	f.pendingFinal(t, true)
	code, cmd := f.postCommand(t, f.vm2)
	require.Equal(t, http.StatusOK, code)
	require.Equal(t, "p", gjson.GetBytes(cmd.Source, "properties.password").String())

	logs := captureLog(t)
	for _, bad := range []string{`{"password":"broken-private"`, `{"password":{},"tls_client_key":42}`, "null"} {
		src.Properties = json.RawMessage(bad)
		tgt.Properties = json.RawMessage(bad)
		_, err = publicSource(*src)
		require.Error(t, err)
		_, err = publicTarget(*tgt)
		require.Error(t, err)
		s := sourceForEvent(*src)
		obj := targetForEvent(*tgt)
		require.Equal(t, src.Name, s.Name)
		require.Equal(t, src.SourceType, s.SourceType)
		require.JSONEq(t, "{}", string(s.Properties))
		require.Equal(t, tgt.Name, obj.Name)
		require.Equal(t, tgt.TargetType, obj.TargetType)
		require.JSONEq(t, "{}", string(obj.Properties))
	}

	require.Contains(t, logs.String(), "Failed to redact source")
	require.Contains(t, logs.String(), "Failed to redact target")
	require.NotContains(t, logs.String(), "broken-private")
	for _, query := range []string{"UPDATE sources SET properties = ?", "UPDATE targets SET properties = ?"} {
		_, err = d.db.DB.ExecContext(t.Context(), query, []byte(`{"broken-private":`))
		require.NoError(t, err)
	}

	for _, path := range []string{"sources/src", "sources?recursion=1", "targets/foo", "targets?recursion=1"} {
		secretRequest(t, d, "GET", path, "", "", http.StatusInternalServerError)
	}
}

// Follow only the local projection variables and the two deletion snapshots.
func TestPublicOutputInventory(t *testing.T) {
	want := map[string][]string{
		"sourcesGet":     {"publicSource(src)"},
		"sourceGet":      {"publicSource(src)"},
		"targetsGet":     {"publicTarget(tgt)"},
		"targetGet":      {"publicTarget(*tgt)"},
		"sourcesPost":    {"NewSourceEvent event.SourceCreated sourceForEvent(src)"},
		"sourcePut":      {"NewSourceEvent event.SourceModified sourceForEvent(*src)"},
		"sourceSyncPost": {"NewSourceEvent event.SourceSynced sourceForEvent(*src)"},
		"sourceDelete":   {"NewSourceEvent event.SourceRemoved sourceForEvent(*src)"},
		"targetsPost":    {"NewTargetEvent event.TargetCreated targetForEvent(tgt)"},
		"targetPut":      {"NewTargetEvent event.TargetModified targetForEvent(*tgt)"},
		"targetDelete":   {"NewTargetEvent event.TargetRemoved targetForEvent(*t)"},
	}

	got := map[string][]string{}
	entries, err := os.ReadDir(".")
	require.NoError(t, err)
	for _, entry := range entries {
		path := entry.Name()
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			continue
		}

		file, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
		require.NoError(t, err)
		for _, decl := range file.Decls {
			fn := ""
			f, ok := decl.(*ast.FuncDecl)
			if ok {
				fn = f.Name.Name
			}

			values := map[string]string{}
			value := func(expr ast.Expr) string {
				name := types.ExprString(expr)
				if name == "apiSrc" || name == "apiTarget" || name == "result" {
					return values[name]
				}

				return name
			}

			for n := range ast.Preorder(decl) {
				switch node := n.(type) {
				case *ast.AssignStmt:
					switch fn {
					case "sourcesGet", "sourceGet", "targetsGet", "targetGet", "sourceDelete", "targetDelete":
					default:
						continue
					}

					lhs := types.ExprString(node.Lhs[0])
					if lhs == "apiSrc" || lhs == "apiTarget" || lhs == "result" {
						rhs := node.Rhs[0]
						values[lhs] = types.ExprString(rhs)
						call, ok := rhs.(*ast.CallExpr)
						if ok && isCall(call, "", "append") {
							require.Len(t, call.Args, 2)
							values[lhs] = value(call.Args[1])
						}
					}
				case *ast.CallExpr:
					callee := types.ExprString(node.Fun)
					parts := strings.Split(callee, ".")
					name := parts[len(parts)-1]
					switch name {
					case "NewSourceEvent", "NewTargetEvent":
						require.Len(t, node.Args, 4)
						got[fn] = append(got[fn], name+" "+types.ExprString(node.Args[0])+" "+value(node.Args[2]))
					case "SyncResponseETag":
						if fn == "sourceGet" || fn == "targetGet" {
							got[fn] = append(got[fn], value(node.Args[1]))
						}

					case "SyncResponse":
						if fn == "sourcesGet" || fn == "targetsGet" {
							item := value(node.Args[1])
							if !strings.HasPrefix(item, "fmt.Sprintf(") {
								got[fn] = append(got[fn], item)
							}
						}
					}
				}
			}
		}
	}

	require.Equal(t, want, got)
}
