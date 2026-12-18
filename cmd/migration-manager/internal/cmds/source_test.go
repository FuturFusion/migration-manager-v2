package cmds

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi/simulator"

	"github.com/FuturFusion/migration-manager/cmd/migration-manager/internal/config"
	internalapi "github.com/FuturFusion/migration-manager/internal/api"
	"github.com/FuturFusion/migration-manager/internal/testcert"
	"github.com/FuturFusion/migration-manager/internal/testing/queue"
	"github.com/FuturFusion/migration-manager/shared/api"
)

var vCenterSimulator *simulator.Server

func TestMain(m *testing.M) {
	var model *simulator.Model
	var err error

	model, err = setupVCSimulator()
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to start vCenter Simulator: %v", err)
	}

	vCenterSimulator = model.Service.NewServer()
	defer func() {
		_ = vCenterSimulator.Config.Shutdown(context.Background())
		model.Remove()
	}()

	os.Exit(m.Run())
}

const (
	vcUser     = "user"
	vcPassword = "pass"
)

func setupVCSimulator() (*simulator.Model, error) {
	model := simulator.VPX()

	err := model.Create()
	if err != nil {
		return nil, err
	}

	model.Service.RegisterEndpoints = true
	model.Service.Listen = &url.URL{
		Host: "127.0.0.1:0",
		User: url.UserPassword(vcUser, vcPassword),
	}

	model.Service.TLS = new(tls.Config)
	tlsCertificate, err := tls.X509KeyPair(testcert.LocalhostCert, testcert.LocalhostKey)
	if err != nil {
		return nil, err
	}

	model.Service.TLS.Certificates = []tls.Certificate{tlsCertificate}
	model.Service.ServeMux = http.DefaultServeMux

	return model, nil
}

func TestCommand(_ *testing.T) {
	_ = (&CmdSource{}).Command()
}

func TestSourceAdd(t *testing.T) {
	tests := []struct {
		name                                string
		args                                []string
		trustedServerCertificateFingerprint string
		username                            string
		password                            string
		importLimit                         int
		connectionTimeout                   string
		importTimeout                       string
		datacenterPaths                     string
		migrationManagerdHTTPStatus         int
		migrationManagerdResponse           string

		assertErr require.ErrorAssertionFunc
	}{
		{
			name: "error - no args", // handled by root command, show usage

			assertErr: require.Error,
		},
		{
			name: "error - too few args",
			args: []string{"1"},

			assertErr: require.Error,
		},
		{
			name: "error - too many args",
			args: []string{"1", "2", "3", "4"},

			assertErr: require.Error,
		},
		{
			name:                                "success - without type, connection test with trustedServerCertificateFingerprint",
			args:                                []string{"newTargetWithoutTypeTrustedServerCertificateFingerprintConnectionTest", vCenterSimulator.URL.String()},
			trustedServerCertificateFingerprint: testcert.LocalhostCertFingerprint,
			username:                            vcUser,
			password:                            vcPassword,
			importLimit:                         10,
			connectionTimeout:                   "10s",
			importTimeout:                       "10s",
			datacenterPaths:                     "",
			migrationManagerdHTTPStatus:         http.StatusOK,
			migrationManagerdResponse:           `{"Metadata": {"ConnectivityStatus": "OK"}}`,

			assertErr: require.NoError,
		},
		{
			name:                        "success - with type",
			args:                        []string{"vmware", "newTarget", vCenterSimulator.URL.String()},
			username:                    vcUser,
			password:                    vcPassword,
			connectionTimeout:           "10s",
			importTimeout:               "10s",
			datacenterPaths:             "",
			migrationManagerdHTTPStatus: http.StatusOK,
			migrationManagerdResponse:   `{"Metadata": {"ConnectivityStatus": "OK"}}`,

			assertErr: require.NoError,
		},
		{
			name: "error - with invalid type",
			args: []string{"invalid", "newTarget", vCenterSimulator.URL.String()},

			assertErr: require.Error,
		},
		{
			name:                        "error - create source error",
			args:                        []string{"vmware", "newTarget", vCenterSimulator.URL.String()},
			username:                    vcUser,
			password:                    vcPassword,
			migrationManagerdHTTPStatus: http.StatusInternalServerError,
			migrationManagerdResponse:   `{`, // invalid JSON

			assertErr: require.Error,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			strIndex := 0
			strArgs := []string{tc.username, tc.connectionTimeout, tc.importTimeout, tc.datacenterPaths}
			asker := &AskerMock{
				AskStringFunc: func(question string, defaultAnswer string, validate func(string) error) (string, error) {
					out := strArgs[strIndex]
					strIndex++
					return out, nil
				},
				AskPasswordOnceFunc: func(question string) (string, error) {
					return tc.password, nil
				},
				AskIntFunc: func(question string, minValue, maxValue int64, defaultAnswer string, validator func(int64) error) (int64, error) {
					return int64(tc.importLimit), nil
				},
			}

			migrationManagerd := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.migrationManagerdHTTPStatus)
				_, _ = w.Write([]byte(tc.migrationManagerdResponse))
			}))
			defer migrationManagerd.Close()

			serverCert, _ := x509.ParseCertificate(migrationManagerd.TLS.Certificates[0].Certificate[0])
			add := cmdSourceAdd{
				global: &CmdGlobal{
					Asker: asker,
					config: &config.Config{
						DefaultRemote: "default",
						Remotes: map[string]config.Remote{
							"default": {
								Addr:       migrationManagerd.URL,
								AuthType:   config.AuthTypeTLS,
								ServerCert: api.Certificate{Certificate: serverCert},
							},
						},
					},
				},
				flagTrustedServerCertificateFingerprint: tc.trustedServerCertificateFingerprint,
			}

			cmd := &cobra.Command{}
			cmd.SetOut(io.Discard)

			err := add.Run(cmd, tc.args)
			tc.assertErr(t, err)
		})
	}
}

type sourceRequest struct {
	method  string
	path    string
	body    []byte
	readErr error
}

func runSourceCommand(t *testing.T, args []string, asker Asker, existingSource string) (*cobra.Command, []sourceRequest, error) {
	t.Helper()

	var mu sync.Mutex
	var requests []sourceRequest
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		mu.Lock()
		requests = append(requests, sourceRequest{method: r.Method, path: r.URL.Path, body: body, readErr: err})
		mu.Unlock()

		if r.Method == http.MethodGet {
			_, _ = w.Write([]byte(existingSource))
			return
		}

		_, _ = w.Write([]byte(`{"Metadata": {"ConnectivityStatus": "OK"}}`))
	}))
	defer server.Close()

	serverCert, err := x509.ParseCertificate(server.TLS.Certificates[0].Certificate[0])
	require.NoError(t, err)

	global := &CmdGlobal{
		Asker: asker,
		config: &config.Config{
			DefaultRemote: "default",
			Remotes: map[string]config.Remote{
				"default": {
					Addr:       server.URL,
					AuthType:   config.AuthTypeTLS,
					ServerCert: api.Certificate{Certificate: serverCert},
				},
			},
		},
	}

	cmd := (&CmdSource{Global: global}).Command()
	cmd.SetOut(io.Discard)
	cmd.SetErr(io.Discard)
	cmd.SetArgs(args)
	err = cmd.Execute()

	mu.Lock()
	defer mu.Unlock()

	for _, req := range requests {
		require.NoError(t, req.readErr)
	}

	return cmd, requests, err
}

type hostSessionLimitCase struct {
	name     string
	kind     api.SourceType
	stored   int
	flag     string
	want     int // Zero means the key must be absent.
	wantErr  string
	parseErr bool
}

func TestSourceHostSessionLimit(t *testing.T) {
	const vmwareOnly = "--host-session-limit is only valid for VMware sources"
	belowMinimum := fmt.Sprintf("--host-session-limit must be -1 (no limit), 0 (default of %d) or a positive integer", api.DefaultHostSessionLimit)

	refusals := []hostSessionLimitCase{
		{name: "below_minimum", kind: api.SOURCETYPE_VMWARE, flag: "-2", wantErr: belowMinimum},
		{name: "fractional", kind: api.SOURCETYPE_VMWARE, flag: "1.5", parseErr: true},
		{name: "nsxt_zero", kind: api.SOURCETYPE_NSX_T, flag: "0", wantErr: vmwareOnly},
		{name: "nsxt_unlimited", kind: api.SOURCETYPE_NSX_T, flag: "-1", wantErr: vmwareOnly},
		{name: "nsxt_positive", kind: api.SOURCETYPE_NSX_T, flag: "7", wantErr: vmwareOnly},
		{name: "vrops_zero", kind: api.SOURCETYPE_VROPS, flag: "0", wantErr: vmwareOnly},
		{name: "vrops_unlimited", kind: api.SOURCETYPE_VROPS, flag: "-1", wantErr: vmwareOnly},
		{name: "vrops_positive", kind: api.SOURCETYPE_VROPS, flag: "7", wantErr: vmwareOnly},
	}

	t.Run("add", func(t *testing.T) {
		cases := []hostSessionLimitCase{
			{name: "omitted", kind: api.SOURCETYPE_VMWARE},
			{name: "zero", kind: api.SOURCETYPE_VMWARE, flag: "0"},
			{name: "unlimited", kind: api.SOURCETYPE_VMWARE, flag: "-1", want: -1},
			{name: "positive", kind: api.SOURCETYPE_VMWARE, flag: "7", want: 7},
		}

		for _, tc := range append(cases, refusals...) {
			t.Run(tc.name, func(t *testing.T) {
				runHostSessionLimitCase(t, "add", tc, "host-session-limit", "host_session_limit")
			})
		}
	})

	t.Run("update", func(t *testing.T) {
		cases := []hostSessionLimitCase{
			{name: "keep_unlimited", kind: api.SOURCETYPE_VMWARE, stored: -1, want: -1},
			{name: "keep_positive", kind: api.SOURCETYPE_VMWARE, stored: 7, want: 7},
			{name: "reset_unlimited", kind: api.SOURCETYPE_VMWARE, stored: -1, flag: "0"},
			{name: "reset_positive", kind: api.SOURCETYPE_VMWARE, stored: 7, flag: "0"},
			{name: "set_unlimited", kind: api.SOURCETYPE_VMWARE, stored: 7, flag: "-1", want: -1},
			{name: "set_positive", kind: api.SOURCETYPE_VMWARE, stored: -1, flag: "7", want: 7},
		}

		for _, tc := range append(cases, refusals...) {
			t.Run(tc.name, func(t *testing.T) {
				runHostSessionLimitCase(t, "update", tc, "host-session-limit", "host_session_limit")
			})
		}
	})
}

// runHostSessionLimitCase runs one case of an integer host cap flag (flagName) that is stored in the source property
// key.
func runHostSessionLimitCase(t *testing.T, command string, tc hostSessionLimitCase, flagName string, key string) {
	t.Helper()

	endpoint := vCenterSimulator.URL.String()
	args := []string{command, string(tc.kind), "vc", endpoint}
	answers := []string{vcUser, "10m", "10s", "dc01"}
	wantPath := "/sources"
	wantMethod := http.MethodPost
	if command == "update" {
		args = []string{command, "vc"}
		answers = []string{"vc", endpoint, "10m", "10s", "dc01", testcert.LocalhostCertFingerprint}
		wantPath += "/vc"
		wantMethod = http.MethodPut
	}

	if tc.flag != "" {
		args = append(args, "--"+flagName+"="+tc.flag)
	}

	asker := &AskerMock{
		AskStringFunc: func(string, string, func(string) error) (string, error) {
			if len(answers) == 0 {
				return "", fmt.Errorf("unexpected source prompt")
			}

			answer := answers[0]
			answers = answers[1:]
			return answer, nil
		},
		AskPasswordOnceFunc: func(string) (string, error) {
			return vcPassword, nil
		},
		AskIntFunc: func(string, int64, int64, string, func(int64) error) (int64, error) {
			return 10, nil
		},
		AskBoolFunc: func(string, string) (bool, error) {
			return false, nil
		},
	}

	existingSource := fmt.Sprintf(`{
  "status_code": 200,
  "status": "Success",
  "metadata": {
    "name": "vc",
    "source_type": %q,
    "properties": {
      "endpoint": %q,
      "username": %q,
      "password": %q,
      "trusted_server_certificate_fingerprint": %q,
      %q: %d
    }
  }
}`, tc.kind, endpoint, vcUser, vcPassword, testcert.LocalhostCertFingerprint, key, tc.stored)

	cmd, requests, err := runSourceCommand(t, args, asker, existingSource)
	for _, req := range requests {
		require.True(t, strings.HasSuffix(req.path, wantPath), "unexpected path %q", req.path)
	}

	if tc.parseErr {
		require.Empty(t, requests)
		require.ErrorContains(t, err, flagName)
		require.ErrorContains(t, err, tc.flag)

		sub, _, findErr := cmd.Find([]string{command})
		require.NoError(t, findErr)
		flag := sub.Flag(flagName)
		require.NotNil(t, flag)
		require.Equal(t, "int", flag.Value.Type())
		return
	}

	if command == "update" {
		require.NotEmpty(t, requests)
		require.Equal(t, http.MethodGet, requests[0].method)
		requests = requests[1:]
	}

	if tc.wantErr != "" {
		require.Empty(t, requests)
		require.EqualError(t, err, tc.wantErr)
		return
	}

	require.NoError(t, err)
	require.Len(t, requests, 1)
	require.Equal(t, wantMethod, requests[0].method)

	var payload struct {
		Properties map[string]json.RawMessage `json:"properties"`
	}

	require.NoError(t, json.Unmarshal(requests[0].body, &payload))
	require.NotNil(t, payload.Properties)
	if tc.want == 0 {
		require.NotContains(t, payload.Properties, key)
		return
	}

	require.Contains(t, payload.Properties, key)
	var got int
	require.NoError(t, json.Unmarshal(payload.Properties[key], &got))
	require.Equal(t, tc.want, got)
}

func TestSourceHostNFCMemoryLimit(t *testing.T) {
	const vmwareOnly = "--host-nfc-memory-limit-mib is only valid for VMware sources"
	outOfRange := fmt.Sprintf("--host-nfc-memory-limit-mib must be -1 (no budget), 0 (default of %d) or between 1 and %d", api.DefaultHostNFCMemoryLimitMiB, api.MaxHostNFCMemoryLimitMiB)

	refusals := []hostSessionLimitCase{
		{name: "below_minimum", kind: api.SOURCETYPE_VMWARE, flag: "-2", wantErr: outOfRange},
		{name: "above_maximum", kind: api.SOURCETYPE_VMWARE, flag: "4097", wantErr: outOfRange},
		{name: "fractional", kind: api.SOURCETYPE_VMWARE, flag: "1.5", parseErr: true},
		{name: "nsxt_positive", kind: api.SOURCETYPE_NSX_T, flag: "96", wantErr: vmwareOnly},
		{name: "vrops_unlimited", kind: api.SOURCETYPE_VROPS, flag: "-1", wantErr: vmwareOnly},
	}

	t.Run("add", func(t *testing.T) {
		cases := []hostSessionLimitCase{
			{name: "omitted", kind: api.SOURCETYPE_VMWARE},
			{name: "zero", kind: api.SOURCETYPE_VMWARE, flag: "0"},
			{name: "no_budget", kind: api.SOURCETYPE_VMWARE, flag: "-1", want: -1},
			{name: "esxi8", kind: api.SOURCETYPE_VMWARE, flag: "96", want: 96},
			{name: "maximum", kind: api.SOURCETYPE_VMWARE, flag: "4096", want: 4096},
		}

		for _, tc := range append(cases, refusals...) {
			t.Run(tc.name, func(t *testing.T) {
				runHostSessionLimitCase(t, "add", tc, "host-nfc-memory-limit-mib", "host_nfc_memory_limit_mib")
			})
		}
	})

	t.Run("update", func(t *testing.T) {
		cases := []hostSessionLimitCase{
			{name: "keep_no_budget", kind: api.SOURCETYPE_VMWARE, stored: -1, want: -1},
			{name: "keep_positive", kind: api.SOURCETYPE_VMWARE, stored: 96, want: 96},
			{name: "reset_positive", kind: api.SOURCETYPE_VMWARE, stored: 96, flag: "0"},
			{name: "set_no_budget", kind: api.SOURCETYPE_VMWARE, stored: 96, flag: "-1", want: -1},
			{name: "set_positive", kind: api.SOURCETYPE_VMWARE, stored: -1, flag: "48", want: 48},
		}

		for _, tc := range append(cases, refusals...) {
			t.Run(tc.name, func(t *testing.T) {
				runHostSessionLimitCase(t, "update", tc, "host-nfc-memory-limit-mib", "host_nfc_memory_limit_mib")
			})
		}
	})
}

func TestSourceList(t *testing.T) {
	const listMultipleEntries = `{
  "status_code": 200,
  "status": "Success",
  "metadata": [
    {
      "name": "source 2",
      "database_id": 2,
      "source_type": "vmware",
      "properties": {
				"connectivity_status": "Unknown",
        "endpoint": "https://127.0.0.2:8989/",
        "username": "user2",
        "password": "pass2",
        "trusted_server_certificate_fingerprint": ""
      }
    },
    {
      "name": "source 3",
      "database_id": 3,
      "source_type": "vmware",
      "properties": {
				"connectivity_status": "Unknown",
        "endpoint": "https://127.0.0.3:8989/",
        "username": "user3",
        "password": "pass3",
        "trusted_server_certificate_fingerprint": "ab601914436e58babb17b9166155caf97bd7e5f8deb9b659bcdb66c58b49f323"
      }
    }
  ]
}`

	tests := []struct {
		name                        string
		migrationManagerdHTTPStatus int
		migrationManagerdResponse   string

		assertErr             require.ErrorAssertionFunc
		wantOutputContains    []string
		wantOutputNotContains []string
	}{
		{
			name:                        "success - list as table multiple entries",
			migrationManagerdHTTPStatus: http.StatusOK,
			migrationManagerdResponse:   listMultipleEntries,

			assertErr: require.NoError,
			wantOutputContains: []string{
				`source 2,vmware,https://127.0.0.2:8989/,Unknown,false,user2,`,
				`source 3,vmware,https://127.0.0.3:8989/,Unknown,false,user3,ab601914436e58babb17b9166155caf97bd7e5f8deb9b659bcdb66c58b49f323`,
			},
			wantOutputNotContains: []string{
				`source 1`, // source1 is not vmware and therefore ignored
			},
		},
		{
			name:                        "error - invalid API response",
			migrationManagerdHTTPStatus: http.StatusOK,
			migrationManagerdResponse:   `{`, // invalid response

			assertErr: require.Error,
		},
		{
			name:                        "error - invalid JSON value for metadata",
			migrationManagerdHTTPStatus: http.StatusOK,
			migrationManagerdResponse: `{
  "status_code": 200,
  "status": "Success",
  "metadata": ""
}`, // metadata is not a list

			assertErr: require.Error,
		},
		{
			name:                        "error - invalid source type",
			migrationManagerdHTTPStatus: http.StatusOK,
			migrationManagerdResponse: `{
  "status_code": 200,
  "status": "Success",
  "metadata": [
    {
      "name": "source 1",
      "database_id": 1,
      "source_type": ""
    }
  ]
}`, // invalid type

			assertErr: require.Error,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			migrationManagerd := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.migrationManagerdHTTPStatus)
				_, _ = w.Write([]byte(tc.migrationManagerdResponse))
			}))
			defer migrationManagerd.Close()

			serverCert, _ := x509.ParseCertificate(migrationManagerd.TLS.Certificates[0].Certificate[0])
			list := cmdSourceList{
				global: &CmdGlobal{
					config: &config.Config{
						DefaultRemote: "default",
						Remotes: map[string]config.Remote{
							"default": {
								Addr:       migrationManagerd.URL,
								AuthType:   config.AuthTypeTLS,
								ServerCert: api.Certificate{Certificate: serverCert},
							},
						},
					},
				},
				flagFormat: `csv`,
			}

			buf := bytes.Buffer{}

			cmd := &cobra.Command{}
			cmd.SetOut(&buf)

			err := list.Run(cmd, nil)
			tc.assertErr(t, err)

			if testing.Verbose() {
				t.Logf("\n%s", buf.String())
			}

			for _, want := range tc.wantOutputContains {
				require.Contains(t, buf.String(), want)
			}

			for _, want := range tc.wantOutputNotContains {
				require.NotContains(t, buf.String(), want)
			}
		})
	}
}

func TestSourceRemove(t *testing.T) {
	tests := []struct {
		name                        string
		args                        []string
		migrationManagerdHTTPStatus int
		migrationManagerdResponse   string

		assertErr require.ErrorAssertionFunc
	}{
		{
			name:                        "success",
			migrationManagerdHTTPStatus: http.StatusOK,
			migrationManagerdResponse: `{
  "status_code": 200,
  "status": "Success"
}`,
			args: []string{"source 1"},

			assertErr: require.NoError,
		},
		{
			name:                        "error - no name argument",
			migrationManagerdHTTPStatus: http.StatusOK,
			migrationManagerdResponse: `{
  "status_code": 200,
  "status": "Success"
}`,

			assertErr: require.Error, // handled by root command, show usage
		},
		{
			name:                        "error - too many arguments",
			migrationManagerdHTTPStatus: http.StatusOK,
			migrationManagerdResponse: `{
  "status_code": 200,
  "status": "Success"
}`,
			args: []string{"arg1", "arg2"},

			assertErr: require.Error,
		},
		{
			name:                        "error - invalid API response",
			migrationManagerdHTTPStatus: http.StatusOK,
			migrationManagerdResponse:   `{`, // invalid JSON
			args:                        []string{"source 1"},

			assertErr: require.Error,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			migrationManagerd := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.migrationManagerdHTTPStatus)
				_, _ = w.Write([]byte(tc.migrationManagerdResponse))
			}))
			defer migrationManagerd.Close()

			serverCert, _ := x509.ParseCertificate(migrationManagerd.TLS.Certificates[0].Certificate[0])
			remove := cmdSourceRemove{
				global: &CmdGlobal{
					config: &config.Config{
						DefaultRemote: "default",
						Remotes: map[string]config.Remote{
							"default": {
								Addr:       migrationManagerd.URL,
								AuthType:   config.AuthTypeTLS,
								ServerCert: api.Certificate{Certificate: serverCert},
							},
						},
					},
				},
			}

			buf := bytes.Buffer{}

			cmd := &cobra.Command{}
			cmd.SetOut(&buf)

			err := remove.Run(cmd, tc.args)
			tc.assertErr(t, err)

			if testing.Verbose() {
				t.Logf("\n%s", buf.String())
			}
		})
	}
}

type httpResponse struct {
	status int
	body   string
}

func TestSourceUpdate(t *testing.T) {
	const (
		existingSource = `{
  "status_code": 200,
  "status": "Success",
  "metadata": {
    "name": "source 1",
    "database_id": 1,
    "source_type": "vmware",
    "properties": {
      "endpoint": "https://old.endpoint/",
      "username": "old user",
      "password": "old pass",
      "trustedServerCertificateFingerprint": "ab601914436e58babb17b9166155caf97bd7e5f8deb9b659bcdb66c58b49f323"
    }
  }
}`
		successfulPutResponse = `{
  "status_code": 200,
  "status": "Success",
  "metadata": {"ConnectivityStatus": "OK"}
}`
	)

	tests := []struct {
		name                       string
		args                       []string
		askStringReturns           []queue.Item[string]
		askBoolReturns             []queue.Item[bool]
		migrationManagerdResponses []queue.Item[httpResponse]

		assertErr require.ErrorAssertionFunc
	}{
		{
			name: "error - no args", // handled by root command, show usage

			assertErr: require.Error,
		},
		{
			name: "error - too many args",
			args: []string{"1", "2"},

			assertErr: require.Error,
		},
		{
			name: "success - update auth",
			args: []string{"source 1"},
			askStringReturns: []queue.Item[string]{
				{Value: "new name"},
				{Value: vCenterSimulator.URL.String()},
				{Value: vcUser},
				{Value: vcPassword},
				{Value: strconv.Itoa(10)},
				{Value: "10s"},
				{Value: "11s"},
				{Value: "dc01"},
				{Value: testcert.LocalhostCertFingerprint},
			},
			askBoolReturns: []queue.Item[bool]{{Value: true}},
			migrationManagerdResponses: []queue.Item[httpResponse]{
				{Value: httpResponse{http.StatusOK, existingSource}},
				{Value: httpResponse{http.StatusOK, successfulPutResponse}},
			},

			assertErr: require.NoError,
		},
		{
			name: "success - skip auth",
			args: []string{"source 1"},
			askStringReturns: []queue.Item[string]{
				{Value: "new name"},
				{Value: vCenterSimulator.URL.String()},
				{Value: strconv.Itoa(10)},
				{Value: "10s"},
				{Value: "11s"},
				{Value: "dc01"},
				{Value: testcert.LocalhostCertFingerprint},
			},
			askBoolReturns: []queue.Item[bool]{{Value: false}},
			migrationManagerdResponses: []queue.Item[httpResponse]{
				{Value: httpResponse{http.StatusOK, existingSource}},
				{Value: httpResponse{http.StatusOK, successfulPutResponse}},
			},

			assertErr: require.NoError,
		},
		{
			name: "error - failed retrival of existing source",
			args: []string{"source 1"},
			migrationManagerdResponses: []queue.Item[httpResponse]{
				{Value: httpResponse{http.StatusOK, `{`}}, // invalid JSON
			},

			assertErr: require.Error,
		},
		{
			name: "error - invalid metadata type for existing source",
			args: []string{"source 1"},
			migrationManagerdResponses: []queue.Item[httpResponse]{
				{Value: httpResponse{
					http.StatusOK, `{
  "status_code": 200,
  "status": "Success",
  "metadata": false
}`, // metadata is not object
				}},
			},

			assertErr: require.Error,
		},
		{
			name: "error - source type is not vmware",
			args: []string{"source 1"},
			migrationManagerdResponses: []queue.Item[httpResponse]{
				{Value: httpResponse{
					http.StatusOK, `{
  "status_code": 200,
  "status": "Success",
  "metadata": {
    "name": "source 1",
    "database_id": 1,
    "properties": {
      "trustedServerCertificateFingerprint": "ab601914436e58babb17b9166155caf97bd7e5f8deb9b659bcdb66c58b49f323"
    }
  }
}`, // metadata.type is not 2 (vmware)
				}},
			},

			assertErr: require.Error,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			asker := &AskerMock{
				AskStringFunc: func(question string, defaultAnswer string, validate func(string) error) (string, error) {
					return queue.Pop(t, &tc.askStringReturns)
				},
				AskPasswordOnceFunc: func(question string) (string, error) {
					return queue.Pop(t, &tc.askStringReturns)
				},
				AskIntFunc: func(question string, minValue, maxValue int64, defaultAnswer string, validator func(int64) error) (int64, error) {
					ret, _ := queue.Pop(t, &tc.askStringReturns)
					return strconv.ParseInt(ret, 0, 64)
				},
				AskBoolFunc: func(question, defaultAnswer string) (bool, error) {
					return queue.Pop(t, &tc.askBoolReturns)
				},
			}

			migrationManagerd := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				ret, _ := queue.Pop(t, &tc.migrationManagerdResponses)
				w.WriteHeader(ret.status)
				_, _ = w.Write([]byte(ret.body))
			}))
			defer migrationManagerd.Close()

			serverCert, _ := x509.ParseCertificate(migrationManagerd.TLS.Certificates[0].Certificate[0])
			update := cmdSourceUpdate{
				global: &CmdGlobal{
					Asker: asker,
					config: &config.Config{
						DefaultRemote: "default",
						Remotes: map[string]config.Remote{
							"default": {
								Addr:       migrationManagerd.URL,
								AuthType:   config.AuthTypeTLS,
								ServerCert: api.Certificate{Certificate: serverCert},
							},
						},
					},
				},
			}

			buf := bytes.Buffer{}

			cmd := &cobra.Command{}
			cmd.SetOut(&buf)

			err := update.Run(cmd, tc.args)
			tc.assertErr(t, err)

			if testing.Verbose() {
				t.Logf("\n%s", buf.String())
			}

			// Ensure queues are completely drained.
			require.Empty(t, tc.askStringReturns)
			require.Empty(t, tc.migrationManagerdResponses)
		})
	}
}

func TestSourceUpdateTimeoutDefaults(t *testing.T) {
	const (
		connectionPrompt = "Connection timeout for the source"
		importPrompt     = "VM import timeout for the source"
	)

	shared := api.VMwareProperties{
		Endpoint:                            "https://vc.example",
		Username:                            vcUser,
		Password:                            vcPassword,
		ConnectivityStatus:                  api.EXTERNALCONNECTIVITYSTATUS_OK,
		TrustedServerCertificateFingerprint: testcert.LocalhostCertFingerprint,
		ImportLimit:                         17,
		SyncLimit:                           3,
		Datacenters:                         []string{"/DC1/...", "/DC2/..."},
		ConnectionTimeout:                   api.AsDuration(43 * time.Second),
		SyncTimeout:                         api.AsDuration(2*time.Minute + 17*time.Second),
	}

	vmware := shared
	vmware.DiskLibrary = api.DISKLIBRARY_OPENVDDK
	vmware.Transports = []string{"nbdssl"}
	vmware.HostSessionLimit = 7

	lab := vmware
	lab.ConnectionTimeout = api.AsDuration(10 * time.Minute)
	lab.SyncTimeout = api.AsDuration(10 * time.Second)

	cert, _ := pem.Decode(testcert.LocalhostCert)
	require.NotNil(t, cert)
	withCert := vmware
	withCert.ServerCertificate = cert.Bytes
	withCert.TrustedServerCACertificates = []string{string(testcert.LocalhostCert)}

	connectionOnly := vmware
	connectionOnly.ConnectionTimeout = api.AsDuration(71 * time.Second)
	importOnly := vmware
	importOnly.SyncTimeout = api.AsDuration(29 * time.Second)

	tests := []struct {
		name   string
		kind   api.SourceType
		stored api.VMwareProperties
		prompt string
		answer string
		want   api.VMwareProperties
	}{
		{name: "vmware_lab_enter", kind: api.SOURCETYPE_VMWARE, stored: lab, want: lab},
		{name: "vmware_custom_enter", kind: api.SOURCETYPE_VMWARE, stored: withCert, want: withCert},
		{name: "nsxt_enter", kind: api.SOURCETYPE_NSX_T, stored: shared, want: shared},
		{name: "connection_only", kind: api.SOURCETYPE_VMWARE, stored: vmware, prompt: connectionPrompt, answer: "71s", want: connectionOnly},
		{name: "import_only", kind: api.SOURCETYPE_VMWARE, stored: vmware, prompt: importPrompt, answer: "29s", want: importOnly},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var properties any = tc.stored
			if tc.kind == api.SOURCETYPE_NSX_T {
				properties = internalapi.NSXSourceProperties{VMwareProperties: tc.stored}
			}

			raw, err := json.Marshal(properties)
			require.NoError(t, err)
			existingSource := fmt.Sprintf(`{
  "status_code": 200,
  "status": "Success",
  "metadata": {"name": "vc", "source_type": %q, "properties": %s}
}`, tc.kind, raw)

			asker := &AskerMock{
				AskStringFunc: func(question, defaultAnswer string, _ func(string) error) (string, error) {
					if tc.prompt != "" && strings.HasPrefix(question, tc.prompt) {
						return tc.answer, nil
					}

					return defaultAnswer, nil
				},
				AskIntFunc: func(_ string, _, _ int64, defaultAnswer string, _ func(int64) error) (int64, error) {
					return strconv.ParseInt(defaultAnswer, 10, 64)
				},
				AskBoolFunc: func(_, defaultAnswer string) (bool, error) {
					require.Equal(t, "no", defaultAnswer)
					return false, nil
				},
				AskPasswordOnceFunc: func(string) (string, error) {
					return "", fmt.Errorf("unexpected password prompt")
				},
			}

			_, requests, err := runSourceCommand(t, []string{"update", "vc"}, asker, existingSource)
			require.NoError(t, err)
			require.Len(t, requests, 2)
			require.Equal(t, http.MethodGet, requests[0].method)
			require.Equal(t, http.MethodPut, requests[1].method)
			for _, req := range requests {
				require.Equal(t, "/1.0/sources/vc", req.path)
			}

			require.Len(t, asker.AskBoolCalls(), 1)
			require.Empty(t, asker.AskPasswordOnceCalls())
			requireTimeoutPrompt(t, asker, connectionPrompt, tc.stored.ConnectionTimeout.String())
			requireTimeoutPrompt(t, asker, importPrompt, tc.stored.SyncTimeout.String())

			if tc.kind == api.SOURCETYPE_NSX_T {
				// Ignore NSX-T inventory fields.
				var put api.SourcePut
				require.NoError(t, json.Unmarshal(requests[1].body, &put))
				require.Equal(t, "vc", put.Name)
				var got api.VMwareProperties
				require.NoError(t, json.Unmarshal(put.Properties, &got))
				require.Equal(t, tc.want, got)
				return
			}

			wantProperties, err := json.Marshal(tc.want)
			require.NoError(t, err)
			wantBody, err := json.Marshal(api.SourcePut{Name: "vc", Properties: wantProperties})
			require.NoError(t, err)
			require.JSONEq(t, string(wantBody), string(requests[1].body))
		})
	}
}

func requireTimeoutPrompt(t *testing.T, asker *AskerMock, prefix, want string) {
	t.Helper()

	count := 0
	for _, call := range asker.AskStringCalls() {
		if !strings.HasPrefix(call.Question, prefix) {
			continue
		}

		count++
		require.Contains(t, call.Question, "[default="+want+"]")
		require.Equalf(t, want, call.DefaultAnswer, "default for %s", prefix)
	}

	require.Equalf(t, 1, count, "number of prompts for %s", prefix)
}
