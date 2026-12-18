package source

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"

	incusTLS "github.com/lxc/incus/v7/shared/tls"
	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi/simulator"
	_ "github.com/vmware/govmomi/vapi/simulator"
	"github.com/vmware/govmomi/vim25/methods"
	"github.com/vmware/govmomi/vim25/soap"
	"github.com/vmware/govmomi/vim25/types"
)

type networkViewHook struct {
	soap.RoundTripper
	created   []types.ManagedObjectReference
	destroyed []types.ManagedObjectReference
	fail      error
	cancel    context.CancelFunc
}

func (h *networkViewHook) RoundTrip(ctx context.Context, req, res soap.HasFault) error {
	switch b := req.(type) {
	case *methods.CreateContainerViewBody:
		if slices.Equal(b.Req.Type, []string{"Network"}) {
			err := h.RoundTripper.RoundTrip(ctx, req, res)
			if err == nil {
				h.created = append(h.created, res.(*methods.CreateContainerViewBody).Res.Returnval)
			}

			return err
		}

	case *methods.RetrievePropertiesExBody:
		if h.fail != nil {
			for _, spec := range b.Req.SpecSet {
				for _, obj := range spec.ObjectSet {
					if slices.Contains(h.created, obj.Obj) {
						h.cancel()
						return h.fail
					}
				}
			}
		}
	case *methods.DestroyViewBody:
		if slices.Contains(h.created, b.Req.This) {
			err := h.RoundTripper.RoundTrip(ctx, req, res)
			if err == nil {
				h.destroyed = append(h.destroyed, b.Req.This)
			}

			return err
		}
	}

	return h.RoundTripper.RoundTrip(ctx, req, res)
}

type inventoryREST struct {
	http.Handler
	mu      sync.Mutex
	fail    string
	failed  bool
	logins  []string
	deletes []string
}

func (h *inventoryREST) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	path := r.URL.Path
	if !strings.HasPrefix(path, "/rest/") && !strings.HasPrefix(path, "/api/") {
		h.Handler.ServeHTTP(w, r)
		return
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.failed && h.fail != "" && strings.Contains(path, h.fail) {
		h.failed = true
		http.Error(w, "Inventory request failed", http.StatusBadRequest)
		return
	}

	if !strings.HasSuffix(path, "/session") {
		h.Handler.ServeHTTP(w, r)
		return
	}

	rec := httptest.NewRecorder()
	h.Handler.ServeHTTP(rec, r)
	if rec.Code >= 200 && rec.Code < 300 {
		switch r.Method {
		case http.MethodPost:
			var login struct{ Value string }
			err := json.Unmarshal(rec.Body.Bytes(), &login)
			if err != nil {
				_ = json.Unmarshal(rec.Body.Bytes(), &login.Value)
			}

			h.logins = append(h.logins, login.Value)
		case http.MethodDelete:
			h.deletes = append(h.deletes, r.Header.Get("vmware-api-session-id"))
		}
	}

	for k, v := range rec.Header() {
		w.Header()[k] = v
	}

	w.WriteHeader(rec.Code)
	_, _ = w.Write(rec.Body.Bytes())
}

func connectedInventorySource(t *testing.T, fail string) (*InternalVMwareSource, *inventoryREST) {
	t.Helper()
	model := simulator.VPX()
	require.NoError(t, model.Create())
	t.Cleanup(model.Remove)
	prepareInventoryVMs(t, model)
	model.Service.RegisterEndpoints = true
	model.Service.Listen = &url.URL{Host: "127.0.0.1:0", User: url.UserPassword("user", "pass")}
	server := model.Service.NewServer()
	t.Cleanup(server.Close)

	rest := &inventoryREST{Handler: server.Config.Handler, fail: fail}
	proxy := httptest.NewTLSServer(rest)
	t.Cleanup(proxy.Close)
	s := inventoryTestSource(t, nil)
	s.Endpoint = proxy.URL + "/sdk"
	s.Username, s.Password = "user", "pass"
	s.ServerCertificate = proxy.Certificate().Raw
	s.TrustedServerCertificateFingerprint = incusTLS.CertFingerprint(proxy.Certificate())
	require.NoError(t, s.Connect(t.Context()))
	t.Cleanup(s.Close)
	return s, rest
}

func TestGetAllVMsReleasesResources(t *testing.T) {
	for _, tc := range []struct{ name, fail string }{
		{"success", ""},
		{"categories", "/category"},
		{"VM tags", "/tag-association"},
		{"retrieve", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, rest := connectedInventorySource(t, tc.fail)
			s.isESXI = false
			s.version = "8.0"
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			view := &networkViewHook{RoundTripper: s.govmomiClient.RoundTripper, cancel: cancel}
			if tc.name == "retrieve" {
				view.fail = errors.New("View retrieval failed")
			}

			s.govmomiClient.RoundTripper = view
			vms, _, _, err := s.GetAllVMs(ctx)
			require.Len(t, view.created, 1)
			require.Equal(t, view.created, view.destroyed)
			rest.mu.Lock()
			defer rest.mu.Unlock()
			if view.fail != nil {
				require.ErrorIs(t, err, view.fail)
				require.Empty(t, rest.logins)
				return
			}

			require.Len(t, rest.logins, 1)
			require.NotEmpty(t, rest.logins[0])
			require.Equal(t, rest.logins, rest.deletes)
			require.Equal(t, tc.fail != "", rest.failed)
			switch tc.name {
			case "success":
				require.NoError(t, err)
				require.NotEmpty(t, vms)
			case "categories":
				require.ErrorContains(t, err, "No tag categories found")
			case "VM tags":
				var incomplete *IncompleteInventoryError
				require.ErrorAs(t, err, &incomplete)
				require.Len(t, incomplete.SourceSpecificIDs, 1)
			}
		})
	}
}
