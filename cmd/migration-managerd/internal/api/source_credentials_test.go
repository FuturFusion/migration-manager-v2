package api

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/server/util"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/shared/api"
)

type credentialPUT struct {
	*loginFixture
	status      api.ExternalConnectivityStatus
	certificate *x509.Certificate
	loginErr    error
	during      func()
	endpoints   []api.Source
	checks      int
	logins      int
}

func newCredentialPUT(t *testing.T) *credentialPUT {
	t.Helper()
	f := newLoginFixture(t)
	f.setCredentialBatch(t, api.BATCHSTATUS_RUNNING)
	f.task = 1
	row := f.stored(t)
	row.Properties = json.RawMessage(`{"endpoint":"VC.example","username":"user","password":"old","trusted_server_certificate":"YWJj","connectivity_status":"OK"}`)
	require.NoError(t, row.SetDefaults())
	_, err := f.d.db.DB.ExecContext(t.Context(), "UPDATE sources SET properties = ? WHERE name = ?", row.Properties, row.Name)
	require.NoError(t, err)
	require.Equal(t, row.Properties, f.stored(t).Properties)

	p := &credentialPUT{loginFixture: f, status: api.EXTERNALCONNECTIVITYSTATUS_OK}
	installPrivilegeSource(t, func(s api.Source) (source.Source, error) {
		p.endpoints = append(p.endpoints, s)
		if len(p.endpoints) > 1 {
			return f.client, nil
		}

		return &source.SourceMock{
			DoBasicConnectivityCheckFunc: func() (api.ExternalConnectivityStatus, *x509.Certificate) {
				p.checks++
				return p.status, p.certificate
			},
			ConnectFunc: func(context.Context) error {
				p.logins++
				if p.during != nil {
					p.during()
				}

				return p.loginErr
			},
			DisconnectFunc: func(context.Context) error { return nil },
		}, nil
	})

	return p
}

func putProperties(t *testing.T, raw json.RawMessage) api.VMwareProperties {
	t.Helper()
	var p api.VMwareProperties
	require.NoError(t, json.Unmarshal(raw, &p))
	return p
}

func (p *credentialPUT) request(t *testing.T, original migration.Source, change func(*api.SourcePut)) *httptest.ResponseRecorder {
	t.Helper()
	put := original.ToAPI().SourcePut
	if change != nil {
		change(&put)
	}

	body, err := json.Marshal(put)
	require.NoError(t, err)
	privateHash, err := util.EtagHash(&original)
	require.NoError(t, err)
	hash, err := util.EtagHash(publicSeed("source", privateHash))
	require.NoError(t, err)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPut, "/1.0/sources/"+original.Name, bytes.NewReader(body))
	req.SetPathValue("name", original.Name)
	req.Header.Set("If-Match", fmt.Sprintf(`"%s"`, hash))
	rec := httptest.NewRecorder()
	require.NoError(t, sourcePut(p.d, req).Render(rec))
	return rec
}

func changedLogin(t *testing.T, username string, password string) func(*api.SourcePut) {
	t.Helper()
	return func(put *api.SourcePut) {
		props := putProperties(t, put.Properties)
		props.Endpoint = "https://vc.example:443/sdk"
		props.Username = username
		props.Password = password
		props.ServerCertificate = nil
		props.ConnectivityStatus = api.EXTERNALCONNECTIVITYSTATUS_OK
		var err error
		put.Properties, err = json.Marshal(props)
		require.NoError(t, err)
	}
}

func TestSourcePutCredentialRecovery(t *testing.T) {
	for _, status := range []api.BatchStatusType{api.BATCHSTATUS_RUNNING, api.BATCHSTATUS_STOPPED, api.BATCHSTATUS_ERROR} {
		for _, restore := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/restored=%t", status, restore), func(t *testing.T) {
				p := newCredentialPUT(t)
				p.setCredentialBatch(t, status)
				ctx := t.Context()
				initial := p.stored(t)
				p.d.recordLoginRefusal(ctx, initial, "sync")
				held := p.stored(t)
				require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_AUTH_ERROR, held.GetExternalConnectivityStatus())
				require.False(t, p.d.allowLogin(ctx, held))
				user, password := "user", "old"
				if !restore {
					user, password = "replacement", "new"
				}

				rec := p.request(t, held, changedLogin(t, user, password))
				require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
				require.Contains(t, rec.Body.String(), "ConnectivityStatus")
				require.Equal(t, 1, p.checks)
				require.Equal(t, 1, p.logins)
				require.Len(t, p.endpoints, 2)
				require.Equal(t, [3]int{0, 1, 0}, p.calls)
				saved := p.stored(t)
				require.True(t, p.d.allowLogin(ctx, saved))
				for _, raw := range []json.RawMessage{p.endpoints[0].Properties, p.endpoints[1].Properties, saved.Properties} {
					props := putProperties(t, raw)
					require.Equal(t, "VC.example", props.Endpoint)
					require.Equal(t, user, props.Username)
					require.Equal(t, password, props.Password)
					require.Equal(t, []byte("abc"), props.ServerCertificate)
				}

				require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_OK, saved.GetExternalConnectivityStatus())
				p.pass(t)
				// The host reader reads only the VMs of running batches (source_hosts.go readSourceHosts).
				hosts := 0
				if status == api.BATCHSTATUS_RUNNING {
					hosts = 1
				}

				require.Equal(t, [3]int{1, 2, hosts}, p.calls)
			})
		}
	}
}

func TestSourcePutCredentialConfiguration(t *testing.T) {
	for _, what := range []string{"name", "endpoint", "clear", "certificate", "fingerprint", "transport"} {
		t.Run(what, func(t *testing.T) {
			p := newCredentialPUT(t)
			row := p.stored(t)
			rec := p.request(t, row, func(put *api.SourcePut) {
				props := putProperties(t, put.Properties)
				switch what {
				case "name":
					put.Name = "renamed"
				case "endpoint":
					props.Endpoint = "https://other.example"
				case "clear":
					put.Properties = bytes.Replace(put.Properties, []byte(`"YWJj"`), []byte(`null`), 1)
					return
				case "certificate":
					props.ServerCertificate = []byte("changed")
				case "fingerprint":
					props.TrustedServerCertificateFingerprint = "changed"
				case "transport":
					props.Transports = []string{"nbd"}
				}

				var err error
				put.Properties, err = json.Marshal(props)
				require.NoError(t, err)
			})

			require.GreaterOrEqual(t, rec.Code, http.StatusBadRequest, rec.Body.String())
			require.Contains(t, rec.Body.String(), "part of an active batch")
			require.Empty(t, p.endpoints)
			require.Zero(t, p.logins)
			require.Equal(t, row.Properties, p.stored(t).Properties)
		})
	}
}

func TestSourcePutCredentialRejected(t *testing.T) {
	for _, why := range []string{"refusal", "basic", "certificate", "validation"} {
		t.Run(why, func(t *testing.T) {
			p := newCredentialPUT(t)
			row := p.stored(t)
			key, _ := p.d.publishLoginRefusal(row)
			wantChecks, wantLogins := 1, 1
			message := ""
			password := "wrong"
			switch why {
			case "refusal":
				p.loginErr = refusedLogin()
				message = "VMware refused the login. The source credentials were not changed. Verify the credentials before saving again."
			case "basic":
				p.status = api.EXTERNALCONNECTIVITYSTATUS_CANNOT_CONNECT
				wantLogins = 0
				message = fmt.Sprintf("The source connectivity check failed (status %s). The source was not changed.", p.status)
			case "certificate":
				p.certificate = &x509.Certificate{Raw: []byte("another certificate")}
				message = "The source presented another certificate; the source was not changed."
			case "validation":
				password = ""
				wantChecks, wantLogins = 0, 0
				message = "password can not be empty"
			}

			rec := p.request(t, row, changedLogin(t, "user", password))
			require.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
			require.Contains(t, rec.Body.String(), message)
			require.Equal(t, wantChecks, p.checks)
			require.Equal(t, wantLogins, p.logins)
			require.Equal(t, [3]int{}, p.calls)
			require.Equal(t, row.Properties, p.stored(t).Properties)
			require.Contains(t, p.d.privileges.pending, key)
		})
	}
}

func TestSourcePutOrdinaryConnectivity(t *testing.T) {
	for _, state := range []string{"Defined", "Finished", "unassigned"} {
		t.Run(state, func(t *testing.T) {
			p := newCredentialPUT(t)
			row := p.stored(t)
			switch state {
			case "Defined":
				p.setCredentialBatch(t, api.BATCHSTATUS_DEFINED)
			case "Finished":
				p.setCredentialBatch(t, api.BATCHSTATUS_FINISHED)
			case "unassigned":
				row = createInventorySource(t, p.d, "free")
			}

			p.status = api.EXTERNALCONNECTIVITYSTATUS_CANNOT_CONNECT
			rec := p.request(t, row, changedLogin(t, "user", "new"))
			require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
			require.Equal(t, 1, p.checks)
			require.Zero(t, p.logins)
			current, err := p.d.source.GetByName(t.Context(), row.Name)
			require.NoError(t, err)
			require.Equal(t, p.status, current.GetExternalConnectivityStatus())
			require.Equal(t, "new", putProperties(t, current.Properties).Password)
		})
	}
}

func TestSourcePutBatchTransitions(t *testing.T) {
	for _, activates := range []bool{true, false} {
		t.Run(fmt.Sprintf("activates=%t", activates), func(t *testing.T) {
			p := newCredentialPUT(t)
			if activates {
				p.setCredentialBatch(t, api.BATCHSTATUS_DEFINED)
			}

			p.during = func() {
				if activates {
					p.setCredentialBatch(t, api.BATCHSTATUS_RUNNING)
				} else {
					p.setCredentialBatch(t, api.BATCHSTATUS_FINISHED)
				}
			}

			row := p.stored(t)
			rec := p.request(t, row, changedLogin(t, "user", "new"))
			require.Equal(t, 1, p.checks)
			require.Equal(t, 1, p.logins)
			if activates {
				require.GreaterOrEqual(t, rec.Code, http.StatusBadRequest, rec.Body.String())
				require.Contains(t, rec.Body.String(), "part of an active batch")
				require.Equal(t, row.Properties, p.stored(t).Properties)
				require.Equal(t, [3]int{}, p.calls)
			} else {
				require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
				require.Equal(t, "new", putProperties(t, p.stored(t).Properties).Password)
			}
		})
	}
}

func TestSourcePutCredentialPreconditions(t *testing.T) {
	for _, change := range []string{"stale", "changed", "deleted", "replaced"} {
		t.Run(change, func(t *testing.T) {
			p := newCredentialPUT(t)
			row := p.stored(t)
			if change == "deleted" || change == "replaced" {
				row = createInventorySource(t, p.d, "free")
			}

			ctx := t.Context()
			if change == "stale" {
				p.d.recordLoginRefusal(ctx, row, "sync")
			}

			p.during = func() {
				switch change {
				case "changed":
					p.d.recordLoginRefusal(ctx, row, "sync")
				case "deleted":
					_, err := p.d.db.DB.ExecContext(ctx, "DELETE FROM sources WHERE name = ?", row.Name)
					require.NoError(t, err)
				case "replaced":
					_, err := p.d.db.DB.ExecContext(ctx, "UPDATE sources SET id = id + 1000 WHERE name = ?", row.Name)
					require.NoError(t, err)
				}
			}

			rec := p.request(t, row, changedLogin(t, "user", "new"))
			require.Equal(t, http.StatusPreconditionFailed, rec.Code, rec.Body.String())
			if change == "stale" {
				require.Empty(t, p.endpoints)
			} else {
				require.Equal(t, 1, p.logins)
				require.Contains(t, rec.Body.String(), "changed during the connectivity check")
			}

			require.Equal(t, [3]int{}, p.calls)
			saved, err := p.d.source.GetByName(ctx, row.Name)
			if change == "deleted" {
				require.ErrorIs(t, err, migration.ErrNotFound)
				return
			}

			require.NoError(t, err)
			if change == "replaced" {
				require.Equal(t, row.ID+1000, saved.ID)
				require.Equal(t, row.Properties, saved.Properties)
			} else {
				require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_AUTH_ERROR, saved.GetExternalConnectivityStatus())
			}
		})
	}
}

func (p *credentialPUT) failRefusal(t *testing.T) migration.Source {
	t.Helper()
	row := p.stored(t)
	ctx := t.Context()
	_, err := p.d.db.DB.ExecContext(ctx, "CREATE TRIGGER fail_refusal BEFORE UPDATE OF properties ON sources BEGIN SELECT RAISE(FAIL, 'write failed'); END")
	require.NoError(t, err)
	p.d.recordLoginRefusal(ctx, row, "sync")
	_, err = p.d.db.DB.ExecContext(ctx, "DROP TRIGGER fail_refusal")
	require.NoError(t, err)
	require.Equal(t, row.Properties, p.stored(t).Properties)
	require.True(t, p.d.loginPending(row))
	require.False(t, p.d.allowLogin(ctx, row))
	return row
}

func TestSourcePutClearsExactRefusal(t *testing.T) {
	for _, status := range []api.BatchStatusType{api.BATCHSTATUS_RUNNING, api.BATCHSTATUS_DEFINED} {
		t.Run(string(status), func(t *testing.T) {
			p := newCredentialPUT(t)
			p.setCredentialBatch(t, status)
			row := p.failRefusal(t)
			otherName := loginKey{name: "other", properties: string(row.Properties)}
			otherProperties := loginKey{name: row.Name, properties: string(row.Properties) + " "}
			p.d.privileges.pending[otherName] = true
			p.d.privileges.pending[otherProperties] = true

			rec := p.request(t, row, nil)
			require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
			saved := p.stored(t)
			require.Equal(t, row.Properties, saved.Properties)
			require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_OK, saved.GetExternalConnectivityStatus())
			require.False(t, p.d.loginPending(saved))
			require.True(t, p.d.allowLogin(t.Context(), saved))
			require.Equal(t, map[loginKey]bool{otherName: true, otherProperties: true}, p.d.privileges.pending)
			require.Equal(t, [3]int{0, 1, 0}, p.calls)
			p.d.retryRefusals(t.Context())
			require.Equal(t, row.Properties, p.stored(t).Properties)
		})
	}
}

type refusalHook struct {
	migration.SourceService
	mark func() (bool, error)
}

func (s refusalHook) MarkLoginRefused(context.Context, string, []byte) (bool, error) {
	return s.mark()
}

func TestSourcePutSkipsClearedRetry(t *testing.T) {
	p := newCredentialPUT(t)
	row := p.failRefusal(t)
	var retry loginKey
	p.during = func() {
		// Reproduce retryRefusals up to the point where it releases the lock before storeRefusal.
		cache := &p.d.privileges
		cache.mu.Lock()
		defer cache.mu.Unlock()

		require.Len(t, cache.pending, 1)
		for key, writing := range cache.pending {
			require.False(t, writing)
			cache.pending[key] = true
			retry = key
		}
	}

	rec := p.request(t, row, nil)
	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
	require.Equal(t, row.Name, retry.name)
	require.Equal(t, string(row.Properties), retry.properties)
	require.False(t, p.d.loginPending(row))

	calls := 0
	p.d.source = refusalHook{p.d.source, func() (bool, error) {
		calls++
		return false, context.Canceled
	}}

	p.d.storeRefusal(t.Context(), retry, "")
	require.False(t, p.d.loginPending(row))
	require.True(t, p.d.allowLogin(t.Context(), row))
	require.Zero(t, calls)
	require.Equal(t, row.Properties, p.stored(t).Properties)
}

func TestSourcePutProtectsReplacementRefusal(t *testing.T) {
	for _, tc := range []struct {
		name    string
		started bool
		err     error
	}{
		{"queued", false, nil},
		{"success", true, nil},
		{"failure", true, context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newCredentialPUT(t)
			row := p.stored(t)
			old, fresh := p.d.publishLoginRefusal(row)
			require.True(t, fresh)

			var replacement loginKey
			var generation uint64
			replace := func() {
				rec := p.request(t, row, nil)
				require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
				require.False(t, p.d.loginPending(row))
				replacement, fresh = p.d.publishLoginRefusal(row)
				require.True(t, fresh)
				generation = p.d.pendingRefusals()[replacement]
				require.NotZero(t, generation)
			}

			if !tc.started {
				replace()
			}

			p.d.source = refusalHook{p.d.source, func() (bool, error) {
				require.True(t, tc.started)
				replace()
				return tc.err == nil, tc.err
			}}

			p.d.storeRefusal(t.Context(), old, "power")
			require.True(t, p.d.loginPending(row))
			require.True(t, p.d.privileges.pending[replacement])
			require.Equal(t, generation, p.d.pendingRefusals()[replacement])

			// A renewal during the replacement's own write must still let that write finish.
			p.d.source = refusalHook{p.d.source, func() (bool, error) {
				renewed, fresh := p.d.publishLoginRefusal(row)
				require.False(t, fresh)
				require.Equal(t, replacement, renewed)
				return true, nil
			}}

			p.d.storeRefusal(t.Context(), replacement, "power")
			require.False(t, p.d.loginPending(row))
		})
	}
}

// A refusal of the same credentials that an automatic login published while the save tested them is newer than the
// test: the save keeps it, and the sync after the save stores it.
func TestSourcePutKeepsANewerRefusal(t *testing.T) {
	p := newCredentialPUT(t)
	row := p.stored(t)
	p.during = func() {
		key, fresh := p.d.publishLoginRefusal(row)
		require.True(t, fresh)
		p.d.privileges.mu.Lock()
		p.d.privileges.pending[key] = false
		p.d.privileges.mu.Unlock()
	}

	rec := p.request(t, row, nil)
	require.Contains(t, rec.Body.String(), "The source was saved, but the inventory sync failed")
	saved := p.stored(t)
	require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_AUTH_ERROR, saved.GetExternalConnectivityStatus())
	require.False(t, p.d.allowLogin(t.Context(), saved))
}

// A waiting refusal that an automatic login renews while the save tests the credentials is newer than the test: the
// save keeps it, and the sync after the save stores it.
func TestSourcePutKeepsARenewedRefusal(t *testing.T) {
	p := newCredentialPUT(t)
	row := p.failRefusal(t)
	p.during = func() {
		_, fresh := p.d.publishLoginRefusal(row)
		require.False(t, fresh)
	}

	rec := p.request(t, row, nil)
	require.Contains(t, rec.Body.String(), "The source was saved, but the inventory sync failed")
	require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_AUTH_ERROR, p.stored(t).GetExternalConnectivityStatus())
}

func TestSourcePutCommitFailureKeepsRefusal(t *testing.T) {
	p := newCredentialPUT(t)
	row := p.failRefusal(t)
	for _, statement := range []string{
		"PRAGMA foreign_keys = ON",
		"CREATE TABLE commit_probe (id INTEGER PRIMARY KEY, parent INTEGER REFERENCES commit_probe(id) DEFERRABLE INITIALLY DEFERRED)",
		"CREATE TRIGGER fail_commit AFTER UPDATE OF properties ON sources BEGIN INSERT INTO commit_probe VALUES (1, 2); END",
	} {
		_, err := p.d.db.DB.ExecContext(t.Context(), statement)
		require.NoError(t, err)
	}

	rec := p.request(t, row, nil)
	require.GreaterOrEqual(t, rec.Code, http.StatusBadRequest, rec.Body.String())
	require.Contains(t, rec.Body.String(), "Failed commit transaction")
	require.True(t, p.d.loginPending(row))
	require.Equal(t, row.Properties, p.stored(t).Properties)
	require.Equal(t, [3]int{}, p.calls)
}

func TestSourcePutInventorySyncFailure(t *testing.T) {
	p := newCredentialPUT(t)
	row := p.stored(t)
	p.connectErr = errors.New("inventory unavailable")
	rec := p.request(t, row, changedLogin(t, "user", "new"))
	require.GreaterOrEqual(t, rec.Code, http.StatusBadRequest, rec.Body.String())
	require.Contains(t, rec.Body.String(), "The source was saved, but the inventory sync failed:")
	require.Equal(t, [3]int{0, 1, 0}, p.calls)
	saved := p.stored(t)
	require.Equal(t, "new", putProperties(t, saved.Properties).Password)
	require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_OK, saved.GetExternalConnectivityStatus())
}

func TestBlockedLoginRecoveryInstructions(t *testing.T) {
	require.True(t, strings.HasPrefix(blockedLoginRefused, blockedReasonLogin+": "))
	require.Contains(t, blockedLoginRefused, "automatic logins are suspended")
	require.Contains(t, blockedLoginRefused, "re-save the source unchanged")
	require.Contains(t, blockedLoginRefused, "update the source credentials and save")
	require.Contains(t, blockedLoginRefused, "Both actions are allowed while batches run.")
}

func TestSourcePutCredentialLookupFailure(t *testing.T) {
	p := newCredentialPUT(t)
	row := p.stored(t)
	p.d.instance = brokenSourceInstances{p.d.instance, errors.New("instance lookup failed")}
	rec := p.request(t, row, changedLogin(t, "user", "new"))
	require.GreaterOrEqual(t, rec.Code, http.StatusBadRequest, rec.Body.String())
	require.Contains(t, rec.Body.String(), "instance lookup failed")
	require.Empty(t, p.endpoints)
	require.Equal(t, row.Properties, p.stored(t).Properties)
}
