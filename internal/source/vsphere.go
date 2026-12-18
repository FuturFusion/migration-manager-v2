/*
Copyright 2020 VMware, Inc.
SPDX-License-Identifier: Apache-2.0

Code originally copied from https://github.com/vmware-tanzu/sources-for-knative/blob/main/pkg/vsphere/client.go,
but has been subsequently modified to extend capabilities.
*/

package source

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net/url"
	"time"

	"github.com/vmware/govmomi"
	"github.com/vmware/govmomi/session"
	"github.com/vmware/govmomi/session/keepalive"
	"github.com/vmware/govmomi/vim25"
	"github.com/vmware/govmomi/vim25/methods"
	"github.com/vmware/govmomi/vim25/soap"
	"github.com/vmware/govmomi/vim25/types"

	"github.com/FuturFusion/migration-manager/shared/api"
)

const keepaliveInterval = 5 * time.Minute // vCenter APIs keep-alive

// LoginError identifies a failure of the VMware session login.
type LoginError struct {
	Err error
}

func (e *LoginError) Error() string {
	return "Failed to login to VMware: " + e.Err.Error()
}

func (e *LoginError) Unwrap() error {
	return e.Err
}

// LoginRefused lets the shared connectivity classifier recognize a refused login without importing this package.
func (e *LoginError) LoginRefused() bool {
	return LoginRefused(e)
}

// LoginRefused reports whether err holds a VMware login that the source refused, for example a wrong password.
func LoginRefused(err error) bool {
	var login *LoginError
	if !errors.As(err, &login) {
		return false
	}

	// vCenter and ESXi answer a wrong user name or password with the fault InvalidLogin.
	if soap.IsSoapFault(login.Err) {
		switch soap.ToSoapFault(login.Err).VimFault().(type) {
		case types.InvalidLogin, *types.InvalidLogin:
			return true
		}
	}

	return api.ClassifyExternalConnectivity(login.Err) == api.EXTERNALCONNECTIVITYSTATUS_AUTH_ERROR
}

func soapWithKeepalive(ctx context.Context, clientURL *url.URL, tlsConfig *tls.Config) (*govmomi.Client, error) {
	soapClient := soap.NewClient(clientURL, false)
	soapClient.DefaultTransport().TLSClientConfig = tlsConfig

	vimClient, err := vim25.NewClient(ctx, soapClient)
	if err != nil {
		return nil, fmt.Errorf("Failed to get VMware client: %w", err)
	}

	vimClient.RoundTripper = keepalive.NewHandlerSOAP(vimClient.RoundTripper, keepaliveInterval, soapKeepAliveHandler(ctx, vimClient))

	// explicitly create session to activate keep-alive handler via Login
	m := session.NewManager(vimClient)
	err = m.Login(ctx, clientURL.User)
	if err != nil {
		return nil, &LoginError{Err: err}
	}

	c := govmomi.Client{
		Client:         vimClient,
		SessionManager: m,
	}

	return &c, nil
}

func soapKeepAliveHandler(ctx context.Context, c *vim25.Client) func() error {
	// logger := logging.FromContext(ctx).With("rpc", "keepalive")

	return func() error {
		// logger.Info("Executing SOAP keep-alive handler")
		_, err := methods.GetCurrentTime(ctx, c)
		if err != nil {
			return err
		}

		// logger.Infof("vCenter current time: %s", t.String())
		return nil
	}
}
