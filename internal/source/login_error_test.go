package source

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi/vim25/soap"
	"github.com/vmware/govmomi/vim25/types"

	"github.com/FuturFusion/migration-manager/shared/api"
)

func TestLoginRefused(t *testing.T) {
	vcenter := soap.WrapSoapFault(&soap.Fault{Code: "ServerFaultCode", String: "Cannot complete login due to an incorrect user name or password."})
	typed := &soap.Fault{Code: "ServerFaultCode", String: "Login failure"}
	typed.Detail.Fault = types.InvalidLogin{}

	require.True(t, LoginRefused(fmt.Errorf("Failed to connect: %w", &LoginError{Err: vcenter})))
	require.True(t, LoginRefused(&LoginError{Err: soap.WrapSoapFault(typed)}))

	// The text of the login stays as it was.
	require.EqualError(t, &LoginError{Err: vcenter}, "Failed to login to VMware: ServerFaultCode: Cannot complete login due to an incorrect user name or password.")
	require.ErrorIs(t, &LoginError{Err: vcenter}, vcenter)

	// Other failures of the login, and a refusal text outside the login, are not a refused login.
	require.False(t, LoginRefused(&LoginError{Err: errors.New("connection refused")}))
	require.False(t, LoginRefused(&LoginError{Err: soap.WrapSoapFault(&soap.Fault{Code: "ServerFaultCode", String: "Login failure"})}))
	require.False(t, LoginRefused(fmt.Errorf("Failed to get VMs: %w", vcenter)))
	require.False(t, LoginRefused(nil))

	// The shared classifier, which the save of a source uses, rates the typed refusal with any fault text too.
	require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_AUTH_ERROR, api.ClassifyExternalConnectivity(fmt.Errorf("Failed to connect: %w", &LoginError{Err: soap.WrapSoapFault(typed)})))
	require.Equal(t, api.EXTERNALCONNECTIVITYSTATUS_AUTH_ERROR, api.MapExternalConnectivityStatusToStatus(&LoginError{Err: soap.WrapSoapFault(typed)}))
	require.NotEqual(t, api.EXTERNALCONNECTIVITYSTATUS_AUTH_ERROR, api.ClassifyExternalConnectivity(&LoginError{Err: soap.WrapSoapFault(&soap.Fault{Code: "ServerFaultCode", String: "Login failure"})}))
	require.NotEqual(t, api.EXTERNALCONNECTIVITYSTATUS_AUTH_ERROR, api.ClassifyExternalConnectivity(&LoginError{Err: errors.New("connection refused")}))
}
