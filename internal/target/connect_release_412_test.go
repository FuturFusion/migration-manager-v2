package target

import (
	"errors"
	"testing"

	incus "github.com/lxc/incus/v7/client"
	incusAPI "github.com/lxc/incus/v7/shared/api"
	"github.com/stretchr/testify/require"
)

type connectReleaseClient struct {
	incus.InstanceServer
	server      *incusAPI.Server
	err         error
	disconnects int
}

func (c *connectReleaseClient) GetServer() (*incusAPI.Server, string, error) {
	return c.server, "", c.err
}

func (c *connectReleaseClient) Disconnect() {
	c.disconnects++
}

func TestFinishConnectRelease(t *testing.T) {
	failure := errors.New("server lookup failed")
	for _, tc := range []struct {
		name      string
		auth      string
		oidc      bool
		serverErr error
		wantErr   string
	}{
		{name: "GetServer", serverErr: failure},
		{name: "untrusted", auth: "untrusted", wantErr: `Failed to connect to endpoint "test": not authorized`},
		{name: "OIDC assertion", auth: "trusted", oidc: true, wantErr: "Server != ProtocolIncus"},
		{name: "trusted TLS", auth: "trusted"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tgt := &InternalIncusTarget{}
			tgt.Endpoint = "test"
			args := &incus.ConnectionArgs{AuthType: incusAPI.AuthenticationMethodTLS}
			if tc.oidc {
				args.AuthType = incusAPI.AuthenticationMethodOIDC
			}

			client := &connectReleaseClient{err: tc.serverErr}
			if tc.serverErr == nil {
				client.server = &incusAPI.Server{}
				client.server.Auth = tc.auth
				client.server.Environment.ServerVersion = "7.0"
			}

			err := tgt.finishConnect(args, client)
			switch {
			case tc.serverErr != nil:
				require.ErrorIs(t, err, tc.serverErr)
			case tc.wantErr != "":
				require.EqualError(t, err, tc.wantErr)
			default:
				require.NoError(t, err)
				require.True(t, tgt.isConnected)
				require.Same(t, args, tgt.incusConnectionArgs)
				require.Same(t, client, tgt.incusClient)
				require.Equal(t, "7.0", tgt.version)
				require.Zero(t, client.disconnects)
				require.NoError(t, tgt.Disconnect(t.Context()))
			}

			require.Equal(t, 1, client.disconnects)
			require.Nil(t, tgt.incusConnectionArgs)
			require.Nil(t, tgt.incusClient)
			require.False(t, tgt.isConnected)
		})
	}
}
