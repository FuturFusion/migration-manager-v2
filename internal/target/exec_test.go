package target

import (
	"context"
	"errors"
	"testing"

	incus "github.com/lxc/incus/v7/client"
	incusAPI "github.com/lxc/incus/v7/shared/api"
	"github.com/stretchr/testify/require"
)

type execOperation struct {
	incus.Operation
	waitErr  error
	metadata map[string]any
}

func (op execOperation) WaitContext(context.Context) error {
	return op.waitErr
}

func (op execOperation) Get() incusAPI.Operation {
	return incusAPI.Operation{Metadata: op.metadata}
}

type execIncus struct {
	incus.InstanceServer
	op      execOperation
	execErr error
	name    string
	command []string
}

func (c *execIncus) ExecInstance(name string, req incusAPI.InstanceExecPost, _ *incus.InstanceExecArgs) (incus.Operation, error) {
	c.name = name
	c.command = req.Command
	if c.execErr != nil {
		return nil, c.execErr
	}

	return c.op, nil
}

func TestExecChecked(t *testing.T) {
	boom := errors.New("boom")
	cmd := []string{"systemctl", "stop", "migration-manager-worker.service"}
	for _, tc := range []struct {
		name       string
		op         execOperation
		execErr    error
		wantErr    string
		wantErrIs  error
		uncheckErr error
	}{
		{name: "exit status 0", op: execOperation{metadata: map[string]any{"return": float64(0)}}},
		{name: "exit status 1", op: execOperation{metadata: map[string]any{"return": float64(1)}}, wantErr: "exited with status 1"},
		{name: "exit status 5", op: execOperation{metadata: map[string]any{"return": float64(5)}}, wantErr: "exited with status 5"},
		{name: "exit status 129", op: execOperation{metadata: map[string]any{"return": float64(129)}}, wantErr: "exited with status 129"},
		{name: "no exit status", op: execOperation{metadata: map[string]any{}}, wantErr: "reported no exit status"},
		{name: "exit status of another type", op: execOperation{metadata: map[string]any{"return": "0"}}, wantErr: "reported no exit status"},
		{name: "integer exit status 0", op: execOperation{metadata: map[string]any{"return": 0}}, wantErr: "reported no exit status"},
		{name: "failed wait", op: execOperation{waitErr: boom}, wantErrIs: boom, uncheckErr: boom},
		{name: "failed exec", execErr: boom, wantErrIs: boom, uncheckErr: boom},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := &execIncus{op: tc.op, execErr: tc.execErr}
			tgt := &InternalIncusTarget{incusClient: c}

			var statusErr CommandStatusError
			err := tgt.ExecChecked(t.Context(), "vm", cmd)
			switch {
			case tc.wantErrIs != nil:
				require.ErrorIs(t, err, tc.wantErrIs)
				require.NotErrorAs(t, err, &statusErr)
			case tc.wantErr != "":
				require.ErrorAs(t, err, &statusErr)
				require.EqualError(t, err, `Command "systemctl stop migration-manager-worker.service" in instance "vm" `+tc.wantErr)
			default:
				require.NoError(t, err)
			}

			require.Equal(t, "vm", c.name)
			require.Equal(t, cmd, c.command)

			// Exec keeps ignoring the exit status.
			err = tgt.Exec(t.Context(), "vm", cmd)
			if tc.uncheckErr != nil {
				require.ErrorIs(t, err, tc.uncheckErr)
			} else {
				require.NoError(t, err)
			}
		})
	}
}
