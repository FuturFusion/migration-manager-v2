package source

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi/vim25/mo"
	"github.com/vmware/govmomi/vim25/types"

	"github.com/FuturFusion/migration-manager/internal/properties"
	"github.com/FuturFusion/migration-manager/shared/api"
)

type extraConfigCanary string

func TestExtraConfigString(t *testing.T) {
	const key = "guestInfo.detailed.data"
	const canary = "raw-value-must-not-appear"
	var typedNil *types.OptionValue
	tests := []struct {
		name     string
		options  []types.BaseOptionValue
		want     string
		found    bool
		wantType string
	}{
		{"string", []types.BaseOptionValue{&types.OptionValue{Key: key, Value: "details"}}, "details", true, ""},
		{"missing", []types.BaseOptionValue{&types.OptionValue{Key: "other", Value: "details"}}, "", false, ""},
		{"case sensitive", []types.BaseOptionValue{&types.OptionValue{Key: "guestinfo.detailed.data", Value: "details"}}, "", false, ""},
		{"first match", []types.BaseOptionValue{&types.OptionValue{Key: key, Value: "first"}, &types.OptionValue{Key: key, Value: int32(42)}}, "first", true, ""},
		{"first match invalid", []types.BaseOptionValue{&types.OptionValue{Key: key, Value: int32(42)}, &types.OptionValue{Key: key, Value: "second"}}, "", true, "int32"},
		{"int32", []types.BaseOptionValue{&types.OptionValue{Key: key, Value: int32(42)}}, "", true, "int32"},
		{"nil value", []types.BaseOptionValue{&types.OptionValue{Key: key, Value: nil}}, "", true, "<nil>"},
		{"nil elements", []types.BaseOptionValue{nil, typedNil, &types.OptionValue{Key: key, Value: "details"}}, "details", true, ""},
		{"nil elements only", []types.BaseOptionValue{nil, typedNil}, "", false, ""},
		{"typed-nil derived element", []types.BaseOptionValue{(*types.HostInternetScsiHbaParamValue)(nil), &types.OptionValue{Key: key, Value: "details"}}, "details", true, ""},
		{"canary", []types.BaseOptionValue{&types.OptionValue{Key: key, Value: extraConfigCanary(canary)}}, "", true, "source.extraConfigCanary"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, found, err := extraConfigString(tt.options, key)
			require.Equal(t, tt.found, found)
			require.Equal(t, tt.want, got)
			if tt.wantType == "" {
				require.NoError(t, err)
				return
			}

			require.Error(t, err)
			require.Contains(t, err.Error(), key)
			require.Contains(t, err.Error(), tt.wantType)
			require.NotContains(t, err.Error(), canary)
		})
	}
}

func TestGetVMExtraConfigCheckedStrings(t *testing.T) {
	require.NoError(t, properties.InitDefinitions())
	const details = "distroName='Ubuntu' prettyName='Ubuntu 24.04 LTS' architecture='X86' bitness='64'"
	tests := []struct {
		name properties.Name
		want string
	}{
		{properties.InstanceOS, "Ubuntu"},
		{properties.InstanceOSDescription, "Ubuntu 24.04 LTS"},
		{properties.InstanceArchitecture, "x86_64"},
	}

	for _, tt := range tests {
		t.Run(tt.name.String(), func(t *testing.T) {
			for _, value := range []struct {
				name    string
				data    any
				wantErr bool
			}{
				{"string", details, false},
				{"non-string", int32(42), true},
			} {
				t.Run(value.name, func(t *testing.T) {
					props, err := properties.Definitions(api.SOURCETYPE_VMWARE, "8.0")
					require.NoError(t, err)
					info, err := props.Get(tt.name)
					require.NoError(t, err)
					require.Equal(t, "guestInfo.detailed.data", info.Key)
					vm := mo.VirtualMachine{
						Config: &types.VirtualMachineConfigInfo{
							ExtraConfig: []types.BaseOptionValue{
								&types.OptionValue{Key: info.Key, Value: value.data},
							},
						},
					}

					s := &InternalVMwareSource{}
					var callErr error
					require.NotPanics(t, func() {
						callErr = s.getVMExtraConfig(vm, &props, tt.name, info)
					})
					if value.wantErr {
						require.Error(t, callErr)
						require.Contains(t, callErr.Error(), info.Key)
						require.Contains(t, callErr.Error(), "int32")
						return
					}

					require.NoError(t, callErr)
					got, err := props.GetValue(tt.name)
					require.NoError(t, err)
					require.Equal(t, tt.want, got)
				})
			}
		})
	}
}

func TestGetVMExtraConfigRefusesNonStringValues(t *testing.T) {
	require.NoError(t, properties.InitDefinitions())

	s := InternalVMwareSource{InternalSource: InternalSource{Source: api.Source{SourceType: api.SOURCETYPE_VMWARE}, version: "8.0"}}

	for _, name := range []properties.Name{properties.InstanceOS, properties.InstanceOSDescription, properties.InstanceArchitecture} {
		for _, value := range []types.AnyType{int32(5), nil} {
			props, err := properties.Definitions(api.SOURCETYPE_VMWARE, "8.0")
			require.NoError(t, err)

			info, err := props.Get(name)
			require.NoError(t, err)

			var typedNil *types.OptionValue
			vm := mo.VirtualMachine{Config: &types.VirtualMachineConfigInfo{ExtraConfig: []types.BaseOptionValue{nil, typedNil, &types.OptionValue{Key: info.Key, Value: value}}}}
			require.NotPanics(t, func() {
				err = s.getVMExtraConfig(vm, &props, name, info)
			})

			require.Error(t, err, "%s %T", name, value)
		}
	}

	details := "architecture='X86' bitness='64' distroName='Ubuntu' prettyName='Ubuntu 24.04 LTS'"
	expected := map[properties.Name]string{
		properties.InstanceOS:            "Ubuntu",
		properties.InstanceOSDescription: "Ubuntu 24.04 LTS",
		properties.InstanceArchitecture:  "x86_64",
	}

	for name, want := range expected {
		props, err := properties.Definitions(api.SOURCETYPE_VMWARE, "8.0")
		require.NoError(t, err)

		info, err := props.Get(name)
		require.NoError(t, err)

		vm := mo.VirtualMachine{Config: &types.VirtualMachineConfigInfo{ExtraConfig: []types.BaseOptionValue{&types.OptionValue{Key: info.Key, Value: details}}}}
		require.NoError(t, s.getVMExtraConfig(vm, &props, name, info))

		got, err := props.GetValue(name)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
}
