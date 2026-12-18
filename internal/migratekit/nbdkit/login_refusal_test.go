package nbdkit

import (
	"regexp"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migratekit/importerr"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// useRefusalRows installs test rows of the login refusal table.
func useRefusalRows(t *testing.T, openvddk string, vmware string) {
	t.Helper()
	old := loginRefusalPatterns
	t.Cleanup(func() { loginRefusalPatterns = old })
	loginRefusalPatterns = []loginRefusalPattern{
		{provider: api.DISKLIBRARY_OPENVDDK, line: regexp.MustCompile(openvddk)},
		{provider: api.DISKLIBRARY_VMWARE, line: regexp.MustCompile(vmware)},
	}
}

// The rows match the wrong-password records of the lab captures (2026-12-15, vCenter and ESXi) and none of the other
// cases: a privilege denial, a refused NFC port and a wrong thumbprint (#466).
func TestLoginRefusalRowsMatchTheLabLines(t *testing.T) {
	const o = api.DISKLIBRARY_OPENVDDK
	const v = api.DISKLIBRARY_VMWARE
	for _, tc := range []struct {
		name     string
		provider api.DiskLibrary
		line     string
		refused  bool
	}{
		{"OpenVDDK wrong password", o, `nbdkit: vddk[1]: error: OpenVDDK: VixDiskLib: VixDiskLib_Open: Cannot open disk [ds] vm/vm.vmdk. Error 3014 (Insufficient permissions on the host): authentication failed: ServerFaultCode: Cannot complete login due to an incorrect user name or password.`, true},
		{"OpenVDDK privilege denial", o, `nbdkit: vddk[1]: error: OpenVDDK: VixDiskLib: VixDiskLib_Open: Cannot open disk [ds] vm/vm.vmdk. Error 13 (Access to the file was denied): vSphere refused the operation: a privilege is missing (read the disk's descriptor): needs Datastore.Browse on datastore-1`, false},
		{"OpenVDDK refused NFC port", o, `nbdkit: vddk[1]: error: OpenVDDK: VixDiskLib: VixDiskLib_Open: Cannot open disk [ds] vm/vm.vmdk. Error 14009 (The server refused the connection): NFC session with 10.0.0.1: nfc: connect 10.0.0.1:902: nfc: no connection to the host: dial tcp 10.0.0.1:902: connect: connection refused`, false},
		{"OpenVDDK wrong thumbprint", o, `nbdkit: vddk[1]: error: OpenVDDK: VixDiskLib: VixDiskLib_Open: Cannot open disk [ds] vm/vm.vmdk. Error 1 (Unspecified failure): Post "https://10.0.0.1/sdk": TLS server identity not verified: certificate thumbprint`, false},
		{"OpenVDDK echo of the open failure", o, `nbdkit: vddk[1]: error: VixDiskLib_Open: [ds] vm/vm.vmdk: Insufficient permissions on the host`, false},
		{"VMware wrong password, advanced transport", v, `nbdkit: vddk[1]: debug: VixDiskLib: VixDiskLib_ConnectEx: Advanced transport modes not available for opening moref=10. (Cannot use advanced transport modes for 10.0.0.1/moref=10/: Invalid user name or password..)`, true},
		{"VMware wrong password, first record", v, `nbdkit: vddk[1]: debug: 2026-12-15T08:27:06.070Z error -[02807] [Originator@6876 sub=Default] Cannot use advanced transport modes for 10.0.0.1/moref=10/: Invalid user name or password..`, true},
		{"VMware wrong password, vCenter moref", v, `nbdkit: vddk[1]: debug: VixDiskLib: VixDiskLib_ConnectEx: Advanced transport modes not available for opening moref=vm-14309. (Cannot use advanced transport modes for 10.0.0.2/moref=vm-14309/: Invalid user name or password..)`, true},
		{"VMware disk name with the sentence", v, `nbdkit: vddk[1]: debug: VixDiskLib: VixDiskLib_OpenEx: Open disk '[ds] vm/Invalid user name or password..vmdk'.`, false},
		{"OpenVDDK disk name with the sentence", o, `nbdkit: vddk[1]: debug: VDDK call: VixDiskLib_Open (connection, [ds] vm/Error 3014 (x): authentication failed: .vmdk, 4, &handle)`, false},
		{"VMware line under OpenVDDK", o, `nbdkit: vddk[1]: debug: VixDiskLib: VixDiskLib_OpenEx: Failed to start session. Invalid user name or password. at 7089.`, false},
		{"VMware wrong password, session", v, `nbdkit: vddk[1]: debug: VixDiskLib: VixDiskLib_OpenEx: Failed to start session. Invalid user name or password. at 7089.`, true},
		{"VMware privilege denial", v, `nbdkit: vddk[1]: debug: VixDiskLib: Error occurred when obtaining NFC ticket for [ds] vm/vm.vmdk. Error 3014 (Insufficient permissions in the host operating system) (No permission to perform this action.) at 3510.`, false},
		{"VMware 3014 open failure", v, `nbdkit: vddk[1]: error: VixDiskLib_Open: [ds] vm/vm.vmdk: Insufficient permissions in the host operating system`, false},
		{"VMware refused NFC port", v, `nbdkit: vddk[1]: debug: VixDiskLib: VixDiskLib_OpenEx: Cannot open disk [ds] vm/vm.vmdk. Error 14009 (The server refused connection) (DiskLib error 2338: NBD_ERR_NETWORK_CONNECT) at 7112.`, false},
		{"VMware wrong thumbprint", v, `nbdkit: vddk[1]: debug: VixDiskLib: VixDiskLib_Open: Cannot open disk [ds] vm/vm.vmdk. Error 1 (Unknown error) at 7199.`, false},
		{"other library", v, `nbdkit: vddk[1]: error: OpenVDDK: VixDiskLib: VixDiskLib_Open: Cannot open disk [ds] vm/vm.vmdk. Error 3014 (Insufficient permissions on the host): authentication failed: ServerFaultCode: Cannot complete login due to an incorrect user name or password.`, false},
	} {
		_, refused := parseLoginRefusal(tc.provider, tc.line)
		require.Equal(t, tc.refused, refused, tc.name)
	}
}

// The disk name of the server is masked before the refusal rows: a name that holds a refusal sentence does not match
// (#466).
func TestLoginRefusalMasksTheDiskName(t *testing.T) {
	for _, tc := range []struct {
		provider api.DiskLibrary
		disk     string
		line     string
	}{
		{api.DISKLIBRARY_VMWARE, "[ds] vm/VixDiskLib_OpenEx: Failed to start session. Invalid user name or password.vmdk",
			"nbdkit: vddk[1]: debug: VixDiskLib: VixDiskLib_OpenEx: Open disk '[ds] vm/VixDiskLib_OpenEx: Failed to start session. Invalid user name or password.vmdk'."},
		{api.DISKLIBRARY_OPENVDDK, "[ds] vm/d. Error 3014 (x): authentication failed: .vmdk",
			"nbdkit: vddk[1]: error: OpenVDDK: VixDiskLib: VixDiskLib_Open: Cannot open disk [ds] vm/d. Error 3014 (x): authentication failed: .vmdk. Error 13 (Access to the file was denied): vSphere refused the operation"},
	} {
		_, _, matched := diagnoseRecord(tc.provider, tc.line, tc.disk)
		require.False(t, matched, tc.line)

		_, _, matched = diagnoseRecord(tc.provider, tc.line, "")
		require.True(t, matched, "the case needs the mask: "+tc.line)
	}

	// A real refusal of that disk still matches.
	disk := "[ds] vm/vm.vmdk"
	_, _, matched := diagnoseRecord(api.DISKLIBRARY_OPENVDDK, "nbdkit: vddk[1]: error: OpenVDDK: VixDiskLib: VixDiskLib_Open: Cannot open disk [ds] vm/vm.vmdk. Error 3014 (Insufficient permissions on the host): authentication failed: ServerFaultCode: Cannot complete login due to an incorrect user name or password.", disk)
	require.True(t, matched)
}

// A row of the library of the line wins over every other rule: it is a Terminal open, with the fixed text. A row of the
// other library does not match.
func TestLoginRefusalRow(t *testing.T) {
	useRefusalRows(t, `Error 14009 \(login refused\)`, `VixDiskLib_ConnectEx: .*incorrect user name or password`)

	line := "OpenVDDK: VixDiskLib: VixDiskLib_Open: Cannot open disk d. Error 14009 (login refused): user u"
	f, ok := parseDiagnosis(api.DISKLIBRARY_OPENVDDK, line)
	require.True(t, ok)
	require.Equal(t, finding{operation: "open", class: importerr.Terminal, text: loginRefusalText}, f)
	require.True(t, f.loginRefused())

	f, ok = parseDiagnosis(api.DISKLIBRARY_VMWARE, line)
	require.False(t, ok && f.loginRefused())

	vmware := "nbdkit: vddk[1]: error: VixDiskLib_ConnectEx: Cannot connect: incorrect user name or password"
	f, ok = parseDiagnosis(api.DISKLIBRARY_VMWARE, vmware)
	require.True(t, ok)
	require.True(t, f.loginRefused())

	// The host refusal without the cause stays Transient.
	f, ok = parseDiagnosis(api.DISKLIBRARY_OPENVDDK, "OpenVDDK: VixDiskLib: VixDiskLib_Open: Cannot open disk d. Error 14009 (x): y")
	require.True(t, ok)
	require.False(t, f.loginRefused())
	require.Equal(t, importerr.Transient, f.class)
}

// A matched record calls the armed report once, also after another finding won, and keeps only the fixed text.
func TestLoginRefusalCallsTheArmedReport(t *testing.T) {
	useRefusalRows(t, `login refused`, `login refused`)

	calls := 0
	w := &stderrWriter{provider: api.DISKLIBRARY_OPENVDDK}
	w.refused = func() { calls++ }

	_, err := w.Write([]byte("OpenVDDK: VixDiskLib: VixDiskLib_Open: Cannot open disk d. Error 13 (x): y\n"))
	require.NoError(t, err)
	require.Zero(t, calls)

	_, err = w.Write([]byte("OpenVDDK: login refused for user secret-user\nOpenVDDK: login refused again\n"))
	require.NoError(t, err)
	require.Equal(t, 1, calls)
	_, tail := w.snapshot()
	require.NotContains(t, tail, "secret-user")

	diagnosis, _ := w.diagnosis()
	require.NotContains(t, diagnosis.Line, "secret-user")
	require.NotContains(t, diagnosis.Text, "secret-user")

	// As the first finding, the refusal keeps only the fixed text.
	first := &stderrWriter{provider: api.DISKLIBRARY_OPENVDDK}
	_, err = first.Write([]byte("OpenVDDK: login refused for user secret-user\n"))
	require.NoError(t, err)
	diagnosis, _ = first.diagnosis()
	require.Equal(t, loginRefusalText, diagnosis.Line)
	require.Equal(t, loginRefusalText, diagnosis.Text)
	require.Equal(t, importerr.Terminal, diagnosis.Class)

	// A generic finding can have the same text as the marker.
	first.refused = func() { t.Fatal("False refusal") }
	_, err = first.Write([]byte("Cannot open disk d. Error 14009 (x): OpenVDDK: " + loginRefusalText + "\n"))
	require.NoError(t, err)
}

// A matched refusal kills the server before its report runs, so that a retry inside nbdkit does not log in again.
func TestLoginRefusalKillsBeforeTheReport(t *testing.T) {
	useRefusalRows(t, `login refused`, `login refused`)

	var events []string
	w := &stderrWriter{provider: api.DISKLIBRARY_OPENVDDK}
	w.kill = func() error {
		events = append(events, "kill")
		return nil
	}

	w.refused = func() { events = append(events, "report") }
	_, err := w.Write([]byte("OpenVDDK: login refused\n"))
	require.NoError(t, err)
	require.Equal(t, []string{"kill", "report"}, events)
}

// ArmLogin replaces the report of the server.
func TestArmLogin(t *testing.T) {
	useRefusalRows(t, `login refused`, `login refused`)

	s := &NbdkitServer{}
	s.stderr.provider = api.DISKLIBRARY_VMWARE
	first, second := 0, 0
	s.ArmLogin(func() { first++ })
	s.ArmLogin(func() { second++ })
	_, err := s.stderr.Write([]byte("login refused\n"))
	require.NoError(t, err)
	require.Equal(t, []int{0, 1}, []int{first, second})
}
