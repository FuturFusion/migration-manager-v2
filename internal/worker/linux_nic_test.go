package worker

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// linuxNICSocket serves handler as the agent on a unix socket in a temporary directory and returns the socket path.
func linuxNICSocket(t *testing.T, handler http.HandlerFunc) string {
	t.Helper()

	socket := filepath.Join(t.TempDir(), "sock")
	listener, err := net.Listen("unix", socket)
	require.NoError(t, err)

	server := &http.Server{ReadHeaderTimeout: time.Second, Handler: handler}
	done := make(chan error, 1)
	go func() {
		done <- server.Serve(listener)
	}()

	t.Cleanup(func() {
		require.NoError(t, server.Close())
		require.ErrorIs(t, <-done, http.ErrServerClosed)
	})

	return socket
}

// linuxNICAnswer answers with status and body; a positive length announces more bytes than the body holds.
func linuxNICAnswer(requests chan<- string, status int, body string, length int) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		requests <- r.Method + " " + r.URL.Path
		if length > 0 {
			w.Header().Set("Content-Length", strconv.Itoa(length))
		}

		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}
}

func TestParseLinuxHWAddrs(t *testing.T) {
	tests := []struct {
		name    string
		raw     string
		want    []string
		wantErr string
	}{
		{name: "Empty value", raw: "", want: []string{}},
		{name: "One address", raw: "00:16:3e:aa:bb:cc", want: []string{"00:16:3e:aa:bb:cc"}},
		{name: "Hyphens and upper case", raw: "00-16-3E-AA-BB-CC", want: []string{"00:16:3e:aa:bb:cc"}},
		{name: "Mixed case", raw: "00:16:3E:aa:BB:cc", want: []string{"00:16:3e:aa:bb:cc"}},
		{name: "Order kept", raw: "00:16:3e:00:00:02 00:16:3e:00:00:01", want: []string{"00:16:3e:00:00:02", "00:16:3e:00:00:01"}},
		{name: "Leading space", raw: " 00:16:3e:00:00:01", wantErr: "Empty MAC address at position 1 in user.migration.hwaddrs"},
		{name: "Trailing space", raw: "00:16:3e:00:00:01 ", wantErr: "Empty MAC address at position 2 in user.migration.hwaddrs"},
		{name: "Double space", raw: "00:16:3e:00:00:01  00:16:3e:00:00:02", wantErr: "Empty MAC address at position 2 in user.migration.hwaddrs"},
		{name: "Only a space", raw: " ", wantErr: "Empty MAC address at position 1 in user.migration.hwaddrs"},
		{name: "Tab separator", raw: "00:16:3e:00:00:01\t00:16:3e:00:00:02", wantErr: `Invalid MAC address "00:16:3e:00:00:01\t00:16:3e:00:00:02" at position 1 in user.migration.hwaddrs`},
		{name: "Trailing newline", raw: "00:16:3e:00:00:01\n", wantErr: `Invalid MAC address "00:16:3e:00:00:01\n" at position 1 in user.migration.hwaddrs`},
		{name: "Five octets", raw: "00:16:3e:00:01", wantErr: `Invalid MAC address "00:16:3e:00:01" at position 1 in user.migration.hwaddrs`},
		{name: "Seven octets", raw: "00:16:3e:00:00:00:01", wantErr: `Invalid MAC address "00:16:3e:00:00:00:01" at position 1 in user.migration.hwaddrs`},
		{name: "Eight octets", raw: "00:16:3e:00:00:00:00:01", wantErr: `Invalid MAC address "00:16:3e:00:00:00:00:01" at position 1 in user.migration.hwaddrs`},
		{name: "Dotted form", raw: "0016.3e00.0001", wantErr: `Invalid MAC address "0016.3e00.0001" at position 1 in user.migration.hwaddrs`},
		{name: "Short octet", raw: "0:16:3e:00:00:01", wantErr: `Invalid MAC address "0:16:3e:00:00:01" at position 1 in user.migration.hwaddrs`},
		{name: "Long octet", raw: "002:ab:cd:ef:01:23", wantErr: `Invalid MAC address "002:ab:cd:ef:01:23" at position 1 in user.migration.hwaddrs`},
		{name: "Not hex", raw: "00:16:3e:00:00:zz", wantErr: `Invalid MAC address "00:16:3e:00:00:zz" at position 1 in user.migration.hwaddrs`},
		{name: "Mixed separators", raw: "00:16-3e:00:00:01", wantErr: `Invalid MAC address "00:16-3e:00:00:01" at position 1 in user.migration.hwaddrs`},
		{name: "Duplicate", raw: "00:16:3e:00:00:01 00:16:3e:00:00:01", wantErr: `Duplicate MAC address "00:16:3e:00:00:01" at position 2 in user.migration.hwaddrs`},
		{name: "Duplicate in other case", raw: "00:16:3e:00:00:0a 00:16:3E:00:00:0A", wantErr: `Duplicate MAC address "00:16:3E:00:00:0A" at position 2 in user.migration.hwaddrs`},
		{name: "Duplicate with hyphens", raw: "00:16:3e:00:00:01 00-16-3e-00-00-01", wantErr: `Duplicate MAC address "00-16-3e-00-00-01" at position 2 in user.migration.hwaddrs`},
		{name: "Duplicate not next to the first", raw: "02:ab:cd:ef:01:23 aa:bb:cc:dd:ee:ff 02-AB-CD-EF-01-23", wantErr: `Duplicate MAC address "02-AB-CD-EF-01-23" at position 3 in user.migration.hwaddrs`},
		{name: "Invalid after valid", raw: "00:16:3e:00:00:01 nope", wantErr: `Invalid MAC address "nope" at position 2 in user.migration.hwaddrs`},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseLinuxHWAddrs(tc.raw)
			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
				require.Nil(t, got)
				return
			}

			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestReadLinuxHWAddrs(t *testing.T) {
	tests := []struct {
		name    string
		status  int
		body    string
		length  int
		want    []string
		wantErr string
		wantIs  error
	}{
		{name: "Two addresses", status: http.StatusOK, body: "00-16-3E-00-00-02 00:16:3e:00:00:01", want: []string{"00:16:3e:00:00:02", "00:16:3e:00:00:01"}},
		{name: "Empty value", status: http.StatusOK, body: "", want: []string{}},
		{name: "Invalid value", status: http.StatusOK, body: "not found\n", wantErr: `Invalid MAC address "not" at position 1 in user.migration.hwaddrs`},
		// The agent answers a missing key through http.Error: 404 with "not found" and a newline.
		{name: "Missing key", status: http.StatusNotFound, body: "not found\n", want: []string{}},
		{name: "Agent failure", status: http.StatusInternalServerError, body: "00:16:3e:00:00:01", wantErr: "Failed to read the NIC MAC addresses (HTTP status 500)"},
		{name: "Refused key", status: http.StatusForbidden, body: "not authorized\n", wantErr: "Failed to read the NIC MAC addresses (HTTP status 403)"},
		{name: "Other success", status: http.StatusCreated, body: "00:16:3e:00:00:01", wantErr: "Failed to read the NIC MAC addresses (HTTP status 201)"},
		{name: "Cut success", status: http.StatusOK, body: "00:16", length: 17, wantIs: io.ErrUnexpectedEOF},
		{name: "Cut missing key", status: http.StatusNotFound, body: "not", length: 10, want: []string{}},
		{name: "Cut failure", status: http.StatusInternalServerError, body: "x", length: 10, wantErr: "Failed to read the NIC MAC addresses (HTTP status 500)"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			requests := make(chan string, 1)
			socket := linuxNICSocket(t, linuxNICAnswer(requests, tc.status, tc.body, tc.length))

			got, err := readLinuxHWAddrs(context.Background(), socket)
			require.Equal(t, "GET /1.0/config/user.migration.hwaddrs", <-requests)
			switch {
			case tc.wantIs != nil:
				require.ErrorIs(t, err, tc.wantIs)
				require.Nil(t, got)
			case tc.wantErr != "":
				require.EqualError(t, err, tc.wantErr)
				require.Nil(t, got)
			default:
				require.NoError(t, err)
				require.Equal(t, tc.want, got)
			}
		})
	}

	t.Run("Missing socket", func(t *testing.T) {
		got, err := readLinuxHWAddrs(context.Background(), filepath.Join(t.TempDir(), "missing"))
		require.ErrorIs(t, err, os.ErrNotExist)
		require.Nil(t, got)
	})

	t.Run("Cancelled caller", func(t *testing.T) {
		requests := make(chan string, 1)
		socket := linuxNICSocket(t, linuxNICAnswer(requests, http.StatusOK, "00:16:3e:00:00:01", 0))
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		got, err := readLinuxHWAddrs(ctx, socket)
		require.ErrorIs(t, err, context.Canceled)
		require.Nil(t, got)
	})
}

func TestApplyLinuxUdevRules(t *testing.T) {
	errScript := errors.New("script failed")
	tests := []struct {
		name      string
		status    int
		body      string
		runErr    error
		wantCalls [][]string
		wantErr   string
	}{
		{name: "Missing key", status: http.StatusNotFound, body: "not found\n"},
		{name: "Empty value", status: http.StatusOK, body: ""},
		{
			name:      "Two addresses",
			status:    http.StatusOK,
			body:      "00-16-3E-00-00-02 00:16:3e:00:00:01",
			wantCalls: [][]string{{"add-udev-network-rules.sh", "00:16:3e:00:00:02 00:16:3e:00:00:01"}},
		},
		{name: "Invalid value", status: http.StatusOK, body: "00:16:3e:00:00:01 nope", wantErr: `Invalid MAC address "nope" at position 2 in user.migration.hwaddrs`},
		{name: "Agent failure", status: http.StatusInternalServerError, body: "00:16:3e:00:00:01", wantErr: "Failed to read the NIC MAC addresses (HTTP status 500)"},
		{
			name:      "Script failure",
			status:    http.StatusOK,
			body:      "00:16:3e:00:00:01",
			runErr:    errScript,
			wantCalls: [][]string{{"add-udev-network-rules.sh", "00:16:3e:00:00:01"}},
			wantErr:   errScript.Error(),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			requests := make(chan string, 1)
			socket := linuxNICSocket(t, linuxNICAnswer(requests, tc.status, tc.body, 0))

			var calls [][]string
			run := func(script string, args ...string) error {
				calls = append(calls, append([]string{script}, args...))
				return tc.runErr
			}

			err := applyLinuxUdevRules(context.Background(), socket, run)
			require.Equal(t, tc.wantCalls, calls)
			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
				if tc.runErr != nil {
					require.ErrorIs(t, err, tc.runErr)
				}

				return
			}

			require.NoError(t, err)
		})
	}
}
