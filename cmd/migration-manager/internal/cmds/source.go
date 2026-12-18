package cmds

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/lxc/incus/v7/shared/validate"
	"github.com/spf13/cobra"

	"github.com/FuturFusion/migration-manager/internal/util"
	"github.com/FuturFusion/migration-manager/shared/api"
)

var supportedSourceTypes = []string{string(api.SOURCETYPE_VMWARE), string(api.SOURCETYPE_NSX_T), string(api.SOURCETYPE_VROPS)}

type CmdSource struct {
	Global *CmdGlobal
}

func (c *CmdSource) Command() *cobra.Command {
	cmd := &cobra.Command{}
	cmd.Use = "source"
	cmd.Short = "Interact with migration sources"
	cmd.Long = `Description:
  Interact with migration sources

  Configure migration sources for use by the migration manager.
`

	// Add
	sourceAddCmd := cmdSourceAdd{global: c.Global}
	cmd.AddCommand(sourceAddCmd.Command())

	// List
	sourceListCmd := cmdSourceList{global: c.Global}
	cmd.AddCommand(sourceListCmd.Command())

	// Remove
	sourceRemoveCmd := cmdSourceRemove{global: c.Global}
	cmd.AddCommand(sourceRemoveCmd.Command())

	// Update
	sourceUpdateCmd := cmdSourceUpdate{global: c.Global}
	cmd.AddCommand(sourceUpdateCmd.Command())

	sourceSyncCmd := cmdSourceSync{global: c.Global}
	cmd.AddCommand(sourceSyncCmd.Command())

	// Workaround for subcommand usage errors. See: https://github.com/spf13/cobra/issues/706
	cmd.Args = cobra.NoArgs
	cmd.Run = func(cmd *cobra.Command, args []string) { _ = cmd.Usage() }

	return cmd
}

type vmwareDiskFlags struct {
	transports                      string
	sessions, requests, size, count int
	readAheadKB, readAheadDepth     int
	hostSessionLimit                int
	hostNFCMemoryLimitMiB           int
}

func (f *vmwareDiskFlags) bind(cmd *cobra.Command) {
	flags := cmd.Flags()
	flags.String("disk-library", "", "Disk library for VMware sources: openvddk (built in, default) or vmware (needs the VMware SDK artifact)")
	flags.StringVar(&f.transports, "transports", "", "VMware transports in order (nbdssl by default, nbdssl,nbd or nbd). NBD sends disk data in clear text.")
	flags.IntVar(&f.sessions, "nfc-sessions", 0, fmt.Sprintf("NFC sessions per disk (VMware sources, OpenVDDK only, 1-16, 0 uses %d, lowered to fit the host limits)", api.DefaultOpenVDDKNFCSessions))
	flags.IntVar(&f.requests, "nfc-requests-in-flight", 0, "NFC requests in flight per session (VMware sources, OpenVDDK only, 1-64, 0 leaves unset)")
	flags.IntVar(&f.size, "nfc-buffer-size-64kb", 0, "NFC buffer size in 64 KiB units (VMware sources, 1-32, 0 leaves unset)")
	flags.IntVar(&f.count, "nfc-buffer-count", 0, "NFC buffers per session (VMware sources, 1-16, 0 leaves unset)")
	flags.IntVar(&f.readAheadKB, "nfc-read-ahead-kb", 0, "NFC read-ahead block size in KiB (VMware sources, OpenVDDK only, 1-65536, -1 turns read-ahead off, 0 leaves unset)")
	flags.IntVar(&f.readAheadDepth, "nfc-read-ahead-depth", 0, "NFC read-ahead depth in blocks (VMware sources, OpenVDDK only, 1-64, 0 leaves unset)")
	flags.IntVar(&f.hostSessionLimit, "host-session-limit", 0, fmt.Sprintf("Maximum NFC data sessions per ESXi host (VMware sources only). Use -1 for no session limit or 0 to reset to the default (%d). If omitted, add uses the default and update keeps the current value.", api.DefaultHostSessionLimit))
	flags.IntVar(&f.hostNFCMemoryLimitMiB, "host-nfc-memory-limit-mib", 0, fmt.Sprintf("NFC memory in MiB that disk copies can use on one ESXi host (VMware sources only, 1-%d). Use 48 for ESXi 7.x and hosts upgraded to ESXi 8, 96 only for a fresh ESXi 8.0 or later install. Use -1 for no budget or 0 to reset to the default (%d). If omitted, add uses the default and update keeps the current value.", api.MaxHostNFCMemoryLimitMiB, api.DefaultHostNFCMemoryLimitMiB))
}

func (f *vmwareDiskFlags) apply(cmd *cobra.Command, kind api.SourceType, p *api.VMwareProperties) error {
	flags := cmd.Flags()
	if kind != api.SOURCETYPE_VMWARE {
		for _, name := range []string{"disk-library", "transports", "nfc-sessions", "nfc-requests-in-flight", "nfc-buffer-size-64kb", "nfc-buffer-count", "nfc-read-ahead-kb", "nfc-read-ahead-depth", "host-session-limit", "host-nfc-memory-limit-mib"} {
			if flags.Changed(name) {
				return fmt.Errorf("--%s is only valid for VMware sources", name)
			}
		}

		return nil
	}

	merged := *p
	library := p.DiskLibrary
	if flags.Changed("disk-library") {
		library = api.DiskLibrary(cmd.Flag("disk-library").Value.String())
		merged.DiskLibrary = library
	} else if library == "" {
		library = api.DISKLIBRARY_OPENVDDK
	}

	if flags.Changed("transports") {
		merged.Transports = strings.Split(f.transports, ",")
	}

	if flags.Changed("nfc-sessions") {
		merged.NFCSessions = f.sessions
	}

	if flags.Changed("nfc-requests-in-flight") {
		merged.NFCRequestsInFlight = f.requests
	}

	if flags.Changed("nfc-buffer-size-64kb") {
		merged.NFCBufferSizeIn64KB = f.size
	}

	if flags.Changed("nfc-buffer-count") {
		merged.NFCBufferCount = f.count
	}

	if flags.Changed("nfc-read-ahead-kb") {
		merged.NFCReadAheadKB = f.readAheadKB
	}

	if flags.Changed("nfc-read-ahead-depth") {
		merged.NFCReadAheadDepth = f.readAheadDepth
	}

	if flags.Changed("host-session-limit") {
		if f.hostSessionLimit < -1 {
			return fmt.Errorf("--host-session-limit must be -1 (no limit), 0 (default of %d) or a positive integer", api.DefaultHostSessionLimit)
		}

		merged.HostSessionLimit = f.hostSessionLimit
	}

	if flags.Changed("host-nfc-memory-limit-mib") {
		if f.hostNFCMemoryLimitMiB < -1 || f.hostNFCMemoryLimitMiB > api.MaxHostNFCMemoryLimitMiB {
			return fmt.Errorf("--host-nfc-memory-limit-mib must be -1 (no budget), 0 (default of %d) or between 1 and %d", api.DefaultHostNFCMemoryLimitMiB, api.MaxHostNFCMemoryLimitMiB)
		}

		merged.HostNFCMemoryLimitMiB = f.hostNFCMemoryLimitMiB
	}

	_, err := merged.DiskPolicy(library)
	if err != nil {
		return err
	}

	*p = merged
	return nil
}

// Add the source.
type cmdSourceAdd struct {
	global *CmdGlobal

	flagTrustedServerCertificateFingerprint string
	flagTrustedCAFile                       string
	diskFlags                               vmwareDiskFlags
}

func (c *cmdSourceAdd) Command() *cobra.Command {
	cmd := &cobra.Command{}
	cmd.Use = "add [type] <name> <IP|FQDN|URL>"
	cmd.Short = "Add a new source"
	cmd.Long = `Description:
  Add a new source

  Adds a new source for the migration manager to use. The "type" argument is optional,
  and defaults to "vmware" if not specified.

  Depending on the source type, you may be prompted for additional information required
  to connect to the source.
`

	cmd.RunE = c.Run
	cmd.Flags().StringVar(&c.flagTrustedServerCertificateFingerprint, "trusted-cert-fingerprint", "", "Trusted SHA256 fingerprint of the source's TLS certificate")
	cmd.Flags().StringVar(&c.flagTrustedCAFile, "trusted-ca-file", "", "Path to a PEM encoded CA certificate bundle used to verify the source's TLS certificate")
	c.diskFlags.bind(cmd)

	return cmd
}

func (c *cmdSourceAdd) Run(cmd *cobra.Command, args []string) error {
	// Quick checks.
	exit, err := c.global.CheckArgs(cmd, args, 2, 3)
	if exit {
		return err
	}

	sourceType := string(api.SOURCETYPE_VMWARE)
	sourceName := ""
	sourceEndpoint := ""

	// Set variables.
	if len(args) == 3 {
		if !slices.Contains(supportedSourceTypes, strings.ToLower(args[0])) {
			return fmt.Errorf("Unsupported source type %q; must be one of %q", args[0], supportedSourceTypes)
		}

		sourceType = strings.ToLower(args[0])
		sourceName = args[1]
		sourceEndpoint = args[2]
	} else {
		sourceName = args[0]
		sourceEndpoint = args[1]
	}

	var vmwareProperties api.VMwareProperties
	err = c.diskFlags.apply(cmd, api.SourceType(sourceType), &vmwareProperties)
	if err != nil {
		return err
	}

	caCertificates, err := readCACertificates(c.flagTrustedCAFile)
	if err != nil {
		return err
	}

	// Add the source.
	switch api.SourceType(sourceType) {
	case api.SOURCETYPE_NSX_T:
		fallthrough
	case api.SOURCETYPE_VMWARE:
		fallthrough
	case api.SOURCETYPE_VROPS:
		sourceUsername, err := c.global.Asker.AskString("Please enter username for endpoint '"+sourceEndpoint+"': ", "", validate.IsNotEmpty)
		if err != nil {
			return err
		}

		sourcePassword, err := c.global.Asker.AskPasswordOnce("Please enter password for endpoint '" + sourceEndpoint + "': ")
		if err != nil {
			return err
		}

		connTimeoutStr := (time.Minute * 10).String()
		connTimeoutStr, err = c.global.Asker.AskString(fmt.Sprintf("Connection timeout for the source [default=%s]: ", connTimeoutStr), connTimeoutStr, nil)
		if err != nil {
			return err
		}

		connTimeout, err := api.ParseDuration(connTimeoutStr)
		if err != nil {
			return err
		}

		importTimeoutStr := (time.Second * 10).String()
		timeoutLabel := "VM import timeout"
		if api.SourceType(sourceType) == api.SOURCETYPE_VROPS {
			importTimeoutStr = (time.Minute * 10).String()
			timeoutLabel = "Monitoring sync timeout"
		}

		importTimeoutStr, err = c.global.Asker.AskString(fmt.Sprintf("%s for the source [default=%s]: ", timeoutLabel, importTimeoutStr), importTimeoutStr, nil)
		if err != nil {
			return err
		}

		importTimeout, err := api.ParseDuration(importTimeoutStr)
		if err != nil {
			return err
		}

		s := api.Source{
			SourcePut: api.SourcePut{
				Name: sourceName,
			},
			SourceType: api.SourceType(sourceType),
		}

		var properties any
		if api.SourceType(sourceType) == api.SOURCETYPE_VROPS {
			authSource, err := c.global.Asker.AskString("Authentication source [default=LOCAL]: ", "LOCAL", validate.IsAny)
			if err != nil {
				return err
			}

			properties = api.VROpsProperties{
				Endpoint: sourceEndpoint, TrustedServerCertificateFingerprint: c.flagTrustedServerCertificateFingerprint,
				TrustedServerCACertificates: caCertificates, Username: sourceUsername, Password: sourcePassword,
				AuthSource: authSource, ConnectionTimeout: connTimeout, SyncTimeout: importTimeout,
			}
		} else {
			var importLimit int64 = 50
			importLimit, err = c.global.Asker.AskInt(fmt.Sprintf("How many instances can be concurrently imported? [default=%d]: ", importLimit), 0, 1024, strconv.Itoa(int(importLimit)), nil)
			if err != nil {
				return err
			}

			dcPathStr, err := c.global.Asker.AskString("Comma-separated list of datacenters to import from [defaults to all datacenters]: ", "", validate.IsAny)
			if err != nil {
				return err
			}

			vmwareProperties.Endpoint = sourceEndpoint
			vmwareProperties.TrustedServerCertificateFingerprint = c.flagTrustedServerCertificateFingerprint
			vmwareProperties.TrustedServerCACertificates = caCertificates
			vmwareProperties.Username = sourceUsername
			vmwareProperties.Password = sourcePassword
			vmwareProperties.ImportLimit = int(importLimit)
			vmwareProperties.ConnectionTimeout = connTimeout
			vmwareProperties.SyncTimeout = importTimeout
			vmwareProperties.Datacenters = strings.Split(dcPathStr, ",")
			properties = vmwareProperties
		}

		s.Properties, err = json.Marshal(properties)
		if err != nil {
			return err
		}

		// Insert into database.
		content, err := json.Marshal(s)
		if err != nil {
			return err
		}

		resp, _, err := c.global.doHTTPRequestV1("/sources", http.MethodPost, "", content)
		if err != nil {
			return err
		}

		metadata := make(map[string]string)
		err = json.Unmarshal(resp.Metadata, &metadata)
		if err != nil {
			return err
		}

		connectivityStatus := api.ExternalConnectivityStatus(metadata["ConnectivityStatus"])

		if connectivityStatus == api.EXTERNALCONNECTIVITYSTATUS_TLS_CONFIRM_FINGERPRINT {
			return fmt.Errorf("Successfully added new source %q, but received an untrusted TLS server certificate with fingerprint %s. Please update the source to correct the issue.", sourceName, metadata["certFingerprint"])
		} else if connectivityStatus != api.EXTERNALCONNECTIVITYSTATUS_OK {
			return fmt.Errorf("Successfully added new source %q, but connectivity check reported an issue: %s. Please update the source to correct the issue.", sourceName, connectivityStatus)
		}

		cmd.Printf("Successfully added new source %q.\n", sourceName)
	}

	return nil
}

// List the sources.
type cmdSourceList struct {
	global *CmdGlobal

	flagFormat string
}

func (c *cmdSourceList) Command() *cobra.Command {
	cmd := &cobra.Command{}
	cmd.Use = "list"
	cmd.Short = "List available sources"
	cmd.Long = `Description:
  List the available sources
`

	cmd.RunE = c.Run
	cmd.Flags().StringVarP(&c.flagFormat, "format", "f", "table", `Format (csv|json|table|yaml|compact), use suffix ",noheader" to disable headers and ",header" to enable if demanded, e.g. csv,header`)
	cmd.PreRunE = func(cmd *cobra.Command, _ []string) error {
		return validateFlagFormat(cmd.Flag("format").Value.String())
	}

	return cmd
}

func (c *cmdSourceList) Run(cmd *cobra.Command, args []string) error {
	// Quick checks.
	exit, err := c.global.CheckArgs(cmd, args, 0, 0)
	if exit {
		return err
	}

	// Get the list of all sources.
	resp, _, err := c.global.doHTTPRequestV1("/sources", http.MethodGet, "recursion=1", nil)
	if err != nil {
		return err
	}

	sources := []api.Source{}

	err = responseToStruct(resp, &sources)
	if err != nil {
		return err
	}

	// Render the table.
	header := []string{"Name", "Type", "Endpoint", "Connectivity Status", "Syncing", "Username", "Trusted TLS Cert SHA256 Fingerprint"}
	data := [][]string{}

	for _, s := range sources {
		switch s.SourceType {
		case api.SOURCETYPE_NSX_T:
			fallthrough
		case api.SOURCETYPE_VMWARE:
			fallthrough
		case api.SOURCETYPE_VROPS:
			vmwareProperties := api.VMwareProperties{}
			err := json.Unmarshal(s.Properties, &vmwareProperties)
			if err != nil {
				return err
			}

			data = append(data, []string{s.Name, string(s.SourceType), vmwareProperties.Endpoint, string(vmwareProperties.ConnectivityStatus), strconv.FormatBool(s.Syncing), vmwareProperties.Username, vmwareProperties.TrustedServerCertificateFingerprint})
		default:
			return fmt.Errorf("Unsupported source type %s", s.SourceType)
		}
	}

	sort.Sort(util.SortColumnsNaturally(data))

	return util.RenderTable(cmd.OutOrStdout(), c.flagFormat, header, data, sources)
}

// Remove the source.
type cmdSourceRemove struct {
	global *CmdGlobal
}

func (c *cmdSourceRemove) Command() *cobra.Command {
	cmd := &cobra.Command{}
	cmd.Use = "remove <name>"
	cmd.Short = "Remove source"
	cmd.Long = `Description:
  Remove source
`

	cmd.RunE = c.Run

	return cmd
}

func (c *cmdSourceRemove) Run(cmd *cobra.Command, args []string) error {
	// Quick checks.
	exit, err := c.global.CheckArgs(cmd, args, 1, 1)
	if exit {
		return err
	}

	name := args[0]

	// Remove the source.
	_, _, err = c.global.doHTTPRequestV1("/sources/"+name, http.MethodDelete, "", nil)
	if err != nil {
		return err
	}

	cmd.Printf("Successfully removed source %q.\n", name)
	return nil
}

// Update the source.
type cmdSourceUpdate struct {
	global *CmdGlobal

	flagTrustedCAFile string
	diskFlags         vmwareDiskFlags
}

func (c *cmdSourceUpdate) Command() *cobra.Command {
	cmd := &cobra.Command{}
	cmd.Use = "update <name>"
	cmd.Short = "Update source"
	cmd.Long = `Description:
  Update source
`

	cmd.RunE = c.Run
	cmd.Flags().StringVar(&c.flagTrustedCAFile, "trusted-ca-file", "", "Path to a PEM encoded CA certificate bundle used to verify the source's TLS certificate")
	c.diskFlags.bind(cmd)

	return cmd
}

func (c *cmdSourceUpdate) Run(cmd *cobra.Command, args []string) error {
	// Quick checks.
	exit, err := c.global.CheckArgs(cmd, args, 1, 1)
	if exit {
		return err
	}

	name := args[0]

	// Get the existing source.
	resp, _, err := c.global.doHTTPRequestV1("/sources/"+name, http.MethodGet, "", nil)
	if err != nil {
		return err
	}

	src := api.Source{}

	err = responseToStruct(resp, &src)
	if err != nil {
		return err
	}

	var vmwareProperties api.VMwareProperties
	if src.SourceType == api.SOURCETYPE_VMWARE || src.SourceType == api.SOURCETYPE_NSX_T {
		err = json.Unmarshal(src.Properties, &vmwareProperties)
		if err != nil {
			return err
		}
	}

	err = c.diskFlags.apply(cmd, src.SourceType, &vmwareProperties)
	if err != nil {
		return err
	}

	// Prompt for updates, depending on the source type.
	origSourceName := ""
	newSourceName := ""
	switch src.SourceType {
	case api.SOURCETYPE_VROPS:
		origSourceName = src.Name
		src.Name, err = c.global.Asker.AskString("Source name [default="+src.Name+"]: ", src.Name, nil)
		if err != nil {
			return err
		}

		var properties api.VROpsProperties
		err = json.Unmarshal(src.Properties, &properties)
		if err != nil {
			return err
		}

		err = updateVROpsProperties(c.global.Asker, &properties)
		if err != nil {
			return err
		}

		if cmd.Flags().Changed("trusted-ca-file") {
			properties.TrustedServerCACertificates, err = readCACertificates(c.flagTrustedCAFile)
			if err != nil {
				return err
			}
		}

		src.Properties, err = json.Marshal(properties)
		if err != nil {
			return err
		}

		newSourceName = src.Name
	case api.SOURCETYPE_NSX_T:
		fallthrough
	case api.SOURCETYPE_VMWARE:
		origSourceName = src.Name

		src.Name, err = c.global.Asker.AskString("Source name [default="+src.Name+"]: ", src.Name, nil)
		if err != nil {
			return err
		}

		vmwareProperties.Endpoint, err = c.global.Asker.AskString("Endpoint [default="+vmwareProperties.Endpoint+"]: ", vmwareProperties.Endpoint, nil)
		if err != nil {
			return err
		}

		updateAuth, err := c.global.Asker.AskBool("Update configured authentication? (yes/no) [default=no]: ", "no")
		if err != nil {
			return err
		}

		if updateAuth {
			vmwareProperties.Username, err = c.global.Asker.AskString("Username: [default="+vmwareProperties.Username+"]: ", vmwareProperties.Username, nil)
			if err != nil {
				return err
			}

			vmwareProperties.Password, err = c.global.Asker.AskPasswordOnce("Password: ")
			if err != nil {
				return err
			}
		}

		importLimit := int64(vmwareProperties.ImportLimit)
		importLimit, err = c.global.Asker.AskInt(fmt.Sprintf("How many instances can be concurrently imported? [default=%d]: ", importLimit), 0, 1024, strconv.Itoa(int(importLimit)), nil)
		if err != nil {
			return err
		}

		vmwareProperties.ImportLimit = int(importLimit)

		connTimeoutStr := vmwareProperties.ConnectionTimeout.String()
		connTimeoutStr, err = c.global.Asker.AskString(fmt.Sprintf("Connection timeout for the source [default=%s]: ", connTimeoutStr), connTimeoutStr, nil)
		if err != nil {
			return err
		}

		connTimeout, err := api.ParseDuration(connTimeoutStr)
		if err != nil {
			return err
		}

		vmwareProperties.ConnectionTimeout = connTimeout

		importTimeoutStr := vmwareProperties.SyncTimeout.String()
		importTimeoutStr, err = c.global.Asker.AskString(fmt.Sprintf("VM import timeout for the source [default=%s]: ", importTimeoutStr), importTimeoutStr, nil)
		if err != nil {
			return err
		}

		importTimeout, err := api.ParseDuration(importTimeoutStr)
		if err != nil {
			return err
		}

		vmwareProperties.SyncTimeout = importTimeout

		dcPathStr := strings.Join(vmwareProperties.Datacenters, ",")
		dcPathStr, err = c.global.Asker.AskString(fmt.Sprintf("Comma-separated list of datacenters to import from [default=%s]: ", dcPathStr), dcPathStr, nil)
		if err != nil {
			return err
		}

		vmwareProperties.Datacenters = strings.Split(dcPathStr, ",")

		vmwareProperties.TrustedServerCertificateFingerprint, err = c.global.Asker.AskString("Manually-set trusted TLS cert SHA256 fingerprint ["+vmwareProperties.TrustedServerCertificateFingerprint+"]: ", vmwareProperties.TrustedServerCertificateFingerprint, validateSHA256Format)
		if err != nil {
			return err
		}

		if cmd.Flags().Changed("trusted-ca-file") {
			vmwareProperties.TrustedServerCACertificates, err = readCACertificates(c.flagTrustedCAFile)
			if err != nil {
				return err
			}
		}

		src.Properties, err = json.Marshal(vmwareProperties)
		if err != nil {
			return err
		}

		newSourceName = src.Name
	default:
		return fmt.Errorf("Unsupported source type %s; must be one of %q", src.SourceType, supportedSourceTypes)
	}

	// Update the source.
	content, err := json.Marshal(src.SourcePut)
	if err != nil {
		return err
	}

	resp, _, err = c.global.doHTTPRequestV1("/sources/"+origSourceName, http.MethodPut, "", content)
	if err != nil {
		return err
	}

	metadata := make(map[string]string)
	err = json.Unmarshal(resp.Metadata, &metadata)
	if err != nil {
		return err
	}

	connectivityStatus := api.ExternalConnectivityStatus(metadata["ConnectivityStatus"])

	if connectivityStatus == api.EXTERNALCONNECTIVITYSTATUS_TLS_CONFIRM_FINGERPRINT {
		return fmt.Errorf("Successfully updated source %q, but received an untrusted TLS server certificate with fingerprint %s. Please update the source to correct the issue.", newSourceName, metadata["certFingerprint"])
	} else if connectivityStatus != api.EXTERNALCONNECTIVITYSTATUS_OK {
		return fmt.Errorf("Successfully updated source %q, but connectivity check reported an issue: %s. Please update the source to correct the issue.", newSourceName, connectivityStatus)
	}

	cmd.Printf("Successfully updated source %q.\n", newSourceName)

	return nil
}

// readCACertificates reads a PEM encoded CA certificate bundle from the given path.
func readCACertificates(path string) ([]string, error) {
	if path == "" {
		return nil, nil
	}

	contents, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("Failed to read CA certificate file %q: %w", path, err)
	}

	return []string{string(contents)}, nil
}
