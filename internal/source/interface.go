package source

import (
	"context"
	"crypto/x509"
	"time"

	"github.com/google/uuid"

	"github.com/FuturFusion/migration-manager/internal/migratekit/nbdkit"
	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/shared/api"
)

//go:generate go run github.com/matryer/moq -fmt goimports -out mock_gen.go -rm . Source

// Source interface definition for all migration manager sources.
type Source interface {
	// Connects to the source, using any source-specific details when the object was created.
	//
	// Returns an error if unable to connect (unable to reach remote host, bad credentials, etc).
	Connect(ctx context.Context) error

	// Performs a basic HTTP connectivity test to the source.
	//
	// Returns a status flag indicating the status and if a TLS certificate error occurred a copy of the untrusted TLS certificate.
	DoBasicConnectivityCheck() (api.ExternalConnectivityStatus, *x509.Certificate)

	// Disconnects from the source.
	//
	// Returns an error if there was a problem disconnecting from the source.
	Disconnect(ctx context.Context) error

	// WithAdditionalRootCertificate accepts an additional certificate, which
	// is added to the default CertPool used to validate server certificates
	// while connecting to the Source using TLS.
	WithAdditionalRootCertificate(rootCert *x509.Certificate)

	// Returns whether currently connected to the source or not.
	IsConnected() bool

	// Timeout for connections to the source.
	Timeout() time.Duration

	// Returns the human-readable name for this source.
	GetName() string

	// -----------------------------------------------

	// Returns an array of all VMs available from the source, encoded as Instances.
	//
	// Returns an error if there is a problem fetching VMs or their properties.
	// Without a sourceSpecificIDs filter, VMs that the source lists but that cannot be imported give an
	// *IncompleteInventoryError, returned together with the instances, networks and warnings that were imported.
	GetAllVMs(ctx context.Context, sourceSpecificIDs ...string) (migration.Instances, migration.Networks, migration.Warnings, error)

	// Deletes a given snapshot, if it exists, from the VM with the instance UUID.
	//
	// Returns an error if there is a problem deleting the snapshot, or if no VM or more than one VM has the instance UUID.
	DeleteVMSnapshot(ctx context.Context, instUUID uuid.UUID, snapshotName string) error

	// Initiates a disk import cycle from the VM with the instance UUID to the locally running VM.
	//
	// Important: This should only be called from the migration manager worker, as it will attempt to
	// directly write to raw disk devices, overwriting any data that might already be present.
	//
	// Returns an error if there is a problem importing the disk(s), or if no VM or more than one VM has the instance UUID.
	ImportDisks(ctx context.Context, instUUID uuid.UUID, library nbdkit.DiskLibrary, disks []api.InstancePropertiesDisk, statusCallback func(string, bool)) error

	// GetVMHosts returns the host that each of the given VMs runs on, keyed by the source specific ID of the VM.
	// VMs that no longer exist or have no host are left out.
	//
	// Returns an error if there is a problem reading the hosts from the source.
	GetVMHosts(ctx context.Context, sourceSpecificIDs []string) (map[string]string, error)

	// IsRunning returns whether the VM with the instance UUID is running.
	IsRunning(ctx context.Context, instUUID uuid.UUID) (bool, error)

	// Powers off the VM with the instance UUID.
	//
	// Returns an error if there was a problem shutting down the VM, or if no VM or more than one VM has the instance UUID.
	PowerOffVM(ctx context.Context, instUUID uuid.UUID) error

	// Powers on the VM with the instance UUID.
	//
	// Returns an error if there was a problem starting the VM, or if no VM or more than one VM has the instance UUID.
	PowerOnVM(ctx context.Context, instUUID uuid.UUID) error

	// Dump source data.
	Dump(ctx context.Context) error

	// Dump raw properties for a single VM, identified by its UUID.
	DumpVM(ctx context.Context, id uuid.UUID) (RawVMwareVM, error)

	// -----------------------------------------------

	// VerifyBackgroundImport checks each supported disk for each VM to verify whether background import is supported, returning the list of UUIDs that fail the check.
	VerifyBackgroundImport(ctx context.Context, instances migration.Instances) (migration.Instances, error)

	// GetBackgroundImport returns the background import support property of an instance by its UUID.
	GetBackgroundImport(ctx context.Context, instUUID uuid.UUID) (bool, error)

	// EnableBackgroundImport enables background import support for the instance by its UUID.
	EnableBackgroundImport(ctx context.Context, instUUID uuid.UUID) error
}
