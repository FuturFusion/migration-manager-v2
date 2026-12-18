package migration

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/FuturFusion/migration-manager/internal/transaction"
	"github.com/FuturFusion/migration-manager/shared/api"
)

var ErrSourceInActiveBatch = errors.New("cannot be modified because it is part of an active batch")

type sourceService struct {
	repo SourceRepo
}

var _ SourceService = &sourceService{}

func NewSourceService(repo SourceRepo) sourceService {
	return sourceService{
		repo: repo,
	}
}

func (s sourceService) Create(ctx context.Context, newSource Source) (Source, error) {
	err := newSource.SetDefaults()
	if err != nil {
		return Source{}, err
	}

	err = newSource.Validate()
	if err != nil {
		return Source{}, err
	}

	err = s.updateSourceConnectivity(ctx, &newSource)
	if err != nil {
		return Source{}, err
	}

	newSource.ID, err = s.repo.Create(ctx, newSource)
	if err != nil {
		return Source{}, err
	}

	return newSource, nil
}

func (s sourceService) GetAll(ctx context.Context, sourceTypes ...api.SourceType) (Sources, error) {
	return s.repo.GetAll(ctx, sourceTypes...)
}

func (s sourceService) GetAllNames(ctx context.Context, sourceTypes ...api.SourceType) ([]string, error) {
	return s.repo.GetAllNames(ctx, sourceTypes...)
}

func (s sourceService) GetByName(ctx context.Context, name string) (*Source, error) {
	if name == "" {
		return nil, fmt.Errorf("Source name cannot be empty: %w", ErrOperationNotPermitted)
	}

	return s.repo.GetByName(ctx, name)
}

// MarkLoginRefused records a failed automatic login without contacting the source again.
func (s sourceService) MarkLoginRefused(ctx context.Context, name string, original []byte) (bool, error) {
	return s.repo.MarkLoginRefused(ctx, name, original)
}

// PrepareUpdate validates a changed source and checks its connectivity. It calls the source, so it must run outside any
// transaction; Update then stores the result.
func (s sourceService) PrepareUpdate(ctx context.Context, newSource *Source) error {
	err := newSource.SetDefaults()
	if err != nil {
		return err
	}

	err = newSource.Validate()
	if err != nil {
		return err
	}

	// Reset connectivity status to trigger a scan on update.
	newSource.SetExternalConnectivityStatus(api.EXTERNALCONNECTIVITYSTATUS_UNKNOWN)

	// The check of an update has the same limit as the target check.
	ctx, cancel := context.WithTimeout(ctx, time.Second*30)
	defer cancel()

	return s.updateSourceConnectivity(ctx, newSource)
}

// CheckModifiable finishes its transaction before the caller tests connectivity.
func (s sourceService) CheckModifiable(ctx context.Context, name string, instanceService InstanceService) error {
	if instanceService == nil {
		return ErrOperationNotPermitted
	}

	return transaction.Do(ctx, func(ctx context.Context) error {
		_, err := s.canBeModified(ctx, name, instanceService)
		return err
	})
}

// Update stores a source that PrepareUpdate prepared. It makes no call to the source.
func (s sourceService) Update(ctx context.Context, name string, newSource *Source, instanceService InstanceService) error {
	return s.update(ctx, name, newSource, instanceService, false)
}

// UpdateCredentials stores a credential candidate that passed PrepareUpdate.
func (s sourceService) UpdateCredentials(ctx context.Context, name string, candidate *Source, instanceService InstanceService) error {
	if instanceService == nil || candidate == nil || candidate.SourceType != api.SOURCETYPE_VMWARE ||
		candidate.GetExternalConnectivityStatus() != api.EXTERNALCONNECTIVITYSTATUS_OK {
		return ErrOperationNotPermitted
	}

	return s.update(ctx, name, candidate, instanceService, true)
}

func (s sourceService) update(ctx context.Context, name string, newSource *Source, instanceService InstanceService, credentials bool) error {
	err := newSource.SetDefaults()
	if err != nil {
		return err
	}

	err = newSource.Validate()
	if err != nil {
		return err
	}

	return transaction.Do(ctx, func(ctx context.Context) error {
		monitoringName := newSource.Name
		if instanceService != nil {
			_, err := s.canBeModified(ctx, name, instanceService)
			if err != nil && (!credentials || !errors.Is(err, ErrSourceInActiveBatch)) {
				return fmt.Errorf("Unable to update source %q: %w", newSource.Name, err)
			}

			if credentials {
				stored, err := s.repo.GetByName(ctx, name)
				if err != nil {
					return err
				}

				expected, ok, err := CredentialCandidate(*stored, *newSource)
				if err != nil {
					return err
				}

				if !ok {
					return ErrOperationNotPermitted
				}

				expected.SetExternalConnectivityStatus(api.EXTERNALCONNECTIVITYSTATUS_OK)
				if !bytes.Equal(expected.Properties, newSource.Properties) {
					return ErrOperationNotPermitted
				}
			}

			if newSource.SourceType == api.SOURCETYPE_VROPS {
				monitoringName, err = s.vropsMonitoringSourceReplacement(ctx, name, *newSource)
				if err != nil {
					return err
				}
			}
		}

		err := s.repo.Update(ctx, name, *newSource)
		if err != nil {
			return err
		}

		if instanceService != nil && newSource.SourceType == api.SOURCETYPE_VROPS && name != monitoringName {
			return updateVROpsMonitoringSource(ctx, instanceService, name, monitoringName)
		}

		return nil
	})
}

func (s sourceService) DeleteByName(ctx context.Context, name string, instanceService InstanceService) error {
	if name == "" {
		return fmt.Errorf("Source name cannot be empty: %w", ErrOperationNotPermitted)
	}

	return transaction.Do(ctx, func(ctx context.Context) error {
		if instanceService != nil {
			src, err := s.repo.GetByName(ctx, name)
			if err != nil {
				return err
			}

			instances, err := s.canBeModified(ctx, name, instanceService)
			if err != nil {
				return fmt.Errorf("Unable to remove source %q: %w", name, err)
			}

			for _, instanceUUID := range instances {
				err = instanceService.DeleteByUUID(ctx, instanceUUID)
				if err != nil {
					return fmt.Errorf("Unable to remove instance %q for source %q: %w", instanceUUID.String(), name, err)
				}
			}

			if src.SourceType == api.SOURCETYPE_VROPS {
				err = updateVROpsMonitoringSource(ctx, instanceService, name, "")
				if err != nil {
					return err
				}
			}
		}

		return s.repo.DeleteByName(ctx, name)
	})
}

// canBeModified verifies whether the source with the given name can be modified, given its current instance states.
func (s sourceService) canBeModified(ctx context.Context, sourceName string, instanceService InstanceService) ([]uuid.UUID, error) {
	instances, err := instanceService.GetAllUUIDsBySource(ctx, sourceName)
	if err != nil {
		return nil, fmt.Errorf("Failed to get instances for source %q: %w", sourceName, err)
	}

	var activeErr error
	for _, instanceUUID := range instances {
		batches, err := instanceService.GetBatchesByUUID(ctx, instanceUUID)
		if err != nil {
			return nil, err
		}

		if len(batches) > 0 {
			for _, b := range batches {
				if activeErr == nil && b.Status != api.BATCHSTATUS_DEFINED && b.Status != api.BATCHSTATUS_FINISHED {
					activeErr = fmt.Errorf("Instance %q %w", instanceUUID, ErrSourceInActiveBatch)
				}
			}
		}
	}

	if activeErr != nil {
		return nil, activeErr
	}

	return instances, nil
}

func (s sourceService) updateSourceConnectivity(ctx context.Context, src *Source) error {
	// Skip if source already has good connectivity.
	if src.GetExternalConnectivityStatus() == api.EXTERNALCONNECTIVITYSTATUS_OK {
		return nil
	}

	if src.EndpointFunc == nil {
		return fmt.Errorf("Endpoint function not defined for Source %q", src.Name)
	}

	endpoint, err := src.EndpointFunc(src.ToAPI())
	if err != nil {
		return err
	}

	closer, ok := endpoint.(interface{ Close() })
	if ok {
		defer closer.Close()
	}

	// Do a basic connectivity check.
	status, untrustedCert := endpoint.DoBasicConnectivityCheck()

	if untrustedCert != nil {
		// Record the latest certificate so fingerprint confirmation also works after rotation.
		src.SetServerCertificate(untrustedCert)
	}

	if status == api.EXTERNALCONNECTIVITYSTATUS_TLS_CONFIRM_FINGERPRINT {
		// Need to wait for user to confirm if the fingerprint is trusted or not.
		src.SetExternalConnectivityStatus(status)
	} else if status != api.EXTERNALCONNECTIVITYSTATUS_OK {
		// Some other basic connectivity issue occurred.
		src.SetExternalConnectivityStatus(status)
	} else {
		// Basic connectivity is good, now test authentication.

		// Test the connectivity of this source.
		src.SetExternalConnectivityStatus(api.MapExternalConnectivityStatusToStatus(endpoint.Connect(ctx)))
	}

	return nil
}
