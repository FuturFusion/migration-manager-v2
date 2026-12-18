package vmware_nbdkit

import (
	"errors"
	"fmt"
	"math"

	"libguestfs.org/libnbd"

	"github.com/FuturFusion/migration-manager/internal/migratekit/importerr"
	"github.com/FuturFusion/migration-manager/internal/migratekit/nbdkit"
	"github.com/FuturFusion/migration-manager/internal/migratekit/rangecopy"
)

// markExportSizeError makes a source size refusal terminal for both copy paths.
func markExportSizeError(err error) error {
	var refusal *rangecopy.ExportSizeError
	if errors.As(err, &refusal) {
		return importerr.Mark(importerr.StagePlan, importerr.Terminal, err)
	}

	return err
}

// exportProbe holds the operations of one libnbd handle.
type exportProbe struct {
	connect func(string) error
	getSize func() (uint64, error)
	close   func() error
}

// newExportProbe creates the handle for a full copy. Tests replace it.
var newExportProbe = func() (exportProbe, error) {
	handle, err := libnbd.Create()
	if err != nil {
		return exportProbe{}, err
	}

	return exportProbe{
		connect: handle.ConnectUri,
		getSize: func() (uint64, error) {
			size, err := handle.GetSize()
			if err != nil {
				return 0, err
			}

			return uint64(size), nil
		},
		close: func() error {
			err := handle.Close()
			if err != nil {
				return err
			}

			return nil
		},
	}, nil
}

func redactConnectError(err error) error {
	if nbdkit.ContainsLoginRefusal(err.Error()) {
		return errors.New("Disk connection failed")
	}

	return err
}

// probeExportSize closes its connection before nbdcopy opens the same export.
func probeExportSize(uri string, capacity int64) (err error) {
	probe, err := newExportProbe()
	if err != nil {
		return importerr.Mark(importerr.StagePlan, importerr.Unknown, err)
	}

	defer func() {
		closeErr := probe.close()
		if closeErr != nil {
			closeErr = fmt.Errorf("Failed to close the export probe: %w", closeErr)
			err = errors.Join(err, importerr.Mark(importerr.StagePlan, importerr.Unknown, closeErr))
		}
	}()

	err = probe.connect(uri)
	if err != nil {
		return importerr.Mark(importerr.StageConnect, importerr.Unknown, redactConnectError(err))
	}

	size, err := probe.getSize()
	if err != nil {
		return sourceError(fmt.Errorf("Failed to get the export size: %w", err))
	}

	if size > math.MaxInt64 {
		return importerr.Mark(importerr.StagePlan, importerr.Terminal, fmt.Errorf("Export size %d is out of range", size))
	}

	return markExportSizeError(rangecopy.CheckExportSize(int64(size), capacity))
}
