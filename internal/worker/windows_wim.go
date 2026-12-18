package worker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/lxc/distrobuilder/v3/shared"
	"github.com/lxc/distrobuilder/v3/windows"
)

type wimOps struct {
	windowsCommands
	inject func(target, drivers string) error
}

// Match distrobuilder's private WIM copy rule while retaining its public driver and registry routing.
func stageWIMDrivers(ctx context.Context, cacheDir, media, version, architecture string) (string, error) {
	staged, err := os.MkdirTemp(cacheDir, "wim-drivers-")
	if err != nil {
		return "", err
	}

	for driver := range windows.Drivers {
		rel := filepath.Join(driver, version, architecture)
		err = shared.CopyDir(filepath.Join(media, rel), filepath.Join(staged, rel), func(path string) bool {
			return ctx.Err() != nil || strings.EqualFold(filepath.Ext(path), ".pdb")
		})
		if err != nil || ctx.Err() != nil {
			return "", fmt.Errorf("Failed to stage %q: %w", rel, errors.Join(err, ctx.Err(), os.RemoveAll(staged)))
		}
	}

	return staged, nil
}

func injectProtectedWIM(ctx context.Context, ops wimOps, wim string, info windows.WimInfo, cacheDir, media, version, architecture string) (err error) {
	staged, err := stageWIMDrivers(ctx, cacheDir, media, version, architecture)
	if err != nil {
		return err
	}

	defer func() { err = errors.Join(err, os.RemoveAll(staged)) }()

	parent := filepath.Join(cacheDir, "wim")
	err = os.MkdirAll(parent, 0o700)
	if err != nil {
		return err
	}

	for index := 1; index <= info.ImageCount(); index++ {
		err = modifyProtectedWIMIndex(ctx, ops, wim, index, parent, staged)
		if err != nil {
			return fmt.Errorf("Failed to modify index %d=%s of %q (%d earlier indices committed): %w", index, info.Name(index), filepath.Base(wim), index-1, err)
		}
	}

	return ctx.Err()
}

func modifyProtectedWIMIndex(ctx context.Context, ops wimOps, wim string, index int, parent, staged string) (err error) {
	if ctx.Err() != nil {
		return ctx.Err()
	}

	number := strconv.Itoa(index)
	target, err := os.MkdirTemp(parent, number+"-")
	if err != nil {
		return err
	}

	staging, err := os.MkdirTemp(filepath.Dir(parent), "wim-staging-")
	if err != nil {
		return errors.Join(err, os.Remove(target))
	}

	m := ops.newMount(winWIM, target)
	m.index = index
	committed := false
	defer func() { finishWIMIndex(ctx, &err, m, staging, committed) }()

	_, err = m.acquire(ctx, func(ctx context.Context) (string, error) {
		return ops.run(ctx, "wimlib-imagex", "mountrw", wim, number, target, "--allow-other", "--staging-dir="+staging)
	})
	if err != nil {
		return err
	}

	err = ops.inject(target, staged)
	if err != nil || ctx.Err() != nil {
		return errors.Join(err, ctx.Err())
	}

	_, err = m.verify()
	if err != nil || ctx.Err() != nil {
		return fmt.Errorf("Windows %s mount %q attempt %d: %w", m.kind, m.target, m.attempt, errors.Join(err, ctx.Err()))
	}

	// The commit has its own budget: a cancellation must not interrupt it, nor make a completed commit look failed.
	commitCtx, cancelCommit := context.WithTimeout(context.WithoutCancel(ctx), windowsInjectTimeout)
	_, err = ops.run(commitCtx, "wimlib-imagex", "unmount", target, "--commit")
	cancelCommit()
	if err != nil {
		return fmt.Errorf("Failed to commit %q: %w", target, errors.Join(err, ctx.Err()))
	}

	committed = true
	err = runRelease(ctx, storageTimeout, func(ctx context.Context) error {
		return m.waitAbsent(ctx, m.sleep)
	})
	return errors.Join(err, ctx.Err())
}

func finishWIMIndex(ctx context.Context, result *error, m *windowsMount, staging string, committed bool) {
	// A committed index is never discarded. A mount that stays listed after its commit keeps its target and staging.
	if m.armed && !committed {
		finishRelease(ctx, result, "WinRE index "+m.target, storageTimeout, func(ctx context.Context) error {
			present, err := m.owned(true)
			if err != nil {
				return err
			}

			if present {
				_, err = m.run(ctx, "wimlib-imagex", "unmount", m.target)
			}

			return errors.Join(err, m.waitAbsent(ctx, m.sleep))
		})
	}

	// Never walk a mount target or remove staging data while its release is uncertain.
	if !m.armed {
		*result = errors.Join(*result, os.Remove(m.target), os.RemoveAll(staging))
	}
}
