package nbdcopy

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lxc/incus/v7/shared/subprocess"

	"github.com/FuturFusion/migration-manager/internal/migratekit/nbdkit"
	"github.com/FuturFusion/migration-manager/internal/migratekit/progress"
)

// Run copies source to destination; a cancelled ctx kills nbdcopy, and the progress reader is joined before Run returns.
func Run(ctx context.Context, message string, source string, destination string, size int64, requestSize int64, targetIsClean bool, diskName string, statusCallback func(string, bool)) error {
	log := slog.With(
		slog.String("command", "nbdcopy"),
		slog.String("source", source),
		slog.String("destination", destination),
	)

	progressRead, progressWrite, err := os.Pipe()
	if err != nil {
		return err
	}

	// The reader end is closed once, by the reader goroutine or by the fallback below.
	closeReader := sync.OnceFunc(func() { _ = progressRead.Close() })

	// The flush makes nbdcopy sync the destination before it exits; a failed sync is a failed copy.
	args := []string{
		"--progress=3",
		"--flush",
	}

	// A positive request size replaces the nbdcopy default (#183).
	if requestSize > 0 {
		args = append(args, fmt.Sprintf("--request-size=%d", requestSize))
	}

	args = append(args, source, destination)

	if targetIsClean {
		args = append(args, "--destination-is-zero")
	}

	cmd := exec.CommandContext(
		ctx,
		"nbdcopy",
		args...,
	)

	// Bound the wait for the output pipes after a kill.
	cmd.WaitDelay = 10 * time.Second

	stdout := bytes.Buffer{}
	stderr := bytes.Buffer{}
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	cmd.ExtraFiles = []*os.File{progressWrite}

	log.Info("Running command", slog.String("args", cmd.String()))
	defer func() {
		log.Debug("Command ended", slog.String("stdout", stdout.String()))
		if len(stderr.String()) > 0 {
			log.Error("Command errored", slog.String("stderr", stderr.String()))
		}
	}()

	err = cmd.Start()

	// Close the parent's copy of progressWrite
	// See: https://github.com/golang/go/issues/4261
	_ = progressWrite.Close()
	if err != nil {
		closeReader()
		return subprocess.NewRunError("nbdcopy", args, err, &stdout, &stderr)
	}

	bar := progress.DataProgressBar("Full copy", size)
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer closeReader()
		scanner := bufio.NewScanner(progressRead)
		for scanner.Scan() {
			progressParts := strings.Split(scanner.Text(), "/")
			progress, err := strconv.ParseInt(progressParts[0], 10, 64)
			if err != nil {
				log.Error("Error parsing progress: ", slog.Any("error", err))
				continue
			}

			bar.Set64(progress * size / 100)
			statusCallback(fmt.Sprintf("%s %q: %02.2f%% complete", message, diskName, float64(progress)), false)
		}

		if err := scanner.Err(); err != nil {
			log.Error("Error reading progress: ", slog.Any("error", err))
		}
	}()

	err = cmd.Wait()

	// A process that kept the progress pipe open must not hold Run; close the reader after a grace period.
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		closeReader()
		<-done
	}

	for _, output := range []*bytes.Buffer{&stdout, &stderr} {
		if nbdkit.ContainsLoginRefusal(output.String()) {
			output.Reset()
		}
	}

	if err != nil {
		return subprocess.NewRunError("nbdcopy", args, err, &stdout, &stderr)
	}

	return nil
}
