package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"

	"github.com/lxc/incus/v7/shared/util"
	"github.com/spf13/cobra"
	"golang.org/x/sys/unix"

	"github.com/FuturFusion/migration-manager/cmd/migration-manager-worker/internal/worker"
	internalUtil "github.com/FuturFusion/migration-manager/internal/util"
)

type cmdWorker struct {
	global *cmdGlobal
}

func (c *cmdWorker) Command() *cobra.Command {
	cmd := &cobra.Command{}
	cmd.Use = "migration-manager-worker"
	cmd.Short = "The migration manager worker"
	cmd.Long = `Description:
  The migration manager worker

  This is the migration manager worker that is run within a new Incus VM.
`
	cmd.RunE = c.Run

	return cmd
}

func (c *cmdWorker) Run(cmd *cobra.Command, args []string) error {
	if len(args) > 1 || (len(args) == 1 && args[0] != "migration-manager-worker" && args[0] != "") {
		return fmt.Errorf("unknown command \"%s\" for \"%s\"", args[0], cmd.CommandPath())
	}

	if os.Geteuid() != 0 {
		return fmt.Errorf("This tool must be run as root")
	}

	if !util.PathExists("/dev/virtio-ports/org.linuxcontainers.incus") {
		return fmt.Errorf("This tool is designed to be run within an Incus VM")
	}

	if !util.PathExists("/dev/incus/sock") {
		return fmt.Errorf("Unable to find Incus socket")
	}

	chIgnore := make(chan os.Signal, 1)
	signal.Notify(chIgnore, unix.SIGHUP)

	// A shutdown signal also ends the start-up check of the worker.
	rootCtx, stop := signal.NotifyContext(context.Background(),
		unix.SIGPWR,
		unix.SIGINT,
		unix.SIGQUIT,
		unix.SIGTERM,
	)
	defer stop()

	client := internalUtil.UnixHTTPClient("/dev/incus/sock")
	w, err := worker.NewWorker(rootCtx, client, c.global.flagLogFile)
	if err != nil {
		return err
	}

	ctx, shutdown := context.WithCancel(rootCtx)
	defer shutdown()
	stopLogs := w.StartLogForwarding(ctx)
	defer stopLogs()

	return runWorker(rootCtx, shutdown, func() { w.Run(ctx) }, w.Interrupted)
}

// runWorker runs the worker until it ends or rootCtx is cancelled, and then waits for it. It returns an error when the
// shutdown interrupted an import, so that the process exits with code 1 and systemd starts it again.
func runWorker(rootCtx context.Context, shutdown context.CancelFunc, run func(), interrupted func() bool) error {
	shutdownCompleted := make(chan struct{})
	go func() {
		defer close(shutdownCompleted)
		run()
	}()

	// Handle the shutdown signal once, then only wait for the worker to finish.
	select {
	case <-rootCtx.Done():
		slog.Info("Shutting down")
		shutdown()
		<-shutdownCompleted
	case <-shutdownCompleted:
	}

	if interrupted() {
		return errors.New("The worker was stopped during an import")
	}

	return nil
}
