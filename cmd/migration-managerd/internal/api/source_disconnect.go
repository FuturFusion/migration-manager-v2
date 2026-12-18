package api

import (
	"context"
	"log/slog"
	"time"

	"github.com/FuturFusion/migration-manager/internal/logger"
	"github.com/FuturFusion/migration-manager/internal/source"
)

// disconnectSource logs out of a connected source, also when ctx has ended, so that vCenter does not keep the session
// until its idle timeout. A failure is logged and does not change the result of the operation.
func disconnectSource(ctx context.Context, s source.Source, what string) {
	logoutCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), min(s.Timeout(), 10*time.Second))
	defer cancel()

	err := s.Disconnect(logoutCtx)
	if err != nil {
		slog.Warn("Failed to log out of the source", slog.String("after", what), logger.Err(err))
	}
}
