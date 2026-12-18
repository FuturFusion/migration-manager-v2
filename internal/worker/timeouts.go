package worker

import (
	"time"

	internalUtil "github.com/FuturFusion/migration-manager/internal/util"
)

const (
	probeTimeout         = internalUtil.ProbeTimeout
	storageTimeout       = 2 * time.Minute
	clonePopulateTimeout = 30 * time.Second
	mountTimeout         = 5 * time.Minute
	cloneScriptTimeout   = 5 * time.Minute
	guestScriptTimeout   = 30 * time.Minute
	windowsInjectTimeout = 5 * time.Minute

	// Allow group escalation to finish before os/exec closes inherited pipes.
	commandTermGrace = 10 * time.Second
	commandWaitDelay = 15 * time.Second
)
