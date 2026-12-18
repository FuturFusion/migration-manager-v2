package api

import (
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/source"
)

const finalLoginBackoff = 2 * time.Minute

var powerLoginNow = time.Now

// The key contains the password. Keep it in memory and never log it.
type powerLoginKey struct {
	name string
	id   loginIdentity
}

func powerLoginKeyOf(src migration.Source) powerLoginKey {
	id, ok := loginIdentityOf(src)
	if !ok {
		return powerLoginKey{}
	}

	return powerLoginKey{name: src.Name, id: id}
}

type powerLoginWait struct {
	gen   uint64
	until time.Time
}

type powerLoginBudget struct {
	mu    sync.Mutex
	next  uint64
	waits map[powerLoginKey]powerLoginWait
}

// Parallel logins can start until one reports an unknown outcome.
func (b *powerLoginBudget) admit(key powerLoginKey) (uint64, time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()

	wait := b.waits[key]
	if powerLoginNow().Before(wait.until) {
		return wait.gen, wait.until
	}

	return wait.gen, time.Time{}
}

func (b *powerLoginBudget) observe(key powerLoginKey, gen uint64, instUUID uuid.UUID, err error) {
	if key.name == "" {
		return
	}

	if err == nil || source.LoginRefused(err) {
		// A parallel login may have started a new wait since admission.
		b.mu.Lock()
		if b.waits[key].gen == gen {
			delete(b.waits, key)
		}

		b.mu.Unlock()
		return
	}

	var login *source.LoginError
	if !errors.As(err, &login) {
		return
	}

	b.mu.Lock()
	now := powerLoginNow()
	for k, wait := range b.waits {
		if !now.Before(wait.until) {
			delete(b.waits, k)
		}
	}

	if b.waits == nil {
		b.waits = make(map[powerLoginKey]powerLoginWait)
	}

	b.next++
	until := now.Add(finalLoginBackoff)
	b.waits[key] = powerLoginWait{gen: b.next, until: until}
	b.mu.Unlock()

	slog.Warn("VMware login outcome unknown during final power check", slog.String("source", key.name), slog.String("uuid", instUUID.String()), slog.Time("retry_after", until.UTC()))
}
