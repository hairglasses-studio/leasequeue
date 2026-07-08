// Background expiry reaper for tranche reservations.
//
// The Registry's CleanExpired() method is the unit of work; this file just
// wraps it in a stoppable goroutine and structured logging so callers can
// run "fire-and-forget" cleanup without writing the same boilerplate
// scheduler in every operator.

package leasequeue

import (
	"context"
	"log/slog"
	"time"
)

// DefaultReaperInterval is the cadence the reaper uses when callers pass
// a non-positive interval. Chosen to be short relative to most TTLs (the
// initial fleet_reserve users will use 60s-300s holds) so an expired
// reservation is freed within ~30s of its TTL.
const DefaultReaperInterval = 30 * time.Second

// Reaper runs Registry.CleanExpired on a fixed cadence until its context
// is cancelled. Created via StartReaper; the returned Stop() blocks until
// the goroutine has fully exited so callers shutting down the server can
// rely on no more JSONL writes happening from the reaper after Stop.
type Reaper struct {
	registry *Registry
	interval time.Duration
	logger   *slog.Logger
	cancel   context.CancelFunc
	done     chan struct{}
}

// StartReaper kicks off a background goroutine that calls
// `registry.CleanExpired()` every `interval`. If `interval <= 0` the
// DefaultReaperInterval is used. If `logger` is nil, slog.Default() is
// used. The returned *Reaper exposes Stop() for graceful shutdown.
//
// The provided context controls the goroutine's lifetime: cancel ctx OR
// call Stop() to terminate the loop.
func StartReaper(ctx context.Context, registry *Registry, interval time.Duration, logger *slog.Logger) *Reaper {
	if registry == nil {
		// No-op reaper rather than nil-deref. Cheap defensive default.
		return &Reaper{done: closedDone()}
	}
	if interval <= 0 {
		interval = DefaultReaperInterval
	}
	if logger == nil {
		logger = slog.Default()
	}

	cctx, cancel := context.WithCancel(ctx)
	r := &Reaper{
		registry: registry,
		interval: interval,
		logger:   logger,
		cancel:   cancel,
		done:     make(chan struct{}),
	}
	go r.run(cctx)
	return r
}

// Stop signals the goroutine to exit and waits for it. Safe to call
// multiple times; subsequent calls are no-ops.
func (r *Reaper) Stop() {
	if r == nil {
		return
	}
	if r.cancel != nil {
		r.cancel()
	}
	if r.done != nil {
		<-r.done
	}
}

func (r *Reaper) run(ctx context.Context) {
	defer close(r.done)
	tick := time.NewTicker(r.interval)
	defer tick.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			n, err := r.registry.CleanExpired()
			if err != nil {
				r.logger.Error(
					"leasequeue: reaper clean failed",
					slog.String("path", r.registry.Path()),
					slog.String("err", err.Error()),
				)
				continue
			}
			if n > 0 {
				r.logger.Info(
					"leasequeue: reaper cleaned expired reservations",
					slog.String("path", r.registry.Path()),
					slog.Int("cleaned", n),
				)
			}
		}
	}
}

// closedDone returns an already-closed channel for the no-op reaper case
// so Stop()'s `<-r.done` returns immediately.
func closedDone() chan struct{} {
	c := make(chan struct{})
	close(c)
	return c
}
