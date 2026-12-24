// Package local coordinates a single server process without a network. It must
// only be used when no other process serves the same store: two processes would
// each grant the same lease and would not wake each other's subscriptions.
package local

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/OrisunLabs/Orisun/orisun"
)

// lockWait lets a reconnecting subscriber take over from its previous stream,
// which may still be finishing a delivery.
const lockWait = time.Second

// Coordinator implements orisun.Coordinator in memory. Leases cannot expire, so
// they need no renewal.
type Coordinator struct {
	lockWait      time.Duration
	idleThreshold time.Duration

	mu       sync.Mutex
	leases   map[string]*lease
	watchers map[string]map[*watcher]struct{}
}

var _ orisun.Coordinator = (*Coordinator)(nil)

// NewCoordinator returns a coordinator whose watchers check for missed commits
// after idleThreshold without a hint.
func NewCoordinator(idleThreshold time.Duration) (*Coordinator, error) {
	if idleThreshold <= 0 {
		return nil, fmt.Errorf("subscriptions require a positive notification idle threshold")
	}
	return &Coordinator{
		lockWait:      lockWait,
		idleThreshold: idleThreshold,
		leases:        make(map[string]*lease),
		watchers:      make(map[string]map[*watcher]struct{}),
	}, nil
}

// AcquireLock grants a name to one holder until it calls Release. Cancelling
// ctx ends the lease's context but does not free the name, so a replacement can
// never overlap a holder that is still stopping.
func (c *Coordinator) AcquireLock(ctx context.Context, lockName string) (orisun.LockLease, error) {
	timeout := time.NewTimer(c.lockWait)
	defer timeout.Stop()
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		c.mu.Lock()
		held := c.leases[lockName]
		if held == nil {
			leaseCtx, cancel := context.WithCancel(ctx)
			acquired := &lease{coordinator: c, name: lockName, ctx: leaseCtx, cancel: cancel, released: make(chan struct{})}
			c.leases[lockName] = acquired
			c.mu.Unlock()
			return acquired, nil
		}
		c.mu.Unlock()
		select {
		case <-held.released:
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-timeout.C:
			return nil, fmt.Errorf("lock %s is held by another subscriber", lockName)
		}
	}
}

type lease struct {
	coordinator *Coordinator
	name        string
	ctx         context.Context
	cancel      context.CancelFunc
	released    chan struct{}
	once        sync.Once
}

func (l *lease) Context() context.Context { return l.ctx }

func (l *lease) Check(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return l.ctx.Err()
}

func (l *lease) Release() {
	l.once.Do(func() {
		l.cancel()
		l.coordinator.mu.Lock()
		delete(l.coordinator.leases, l.name)
		l.coordinator.mu.Unlock()
		close(l.released)
	})
}

type watcher struct {
	wake func()
	idle *time.Timer
}

func (c *Coordinator) PublishCommitHint(boundary string) error {
	// Holding the lock while waking lets WatchCommitHints promise that wake is
	// not running once it returns.
	c.mu.Lock()
	defer c.mu.Unlock()
	for w := range c.watchers[boundary] {
		w.wake()
		w.idle.Reset(c.idleThreshold)
	}
	return nil
}

func (c *Coordinator) WatchCommitHints(ctx context.Context, boundary string, wake func()) {
	w := &watcher{wake: wake, idle: time.NewTimer(c.idleThreshold)}
	defer w.idle.Stop()
	c.mu.Lock()
	if c.watchers[boundary] == nil {
		c.watchers[boundary] = make(map[*watcher]struct{})
	}
	c.watchers[boundary][w] = struct{}{}
	wake()
	c.mu.Unlock()

	defer c.unregister(boundary, w)
	for {
		select {
		case <-ctx.Done():
			return
		case <-w.idle.C:
			wake()
			w.idle.Reset(c.idleThreshold)
		}
	}
}

func (c *Coordinator) unregister(boundary string, w *watcher) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.watchers[boundary], w)
	if len(c.watchers[boundary]) == 0 {
		delete(c.watchers, boundary)
	}
}

// PublishAdminMessage discards the message. Admin messages exist for other
// processes on the same network, and a local coordinator reaches none.
func (c *Coordinator) PublishAdminMessage(ctx context.Context, _ string, _ []byte) error {
	return ctx.Err()
}

// HealthCheck always succeeds: coordination has no dependency that can fail.
func (c *Coordinator) HealthCheck(ctx context.Context) error { return ctx.Err() }

// Close does nothing; the coordinator owns no resources.
func (c *Coordinator) Close() {}
