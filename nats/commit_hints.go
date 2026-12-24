package nats

import (
	"context"
	"sync"
	"time"

	l "github.com/OrisunLabs/Orisun/logging"
	"github.com/OrisunLabs/Orisun/orisun"
	natsgo "github.com/nats-io/nats.go"
)

// CommitHintSubject identifies transient boundary change hints.
func CommitHintSubject(boundary string) string {
	return "ORISUN_NOTIFICATIONS___" + boundary + ".changed.v1"
}

// commitHints carries empty hints over Core NATS, which can drop them. Each
// watcher therefore pings its own subject at startup, after a reconnect, and
// when it has received nothing for idleThreshold.
type commitHints struct {
	conn          *natsgo.Conn
	idleThreshold time.Duration
	logger        l.Logger
}

func (h *commitHints) PublishCommitHint(boundary string) error {
	return h.conn.Publish(CommitHintSubject(boundary), nil)
}

func (h *commitHints) listen(ctx context.Context, boundary string, wake func()) (*natsgo.Subscription, error) {
	subscription, err := h.conn.Subscribe(CommitHintSubject(boundary), func(*natsgo.Msg) { wake() })
	if err != nil {
		return nil, err
	}
	setupCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := h.conn.FlushWithContext(setupCtx); err != nil {
		_ = subscription.Unsubscribe()
		return nil, err
	}
	return subscription, nil
}

func (h *commitHints) WatchCommitHints(ctx context.Context, boundary string, wake func()) {
	activity := newHintActivity()
	onHint := func() { activity.received(time.Now()); wake() }
	// Core NATS restores subscriptions automatically after connection recovery.
	// Watch status without replacing the connection's application callbacks.
	connected := h.conn.StatusChanged(natsgo.CONNECTED)
	defer h.conn.RemoveStatusListener(connected)
	backoff := orisun.Backoff{Base: 100 * time.Millisecond, Max: 5 * time.Second}
	var listener *natsgo.Subscription
	for ctx.Err() == nil {
		var err error
		listener, err = h.listen(ctx, boundary, onHint)
		if err == nil {
			break
		}
		if ctx.Err() != nil {
			return
		}
		h.logger.Warnf("Subscription notification registration failed for %s: %v", boundary, err)
		if err := backoff.Wait(ctx); err != nil {
			return
		}
	}
	if listener == nil {
		return
	}
	defer listener.Unsubscribe()
	// Startup, reconnect, and idle recovery all publish the same hint. Only
	// listener receipt records activity and wakes the subscription.
	ping := func() {
		if ctx.Err() != nil {
			return
		}
		if err := h.PublishCommitHint(boundary); err != nil {
			h.logger.Warnf("Subscription notification ping failed for %s: %v", boundary, err)
		}
	}
	ping()
	timer := time.NewTimer(h.idleThreshold)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-activity.changed:
			timer.Reset(activity.remaining(time.Now(), h.idleThreshold))
		case <-timer.C:
			remaining := activity.remaining(time.Now(), h.idleThreshold)
			if remaining > 0 {
				timer.Reset(remaining)
				continue
			}
			ping()
			// Do not advance lastReceived on publish: receipt is the liveness signal.
			timer.Reset(h.idleThreshold)
		case _, ok := <-connected:
			if !ok {
				connected = nil
				continue
			}
			ping()
		}
	}
}

// hintActivity belongs to each watcher, even when many share one boundary.
// time.Time preserves monotonic elapsed time across wall-clock adjustments.
type hintActivity struct {
	mu           sync.Mutex
	lastReceived time.Time
	changed      chan struct{}
}

func newHintActivity() *hintActivity {
	return &hintActivity{lastReceived: time.Now(), changed: make(chan struct{}, 1)}
}

func (a *hintActivity) received(now time.Time) {
	a.mu.Lock()
	a.lastReceived = now
	a.mu.Unlock()
	select {
	case a.changed <- struct{}{}:
	default:
	}
}

func (a *hintActivity) remaining(now time.Time, threshold time.Duration) time.Duration {
	a.mu.Lock()
	elapsed := now.Sub(a.lastReceived)
	a.mu.Unlock()
	if elapsed >= threshold {
		return 0
	}
	return threshold - elapsed
}
