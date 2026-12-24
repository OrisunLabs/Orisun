//go:build !orisun_embedded

package orisun

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"errors"
	"sync"

	"github.com/stretchr/testify/require"
)

type controlledNotificationSignal struct {
	pending chan struct{}
	stopped atomic.Bool
}

func (s *controlledNotificationSignal) Wait(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-s.pending:
		return nil
	}
}
func (s *controlledNotificationSignal) Stop() { s.stopped.Store(true) }

func TestNotificationRelayPublishesHintsAndCoalescesSignals(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	signal := &controlledNotificationSignal{pending: make(chan struct{}, 1)}
	hints := &fakeNotificationPublisher{}
	result := make(chan error, 1)
	go func() {
		result <- relayBoundaryNotifications(ctx, hints, "orders", signal, noopLogger{})
	}()
	require.Eventually(t, func() bool { return hints.publishedCount() == 1 }, time.Second, time.Millisecond)
	// Queue a coalesced burst while the relay is idle.
	signal.pending <- struct{}{}
	require.Eventually(t, func() bool { return hints.publishedCount() == 2 }, time.Second, time.Millisecond)
	cancel()
	require.ErrorIs(t, <-result, context.Canceled)
	require.True(t, signal.stopped.Load())
	hints.mu.Lock()
	defer hints.mu.Unlock()
	require.Equal(t, []string{"orders", "orders"}, hints.published)
}

func TestNotificationRelayRetainsPendingHintAcrossPublishFailures(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	signal := &controlledNotificationSignal{pending: make(chan struct{}, 1)}
	hints := &fakeNotificationPublisher{failFirst: 2}
	result := make(chan error, 1)
	go func() {
		result <- relayBoundaryNotifications(ctx, hints, "orders", signal, noopLogger{})
	}()
	require.Eventually(t, func() bool { return hints.publishedCount() == 1 }, 2*time.Second, time.Millisecond)
	cancel()
	require.ErrorIs(t, <-result, context.Canceled)
	require.True(t, signal.stopped.Load())
	hints.mu.Lock()
	defer hints.mu.Unlock()
	require.Equal(t, 3, hints.attempts)
}

func TestNotificationRelayCancellationDuringPublishBackoff(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	signal := &controlledNotificationSignal{pending: make(chan struct{}, 1)}
	hints := &fakeNotificationPublisher{failFirst: 100}
	result := make(chan error, 1)
	go func() {
		result <- relayBoundaryNotifications(ctx, hints, "orders", signal, noopLogger{})
	}()
	require.Eventually(t, func() bool { hints.mu.Lock(); defer hints.mu.Unlock(); return hints.attempts > 0 }, time.Second, time.Millisecond)
	cancel()
	select {
	case err := <-result:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		t.Fatal("publish retry did not cancel")
	}
	require.True(t, signal.stopped.Load())
}

type fakeNotificationPublisher struct {
	mu        sync.Mutex
	attempts  int
	failFirst int
	published []string
}

func (p *fakeNotificationPublisher) PublishCommitHint(boundary string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.attempts++
	if p.attempts <= p.failFirst {
		return errors.New("unavailable")
	}
	p.published = append(p.published, boundary)
	return nil
}
func (p *fakeNotificationPublisher) publishedCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.published)
}

func TestNotificationManagerStopReleasesSignal(t *testing.T) {
	signal := &controlledNotificationSignal{pending: make(chan struct{}, 1)}
	manager := StartNotificationRelays(t.Context(), &fakeNotificationPublisher{}, func(string) EventSignal { return signal }, noopLogger{})
	require.NoError(t, manager.StartBoundary("orders"))
	require.Eventually(t, func() bool { return manager.hints.(*fakeNotificationPublisher).publishedCount() > 0 }, time.Second, time.Millisecond)
	manager.Stop()
	require.True(t, signal.stopped.Load())
	require.Error(t, manager.StartBoundary("orders"))
}

func TestNotificationManagerRequiresCommitSignals(t *testing.T) {
	require.Error(t, StartNotificationRelays(t.Context(), &fakeNotificationPublisher{}, nil, noopLogger{}).StartBoundary("orders"))
	require.Error(t, StartNotificationRelays(t.Context(), &fakeNotificationPublisher{}, func(string) EventSignal { return nil }, noopLogger{}).StartBoundary("orders"))
}
