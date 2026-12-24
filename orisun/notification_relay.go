//go:build !orisun_embedded

package orisun

import (
	"context"
	"fmt"
	"sync"
	"time"

	boundarymodel "github.com/OrisunLabs/Orisun/boundary"
	"github.com/OrisunLabs/Orisun/logging"
)

// GetNotificationSubjectName identifies transient boundary change hints.
func GetNotificationSubjectName(boundary string) string {
	return "ORISUN_NOTIFICATIONS___" + boundary + ".changed.v1"
}

type notificationPublisher interface{ Publish(string, []byte) error }

// BoundaryNotificationManager forwards this process's commit signals to NATS,
// which reaches subscriptions on every node. Every process relays only its own
// commits, so relays need no coordination. The manager deliberately has no
// event retriever or publisher-checkpoint dependency.
type BoundaryNotificationManager struct {
	ctx            context.Context
	cancel         context.CancelFunc
	conn           notificationPublisher
	signalProvider func(string) EventSignal
	logger         logging.Logger
	mu             sync.Mutex
	running        map[string]struct{}
	stopped        bool
	wg             sync.WaitGroup
}

func StartNotificationRelays(ctx context.Context, conn notificationPublisher, signalProvider func(string) EventSignal, logger logging.Logger) *BoundaryNotificationManager {
	relayCtx, cancel := context.WithCancel(ctx)
	return &BoundaryNotificationManager{ctx: relayCtx, cancel: cancel, conn: conn, signalProvider: signalProvider, logger: logger, running: make(map[string]struct{})}
}

func (m *BoundaryNotificationManager) StartBoundary(boundary string) error {
	if m == nil || m.ctx == nil || m.conn == nil || m.signalProvider == nil || m.logger == nil {
		return fmt.Errorf("boundary notification manager is not configured")
	}
	if err := boundarymodel.ValidateName(boundary); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.stopped || m.ctx.Err() != nil {
		return fmt.Errorf("boundary notification manager has stopped")
	}
	if _, exists := m.running[boundary]; exists {
		return nil
	}
	// Register before returning so every later commit on this process signals.
	signal := m.signalProvider(boundary)
	if signal == nil {
		return fmt.Errorf("nil notification signal for %s", boundary)
	}
	m.running[boundary] = struct{}{}
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		_ = relayBoundaryNotifications(m.ctx, m.conn, boundary, signal, m.logger)
	}()
	return nil
}

// Stop cancels relays and waits for their signals to be released.
func (m *BoundaryNotificationManager) Stop() {
	m.cancel()
	m.mu.Lock()
	m.stopped = true
	m.mu.Unlock()
	m.wg.Wait()
}

// relayBoundaryNotifications runs until its context ends.
func relayBoundaryNotifications(ctx context.Context, conn notificationPublisher, boundary string, signal EventSignal, logger logging.Logger) error {
	defer signal.Stop()
	backoff := Backoff{Base: 100 * time.Millisecond, Max: 2 * time.Second}
	for {
		// Publish once immediately on startup, then once per coalesced signal.
		// Retain pending work across publish failures without touching storage.
		for {
			err := conn.Publish(GetNotificationSubjectName(boundary), nil)
			if err == nil {
				backoff.Reset()
				break
			}
			logger.Warnf("Failed to publish boundary notification for %s: %v", boundary, err)
			if err := backoff.Wait(ctx); err != nil {
				return err
			}
		}
		if err := signal.Wait(ctx); err != nil {
			return err
		}
	}
}
