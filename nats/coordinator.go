package nats

import (
	"context"
	"fmt"
	"time"

	c "github.com/OrisunLabs/Orisun/config"
	l "github.com/OrisunLabs/Orisun/logging"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/nats-io/nats.go/jetstream"
)

const adminStreamName = "ORISUN-ADMIN"

// Coordinator implements orisun.Coordinator for every process that shares its
// NATS account: Core NATS carries commit hints, and JetStream holds leases and
// admin messages.
type Coordinator struct {
	*Runtime
	*JetStreamLockProvider
	*commitHints
	*adminMessages
}

var _ orisun.Coordinator = (*Coordinator)(nil)

// StartCoordinator starts or connects to NATS and coordinates through it.
// Close releases what it started. A subscription that receives no hint for
// idleThreshold checks for ones it may have missed.
func StartCoordinator(ctx context.Context, config c.NatsConfig, idleThreshold time.Duration, logger l.Logger, opts ...Option) (*Coordinator, error) {
	if idleThreshold <= 0 {
		return nil, fmt.Errorf("subscriptions require a positive notification idle threshold")
	}
	runtime, err := Start(ctx, config, logger, opts...)
	if err != nil {
		return nil, err
	}
	conn := runtime.JetStream.Conn()
	if conn == nil {
		runtime.Close()
		return nil, fmt.Errorf("coordination requires a NATS connection")
	}
	locks, err := NewJetStreamLockProvider(ctx, runtime.JetStream, logger)
	if err != nil {
		runtime.Close()
		return nil, fmt.Errorf("init lock provider: %w", err)
	}
	return &Coordinator{
		Runtime:               runtime,
		JetStreamLockProvider: locks,
		commitHints:           &commitHints{conn: conn, idleThreshold: idleThreshold, logger: logger},
		adminMessages:         &adminMessages{js: runtime.JetStream, logger: logger},
	}, nil
}

type adminMessages struct {
	js     jetstream.JetStream
	logger l.Logger
}

func (m *adminMessages) PublishAdminMessage(ctx context.Context, subject string, payload []byte) error {
	if err := m.ensureStream(ctx); err != nil {
		return err
	}
	res, err := m.js.Publish(ctx, adminStreamName+"."+subject, payload)
	if err != nil {
		m.logger.Errorf("Failed to publish to pubsub: %v", err)
		return err
	}
	if m.logger.IsDebugEnabled() {
		m.logger.Debugf("Published to jetstream: %v", res)
	}
	return nil
}

func (m *adminMessages) ensureStream(ctx context.Context) error {
	stream, err := m.js.Stream(ctx, adminStreamName)
	if err != nil && err.Error() != jetstream.ErrStreamNotFound.Error() {
		return fmt.Errorf("failed to subscribe: %v", err)
	}
	if stream != nil {
		return nil
	}
	stream, err = m.js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:              adminStreamName,
		Subjects:          []string{adminStreamName + ".>"},
		Storage:           jetstream.MemoryStorage,
		MaxConsumers:      -1, // Allow unlimited consumers
		MaxAge:            24 * time.Second,
		MaxMsgsPerSubject: 10,
	})
	if err != nil {
		return fmt.Errorf("failed to add stream: %v", err)
	}
	if m.logger.IsDebugEnabled() {
		m.logger.Debugf("stream info: %v", stream)
	}
	return nil
}
