package event_count

import (
	"context"
	admin_common "github.com/OrisunLabs/Orisun/admin/slices/common"
	coreeventstore "github.com/OrisunLabs/Orisun/eventstore"
	l "github.com/OrisunLabs/Orisun/logging"
	"github.com/OrisunLabs/Orisun/orisun"
	"time"

	"github.com/goccy/go-json"
	"github.com/google/uuid"
)

const (
	projectorName             = "Event_Count_Projection"
	EventCountPubSubscription = "events-count"
)

func projectorNameForBoundary(boundary string) string {
	return projectorName + "__" + boundary
}

type EventCountReadModel struct {
	Count    int
	Boundary string
}

// AdvanceEventCount counts the event at position and moves the projector's
// checkpoint atomically. It reports false for an event that was already counted.
type AdvanceEventCount = func(ctx context.Context, boundary, projectorName string, position *orisun.Position) (count int, advanced bool, err error)

type SubscribeToEventCount = func(consumerName string, boundary string, ctx context.Context, stream *orisun.MessageHandler[EventCountReadModel]) error

type EventCountEventHandler struct {
	boundary                  string
	getProjectorLastPosition  admin_common.GetProjectorLastPositionType
	publishEventCountToPubSub admin_common.PublishToPubSubType
	advanceEventCount         AdvanceEventCount
	subscribeToEventStore     admin_common.SubscribeToEventStoreType
	logger                    l.Logger
}

func NewEventCountProjection(
	boundary string,
	getProjectorLastPosition admin_common.GetProjectorLastPositionType,
	publishEventCountToPubSub admin_common.PublishToPubSubType,
	advanceEventCount AdvanceEventCount,
	subscribeToEventStore admin_common.SubscribeToEventStoreType,
	logger l.Logger,
) *EventCountEventHandler {
	return &EventCountEventHandler{
		boundary:                  boundary,
		publishEventCountToPubSub: publishEventCountToPubSub,
		advanceEventCount:         advanceEventCount,
		subscribeToEventStore:     subscribeToEventStore,
		getProjectorLastPosition:  getProjectorLastPosition,
		logger:                    logger,
	}
}

func (p *EventCountEventHandler) Start(ctx context.Context) error {
	projectorName := projectorNameForBoundary(p.boundary)

	// Get last checkpoint
	pos, err := p.getProjectorLastPosition(ctx, projectorName)
	if err != nil {
		return err
	}

	var afterPosition *coreeventstore.Position
	if pos != nil {
		afterPosition = &coreeventstore.Position{
			CommitPosition:  pos.CommitPosition,
			PreparePosition: pos.PreparePosition,
		}
	}

	return p.subscribeToEventStore(
		ctx,
		coreeventstore.SubscribeRequest{
			Boundary:       p.boundary,
			SubscriberName: projectorName,
			AfterPosition:  afterPosition,
		},
		func(ctx context.Context, event coreeventstore.ReadEvent) error {
			for {
				if p.logger.IsDebugEnabled() {
					p.logger.Debugf("Receiving events for: %s", "events_count_projection")
				}

				if err := p.Project(ctx, event); err != nil {
					p.logger.Error("Error handling event: %v", err)

					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-time.After(5 * time.Second):
					}
					continue
				}
				return nil
			}
		},
	)
}

// Project counts one event. Delivery is at least once, so the count and the
// checkpoint advance together and a redelivered event is not counted again.
func (p *EventCountEventHandler) Project(ctx context.Context, event coreeventstore.ReadEvent) error {
	count, advanced, err := p.advanceEventCount(ctx, p.boundary, projectorNameForBoundary(p.boundary), &orisun.Position{
		CommitPosition:  event.Position.CommitPosition,
		PreparePosition: event.Position.PreparePosition,
	})
	if err != nil || !advanced {
		return err
	}

	marshaled, err := json.Marshal(EventCountReadModel{Count: count, Boundary: p.boundary})
	if err != nil {
		return err
	}
	eventId, err := uuid.NewV7()
	if err != nil {
		return err
	}
	// The stored count is authoritative; the message is only a hint that it moved.
	if err := p.publishEventCountToPubSub(ctx, &admin_common.PublishRequest{
		Id:      eventId.String(),
		Subject: EventCountPubSubscription,
		Data:    marshaled,
	}); err != nil {
		p.logger.Warnf("Failed to publish event count for boundary %s: %v", p.boundary, err)
	}
	return nil
}
