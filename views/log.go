package views

import (
	"context"

	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/OrisunLabs/Orisun/rules"
)

func positionOf(event orisun.ReadEvent) orisun.Position {
	return orisun.Position{CommitPosition: event.CommitPosition, PreparePosition: event.PreparePosition}
}

func ofTypes(eventTypes []string) *orisun.Query {
	query := &orisun.Query{}
	for _, eventType := range eventTypes {
		query.Criteria = append(query.Criteria, &orisun.Criterion{Tags: []*orisun.Tag{{Key: orisun.EventTypeKey, Value: eventType}}})
	}
	return query
}

// followed selects the events that can change a view.
func followed(view *rules.View) *orisun.Query { return ofTypes(view.EventTypes()) }

func latest(ctx context.Context, events orisun.EventsRetriever, boundary string, eventTypes []string, tag orisun.ReadTag) (*orisun.ReadEvent, error) {
	criteria := make([]orisun.ReadCriterion, len(eventTypes))
	for i, eventType := range eventTypes {
		criteria[i].Tags = []orisun.ReadTag{{Key: orisun.EventTypeKey, Value: eventType}, tag}
	}
	batch, err := events.GetLatestByCriteria(ctx, orisun.LatestByCriteriaQuery{Boundary: boundary, Criteria: criteria})
	if err != nil {
		return nil, err
	}
	var newest *orisun.ReadEvent
	for i := range batch.Matches {
		if match := &batch.Matches[i]; match.Found && (newest == nil || match.Event.PreparePosition > newest.PreparePosition) {
			newest = &match.Event
		}
	}
	return newest, nil
}

// scan visits every event of some types in order, and returns the position of
// the last one.
func scan(ctx context.Context, events orisun.EventsRetriever, boundary string, eventTypes []string, visit func(orisun.ReadEvent) error) (orisun.Position, error) {
	from, last := orisun.FirstPosition(), orisun.NotExistsPosition()
	for {
		batch, err := events.GetBatch(ctx, &orisun.GetEventsRequest{
			Boundary: boundary, Query: ofTypes(eventTypes), FromPosition: &from, Count: orisun.DefaultReadBatchSize, Direction: orisun.Direction_ASC,
		})
		if err != nil {
			return last, err
		}
		for _, event := range batch {
			if positionOf(event) == last {
				continue // pages include the event that they start from
			}
			if err := visit(event); err != nil {
				return last, err
			}
			last = positionOf(event)
		}
		if len(batch) < int(orisun.DefaultReadBatchSize) {
			return last, nil
		}
		from = last
	}
}
