//go:build !orisun_embedded

package orisun

import (
	"context"

	coreeventstore "github.com/OrisunLabs/Orisun/eventstore"
	"github.com/OrisunLabs/Orisun/internal/statuscode"
)

// ViewReader answers queries that name a view. See package views.
type ViewReader func(context.Context, coreeventstore.QueryRequest, coreeventstore.QueryHandler) error

// SetViewReader must be called before the store is used.
func (s *EventStore) SetViewReader(read ViewReader) { s.viewReader = read }

// Query reads matching events once, or continuously when the request follows.
// It returns nil after a read that does not follow.
func (s *EventStore) Query(ctx context.Context, request coreeventstore.QueryRequest, handler coreeventstore.QueryHandler) error {
	if handler == nil {
		return statuscode.New(statuscode.InvalidArgument, "query handler is required")
	}
	if request.View != nil {
		if s.viewReader == nil {
			return statuscode.New(statuscode.InvalidArgument, "this server cannot read views")
		}
		if err := s.RequireBoundaryActive(request.Boundary); err != nil {
			return err
		}
		return s.viewReader(ctx, request, handler)
	}
	if err := validateQueryRequest(request); err != nil {
		return err
	}
	if err := s.RequireBoundaryActive(request.Boundary); err != nil {
		return err
	}
	if request.LatestPerCriterion {
		return s.queryLatest(ctx, request, handler)
	}
	if !request.Follow {
		_, err := s.queryExisting(ctx, request, handler, func(context.Context) error { return nil })
		return err
	}
	return s.queryFollowing(ctx, request, handler)
}

func validateQueryRequest(request coreeventstore.QueryRequest) error {
	invalid := func(message string) error { return statuscode.New(statuscode.InvalidArgument, message) }
	descending := request.Direction == coreeventstore.DirectionDescending
	switch {
	case request.Boundary == "":
		return invalid("boundary is required")
	case !descending && request.Direction != coreeventstore.DirectionAscending:
		return invalid("unknown direction")
	case request.SubscriberName != "" && !request.Follow:
		return invalid("subscriber name requires follow")
	case request.Follow && (descending || request.Limit != 0 || request.LatestPerCriterion):
		return invalid("follow cannot be combined with descending order, limit, or latest per criterion")
	case request.LatestPerCriterion && (descending || request.Limit != 0 || request.AfterPosition != nil):
		return invalid("latest per criterion cannot be combined with descending order, limit, or a position")
	case request.LatestPerCriterion && len(request.Query.Criteria) == 0:
		return invalid("latest per criterion requires at least one criterion")
	}
	for _, criterion := range request.Query.Criteria {
		if request.LatestPerCriterion && len(criterion.Tags) == 0 {
			return invalid("latest per criterion requires every criterion to have a tag")
		}
	}
	return ValidateQuery(subscriptionQuery(request.Query))
}

func (s *EventStore) queryLatest(ctx context.Context, request coreeventstore.QueryRequest, handler coreeventstore.QueryHandler) error {
	criteria := make([]ReadCriterion, len(request.Query.Criteria))
	for i, criterion := range request.Query.Criteria {
		for _, tag := range criterion.Tags {
			criteria[i].Tags = append(criteria[i].Tags, ReadTag{Key: tag.Key, Value: tag.Value, Operator: tag.Operator})
		}
	}
	batch, err := s.getEventsFn.GetLatestByCriteria(ctx, LatestByCriteriaQuery{Boundary: request.Boundary, Criteria: criteria})
	if err != nil {
		return err
	}
	if len(batch.Matches) != len(criteria) {
		return statuscode.Errorf(statuscode.Internal, "latest result count %d does not match criterion count %d", len(batch.Matches), len(criteria))
	}
	for _, match := range batch.Matches {
		latest := coreeventstore.LatestCriterionMatch{Found: match.Found}
		if match.Found {
			latest.Event = neutralSubscriptionReadEvent(match.Event)
		}
		if err := handler(ctx, coreeventstore.QueryResponse{Latest: &latest}); err != nil {
			return err
		}
	}
	position := coreeventstore.Position{CommitPosition: batch.ContextCommitPosition, PreparePosition: batch.ContextPreparePosition}
	return handler(ctx, coreeventstore.QueryResponse{ContextPosition: &position})
}

// queryExisting delivers the events that exist, then their context position when
// it is known. It returns the position of the last event it read, or where it
// began if there was none.
func (s *EventStore) queryExisting(ctx context.Context, request coreeventstore.QueryRequest, handler coreeventstore.QueryHandler, check func(context.Context) error) (*Position, error) {
	pages := eventPages{retriever: s.getEventsFn, boundary: request.Boundary, query: subscriptionQuery(request.Query), cursor: subscriptionPosition(request.AfterPosition)}
	descending := request.Direction == coreeventstore.DirectionDescending
	if descending {
		pages.direction = Direction_DESC
	}
	var newest *Position
	delivered := uint32(0)
	for {
		if err := check(ctx); err != nil {
			return nil, err
		}
		count := DefaultReadBatchSize
		if remaining := request.Limit - delivered; request.Limit != 0 && remaining < count {
			count = remaining + 1 // The first row can be the cursor's own event.
		}
		batch, more, err := pages.read(ctx, count)
		if err != nil {
			return nil, err
		}
		for i := range batch {
			if err := check(ctx); err != nil {
				return nil, err
			}
			event := neutralSubscriptionReadEvent(batch[i])
			if err := handler(ctx, coreeventstore.QueryResponse{Event: &event}); err != nil {
				return nil, err
			}
			position := batch[i].position()
			pages.cursor = &position
			if !descending || newest == nil {
				newest = &position
			}
			if delivered++; delivered == request.Limit {
				return pages.cursor, nil
			}
		}
		if more {
			continue
		}
		if descending && request.AfterPosition != nil {
			return pages.cursor, nil
		}
		if newest == nil {
			// Nothing followed the cursor, so the newest match is at or before it,
			// unless one was saved since that read. That one must be delivered
			// before a position that covers it.
			latest := eventPages{retriever: s.getEventsFn, boundary: request.Boundary, query: pages.query, direction: Direction_DESC}
			batch, _, err := latest.read(ctx, 1)
			if err != nil {
				return nil, err
			}
			position := NotExistsPosition()
			if len(batch) > 0 {
				position = batch[0].position()
				if pages.cursor == nil || ComparePositions(&position, pages.cursor) == IsGreaterThan {
					continue
				}
			}
			newest = &position
		}
		position := coreeventstore.Position(*newest)
		return pages.cursor, handler(ctx, coreeventstore.QueryResponse{ContextPosition: &position})
	}
}

func (s *EventStore) queryFollowing(ctx context.Context, request coreeventstore.QueryRequest, handler coreeventstore.QueryHandler) error {
	if err := s.requireNotifications(); err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	checkLease := func(context.Context) error { return nil }
	if request.SubscriberName != "" {
		lease, err := s.acquireSubscriber(ctx, request.Boundary, request.SubscriberName)
		if err != nil {
			return err
		}
		defer lease.Release()
		ctx, checkLease = lease.Context(), lease.Check
	}
	check := func(ctx context.Context) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := s.RequireBoundaryActive(request.Boundary); err != nil {
			return err
		}
		return checkLease(ctx)
	}
	cursor, err := s.queryExisting(ctx, request, handler, check)
	if err != nil {
		return err
	}
	if cursor == nil {
		first := FirstPosition()
		cursor = &first
	}
	// Following reads the backend once it is registered for wake-ups, so events
	// saved between the two parts are not missed.
	var handlerErr error
	err = s.follow(ctx, request.Boundary, subscriptionQuery(request.Query), cursor, func(ctx context.Context, event coreeventstore.ReadEvent) error {
		handlerErr = handler(ctx, coreeventstore.QueryResponse{Event: &event})
		return handlerErr
	}, check)
	if handlerErr != nil {
		return handlerErr
	}
	return err
}
