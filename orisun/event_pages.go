//go:build !orisun_embedded

package orisun

import (
	"context"
	"fmt"

	"github.com/OrisunLabs/Orisun/internal/statuscode"
)

// eventPages reads matching events in order, one bounded page at a time. The
// caller moves the cursor past each event once it has handled that event.
type eventPages struct {
	retriever EventsRetriever
	boundary  string
	query     *Query
	direction Direction
	cursor    *Position
}

// read returns the events that follow the cursor and whether more may exist.
// The backend includes the cursor's own event, so count must be at least two
// when there is a cursor, or the read could never advance.
func (p *eventPages) read(ctx context.Context, count uint32) (ReadEventBatch, bool, error) {
	req := &GetEventsRequest{Boundary: p.boundary, Query: p.query, Direction: p.direction, Count: count}
	if p.cursor != nil {
		cursor := *p.cursor
		req.FromPosition = &cursor
	}
	batch, err := p.retriever.GetBatch(ctx, req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, false, ctx.Err()
		}
		return nil, false, statuscode.Errorf(statuscode.Internal, "failed to get subscription events: %v", err)
	}
	// The whole page is checked before any of it is delivered.
	if err := p.validate(batch, count); err != nil {
		return nil, false, statuscode.Errorf(statuscode.Internal, "invalid subscription batch: %v", err)
	}
	more := len(batch) == int(count)
	if p.cursor != nil && len(batch) > 0 && batch[0].position() == *p.cursor {
		batch = batch[1:]
	}
	return batch, more, nil
}

// Criteria evaluation belongs entirely to the backend; only positions are
// inspected here.
func (p *eventPages) validate(batch ReadEventBatch, count uint32) error {
	if len(batch) > int(count) {
		return fmt.Errorf("backend returned %d events for limit %d", len(batch), count)
	}
	previous := p.cursor
	for i := range batch {
		position := batch[i].position()
		if previous != nil && !p.follows(position, *previous) && (i != 0 || position != *previous) {
			return fmt.Errorf("non-advancing position at batch index %d", i)
		}
		previous = &position
	}
	return nil
}

func (p *eventPages) follows(position, previous Position) bool {
	if p.direction == Direction_DESC {
		position, previous = previous, position
	}
	return ComparePositions(&position, &previous) == IsGreaterThan
}

// VisitEvents visits every matching event after a position, or from the first
// one if after is nil, in order.
func VisitEvents(ctx context.Context, retriever EventsRetriever, boundary string, query *Query, after *Position, visit func(ReadEvent) error) error {
	pages := eventPages{retriever: retriever, boundary: boundary, query: query, direction: Direction_ASC, cursor: after}
	for {
		batch, more, err := pages.read(ctx, DefaultReadBatchSize)
		if err != nil {
			return err
		}
		for i := range batch {
			if err := visit(batch[i]); err != nil {
				return err
			}
			position := batch[i].position()
			pages.cursor = &position
		}
		if !more {
			return nil
		}
	}
}

func (e *ReadEvent) position() Position {
	return Position{CommitPosition: e.CommitPosition, PreparePosition: e.PreparePosition}
}
