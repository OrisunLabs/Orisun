//go:build !orisun_embedded

package orisun

import (
	"context"

	coreeventstore "github.com/OrisunLabs/Orisun/eventstore"
	"github.com/OrisunLabs/Orisun/internal/statuscode"
)

// subscriptionDrain owns delivery progress. Only its reader goroutine may call
// drain or run; notification receivers may only call wake.
type subscriptionDrain struct {
	eventPages
	handler     coreeventstore.EventHandler
	check       func(context.Context) error
	initialized bool
	pending     chan struct{}
}

func newSubscriptionDrain(retriever EventsRetriever, boundary string, query *Query, after *Position, handler coreeventstore.EventHandler, check func(context.Context) error) *subscriptionDrain {
	d := &subscriptionDrain{eventPages: eventPages{retriever: retriever, boundary: boundary, query: query}, handler: handler, check: check, pending: make(chan struct{}, 1)}
	if after != nil {
		cursor := *after
		d.cursor = &cursor
		d.initialized = true
	}
	return d
}

func (d *subscriptionDrain) wake() {
	select {
	case d.pending <- struct{}{}:
	default:
	}
}

// run reads only after a received notification records a wake-up.
func (d *subscriptionDrain) run(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-d.pending:
		}
		// Consume the wake-up before reading. A hint arriving during a read
		// stays pending, even if that read returns an empty stable view.
		if err := d.drain(ctx); err != nil {
			return err
		}
	}
}

func (d *subscriptionDrain) drain(ctx context.Context) error {
	const batchSize = 100 // Inclusive forward reads must request at least two.
	for {
		if err := d.checkActive(ctx); err != nil {
			return err
		}
		initial := !d.initialized
		count := uint32(batchSize)
		d.direction = Direction_ASC
		if initial {
			count, d.direction = 1, Direction_DESC
		}
		batch, more, err := d.read(ctx, count)
		if err != nil {
			return err
		}
		for i := range batch {
			event := batch[i]
			if err := d.checkActive(ctx); err != nil {
				return err
			}
			if err := d.handler(ctx, neutralSubscriptionReadEvent(event)); err != nil {
				return statuscode.Errorf(statuscode.Internal, "subscription event handler failed: %v", err)
			}
			d.cursor = &Position{CommitPosition: event.CommitPosition, PreparePosition: event.PreparePosition}
		}
		d.initialized = true
		if len(batch) == 0 || (!initial && !more) {
			return nil
		}
	}
}

func (d *subscriptionDrain) checkActive(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return d.check(ctx)
}
