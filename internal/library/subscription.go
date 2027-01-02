package library

import (
	"context"

	"github.com/OrisunLabs/Orisun/eventstore"
	"github.com/OrisunLabs/Orisun/internal/statuscode"
)

// subscription hands events over one at a time. The store reads no further ahead
// than its current page while the host has not asked for the next event.
type subscription struct {
	events chan eventstore.ReadEvent
	cancel context.CancelFunc
	done   chan struct{}
	err    error // Set before done closes.
}

type subscriptionRequest struct {
	Subscription uint64 `json:"subscription"`
}

// nextResult without an event means that the subscription has ended.
type nextResult struct {
	Event *eventstore.ReadEvent `json:"event"`
}

func (s *store) subscribe(request eventstore.SubscribeRequest) (any, error) {
	ctx, cancel := context.WithCancel(s.waiting)
	sub := &subscription{events: make(chan eventstore.ReadEvent), cancel: cancel, done: make(chan struct{})}
	s.mu.Lock()
	s.nextID++
	id := s.nextID
	s.subscriptions[id] = sub
	s.mu.Unlock()
	go func() {
		defer close(sub.done)
		defer cancel()
		err := s.embedded.SubscribeToEvents(ctx, request, func(ctx context.Context, event eventstore.ReadEvent) error {
			select {
			case sub.events <- event:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
		if ctx.Err() == nil {
			sub.err = err
		}
	}()
	return subscriptionRequest{Subscription: id}, nil
}

func (s *store) next(request subscriptionRequest) (any, error) {
	sub, err := s.subscription(request.Subscription)
	if err != nil {
		return nil, err
	}
	select {
	case event := <-sub.events:
		return nextResult{Event: &event}, nil
	case <-sub.done:
		return nextResult{}, sub.err
	}
}

// unsubscribe returns once the subscriber name is free again.
func (s *store) unsubscribe(request subscriptionRequest) (any, error) {
	sub, err := s.subscription(request.Subscription)
	if err != nil {
		return nil, err
	}
	sub.cancel()
	<-sub.done
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.subscriptions, request.Subscription)
	return nil, nil
}

func (s *store) subscription(id uint64) (*subscription, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sub, ok := s.subscriptions[id]
	if !ok {
		return nil, statuscode.Errorf(statuscode.NotFound, "subscription %d does not exist", id)
	}
	return sub, nil
}
