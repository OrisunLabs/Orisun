//go:build !orisun_embedded

package orisun

import (
	"context"

	coreeventstore "github.com/OrisunLabs/Orisun/eventstore"
	"github.com/OrisunLabs/Orisun/internal/statuscode"
)

func (s *EventStore) SubscribeToAllEvents(ctx context.Context, request coreeventstore.SubscribeRequest, handler coreeventstore.EventHandler) error {
	if handler == nil {
		return statuscode.New(statuscode.InvalidArgument, "event handler is required")
	}
	if err := s.RequireBoundaryActive(request.Boundary); err != nil {
		return err
	}
	query := subscriptionQuery(request.Query)
	if err := ValidateQuery(query); err != nil {
		return err
	}
	if s.coordinator == nil {
		return statuscode.New(statuscode.FailedPrecondition, "subscription coordination is required")
	}
	subscriptionCtx, cancelSubscription := context.WithCancel(ctx)
	defer cancelSubscription()
	lease, err := s.coordinator.AcquireLock(subscriptionCtx, request.Boundary+"__"+request.SubscriberName)
	if err != nil {
		return statuscode.Errorf(statuscode.AlreadyExists, "failed to acquire lock: %v", err)
	}
	defer lease.Release()
	workCtx, cancelWork := context.WithCancel(lease.Context())
	defer cancelWork()
	drain := newSubscriptionDrain(s.getEventsFn, request.Boundary, query, subscriptionPosition(request.AfterPosition), handler, func(ctx context.Context) error {
		if err := s.RequireBoundaryActive(request.Boundary); err != nil {
			return err
		}
		return lease.Check(ctx)
	})

	// The first hint, received after registration, starts the first backend
	// read. There is no independent backend polling path.
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.coordinator.WatchCommitHints(workCtx, request.Boundary, drain.wake)
	}()
	defer func() {
		cancelWork()
		<-done
	}()

	return drain.run(workCtx)
}
