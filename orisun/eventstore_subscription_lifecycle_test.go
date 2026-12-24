package orisun

import (
	"context"
	"errors"
	coreeventstore "github.com/OrisunLabs/Orisun/eventstore"
	"strings"
	"sync"
	"testing"
	"time"
)

type subscriptionReadFunc func(context.Context, *GetEventsRequest) (ReadEventBatch, error)

func (f subscriptionReadFunc) GetBatch(ctx context.Context, req *GetEventsRequest) (ReadEventBatch, error) {
	return f(ctx, req)
}

func (subscriptionReadFunc) GetLatestByCriteria(context.Context, LatestByCriteriaQuery) (LatestByCriteriaBatch, error) {
	return LatestByCriteriaBatch{}, errors.New("unexpected latest-by-criteria read")
}

func TestSubscriptionOmittedPositionStartsAtLatestMatchAndContinuesForward(t *testing.T) {
	stop := errors.New("stop after verifying cursor")
	calls := 0
	var delivered []int64
	retriever := subscriptionReadFunc(func(_ context.Context, req *GetEventsRequest) (ReadEventBatch, error) {
		calls++
		switch calls {
		case 1:
			if req.Direction != Direction_DESC || req.Count != 1 || req.FromPosition != nil {
				t.Fatalf("initial read = %#v, want latest matching event only", req)
			}
			return ReadEventBatch{{CommitPosition: 7, PreparePosition: 200}}, nil
		case 2:
			if req.Direction != Direction_ASC || req.Count < 2 || req.FromPosition.PreparePosition != 200 {
				t.Fatalf("forward read = %#v", req)
			}
			// The inclusive cursor plus newly committed matches fill a batch.
			batch := make(ReadEventBatch, req.Count)
			for i := range batch {
				batch[i] = ReadEvent{CommitPosition: 7, PreparePosition: 200 + int64(i)}
			}
			return batch, nil
		default:
			if req.Direction != Direction_ASC || req.FromPosition.PreparePosition != 299 {
				t.Fatalf("cursor regressed: %#v", req)
			}
			return nil, stop
		}
	})
	store := &EventStore{coordinator: newTestCoordinator(), getEventsFn: retriever, logger: noopLogger{}}
	err := store.SubscribeToAllEvents(t.Context(), coreeventstore.SubscribeRequest{Boundary: "orders", SubscriberName: "latest"},
		func(_ context.Context, event coreeventstore.ReadEvent) error {
			delivered = append(delivered, event.Position.PreparePosition)
			return nil
		})
	if err == nil || !strings.Contains(err.Error(), stop.Error()) {
		t.Fatalf("subscription error = %v", err)
	}
	if len(delivered) != 100 {
		t.Fatalf("delivered %d events, want 100", len(delivered))
	}
	for i, position := range delivered {
		if position != 200+int64(i) {
			t.Fatalf("delivery %d = %d", i, position)
		}
	}
}

// testCoordinator delivers only the registration wake-up that every
// CommitHints implementation owes its watchers.
type testCoordinator struct {
	*contextOnlyLockProvider
}

func newTestCoordinator() testCoordinator { return testCoordinator{newContextOnlyLockProvider()} }

func (testCoordinator) PublishCommitHint(string) error { return nil }
func (testCoordinator) WatchCommitHints(ctx context.Context, _ string, wake func()) {
	wake()
	<-ctx.Done()
}
func (testCoordinator) PublishAdminMessage(context.Context, string, []byte) error { return nil }

type contextOnlyLockProvider struct {
	acquired chan struct{}
	released chan struct{}
	once     sync.Once
}

func newContextOnlyLockProvider() *contextOnlyLockProvider {
	return &contextOnlyLockProvider{
		acquired: make(chan struct{}),
		released: make(chan struct{}),
	}
}

func (p *contextOnlyLockProvider) AcquireLock(ctx context.Context, _ string) (LockLease, error) {
	p.once.Do(func() {
		close(p.acquired)
		go func() {
			<-ctx.Done()
			close(p.released)
		}()
	})
	return contextLockLease{ctx: ctx}, nil
}

func TestSubscribeToAllEventsCancelsLockContextOnEarlyError(t *testing.T) {
	coordinator := newTestCoordinator()
	retriever := &fakeRetriever{errOnce: true}
	store := &EventStore{
		coordinator: coordinator,
		getEventsFn: retriever,
		logger:      noopLogger{},
	}
	err := store.SubscribeToAllEvents(
		context.Background(),
		coreeventstore.SubscribeRequest{
			Boundary:       "orders",
			SubscriberName: "subscriber",
			AfterPosition:  &coreeventstore.Position{},
		},
		func(context.Context, coreeventstore.ReadEvent) error {
			return nil
		},
	)
	if err == nil {
		t.Fatal("expected catch-up read error")
	}

	select {
	case <-coordinator.released:
	case <-time.After(time.Second):
		t.Fatal("lock context was not cancelled after an early subscription error")
	}
}

func TestSubscribeToAllEventsDeliversNeutralEventAndPropagatesHandlerError(t *testing.T) {
	retriever := &fakeRetriever{}
	retriever.add(ReadEvent{
		EventType:       "OrderPlaced",
		Data:            `{"orderId":"o-1"}`,
		Metadata:        `{}`,
		CommitPosition:  1,
		PreparePosition: 1,
		DateCreated:     time.Date(2026, time.July, 23, 10, 0, 0, 0, time.UTC),
	})
	store := &EventStore{
		coordinator: newTestCoordinator(),
		getEventsFn: retriever,
		logger:      noopLogger{},
	}
	wantErr := errors.New("projection failed")
	var received coreeventstore.ReadEvent

	err := store.SubscribeToAllEvents(
		t.Context(),
		coreeventstore.SubscribeRequest{
			Boundary:       "orders",
			SubscriberName: "orders-projection",
			AfterPosition:  &coreeventstore.Position{},
		},
		func(_ context.Context, event coreeventstore.ReadEvent) error {
			received = event
			return wantErr
		},
	)
	if err == nil || !strings.Contains(err.Error(), wantErr.Error()) {
		t.Fatalf("SubscribeToAllEvents() error = %v, want handler error", err)
	}
	if received.Position != (coreeventstore.Position{CommitPosition: 1, PreparePosition: 1}) {
		t.Fatalf("received event = %#v", received)
	}
	if received.EventType != "OrderPlaced" || received.Data != `{"orderId":"o-1"}` {
		t.Fatalf("received event leaked storage data = %#v", received)
	}
}

type contextLockLease struct {
	ctx context.Context
}

func (l contextLockLease) Context() context.Context { return l.ctx }
func (l contextLockLease) Check(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return l.ctx.Err()
}
func (l contextLockLease) Release() {}
