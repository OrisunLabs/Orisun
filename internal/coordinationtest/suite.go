// Package coordinationtest holds the behavior every orisun.Coordinator must
// provide, so that subscriptions work the same whichever one a server uses.
package coordinationtest

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	coreeventstore "github.com/OrisunLabs/Orisun/eventstore"
	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/logging"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/stretchr/testify/require"
)

const (
	boundary = "orders"
	timeout  = 10 * time.Second
)

// Run checks one implementation. newCoordinator must disable any periodic
// recovery, so that a missed hint fails the suite instead of being repaired.
func Run(t *testing.T, newCoordinator func(*testing.T) orisun.Coordinator) {
	t.Run("lease is exclusive until released", func(t *testing.T) {
		coordinator := newCoordinator(t)
		held, err := coordinator.AcquireLock(t.Context(), "a")
		require.NoError(t, err)
		require.NoError(t, held.Check(t.Context()))
		_, err = coordinator.AcquireLock(t.Context(), "a")
		require.Error(t, err)

		other, err := coordinator.AcquireLock(t.Context(), "b")
		require.NoError(t, err, "names must be independent")
		other.Release()

		held.Release()
		held.Release()
		require.Error(t, held.Context().Err())
		require.Error(t, held.Check(t.Context()))
		next, err := coordinator.AcquireLock(t.Context(), "a")
		require.NoError(t, err)
		held.Release()
		require.NoError(t, next.Check(t.Context()), "a stale release must not free the new lease")
		next.Release()
	})

	t.Run("concurrent acquisition never overlaps", func(t *testing.T) {
		coordinator := newCoordinator(t)
		var holders, acquired atomic.Int32
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				lease, err := coordinator.AcquireLock(t.Context(), "contended")
				if err != nil {
					return
				}
				if holders.Add(1) != 1 {
					t.Error("two holders shared one lease")
				}
				acquired.Add(1)
				time.Sleep(5 * time.Millisecond)
				holders.Add(-1)
				lease.Release()
			})
		}
		wg.Wait()
		require.Positive(t, acquired.Load())
	})

	t.Run("lease context follows its parent", func(t *testing.T) {
		coordinator := newCoordinator(t)
		ctx, cancel := context.WithCancel(t.Context())
		lease, err := coordinator.AcquireLock(ctx, "a")
		require.NoError(t, err)
		defer lease.Release()
		cancel()
		await(t, lease.Context().Done(), "lease context outlived its parent")
		require.Error(t, lease.Check(t.Context()))
		_, err = coordinator.AcquireLock(ctx, "b")
		require.ErrorIs(t, err, context.Canceled)
	})

	t.Run("hints reach every watcher of the boundary only", func(t *testing.T) {
		coordinator := newCoordinator(t)
		first, second, unrelated := watch(t, coordinator, boundary), watch(t, coordinator, boundary), watch(t, coordinator, "sales")
		for range 3 {
			require.NoError(t, coordinator.PublishCommitHint(boundary))
			await(t, first.woken, "first watcher missed a hint")
			await(t, second.woken, "second watcher missed a hint")
		}
		require.Empty(t, unrelated.woken)
	})

	t.Run("stopped watcher is never woken again", func(t *testing.T) {
		coordinator := newCoordinator(t)
		var stopped atomic.Bool
		ctx, cancel := context.WithCancel(t.Context())
		registered := make(chan struct{}, 1)
		done := make(chan struct{})
		go func() {
			defer close(done)
			coordinator.WatchCommitHints(ctx, boundary, func() {
				if stopped.Load() {
					t.Error("wake called after WatchCommitHints returned")
				}
				signal(registered)
			})
			stopped.Store(true)
		}()
		await(t, registered, "watcher was not woken after registration")
		publishing := make(chan struct{})
		go func() {
			defer close(publishing)
			for range 1000 {
				_ = coordinator.PublishCommitHint(boundary)
			}
		}()
		cancel()
		await(t, done, "watcher did not stop")
		await(t, publishing, "publisher did not finish")
	})

	t.Run("subscription delivers every concurrent commit in order", func(t *testing.T) {
		const events = 500
		backend := newMemoryBackend()
		coordinator := newCoordinator(t)
		store := newStore(t, coordinator, backend)
		ctx, cancel := context.WithTimeout(t.Context(), timeout)
		defer cancel()
		go func() {
			for i := range events {
				backend.commit()
				if i%50 == 0 {
					time.Sleep(time.Millisecond) // Let the subscription go idle between bursts.
				}
			}
		}()
		var delivered []int64
		err := store.SubscribeToAllEvents(ctx, subscribeFromStart("all"), func(_ context.Context, event coreeventstore.ReadEvent) error {
			if delivered = append(delivered, event.Position.PreparePosition); len(delivered) == events {
				cancel()
			}
			return nil
		})
		require.ErrorIs(t, err, context.Canceled)
		require.Len(t, delivered, events)
		for i, position := range delivered {
			require.EqualValues(t, i+1, position)
		}
	})

	t.Run("subscriber name has one active subscription and hands over", func(t *testing.T) {
		backend := newMemoryBackend()
		store := newStore(t, newCoordinator(t), backend)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		backend.commit()
		delivered := make(chan struct{}, 1)
		first := make(chan error, 1)
		go func() {
			first <- store.SubscribeToAllEvents(ctx, subscribeFromStart("one"), func(context.Context, coreeventstore.ReadEvent) error {
				signal(delivered)
				return nil
			})
		}()
		await(t, delivered, "first subscription did not start")
		ignore := func(context.Context, coreeventstore.ReadEvent) error { return nil }
		require.Equal(t, statuscode.AlreadyExists, statuscode.CodeOf(store.SubscribeToAllEvents(t.Context(), subscribeFromStart("one"), ignore)))
		cancel()
		require.ErrorIs(t, <-first, context.Canceled)
		stop := errors.New("stop")
		err := store.SubscribeToAllEvents(t.Context(), subscribeFromStart("one"), func(context.Context, coreeventstore.ReadEvent) error { return stop })
		require.ErrorContains(t, err, stop.Error())
	})
}

type watched struct{ woken chan struct{} }

// watch returns once the watcher has received its registration wake-up.
func watch(t *testing.T, coordinator orisun.Coordinator, name string) watched {
	t.Helper()
	w := watched{woken: make(chan struct{}, 1)}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		coordinator.WatchCommitHints(ctx, name, func() { signal(w.woken) })
	}()
	t.Cleanup(func() {
		cancel()
		await(t, done, "watcher did not stop")
	})
	await(t, w.woken, "watcher was not woken after registration")
	return w
}

func signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

func await(t *testing.T, ch <-chan struct{}, failure string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(timeout):
		t.Fatal(failure)
	}
}

func newStore(t *testing.T, coordinator orisun.Coordinator, backend *memoryBackend) *orisun.EventStore {
	t.Helper()
	logger, err := logging.ZapLogger("error")
	require.NoError(t, err)
	relays := orisun.StartNotificationRelays(t.Context(), coordinator, backend.notifier.Signal, logger)
	t.Cleanup(relays.Stop)
	require.NoError(t, relays.StartBoundary(boundary))
	return orisun.NewEventStoreServer(coordinator, nil, backend, nil, logger)
}

func subscribeFromStart(name string) coreeventstore.SubscribeRequest {
	return coreeventstore.SubscribeRequest{Boundary: boundary, SubscriberName: name, AfterPosition: &coreeventstore.Position{}}
}

// memoryBackend commits like a storage backend: the event becomes readable
// first, and the commit signal follows.
type memoryBackend struct {
	notifier *orisun.CommitNotifier
	mu       sync.Mutex
	events   orisun.ReadEventBatch
}

func newMemoryBackend() *memoryBackend {
	return &memoryBackend{notifier: orisun.NewCommitNotifier(0)}
}

func (b *memoryBackend) commit() {
	b.mu.Lock()
	position := int64(len(b.events) + 1)
	b.events = append(b.events, orisun.ReadEvent{CommitPosition: position, PreparePosition: position, Data: "{}", Metadata: "{}"})
	b.mu.Unlock()
	b.notifier.Notify(boundary)
}

func (b *memoryBackend) GetBatch(_ context.Context, req *orisun.GetEventsRequest) (orisun.ReadEventBatch, error) {
	if req.Direction != orisun.Direction_ASC || req.FromPosition == nil {
		return nil, errors.New("unexpected read")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	from := max(int(req.FromPosition.PreparePosition)-1, 0)
	to := min(from+int(req.Count), len(b.events))
	return append(orisun.ReadEventBatch(nil), b.events[from:to]...), nil
}

func (*memoryBackend) GetLatestByCriteria(context.Context, orisun.LatestByCriteriaQuery) (orisun.LatestByCriteriaBatch, error) {
	return orisun.LatestByCriteriaBatch{}, errors.New("unexpected latest-by-criteria read")
}
