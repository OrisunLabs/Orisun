package local

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/OrisunLabs/Orisun/config"
	coreeventstore "github.com/OrisunLabs/Orisun/eventstore"
	"github.com/OrisunLabs/Orisun/internal/coordinationtest"
	"github.com/OrisunLabs/Orisun/logging"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/OrisunLabs/Orisun/sqlite"
	"github.com/stretchr/testify/require"
)

func TestCoordinatorContract(t *testing.T) {
	coordinationtest.Run(t, func(t *testing.T) orisun.Coordinator { return newTestCoordinator(t) })
}

func newTestCoordinator(t *testing.T) *Coordinator {
	t.Helper()
	coordinator, err := NewCoordinator(time.Hour)
	require.NoError(t, err)
	return coordinator
}

func TestIdleWatcherIsWokenWithoutAHint(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		coordinator, err := NewCoordinator(10 * time.Second)
		require.NoError(t, err)
		ctx, cancel := context.WithCancel(t.Context())
		var wakes atomic.Int32
		go coordinator.WatchCommitHints(ctx, "orders", func() { wakes.Add(1) })
		synctest.Wait()
		require.EqualValues(t, 1, wakes.Load(), "registration")
		time.Sleep(9 * time.Second)
		require.NoError(t, coordinator.PublishCommitHint("orders"))
		time.Sleep(9 * time.Second)
		synctest.Wait()
		require.EqualValues(t, 2, wakes.Load(), "a hint must restart the idle period")
		time.Sleep(time.Second)
		synctest.Wait()
		require.EqualValues(t, 3, wakes.Load())
		time.Sleep(10 * time.Second)
		synctest.Wait()
		require.EqualValues(t, 4, wakes.Load(), "the watchdog must repeat")
		cancel()
		synctest.Wait()
	})
}

func TestCancelledHolderKeepsItsLeaseUntilItStops(t *testing.T) {
	coordinator := newTestCoordinator(t)
	coordinator.lockWait = 20 * time.Millisecond
	ctx, cancel := context.WithCancel(t.Context())
	held, err := coordinator.AcquireLock(ctx, "orders")
	require.NoError(t, err)
	cancel()
	_, err = coordinator.AcquireLock(t.Context(), "orders")
	require.Error(t, err, "a replacement overlapped a holder that is still stopping")
	held.Release()
	next, err := coordinator.AcquireLock(t.Context(), "orders")
	require.NoError(t, err)
	next.Release()
}

func TestAcquireLockTakesOverWhenTheHolderStopsInTime(t *testing.T) {
	coordinator := newTestCoordinator(t)
	coordinator.lockWait = 10 * time.Second
	held, err := coordinator.AcquireLock(t.Context(), "orders")
	require.NoError(t, err)
	time.AfterFunc(20*time.Millisecond, held.Release)
	next, err := coordinator.AcquireLock(t.Context(), "orders")
	require.NoError(t, err)
	next.Release()
}

func TestStoppedWorkLeavesNothingBehind(t *testing.T) {
	coordinator := newTestCoordinator(t)
	held, err := coordinator.AcquireLock(t.Context(), "orders")
	require.NoError(t, err)
	held.Release()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	coordinator.WatchCommitHints(ctx, "orders", func() {})
	require.Empty(t, coordinator.leases)
	require.Empty(t, coordinator.watchers)
}

// The real SQLite commit path must wake subscriptions with no NATS and no
// periodic recovery behind it.
func TestSQLiteCommitsReachSubscriptionsInOrder(t *testing.T) {
	const writers, savesPerWriter = 8, 50
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	logger, err := logging.ZapLogger("error")
	require.NoError(t, err)
	runtime, err := sqlite.InitializeSqliteDatabaseRuntime(ctx, config.SqliteConfig{InMemory: true}, config.AdminConfig{Boundary: "admin"}, logger)
	require.NoError(t, err)
	coordinator := newTestCoordinator(t)
	store, err := orisun.NewOrisunServer(runtime.SaveEvents, runtime.GetEvents, coordinator, logger)
	require.NoError(t, err)
	relays := orisun.StartNotificationRelays(ctx, coordinator, runtime.SignalProvider, logger)
	defer relays.Stop()
	require.NoError(t, relays.StartBoundary("admin"))

	subscriptionCtx, stop := context.WithCancel(ctx)
	defer stop()
	var positions []int64
	result := make(chan error, 1)
	go func() {
		result <- store.SubscribeToEvents(subscriptionCtx, coreeventstore.SubscribeRequest{
			Boundary: "admin", SubscriberName: "all", AfterPosition: &coreeventstore.Position{CommitPosition: -1, PreparePosition: -1},
		}, func(_ context.Context, event coreeventstore.ReadEvent) error {
			if positions = append(positions, event.Position.PreparePosition); len(positions) == writers*savesPerWriter {
				stop()
			}
			return nil
		})
	}()
	var wg sync.WaitGroup
	for writer := range writers {
		wg.Go(func() {
			for i := range savesPerWriter {
				_, err := store.SaveEvents(ctx, []orisun.EventWithMapTags{{EventType: "Counted", Data: map[string]any{"writer": writer, "n": i}, Metadata: map[string]any{}}}, "admin", nil, nil)
				if err != nil {
					t.Errorf("save: %v", err)
				}
			}
		})
	}
	wg.Wait()
	require.ErrorIs(t, <-result, context.Canceled)
	require.Len(t, positions, writers*savesPerWriter)
	for i := 1; i < len(positions); i++ {
		require.Greater(t, positions[i], positions[i-1])
	}
}
