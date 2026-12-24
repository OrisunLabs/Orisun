package nats

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	coreeventstore "github.com/OrisunLabs/Orisun/eventstore"
	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/orisun"
	natsserver "github.com/nats-io/nats-server/v2/server"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
)

func TestSubscriptionHintsReadBackendPayloadAndCleanUpListener(t *testing.T) {
	js := testJetStream(t, false)
	backend := &fakeRetriever{}
	firstRead := make(chan struct{})
	var once sync.Once
	store := newHintStore(js, contextLocks{}, time.Hour, readFunc(func(ctx context.Context, req *orisun.GetEventsRequest) (orisun.ReadEventBatch, error) {
		// Listener must already exist before the initial storage snapshot.
		require.Equal(t, 1, js.Conn().NumSubscriptions())
		batch, err := backend.GetBatch(ctx, req)
		once.Do(func() { close(firstRead) })
		return batch, err
	}))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	result := make(chan error, 1)
	var events []coreeventstore.ReadEvent
	go func() {
		result <- store.SubscribeToAllEvents(ctx, coreeventstore.SubscribeRequest{Boundary: "orders", SubscriberName: "hints", AfterPosition: &coreeventstore.Position{}}, func(_ context.Context, event coreeventstore.ReadEvent) error {
			events = append(events, event)
			if len(events) == 2 {
				cancel()
			}
			return nil
		})
	}()
	select {
	case <-firstRead:
	case <-time.After(time.Second):
		t.Fatal("initial read did not start")
	}
	large := strings.Repeat("x", 2*1024*1024)
	backend.add(orisun.ReadEvent{CommitPosition: 1, PreparePosition: 1, Data: large}, orisun.ReadEvent{CommitPosition: 1, PreparePosition: 2, Data: "storage"})
	// Neither this payload nor a NATS sequence becomes an event or a cursor.
	err := js.Conn().Publish(CommitHintSubject("orders"), []byte("not an event"))
	require.NoError(t, err)
	select {
	case err := <-result:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(3 * time.Second):
		t.Fatal("hint did not trigger backend delivery")
	}
	require.Len(t, events, 2)
	require.Equal(t, large, events[0].Data)
	require.Equal(t, coreeventstore.Position{CommitPosition: 1, PreparePosition: 1}, events[0].Position)
	require.Equal(t, coreeventstore.Position{CommitPosition: 1, PreparePosition: 2}, events[1].Position)
	require.Equal(t, "storage", events[1].Data)
	require.Zero(t, js.Conn().NumSubscriptions())
	_, err = js.Stream(t.Context(), "ORISUN_NOTIFICATIONS___orders")
	require.Error(t, err)
	_, err = js.Stream(t.Context(), "ORISUN_EVENTS___orders")
	require.Error(t, err)

}

func TestSubscriptionDoesNotPollBackendWhenNATSIsUnavailable(t *testing.T) {
	backend := &fakeRetriever{}
	var reads atomic.Int32
	js := testJetStream(t, false)
	js.Conn().Close()
	store := newHintStore(js, contextLocks{}, 10*time.Millisecond, readFunc(func(ctx context.Context, req *orisun.GetEventsRequest) (orisun.ReadEventBatch, error) {
		batch, err := backend.GetBatch(ctx, req)
		reads.Add(1)
		return batch, err
	}))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	result := make(chan error, 1)
	delivered := make(chan coreeventstore.ReadEvent, 1)
	go func() {
		result <- store.SubscribeToAllEvents(ctx, coreeventstore.SubscribeRequest{Boundary: "orders", SubscriberName: "unavailable", AfterPosition: &coreeventstore.Position{}}, func(_ context.Context, event coreeventstore.ReadEvent) error { delivered <- event; return nil })
	}()
	backend.add(orisun.ReadEvent{CommitPosition: 1, PreparePosition: 1})
	select {
	case <-delivered:
		t.Fatal("backend delivery bypassed NATS")
	case <-time.After(100 * time.Millisecond):
	}
	require.Zero(t, reads.Load(), "even initial reads require receipt of a NATS ping")
	cancel()
	require.ErrorIs(t, <-result, context.Canceled)
}

func TestSubscriptionIdleWatchdogPublishesHintAndDeliversFromBackend(t *testing.T) {
	js := testJetStream(t, false)
	backend := &fakeRetriever{}
	hints := make(chan *natsgo.Msg, 1)
	observer, err := js.Conn().Subscribe(CommitHintSubject("orders"), func(msg *natsgo.Msg) {
		select {
		case hints <- msg:
		default:
		}
	})
	require.NoError(t, err)
	defer observer.Unsubscribe()
	require.NoError(t, js.Conn().FlushTimeout(time.Second))
	firstRead := make(chan struct{})
	var once sync.Once
	store := newHintStore(js, contextLocks{}, 50*time.Millisecond, readFunc(func(ctx context.Context, req *orisun.GetEventsRequest) (orisun.ReadEventBatch, error) {
		batch, err := backend.GetBatch(ctx, req)
		once.Do(func() { close(firstRead) })
		return batch, err
	}))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	result := make(chan error, 1)
	go func() {
		result <- store.SubscribeToAllEvents(ctx, coreeventstore.SubscribeRequest{Boundary: "orders", SubscriberName: "idle", AfterPosition: &coreeventstore.Position{}}, func(_ context.Context, event coreeventstore.ReadEvent) error {
			if event.Position != (coreeventstore.Position{CommitPosition: 1, PreparePosition: 1}) {
				return errors.New("unexpected event")
			}
			cancel()
			return nil
		})
	}()
	select {
	case <-firstRead:
	case <-time.After(time.Second):
		t.Fatal("initial read did not start")
	}
	// Drain the startup ping observed on the same subject.
	select {
	case <-hints:
	case <-time.After(time.Second):
		t.Fatal("startup ping missing")
	}
	backend.add(orisun.ReadEvent{CommitPosition: 1, PreparePosition: 1})
	select {
	case hint := <-hints:
		require.Empty(t, hint.Data)
	case <-time.After(time.Second):
		t.Fatal("idle watchdog did not publish a NATS hint")
	}
	select {
	case err := <-result:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		t.Fatal("watchdog hint did not trigger backend delivery")
	}
}

func TestSubscriptionHintActivityUsesReceiptAndIsIndependentPerSubscriber(t *testing.T) {
	start := time.Now()
	active := newHintActivity()
	idle := newHintActivity()
	active.received(start)
	idle.received(start)
	active.received(start.Add(900 * time.Millisecond))
	require.Equal(t, 900*time.Millisecond, active.remaining(start.Add(time.Second), time.Second))
	require.Zero(t, idle.remaining(start.Add(time.Second), time.Second))
	// Handler progress and published hints do not update receipt timestamps.
	require.Zero(t, idle.remaining(start.Add(2*time.Second), time.Second))
	require.Len(t, active.changed, 1, "activity signals must coalesce")
}

func TestSubscriptionNameLeaseExclusivitySurvivesNotificationOutage(t *testing.T) {
	js := testJetStream(t, true)
	locks, err := NewJetStreamLockProvider(t.Context(), js, testLogger{})
	require.NoError(t, err)
	read := make(chan struct{})
	var once sync.Once
	store := newHintStore(js, locks, time.Hour, readFunc(func(context.Context, *orisun.GetEventsRequest) (orisun.ReadEventBatch, error) {
		once.Do(func() { close(read) })
		return nil, nil
	}))
	request := coreeventstore.SubscribeRequest{Boundary: "orders", SubscriberName: "exclusive"}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	result := make(chan error, 1)
	go func() {
		result <- store.SubscribeToAllEvents(ctx, request, func(context.Context, coreeventstore.ReadEvent) error { return nil })
	}()
	select {
	case <-read:
	case <-time.After(time.Second):
		t.Fatal("initial subscription did not start")
	}
	err = store.SubscribeToAllEvents(t.Context(), request, func(context.Context, coreeventstore.ReadEvent) error { return nil })
	require.Equal(t, statuscode.AlreadyExists, statuscode.CodeOf(err))
	cancel()
	require.ErrorIs(t, <-result, context.Canceled)
	lease, err := locks.AcquireLock(t.Context(), "orders__exclusive")
	require.NoError(t, err)
	lease.Release()
}

func TestSubscriptionReconnectResumesFromApplicationCheckpoint(t *testing.T) {
	js := testJetStream(t, true)
	locks, err := NewJetStreamLockProvider(t.Context(), js, testLogger{})
	require.NoError(t, err)
	backend := &fakeRetriever{}
	backend.add(orisun.ReadEvent{CommitPosition: 1, PreparePosition: 1}, orisun.ReadEvent{CommitPosition: 1, PreparePosition: 2})
	store := newHintStore(js, locks, time.Hour, backend)
	require.NoError(t, store.EnsureBoundary(t.Context(), "orders"))
	stop := errors.New("disconnect")
	request := coreeventstore.SubscribeRequest{Boundary: "orders", SubscriberName: "resume", AfterPosition: &coreeventstore.Position{}}
	var checkpoint coreeventstore.Position
	err = store.SubscribeToAllEvents(t.Context(), request, func(_ context.Context, event coreeventstore.ReadEvent) error {
		checkpoint = event.Position
		return stop
	})
	require.ErrorContains(t, err, stop.Error())
	require.Equal(t, coreeventstore.Position{CommitPosition: 1, PreparePosition: 1}, checkpoint)
	request.AfterPosition = &checkpoint
	var resumed []coreeventstore.Position
	err = store.SubscribeToAllEvents(t.Context(), request, func(_ context.Context, event coreeventstore.ReadEvent) error {
		resumed = append(resumed, event.Position)
		return stop
	})
	require.ErrorContains(t, err, stop.Error())
	require.Equal(t, []coreeventstore.Position{{CommitPosition: 1, PreparePosition: 2}}, resumed)
}

func TestCoreNotificationListenerRecoversAfterConnectionReconnect(t *testing.T) {
	js := testJetStream(t, false)
	backend := &fakeRetriever{}
	firstRead := make(chan struct{})
	var once sync.Once
	store := newHintStore(js, contextLocks{}, time.Hour, readFunc(func(ctx context.Context, req *orisun.GetEventsRequest) (orisun.ReadEventBatch, error) {
		batch, err := backend.GetBatch(ctx, req)
		once.Do(func() { close(firstRead) })
		return batch, err
	}))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	result := make(chan error, 1)
	go func() {
		result <- store.SubscribeToAllEvents(ctx, coreeventstore.SubscribeRequest{Boundary: "orders", SubscriberName: "reconnect", AfterPosition: &coreeventstore.Position{}}, func(context.Context, coreeventstore.ReadEvent) error { cancel(); return nil })
	}()
	select {
	case <-firstRead:
	case <-time.After(time.Second):
		t.Fatal("initial read did not start")
	}
	reconnected := js.Conn().StatusChanged(natsgo.CONNECTED)
	defer js.Conn().RemoveStatusListener(reconnected)
	backend.add(orisun.ReadEvent{CommitPosition: 1, PreparePosition: 1})
	require.NoError(t, js.Conn().ForceReconnect())
	select {
	case <-reconnected:
	case <-time.After(3 * time.Second):
		t.Fatal("connection did not recover")
	}
	require.NoError(t, js.Conn().FlushTimeout(time.Second))

	select {
	case err := <-result:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		t.Fatal("restored Core listener did not wake drain")
	}
	require.Zero(t, js.Conn().NumSubscriptions())
}

func TestSubscriptionNotificationBurstCoalescesWithoutSlowConsumerDrops(t *testing.T) {
	js := testJetStream(t, false)
	hints := &commitHints{conn: js.Conn(), logger: testLogger{}}
	errorsReceived := make(chan error, 1)
	js.Conn().SetErrorHandler(func(_ *natsgo.Conn, _ *natsgo.Subscription, err error) {
		select {
		case errorsReceived <- err:
		default:
		}
	})
	entered := make(chan struct{})
	release := make(chan struct{})
	var first, cleanup sync.Once
	defer cleanup.Do(func() { close(release) })
	var callbacks atomic.Int32
	listener, err := hints.listen(t.Context(), "orders", func() {
		first.Do(func() { close(entered); <-release })
		callbacks.Add(1)
	})
	require.NoError(t, err)
	defer listener.Unsubscribe()
	require.NoError(t, js.Conn().Publish(CommitHintSubject("orders"), nil))
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("notification callback did not start")
	}
	// Delay the callback while a burst arrives, as scheduling pressure can do.
	const burst = 1000
	for range burst {
		require.NoError(t, js.Conn().Publish(CommitHintSubject("orders"), nil))
	}
	require.NoError(t, js.Conn().FlushTimeout(time.Second))
	pending, _, err := listener.Pending()
	require.NoError(t, err)
	require.Equal(t, burst+1, pending, "pending includes the callback currently executing")
	cleanup.Do(func() { close(release) })
	require.Eventually(t, func() bool { return callbacks.Load() == burst+1 }, time.Second, time.Millisecond)
	dropped, err := listener.Dropped()
	require.NoError(t, err)
	require.Zero(t, dropped)
	require.Empty(t, errorsReceived)
}

// Every process relays its own commits. A subscription must be woken by a
// commit on any of them, without the relays coordinating ownership.
func TestNotificationRelaysOnEveryNodeWakeRemoteSubscriptions(t *testing.T) {
	server := startTestNATS(t, false)
	subscriber := connectTestNATS(t, server)
	hints := make(chan struct{}, 16)
	listener, err := subscriber.Subscribe(CommitHintSubject("orders"), func(msg *natsgo.Msg) {
		if len(msg.Data) != 0 {
			t.Error("no event data, IDs, metadata, or positions may reach NATS")
		}
		hints <- struct{}{}
	})
	require.NoError(t, err)
	defer listener.Unsubscribe()
	require.NoError(t, subscriber.Flush())
	waitForHint := func(reason string) {
		t.Helper()
		select {
		case <-hints:
		case <-time.After(2 * time.Second):
			t.Fatal(reason)
		}
	}

	var nodes []*orisun.CommitNotifier
	for range 2 {
		notifier := orisun.NewCommitNotifier(0)
		manager := orisun.StartNotificationRelays(t.Context(), &commitHints{conn: connectTestNATS(t, server), logger: testLogger{}}, notifier.Signal, testLogger{})
		defer manager.Stop()
		require.NoError(t, manager.StartBoundary("orders"))
		waitForHint("relay did not publish its startup hint")
		nodes = append(nodes, notifier)
	}
	for i, node := range nodes {
		node.Notify("orders")
		waitForHint(fmt.Sprintf("commit on node %d was not relayed", i))
	}
	require.Empty(t, hints, "one commit must not be relayed by other nodes")
}

func TestCoordinatorPublishesAdminMessages(t *testing.T) {
	coordinator, err := StartCoordinator(t.Context(), testNatsConfig(t), time.Second, testLogger{})
	require.NoError(t, err)
	defer coordinator.Close()
	received := make(chan *natsgo.Msg, 1)
	listener, err := coordinator.Conn.Subscribe("ORISUN-ADMIN.>", func(msg *natsgo.Msg) { received <- msg })
	require.NoError(t, err)
	defer listener.Unsubscribe()
	require.NoError(t, coordinator.Conn.Flush())
	require.NoError(t, coordinator.PublishAdminMessage(t.Context(), "counts", []byte("7")))
	select {
	case msg := <-received:
		require.Equal(t, "ORISUN-ADMIN.counts", msg.Subject)
		require.Equal(t, "7", string(msg.Data))
	case <-time.After(2 * time.Second):
		t.Fatal("admin message was not published")
	}
}

func TestCoordinatorRequiresPositiveIdleThreshold(t *testing.T) {
	_, err := StartCoordinator(t.Context(), testNatsConfig(t), 0, testLogger{})
	require.ErrorContains(t, err, "positive notification idle threshold")
}

// hintCoordinator pairs NATS hints with a chosen lock provider, so hint tests
// can run without JetStream.
type hintCoordinator struct {
	orisun.LockProvider
	*commitHints
	*adminMessages
}

func newHintStore(js jetstream.JetStream, locks orisun.LockProvider, idleThreshold time.Duration, reader orisun.EventsRetriever) *orisun.EventStore {
	coordinator := hintCoordinator{
		LockProvider: locks,
		commitHints:  &commitHints{conn: js.Conn(), idleThreshold: idleThreshold, logger: testLogger{}},
	}
	return orisun.NewEventStoreServer(coordinator, nil, reader, nil, testLogger{})
}

type contextLocks struct{}

func (contextLocks) AcquireLock(ctx context.Context, _ string) (orisun.LockLease, error) {
	return contextLease{ctx}, nil
}

type contextLease struct{ ctx context.Context }

func (l contextLease) Context() context.Context    { return l.ctx }
func (l contextLease) Check(context.Context) error { return l.ctx.Err() }
func (l contextLease) Release()                    {}

type readFunc func(context.Context, *orisun.GetEventsRequest) (orisun.ReadEventBatch, error)

func (f readFunc) GetBatch(ctx context.Context, req *orisun.GetEventsRequest) (orisun.ReadEventBatch, error) {
	return f(ctx, req)
}

func (readFunc) GetLatestByCriteria(context.Context, orisun.LatestByCriteriaQuery) (orisun.LatestByCriteriaBatch, error) {
	return orisun.LatestByCriteriaBatch{}, errors.New("unexpected latest-by-criteria read")
}

// fakeRetriever serves inclusive forward reads over in-memory events.
type fakeRetriever struct {
	readFunc
	mu     sync.Mutex
	events orisun.ReadEventBatch
}

func (r *fakeRetriever) add(events ...orisun.ReadEvent) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, events...)
}

func (r *fakeRetriever) GetBatch(_ context.Context, req *orisun.GetEventsRequest) (orisun.ReadEventBatch, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if req.Direction != orisun.Direction_ASC {
		return nil, errors.New("unexpected backward read")
	}
	var batch orisun.ReadEventBatch
	for _, event := range r.events {
		position := &orisun.Position{CommitPosition: event.CommitPosition, PreparePosition: event.PreparePosition}
		if req.FromPosition != nil && orisun.ComparePositions(position, req.FromPosition) == orisun.IsLessThan {
			continue
		}
		if batch = append(batch, event); uint32(len(batch)) >= req.Count {
			break
		}
	}
	return batch, nil
}

func testJetStream(t *testing.T, enabled bool) jetstream.JetStream {
	t.Helper()
	js, err := jetstream.New(connectTestNATS(t, startTestNATS(t, enabled)))
	require.NoError(t, err)
	return js
}

func startTestNATS(t *testing.T, enableJetStream bool) *natsserver.Server {
	t.Helper()
	server, err := natsserver.NewServer(&natsserver.Options{
		ServerName: "orisun-commit-hints-test",
		Port:       -1,
		JetStream:  enableJetStream,
		StoreDir:   t.TempDir(),
	})
	if err != nil {
		t.Fatalf("create NATS server: %v", err)
	}
	go server.Start()
	if !server.ReadyForConnections(5 * time.Second) {
		server.Shutdown()
		t.Fatal("NATS server did not become ready")
	}
	t.Cleanup(server.Shutdown)
	return server
}

func connectTestNATS(t *testing.T, server *natsserver.Server) *natsgo.Conn {
	t.Helper()
	connection, err := natsgo.Connect("", natsgo.InProcessServer(server))
	if err != nil {
		t.Fatalf("connect to NATS: %v", err)
	}
	t.Cleanup(connection.Close)
	return connection
}
