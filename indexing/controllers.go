package indexing

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	coreeventstore "github.com/OrisunLabs/Orisun/eventstore"
	"github.com/OrisunLabs/Orisun/logging"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/google/uuid"
	"golang.org/x/sync/errgroup"
)

// maxConcurrentBuilds bounds the boundaries whose indexes one process changes
// at the same time. Within a boundary, changes are always sequential.
const maxConcurrentBuilds = 2

// Subscribe follows a boundary's events until the context ends.
type Subscribe func(context.Context, coreeventstore.SubscribeRequest, coreeventstore.EventHandler) error

// Controllers runs the index controllers of one process. Each boundary has at
// most one active controller in the cluster, chosen by a lease.
type Controllers struct {
	controller controller
	locks      orisun.LockProvider
	subscribe  Subscribe
	logger     logging.Logger

	ctx     context.Context
	cancel  context.CancelFunc
	workers sync.WaitGroup
	builds  chan struct{}

	mu      sync.Mutex
	started map[string]bool
}

func StartControllers(
	ctx context.Context,
	saver orisun.EventsSaver,
	reader orisun.EventsRetriever,
	physical Physical,
	locks orisun.LockProvider,
	subscribe Subscribe,
	logger logging.Logger,
) *Controllers {
	c := &Controllers{
		controller: controller{log: log{saver: saver, reader: reader}, physical: physical},
		locks:      locks,
		subscribe:  subscribe,
		logger:     logger,
		builds:     make(chan struct{}, maxConcurrentBuilds),
		started:    make(map[string]bool),
	}
	c.ctx, c.cancel = context.WithCancel(ctx)
	return c
}

// StartBoundary keeps one boundary's indexes in line with its events. The
// boundary must be ready for reads and subscriptions.
func (c *Controllers) StartBoundary(boundary string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.started[boundary] || c.ctx.Err() != nil {
		return
	}
	c.started[boundary] = true
	c.workers.Go(func() {
		backoff := orisun.Backoff{Base: 100 * time.Millisecond, Max: 5 * time.Second}
		for c.ctx.Err() == nil {
			// Losing the race for the lease is how other nodes stand by.
			if lease, err := c.locks.AcquireLock(c.ctx, boundary+"__orisun/index-controller"); err == nil {
				backoff.Reset()
				err := c.control(lease.Context(), boundary)
				lease.Release()
				if c.ctx.Err() == nil {
					c.logger.Warnf("Index controller of %s stopped: %v - will retry", boundary, err)
				}
			} else if c.logger.IsDebugEnabled() {
				c.logger.Debugf("Index controller of %s is not active on this node: %v", boundary, err)
			}
			_ = backoff.Wait(c.ctx)
		}
	})
}

// Stop cancels running builds and waits for every controller to end. The next
// controller continues from the log.
func (c *Controllers) Stop() {
	c.mu.Lock()
	c.cancel()
	c.mu.Unlock()
	c.workers.Wait()
}

// control looks at every index once and then follows new requests. Requests are
// carried out apart from their delivery, so that a request to drop an index can
// interrupt its build.
func (c *Controllers) control(ctx context.Context, boundary string) error {
	unsettled, through, err := c.controller.unsettled(ctx, boundary)
	if err != nil {
		return err
	}
	work := newWorklist(unsettled)
	group, ctx := errgroup.WithContext(ctx)
	group.Go(func() error { return c.carryOut(ctx, boundary, work) })
	group.Go(func() error {
		after := coreeventstore.Position(through)
		err := c.subscribe(ctx, coreeventstore.SubscribeRequest{
			Boundary:       boundary,
			SubscriberName: "orisun/index-controller-" + uuid.NewString(),
			AfterPosition:  &after,
			Query:          requests,
		}, func(_ context.Context, event coreeventstore.ReadEvent) error {
			index, err := indexName(event.Data)
			if err != nil {
				return err
			}
			work.add(index, event.EventType == orisun.IndexDropRequestedEventType)
			return nil
		})
		if err == nil {
			err = errors.New("the subscription ended")
		}
		return err
	})
	return group.Wait()
}

var requests = coreeventstore.Query{Criteria: []coreeventstore.Criterion{
	{Tags: []coreeventstore.Tag{{Key: orisun.EventTypeKey, Value: orisun.IndexDefinedEventType}}},
	{Tags: []coreeventstore.Tag{{Key: orisun.EventTypeKey, Value: orisun.IndexDropRequestedEventType}}},
}}

func (c *Controllers) carryOut(ctx context.Context, boundary string, work *worklist) error {
	for {
		index, attempt, err := work.next(ctx)
		if err != nil {
			return err
		}
		select {
		case c.builds <- struct{}{}:
			err = c.controller.reconcile(attempt, boundary, index)
			<-c.builds
		case <-attempt.Done():
			err = attempt.Err()
		}
		if err != nil && attempt.Err() == nil && !errors.Is(err, ErrHeld) {
			c.logger.Warnf("Index %q of %s: %v - will retry", index, boundary, err)
		}
		work.done(ctx, index, err)
	}
}

// worklist holds the indexes to look at, each at most once. A failed one waits
// without holding up the others.
type worklist struct {
	mu        sync.Mutex
	queue     []string
	failures  map[string]int
	current   string
	interrupt context.CancelFunc
	changed   chan struct{}
}

func newWorklist(indexes []string) *worklist {
	return &worklist{queue: indexes, failures: make(map[string]int), changed: make(chan struct{}, 1)}
}

// add asks for another look at an index. interrupt stops the current one, whose
// result is no longer wanted.
func (w *worklist) add(index string, interrupt bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !slices.Contains(w.queue, index) {
		w.queue = append(w.queue, index)
	}
	if interrupt && w.interrupt != nil && w.current == index {
		w.interrupt()
	}
	select {
	case w.changed <- struct{}{}:
	default:
	}
}

// next waits for an index and returns it with the context of the attempt.
func (w *worklist) next(ctx context.Context) (string, context.Context, error) {
	for {
		w.mu.Lock()
		if len(w.queue) > 0 && ctx.Err() == nil {
			w.current = w.queue[0]
			w.queue = w.queue[1:]
			attempt, interrupt := context.WithCancel(ctx)
			w.interrupt = interrupt
			w.mu.Unlock()
			return w.current, attempt, nil
		}
		w.mu.Unlock()
		select {
		case <-ctx.Done():
			return "", nil, ctx.Err()
		case <-w.changed:
		}
	}
}

func (w *worklist) done(ctx context.Context, index string, err error) {
	w.mu.Lock()
	w.interrupt()
	w.interrupt = nil
	if err == nil {
		delete(w.failures, index)
		w.mu.Unlock()
		return
	}
	delay := min(100*time.Millisecond<<min(w.failures[index], 6), 5*time.Second)
	w.failures[index]++
	w.mu.Unlock()
	time.AfterFunc(delay, func() {
		if ctx.Err() == nil {
			w.add(index, false)
		}
	})
}
