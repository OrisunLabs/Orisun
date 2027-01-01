package views

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	coreeventstore "github.com/OrisunLabs/Orisun/eventstore"
	"github.com/OrisunLabs/Orisun/logging"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/OrisunLabs/Orisun/rules"
	"github.com/goccy/go-json"
	"github.com/google/uuid"
	"golang.org/x/sync/errgroup"
)

// maxBatch bounds the events that one transaction applies.
const maxBatch = 500

// Subscribe follows a boundary's events until the context ends.
type Subscribe func(context.Context, coreeventstore.SubscribeRequest, coreeventstore.EventHandler) error

// Controllers keeps the views of every boundary up to date. Each boundary has
// at most one active controller in the cluster, chosen by a lease.
type Controllers struct {
	storage   Storage
	saver     orisun.EventsSaver
	events    orisun.EventsRetriever
	locks     orisun.LockProvider
	subscribe Subscribe
	logger    logging.Logger

	ctx     context.Context
	cancel  context.CancelFunc
	workers sync.WaitGroup

	mu      sync.Mutex
	started map[string]bool
}

func StartControllers(
	ctx context.Context,
	storage Storage,
	saver orisun.EventsSaver,
	events orisun.EventsRetriever,
	locks orisun.LockProvider,
	subscribe Subscribe,
	logger logging.Logger,
) *Controllers {
	c := &Controllers{storage: storage, saver: saver, events: events, locks: locks, subscribe: subscribe, logger: logger, started: make(map[string]bool)}
	c.ctx, c.cancel = context.WithCancel(ctx)
	return c
}

// StartBoundary follows the views of one boundary, which must be ready for
// reads and subscriptions.
func (c *Controllers) StartBoundary(boundary string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.started[boundary] || c.ctx.Err() != nil {
		return
	}
	c.started[boundary] = true
	c.workers.Go(func() {
		c.retry(c.ctx, "Views of "+boundary, func(ctx context.Context) error {
			lease, err := c.locks.AcquireLock(ctx, boundary+"__orisun/view-controller")
			if err != nil {
				if c.logger.IsDebugEnabled() {
					c.logger.Debugf("View controller of %s is not active on this node: %v", boundary, err)
				}
				return errStandby
			}
			defer lease.Release()
			return c.control(lease.Context(), boundary)
		})
	})
}

// Stop waits until nothing changes a view any more.
func (c *Controllers) Stop() {
	c.mu.Lock()
	c.cancel()
	c.mu.Unlock()
	c.workers.Wait()
}

var errStandby = errors.New("another node holds the lease")

// retry runs work until it succeeds or the context ends.
func (c *Controllers) retry(ctx context.Context, what string, work func(context.Context) error) {
	backoff := orisun.Backoff{Base: 100 * time.Millisecond, Max: 5 * time.Second}
	for ctx.Err() == nil {
		began := time.Now()
		err := work(ctx)
		if err == nil || ctx.Err() != nil {
			return
		}
		if time.Since(began) > time.Minute {
			backoff.Reset()
		}
		if !errors.Is(err, errStandby) {
			c.logger.Warnf("%s: %v - will retry", what, err)
		}
		_ = backoff.Wait(ctx)
	}
}

var definitionTypes = []string{orisun.ViewDefinedEventType, orisun.ViewRetiredEventType}

// control runs one worker for each defined view, and starts it again when its
// definition changes.
func (c *Controllers) control(ctx context.Context, boundary string) error {
	defined := make(map[string]definition)
	read := func(event orisun.ReadEvent) (string, error) {
		name, err := viewName(event.Data)
		if err != nil {
			return "", err
		}
		if event.EventType == orisun.ViewRetiredEventType {
			delete(defined, name)
		} else {
			defined[name] = definition{view: name, position: positionOf(event), data: event.Data}
		}
		return name, nil
	}
	through, err := scan(ctx, c.events, boundary, definitionTypes, func(event orisun.ReadEvent) error {
		_, err := read(event)
		return err
	})
	if err != nil {
		return err
	}
	builds, err := c.storage.Builds(ctx, boundary)
	if err != nil {
		return err
	}
	for _, build := range builds {
		if _, ok := defined[build.View]; !ok {
			if err := c.storage.Remove(ctx, boundary, build.ID); err != nil {
				return err
			}
		}
	}

	type worker struct {
		cancel context.CancelFunc
		done   chan struct{}
	}
	ctx, cancel := context.WithCancel(ctx)
	running := make(map[string]worker)
	defer func() {
		cancel()
		for _, w := range running {
			<-w.done
		}
	}()
	start := func(d definition) {
		workerCtx, cancel := context.WithCancel(ctx)
		w := worker{cancel: cancel, done: make(chan struct{})}
		running[d.view] = w
		go func() {
			defer close(w.done)
			c.retry(workerCtx, fmt.Sprintf("View %q of %s", d.view, boundary), func(ctx context.Context) error { return c.maintain(ctx, boundary, d) })
		}()
	}
	for _, d := range defined {
		start(d)
	}
	if through.PreparePosition < 0 {
		through = orisun.FirstPosition()
	}
	after := coreeventstore.Position(through)
	query := coreeventstore.Query{}
	for _, eventType := range definitionTypes {
		query.Criteria = append(query.Criteria, coreeventstore.Criterion{Tags: []coreeventstore.Tag{{Key: orisun.EventTypeKey, Value: eventType}}})
	}
	err = c.subscribe(ctx, coreeventstore.SubscribeRequest{
		Boundary: boundary, SubscriberName: "orisun/view-controller-" + uuid.NewString(), AfterPosition: &after, Query: query,
	}, func(ctx context.Context, event coreeventstore.ReadEvent) error {
		name, err := read(orisun.ReadEvent{EventType: event.EventType, Data: event.Data, CommitPosition: event.Position.CommitPosition, PreparePosition: event.Position.PreparePosition})
		if err != nil {
			return err
		}
		if w, ok := running[name]; ok {
			w.cancel()
			<-w.done
			delete(running, name)
		}
		if d, ok := defined[name]; ok {
			start(d)
			return nil
		}
		return c.removeAll(ctx, boundary, name)
	})
	if err == nil {
		err = errors.New("the subscription ended")
	}
	return err
}

func (c *Controllers) removeAll(ctx context.Context, boundary, view string) error {
	builds, err := c.storage.Builds(ctx, boundary)
	for _, build := range builds {
		if err == nil && build.View == view {
			err = c.storage.Remove(ctx, boundary, build.ID)
		}
	}
	return err
}

// maintain follows the log for one definition until the context ends, or
// returns nil if the view cannot go on. Meanwhile an earlier build, if there is
// one, stays up to date for readers until this one replaces it.
func (c *Controllers) maintain(ctx context.Context, boundary string, d definition) error {
	builds, err := c.storage.Builds(ctx, boundary)
	if err != nil {
		return err
	}
	var current, earlier *Build
	for i := range builds {
		build := &builds[i]
		switch {
		case build.View != d.view:
		case build.Defined == d.position && build.Definition == d.data:
			current = build
		case build.Serving && build.Failure == "":
			earlier = build
		case !build.Serving:
			if err := c.storage.Remove(ctx, boundary, build.ID); err != nil {
				return err
			}
		}
	}
	view, err := c.compile(ctx, boundary, d)
	if err != nil {
		return err
	}
	if current == nil {
		created, err := c.storage.Create(ctx, boundary, Build{View: d.view, Definition: d.data, Defined: d.position, Through: Mark{Position: orisun.NotExistsPosition()}}, view.Indexes())
		if err != nil {
			return err
		}
		current = &created
	}
	if current.Failure != "" && earlier == nil {
		return c.record(ctx, boundary, outcome{View: d.view, Definition: d.position, Reason: current.Failure})
	}

	group, groupCtx := errgroup.WithContext(ctx)
	earlierCtx, stopEarlier := context.WithCancel(groupCtx)
	defer stopEarlier()
	earlierDone := make(chan struct{})
	if earlier != nil {
		group.Go(func() error {
			defer close(earlierDone)
			old, err := c.compile(earlierCtx, boundary, definition{view: d.view, position: earlier.Defined, data: earlier.Definition})
			if err == nil {
				_, err = c.follow(earlierCtx, boundary, *earlier, old, nil)
			}
			if earlierCtx.Err() != nil && groupCtx.Err() == nil {
				return nil
			}
			return err
		})
	} else {
		close(earlierDone)
	}
	group.Go(func() error {
		if current.Failure != "" {
			return c.record(groupCtx, boundary, outcome{View: d.view, Definition: d.position, Reason: current.Failure})
		}
		failure, err := c.follow(groupCtx, boundary, *current, view, func(ctx context.Context) error {
			stopEarlier()
			<-earlierDone
			if !current.Serving {
				if err := c.storage.Serve(ctx, boundary, current.ID); err != nil {
					return err
				}
			}
			return c.record(ctx, boundary, outcome{View: d.view, Definition: d.position})
		})
		if err != nil || failure == "" {
			return err
		}
		return c.record(groupCtx, boundary, outcome{View: d.view, Definition: d.position, Reason: failure})
	})
	return group.Wait()
}

// continues reports whether the log still has the last event of a build.
func (c *Controllers) continues(ctx context.Context, boundary string, build Build, view *rules.View) (bool, error) {
	if build.Through.PreparePosition < 0 {
		return true, nil
	}
	batch, err := c.events.GetBatch(ctx, &orisun.GetEventsRequest{
		Boundary: boundary, Query: followed(view), FromPosition: &build.Through.Position, Count: 1, Direction: orisun.Direction_ASC,
	})
	return len(batch) > 0 && positionOf(batch[0]) == build.Through.Position && dateText(batch[0].DateCreated) == build.Through.Date, err
}

func dateText(at time.Time) string { return at.UTC().Format(time.RFC3339Nano) }

// compile reads a view with the functions that existed once its definition was
// saved.
func (c *Controllers) compile(ctx context.Context, boundary string, d definition) (*rules.View, error) {
	var changes []rules.Change
	_, err := scan(ctx, c.events, boundary, []string{orisun.FunctionDefinedEventType, orisun.FunctionRetiredEventType}, func(event orisun.ReadEvent) error {
		if event.CommitPosition > d.position.CommitPosition {
			return nil
		}
		change, err := rules.ParseChange(event.EventType, event.Data)
		changes = append(changes, change)
		return err
	})
	if err != nil {
		return nil, err
	}
	return (*rules.Set)(nil).With(changes...).View(d.data)
}

// record saves the outcome of a definition, unless the log already has it.
func (c *Controllers) record(ctx context.Context, boundary string, o outcome) error {
	known, err := latest(ctx, c.events, boundary, []string{orisun.ViewReadyEventType, orisun.ViewFailedEventType}, orisun.ReadTag{Key: "view", Value: o.View})
	if err != nil {
		return err
	}
	event, err := o.event()
	if err != nil {
		return err
	}
	if known != nil && known.EventType == event.EventType {
		var last outcome
		if err := json.Unmarshal([]byte(known.Data), &last); err != nil {
			return err
		}
		if last == o {
			return nil
		}
	}
	_, _, err = c.saver.SavePrepared(ctx, orisun.PreparedEventBatch{event}, boundary, nil)
	return err
}

// follow applies events until the context ends. It calls ready once the build
// includes every event that existed when it began. It returns why the view
// cannot go on, if that is so.
func (c *Controllers) follow(ctx context.Context, boundary string, build Build, view *rules.View, ready func(context.Context) error) (string, error) {
	if same, err := c.continues(ctx, boundary, build, view); err != nil {
		return "", err
	} else if !same {
		if err := c.storage.Remove(ctx, boundary, build.ID); err != nil {
			return "", err
		}
		return "", errors.New("the log no longer has the last event of the view, which is built again")
	}
	newest, err := c.events.GetBatch(ctx, &orisun.GetEventsRequest{Boundary: boundary, Query: followed(view), Count: 1, Direction: orisun.Direction_DESC})
	if err != nil {
		return "", err
	}
	through := build.Through.Position
	caughtUp := func() error {
		if ready == nil || len(newest) > 0 && through.PreparePosition < newest[0].PreparePosition {
			return nil
		}
		call := ready
		ready = nil
		return call(ctx)
	}
	if err := caughtUp(); err != nil {
		return "", err
	}

	group, groupCtx := errgroup.WithContext(ctx)
	events := make(chan coreeventstore.ReadEvent, maxBatch)
	failure := ""
	group.Go(func() error {
		// Without a position, a subscription would start at the newest event.
		after := coreeventstore.Position(orisun.FirstPosition())
		if through.PreparePosition >= 0 {
			after = coreeventstore.Position(through)
		}
		request := coreeventstore.SubscribeRequest{Boundary: boundary, SubscriberName: "orisun/view-" + uuid.NewString(), AfterPosition: &after}
		for _, eventType := range view.EventTypes() {
			request.Query.Criteria = append(request.Query.Criteria, coreeventstore.Criterion{Tags: []coreeventstore.Tag{{Key: orisun.EventTypeKey, Value: eventType}}})
		}
		err := c.subscribe(groupCtx, request, func(ctx context.Context, event coreeventstore.ReadEvent) error {
			select {
			case events <- event:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
		if err == nil {
			err = errors.New("the subscription ended")
		}
		return err
	})
	group.Go(func() error {
		for {
			batch := make([]coreeventstore.ReadEvent, 0, 16)
			select {
			case event := <-events:
				batch = append(batch, event)
			case <-groupCtx.Done():
				return groupCtx.Err()
			}
			for more := true; more && len(batch) < maxBatch; {
				select {
				case event := <-events:
					batch = append(batch, event)
				default:
					more = false
				}
			}
			err := c.apply(groupCtx, boundary, build.ID, view, batch)
			if why := (*rules.ViewError)(nil); errors.As(err, &why) {
				failure = why.Error()
				if err := c.storage.Fail(groupCtx, boundary, build.ID, failure); err != nil {
					return err
				}
				return errFailed
			}
			if err != nil {
				return err
			}
			through = orisun.Position(batch[len(batch)-1].Position)
			if err := caughtUp(); err != nil {
				return err
			}
		}
	})
	if err := group.Wait(); !errors.Is(err, errFailed) {
		return "", err
	}
	return failure, nil
}

var errFailed = errors.New("the view cannot go on")

func (c *Controllers) apply(ctx context.Context, boundary string, build int64, view *rules.View, batch []coreeventstore.ReadEvent) error {
	last := batch[len(batch)-1]
	through := Mark{Position: orisun.Position(last.Position), Date: dateText(last.DateCreated)}
	return c.storage.Apply(ctx, boundary, build, through, func(rows rules.Rows) error {
		for event := range slices.Values(batch) {
			position := orisun.Position(event.Position)
			err := view.Apply(rules.FoundEvent{
				Position: position, EventType: event.EventType, Data: event.Data, DateCreated: dateText(event.DateCreated),
			}, c.storage.FindBefore(ctx, boundary, position), rows)
			if err != nil {
				return err
			}
		}
		return nil
	})
}
