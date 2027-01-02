package views

import (
	"context"
	"fmt"
	"maps"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	coreeventstore "github.com/OrisunLabs/Orisun/eventstore"
	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/logging"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/OrisunLabs/Orisun/rules"
	"github.com/goccy/go-json"
)

const (
	// reactionPage is how many rows a reaction reads at once, and
	// reactionSaves how many of their requests it saves at the same time.
	reactionPage  = 500
	reactionSaves = 16

	// A refused request is tried again after these delays, each twice the last.
	firstRetry = time.Second
	lastRetry  = time.Hour
)

// reactor saves the requests of one reaction. It knows only which of them were
// refused or have just been saved. Without that it would still be right, because
// a rule recognizes a repeated request, but it would try too often.
type reactor struct {
	storage  Storage
	saver    orisun.EventsSaver
	events   orisun.EventsRetriever
	reader   *Reader
	boundary string
	reaction *rules.Reaction
	receiver *receiver // nil if the requests stay in the boundary
	follow   func(context.Context)
	logger   logging.Logger

	active atomic.Pointer[rules.Set]
	// again is set if a changed definition may let refused requests pass.
	again atomic.Bool
	wake  chan struct{}

	// Only run uses these.
	attempts map[string]*attempt // by the key of the row
	reported map[string]string   // what $ReactionBlocked last said of a row
	saved    orisun.Position     // of the last request
}

// attempt is what happened to the request of a row.
type attempt struct {
	request string // or why there is none
	sent    bool   // another boundary has the request
	saved   bool
	delay   time.Duration
	retryAt time.Time
}

func newReactor(c *Controllers, boundary string, reaction *rules.Reaction, active *rules.Set) *reactor {
	r := &reactor{
		storage: c.storage, saver: c.saver, events: c.events, reader: NewReader(c.storage, c.events), boundary: boundary, reaction: reaction, logger: c.logger,
		wake: make(chan struct{}, 1), attempts: make(map[string]*attempt), saved: orisun.NotExistsPosition(),
	}
	r.active.Store(active)
	if to := reaction.To(); to != "" {
		r.receiver = &receiver{boundary: to, reaction: reaction, since: time.Now()}
		r.follow = func(ctx context.Context) {
			c.retry(ctx, fmt.Sprintf("Reaction %q of %s to %s", reaction.Name(), boundary, to), func(ctx context.Context) error {
				return r.receiver.follow(ctx, c, func() {
					r.again.Store(true)
					r.awake()
				})
			})
		}
	}
	return r
}

// reactors are those of one boundary.
type reactors struct {
	mu     sync.Mutex
	byName map[string]*reactor
}

func (r *reactors) put(added *reactor) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.byName == nil {
		r.byName = make(map[string]*reactor)
	}
	r.byName[added.reaction.Name()] = added
}

func (r *reactors) remove(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.byName, name)
}

func (r *reactors) wakeFor(view string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, one := range r.byName {
		if one.reaction.View() == view {
			one.awake()
		}
	}
}

func (r *reactors) update(active *rules.Set) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, one := range r.byName {
		one.active.Store(active)
		one.again.Store(true)
		one.awake()
	}
}

func (r *reactor) awake() {
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

// run works until the context ends or the database cannot be used.
func (r *reactor) run(ctx context.Context) error {
	if r.follow != nil {
		ctx, cancel := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() {
			defer close(done)
			r.follow(ctx)
		}()
		defer func() {
			cancel()
			<-done
		}()
	}
	if r.reported == nil {
		if err := r.readReports(ctx); err != nil {
			return err
		}
	}
	// What another server did last must be in the view, or its requests would be
	// sent again.
	newest, err := r.events.GetBatch(ctx, &orisun.GetEventsRequest{Boundary: r.boundary, Count: 1, Direction: orisun.Direction_DESC})
	if err != nil {
		return err
	}
	if len(newest) > 0 {
		r.saved = positionOf(newest[0])
	}
	for {
		began := time.Now()
		next, err := r.pass(ctx)
		if statuscode.CodeOf(err) == statuscode.FailedPrecondition {
			// The view has stopped, which only a new definition of it can change.
			r.logger.Warnf("Reaction %q of %s waits: %v", r.reaction.Name(), r.boundary, err)
			next, err = &pause{}, nil
		}
		if err != nil {
			return err
		}
		if next == nil {
			continue
		}
		// Rows that wait for their retry are read each time. Many of them must not
		// keep the database busy.
		next.earliest = time.Now().Add(4 * time.Since(began))
		if err := r.sleep(ctx, *next); err != nil {
			return err
		}
	}
}

// pause says when there may be work again, unless the view changes first.
type pause struct {
	due      time.Time // by the time that dates events; zero if no row will be due
	retryAt  time.Time // by the time of this computer; zero for no retry
	earliest time.Time
}

func (r *reactor) sleep(ctx context.Context, until pause) error {
	select {
	case <-time.After(time.Until(until.earliest)):
	case <-ctx.Done():
		return ctx.Err()
	}
	// The time that dates events can jump, so it is read again and again.
	ticks := time.NewTicker(time.Second)
	defer ticks.Stop()
	for {
		if !until.retryAt.IsZero() && !time.Now().Before(until.retryAt) {
			return nil
		}
		if !until.due.IsZero() {
			now, err := r.storage.Now(ctx)
			if err != nil || !now.Before(until.due) {
				return err
			}
		}
		select {
		case <-r.wake:
			return nil
		case <-ticks.C:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// duePlans selects the rows that are due. Dates and moments are apart in an
// index, so each has a plan of its own.
func duePlans(reaction *rules.Reaction, now time.Time, limit uint32) ([]Plan, error) {
	if reaction.Due() == "" {
		return []Plan{{View: reaction.View(), Limit: limit}}, nil
	}
	date, moment, err := reaction.Limits(now)
	return []Plan{dueWithin(reaction, "lte", date, limit), dueWithin(reaction, "lte", moment, limit)}, err
}

func dueWithin(reaction *rules.Reaction, operator, limit string, count uint32) Plan {
	// A date also reads as the moment at which it begins. That would find the
	// same rows twice.
	ranges := rules.RowRanges(operator, limit)[:1]
	return Plan{
		View: reaction.View(), Limit: count, Order: []coreeventstore.ViewOrder{{Field: reaction.Due()}},
		Where: Filter{{{Field: reaction.Due(), Ranges: ranges}}},
	}
}

// nextDue finds when the first row that is not due yet will be.
func (r *reactor) nextDue(ctx context.Context, now time.Time) (time.Time, error) {
	var next time.Time
	if r.reaction.Due() == "" {
		return next, nil
	}
	date, moment, err := r.reaction.Limits(now)
	if err != nil {
		return next, err
	}
	for _, limit := range []string{date, moment} {
		result, err := r.reader.read(ctx, r.boundary, dueWithin(r.reaction, "gt", limit, 1))
		if err != nil {
			return next, err
		}
		for _, row := range result.Rows {
			if at, ok := r.reaction.DueAt(row.Data); ok && (next.IsZero() || at.Before(next)) {
				next = at
			}
		}
	}
	return next, nil
}

// pass goes through all rows that are due once. It returns nil if it saved
// something, because the next pass then has to see what came of it.
func (r *reactor) pass(ctx context.Context) (*pause, error) {
	if r.receiver != nil {
		if _, ready, _ := r.receiver.ready(); !ready {
			return &pause{retryAt: time.Now().Add(time.Second)}, nil
		}
	}
	if r.again.Swap(false) {
		for _, a := range r.attempts {
			a.retryAt, a.delay = time.Time{}, 0
		}
	}
	if err := r.reader.wait(ctx, r.boundary, r.reaction.View(), r.saved); err != nil {
		return nil, err
	}
	now, err := r.storage.Now(ctx)
	if err != nil {
		return nil, err
	}
	plans, err := duePlans(r.reaction, now, reactionPage)
	if err != nil {
		return nil, err
	}
	seen := make(map[string]bool)
	saved := false
	until := &pause{}
	for _, plan := range plans {
		for {
			result, err := r.reader.read(ctx, r.boundary, plan)
			if err != nil {
				return nil, err
			}
			some, err := r.work(ctx, now, result.Rows, seen, until)
			saved = saved || some
			if err != nil {
				return nil, err
			}
			if len(result.Rows) < reactionPage {
				break
			}
			plan.After = result.Rows[len(result.Rows)-1].At
		}
	}
	gone := func(key string) bool { return !seen[key] }
	maps.DeleteFunc(r.attempts, func(key string, _ *attempt) bool { return gone(key) })
	maps.DeleteFunc(r.reported, func(key, _ string) bool { return gone(key) })
	if saved {
		return nil, nil
	}
	until.due, err = r.nextDue(ctx, now)
	return until, err
}

// work saves the requests of some rows that are due, and notes what became of
// them. It reports whether it saved any.
func (r *reactor) work(ctx context.Context, now time.Time, rows []StoredRow, seen map[string]bool, until *pause) (bool, error) {
	type job struct {
		key     string
		attempt *attempt
		request rules.Request
		then    rules.Request
		refused error
		// by is the request that was refused, if not the first.
		by     rules.Request
		failed error
		at     orisun.Position
	}
	var jobs []*job
	active := r.active.Load()
	var accepts orisun.ConsistencyCheck
	var unable error
	if r.receiver != nil {
		if accepts, _, unable = r.receiver.ready(); unable == nil && len(rows) > 0 {
			if err := r.standing(ctx); err != nil {
				return false, err
			}
		}
	}
	for _, row := range rows {
		key := row.At[len(row.At)-1]
		if at, ok := r.reaction.DueAt(row.Data); !ok || at.After(now) {
			continue // text that is not a time can sort before one
		}
		seen[key] = true
		request, err := r.reaction.Request(active, row.Data)
		var then rules.Request
		if err == nil && r.receiver != nil {
			then, err = r.reaction.Then(active, row.Data)
		}
		identity := request.Data + then.Data
		if err != nil {
			identity = err.Error()
		}
		a := r.attempts[key]
		if a == nil || a.request != identity {
			a = &attempt{request: identity}
			r.attempts[key] = a
		}
		if time.Now().Before(a.retryAt) {
			until.retry(a.retryAt)
			continue
		}
		if a.saved {
			last := request
			if r.receiver != nil {
				last = then
			}
			err = fmt.Errorf("%s was saved, but the row still asks for the same request; a fact has to change the row", last.EventType)
		}
		if err == nil && !a.sent {
			err = unable
		}
		jobs = append(jobs, &job{key: key, attempt: a, request: request, then: then, by: request, refused: err})
	}

	var saves sync.WaitGroup
	slots := make(chan struct{}, reactionSaves)
	for _, j := range jobs {
		if j.refused != nil {
			continue
		}
		slots <- struct{}{}
		saves.Go(func() {
			defer func() { <-slots }()
			last := j.request
			if r.receiver != nil {
				if !j.attempt.sent {
					_, j.failed = savePrepared(ctx, r.saver, r.receiver.boundary, r.event(j.request), accepts)
					j.attempt.sent = j.failed == nil
				}
				last = j.then
			}
			if j.failed == nil {
				j.by = last
				j.at, j.failed = r.save(ctx, r.event(last))
			}
			if code := statuscode.CodeOf(j.failed); j.failed != nil && (code == statuscode.FailedPrecondition || code == statuscode.InvalidArgument) {
				j.refused, j.failed = j.failed, nil
			}
		})
	}
	saves.Wait()

	saved := false
	var failed error
	for _, j := range jobs {
		switch {
		case j.failed != nil:
			failed = j.failed
		case j.refused != nil:
			j.attempt.delay = min(max(2*j.attempt.delay, firstRetry), lastRetry)
			j.attempt.retryAt = time.Now().Add(j.attempt.delay)
			until.retry(j.attempt.retryAt)
			if err := r.report(ctx, j.key, j.by, j.refused); err != nil {
				failed = err
			}
		default:
			saved, j.attempt.saved = true, true
			if j.at.PreparePosition > r.saved.PreparePosition {
				r.saved = j.at
			}
		}
	}
	return saved, failed
}

func (p *pause) retry(at time.Time) {
	if p.retryAt.IsZero() || at.Before(p.retryAt) {
		p.retryAt = at
	}
}

// save is refused once the log retires or replaces the reaction, even before
// this server learns of it. Only a reaction that is defined can rely on the rule
// that recognizes its requests.
func (r *reactor) save(ctx context.Context, event orisun.PreparedEvent) (orisun.Position, error) {
	return savePrepared(ctx, r.saver, r.boundary, event, r.unchanged())
}

func (r *reactor) unchanged() orisun.ConsistencyCheck {
	name := orisun.ReadTag{Key: "reaction", Value: r.reaction.Name()}
	return orisun.ConsistencyCheck{Position: r.reaction.Position(), Criteria: []orisun.ReadCriterion{
		{Tags: []orisun.ReadTag{{Key: orisun.EventTypeKey, Value: orisun.ReactionDefinedEventType}, name}},
		{Tags: []orisun.ReadTag{{Key: orisun.EventTypeKey, Value: orisun.ReactionRetiredEventType}, name}},
	}}
}

// sentByKey names the reaction that sent a request in the request's metadata.
const sentByKey = "$sent_by"

// event tells in its metadata where the request came from. Its facts carry the
// same.
func (r *reactor) event(request rules.Request) orisun.PreparedEvent {
	from := map[string]string{"reaction": r.reaction.Name()}
	if r.receiver != nil {
		from["boundary"] = r.boundary
	}
	encoded, _ := json.Marshal(map[string]any{sentByKey: from}) // text always encodes
	return orisun.PreparedEvent{EventType: request.EventType, DataJSON: request.Data, MetadataJSON: string(encoded)}
}

// blocked is the data of $ReactionBlocked.
type blocked struct {
	Reaction   string          `json:"reaction"`
	Definition orisun.Position `json:"definition"`
	Row        json.RawMessage `json:"row"` // the values of its key
	EventType  string          `json:"event_type"`
	Request    json.RawMessage `json:"request,omitempty"`
	Reason     string          `json:"reason"`
}

// report saves that a row is blocked, once for each request.
func (r *reactor) report(ctx context.Context, key string, request rules.Request, reason error) error {
	identity := sameJSON(request.Data)
	if request.Data == "" {
		identity = reason.Error()
	}
	if r.reported[key] == identity {
		return nil
	}
	data, err := json.Marshal(blocked{
		Reaction: r.reaction.Name(), Definition: r.reaction.Position(), Row: json.RawMessage(key),
		EventType: request.EventType, Request: json.RawMessage(request.Data), Reason: reason.Error(),
	})
	if err != nil {
		return err
	}
	if _, err = r.save(ctx, orisun.PreparedEvent{EventType: orisun.ReactionBlockedEventType, DataJSON: string(data), MetadataJSON: "{}"}); err == nil {
		r.reported[key] = identity
	}
	return err
}

// readReports learns what this definition of the reaction already reported.
func (r *reactor) readReports(ctx context.Context) error {
	reported := make(map[string]string)
	after := r.reaction.Position()
	query := &orisun.Query{Criteria: []*orisun.Criterion{{Tags: []*orisun.Tag{
		{Key: orisun.EventTypeKey, Value: orisun.ReactionBlockedEventType}, {Key: "reaction", Value: r.reaction.Name()},
	}}}}
	err := orisun.VisitEvents(ctx, r.events, r.boundary, query, &after, func(event orisun.ReadEvent) error {
		var was blocked
		if err := json.Unmarshal([]byte(event.Data), &was); err != nil {
			return err
		}
		identity := was.Reason
		if was.Request != nil {
			identity = sameJSON(string(was.Request))
		}
		reported[sameJSON(string(was.Row))] = identity
		return nil
	})
	if err == nil {
		r.reported = reported
	}
	return err
}

// sameJSON spells JSON in one way, because a database may return another than it
// was given. Text that is not JSON stays as it is.
func sameJSON(text string) string {
	var value any
	decoder := json.NewDecoder(strings.NewReader(text))
	decoder.UseNumber()
	if decoder.Decode(&value) != nil {
		return text
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		return text
	}
	return string(encoded)
}
