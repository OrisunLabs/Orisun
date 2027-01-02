package views

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/OrisunLabs/Orisun/rules"
)

// unreachableAfter is how long a boundary may be unknown before the rows that
// wait for it count as blocked. A server that starts activates its boundaries
// one after the other.
const unreachableAfter = 30 * time.Second

// receiver is another boundary that gets the requests of a reaction. Whether it
// recognizes a repeated request depends on its own definitions, so they are
// followed, and each save checks that its rules are still those.
type receiver struct {
	boundary string
	reaction *rules.Reaction

	mu      sync.Mutex
	since   time.Time // when it was first missed
	set     *rules.Set
	ruledAt orisun.Position // of the last change to its rules
	problem error           // why it is unknown
}

func isRule(eventType string) bool {
	return eventType == rules.DefinedEventType || eventType == rules.RetiredEventType
}

// follow keeps the definitions until ctx ends. changed is called after each
// change.
func (r *receiver) follow(ctx context.Context, c *Controllers, changed func()) error {
	err := c.active(r.boundary)
	if err == nil {
		err = r.read(ctx, c, changed)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.problem = err
	return err
}

func (r *receiver) read(ctx context.Context, c *Controllers, changed func()) error {
	through, ruledAt := orisun.NotExistsPosition(), orisun.NotExistsPosition()
	read := func(event orisun.ReadEvent) (rules.Change, error) {
		through = positionOf(event)
		if isRule(event.EventType) {
			ruledAt = through
		}
		return rules.ParseChange(event.EventType, event.Data)
	}
	var changes []rules.Change
	err := orisun.VisitEvents(ctx, c.events, r.boundary, ofTypes(rules.DefinitionEventTypes()), nil, func(event orisun.ReadEvent) error {
		change, err := read(event)
		changes = append(changes, change)
		return err
	})
	if err != nil {
		return err
	}
	set := (*rules.Set)(nil).With(changes...)
	publish := func() {
		r.mu.Lock()
		r.set, r.ruledAt = set, ruledAt
		r.mu.Unlock()
		changed()
	}
	publish()
	return c.definitionsAfter(ctx, r.boundary, through, func(_ context.Context, event orisun.ReadEvent) error {
		change, err := read(event)
		if err != nil {
			return err
		}
		set = set.With(change)
		publish()
		return nil
	})
}

// ready reports whether requests can be sent, and if so, with which check.
// refused is why the boundary cannot answer them. If it is not ready, that may
// change soon.
func (r *receiver) ready() (unchanged orisun.ConsistencyCheck, ready bool, refused error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.set == nil {
		if time.Since(r.since) < unreachableAfter {
			return unchanged, false, nil
		}
		return unchanged, true, statuscode.Errorf(statuscode.FailedPrecondition, "boundary %q cannot be reached: %v", r.boundary, r.problem)
	}
	if err := r.set.Accepts(r.reaction); err != nil {
		return unchanged, true, statuscode.Errorf(statuscode.FailedPrecondition, "boundary %q cannot answer: %v", r.boundary, err)
	}
	return orisun.ConsistencyCheck{Position: r.ruledAt, Criteria: []orisun.ReadCriterion{
		{Tags: []orisun.ReadTag{{Key: orisun.EventTypeKey, Value: rules.DefinedEventType}}},
		{Tags: []orisun.ReadTag{{Key: orisun.EventTypeKey, Value: rules.RetiredEventType}}},
	}}, true, nil
}

// standing makes sure that the log still has this definition of the reaction. A
// save to another boundary cannot check that itself. So a request that is on its
// way while the reaction is retired can still arrive.
func (r *reactor) standing(ctx context.Context) error {
	query := &orisun.Query{}
	for _, criterion := range r.unchanged().Criteria {
		tags := make([]*orisun.Tag, len(criterion.Tags))
		for i, tag := range criterion.Tags {
			tags[i] = &orisun.Tag{Key: tag.Key, Value: tag.Value}
		}
		query.Criteria = append(query.Criteria, &orisun.Criterion{Tags: tags})
	}
	latest, err := r.events.GetBatch(ctx, &orisun.GetEventsRequest{Boundary: r.boundary, Query: query, Count: 1, Direction: orisun.Direction_DESC})
	if err != nil {
		return err
	}
	if len(latest) == 0 || positionOf(latest[0]) != r.reaction.Position() {
		return fmt.Errorf("reaction %q has been retired or replaced", r.reaction.Name())
	}
	return nil
}

func savePrepared(ctx context.Context, saver orisun.EventsSaver, boundary string, event orisun.PreparedEvent, unchanged orisun.ConsistencyCheck) (orisun.Position, error) {
	commit, prepare, err := saver.SavePrepared(ctx, orisun.PreparedEventBatch{event}, boundary, []orisun.ConsistencyCheck{unchanged})
	if err != nil {
		return orisun.Position{}, err
	}
	at, err := strconv.ParseInt(commit, 10, 64)
	return orisun.Position{CommitPosition: at, PreparePosition: prepare}, err
}
