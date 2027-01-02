package views

import (
	"context"
	"errors"
	"time"

	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/OrisunLabs/Orisun/rules"
	"github.com/google/uuid"
)

// Previewer shows what a definition would do, without saving it.
type Previewer struct {
	storage Storage
	events  orisun.EventsRetriever
	active  Active
}

func NewPreviewer(storage Storage, events orisun.EventsRetriever, active Active) *Previewer {
	return &Previewer{storage: storage, events: events, active: active}
}

// ViewPreview is what a proposed view makes of the log.
type ViewPreview struct {
	// Rows are the first rows in order of their key, each a JSON object.
	Rows []string
	// Count is the number of all rows.
	Count int64
	// Failure names the event that would stop the view, and why. The rows are
	// then those before that event, or before the group of events around it.
	Failure string
	// MissingIndexes lists the fields of each index on events that the lookups
	// of the view need and the boundary lacks. Without them, each event that the
	// view follows can scan the log.
	MissingIndexes [][]orisun.BoundaryIndexField
	// Definitions observes every definition that the preview relied on. Save the
	// view with it to be refused if one of them has changed since.
	Definitions *orisun.ConsistencyObservation
}

// ReactionPreview is what a proposed reaction would do now.
type ReactionPreview struct {
	// Requests are the first that it would save.
	Requests []PreviewedRequest
	// Due is the number of rows that are due, and so of all requests. Later is
	// the number of the other rows.
	Due, Later int64
	// Definitions is as in ViewPreview.
	Definitions *orisun.ConsistencyObservation
}

// PreviewedRequest is the request for one row. Rules have not judged it.
type PreviewedRequest struct {
	Row       string // as JSON
	EventType string
	Data      string
	// Problem is why there is no request for the row.
	Problem string
}

// propose returns the definitions of a boundary with one more, and an
// observation of those that exist.
func (p *Previewer) propose(ctx context.Context, boundary, eventType, data string) (*rules.Set, *orisun.ConsistencyObservation, error) {
	existing, observed, err := p.defined(ctx, boundary)
	if err != nil {
		return nil, nil, err
	}
	proposed, err := existing.Propose(eventType, data)
	return proposed, observed, err
}

func (p *Previewer) defined(ctx context.Context, boundary string) (*rules.Set, *orisun.ConsistencyObservation, error) {
	observed := &orisun.ConsistencyObservation{Query: ofTypes(rules.DefinitionEventTypes())}
	last := orisun.NotExistsPosition()
	var changes []rules.Change
	err := orisun.VisitEvents(ctx, p.events, boundary, observed.Query, nil, func(event orisun.ReadEvent) error {
		change, err := rules.ParseChange(event.EventType, event.Data)
		changes = append(changes, change)
		last = positionOf(event)
		return err
	})
	if err != nil {
		return nil, nil, failure(ctx, err)
	}
	observed.Position = &last
	return (*rules.Set)(nil).With(changes...), observed, nil
}

func failure(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return statuscode.FromContextError(ctx.Err())
	}
	if statuscode.CodeOf(err) != statuscode.Unknown {
		return err
	}
	return statuscode.Errorf(statuscode.Internal, "preview: %v", err)
}

// View builds a proposed view from history, apart from those that exist, and
// removes it again. It returns at most limit rows, or 100 if limit is 0, and
// counts all. definition is the data of a
// $ViewDefined event. If ctx ends first, MissingIndexes is still filled.
func (p *Previewer) View(ctx context.Context, boundary, definition string, limit int) (preview ViewPreview, err error) {
	if limit, err = rules.PreviewLimit(limit); err != nil {
		return preview, err
	}
	proposed, observed, err := p.propose(ctx, boundary, orisun.ViewDefinedEventType, definition)
	if err != nil {
		return preview, err
	}
	preview.Definitions = observed
	view, err := proposed.View(definition)
	if err != nil {
		return preview, statuscode.New(statuscode.InvalidArgument, err.Error())
	}
	if preview.MissingIndexes, err = p.storage.MissingIndexes(ctx, boundary, view.IndexNeeds()); err != nil {
		return preview, failure(ctx, err)
	}
	// No view has this name. Should this server stop now, the next controller of
	// the boundary removes the build.
	name := "$preview/" + uuid.NewString()
	build, err := p.storage.Create(ctx, boundary, Build{View: name, Definition: definition, Through: Mark{Position: orisun.NotExistsPosition()}}, view.Indexes())
	if err != nil {
		return preview, failure(ctx, err)
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		if removed := p.storage.Remove(cleanup, boundary, build.ID); err == nil && removed != nil {
			err = failure(ctx, removed)
		}
	}()
	var batch []rules.FoundEvent
	apply := func() error {
		if len(batch) == 0 {
			return nil
		}
		err := p.storage.Apply(ctx, boundary, build.ID, view, batch)
		batch = batch[:0]
		return err
	}
	err = orisun.VisitEvents(ctx, p.events, boundary, followed(view), nil, func(event orisun.ReadEvent) error {
		batch = append(batch, rules.FoundEvent{Position: positionOf(event), EventType: event.EventType, Data: event.Data, DateCreated: dateText(event.DateCreated)})
		if len(batch) < maxBatch {
			return nil
		}
		return apply()
	})
	if err == nil {
		err = apply()
	}
	if why := (*rules.ViewError)(nil); errors.As(err, &why) {
		preview.Failure = why.Error()
	} else if err != nil {
		return preview, failure(ctx, err)
	}
	if err := p.storage.Serve(ctx, boundary, build.ID); err != nil {
		return preview, failure(ctx, err)
	}
	result, err := p.read(ctx, boundary, Plan{View: name, Limit: uint32(limit), Totals: []TotalPlan{{}}}, limit)
	if err != nil {
		return preview, err
	}
	for _, row := range result.Rows {
		preview.Rows = append(preview.Rows, row.Data)
	}
	preview.Count = count(result.Totals[0])
	return preview, nil
}

// read answers a plan. Once a preview has all the rows that it may show, limit is
// zero and only the totals matter; in a plan, zero would mean all rows.
func (p *Previewer) read(ctx context.Context, boundary string, plan Plan, limit int) (*Result, error) {
	plan.Limit = uint32(max(limit, 1))
	result, err := NewReader(p.storage, p.events).read(ctx, boundary, plan)
	if err == nil {
		result.Rows = result.Rows[:min(len(result.Rows), limit)]
	}
	return result, err
}

func count(groups []Group) (total int64) {
	for _, group := range groups {
		total += group.Count
	}
	return total
}

// Reaction lists at most limit of the requests that a proposed reaction would
// save now, or 100 if limit is 0, and counts all. The view that it follows must be defined. definition is the data of
// a $ReactionDefined event.
func (p *Previewer) Reaction(ctx context.Context, boundary, definition string, limit int) (preview ReactionPreview, err error) {
	if limit, err = rules.PreviewLimit(limit); err != nil {
		return preview, err
	}
	proposed, observed, err := p.propose(ctx, boundary, orisun.ReactionDefinedEventType, definition)
	if err != nil {
		return preview, err
	}
	preview.Definitions = observed
	parsed, err := rules.ParseReaction(definition)
	if err != nil {
		return preview, statuscode.New(statuscode.InvalidArgument, err.Error())
	}
	reaction := proposed.Reaction(parsed.Name())
	if to := reaction.To(); to != "" {
		if err := p.active(to); err != nil {
			return preview, err
		}
		receiver, _, err := p.defined(ctx, to)
		if err != nil {
			return preview, err
		}
		if err := receiver.Accepts(reaction); err != nil {
			return preview, statuscode.Errorf(statuscode.FailedPrecondition, "boundary %q cannot answer: %v", to, err)
		}
	}
	now, err := p.storage.Now(ctx)
	if err != nil {
		return preview, failure(ctx, err)
	}
	plans, err := duePlans(reaction, now, uint32(limit))
	if err != nil {
		return preview, failure(ctx, err)
	}
	for _, plan := range plans {
		plan.Totals = []TotalPlan{{}}
		result, err := p.read(ctx, boundary, plan, limit-len(preview.Requests))
		if err != nil {
			return preview, err
		}
		preview.Due += count(result.Totals[0])
		for _, row := range result.Rows {
			shown := PreviewedRequest{Row: row.Data}
			if at, ok := reaction.DueAt(row.Data); !ok || at.After(now) {
				shown.Problem = "the row is never due, because its field is neither a date nor a moment"
			} else {
				request, err := reaction.Request(proposed, row.Data)
				if err == nil && reaction.To() != "" {
					_, err = reaction.Then(proposed, row.Data)
				}
				if shown.EventType, shown.Data = request.EventType, request.Data; err != nil {
					shown.Problem = err.Error()
				}
			}
			preview.Requests = append(preview.Requests, shown)
		}
	}
	all, err := p.read(ctx, boundary, Plan{View: reaction.View(), Totals: []TotalPlan{{}}}, 0)
	if err != nil {
		return preview, err
	}
	preview.Later = max(count(all.Totals[0])-preview.Due, 0)
	return preview, nil
}
