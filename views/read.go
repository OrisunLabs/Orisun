package views

import (
	"context"
	"fmt"
	"slices"
	"time"

	coreeventstore "github.com/OrisunLabs/Orisun/eventstore"
	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/OrisunLabs/Orisun/rules"
	"github.com/goccy/go-json"
)

// Plan is a read in terms of the text that each row has in rules.Row.Order.
type Plan struct {
	View   string
	Where  Filter
	Order  []coreeventstore.ViewOrder
	After  []string // a text for each of Order, then the key; or nil
	Limit  uint32
	Totals []TotalPlan
}

type TotalPlan struct {
	Where   Filter
	Sum, By string
}

// Filter matches a row if all conditions of any alternative hold. An empty one
// matches every row.
type Filter [][]Condition

// Condition compares one field. A missing field meets no condition.
type Condition struct {
	Field  string
	Not    bool             // none of Texts
	Texts  []string         // one of these, if not empty
	Ranges []rules.RowRange // otherwise within one of these
}

// Result is what one snapshot holds for a plan.
type Result struct {
	Build  Build
	Rows   []StoredRow
	Totals [][]Group
}

type StoredRow struct {
	Data string
	At   []string // as in Plan.After
}

// Group counts the rows in which Sum and By of a total have the same raw JSON.
type Group struct {
	By, Value string // empty if missing
	Count     int64
}

// Reader answers reads of views.
type Reader struct {
	storage Storage
	events  orisun.EventsRetriever
}

func NewReader(storage Storage, events orisun.EventsRetriever) *Reader {
	return &Reader{storage: storage, events: events}
}

// Query answers a request that names a view.
func (r *Reader) Query(ctx context.Context, request coreeventstore.QueryRequest, handler coreeventstore.QueryHandler) error {
	if handler == nil {
		return statuscode.New(statuscode.InvalidArgument, "query handler is required")
	}
	plan, err := newPlan(request)
	if err != nil {
		return err
	}
	if request.View.Reached != nil {
		if err := r.wait(ctx, request.Boundary, plan.View, orisun.Position(*request.View.Reached)); err != nil {
			return err
		}
	}
	result, err := r.read(ctx, request.Boundary, plan)
	if err != nil {
		return err
	}
	for _, row := range result.Rows {
		encoded, err := json.Marshal(cursor{Fields: orderFields(plan.Order), At: row.At})
		if err != nil {
			return err
		}
		if err := handler(ctx, coreeventstore.QueryResponse{Row: &coreeventstore.ViewRow{Data: row.Data, Cursor: string(encoded)}}); err != nil {
			return err
		}
	}
	for i, groups := range result.Totals {
		totals, err := addUp(i, plan.Totals[i], groups)
		if err != nil {
			return statuscode.New(statuscode.FailedPrecondition, err.Error())
		}
		for j := range totals {
			if err := handler(ctx, coreeventstore.QueryResponse{Total: &totals[j]}); err != nil {
				return err
			}
		}
	}
	position := coreeventstore.Position(result.Build.Through.Position)
	return handler(ctx, coreeventstore.QueryResponse{ContextPosition: &position})
}

// read fails unless a build is there to read.
func (r *Reader) read(ctx context.Context, boundary string, plan Plan) (*Result, error) {
	result, err := r.storage.Read(ctx, boundary, plan)
	if err != nil {
		if ctx.Err() != nil {
			return nil, statuscode.FromContextError(ctx.Err())
		}
		return nil, statuscode.Errorf(statuscode.Internal, "read view %q: %v", plan.View, err)
	}
	if result == nil || result.Build.Failure != "" {
		return nil, r.unreadable(ctx, boundary, plan.View)
	}
	return result, nil
}

// serving returns the build that readers see.
func (r *Reader) serving(ctx context.Context, boundary, view string) (Build, error) {
	builds, err := r.storage.Builds(ctx, boundary)
	if err != nil {
		if ctx.Err() != nil {
			return Build{}, statuscode.FromContextError(ctx.Err())
		}
		return Build{}, statuscode.Errorf(statuscode.Internal, "read view %q: %v", view, err)
	}
	for _, build := range builds {
		if build.View == view && build.Serving && build.Failure == "" {
			return build, nil
		}
	}
	return Build{}, r.unreadable(ctx, boundary, view)
}

// unreadable explains why there are no rows to read. Only the latest definition
// counts: an earlier one that failed is about to be replaced.
func (r *Reader) unreadable(ctx context.Context, boundary, view string) error {
	defined, err := latest(ctx, r.events, boundary, definitionTypes, orisun.ReadTag{Key: "view", Value: view})
	if err != nil {
		return err
	}
	if defined == nil || defined.EventType == orisun.ViewRetiredEventType {
		return statuscode.Errorf(statuscode.NotFound, "view %q is not defined", view)
	}
	builds, err := r.storage.Builds(ctx, boundary)
	if err != nil {
		return statuscode.Errorf(statuscode.Internal, "read view %q: %v", view, err)
	}
	for _, build := range builds {
		if build.View == view && build.Defined == positionOf(*defined) && build.Failure != "" {
			return statuscode.Errorf(statuscode.FailedPrecondition, "view %q has stopped and must be defined again: %s", view, build.Failure)
		}
	}
	return statuscode.Errorf(statuscode.Unavailable, "view %q is being built", view)
}

// wait returns once the served build includes every event up to a position. A
// view moves only with events that it follows, so the last of those counts.
func (r *Reader) wait(ctx context.Context, boundary, view string, reached orisun.Position) error {
	backoff := orisun.Backoff{Base: time.Millisecond, Max: 50 * time.Millisecond}
	definition := ""
	var last orisun.Position
	for {
		build, err := r.serving(ctx, boundary, view)
		if err != nil && statuscode.CodeOf(err) != statuscode.Unavailable {
			return err
		}
		if err == nil {
			if orisun.ComparePositions(&reached, &build.Through.Position) != orisun.IsGreaterThan {
				return nil
			}
			if definition != build.Definition {
				view, err := rules.ParseView(build.Definition)
				if err != nil {
					return statuscode.New(statuscode.Internal, err.Error())
				}
				if last, err = lastFollowed(ctx, r.events, boundary, view, reached); err != nil {
					return err
				}
				definition = build.Definition
			}
			if orisun.ComparePositions(&last, &build.Through.Position) != orisun.IsGreaterThan {
				return nil
			}
		}
		if err := backoff.Wait(ctx); err != nil {
			return statuscode.FromContextError(ctx.Err())
		}
	}
}

// lastFollowed finds the newest event up to a position that a view follows.
func lastFollowed(ctx context.Context, events orisun.EventsRetriever, boundary string, view *rules.View, reached orisun.Position) (orisun.Position, error) {
	batch, err := events.GetBatch(ctx, &orisun.GetEventsRequest{
		Boundary: boundary, Query: followed(view), Direction: orisun.Direction_DESC, FromPosition: &reached, Count: 1,
	})
	if err != nil || len(batch) == 0 {
		return orisun.NotExistsPosition(), err
	}
	return positionOf(batch[0]), nil
}

func newPlan(request coreeventstore.QueryRequest) (Plan, error) {
	invalid := func(message string) (Plan, error) { return Plan{}, statuscode.New(statuscode.InvalidArgument, message) }
	view := request.View
	switch {
	case request.Boundary == "" || view.Name == "":
		return invalid("boundary and the name of the view are required")
	case request.AfterPosition != nil || request.Direction != coreeventstore.DirectionAscending || request.LatestPerCriterion || request.Follow || request.SubscriberName != "":
		return invalid("a view is read by query, limit, and the fields of view only")
	}
	plan := Plan{View: view.Name, Order: view.OrderBy, Limit: request.Limit}
	var err error
	if plan.Where, err = newFilter(request.Query); err != nil {
		return Plan{}, err
	}
	seen := make(map[string]bool)
	for _, order := range view.OrderBy {
		if seen[order.Field] {
			return invalid("every field to order by needs a name of its own")
		}
		if err := rules.CheckRowField(order.Field); err != nil {
			return invalid("order by: " + err.Error())
		}
		seen[order.Field] = true
	}
	for _, total := range view.Totals {
		for _, field := range []string{total.Sum, total.By} {
			if err := rules.CheckRowField(field); field != "" && err != nil {
				return invalid("totals: " + err.Error())
			}
		}
		where, err := newFilter(total.Query)
		if err != nil {
			return Plan{}, err
		}
		plan.Totals = append(plan.Totals, TotalPlan{Where: where, Sum: total.Sum, By: total.By})
	}
	if view.AfterRow != "" {
		var at cursor
		if err := json.Unmarshal([]byte(view.AfterRow), &at); err != nil || !slices.Equal(at.Fields, orderFields(view.OrderBy)) || len(at.At) != len(at.Fields)+1 {
			return invalid("the cursor belongs to a read with another order")
		}
		plan.After = at.At
	}
	return plan, nil
}

// cursor is the place of a row. It fits a read by the same fields, in either
// direction.
type cursor struct {
	Fields []string `json:"by"`
	At     []string `json:"at"`
}

func orderFields(order []coreeventstore.ViewOrder) []string {
	fields := make([]string, len(order))
	for i := range order {
		fields[i] = order[i].Field
	}
	return fields
}

func newFilter(query coreeventstore.Query) (Filter, error) {
	var filter Filter
	for _, criterion := range query.Criteria {
		if len(criterion.Tags) == 0 {
			return nil, statuscode.New(statuscode.InvalidArgument, "every criterion needs a tag")
		}
		conditions := make([]Condition, len(criterion.Tags))
		for i, tag := range criterion.Tags {
			if err := orisun.ValidateTag(tag.Key, tag.Value, tag.Operator); err != nil {
				return nil, err
			}
			if err := rules.CheckRowField(tag.Key); err != nil {
				return nil, statuscode.New(statuscode.InvalidArgument, err.Error())
			}
			operator, _ := orisun.CanonicalTagOperator(tag.Operator)
			conditions[i] = Condition{Field: tag.Key, Not: operator == "ne"}
			if operator == "eq" || operator == "ne" {
				conditions[i].Texts = rules.RowTexts(tag.Value)
			} else {
				conditions[i].Ranges = rules.RowRanges(operator, tag.Value)
			}
		}
		filter = append(filter, conditions)
	}
	return filter, nil
}

func addUp(index int, plan TotalPlan, groups []Group) ([]coreeventstore.ViewTotalResult, error) {
	var totals []coreeventstore.ViewTotalResult
	var sums []*rules.RowSum
	places := make(map[string]int)
	place := func(by string) int {
		at, ok := places[by]
		if !ok {
			at = len(totals)
			places[by] = at
			totals = append(totals, coreeventstore.ViewTotalResult{Total: index, By: by})
			sums = append(sums, &rules.RowSum{})
		}
		return at
	}
	if plan.By == "" {
		place("") // there is a total even if there are no rows
	}
	for _, group := range groups {
		at := place(plainText(group.By))
		totals[at].Count += group.Count
		if plan.Sum != "" && group.Value != "" && group.Value != "null" {
			if err := sums[at].Add(group.Value, group.Count); err != nil {
				return nil, fmt.Errorf("total of field %q: %w", plan.Sum, err)
			}
		}
	}
	for i := range totals {
		if plan.Sum != "" {
			totals[i].Sum = sums[i].String()
		}
	}
	return totals, nil
}

// plainText is what a raw JSON value reads as.
func plainText(raw string) string {
	var text string
	if json.Unmarshal([]byte(raw), &text) == nil {
		return text
	}
	return raw
}
