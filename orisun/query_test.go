//go:build !orisun_embedded

package orisun

import (
	"context"
	"errors"
	"math"
	"testing"

	coreeventstore "github.com/OrisunLabs/Orisun/eventstore"
	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/stretchr/testify/require"
)

// logReader reads an in-memory log as backends do: inclusive positions and one
// snapshot per call. before runs ahead of each read with that read's number.
type logReader struct {
	EventsRetriever
	log    ReadEventBatch
	before func(read int)
	reads  int
}

func (r *logReader) GetBatch(_ context.Context, req *GetEventsRequest) (ReadEventBatch, error) {
	r.reads++
	if r.before != nil {
		r.before(r.reads)
	}
	var batch ReadEventBatch
	for i := range r.log {
		event := r.log[i]
		if req.Direction == Direction_DESC {
			event = r.log[len(r.log)-1-i]
		}
		if req.FromPosition != nil {
			position := event.position()
			if order := ComparePositions(&position, req.FromPosition); order != IsEqual && (order == IsLessThan) == (req.Direction == Direction_ASC) {
				continue
			}
		}
		if batch = append(batch, event); len(batch) == int(req.Count) {
			break
		}
	}
	return batch, nil
}

func (r *logReader) add(n int) {
	for range n {
		next := int64(len(r.log))
		r.log = append(r.log, drainEvent(next+1, next))
	}
}

type queryOutcome struct {
	events  []int64
	context *coreeventstore.Position
}

func runQuery(t *testing.T, reader EventsRetriever, request coreeventstore.QueryRequest) queryOutcome {
	t.Helper()
	request.Boundary = "orders"
	var outcome queryOutcome
	store := &EventStore{getEventsFn: reader, logger: noopLogger{}}
	require.NoError(t, store.Query(t.Context(), request, func(_ context.Context, response coreeventstore.QueryResponse) error {
		require.Nil(t, outcome.context, "nothing follows the context position")
		if response.Event != nil {
			outcome.events = append(outcome.events, response.Event.Position.PreparePosition)
		}
		outcome.context = response.ContextPosition
		return nil
	}))
	return outcome
}

func TestQueryPagesThroughEveryMatch(t *testing.T) {
	page := int(DefaultReadBatchSize)
	for _, size := range []int{0, 1, page - 1, page, page + 1, 2*page - 1, 2 * page, 3*page + 7} {
		reader := &logReader{}
		reader.add(size)
		ascending := runQuery(t, reader, coreeventstore.QueryRequest{})
		descending := runQuery(t, reader, coreeventstore.QueryRequest{Direction: coreeventstore.DirectionDescending, Limit: 0})
		require.Len(t, ascending.events, size)
		require.Len(t, descending.events, size)
		for i := range size {
			require.EqualValues(t, i, ascending.events[i])
			require.EqualValues(t, size-1-i, descending.events[i])
		}
		want := coreeventstore.NotExistsPosition()
		if size > 0 {
			want = coreeventstore.Position{CommitPosition: int64(size), PreparePosition: int64(size - 1)}
		}
		require.Equal(t, &want, ascending.context)
		require.Equal(t, &want, descending.context)
	}
}

func TestQueryLimitAndPosition(t *testing.T) {
	reader := &logReader{}
	reader.add(10)
	at := func(prepare int64) *coreeventstore.Position {
		return &coreeventstore.Position{CommitPosition: prepare + 1, PreparePosition: prepare}
	}
	none := coreeventstore.NotExistsPosition()
	for name, test := range map[string]struct {
		request coreeventstore.QueryRequest
		events  []int64
		context *coreeventstore.Position
	}{
		"limit ends the read":             {coreeventstore.QueryRequest{Limit: 2}, []int64{0, 1}, nil},
		"limit equal to the matches":      {coreeventstore.QueryRequest{AfterPosition: at(7), Limit: 2}, []int64{8, 9}, nil},
		"limit above the matches":         {coreeventstore.QueryRequest{AfterPosition: at(7), Limit: 3}, []int64{8, 9}, at(9)},
		"largest limit":                   {coreeventstore.QueryRequest{AfterPosition: at(8), Limit: math.MaxUint32}, []int64{9}, at(9)},
		"after a position with no event":  {coreeventstore.QueryRequest{AfterPosition: &coreeventstore.Position{CommitPosition: 3, PreparePosition: 99}, Limit: 2}, []int64{3, 4}, nil},
		"after the newest event":          {coreeventstore.QueryRequest{AfterPosition: at(9)}, nil, at(9)},
		"after the end":                   {coreeventstore.QueryRequest{AfterPosition: at(50)}, nil, at(9)},
		"after none":                      {coreeventstore.QueryRequest{AfterPosition: &none, Limit: 1}, []int64{0}, nil},
		"descending from a position":      {coreeventstore.QueryRequest{AfterPosition: at(2), Direction: coreeventstore.DirectionDescending}, []int64{1, 0}, nil},
		"descending from the first event": {coreeventstore.QueryRequest{AfterPosition: at(0), Direction: coreeventstore.DirectionDescending}, nil, nil},
		"descending with a limit":         {coreeventstore.QueryRequest{Direction: coreeventstore.DirectionDescending, Limit: 1}, []int64{9}, nil},
	} {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, queryOutcome{test.events, test.context}, runQuery(t, reader, test.request))
		})
	}
}

// A context position must never cover an event the caller was not given.
func TestQueryContextPositionCoversOnlyDeliveredEvents(t *testing.T) {
	for _, after := range []int{0, 5} {
		reader := &logReader{}
		reader.add(after)
		request := coreeventstore.QueryRequest{}
		if after > 0 {
			request.AfterPosition = &coreeventstore.Position{CommitPosition: int64(after), PreparePosition: int64(after - 1)}
		}
		// The first read finds nothing. An event arrives before the newest match
		// is looked up.
		reader.before = func(read int) {
			if read == 2 {
				reader.add(1)
			}
		}
		outcome := runQuery(t, reader, request)
		require.Equal(t, []int64{int64(after)}, outcome.events)
		require.EqualValues(t, after, outcome.context.PreparePosition)
	}
	// Events saved during a descending read are newer than its first event.
	reader := &logReader{}
	reader.add(int(DefaultReadBatchSize) + 1)
	reader.before = func(int) { reader.add(1) }
	outcome := runQuery(t, reader, coreeventstore.QueryRequest{Direction: coreeventstore.DirectionDescending})
	require.Equal(t, outcome.events[0], outcome.context.PreparePosition)
}

func TestQueryReturnsHandlerErrorsUnchanged(t *testing.T) {
	failure := errors.New("stop here")
	reader := &logReader{}
	reader.add(3)
	store := &EventStore{getEventsFn: reader, logger: noopLogger{}}
	calls := 0
	err := store.Query(t.Context(), coreeventstore.QueryRequest{Boundary: "orders"}, func(context.Context, coreeventstore.QueryResponse) error {
		calls++
		return failure
	})
	require.Equal(t, failure, err)
	require.Equal(t, 1, calls)
}

func TestQueryRejectsRequestsWithNoSingleMeaning(t *testing.T) {
	position := coreeventstore.BeginningPosition()
	some := coreeventstore.Query{Criteria: []coreeventstore.Criterion{{Tags: []coreeventstore.Tag{{Key: "k", Value: "v"}}}}}
	for name, request := range map[string]coreeventstore.QueryRequest{
		"no boundary":               {},
		"unknown direction":         {Boundary: "b", Direction: 7},
		"follow and limit":          {Boundary: "b", Follow: true, Limit: 1},
		"follow and descending":     {Boundary: "b", Follow: true, Direction: coreeventstore.DirectionDescending},
		"follow and latest":         {Boundary: "b", Follow: true, LatestPerCriterion: true, Query: some},
		"latest and limit":          {Boundary: "b", LatestPerCriterion: true, Query: some, Limit: 1},
		"latest and position":       {Boundary: "b", LatestPerCriterion: true, Query: some, AfterPosition: &position},
		"latest and descending":     {Boundary: "b", LatestPerCriterion: true, Query: some, Direction: coreeventstore.DirectionDescending},
		"latest of nothing":         {Boundary: "b", LatestPerCriterion: true},
		"latest of an empty one":    {Boundary: "b", LatestPerCriterion: true, Query: coreeventstore.Query{Criteria: make([]coreeventstore.Criterion, 1)}},
		"unknown operator":          {Boundary: "b", Query: coreeventstore.Query{Criteria: []coreeventstore.Criterion{{Tags: []coreeventstore.Tag{{Key: "k", Value: "v", Operator: "like"}}}}}},
		"subscriber without follow": {Boundary: "b", SubscriberName: "s"},
	} {
		t.Run(name, func(t *testing.T) {
			store := &EventStore{getEventsFn: &logReader{}, logger: noopLogger{}}
			err := store.Query(t.Context(), request, func(context.Context, coreeventstore.QueryResponse) error { return nil })
			require.Equal(t, statuscode.InvalidArgument, statuscode.CodeOf(err), "%v", err)
		})
	}
}
