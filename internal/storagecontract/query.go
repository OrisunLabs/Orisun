package storagecontract

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	coreeventstore "github.com/OrisunLabs/Orisun/eventstore"
	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/stretchr/testify/require"
)

// Query checks that one Query gives the same answers as each read API it
// covers, on a running store with an empty active boundary.
func Query(t *testing.T, store *orisun.OrisunServer, boundary string) {
	save := func(eventType string, order int, consistency ...*orisun.ConsistencyObservation) error {
		_, err := store.SaveEventsV2(t.Context(), []orisun.EventWithMapTags{
			{EventType: eventType, Data: map[string]any{"order": fmt.Sprint(order)}},
			{EventType: "Noted", Data: map[string]any{"order": fmt.Sprint(order)}},
		}, boundary, consistency)
		return err
	}
	for i := range 12 {
		require.NoError(t, save([]string{"Placed", "Shipped"}[i%2], i%3))
	}
	criterion := func(pairs ...string) coreeventstore.Criterion {
		var result coreeventstore.Criterion
		for i := 0; i < len(pairs); i += 2 {
			result.Tags = append(result.Tags, coreeventstore.Tag{Key: pairs[i], Value: pairs[i+1]})
		}
		return result
	}
	storage := func(query coreeventstore.Query) *orisun.Query {
		result := &orisun.Query{}
		for _, criterion := range query.Criteria {
			tags := make([]*orisun.Tag, len(criterion.Tags))
			for i, tag := range criterion.Tags {
				tags[i] = &orisun.Tag{Key: tag.Key, Value: tag.Value, Operator: tag.Operator}
			}
			result.Criteria = append(result.Criteria, &orisun.Criterion{Tags: tags})
		}
		return result
	}
	queries := map[string]coreeventstore.Query{
		"every event":  {},
		"one":          {Criteria: []coreeventstore.Criterion{criterion("order", "1")}},
		"either":       {Criteria: []coreeventstore.Criterion{criterion("__eventType", "Placed", "order", "2"), criterion("__eventType", "Shipped")}},
		"none":         {Criteria: []coreeventstore.Criterion{criterion("order", "absent")}},
		"system event": {Criteria: []coreeventstore.Criterion{criterion("__eventType", orisun.RuleDefinedEventType)}},
	}
	read := func(request coreeventstore.QueryRequest) (events []coreeventstore.Position, latest []coreeventstore.LatestCriterionMatch, position *coreeventstore.Position) {
		request.Boundary = boundary
		require.NoError(t, store.Query(t.Context(), request, func(_ context.Context, response coreeventstore.QueryResponse) error {
			switch {
			case response.Event != nil:
				require.NotEmpty(t, response.Event.EventType)
				require.Contains(t, response.Event.Data, "{")
				require.NotEmpty(t, response.Event.WriteID)
				require.False(t, response.Event.DateCreated.IsZero())
				events = append(events, response.Event.Position)
			case response.Latest != nil:
				latest = append(latest, *response.Latest)
			default:
				position = response.ContextPosition
			}
			return nil
		}))
		return events, latest, position
	}

	for name, query := range queries {
		t.Run("reads "+name, func(t *testing.T) {
			for _, direction := range []coreeventstore.Direction{coreeventstore.DirectionAscending, coreeventstore.DirectionDescending} {
				page, err := store.GetEvents(t.Context(), &orisun.GetEventsRequest{Boundary: boundary, Query: storage(query), Count: 1000, Direction: orisun.Direction(direction)})
				require.NoError(t, err)
				var want []coreeventstore.Position
				for _, event := range page {
					want = append(want, coreeventstore.Position{CommitPosition: event.CommitPosition, PreparePosition: event.PreparePosition})
				}
				events, _, position := read(coreeventstore.QueryRequest{Query: query, Direction: direction})
				require.Equal(t, want, events)
				newest := coreeventstore.NotExistsPosition()
				for _, event := range want {
					if event.After(newest) {
						newest = event
					}
				}
				require.Equal(t, &newest, position)
				for i := range want {
					after, _, _ := read(coreeventstore.QueryRequest{Query: query, Direction: direction, AfterPosition: &want[i], Limit: 3})
					require.Equal(t, append([]coreeventstore.Position(nil), want[i+1:min(i+4, len(want))]...), after)
				}
			}
			none := coreeventstore.NotExistsPosition()
			fromNone, _, _ := read(coreeventstore.QueryRequest{Query: query, AfterPosition: &none})
			fromStart, _, _ := read(coreeventstore.QueryRequest{Query: query})
			require.Equal(t, fromStart, fromNone, "the position of an empty context comes before every event")
			if len(query.Criteria) == 0 {
				return
			}

			batch, err := store.GetLatestByCriteria(t.Context(), orisun.LatestByCriteriaQuery{Boundary: boundary, Criteria: readCriteria(query)})
			require.NoError(t, err)
			_, latest, position := read(coreeventstore.QueryRequest{Query: query, LatestPerCriterion: true})
			require.Len(t, latest, len(batch.Matches))
			for i, match := range batch.Matches {
				require.Equal(t, match.Found, latest[i].Found)
				if match.Found {
					require.Equal(t, match.Event.PreparePosition, latest[i].Event.Position.PreparePosition)
					require.JSONEq(t, match.Event.Data, latest[i].Event.Data)
				}
			}
			require.Equal(t, &coreeventstore.Position{CommitPosition: batch.ContextCommitPosition, PreparePosition: batch.ContextPreparePosition}, position)
		})
	}

	t.Run("a save observes the context position", func(t *testing.T) {
		query := queries["one"]
		_, _, position := read(coreeventstore.QueryRequest{Query: query})
		observed := orisun.Position(*position)
		observation := &orisun.ConsistencyObservation{Query: storage(query), Position: &observed}
		require.NoError(t, save("Placed", 1, observation))
		require.Equal(t, statuscode.AlreadyExists, statuscode.CodeOf(save("Placed", 1, observation)))
	})

	t.Run("follow delivers what exists and what comes, as a subscription does", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		query := queries["one"]
		existing, _, position := read(coreeventstore.QueryRequest{Query: query})
		done := errors.New("enough")
		const more = 10
		collect := func(run func(handle func(coreeventstore.Position) error) error) <-chan []coreeventstore.Position {
			result := make(chan []coreeventstore.Position, 1)
			go func() {
				var events []coreeventstore.Position
				err := run(func(position coreeventstore.Position) error {
					if events = append(events, position); len(events) == len(existing)+more {
						return done
					}
					return nil
				})
				if err == nil || ctx.Err() != nil {
					events = nil
				}
				result <- events
			}()
			return result
		}
		caughtUp := make(chan struct{})
		var caughtUpAt *coreeventstore.Position
		followed := collect(func(handle func(coreeventstore.Position) error) error {
			err := store.Query(ctx, coreeventstore.QueryRequest{Boundary: boundary, Query: query, Follow: true, SubscriberName: "follower"}, func(_ context.Context, response coreeventstore.QueryResponse) error {
				if response.ContextPosition != nil {
					caughtUpAt = response.ContextPosition
					close(caughtUp)
					return nil
				}
				return handle(response.Event.Position)
			})
			if !errors.Is(err, done) {
				return nil
			}
			return err
		})
		beginning := coreeventstore.BeginningPosition()
		subscribed := collect(func(handle func(coreeventstore.Position) error) error {
			return store.SubscribeToEvents(ctx, coreeventstore.SubscribeRequest{Boundary: boundary, SubscriberName: "subscriber", AfterPosition: &beginning, Query: query}, func(_ context.Context, event coreeventstore.ReadEvent) error {
				return handle(event.Position)
			})
		})
		select {
		case <-caughtUp:
		case <-ctx.Done():
			t.Fatal("follow never caught up")
		}
		require.Equal(t, position, caughtUpAt)
		err := store.Query(ctx, coreeventstore.QueryRequest{Boundary: boundary, Follow: true, SubscriberName: "follower"}, func(context.Context, coreeventstore.QueryResponse) error { return nil })
		require.Equal(t, statuscode.AlreadyExists, statuscode.CodeOf(err), "a named follower is exclusive: %v", err)
		for range more / 2 {
			require.NoError(t, save("Shipped", 1)) // Two matching events each.
		}
		want, _, _ := read(coreeventstore.QueryRequest{Query: query})
		require.Len(t, want, len(existing)+more)
		require.Equal(t, want, <-followed)
		require.Equal(t, want, <-subscribed)
	})
}

func readCriteria(query coreeventstore.Query) []orisun.ReadCriterion {
	criteria := make([]orisun.ReadCriterion, len(query.Criteria))
	for i, criterion := range query.Criteria {
		for _, tag := range criterion.Tags {
			criteria[i].Tags = append(criteria[i].Tags, orisun.ReadTag{Key: tag.Key, Value: tag.Value, Operator: tag.Operator})
		}
	}
	return criteria
}
