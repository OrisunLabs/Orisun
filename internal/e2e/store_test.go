package e2e

import (
	"testing"
	"time"

	boundaryevents "github.com/OrisunLabs/Orisun/boundary/events"
	"github.com/OrisunLabs/Orisun/eventstore"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/goccy/go-json"
	"github.com/stretchr/testify/require"
)

func TestSaveAndGetEvents(t *testing.T) {
	forEachBackend(t, func(t *testing.T, d deployment) {
		store := d.startWith(t, "orders", "payments")
		for _, boundary := range []string{"orders", "payments"} {
			_, err := store.SaveEventsV2(t.Context(), []orisun.EventWithMapTags{
				event("First", map[string]any{"boundary": boundary}),
				event("Second", map[string]any{"boundary": boundary}),
			}, boundary, nil)
			require.NoError(t, err)
		}
		for _, boundary := range []string{"orders", "payments"} {
			events := read(t, store, boundary, nil)
			require.Len(t, events, 2)
			require.Equal(t, "First", events[0].EventType)
			require.Equal(t, "Second", events[1].EventType)
			require.Len(t, read(t, store, boundary, matching("boundary", boundary)), 2)
			require.Empty(t, read(t, store, boundary, matching("boundary", "other")))
		}
	})
}

func TestStaleContextIsRejectedWithAPublicCode(t *testing.T) {
	forEachBackend(t, func(t *testing.T, d deployment) {
		store := d.startWith(t, "orders")
		first, err := store.SaveEventsV2(t.Context(), []orisun.EventWithMapTags{event("First", map[string]any{"order": "1"})}, "orders", nil)
		require.NoError(t, err)

		save := func(observed orisun.Position) error {
			_, err := store.SaveEventsV2(t.Context(), []orisun.EventWithMapTags{event("Second", map[string]any{"order": "1"})}, "orders",
				[]*orisun.ConsistencyObservation{{Query: matching("__eventType", "First"), Position: &observed}})
			return err
		}
		require.Equal(t, eventstore.CodeAlreadyExists, eventstore.CodeOf(save(orisun.NotExistsPosition())))
		require.Len(t, read(t, store, "orders", nil), 1)
		require.NoError(t, save(*first))

		_, err = store.SaveEventsV2(t.Context(), []orisun.EventWithMapTags{event("First", nil)}, "unknown", nil)
		require.Equal(t, eventstore.CodeFailedPrecondition, eventstore.CodeOf(err))
	})
}

func TestGetLatestByCriteria(t *testing.T) {
	forEachBackend(t, func(t *testing.T, d deployment) {
		store := d.startWith(t, "entities")
		query := orisun.LatestByCriteriaQuery{Boundary: "entities", Criteria: latest("entity", "a", "b")}

		batch, err := store.GetLatestByCriteria(t.Context(), query)
		require.NoError(t, err)
		require.Len(t, batch.Matches, 2)
		require.False(t, batch.Matches[0].Found)
		require.False(t, batch.Matches[1].Found)
		require.EqualValues(t, -1, batch.ContextCommitPosition)
		require.EqualValues(t, -1, batch.ContextPreparePosition)

		save := func(entity, eventType string) orisun.Position {
			saved, err := store.SaveEventsV2(t.Context(), []orisun.EventWithMapTags{event(eventType, map[string]any{"entity": entity})}, "entities", nil)
			require.NoError(t, err)
			return *saved
		}
		save("a", "A1")
		b := save("b", "B1")
		a := save("a", "A2")

		batch, err = store.GetLatestByCriteria(t.Context(), query)
		require.NoError(t, err)
		require.Equal(t, "A2", batch.Matches[0].Event.EventType)
		require.Equal(t, "B1", batch.Matches[1].Event.EventType)
		require.Equal(t, b, position(batch.Matches[1].Event))
		require.Equal(t, a, orisun.Position{CommitPosition: batch.ContextCommitPosition, PreparePosition: batch.ContextPreparePosition})

		_, err = store.GetLatestByCriteria(t.Context(), orisun.LatestByCriteriaQuery{Boundary: "entities", Criteria: []orisun.ReadCriterion{{}}})
		require.Equal(t, eventstore.CodeInvalidArgument, eventstore.CodeOf(err))
	})
}

func TestSubscriptionCatchesUpThenWakesOnCommit(t *testing.T) {
	forEachBackend(t, func(t *testing.T, d deployment) {
		store := d.startWith(t, "orders")
		save := func() orisun.Position {
			saved, err := store.SaveEventsV2(t.Context(), []orisun.EventWithMapTags{event("Placed", nil)}, "orders", nil)
			require.NoError(t, err)
			return *saved
		}
		before := save()
		received := subscribe(t, store, "orders", "Placed")
		requireDelivery(t, received, before)
		time.Sleep(time.Second) // Let the catch-up read drain before the live save.
		requireDelivery(t, received, save())
	})
}

// requireDelivery waits less than the 10s idle threshold, so after catch-up only
// a commit hint can satisfy it.
func requireDelivery(t *testing.T, received <-chan eventstore.ReadEvent, want orisun.Position) {
	t.Helper()
	select {
	case event := <-received:
		require.Equal(t, want.CommitPosition, event.Position.CommitPosition)
		require.Equal(t, want.PreparePosition, event.Position.PreparePosition)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the subscription")
	}
}

func TestBoundarySurvivesRestart(t *testing.T) {
	forEachBackend(t, func(t *testing.T, d deployment) {
		store, stop := d.start(t)
		d.createBoundary(t, store, "orders")
		before := requireActive(t, store, "orders")
		_, err := store.SaveEventsV2(t.Context(), []orisun.EventWithMapTags{event("Placed", nil)}, "orders", nil)
		require.NoError(t, err)
		stop()

		store = d.startWith(t)
		require.Equal(t, before, requireActive(t, store, "orders"))
		events := read(t, store, "orders", nil)
		require.Len(t, events, 1)
		require.Equal(t, "Placed", events[0].EventType)

		lifecycle := map[string]int{}
		for _, event := range read(t, store, "orisun_admin", nil) {
			var data struct {
				Boundary string `json:"boundary"`
			}
			require.NoError(t, json.Unmarshal([]byte(event.Data), &data))
			if data.Boundary == "orders" {
				lifecycle[event.EventType]++
			}
		}
		require.Equal(t, map[string]int{
			boundaryevents.EventTypeBoundaryCreated:   1,
			boundaryevents.EventTypeBoundaryActivated: 1,
		}, lifecycle)
	})
}

func TestInvalidEventsAreRejectedWithAPublicCode(t *testing.T) {
	forEachBackend(t, func(t *testing.T, d deployment) {
		store := d.startWith(t, "orders")
		valid := event("Placed", map[string]any{"order": "1"})
		for name, invalid := range map[string][]orisun.EventWithMapTags{
			"no events":        nil,
			"empty event type": {valid, event("", map[string]any{"order": "1"})},
			"malformed data":   {valid, {EventType: "Placed", Data: `{"order":`}},
			"array data":       {valid, {EventType: "Placed", Data: []int{1}}},
			"reserved field":   {valid, event("Placed", map[string]any{"__eventType": "Other"})},
			"array metadata":   {valid, {EventType: "Placed", Metadata: []string{"a"}}},
			"scalar metadata":  {valid, {EventType: "Placed", Metadata: `"text"`}},
		} {
			_, err := store.SaveEventsV2(t.Context(), invalid, "orders", nil)
			require.Equal(t, eventstore.CodeInvalidArgument, eventstore.CodeOf(err), "%s: %v", name, err)
		}
		require.Empty(t, read(t, store, "orders", nil))

		_, err := store.SaveEventsV2(t.Context(), []orisun.EventWithMapTags{
			{EventType: "Placed"}, {EventType: "Placed", Metadata: "null"}, {EventType: "Placed", Metadata: map[string]any(nil)},
		}, "orders", nil)
		require.NoError(t, err)
		for _, saved := range read(t, store, "orders", nil) {
			require.JSONEq(t, "{}", string(saved.Metadata))
		}
	})
}
