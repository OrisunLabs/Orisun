package eventstoreadapter

import (
	"context"
	"errors"
	"testing"
	"time"

	coreeventstore "github.com/OrisunLabs/Orisun/eventstore"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/goccy/go-json"
)

func TestAdapterConvertsNeutralAppend(t *testing.T) {
	storage := &captureStorageStore{}
	adapter := New(storage, storage, nil)
	result, err := adapter.Append(t.Context(), coreeventstore.AppendRequest{
		Boundary: "admin",
		Events: []coreeventstore.EventToAppend{{
			EventType: "$BoundaryCreated",
			Data:      `{"boundary":"orders"}`,
			Metadata:  `{"source":"test"}`,
			NeedsRule: true,
		}},
		Consistency: []coreeventstore.ConsistencyObservation{{Position: coreeventstore.Position{CommitPosition: 3, PreparePosition: 4},
			Query: coreeventstore.Query{Criteria: []coreeventstore.Criterion{{
				Tags: []coreeventstore.Tag{{Key: "boundary", Value: "orders"}},
			}}}}},
	})
	if err != nil {
		t.Fatalf("Append() error = %v", err)
	}
	if result.Position != (coreeventstore.Position{CommitPosition: 17, PreparePosition: 9}) {
		t.Fatalf("Append() position = %#v", result.Position)
	}
	if !storage.events[0].NeedsRule {
		t.Fatal("the event no longer needs a rule")
	}
	if storage.boundary != "admin" || storage.consistency[0].Position.CommitPosition != 3 ||
		storage.consistency[0].Criteria[0].Tags[0].Value != "orders" {
		t.Fatalf("storage append request = %#v %#v", storage.boundary, storage.consistency)
	}
	var data map[string]any
	if err := json.Unmarshal([]byte(storage.events[0].DataJSON), &data); err != nil {
		t.Fatal(err)
	}
	if data["__eventType"] != nil || data["boundary"] != "orders" {
		t.Fatalf("prepared data = %#v", data)
	}
}

func TestAdapterConvertsNeutralReads(t *testing.T) {
	created := time.Date(2026, time.July, 23, 10, 0, 0, 0, time.UTC)
	storage := &captureStorageStore{
		readBatch: orisun.ReadEventBatch{{
			EventType: "$BoundaryCreated", Data: `{"boundary":"orders"}`,
			CommitPosition: 5, PreparePosition: 6, DateCreated: created,
		}},
		latestBatch: orisun.LatestByCriteriaBatch{
			Matches: []orisun.LatestCriterionMatch{{
				Found: true,
				Event: orisun.ReadEvent{EventType: "$BoundaryActivated", Data: `{"boundary":"orders"}`, CommitPosition: 7, PreparePosition: 8},
			}},
			ContextCommitPosition:  7,
			ContextPreparePosition: 8,
		},
	}
	adapter := New(nil, storage, nil)
	read, err := adapter.Read(t.Context(), coreeventstore.ReadRequest{
		Boundary:     "admin",
		FromPosition: &coreeventstore.Position{CommitPosition: 1, PreparePosition: 2},
		Count:        10,
		Direction:    coreeventstore.DirectionDescending,
		Query: coreeventstore.Query{Criteria: []coreeventstore.Criterion{{
			Tags: []coreeventstore.Tag{{Key: "__eventType", Value: "$BoundaryCreated"}},
		}}},
	})
	if err != nil {
		t.Fatalf("Read() error = %v", err)
	}
	if len(read) != 1 || read[0].EventType != "$BoundaryCreated" || read[0].Position != (coreeventstore.Position{CommitPosition: 5, PreparePosition: 6}) || !read[0].DateCreated.Equal(created) {
		t.Fatalf("Read() = %#v", read)
	}
	if read[0].Data != `{"boundary":"orders"}` {
		t.Fatalf("Read() leaked storage eventType: %s", read[0].Data)
	}
	if storage.readRequest.Direction != orisun.Direction_DESC || storage.readRequest.FromPosition.PreparePosition != 2 {
		t.Fatalf("storage read request = %#v", storage.readRequest)
	}

	latest, err := adapter.LatestByCriteria(t.Context(), coreeventstore.LatestByCriteriaRequest{
		Boundary: "admin",
		Criteria: []coreeventstore.Criterion{{Tags: []coreeventstore.Tag{{Key: "boundary", Value: "orders"}}}},
	})
	if err != nil {
		t.Fatalf("LatestByCriteria() error = %v", err)
	}
	if !latest.Matches[0].Found || latest.Matches[0].Event.EventType != "$BoundaryActivated" ||
		latest.Matches[0].Event.Position != (coreeventstore.Position{CommitPosition: 7, PreparePosition: 8}) ||
		latest.ContextPosition != (coreeventstore.Position{CommitPosition: 7, PreparePosition: 8}) {
		t.Fatalf("LatestByCriteria() = %#v", latest)
	}
	if latest.Matches[0].Event.Data != `{"boundary":"orders"}` {
		t.Fatalf("LatestByCriteria() leaked storage eventType: %s", latest.Matches[0].Event.Data)
	}
}

func TestAdapterForwardsNeutralSubscriptionEvents(t *testing.T) {
	wantErr := errors.New("disconnected")
	var received coreeventstore.ReadEvent
	adapter := New(nil, nil, func(
		ctx context.Context,
		request coreeventstore.SubscribeRequest,
		handle coreeventstore.EventHandler,
	) error {
		if request.Boundary != "admin" || request.SubscriberName != "boundary-provisioning" {
			t.Fatalf("Subscribe() request = %#v", request)
		}
		if err := handle(ctx, coreeventstore.ReadEvent{
			EventType: "$BoundaryCreated",
			Position: coreeventstore.Position{
				CommitPosition:  4,
				PreparePosition: 2,
			},
		}); err != nil {
			return err
		}
		return wantErr
	})
	err := adapter.Subscribe(t.Context(), coreeventstore.SubscribeRequest{
		Boundary:       "admin",
		SubscriberName: "boundary-provisioning",
	}, func(_ context.Context, event coreeventstore.ReadEvent) error {
		received = event
		return nil
	})
	if !errors.Is(err, wantErr) {
		t.Fatalf("Subscribe() error = %v, want %v", err, wantErr)
	}
	if received.EventType != "$BoundaryCreated" ||
		received.Position != (coreeventstore.Position{CommitPosition: 4, PreparePosition: 2}) {
		t.Fatalf("subscription event = %#v", received)
	}
}

type captureStorageStore struct {
	events      orisun.PreparedEventBatch
	boundary    string
	consistency []orisun.ConsistencyCheck
	readRequest *orisun.GetEventsRequest
	readBatch   orisun.ReadEventBatch
	latestBatch orisun.LatestByCriteriaBatch
}

func (s *captureStorageStore) SavePrepared(
	_ context.Context,
	events orisun.PreparedEventBatch,
	boundary string,
	consistency []orisun.ConsistencyCheck,
) (string, int64, error) {
	s.events, s.boundary, s.consistency = events, boundary, consistency
	return "17", 9, nil
}

func (s *captureStorageStore) GetBatch(_ context.Context, request *orisun.GetEventsRequest) (orisun.ReadEventBatch, error) {
	s.readRequest = request
	return s.readBatch, nil
}

func (s *captureStorageStore) GetLatestByCriteria(
	_ context.Context,
	_ orisun.LatestByCriteriaQuery,
) (orisun.LatestByCriteriaBatch, error) {
	return s.latestBatch, nil
}
