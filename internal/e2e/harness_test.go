// Package e2e runs complete embedded stores against real storage.
package e2e

import (
	"context"
	"testing"
	"time"

	boundarymodel "github.com/OrisunLabs/Orisun/boundary"
	"github.com/OrisunLabs/Orisun/config"
	embeddedpg "github.com/OrisunLabs/Orisun/embedded/postgres"
	embeddedsqlite "github.com/OrisunLabs/Orisun/embedded/sqlite"
	"github.com/OrisunLabs/Orisun/eventstore"
	"github.com/OrisunLabs/Orisun/internal/postgrestest"
	"github.com/OrisunLabs/Orisun/logging"
	"github.com/OrisunLabs/Orisun/orisun"
	natsgo "github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"
)

// embeddedStore is the API that both embedding packages offer.
type embeddedStore interface {
	SaveEventsV2(context.Context, []orisun.EventWithMapTags, string, []*orisun.ConsistencyObservation) (*orisun.Position, error)
	GetEvents(context.Context, *orisun.GetEventsRequest) (orisun.ReadEventBatch, error)
	GetLatestByCriteria(context.Context, orisun.LatestByCriteriaQuery) (orisun.LatestByCriteriaBatch, error)
	SubscribeToEvents(context.Context, eventstore.SubscribeRequest, eventstore.EventHandler) error
	RequireBoundaryActive(string) error
	EnableOpenTelemetryMetrics() error
	NATSConnection() *natsgo.Conn
	CreateBoundary(context.Context, boundarymodel.Definition) (boundarymodel.Boundary, error)
	GetBoundary(context.Context, string) (boundarymodel.Boundary, error)
	CreateBoundaryIndex(context.Context, string, string, []orisun.BoundaryIndexField, []orisun.BoundaryIndexCondition, string) error
}

// deployment keeps its storage between starts, so a test can restart the store.
type deployment struct {
	backend   string
	namespace func(boundary string) string
	// start returns a running store and the function that stops it.
	start func(t *testing.T) (embeddedStore, func())
}

func forEachBackend(t *testing.T, run func(t *testing.T, d deployment)) {
	t.Run("sqlite", func(t *testing.T) { run(t, sqliteDeployment(t)) })
	t.Run("postgres", func(t *testing.T) { run(t, postgresDeployment(t)) })
}

func testConfig(t *testing.T) config.AppConfig {
	t.Helper()
	cfg, err := config.LoadConfig()
	require.NoError(t, err)
	cfg.Nats.StoreDir = t.TempDir()
	cfg.Nats.Cluster.Enabled = false
	return cfg
}

func testLogger(t *testing.T) logging.Logger {
	t.Helper()
	logger, err := logging.ZapLogger("error")
	require.NoError(t, err)
	return logger
}

func sqliteDeployment(t *testing.T) deployment {
	cfg := testConfig(t)
	cfg.Sqlite.Dir = t.TempDir()
	return deployment{
		backend:   "sqlite",
		namespace: func(boundary string) string { return boundary },
		start: func(t *testing.T) (embeddedStore, func()) {
			t.Helper()
			store, err := embeddedsqlite.Start(context.Background(), cfg, testLogger(t))
			require.NoError(t, err)
			return store, store.Close
		},
	}
}

func startPostgres(t *testing.T) *postgrestest.Server {
	t.Helper()
	server, err := postgrestest.Start(t.Context(), postgrestest.Config{
		Image: "postgres:15-alpine", User: "postgres", Password: "postgres", Database: "orisun",
		Cmd: []string{"postgres", "-c", "fsync=off"},
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, server.Terminate(context.Background())) })
	return server
}

func postgresConfig(t *testing.T, server *postgrestest.Server) config.AppConfig {
	cfg := testConfig(t)
	cfg.Postgres.Host = server.Host
	cfg.Postgres.Port = server.Port
	cfg.Postgres.User = "postgres"
	cfg.Postgres.Password = "postgres"
	cfg.Postgres.Name = "orisun"
	return cfg
}

func postgresDeployment(t *testing.T) deployment {
	cfg := postgresConfig(t, startPostgres(t))
	return deployment{
		backend:   "postgres",
		namespace: func(string) string { return "public" },
		start: func(t *testing.T) (embeddedStore, func()) {
			t.Helper()
			store, err := embeddedpg.Start(context.Background(), cfg, testLogger(t))
			require.NoError(t, err)
			return store, func() { store.Close(context.Background()) }
		},
	}
}

func (d deployment) startWith(t *testing.T, boundaries ...string) embeddedStore {
	t.Helper()
	store, stop := d.start(t)
	t.Cleanup(stop)
	for _, boundary := range boundaries {
		d.createBoundary(t, store, boundary)
	}
	return store
}

func (d deployment) createBoundary(t *testing.T, store embeddedStore, name string) {
	t.Helper()
	created, err := store.CreateBoundary(t.Context(), boundarymodel.Definition{
		Name:      name,
		Placement: boundarymodel.Placement{Backend: d.backend, Namespace: d.namespace(name)},
	})
	require.NoError(t, err)
	require.Equal(t, boundarymodel.StatusProvisioning, created.Status)
	requireActive(t, store, name)
}

func requireActive(t *testing.T, store embeddedStore, name string) boundarymodel.Boundary {
	t.Helper()
	var found boundarymodel.Boundary
	require.Eventually(t, func() bool {
		var err error
		found, err = store.GetBoundary(t.Context(), name)
		return err == nil && found.Status == boundarymodel.StatusActive && store.RequireBoundaryActive(name) == nil
	}, 30*time.Second, 25*time.Millisecond)
	return found
}

func event(eventType string, data map[string]any) orisun.EventWithMapTags {
	return orisun.EventWithMapTags{EventType: eventType, Data: data, Metadata: map[string]any{"source": "e2e"}}
}

// matching builds a query with one criterion per value of key.
func matching(key string, values ...string) *orisun.Query {
	query := &orisun.Query{}
	for _, value := range values {
		query.Criteria = append(query.Criteria, &orisun.Criterion{Tags: []*orisun.Tag{{Key: key, Value: value}}})
	}
	return query
}

func latest(key string, values ...string) []orisun.ReadCriterion {
	var criteria []orisun.ReadCriterion
	for _, value := range values {
		criteria = append(criteria, orisun.ReadCriterion{Tags: []orisun.ReadTag{{Key: key, Value: value}}})
	}
	return criteria
}

func read(t *testing.T, store embeddedStore, boundary string, query *orisun.Query) orisun.ReadEventBatch {
	t.Helper()
	events, err := store.GetEvents(t.Context(), &orisun.GetEventsRequest{
		Boundary: boundary, Count: 10000, Direction: orisun.Direction_ASC, Query: query,
	})
	require.NoError(t, err)
	return events
}

func position(event orisun.ReadEvent) orisun.Position {
	return orisun.Position{CommitPosition: event.CommitPosition, PreparePosition: event.PreparePosition}
}

// subscribe delivers events of one type until the test ends.
func subscribe(t *testing.T, store embeddedStore, boundary, eventType string) <-chan eventstore.ReadEvent {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	received := make(chan eventstore.ReadEvent, 16)
	done := make(chan error, 1)
	go func() {
		done <- store.SubscribeToEvents(ctx, eventstore.SubscribeRequest{
			Boundary:       boundary,
			SubscriberName: "e2e-" + eventType,
			AfterPosition:  &eventstore.Position{},
			Query:          eventstore.Query{Criteria: []eventstore.Criterion{{Tags: []eventstore.Tag{{Key: "__eventType", Value: eventType}}}}},
		}, func(_ context.Context, event eventstore.ReadEvent) error {
			received <- event
			return nil
		})
	}()
	t.Cleanup(func() {
		cancel()
		require.ErrorIs(t, <-done, context.Canceled)
	})
	return received
}
