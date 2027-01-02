package postgres

import (
	"context"
	"testing"
	"time"

	boundarymodel "github.com/OrisunLabs/Orisun/boundary"
	c "github.com/OrisunLabs/Orisun/config"
	"github.com/OrisunLabs/Orisun/internal/postgrestest"
	"github.com/OrisunLabs/Orisun/logging"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/stretchr/testify/require"
)

func TestStartWithClock(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cfg := c.InitializeConfig()
	server, err := postgrestest.Start(ctx, postgrestest.Config{Image: "postgres:13", User: "test", Password: "test", Database: "testdb"})
	require.NoError(t, err)
	t.Cleanup(func() { _ = server.Terminate(context.Background()) })
	cfg.Postgres.Host, cfg.Postgres.Port, cfg.Postgres.SSLMode = server.Host, server.Port, "disable"
	cfg.Postgres.User, cfg.Postgres.Password, cfg.Postgres.Name = "test", "test", "testdb"
	logger, err := logging.ZapLogger("error")
	require.NoError(t, err)
	cfg.Nats.Port = -1
	cfg.Nats.StoreDir = t.TempDir()
	cfg.Nats.Cluster.Enabled = false
	cfg.Nats.Cluster.Timeout = 5 * time.Second
	at := time.Date(2020, 1, 2, 3, 4, 5, 6000, time.UTC)
	store, err := Start(ctx, cfg, logger, WithClock(func() time.Time { return at }))
	require.NoError(t, err)
	defer store.Close(context.Background())
	_, err = store.CreateBoundary(ctx, boundarymodel.Definition{Name: "users", Placement: boundarymodel.Placement{Backend: "postgres", Namespace: "tenant"}})
	require.NoError(t, err)
	require.Eventually(t, func() bool { return store.RequireBoundaryActive("users") == nil }, 15*time.Second, 20*time.Millisecond)

	// Each boundary starts with events that Orisun saves itself.
	for _, boundary := range []string{cfg.Admin.Boundary, "users"} {
		batch, err := store.GetEvents(ctx, &orisun.GetEventsRequest{Boundary: boundary, Count: 100, Query: &orisun.Query{Criteria: []*orisun.Criterion{
			{Tags: []*orisun.Tag{{Key: "__eventType", Value: "$RuleDefined"}}},
			{Tags: []*orisun.Tag{{Key: "__eventType", Value: "BoundaryCreated"}}},
		}}})
		require.NoError(t, err)
		require.NotEmpty(t, batch)
		for _, event := range batch {
			require.True(t, event.DateCreated.Equal(at), "%s is dated %s", event.EventType, event.DateCreated)
		}
	}
}
