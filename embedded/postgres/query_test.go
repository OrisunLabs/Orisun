package postgres

import (
	"context"
	"testing"
	"time"

	boundarymodel "github.com/OrisunLabs/Orisun/boundary"
	c "github.com/OrisunLabs/Orisun/config"
	"github.com/OrisunLabs/Orisun/internal/postgrestest"
	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/internal/storagecontract"
	"github.com/OrisunLabs/Orisun/logging"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/stretchr/testify/require"
)

func TestQueryAndIndexesAsEvents(t *testing.T) {
	cfg := c.InitializeConfig()
	cfg.Backend.Type = "postgres"
	server, err := postgrestest.Start(t.Context(), postgrestest.Config{Image: "postgres:13", User: "test", Password: "test", Database: "testdb"})
	require.NoError(t, err)
	t.Cleanup(func() { _ = server.Terminate(context.Background()) })
	cfg.Postgres.Host, cfg.Postgres.Port, cfg.Postgres.SSLMode = server.Host, server.Port, "disable"
	cfg.Postgres.User, cfg.Postgres.Password, cfg.Postgres.Name = "test", "test", "testdb"
	logger, err := logging.ZapLogger("error")
	require.NoError(t, err)
	cfg.Nats.Port = -1
	cfg.Nats.Cluster.Enabled = false
	cfg.Nats.Cluster.Timeout = 5 * time.Second
	start := func() *Store {
		cfg.Nats.StoreDir = t.TempDir()
		store, err := Start(t.Context(), cfg, logger)
		require.NoError(t, err)
		return store
	}
	store := start()
	defer func() { store.Close(context.Background()) }()
	active := func() {
		require.Eventually(t, func() bool { return store.RequireBoundaryActive("orders") == nil }, 15*time.Second, 10*time.Millisecond)
	}
	_, err = store.CreateBoundary(t.Context(), boundarymodel.Definition{
		Name: "orders", Description: "Orders", Placement: boundarymodel.Placement{Backend: "postgres", Namespace: "orders"},
	})
	require.NoError(t, err)
	active()
	storagecontract.Query(t, store.OrisunServer, "orders")

	// Saving the event is all that defining an index takes. The index API and a
	// restarted store read their answers from the same log.
	save := func(eventType string, data map[string]any) error {
		_, err := store.SaveEventsV2(t.Context(), []orisun.EventWithMapTags{{EventType: eventType, Data: data}}, "orders", nil)
		return err
	}
	state := func() string {
		index, err := store.GetBoundaryIndex(t.Context(), "orders", "by_order")
		if statuscode.CodeOf(err) == statuscode.NotFound {
			return ""
		}
		require.NoError(t, err)
		return index.State
	}
	definition := map[string]any{"index": "by_order", "fields": []any{map[string]any{"key": "order", "type": "text"}}}
	require.NoError(t, save(orisun.IndexDefinedEventType, definition))
	require.Eventually(t, func() bool { return state() == orisun.BoundaryIndexStateReady }, 15*time.Second, 10*time.Millisecond)
	require.Equal(t, statuscode.FailedPrecondition, statuscode.CodeOf(save(orisun.IndexDefinedEventType, definition)), "an index is never defined twice")

	store.Close(context.Background())
	store = start()
	active()
	require.Equal(t, orisun.BoundaryIndexStateReady, state())
	require.NoError(t, store.CreateBoundaryIndex(t.Context(), "orders", "by_order", []orisun.BoundaryIndexField{{JsonKey: "order", ValueType: "text"}}, nil, ""))
	require.NoError(t, save(orisun.IndexDropRequestedEventType, map[string]any{"index": "by_order"}))
	require.Eventually(t, func() bool { return state() == "" }, 15*time.Second, 10*time.Millisecond)
}
