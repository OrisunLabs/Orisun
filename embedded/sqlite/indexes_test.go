package sqlite

import (
	"testing"
	"time"

	boundarymodel "github.com/OrisunLabs/Orisun/boundary"
	c "github.com/OrisunLabs/Orisun/config"
	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/stretchr/testify/require"
)

// Saving the event is all that defining an index takes. The index API and a
// restarted store read their answers from the same log.
func TestIndexesAreEvents(t *testing.T) {
	cfg := c.InitializeConfig()
	cfg.Backend.Type = "sqlite"
	cfg.Sqlite.Dir = t.TempDir()
	cfg.Nats.Port = -1
	cfg.Nats.Cluster.Enabled = false
	cfg.Nats.Cluster.Timeout = 5 * time.Second
	start := func() *Store {
		cfg.Nats.StoreDir = t.TempDir()
		store, err := Start(t.Context(), cfg, testLogger{})
		require.NoError(t, err)
		return store
	}
	store := start()
	defer func() { store.Close() }()
	active := func() {
		require.Eventually(t, func() bool { return store.RequireBoundaryActive("orders") == nil }, 15*time.Second, 10*time.Millisecond)
	}
	_, err := store.CreateBoundary(t.Context(), boundarymodel.Definition{
		Name: "orders", Description: "Orders", Placement: boundarymodel.Placement{Backend: "sqlite", Namespace: "orders"},
	})
	require.NoError(t, err)
	active()

	save := func(eventType string, data map[string]any) error {
		_, err := store.SaveEventsV2(t.Context(), []orisun.EventWithMapTags{{EventType: eventType, Data: data}}, "orders", nil)
		return err
	}
	state := func() string {
		index, err := store.GetBoundaryIndex(t.Context(), "orders", "by_customer")
		if statuscode.CodeOf(err) == statuscode.NotFound {
			return ""
		}
		require.NoError(t, err)
		return index.State
	}
	reaches := func(want string) {
		t.Helper()
		require.Eventually(t, func() bool { return state() == want }, 10*time.Second, 5*time.Millisecond, want)
	}
	definition := map[string]any{"index": "by_customer", "fields": []any{map[string]any{"key": "customer", "type": "text"}}}
	require.NoError(t, save(orisun.IndexDefinedEventType, definition))
	reaches(orisun.BoundaryIndexStateReady)
	require.Equal(t, statuscode.FailedPrecondition, statuscode.CodeOf(save(orisun.IndexDefinedEventType, definition)), "an index is never defined twice")

	store.Close()
	store = start()
	active()
	require.Equal(t, orisun.BoundaryIndexStateReady, state())
	require.NoError(t, store.CreateBoundaryIndex(t.Context(), "orders", "by_customer", []orisun.BoundaryIndexField{{JsonKey: "customer", ValueType: "text"}}, nil, ""))
	require.NoError(t, save(orisun.IndexDropRequestedEventType, map[string]any{"index": "by_customer"}))
	reaches("")
}
