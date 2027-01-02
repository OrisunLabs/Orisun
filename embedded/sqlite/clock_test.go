package sqlite

import (
	"context"
	"testing"
	"time"

	c "github.com/OrisunLabs/Orisun/config"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/stretchr/testify/require"
)

func TestStartWithClock(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cfg := c.InitializeConfig()
	cfg.Sqlite.Dir = t.TempDir()
	cfg.Nats.Port = -1
	cfg.Nats.StoreDir = t.TempDir()
	cfg.Nats.Cluster.Enabled = false
	cfg.Nats.Cluster.Timeout = 5 * time.Second
	at := time.Date(2020, 1, 2, 3, 4, 5, 6, time.UTC)
	store, err := Start(ctx, cfg, testLogger{}, WithClock(func() time.Time { return at }))
	require.NoError(t, err)
	defer store.Close()

	batch, err := store.GetEvents(ctx, &orisun.GetEventsRequest{Boundary: cfg.Admin.Boundary, Count: 100,
		Query: &orisun.Query{Criteria: []*orisun.Criterion{{Tags: []*orisun.Tag{{Key: orisun.EventTypeKey, Value: "$BoundaryCreated"}}}}}})
	require.NoError(t, err)
	require.NotEmpty(t, batch)
	for _, event := range batch {
		require.True(t, event.DateCreated.Equal(at), "%s is dated %s", event.EventType, event.DateCreated)
	}
}
