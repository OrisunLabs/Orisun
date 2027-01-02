package sqlite

import (
	"testing"
	"time"

	boundarymodel "github.com/OrisunLabs/Orisun/boundary"
	c "github.com/OrisunLabs/Orisun/config"
	"github.com/OrisunLabs/Orisun/internal/storagecontract"
	"github.com/stretchr/testify/require"
)

func TestQuery(t *testing.T) {
	cfg := c.InitializeConfig()
	cfg.Backend.Type = "sqlite"
	cfg.Sqlite.Dir = t.TempDir()
	cfg.Nats.Port = -1
	cfg.Nats.StoreDir = t.TempDir()
	cfg.Nats.Cluster.Enabled = false
	cfg.Nats.Cluster.Timeout = 5 * time.Second
	store, err := Start(t.Context(), cfg, testLogger{})
	require.NoError(t, err)
	defer store.Close()
	_, err = store.CreateBoundary(t.Context(), boundarymodel.Definition{
		Name: "orders", Description: "Orders", Placement: boundarymodel.Placement{Backend: "sqlite", Namespace: "orders"},
	})
	require.NoError(t, err)
	require.Eventually(t, func() bool { return store.RequireBoundaryActive("orders") == nil }, 15*time.Second, 10*time.Millisecond)
	storagecontract.Query(t, store.OrisunServer, "orders")
}
