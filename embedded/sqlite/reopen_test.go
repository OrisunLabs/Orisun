package sqlite

import (
	"testing"
	"time"

	c "github.com/OrisunLabs/Orisun/config"
	sqlitebackend "github.com/OrisunLabs/Orisun/sqlite"
	"github.com/stretchr/testify/require"
)

func TestDirectoryReopensAfterClose(t *testing.T) {
	cfg := c.InitializeConfig()
	cfg.Backend.Type = "sqlite"
	cfg.Sqlite.Dir = t.TempDir()
	cfg.Nats.Port = -1
	cfg.Nats.Cluster.Enabled = false
	cfg.Nats.Cluster.Timeout = 5 * time.Second
	start := func() (*Store, error) {
		cfg.Nats.StoreDir = t.TempDir()
		return Start(t.Context(), cfg, testLogger{})
	}
	for range 3 {
		store, err := start()
		require.NoError(t, err)
		_, err = start()
		require.ErrorIs(t, err, sqlitebackend.ErrDirectoryInUse)
		store.Close()
	}
}
