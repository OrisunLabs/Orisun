package sqlite

import (
	"context"
	"testing"

	"github.com/OrisunLabs/Orisun/config"
	"github.com/OrisunLabs/Orisun/internal/storagecontract"
	"github.com/OrisunLabs/Orisun/logging"
	eventstore "github.com/OrisunLabs/Orisun/orisun"
	"github.com/stretchr/testify/require"
)

// The storage tests manage indexes through the admin adapter. In production a
// server or an embedded store combines these parts.
func (a *SqliteAdminDB) indexes() *storagecontract.SynchronousIndexes {
	saver, err := newSqliteSaveEventsWithRegistry(a.registry, a.logger, config.SqliteGroupCommitConfig{})
	if err != nil {
		panic(err)
	}
	return storagecontract.NewSynchronousIndexes(storagecontract.IndexBackend{
		Saver: saver, Reader: newSqliteGetEventsWithRegistry(a.registry, a.logger), Physical: physicalIndexes{registry: a.registry},
	})
}

func (a *SqliteAdminDB) CreateBoundaryIndex(ctx context.Context, boundary, name string, fields []eventstore.BoundaryIndexField, conditions []eventstore.BoundaryIndexCondition, combinator string) error {
	return a.indexes().CreateBoundaryIndex(ctx, boundary, name, fields, conditions, combinator)
}

func (a *SqliteAdminDB) DropBoundaryIndex(ctx context.Context, boundary, name string) error {
	return a.indexes().DropBoundaryIndex(ctx, boundary, name)
}

func (a *SqliteAdminDB) ListBoundaryIndexes(ctx context.Context, boundary string) ([]eventstore.BoundaryIndex, error) {
	return a.indexes().ListBoundaryIndexes(ctx, boundary)
}

func (a *SqliteAdminDB) GetBoundaryIndex(ctx context.Context, boundary, name string) (*eventstore.BoundaryIndex, error) {
	return a.indexes().GetBoundaryIndex(ctx, boundary, name)
}

func TestIndexContract(t *testing.T) {
	pool, err := OpenBoundaryPools(t.Context(), t.TempDir(), gcBoundary)
	require.NoError(t, err)
	t.Cleanup(func() { _ = pool.Close() })
	logger, err := logging.ZapLogger("error")
	require.NoError(t, err)
	saver := NewSqliteSaveEvents(map[string]*BoundaryPools{gcBoundary: pool}, logger)
	t.Cleanup(saver.close)
	h := ruleHarness{t, saver, pool}
	registry := NewBoundaryRegistry(map[string]*BoundaryPools{gcBoundary: h.pool}, nil)
	storagecontract.Indexes(t, storagecontract.IndexBackend{
		Saver: h.saver, Reader: newSqliteGetEventsWithRegistry(registry, h.saver.logger), Physical: physicalIndexes{registry: registry},
	}, gcBoundary, storagecontract.IndexDatabase{
		Stored: func(index string) string {
			conn, err := h.pool.Read.Take(context.Background())
			require.NoError(t, err)
			defer h.pool.Read.Put(conn)
			ddl, _, err := storedIndexDDL(conn, index)
			require.NoError(t, err)
			return ddl
		},
		CreateForeign: func(index string) {
			h.exec("CREATE INDEX " + quoteIdent(index+"_idx") + " ON orisun_es_event (metadata)")
		},
		Drop: func(index string) { h.exec("DROP INDEX " + quoteIdent(index+"_idx")) },
	})
}
