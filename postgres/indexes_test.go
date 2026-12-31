package postgres

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/OrisunLabs/Orisun/config"
	"github.com/OrisunLabs/Orisun/indexing"
	"github.com/OrisunLabs/Orisun/internal/storagecontract"
	"github.com/OrisunLabs/Orisun/logging"
	eventstore "github.com/OrisunLabs/Orisun/orisun"
	"github.com/stretchr/testify/require"
)

// The storage tests manage indexes through the admin adapter. In production a
// server or an embedded store combines these parts.
func (a *PostgresAdminDB) indexes() *storagecontract.SynchronousIndexes {
	saver, err := newPostgresSaveEventsWithRegistry(context.Background(), a.db, a.logger, a.registry, config.PostgresGroupCommitConfig{})
	if err != nil {
		panic(err)
	}
	return storagecontract.NewSynchronousIndexes(storagecontract.IndexBackend{
		Saver: saver, Reader: NewPostgresGetEventsWithRegistry(a.db, a.logger, a.registry),
		Physical: physicalIndexes{db: a.db, registry: a.registry, logger: a.logger},
	})
}

func (a *PostgresAdminDB) CreateBoundaryIndex(ctx context.Context, boundary, name string, fields []eventstore.BoundaryIndexField, conditions []eventstore.BoundaryIndexCondition, combinator string) error {
	return a.indexes().CreateBoundaryIndex(ctx, boundary, name, fields, conditions, combinator)
}

func (a *PostgresAdminDB) DropBoundaryIndex(ctx context.Context, boundary, name string) error {
	return a.indexes().DropBoundaryIndex(ctx, boundary, name)
}

func (a *PostgresAdminDB) ListBoundaryIndexes(ctx context.Context, boundary string) ([]eventstore.BoundaryIndex, error) {
	return a.indexes().ListBoundaryIndexes(ctx, boundary)
}

func (a *PostgresAdminDB) GetBoundaryIndex(ctx context.Context, boundary, name string) (*eventstore.BoundaryIndex, error) {
	return a.indexes().GetBoundaryIndex(ctx, boundary, name)
}

func TestIndexContract(t *testing.T) {
	const boundary = "index_contract"
	container, err := setupTestContainer(t)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, container.container.Terminate(context.Background())) })
	db, err := setupTestDatabase(t, container)
	require.NoError(t, err)
	t.Cleanup(func() { db.Close() })
	db.SetMaxOpenConns(20)
	require.NoError(t, RunDbScripts(db, boundary, "public", t.Context()))
	logger, err := logging.ZapLogger("error")
	require.NoError(t, err)
	mapping := map[string]config.BoundaryToPostgresSchemaMapping{boundary: {Boundary: boundary, Schema: "public"}}
	registry := NewBoundaryRegistry(mapping)
	saver := NewPostgresSaveEvents(t.Context(), db, logger, mapping)
	t.Cleanup(saver.close)
	backend := storagecontract.IndexBackend{
		Saver: saver, Reader: NewPostgresGetEvents(db, logger, mapping), Physical: physicalIndexes{db: db, registry: registry, logger: logger},
	}
	stored := func(index string) string {
		var definition string
		err := db.QueryRow("SELECT indexdef FROM pg_indexes WHERE schemaname = 'public' AND indexname = $1", boundary+"_"+index+"_idx").Scan(&definition)
		if !errors.Is(err, sql.ErrNoRows) {
			require.NoError(t, err)
		}
		return definition
	}
	exec := func(statement string) {
		_, err := db.Exec(statement)
		require.NoError(t, err)
	}
	database := storagecontract.IndexDatabase{
		Stored: stored,
		CreateForeign: func(index string) {
			exec("CREATE INDEX " + boundary + "_" + index + "_idx ON public." + boundary + "_orisun_es_event (metadata)")
		},
		Drop: func(index string) { exec("DROP INDEX public." + boundary + "_" + index + "_idx") },
	}
	storagecontract.Indexes(t, backend, boundary, database)

	text := []eventstore.BoundaryIndexField{{JsonKey: "n", ValueType: "text"}}
	define := func(index string) {
		definition, err := indexing.NewDefinition(index, text, nil, "")
		require.NoError(t, err)
		event, err := definition.Event()
		require.NoError(t, err)
		_, _, err = saver.SavePrepared(t.Context(), eventstore.PreparedEventBatch{event}, boundary, nil)
		require.NoError(t, err)
	}
	manager := indexing.NewManager(backend.Saver, backend.Reader, backend.Physical)

	t.Run("only one session can hold a boundary, and saves do not wait for it", func(t *testing.T) {
		held, err := backend.Physical.Hold(t.Context(), boundary)
		require.NoError(t, err)
		_, err = backend.Physical.Hold(t.Context(), boundary)
		require.ErrorIs(t, err, indexing.ErrHeld)
		define("held_back")
		controllers := backend.StartControllers(context.Background())
		defer controllers.Stop()
		controllers.StartBoundary(boundary)
		time.Sleep(300 * time.Millisecond)
		require.Empty(t, stored("held_back"))
		held.Release()
		require.NoError(t, manager.CreateBoundaryIndex(t.Context(), boundary, "held_back", text, nil, ""))
	})

	t.Run("an invalid index left by a crash is replaced", func(t *testing.T) {
		require.NoError(t, storagecontract.NewSynchronousIndexes(backend).CreateBoundaryIndex(t.Context(), boundary, "leftover", text, nil, ""))
		exec("UPDATE pg_index SET indisvalid = FALSE WHERE indexrelid = 'public.index_contract_leftover_idx'::regclass")
		controllers := backend.StartControllers(context.Background())
		defer controllers.Stop()
		controllers.StartBoundary(boundary)
		require.Eventually(t, func() bool {
			index, err := manager.GetBoundaryIndex(t.Context(), boundary, "leftover")
			return err == nil && index.State == eventstore.BoundaryIndexStateFailed
		}, 10*time.Second, 10*time.Millisecond, "an invalid index is not ready")
		require.NoError(t, manager.CreateBoundaryIndex(t.Context(), boundary, "leftover", text, nil, ""))
		var valid bool
		require.NoError(t, db.QueryRow("SELECT indisvalid FROM pg_index WHERE indexrelid = 'public.index_contract_leftover_idx'::regclass").Scan(&valid))
		require.True(t, valid)
	})

	// Leases do not exclude controllers in this harness, as when one expires.
	t.Run("competing controllers leave the database as the log says", func(t *testing.T) {
		for range 3 {
			controllers := backend.StartControllers(context.Background())
			defer controllers.Stop()
			controllers.StartBoundary(boundary)
		}
		for range 5 {
			require.NoError(t, manager.CreateBoundaryIndex(t.Context(), boundary, "contested", text, nil, ""))
			require.NotEmpty(t, stored("contested"))
			require.NoError(t, manager.DropBoundaryIndex(t.Context(), boundary, "contested"))
			require.Empty(t, stored("contested"))
		}
	})
}
