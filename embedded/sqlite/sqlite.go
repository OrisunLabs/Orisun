// Package sqlite embeds a single-node Orisun store backed by SQLite.
package sqlite

import (
	"context"
	"fmt"

	c "github.com/OrisunLabs/Orisun/config"
	"github.com/OrisunLabs/Orisun/internal/embedding"
	"github.com/OrisunLabs/Orisun/local"
	l "github.com/OrisunLabs/Orisun/logging"
	sqlitebackend "github.com/OrisunLabs/Orisun/sqlite"
)

type Store struct{ *embedding.Store }

func Start(ctx context.Context, config c.AppConfig, logger l.Logger) (*Store, error) {
	config.Backend.Type = "sqlite"
	if err := config.RequireSingleNode("embedded/sqlite", "use embedded/postgrescluster for a cluster"); err != nil {
		return nil, err
	}
	if !config.Sqlite.InMemory && config.Sqlite.Dir == "" {
		return nil, fmt.Errorf("embedded sqlite requires ORISUN_SQLITE_DIR")
	}
	store, err := embedding.Start(ctx, config, logger,
		func(context.Context) (embedding.Coordination, error) {
			return local.NewCoordinator(config.SubscriptionIdleThreshold)
		},
		func(ctx context.Context) (embedding.Backend, error) {
			runtime, err := sqlitebackend.InitializeSqliteDatabaseRuntime(ctx, config.Sqlite, config.Admin, logger)
			if err != nil {
				return embedding.Backend{}, err
			}
			return embedding.Backend{
				SaveEvents:        runtime.SaveEvents,
				GetEvents:         runtime.GetEvents,
				Indexes:           runtime.AdminDB,
				SignalProvider:    runtime.SignalProvider,
				ProvisionBoundary: runtime.ProvisionBoundary,
				InstallBoundary:   runtime.InstallBoundary,
				AdminBoundary:     sqlitebackend.AdminBoundaryDefinition(config.Admin),
				Source:            "embedded_sqlite",
			}, nil
		},
	)
	if err != nil {
		return nil, err
	}
	return &Store{store}, nil
}

func (s *Store) Close() {
	if s != nil {
		s.Store.Close()
	}
}
