// Package embeddedpostgres holds what the single-node and clustered PostgreSQL
// embedding packages share.
package embeddedpostgres

import (
	"context"

	c "github.com/OrisunLabs/Orisun/config"
	"github.com/OrisunLabs/Orisun/internal/embedding"
	l "github.com/OrisunLabs/Orisun/logging"
	pg "github.com/OrisunLabs/Orisun/postgres"
)

// Start runs a store on PostgreSQL after claiming the database for topology.
func Start(
	ctx context.Context,
	config c.AppConfig,
	topology pg.Topology,
	logger l.Logger,
	startCoordination func(context.Context) (pg.Coordination, error),
) (*embedding.Store, error) {
	return embedding.Start(ctx, config, logger,
		func(ctx context.Context) (embedding.Coordination, error) {
			return pg.StartGuardedCoordination(ctx, config.Postgres, config.Admin, topology, logger, startCoordination)
		},
		func(ctx context.Context) (embedding.Backend, error) {
			runtime := pg.InitializePostgresDatabaseRuntime(ctx, config.Postgres, config.Admin, logger)
			return embedding.Backend{
				SaveEvents:        runtime.SaveEvents,
				GetEvents:         runtime.GetEvents,
				Indexes:           runtime.AdminDB,
				SignalProvider:    runtime.SignalProvider,
				ProvisionBoundary: runtime.ProvisionBoundary,
				InstallBoundary:   runtime.InstallBoundary,
				AdminBoundary:     pg.AdminBoundaryDefinition(config.Postgres, config.Admin),
				Source:            "embedded_postgres",
			}, nil
		},
	)
}
