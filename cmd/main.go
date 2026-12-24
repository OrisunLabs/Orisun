package main

import (
	"context"
	"fmt"
	logger "log"
	"runtime"

	c "github.com/OrisunLabs/Orisun/config"
	"github.com/OrisunLabs/Orisun/local"
	l "github.com/OrisunLabs/Orisun/logging"
	natsruntime "github.com/OrisunLabs/Orisun/nats"
	"github.com/OrisunLabs/Orisun/orisun"
	pg "github.com/OrisunLabs/Orisun/postgres"
	"github.com/OrisunLabs/Orisun/server"
	sqlitebackend "github.com/OrisunLabs/Orisun/sqlite"
	"github.com/common-nighthawk/go-figure"
	"google.golang.org/grpc/credentials"
)

func main() {
	defer logger.Println("Server shutting down")
	fmt.Printf("Starting Orisun %s (Go %s)\n", orisun.GetVersion(), runtime.Version())

	config := c.InitializeConfig()
	appLogger := l.InitializeDefaultLogger(config.Logging)
	myFigure := figure.NewColorFigure("Orisun", "isometric1", "cyan", true)
	appLogger.Infof("\n%s", myFigure.String())

	server.Run(context.Background(), config, appLogger, initializeCoordination, initializeBackend)
}

// The all-backends binary is for development, so it also picks a topology: NATS
// settings make it a cluster node, and otherwise it runs as a single node.
func initializeCoordination(ctx context.Context, config c.AppConfig, logger l.Logger) (server.Coordination, error) {
	if config.BackendType() == "sqlite" {
		if err := config.RequireSingleNode("the sqlite backend", "use the postgres backend for a cluster, or remove the setting"); err != nil {
			return nil, err
		}
		return local.NewCoordinator(config.SubscriptionIdleThreshold)
	}
	if config.UsesNATS() {
		return pg.StartGuardedCoordination(ctx, config.Postgres, config.Admin, pg.Cluster, logger, func(ctx context.Context) (pg.Coordination, error) {
			return natsruntime.StartCoordinator(ctx, config.Nats, config.SubscriptionIdleThreshold, logger)
		})
	}
	return pg.StartGuardedCoordination(ctx, config.Postgres, config.Admin, pg.SingleNode, logger, func(context.Context) (pg.Coordination, error) {
		return local.NewCoordinator(config.SubscriptionIdleThreshold)
	})
}

func initializeBackend(ctx context.Context, config c.AppConfig, logger l.Logger) (server.Backend, error) {
	switch config.BackendType() {
	case "postgres":
		runtime := pg.InitializePostgresDatabaseRuntime(ctx, config.Postgres, config.Admin, logger)
		adminBoundary := pg.AdminBoundaryDefinition(config.Postgres, config.Admin)
		return server.Backend{
			SaveEvents:        runtime.SaveEvents,
			GetEvents:         runtime.GetEvents,
			AdminDB:           runtime.AdminDB,
			SignalProvider:    runtime.SignalProvider,
			ProvisionBoundary: runtime.ProvisionBoundary,
			InstallBoundary:   runtime.InstallBoundary,
			BootstrapBoundary: &adminBoundary,
		}, nil
	case "sqlite":
		runtime, err := sqlitebackend.InitializeSqliteDatabaseRuntime(
			ctx,
			config.Sqlite,
			config.Admin,
			logger,
		)
		if err != nil {
			return server.Backend{}, err
		}
		adminBoundary := sqlitebackend.AdminBoundaryDefinition(config.Admin)
		return server.Backend{
			SaveEvents:        runtime.SaveEvents,
			GetEvents:         runtime.GetEvents,
			AdminDB:           runtime.AdminDB,
			SignalProvider:    runtime.SignalProvider,
			ProvisionBoundary: runtime.ProvisionBoundary,
			InstallBoundary:   runtime.InstallBoundary,
			BootstrapBoundary: &adminBoundary,
		}, nil
	default:
		return server.Backend{}, fmt.Errorf("unsupported backend: %s", config.BackendType())
	}
}

func loadTLSCredentials(config c.AppConfig, logger l.Logger) (credentials.TransportCredentials, error) {
	return server.LoadTLSCredentials(config, logger)
}
