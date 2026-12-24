package main

import (
	"context"
	"fmt"
	logger "log"
	"runtime"

	c "github.com/OrisunLabs/Orisun/config"
	l "github.com/OrisunLabs/Orisun/logging"
	natsruntime "github.com/OrisunLabs/Orisun/nats"
	"github.com/OrisunLabs/Orisun/orisun"
	pg "github.com/OrisunLabs/Orisun/postgres"
	"github.com/OrisunLabs/Orisun/server"
	"github.com/common-nighthawk/go-figure"
)

func main() {
	defer logger.Println("PostgreSQL cluster node shutting down")
	fmt.Printf("Starting Orisun PostgreSQL cluster node %s (Go %s)\n", orisun.GetVersion(), runtime.Version())

	config := c.InitializeConfig()
	if config.Backend.Type != "" && config.Backend.Type != "postgres" {
		logger.Fatalf("orisun-pg-cluster only supports ORISUN_BACKEND=postgres, got %q", config.Backend.Type)
	}
	config.Backend.Type = "postgres"
	if err := config.RequireCluster("orisun-pg-cluster", "run orisun-pg for a single node"); err != nil {
		logger.Fatal(err)
	}

	appLogger := l.InitializeDefaultLogger(config.Logging)
	myFigure := figure.NewColorFigure("Orisun PG Cluster", "isometric1", "cyan", true)
	appLogger.Infof("\n%s", myFigure.String())

	server.Run(context.Background(), config, appLogger, initializeCoordination, initializeBackend)
}

func initializeCoordination(ctx context.Context, config c.AppConfig, logger l.Logger) (server.Coordination, error) {
	return natsruntime.StartCoordinator(ctx, config.Nats, config.SubscriptionIdleThreshold, logger)
}

func initializeBackend(ctx context.Context, config c.AppConfig, logger l.Logger) (server.Backend, error) {
	runtime, err := pg.InitializePostgresDatabaseRuntime(ctx, config.Postgres, config.Admin, pg.Cluster, logger)
	if err != nil {
		return server.Backend{}, err
	}
	adminBoundary := pg.AdminBoundaryDefinition(config.Postgres, config.Admin)
	return server.Backend{
		SaveEvents:        runtime.SaveEvents,
		GetEvents:         runtime.GetEvents,
		AdminDB:           runtime.AdminDB,
		SignalProvider:    runtime.SignalProvider,
		ProvisionBoundary: runtime.ProvisionBoundary,
		InstallBoundary:   runtime.InstallBoundary,
		BootstrapBoundary: &adminBoundary,
		Claim:             runtime.Claim,
	}, nil
}
