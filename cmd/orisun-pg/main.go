package main

import (
	"context"
	"fmt"
	logger "log"
	"runtime"

	c "github.com/OrisunLabs/Orisun/config"
	"github.com/OrisunLabs/Orisun/local"
	l "github.com/OrisunLabs/Orisun/logging"
	"github.com/OrisunLabs/Orisun/orisun"
	pg "github.com/OrisunLabs/Orisun/postgres"
	"github.com/OrisunLabs/Orisun/server"
	"github.com/common-nighthawk/go-figure"
)

func main() {
	defer logger.Println("PostgreSQL server shutting down")
	fmt.Printf("Starting Orisun PostgreSQL %s (Go %s)\n", orisun.GetVersion(), runtime.Version())

	config := c.InitializeConfig()
	if config.Backend.Type != "" && config.Backend.Type != "postgres" {
		logger.Fatalf("orisun-pg only supports ORISUN_BACKEND=postgres, got %q", config.Backend.Type)
	}
	config.Backend.Type = "postgres"
	if err := config.RequireSingleNode("orisun-pg", "run orisun-pg-cluster on every node for a cluster, or remove the setting"); err != nil {
		logger.Fatal(err)
	}

	appLogger := l.InitializeDefaultLogger(config.Logging)
	myFigure := figure.NewColorFigure("Orisun PG", "isometric1", "cyan", true)
	appLogger.Infof("\n%s", myFigure.String())

	server.Run(context.Background(), config, appLogger, initializeCoordination, initializeBackend)
}

func initializeCoordination(_ context.Context, config c.AppConfig, _ l.Logger) (server.Coordination, error) {
	return local.NewCoordinator(config.SubscriptionIdleThreshold)
}

func initializeBackend(ctx context.Context, config c.AppConfig, logger l.Logger) (server.Backend, error) {
	runtime, err := pg.InitializePostgresDatabaseRuntime(ctx, config.Postgres, config.Admin, pg.SingleNode, logger)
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
