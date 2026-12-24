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
	"github.com/OrisunLabs/Orisun/server"
	sqlitebackend "github.com/OrisunLabs/Orisun/sqlite"
	"github.com/common-nighthawk/go-figure"
)

func main() {
	defer logger.Println("SQLite server shutting down")
	fmt.Printf("Starting Orisun SQLite %s (Go %s)\n", orisun.GetVersion(), runtime.Version())

	config := c.InitializeConfig()
	if config.Backend.Type != "" && config.Backend.Type != "sqlite" {
		logger.Fatalf("orisun-sqlite only supports ORISUN_BACKEND=sqlite, got %q", config.Backend.Type)
	}
	config.Backend.Type = "sqlite"
	if err := config.RequireSingleNode("orisun-sqlite", "run orisun-pg-cluster for a cluster, or remove the setting"); err != nil {
		logger.Fatal(err)
	}
	if !config.Sqlite.InMemory && config.Sqlite.Dir == "" {
		logger.Fatal("orisun-sqlite requires ORISUN_SQLITE_DIR")
	}

	appLogger := l.InitializeDefaultLogger(config.Logging)
	myFigure := figure.NewColorFigure("Orisun SQLite", "isometric1", "cyan", true)
	appLogger.Infof("\n%s", myFigure.String())

	server.Run(context.Background(), config, appLogger, initializeCoordination, initializeBackend)
}

func initializeCoordination(_ context.Context, config c.AppConfig, _ l.Logger) (server.Coordination, error) {
	return local.NewCoordinator(config.SubscriptionIdleThreshold)
}

func initializeBackend(ctx context.Context, config c.AppConfig, logger l.Logger) (server.Backend, error) {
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
}
