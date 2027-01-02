package main

import (
	"context"
	"fmt"
	logger "log"
	"runtime"

	c "github.com/OrisunLabs/Orisun/config"
	l "github.com/OrisunLabs/Orisun/logging"
	"github.com/OrisunLabs/Orisun/orisun"
	pg "github.com/OrisunLabs/Orisun/postgres"
	"github.com/OrisunLabs/Orisun/server"
	sqlitebackend "github.com/OrisunLabs/Orisun/sqlite"
	"github.com/common-nighthawk/go-figure"
	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/grpc/credentials"
)

func main() {
	defer logger.Println("Server shutting down")
	fmt.Printf("Starting Orisun %s (Go %s)\n", orisun.GetVersion(), runtime.Version())

	config := c.InitializeConfig()
	appLogger := l.InitializeDefaultLogger(config.Logging)
	myFigure := figure.NewColorFigure("Orisun", "isometric1", "cyan", true)
	appLogger.Infof("\n%s", myFigure.String())

	server.Run(context.Background(), config, appLogger, initializeBackend)
}

func initializeBackend(ctx context.Context, config c.AppConfig, js jetstream.JetStream, logger l.Logger) (server.Backend, error) {
	switch config.BackendType() {
	case "postgres":
		runtime := pg.InitializePostgresDatabaseRuntime(ctx, config.Postgres, config.Admin, js, logger)
		adminBoundary := pg.AdminBoundaryDefinition(config.Postgres, config.Admin)
		return server.Backend{
			SaveEvents:        runtime.SaveEvents,
			GetEvents:         runtime.GetEvents,
			LockProvider:      runtime.LockProvider,
			AdminDB:           runtime.AdminDB,
			SignalProvider:    runtime.SignalProvider,
			ProvisionBoundary: runtime.ProvisionBoundary,
			InstallBoundary:   runtime.InstallBoundary,
			Indexes:           runtime.Indexes,
			Views:             runtime.Views,
			DryRunRule:        runtime.DryRunRule,
			BootstrapBoundary: &adminBoundary,
		}, nil
	case "sqlite":
		runtime, err := sqlitebackend.InitializeSqliteDatabaseRuntime(
			ctx,
			config.Sqlite,
			config.Admin,
			js,
			logger,
		)
		if err != nil {
			return server.Backend{}, err
		}
		adminBoundary := sqlitebackend.AdminBoundaryDefinition(config.Admin)
		return server.Backend{
			SaveEvents:        runtime.SaveEvents,
			GetEvents:         runtime.GetEvents,
			LockProvider:      runtime.LockProvider,
			AdminDB:           runtime.AdminDB,
			SignalProvider:    runtime.SignalProvider,
			ProvisionBoundary: runtime.ProvisionBoundary,
			InstallBoundary:   runtime.InstallBoundary,
			Indexes:           runtime.Indexes,
			Views:             runtime.Views,
			DryRunRule:        runtime.DryRunRule,
			BootstrapBoundary: &adminBoundary,
		}, nil
	default:
		return server.Backend{}, fmt.Errorf("unsupported backend: %s", config.BackendType())
	}
}

func loadTLSCredentials(config c.AppConfig, logger l.Logger) (credentials.TransportCredentials, error) {
	return server.LoadTLSCredentials(config, logger)
}
