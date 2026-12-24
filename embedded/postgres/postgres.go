// Package postgres embeds a single-node Orisun store backed by PostgreSQL. Use
// embedded/postgrescluster when several processes share the database.
package postgres

import (
	"context"

	c "github.com/OrisunLabs/Orisun/config"
	"github.com/OrisunLabs/Orisun/internal/embeddedpostgres"
	"github.com/OrisunLabs/Orisun/internal/embedding"
	"github.com/OrisunLabs/Orisun/local"
	l "github.com/OrisunLabs/Orisun/logging"
	pg "github.com/OrisunLabs/Orisun/postgres"
)

type Store struct{ *embedding.Store }

// Start fails if another Orisun process is using the same database.
func Start(ctx context.Context, config c.AppConfig, logger l.Logger) (*Store, error) {
	config.Backend.Type = "postgres"
	if err := config.RequireSingleNode("embedded/postgres", "use embedded/postgrescluster for a cluster"); err != nil {
		return nil, err
	}
	store, err := embeddedpostgres.Start(ctx, config, pg.SingleNode, logger, func(context.Context) (embedding.Coordination, error) {
		return local.NewCoordinator(config.SubscriptionIdleThreshold)
	})
	if err != nil {
		return nil, err
	}
	return &Store{store}, nil
}

func (s *Store) Close(context.Context) {
	if s != nil {
		s.Store.Close()
	}
}
