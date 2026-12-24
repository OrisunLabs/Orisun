// Package postgrescluster embeds one node of an Orisun cluster backed by
// PostgreSQL and coordinated through NATS.
package postgrescluster

import (
	"context"

	c "github.com/OrisunLabs/Orisun/config"
	"github.com/OrisunLabs/Orisun/internal/embeddedpostgres"
	"github.com/OrisunLabs/Orisun/internal/embedding"
	l "github.com/OrisunLabs/Orisun/logging"
	natsruntime "github.com/OrisunLabs/Orisun/nats"
	pg "github.com/OrisunLabs/Orisun/postgres"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

type Store struct {
	*embedding.Store
	nats *natsruntime.Coordinator
}

type StartOption func(*startOptions)

type startOptions struct {
	natsOptions []natsruntime.Option
}

func WithNATSURL(url string, opts ...natsgo.Option) StartOption {
	return func(o *startOptions) {
		o.natsOptions = append(o.natsOptions, natsruntime.WithURL(url, opts...))
	}
}

func WithNATSConnection(conn *natsgo.Conn, opts ...jetstream.JetStreamOpt) StartOption {
	return func(o *startOptions) {
		o.natsOptions = append(o.natsOptions, natsruntime.WithConnection(conn, opts...))
	}
}

func WithJetStream(js jetstream.JetStream) StartOption {
	return func(o *startOptions) {
		o.natsOptions = append(o.natsOptions, natsruntime.WithJetStream(js))
	}
}

// Start joins the cluster. Every process that shares the database must reach the
// same NATS, given by an option, ORISUN_NATS_URL, or embedded NATS clustering.
func Start(ctx context.Context, config c.AppConfig, logger l.Logger, opts ...StartOption) (*Store, error) {
	config.Backend.Type = "postgres"
	startOpts := startOptions{}
	for _, apply := range opts {
		apply(&startOpts)
	}
	if len(startOpts.natsOptions) == 0 {
		if err := config.RequireCluster("embedded/postgrescluster", "pass a NATS option, or use embedded/postgres for a single node"); err != nil {
			return nil, err
		}
	}
	var coordinator *natsruntime.Coordinator
	store, err := embeddedpostgres.Start(ctx, config, pg.Cluster, logger, func(ctx context.Context) (embedding.Coordination, error) {
		var err error
		coordinator, err = natsruntime.StartCoordinator(ctx, config.Nats, config.SubscriptionIdleThreshold, logger, startOpts.natsOptions...)
		return coordinator, err
	})
	if err != nil {
		return nil, err
	}
	return &Store{Store: store, nats: coordinator}, nil
}

func (s *Store) NATSConnection() *natsgo.Conn {
	if s == nil || s.nats == nil {
		return nil
	}
	return s.nats.Conn
}

func (s *Store) JetStream() jetstream.JetStream {
	if s == nil || s.nats == nil {
		return nil
	}
	return s.nats.JetStream
}

func (s *Store) Close(context.Context) {
	if s != nil {
		s.Store.Close()
	}
}
