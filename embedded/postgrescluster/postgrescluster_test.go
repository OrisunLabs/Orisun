package postgrescluster

import (
	"context"
	"testing"
	"time"

	c "github.com/OrisunLabs/Orisun/config"
	embeddedpg "github.com/OrisunLabs/Orisun/embedded/postgres"
	coreeventstore "github.com/OrisunLabs/Orisun/eventstore"
	"github.com/OrisunLabs/Orisun/internal/postgrestest"
	"github.com/OrisunLabs/Orisun/logging"
	natsruntime "github.com/OrisunLabs/Orisun/nats"
	"github.com/OrisunLabs/Orisun/orisun"
	natsgo "github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"
)

func TestEmbeddedClusterNodesCoordinateAndExcludeSingleNode(t *testing.T) {
	server, err := postgrestest.Start(t.Context(), postgrestest.Config{
		Image: "postgres:17.5-alpine3.22", User: "test", Password: "test", Database: "testdb",
	})
	require.NoError(t, err)
	defer server.Terminate(context.Background())
	logger, err := logging.ZapLogger("error")
	require.NoError(t, err)
	cfg := c.InitializeConfig()
	cfg.Postgres.Host, cfg.Postgres.Port = server.Host, server.Port
	cfg.Postgres.User, cfg.Postgres.Password, cfg.Postgres.Name, cfg.Postgres.SSLMode = "test", "test", "testdb", "disable"
	cfg.SubscriptionIdleThreshold = time.Hour // Only hints may wake subscriptions.

	_, err = Start(t.Context(), cfg, logger)
	require.ErrorContains(t, err, "embedded/postgres for a single node", "an unreachable cluster node must not start")

	natsConfig := cfg.Nats
	natsConfig.Port, natsConfig.StoreDir = -1, t.TempDir()
	broker, err := natsruntime.Start(t.Context(), natsConfig, logger)
	require.NoError(t, err)
	defer broker.Close()
	connect := func() *natsgo.Conn {
		conn, err := natsgo.Connect("", natsgo.InProcessServer(broker.Server))
		require.NoError(t, err)
		t.Cleanup(conn.Close)
		return conn
	}
	firstConn := connect()
	first, err := Start(t.Context(), cfg, logger, WithNATSConnection(firstConn))
	require.NoError(t, err)
	second, err := Start(t.Context(), cfg, logger, WithNATSConnection(connect()))
	require.NoError(t, err)
	defer second.Close(t.Context())
	require.Same(t, firstConn, first.NATSConnection())
	require.NotNil(t, first.JetStream())

	boundary := cfg.Admin.Boundary
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	ready, delivered, result := make(chan struct{}, 1), make(chan struct{}, 1), make(chan error, 1)
	go func() {
		result <- second.SubscribeToEvents(ctx, coreeventstore.SubscribeRequest{Boundary: boundary, SubscriberName: "remote", AfterPosition: &coreeventstore.Position{CommitPosition: -1, PreparePosition: -1}},
			func(_ context.Context, event coreeventstore.ReadEvent) error {
				signal := ready
				if event.EventType == "Probe" {
					signal = delivered
				}
				select {
				case signal <- struct{}{}:
				default:
				}
				return nil
			})
	}()
	await := func(ch <-chan struct{}, failure string) {
		t.Helper()
		select {
		case <-ch:
		case <-ctx.Done():
			t.Fatal(failure)
		}
	}
	await(ready, "the second node did not replay the catalog")
	_, err = first.SaveEvents(ctx, []orisun.EventWithMapTags{{EventType: "Probe", Data: map[string]any{"n": 1}, Metadata: map[string]any{}}}, boundary, nil, nil)
	require.NoError(t, err)
	await(delivered, "a commit on one node did not wake the other")
	cancel()
	<-result

	first.Close(t.Context())
	require.False(t, firstConn.IsClosed(), "the store closed a caller-owned connection")

	// The second node still holds the database for the cluster.
	_, err = embeddedpg.Start(t.Context(), cfg, logger)
	require.ErrorContains(t, err, "another Orisun server is using this database")
}
