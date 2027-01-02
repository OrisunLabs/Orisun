package e2e

import (
	"database/sql"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/OrisunLabs/Orisun/config"
	embeddedpg "github.com/OrisunLabs/Orisun/embedded/postgres"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The store runs inside another application, so a failed start must leave that
// application running and able to try again.

func TestStartReturnsAnErrorWhenPostgresIsUnreachable(t *testing.T) {
	cfg := testConfig(t)
	cfg.Postgres.Host = "127.0.0.1"
	cfg.Postgres.Port = strconv.Itoa(freePorts(t, 1)[0])

	store, err := embeddedpg.Start(t.Context(), cfg, testLogger(t))
	require.ErrorContains(t, err, "connect to PostgreSQL")
	require.Nil(t, store)
}

func TestStartReturnsAnErrorForAnInvalidClusterRoute(t *testing.T) {
	cfg := testConfig(t)
	cfg.Nats.Cluster.Enabled = true
	cfg.Nats.Cluster.Routes = "nats://127.0.0.1:6222,nats://user:secret@127.0.0.1:port"

	store, err := embeddedpg.Start(t.Context(), cfg, testLogger(t))
	require.ErrorContains(t, err, "NATS cluster route 2")
	require.NotContains(t, err.Error(), "secret")
	require.Nil(t, store)
}

func TestFailedStartReleasesItsResourcesAndCanBeRetried(t *testing.T) {
	server := startPostgres(t)
	admin, err := sql.Open("pgx", fmt.Sprintf(
		"host=%s port=%s user=postgres password=postgres dbname=orisun sslmode=disable", server.Host, server.Port))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, admin.Close()) })
	_, err = admin.ExecContext(t.Context(), "CREATE ROLE app LOGIN PASSWORD 'app'")
	require.NoError(t, err)

	cfg := postgresConfig(t, server)
	cfg.Postgres.User = "app"
	cfg.Postgres.Password = "app"
	cfg.Nats.Port = freePorts(t, 1)[0] // A retry needs the same port back.

	requireFailure := func(cfg config.AppConfig, message string) {
		t.Helper()
		store, err := embeddedpg.Start(t.Context(), cfg, testLogger(t))
		require.ErrorContains(t, err, message)
		require.Nil(t, store)
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			var connections int
			assert.NoError(c, admin.QueryRowContext(t.Context(),
				"SELECT count(*) FROM pg_stat_activity WHERE usename = 'app'").Scan(&connections))
			assert.Zero(c, connections)
		}, 10*time.Second, 50*time.Millisecond)
	}

	requireFailure(cfg, "permission denied")

	_, err = admin.ExecContext(t.Context(), "GRANT CREATE ON DATABASE orisun TO app")
	require.NoError(t, err)
	invalid := cfg
	invalid.Postgres.GroupCommit.MaxBatchRequests = -1
	requireFailure(invalid, "group commit")

	store, err := embeddedpg.Start(t.Context(), cfg, testLogger(t))
	require.NoError(t, err)
	store.Close(t.Context())
}
