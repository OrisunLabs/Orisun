package postgres

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/OrisunLabs/Orisun/config"
	"github.com/OrisunLabs/Orisun/local"
	"github.com/OrisunLabs/Orisun/logging"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/stretchr/testify/require"
)

func TestTopologyGuard(t *testing.T) {
	container, err := setupTestContainer(t)
	require.NoError(t, err)
	db, err := setupTestDatabase(t, container)
	require.NoError(t, err)
	defer db.Close()
	logger, err := logging.ZapLogger("error")
	require.NoError(t, err)
	database := config.PostgresDBConfig{
		Host: container.host, Port: container.port, User: "test", Password: "test", Name: "testdb", SSLMode: "disable",
	}
	guardConfig := func(schema string, topology Topology) topologyGuardConfig {
		return topologyGuardConfig{
			connString: connectionString(database), key: topologyLockKey(schema, "admin"), topology: topology,
			retryInterval: 20 * time.Millisecond, pingInterval: 100 * time.Millisecond,
		}
	}
	start := func(t *testing.T, cfg topologyGuardConfig) *topologyGuard {
		t.Helper()
		guard, err := startTopologyGuard(t.Context(), cfg, logger)
		require.NoError(t, err)
		t.Cleanup(guard.Close)
		return guard
	}
	refused := func(t *testing.T, cfg topologyGuardConfig) {
		t.Helper()
		_, err := startTopologyGuard(t.Context(), cfg, logger)
		require.ErrorIs(t, err, errClaimedElsewhere)
	}

	t.Run("single node excludes every other server", func(t *testing.T) {
		start(t, guardConfig("a", SingleNode))
		refused(t, guardConfig("a", SingleNode))
		refused(t, guardConfig("a", Cluster))
		start(t, guardConfig("other_installation", SingleNode))
	})

	t.Run("cluster admits cluster nodes only", func(t *testing.T) {
		start(t, guardConfig("b", Cluster))
		start(t, guardConfig("b", Cluster))
		refused(t, guardConfig("b", SingleNode))
	})

	t.Run("runtime claims the database before changing it", func(t *testing.T) {
		runtimeConfig := database
		runtimeConfig.AdminSchema = "guarded_runtime"
		runtimeConfig.GroupCommit = config.PostgresGroupCommitConfig{
			MaxBatchRequests: 8, MaxBatchEvents: 8, MaxPending: 8, FlushTimeout: 10 * time.Second,
		}
		initialize := func(ctx context.Context, topology Topology) (*DatabaseRuntime, error) {
			return InitializePostgresDatabaseRuntime(ctx, runtimeConfig, config.AdminConfig{Boundary: "admin"}, topology, logger)
		}
		other := start(t, guardConfig("guarded_runtime", Cluster))
		waitCtx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
		defer cancel()
		_, err := initialize(waitCtx, SingleNode)
		require.Error(t, err)
		var schemaExists bool
		require.NoError(t, db.QueryRow("SELECT to_regnamespace('guarded_runtime') IS NOT NULL").Scan(&schemaExists))
		require.False(t, schemaExists, "a refused server must not run migrations")

		other.Close()
		runtimeCtx, stop := context.WithCancel(t.Context())
		defer stop()
		runtime, err := initialize(runtimeCtx, SingleNode)
		require.NoError(t, err)
		_, err = runtime.Claim.Held()
		require.NoError(t, err)
		refused(t, guardConfig("guarded_runtime", Cluster))
		stop()
		runtime.Claim.Close()
		start(t, guardConfig("guarded_runtime", SingleNode))
	})

	t.Run("start waits for a stopping server", func(t *testing.T) {
		old := start(t, guardConfig("c", SingleNode))
		time.AfterFunc(200*time.Millisecond, old.Close)
		cfg := guardConfig("c", SingleNode)
		cfg.startupWait = 10 * time.Second
		start(t, cfg)
	})

	t.Run("open transaction outlives timeouts and holds back nothing", func(t *testing.T) {
		_, err := db.Exec("ALTER DATABASE testdb SET idle_in_transaction_session_timeout = '150ms'")
		require.NoError(t, err)
		defer db.Exec("ALTER DATABASE testdb RESET idle_in_transaction_session_timeout")
		cfg := guardConfig("d", SingleNode)
		cfg.pingInterval = time.Hour
		guard := start(t, cfg)
		claim, err := guard.Held()
		require.NoError(t, err)
		time.Sleep(600 * time.Millisecond)
		require.NoError(t, claim.Err())
		var holdsSnapshot bool
		require.NoError(t, db.QueryRow(`SELECT a.backend_xmin IS NOT NULL OR a.backend_xid IS NOT NULL
			FROM pg_stat_activity a JOIN pg_locks l USING (pid)
			WHERE l.locktype = 'advisory' AND l.granted
			  AND ((l.classid::bigint << 32) | l.objid::bigint) = $1`, cfg.key).Scan(&holdsSnapshot))
		require.False(t, holdsSnapshot, "the guard would hold back vacuum")
	})

	t.Run("losing the connection ends leases until the claim is regained", func(t *testing.T) {
		cfg := guardConfig("e", SingleNode)
		guard := start(t, cfg)
		coordinator, err := local.NewCoordinator(time.Hour)
		require.NoError(t, err)
		guarded := orisun.RequireClaim(coordinator, guard)
		lease, err := guarded.AcquireLock(t.Context(), "subscriber")
		require.NoError(t, err)
		require.NoError(t, lease.Check(t.Context()))

		terminateGuard(t, db, cfg.key)
		select {
		case <-lease.Context().Done():
		case <-time.After(5 * time.Second):
			t.Fatal("lease survived the lost claim")
		}
		require.Error(t, lease.Check(t.Context()))
		lease.Release()
		require.Eventually(t, func() bool { _, err := guard.Held(); return err == nil }, 5*time.Second, 10*time.Millisecond)
		renewed, err := guarded.AcquireLock(t.Context(), "subscriber")
		require.NoError(t, err)
		renewed.Release()
	})

	t.Run("a server that lost its claim yields to its replacement", func(t *testing.T) {
		cfg := guardConfig("f", SingleNode)
		cfg.retryInterval = 300 * time.Millisecond
		guard := start(t, cfg)
		rival, err := db.Conn(t.Context())
		require.NoError(t, err)
		defer rival.Close()
		claimed := make(chan error, 1)
		go func() {
			_, err := rival.ExecContext(context.Background(), "SELECT pg_advisory_lock($1)", cfg.key)
			claimed <- err
		}()
		require.Eventually(t, func() bool {
			var waiting bool
			err := db.QueryRow("SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND NOT granted)").Scan(&waiting)
			return err == nil && waiting
		}, 5*time.Second, 10*time.Millisecond)
		terminateGuard(t, db, cfg.key)
		require.NoError(t, <-claimed)
		require.Eventually(t, func() bool { _, err := guard.Held(); return err != nil }, 5*time.Second, 10*time.Millisecond)
		time.Sleep(2 * cfg.retryInterval)
		_, err = guard.Held()
		require.Error(t, err)
		_, err = rival.ExecContext(t.Context(), "SELECT pg_advisory_unlock($1)", cfg.key)
		require.NoError(t, err)
		require.Eventually(t, func() bool { _, err := guard.Held(); return err == nil }, 5*time.Second, 10*time.Millisecond)
	})
}

func terminateGuard(t *testing.T, db *sql.DB, key int64) {
	t.Helper()
	var terminated bool
	require.NoError(t, db.QueryRow(`SELECT pg_terminate_backend(pid) FROM pg_locks
		WHERE locktype = 'advisory' AND granted
		  AND ((classid::bigint << 32) | objid::bigint) = $1`, key).Scan(&terminated))
	require.True(t, terminated)
}
