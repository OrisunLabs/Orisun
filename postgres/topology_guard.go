package postgres

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"sync"
	"time"

	"github.com/OrisunLabs/Orisun/config"
	"github.com/OrisunLabs/Orisun/logging"
	eventstore "github.com/OrisunLabs/Orisun/orisun"
	"github.com/jackc/pgx/v5"
)

// Topology is how many server processes may use one Orisun database.
type Topology int

const (
	// SingleNode excludes every other server.
	SingleNode Topology = iota
	// Cluster admits other cluster nodes and excludes single-node servers.
	Cluster
)

// Coordination is a running coordinator.
type Coordination interface {
	eventstore.Coordinator
	HealthCheck(context.Context) error
	Close()
}

// StartGuardedCoordination claims the database for a topology, then starts its
// coordinator. Coordinators cannot see servers outside their own reach, so the
// database itself must refuse a second single-node server, or a mix of
// single-node and cluster servers.
//
// If the claim is lost, subscriptions end, new ones are refused, and
// HealthCheck fails until it is held again. Saves need no claim: the
// per-boundary writer lock orders them across all processes.
func StartGuardedCoordination(
	ctx context.Context,
	postgresConfig config.PostgresDBConfig,
	adminConfig config.AdminConfig,
	topology Topology,
	logger logging.Logger,
	start func(context.Context) (Coordination, error),
) (Coordination, error) {
	guard, err := startTopologyGuard(ctx, topologyGuardConfig{
		connString:    connectionString(postgresConfig),
		key:           topologyLockKey(postgresConfig.AdminSchema, adminConfig.Boundary),
		topology:      topology,
		startupWait:   15 * time.Second,
		retryInterval: 500 * time.Millisecond,
		pingInterval:  5 * time.Second,
	}, logger)
	if err != nil {
		return nil, err
	}
	coordination, err := start(ctx)
	if err != nil {
		guard.close()
		return nil, err
	}
	return &guardedCoordination{Coordination: coordination, guard: guard}, nil
}

type guardedCoordination struct {
	Coordination
	guard *topologyGuard
}

func (g *guardedCoordination) AcquireLock(ctx context.Context, lockName string) (eventstore.LockLease, error) {
	claim, err := g.guard.claim()
	if err != nil {
		return nil, err
	}
	leaseCtx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(claim, cancel)
	lease, err := g.Coordination.AcquireLock(leaseCtx, lockName)
	if err != nil {
		stop()
		cancel()
		return nil, err
	}
	return &guardedLease{LockLease: lease, end: func() { stop(); cancel() }}, nil
}

func (g *guardedCoordination) HealthCheck(ctx context.Context) error {
	if _, err := g.guard.claim(); err != nil {
		return err
	}
	return g.Coordination.HealthCheck(ctx)
}

func (g *guardedCoordination) Close() {
	g.Coordination.Close()
	g.guard.close()
}

type guardedLease struct {
	eventstore.LockLease
	end func()
}

func (l *guardedLease) Release() {
	l.LockLease.Release()
	l.end()
}

var errClaimedElsewhere = errors.New(
	"another Orisun server is using this database: only one single-node server may run, and it cannot be mixed with cluster nodes; " +
		"stop the other server, or run orisun-pg-cluster on every node",
)

type topologyGuardConfig struct {
	connString    string
	key           int64
	topology      Topology
	startupWait   time.Duration
	retryInterval time.Duration
	pingInterval  time.Duration
}

// topologyGuard holds a transaction-level advisory lock in one open
// transaction. Unlike a session-level lock, that also works through a
// transaction-mode pooler, which keeps an open transaction on one connection.
// The transaction reads no tables and is READ COMMITTED, so between statements
// it has no snapshot and holds back neither vacuum nor index builds.
type topologyGuard struct {
	config topologyGuardConfig
	logger logging.Logger
	cancel context.CancelFunc
	done   chan struct{}

	mu   sync.Mutex
	held context.Context // nil while the claim is not held
	lose context.CancelFunc
}

func startTopologyGuard(ctx context.Context, cfg topologyGuardConfig, logger logging.Logger) (*topologyGuard, error) {
	g := &topologyGuard{config: cfg, logger: logger, done: make(chan struct{})}
	deadline := time.Now().Add(cfg.startupWait)
	waiting := false
	for {
		conn, err := g.acquire(ctx)
		if err == nil {
			g.setHeld()
			var runCtx context.Context
			runCtx, g.cancel = context.WithCancel(ctx)
			go g.run(runCtx, conn)
			return g, nil
		}
		// A server that has just stopped may still be disconnecting.
		if !errors.Is(err, errClaimedElsewhere) || time.Now().After(deadline) {
			return nil, err
		}
		if !waiting {
			logger.Infof("Another Orisun server is using this database; waiting up to %s for it to stop", cfg.startupWait)
			waiting = true
		}
		if err := sleep(ctx, cfg.retryInterval); err != nil {
			return nil, err
		}
	}
}

func (g *topologyGuard) close() {
	g.cancel()
	<-g.done
}

// claim returns a context that ends when the claim is lost.
func (g *topologyGuard) claim() (context.Context, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.held == nil {
		return nil, errors.New("this server has lost its claim on the database and is trying to regain it")
	}
	return g.held, nil
}

func (g *topologyGuard) setHeld() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.held, g.lose = context.WithCancel(context.Background())
}

func (g *topologyGuard) setLost() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.lose()
	g.held = nil
}

func (g *topologyGuard) run(ctx context.Context, conn *pgx.Conn) {
	defer close(g.done)
	for {
		err := g.watch(ctx, conn)
		g.setLost()
		closeGuardConnection(conn)
		if ctx.Err() != nil {
			return
		}
		g.logger.Errorf("Lost the claim on the database; subscriptions stop until it is regained: %v", err)
		var lastErr string
		for {
			if conn, err = g.acquire(ctx); err == nil {
				break
			}
			if ctx.Err() != nil {
				return
			}
			if err.Error() != lastErr {
				g.logger.Warnf("Could not regain the claim on the database; retrying: %v", err)
				lastErr = err.Error()
			}
			if sleep(ctx, g.config.retryInterval) != nil {
				return
			}
		}
		g.setHeld()
		g.logger.Info("Regained the claim on the database")
	}
}

// watch returns when the connection holding the claim is no longer usable. The
// wait notices a closed connection at once; the ping finds a silent one.
func (g *topologyGuard) watch(ctx context.Context, conn *pgx.Conn) error {
	for {
		waitCtx, cancel := context.WithTimeout(ctx, g.config.pingInterval)
		_, err := conn.WaitForNotification(waitCtx)
		expired := waitCtx.Err() != nil
		cancel()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil && !expired {
			return err
		}
		pingCtx, cancel := context.WithTimeout(ctx, g.config.pingInterval)
		_, err = conn.Exec(pingCtx, "SELECT 1")
		cancel()
		if err != nil {
			return err
		}
	}
}

func (g *topologyGuard) acquire(ctx context.Context) (*pgx.Conn, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	connConfig, err := pgx.ParseConfig(g.config.connString)
	if err != nil {
		return nil, fmt.Errorf("parse topology guard connection: %w", err)
	}
	// Poolers may not support prepared statements.
	connConfig.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
	conn, err := pgx.ConnectConfig(ctx, connConfig)
	if err != nil {
		return nil, fmt.Errorf("connect topology guard: %w", err)
	}
	locked, err := g.lock(ctx, conn)
	if err != nil {
		closeGuardConnection(conn)
		return nil, fmt.Errorf("claim database: %w", err)
	}
	if !locked {
		closeGuardConnection(conn)
		return nil, errClaimedElsewhere
	}
	return conn, nil
}

func (g *topologyGuard) lock(ctx context.Context, conn *pgx.Conn) (bool, error) {
	if _, err := conn.Exec(ctx, "BEGIN ISOLATION LEVEL READ COMMITTED READ ONLY"); err != nil {
		return false, err
	}
	// The transaction stays open for the life of the server, so server-side
	// limits on idle or long transactions must not end it.
	if _, err := conn.Exec(ctx, `SELECT set_config(name, '0', true) FROM pg_settings
		WHERE name IN ('idle_in_transaction_session_timeout', 'transaction_timeout')`); err != nil {
		return false, err
	}
	statement := "SELECT pg_try_advisory_xact_lock($1)"
	if g.config.topology == Cluster {
		statement = "SELECT pg_try_advisory_xact_lock_shared($1)"
	}
	var locked bool
	err := conn.QueryRow(ctx, statement, g.config.key).Scan(&locked)
	return locked, err
}

func closeGuardConnection(conn *pgx.Conn) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	// End the transaction first so that a pooler can reuse the connection.
	if !conn.IsClosed() {
		_, _ = conn.Exec(ctx, "ROLLBACK")
	}
	_ = conn.Close(ctx)
}

// topologyLockKey identifies one Orisun installation, so that installations with
// different admin schemas can share a database.
func topologyLockKey(adminSchema, adminBoundary string) int64 {
	hash := fnv.New64a()
	_, _ = fmt.Fprintf(hash, "orisun::topology::%s.%s", adminSchema, adminBoundary)
	return int64(hash.Sum64())
}

func connectionString(postgresConfig config.PostgresDBConfig) string {
	return fmt.Sprintf(
		"host=%s port=%s user=%s password=%s dbname=%s sslmode=%s",
		postgresConfig.Host,
		postgresConfig.Port,
		postgresConfig.User,
		postgresConfig.Password,
		postgresConfig.Name,
		postgresConfig.SSLMode,
	)
}

func sleep(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
