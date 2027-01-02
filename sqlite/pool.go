package sqlite

import (
	"context"
	"fmt"
	"net/url"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	config "github.com/OrisunLabs/Orisun/config"
	"github.com/OrisunLabs/Orisun/rules"
	"zombiezen.com/go/sqlite"
	"zombiezen.com/go/sqlite/sqlitex"
)

// BoundaryPools owns the connections backing one boundary database.
//
// Write pool is sized to 1: SQLite serializes writers anyway via its file lock, so a single
// in-flight writer queues callers in Go and avoids SQLITE_BUSY churn. Read pool is sized to
// runtime.NumCPU() — under WAL, readers run concurrently with the single writer.
// In memory mode, Read and Write share one single-connection pool: the connection
// owns the private database and serializes transactions without shared-cache locks.
type BoundaryPools struct {
	Boundary string
	Write    *sqlitex.Pool
	Read     *sqlitex.Pool

	// activeRules reflects the committed log, or is nil before the first flush.
	// Only the holder of the write connection may access it.
	activeRules *rules.Set
}

// OpenBoundaryPools opens write+read pools for one boundary at {dir}/{boundary}.db.
// Migrations are applied on the first connection drawn from the write pool.
func OpenBoundaryPools(ctx context.Context, dir, boundary string) (*BoundaryPools, error) {
	return OpenBoundaryPoolsWithConfig(ctx, config.SqliteConfig{Dir: dir}, boundary)
}

func OpenBoundaryPoolsWithConfig(ctx context.Context, sqliteCfg config.SqliteConfig, boundary string) (*BoundaryPools, error) {
	return openEventPools(ctx, sqliteCfg, boundary, time.Now)
}

// openEventPools dates the events that a new or upgraded log starts with by now.
func openEventPools(ctx context.Context, sqliteCfg config.SqliteConfig, boundary string, now func() time.Time) (*BoundaryPools, error) {
	poolCfg, err := normalizeSqlitePoolConfig(sqliteCfg)
	if err != nil {
		return nil, err
	}
	dbPath := filepath.Join(poolCfg.dir, boundary+".db")
	return openSQLitePools(ctx, poolCfg, dbPath, boundary, boundary, func(conn *sqlite.Conn) error {
		return applyMigrationsAt(conn, now)
	})
}

func metadataDBNameForBoundary(boundary string) string {
	return boundary + "_metadata"
}

func OpenMetadataPoolsWithConfig(ctx context.Context, sqliteCfg config.SqliteConfig, boundary string) (*BoundaryPools, error) {
	poolCfg, err := normalizeSqlitePoolConfig(sqliteCfg)
	if err != nil {
		return nil, err
	}
	dbName := metadataDBNameForBoundary(boundary)
	dbPath := filepath.Join(poolCfg.dir, dbName+".db")
	return openSQLitePools(ctx, poolCfg, dbPath, dbName, boundary, applyMetadataMigrations)
}

func openSQLitePools(
	ctx context.Context,
	poolCfg sqlitePoolConfig,
	dbPath string,
	name string,
	boundary string,
	apply func(*sqlite.Conn) error,
) (_ *BoundaryPools, err error) {
	uri := sqliteURI(dbPath, poolCfg)

	prepare := func(conn *sqlite.Conn) error {
		if err := registerTagComparison(conn); err != nil {
			return err
		}
		// Belt-and-braces: apply pragmas explicitly in case the URI hints are ignored.
		for _, p := range sqlitePragmas(poolCfg) {
			if err := sqlitex.ExecuteTransient(conn, p, nil); err != nil {
				return fmt.Errorf("apply pragma %q: %w", p, err)
			}
		}
		return nil
	}

	flags := sqlite.OpenReadWrite | sqlite.OpenCreate | sqlite.OpenURI
	if !poolCfg.inMemory {
		flags |= sqlite.OpenWAL
	}
	writePool, err := sqlitex.NewPool(uri, sqlitex.PoolOptions{
		Flags:       flags,
		PoolSize:    1,
		PrepareConn: prepare,
	})
	if err != nil {
		return nil, fmt.Errorf("open write pool for %s: %w", name, err)
	}

	pools := &BoundaryPools{Boundary: boundary, Write: writePool, Read: writePool}
	defer func() {
		if err != nil {
			_ = pools.Close()
		}
	}()
	if !poolCfg.inMemory {
		readPool, openErr := sqlitex.NewPool(uri, sqlitex.PoolOptions{
			Flags:       flags,
			PoolSize:    poolCfg.readPoolSize,
			PrepareConn: prepare,
		})
		if openErr != nil {
			return nil, fmt.Errorf("open read pool for %s: %w", name, openErr)
		}
		pools.Read = readPool
	}

	conn, err := writePool.Take(ctx)
	if err != nil {
		return nil, fmt.Errorf("take migration conn for %s: %w", name, err)
	}
	defer writePool.Put(conn)
	if err := apply(conn); err != nil {
		return nil, fmt.Errorf("migrate %s: %w", name, err)
	}
	return pools, nil
}

type sqlitePoolConfig struct {
	inMemory          bool
	dir               string
	synchronous       string
	busyTimeoutMs     int
	readPoolSize      int
	cacheSize         int
	mmapSize          int64
	walAutoCheckpoint int
	tempStore         string
}

func normalizeSqlitePoolConfig(sqliteCfg config.SqliteConfig) (sqlitePoolConfig, error) {
	cfg := sqlitePoolConfig{
		inMemory:      sqliteCfg.InMemory,
		dir:           sqliteCfg.Dir,
		synchronous:   strings.ToUpper(strings.TrimSpace(sqliteCfg.Synchronous)),
		busyTimeoutMs: sqliteCfg.BusyTimeoutMs,
		readPoolSize:  sqliteCfg.ReadPoolSize,
		cacheSize:     sqliteCfg.CacheSize,
		mmapSize:      sqliteCfg.MmapSize,
		tempStore:     strings.ToUpper(strings.TrimSpace(sqliteCfg.TempStore)),
	}
	// FULL by default: an event store's ack must survive power loss, matching
	// the PostgreSQL backend's per-commit fsync. Under WAL, NORMAL only syncs
	// at checkpoints, so acked commits could vanish on power/OS failure.
	// Group commit amortizes the per-commit fsync; NORMAL stays an explicit
	// opt-out via ORISUN_SQLITE_SYNCHRONOUS.
	if cfg.synchronous == "" {
		cfg.synchronous = "FULL"
	}
	if cfg.busyTimeoutMs == 0 {
		cfg.busyTimeoutMs = 5000
	}
	if cfg.readPoolSize <= 0 {
		cfg.readPoolSize = runtime.NumCPU()
	}
	if cfg.tempStore == "" {
		cfg.tempStore = "MEMORY"
	}
	cfg.walAutoCheckpoint = sqliteCfg.WalAutoCheckpoint

	switch cfg.synchronous {
	case "OFF", "NORMAL", "FULL", "EXTRA":
	default:
		return sqlitePoolConfig{}, fmt.Errorf("invalid sqlite synchronous %q", sqliteCfg.Synchronous)
	}
	if cfg.busyTimeoutMs < 0 {
		return sqlitePoolConfig{}, fmt.Errorf("sqlite busy timeout must be >= 0, got %d", sqliteCfg.BusyTimeoutMs)
	}
	if cfg.mmapSize < 0 {
		return sqlitePoolConfig{}, fmt.Errorf("sqlite mmap size must be >= 0, got %d", sqliteCfg.MmapSize)
	}
	if cfg.walAutoCheckpoint < 0 {
		return sqlitePoolConfig{}, fmt.Errorf("sqlite wal auto checkpoint must be >= 0, got %d", sqliteCfg.WalAutoCheckpoint)
	}
	switch cfg.tempStore {
	case "DEFAULT", "FILE", "MEMORY":
	default:
		return sqlitePoolConfig{}, fmt.Errorf("invalid sqlite temp store %q", sqliteCfg.TempStore)
	}

	return cfg, nil
}

func sqliteURI(dbPath string, cfg sqlitePoolConfig) string {
	if cfg.inMemory {
		return "file::memory:?cache=private"
	}
	params := url.Values{}
	params.Set("_journal_mode", "WAL")
	params.Set("_synchronous", cfg.synchronous)
	params.Set("_busy_timeout", strconv.Itoa(cfg.busyTimeoutMs))
	params.Set("_foreign_keys", "on")
	return "file:" + url.PathEscape(dbPath) + "?" + params.Encode()
}

func sqlitePragmas(cfg sqlitePoolConfig) []string {
	journalMode := "WAL"
	if cfg.inMemory {
		journalMode = "MEMORY"
		cfg.tempStore = "MEMORY"
	}
	pragmas := []string{
		"PRAGMA journal_mode = " + journalMode,
		"PRAGMA synchronous = " + cfg.synchronous,
		"PRAGMA foreign_keys = ON",
		"PRAGMA busy_timeout = " + strconv.Itoa(cfg.busyTimeoutMs),
		"PRAGMA temp_store = " + cfg.tempStore,
	}
	if cfg.cacheSize != 0 {
		pragmas = append(pragmas, "PRAGMA cache_size = "+strconv.Itoa(cfg.cacheSize))
	}
	if !cfg.inMemory && cfg.mmapSize > 0 {
		pragmas = append(pragmas, "PRAGMA mmap_size = "+strconv.FormatInt(cfg.mmapSize, 10))
	}
	if !cfg.inMemory && cfg.walAutoCheckpoint > 0 {
		pragmas = append(pragmas, "PRAGMA wal_autocheckpoint = "+strconv.Itoa(cfg.walAutoCheckpoint))
	}
	return pragmas
}

func (b *BoundaryPools) Close() error {
	var firstErr error
	if err := b.Write.Close(); err != nil {
		firstErr = err
	}
	if b.Read != b.Write {
		if err := b.Read.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
