package sqlite

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/OrisunLabs/Orisun/config"
	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/OrisunLabs/Orisun/rules"
	"github.com/OrisunLabs/Orisun/views"
	"zombiezen.com/go/sqlite"
	"zombiezen.com/go/sqlite/sqlitex"
)

// viewStorage keeps the views of each boundary in a file of its own, so that
// building them never waits for, or holds up, a save. The file is created with
// the first view, and can be deleted while the server is stopped.
type viewStorage struct {
	config   config.SqliteConfig
	registry *BoundaryRegistry
	now      func() time.Time

	mu     sync.Mutex
	closed bool
	pools  map[string]*BoundaryPools
}

func newViewStorage(sqliteCfg config.SqliteConfig, registry *BoundaryRegistry, now func() time.Time) *viewStorage {
	// The log can always replace what a power failure takes from this file. What
	// remains is consistent.
	sqliteCfg.Synchronous = "NORMAL"
	return &viewStorage{config: sqliteCfg, registry: registry, now: now, pools: make(map[string]*BoundaryPools)}
}

const viewSchemaVersion = 1

const viewDDL = `CREATE TABLE build (
 id INTEGER PRIMARY KEY AUTOINCREMENT,
 view TEXT NOT NULL,
 definition TEXT NOT NULL,
 defined_commit INTEGER NOT NULL,
 defined_prepare INTEGER NOT NULL,
 through_commit INTEGER NOT NULL,
 through_prepare INTEGER NOT NULL,
 through_date TEXT NOT NULL,
 serving INTEGER NOT NULL DEFAULT 0,
 failure TEXT NOT NULL DEFAULT ''
);
CREATE UNIQUE INDEX one_serving_build ON build (view) WHERE serving;`

const buildColumns = "id, view, definition, defined_commit, defined_prepare, through_commit, through_prepare, through_date, serving, failure"

// open returns nil if the boundary has no views and create is false.
func (s *viewStorage) open(ctx context.Context, boundary string, create bool) (*BoundaryPools, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, errors.New("view storage is closed")
	}
	if pools, ok := s.pools[boundary]; ok {
		return pools, nil
	}
	if _, ok := s.registry.eventPool(boundary); !ok {
		return nil, fmt.Errorf("unknown boundary %q", boundary)
	}
	poolCfg, err := normalizeSqlitePoolConfig(s.config)
	if err != nil {
		return nil, err
	}
	// The dot keeps this name apart from the files of other boundaries.
	path := filepath.Join(poolCfg.dir, boundary+".views.db")
	if !create {
		if poolCfg.inMemory {
			return nil, nil
		}
		if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
			return nil, nil
		} else if err != nil {
			return nil, err
		}
	}
	pools, err := openSQLitePools(ctx, poolCfg, path, boundary+" views", boundary, prepareViewSchema)
	if err != nil {
		return nil, err
	}
	s.pools[boundary] = pools
	return pools, nil
}

func (s *viewStorage) close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	closeAll(s.pools)
}

// prepareViewSchema starts over if another version of Orisun wrote the file.
func prepareViewSchema(conn *sqlite.Conn) (err error) {
	version, err := schemaVersion(conn)
	if err != nil || version == viewSchemaVersion {
		return err
	}
	end, err := sqlitex.ImmediateTransaction(conn)
	if err != nil {
		return err
	}
	defer end(&err)
	var tables []string
	err = sqlitex.ExecuteTransient(conn, "SELECT name FROM sqlite_schema WHERE type = 'table' AND name NOT LIKE 'sqlite_%'", &sqlitex.ExecOptions{
		ResultFunc: func(stmt *sqlite.Stmt) error {
			tables = append(tables, stmt.ColumnText(0))
			return nil
		},
	})
	if err != nil {
		return err
	}
	for _, table := range tables {
		if err := sqlitex.ExecuteTransient(conn, "DROP TABLE "+quoteIdent(table), nil); err != nil {
			return err
		}
	}
	for statement := range strings.SplitSeq(strings.TrimSuffix(viewDDL, ";"), ";") {
		if err := sqlitex.ExecuteTransient(conn, statement, nil); err != nil {
			return err
		}
	}
	return sqlitex.ExecuteTransient(conn, fmt.Sprintf("PRAGMA user_version = %d", viewSchemaVersion), nil)
}

// rowTable holds the rows of one build. Its indexes go with it.
func rowTable(build int64) string { return fmt.Sprintf("row_%d", build) }

func viewSQL(build int64) views.SQL {
	return views.SQL{
		Table: rowTable(build), Field: orderedField,
		Raw:      func(field string) string { return "coalesce(data -> " + jsonPathLiteral(field) + ", '')" },
		Argument: func(int) string { return "?" },
	}
}

// orderedField is the text that stands for a field, or ” without one. Queries
// and indexes must spell it in the same way.
func orderedField(field string) string {
	return "coalesce(json_extract(ord, " + jsonPathLiteral(field) + "), '')"
}

func scanBuild(stmt *sqlite.Stmt) views.Build {
	return views.Build{
		ID: stmt.ColumnInt64(0), View: stmt.ColumnText(1), Definition: stmt.ColumnText(2),
		Defined: orisun.Position{CommitPosition: stmt.ColumnInt64(3), PreparePosition: stmt.ColumnInt64(4)},
		Through: views.Mark{Position: orisun.Position{CommitPosition: stmt.ColumnInt64(5), PreparePosition: stmt.ColumnInt64(6)}, Date: stmt.ColumnText(7)},
		Serving: stmt.ColumnBool(8), Failure: stmt.ColumnText(9),
	}
}

func selectBuilds(conn *sqlite.Conn, condition string, args ...any) (builds []views.Build, err error) {
	err = sqlitex.Execute(conn, "SELECT "+buildColumns+" FROM build WHERE "+condition+" ORDER BY id", &sqlitex.ExecOptions{
		Args: args,
		ResultFunc: func(stmt *sqlite.Stmt) error {
			builds = append(builds, scanBuild(stmt))
			return nil
		},
	})
	return builds, err
}

func (s *viewStorage) Builds(ctx context.Context, boundary string) ([]views.Build, error) {
	pools, err := s.open(ctx, boundary, false)
	if err != nil || pools == nil {
		return nil, err
	}
	conn, err := pools.Read.Take(ctx)
	if err != nil {
		return nil, err
	}
	defer pools.Read.Put(conn)
	return selectBuilds(conn, "true")
}

// write runs change in one transaction.
func (s *viewStorage) write(ctx context.Context, boundary string, change func(*sqlite.Conn) error) (err error) {
	pools, err := s.open(ctx, boundary, true)
	if err != nil {
		return err
	}
	conn, err := pools.Write.Take(ctx)
	if err != nil {
		return err
	}
	defer pools.Write.Put(conn)
	end, err := sqlitex.ImmediateTransaction(conn)
	if err != nil {
		return err
	}
	defer end(&err)
	return change(conn)
}

func (s *viewStorage) Create(ctx context.Context, boundary string, build views.Build, indexes [][]string) (views.Build, error) {
	err := s.write(ctx, boundary, func(conn *sqlite.Conn) error {
		err := sqlitex.Execute(conn, `INSERT INTO build (view, definition, defined_commit, defined_prepare, through_commit, through_prepare, through_date)
			VALUES (?, ?, ?, ?, ?, ?, ?)`, &sqlitex.ExecOptions{Args: []any{
			build.View, build.Definition, build.Defined.CommitPosition, build.Defined.PreparePosition,
			build.Through.CommitPosition, build.Through.PreparePosition, build.Through.Date,
		}})
		if err != nil {
			return err
		}
		build.ID = conn.LastInsertRowID()
		table := rowTable(build.ID)
		if err := sqlitex.ExecuteTransient(conn, "CREATE TABLE "+table+" (key TEXT PRIMARY KEY NOT NULL, data TEXT NOT NULL, ord TEXT NOT NULL)", nil); err != nil {
			return err
		}
		for i, fields := range indexes {
			columns := make([]string, len(fields))
			for j, field := range fields {
				columns[j] = orderedField(field)
			}
			// The key makes every order complete.
			statement := fmt.Sprintf("CREATE INDEX %s_%d ON %s (%s, key)", table, i+1, table, strings.Join(columns, ", "))
			if err := sqlitex.ExecuteTransient(conn, statement, nil); err != nil {
				return err
			}
		}
		return nil
	})
	return build, err
}

func (s *viewStorage) Apply(ctx context.Context, boundary string, id int64, view *rules.View, events []rules.FoundEvent) error {
	return s.write(ctx, boundary, func(conn *sqlite.Conn) error {
		rows := &viewRows{conn: conn, sql: viewSQL(id)}
		for _, event := range events {
			if err := view.Apply(event, s.findBefore(ctx, boundary, event.Position), rows); err != nil {
				return err
			}
		}
		through := views.MarkOf(events[len(events)-1])
		return updateBuild(conn, "UPDATE build SET through_commit = ?, through_prepare = ?, through_date = ? WHERE id = ?",
			through.CommitPosition, through.PreparePosition, through.Date, id)
	})
}

func (s *viewStorage) Serve(ctx context.Context, boundary string, id int64) error {
	return s.write(ctx, boundary, func(conn *sqlite.Conn) error {
		others, err := selectBuilds(conn, "id <> ?1 AND view = (SELECT view FROM build WHERE id = ?1)", id)
		if err != nil {
			return err
		}
		for _, other := range others {
			if err := removeBuild(conn, other.ID); err != nil {
				return err
			}
		}
		return updateBuild(conn, "UPDATE build SET serving = 1 WHERE id = ?", id)
	})
}

func (s *viewStorage) Fail(ctx context.Context, boundary string, id int64, reason string) error {
	return s.write(ctx, boundary, func(conn *sqlite.Conn) error {
		return updateBuild(conn, "UPDATE build SET failure = ? WHERE id = ?", reason, id)
	})
}

func (s *viewStorage) Remove(ctx context.Context, boundary string, id int64) error {
	return s.write(ctx, boundary, func(conn *sqlite.Conn) error { return removeBuild(conn, id) })
}

func updateBuild(conn *sqlite.Conn, statement string, args ...any) error {
	err := sqlitex.Execute(conn, statement, &sqlitex.ExecOptions{Args: args})
	if err == nil && conn.Changes() != 1 {
		err = errors.New("the build of the view no longer exists")
	}
	return err
}

func removeBuild(conn *sqlite.Conn, id int64) error {
	if err := sqlitex.ExecuteTransient(conn, "DROP TABLE IF EXISTS "+rowTable(id), nil); err != nil {
		return err
	}
	return sqlitex.Execute(conn, "DELETE FROM build WHERE id = ?", &sqlitex.ExecOptions{Args: []any{id}})
}

// viewRows are the rows of one build inside a write transaction.
type viewRows struct {
	conn *sqlite.Conn
	sql  views.SQL
}

func (r *viewRows) read(statement string, args []any) (rows []rules.Row, err error) {
	err = sqlitex.Execute(r.conn, statement, &sqlitex.ExecOptions{
		Args: args,
		ResultFunc: func(stmt *sqlite.Stmt) error {
			rows = append(rows, rules.Row{Key: stmt.ColumnText(0), Data: stmt.ColumnText(1)})
			return nil
		},
	})
	return rows, err
}

func (r *viewRows) Get(key string) (*rules.Row, error) {
	rows, err := r.read("SELECT key, data FROM "+r.sql.Table+" WHERE key = ?", []any{key})
	if err != nil || len(rows) == 0 {
		return nil, err
	}
	return &rows[0], nil
}

func (r *viewRows) Match(fields map[string][]string) ([]rules.Row, error) {
	return r.read(r.sql.Match(fields))
}

func (r *viewRows) Put(row rules.Row) error {
	return sqlitex.Execute(r.conn, "INSERT INTO "+r.sql.Table+" (key, data, ord) VALUES (?, ?, ?) ON CONFLICT (key) DO UPDATE SET data = excluded.data, ord = excluded.ord",
		&sqlitex.ExecOptions{Args: []any{row.Key, row.Data, row.Order}})
}

func (r *viewRows) Delete(key string) error {
	return sqlitex.Execute(r.conn, "DELETE FROM "+r.sql.Table+" WHERE key = ?", &sqlitex.ExecOptions{Args: []any{key}})
}

func (s *viewStorage) Read(ctx context.Context, boundary string, plan views.Plan) (result *views.Result, err error) {
	pools, err := s.open(ctx, boundary, false)
	if err != nil || pools == nil {
		return nil, err
	}
	conn, err := pools.Read.Take(ctx)
	if err != nil {
		return nil, err
	}
	defer pools.Read.Put(conn)
	if err := sqlitex.ExecuteTransient(conn, "BEGIN DEFERRED", nil); err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, endReadTransaction(conn)) }()
	builds, err := selectBuilds(conn, "serving AND view = ?", plan.View)
	if err != nil || len(builds) == 0 {
		return nil, err
	}
	result = &views.Result{Build: builds[0], Totals: make([][]views.Group, len(plan.Totals))}
	queries := viewSQL(result.Build.ID)
	statement, args := queries.Page(plan)
	// Transient, as for events: filters give these statements endless variety.
	err = sqlitex.ExecuteTransient(conn, statement, &sqlitex.ExecOptions{
		Args: args,
		ResultFunc: func(stmt *sqlite.Stmt) error {
			row := views.StoredRow{Data: stmt.ColumnText(0), At: make([]string, len(plan.Order)+1)}
			for i := range row.At {
				row.At[i] = stmt.ColumnText(i + 1)
			}
			result.Rows = append(result.Rows, row)
			return nil
		},
	})
	if err != nil {
		return nil, err
	}
	for i, total := range plan.Totals {
		statement, args := queries.Total(plan.Where, total)
		err := sqlitex.ExecuteTransient(conn, statement, &sqlitex.ExecOptions{
			Args: args,
			ResultFunc: func(stmt *sqlite.Stmt) error {
				result.Totals[i] = append(result.Totals[i], views.Group{By: stmt.ColumnText(0), Value: stmt.ColumnText(1), Count: stmt.ColumnInt64(2)})
				return nil
			},
		})
		if err != nil {
			return nil, err
		}
	}
	return result, nil
}

func (s *viewStorage) Now(context.Context) (time.Time, error) { return s.now(), nil }

func (s *viewStorage) MissingIndexes(ctx context.Context, boundary string, needs []rules.IndexNeed) ([][]orisun.BoundaryIndexField, error) {
	pools, ok := s.registry.eventPool(boundary)
	if !ok {
		return nil, fmt.Errorf("unknown boundary %q", boundary)
	}
	conn, err := pools.Read.Take(ctx)
	if err != nil {
		return nil, err
	}
	defer pools.Read.Put(conn)
	return missingIndexes(conn, needs)
}

// findBefore needs no transaction: events before a position never change.
func (s *viewStorage) findBefore(ctx context.Context, boundary string, before orisun.Position) rules.Find {
	return func(criteria []orisun.ReadCriterion) (*rules.FoundEvent, error) {
		pools, ok := s.registry.eventPool(boundary)
		if !ok {
			return nil, fmt.Errorf("unknown boundary %q", boundary)
		}
		queries, err := latestCriteriaQueries(criteria)
		if err != nil {
			return nil, statuscode.Errorf(statuscode.InvalidArgument, "invalid criteria: %v", err)
		}
		for i := range queries {
			queries[i].where = fmt.Sprintf("(%s) AND global_id < %d", queries[i].where, before.PreparePosition)
		}
		conn, err := pools.Read.Take(ctx)
		if err != nil {
			return nil, err
		}
		defer pools.Read.Put(conn)
		return findLatest(conn, queries)
	}
}
