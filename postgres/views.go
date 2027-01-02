package postgres

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	eventstore "github.com/OrisunLabs/Orisun/orisun"
	"github.com/OrisunLabs/Orisun/rules"
	"github.com/OrisunLabs/Orisun/views"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/lib/pq"
)

// viewStorage keeps the builds of views in the schema of their boundary. It
// writes through a pool that saves do not use.
type viewStorage struct {
	write, read *sql.DB
	registry    *BoundaryRegistry
	events      *PostgresGetEvents
	now         clock

	// ahead is how far the time of the database was ahead of this server, when
	// it was last compared.
	mu       sync.Mutex
	ahead    time.Duration
	compared time.Time
}

var _ views.Storage = (*viewStorage)(nil)

// Now estimates the time of the database, unless there is a clock. Events keep
// microseconds of it. The estimate
// is a little early, because the answer of the database takes time to arrive.
func (s *viewStorage) Now(ctx context.Context) (time.Time, error) {
	if s.now != nil {
		return s.now().Truncate(time.Microsecond), nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.compared.IsZero() || time.Since(s.compared) > time.Minute {
		var now time.Time
		if err := s.read.QueryRowContext(ctx, "SELECT clock_timestamp()").Scan(&now); err != nil {
			return now, err
		}
		s.compared = time.Now()
		s.ahead = now.Sub(s.compared)
	}
	return time.Now().Add(s.ahead).Truncate(time.Microsecond), nil
}

func (s *viewStorage) MissingIndexes(ctx context.Context, boundary string, needs []rules.IndexNeed) ([][]eventstore.BoundaryIndexField, error) {
	return s.events.missingIndexes(ctx, boundary, needs)
}

func (s *viewStorage) schema(boundary string) (string, error) {
	entry, ok := s.registry.lookup(boundary)
	if !ok {
		return "", fmt.Errorf("unknown boundary: %s", boundary)
	}
	return entry.mapping.Schema, nil
}

func buildTable(schema string) string { return pq.QuoteIdentifier(schema) + ".orisun_view_build" }

func viewSQL(schema string, build int64) views.SQL {
	return views.SQL{
		Table: fmt.Sprintf("%s.orisun_view_%d", pq.QuoteIdentifier(schema), build),
		Field: func(field string) string {
			return "(coalesce(ord ->> " + postgresQuoteLiteral(field) + ", '') COLLATE \"C\")"
		},
		Raw: func(field string) string {
			return "(coalesce((data -> " + postgresQuoteLiteral(field) + ")::TEXT, '') COLLATE \"C\")"
		},
		Argument: func(n int) string { return "$" + strconv.Itoa(n) },
	}
}

// once adds the arguments of a statement whose text rarely repeats, so that it does not push
// others out of the connection's cache of prepared statements.
func once(args ...any) []any { return append([]any{pgx.QueryExecModeExec}, args...) }

func selectBuilds(ctx context.Context, db querier, schema, condition string, args ...any) ([]views.Build, error) {
	rows, err := db.QueryContext(ctx, `SELECT id, view, definition, defined_commit, defined_prepare, through_commit, through_prepare, through_date, serving, failure
		FROM `+buildTable(schema)+" WHERE "+condition+" ORDER BY id", args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var builds []views.Build
	for rows.Next() {
		var b views.Build
		if err := rows.Scan(&b.ID, &b.View, &b.Definition, &b.Defined.CommitPosition, &b.Defined.PreparePosition,
			&b.Through.CommitPosition, &b.Through.PreparePosition, &b.Through.Date, &b.Serving, &b.Failure); err != nil {
			return nil, err
		}
		builds = append(builds, b)
	}
	return builds, rows.Err()
}

func (s *viewStorage) Builds(ctx context.Context, boundary string) ([]views.Build, error) {
	schema, err := s.schema(boundary)
	if err != nil {
		return nil, err
	}
	return selectBuilds(ctx, s.read, schema, "boundary = $1", boundary)
}

// change runs a transaction. PostgreSQL need not wait until it is on disk: the
// log can always replace what a power failure takes, and what remains is
// consistent.
func (s *viewStorage) change(ctx context.Context, boundary string, work func(tx *sql.Tx, schema string) error) error {
	schema, err := s.schema(boundary)
	if err != nil {
		return err
	}
	tx, err := s.write.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, "SET LOCAL synchronous_commit TO off"); err != nil {
		return err
	}
	if err := work(tx, schema); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *viewStorage) Create(ctx context.Context, boundary string, build views.Build, indexes [][]string) (views.Build, error) {
	err := s.change(ctx, boundary, func(tx *sql.Tx, schema string) error {
		err := tx.QueryRowContext(ctx, "INSERT INTO "+buildTable(schema)+`
			(boundary, view, definition, defined_commit, defined_prepare, through_commit, through_prepare, through_date)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8) RETURNING id`,
			boundary, build.View, build.Definition, build.Defined.CommitPosition, build.Defined.PreparePosition,
			build.Through.CommitPosition, build.Through.PreparePosition, build.Through.Date).Scan(&build.ID)
		if err != nil {
			return err
		}
		names := viewSQL(schema, build.ID)
		// JSON, unlike JSONB, keeps the spelling of numbers.
		statements := []string{"CREATE TABLE " + names.Table + ` (key TEXT COLLATE "C" PRIMARY KEY, data JSON NOT NULL, ord JSON NOT NULL)`}
		for i, fields := range indexes {
			columns := make([]string, len(fields))
			for j, field := range fields {
				columns[j] = names.Field(field)
			}
			// The key makes every order complete.
			statements = append(statements, fmt.Sprintf("CREATE INDEX orisun_view_%d_%d ON %s (%s, key)", build.ID, i+1, names.Table, strings.Join(columns, ", ")))
		}
		for _, statement := range statements {
			if _, err := tx.ExecContext(ctx, statement, once()...); err != nil {
				return err
			}
		}
		return nil
	})
	return build, err
}

func (s *viewStorage) Serve(ctx context.Context, boundary string, id int64) error {
	return s.change(ctx, boundary, func(tx *sql.Tx, schema string) error {
		others, err := selectBuilds(ctx, tx, schema, "boundary = $1 AND id <> $2 AND view = (SELECT view FROM "+buildTable(schema)+" WHERE id = $2)", boundary, id)
		if err != nil {
			return err
		}
		for _, other := range others {
			if err := removeBuild(ctx, tx, schema, other.ID); err != nil {
				return err
			}
		}
		// Plans are poor until PostgreSQL knows what a new table holds.
		if _, err := tx.ExecContext(ctx, "ANALYZE "+viewSQL(schema, id).Table, once()...); err != nil {
			return err
		}
		return updateBuild(ctx, tx, "UPDATE "+buildTable(schema)+" SET serving = TRUE WHERE id = $1", id)
	})
}

func (s *viewStorage) Fail(ctx context.Context, boundary string, id int64, reason string) error {
	return s.change(ctx, boundary, func(tx *sql.Tx, schema string) error {
		return updateBuild(ctx, tx, "UPDATE "+buildTable(schema)+" SET failure = $2 WHERE id = $1", id, reason)
	})
}

func (s *viewStorage) Remove(ctx context.Context, boundary string, id int64) error {
	return s.change(ctx, boundary, func(tx *sql.Tx, schema string) error { return removeBuild(ctx, tx, schema, id) })
}

var errBuildGone = errors.New("the build of the view no longer exists")

func updateBuild(ctx context.Context, tx *sql.Tx, statement string, args ...any) error {
	result, err := tx.ExecContext(ctx, statement, args...)
	if err != nil {
		return err
	}
	changed, err := result.RowsAffected()
	if err == nil && changed != 1 {
		err = errBuildGone
	}
	return err
}

// removeBuild locks the build before its rows, as Apply does.
func removeBuild(ctx context.Context, tx *sql.Tx, schema string, id int64) error {
	if _, err := tx.ExecContext(ctx, "DELETE FROM "+buildTable(schema)+" WHERE id = $1", id); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, "DROP TABLE IF EXISTS "+viewSQL(schema, id).Table, once()...)
	return err
}

// Apply reads what the events need in few statements, because each one is a trip
// to the database.
func (s *viewStorage) Apply(ctx context.Context, boundary string, id int64, view *rules.View, events []rules.FoundEvent) error {
	err := s.change(ctx, boundary, func(tx *sql.Tx, schema string) error {
		// A server that has lost its lease may still try. The lock keeps the other
		// one from applying the same events at the same time.
		var through int64
		err := tx.QueryRowContext(ctx, "SELECT through_prepare FROM "+buildTable(schema)+" WHERE id = $1 FOR UPDATE", id).Scan(&through)
		if errors.Is(err, sql.ErrNoRows) {
			return errBuildGone
		}
		if err != nil {
			return err
		}
		if events[0].Position.PreparePosition <= through {
			return errors.New("another server has already applied these events to the view")
		}
		batch := &viewBatch{
			ctx: ctx, tx: tx, events: postgresEventTable(schema, boundary), sql: viewSQL(schema, id),
			stored: make(map[string]*rules.Row), found: make(map[lookupBefore]*rules.FoundEvent),
		}
		if err := batch.prefetch(view, events); err != nil {
			return err
		}
		for _, event := range events {
			if err := view.Apply(event, batch.findBefore(event.Position.PreparePosition), batch); err != nil {
				return err
			}
		}
		if err := batch.flush(); err != nil {
			return err
		}
		mark := views.MarkOf(events[len(events)-1])
		return updateBuild(ctx, tx, "UPDATE "+buildTable(schema)+" SET through_commit = $2, through_prepare = $3, through_date = $4 WHERE id = $1",
			id, mark.CommitPosition, mark.PreparePosition, mark.Date)
	})
	if !rowRefused(err) {
		return err
	}
	if len(events) == 1 {
		return rules.CannotApply(events[0], err)
	}
	// Alone, each event shows whether it is the one that cannot be applied.
	for i := range events {
		if err := s.Apply(ctx, boundary, id, view, events[i:i+1]); err != nil {
			return err
		}
	}
	return nil
}

// rowRefused reports whether the database would refuse the same row again, such
// as one with a text that is too long for an index.
func rowRefused(err error) bool {
	var state interface{ SQLState() string }
	return errors.As(err, &state) && (strings.HasPrefix(state.SQLState(), "22") || strings.HasPrefix(state.SQLState(), "54"))
}

// viewBatch gives events the rows and the log as they apply, and keeps changed
// rows until they have to be in the database.
type viewBatch struct {
	ctx    context.Context
	tx     *sql.Tx
	events string
	sql    views.SQL

	stored  map[string]*rules.Row // what the database has, nil for no row
	changed map[string]*rules.Row // what it does not have yet, nil to delete
	found   map[lookupBefore]*rules.FoundEvent

	// wanted is set while prefetching. What is missing is noted there, and
	// answered as if it did not exist.
	wanted *wanted
}

type lookupBefore struct {
	criterion string
	before    int64
}

type wanted struct {
	rows    map[string]bool
	lookups map[lookupBefore]eventstore.ReadCriterion
}

// maxPrefetches bounds the attempts to learn what a batch needs. Each finds what
// depends on the one before, such as a lookup by a value of another.
const maxPrefetches = 8

// prefetch applies the events without effect, to learn what they need. Errors
// mean nothing yet: they can come from what is missing.
func (b *viewBatch) prefetch(view *rules.View, events []rules.FoundEvent) error {
	for range maxPrefetches {
		b.wanted = &wanted{rows: make(map[string]bool), lookups: make(map[lookupBefore]eventstore.ReadCriterion)}
		b.changed = make(map[string]*rules.Row)
		for _, event := range events {
			_ = view.Apply(event, b.findBefore(event.Position.PreparePosition), b)
		}
		need := b.wanted
		b.wanted, b.changed = nil, make(map[string]*rules.Row)
		if len(need.rows) == 0 && len(need.lookups) == 0 {
			break
		}
		if err := b.load(need.rows); err != nil {
			return err
		}
		if err := b.lookUp(need.lookups); err != nil {
			return err
		}
	}
	return nil
}

func (b *viewBatch) load(keys map[string]bool) error {
	if len(keys) == 0 {
		return nil
	}
	rows, err := b.read("SELECT key, data FROM "+b.sql.Table+" WHERE key = ANY($1::TEXT[])", pq.Array(slices.Collect(maps.Keys(keys))))
	if err != nil {
		return err
	}
	for key := range keys {
		b.stored[key] = nil
	}
	for i := range rows {
		b.stored[rows[i].Key] = &rows[i]
	}
	return nil
}

func (b *viewBatch) read(statement string, args ...any) ([]rules.Row, error) {
	rows, err := b.tx.QueryContext(b.ctx, statement, once(args...)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var read []rules.Row
	for rows.Next() {
		var row rules.Row
		if err := rows.Scan(&row.Key, &row.Data); err != nil {
			return nil, err
		}
		read = append(read, row)
	}
	return read, rows.Err()
}

func (b *viewBatch) lookUp(lookups map[lookupBefore]eventstore.ReadCriterion) error {
	if len(lookups) == 0 {
		return nil
	}
	keys := make([]lookupBefore, 0, len(lookups))
	fields := make([]map[string]any, 0, len(lookups))
	before := make([]int64, 0, len(lookups))
	for key, criterion := range lookups {
		keys = append(keys, key)
		fields = append(fields, eventstore.EncodeCriterion(criterion.Tags))
		before = append(before, key.before)
	}
	query, err := latestEventsSQL(b.events, fields, before)
	if err != nil {
		return err
	}
	rows, err := b.tx.QueryContext(b.ctx, *query, once()...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for _, key := range keys {
		b.found[key] = nil
	}
	for rows.Next() {
		var id int
		var found rules.FoundEvent
		if err := rows.Scan(&id, &found.Position.CommitPosition, &found.Position.PreparePosition, &found.EventType, &found.Data, &found.DateCreated); err != nil {
			return err
		}
		b.found[keys[id-1]] = &found
	}
	return rows.Err()
}

// findBefore needs no snapshot: events before a position never change.
func (b *viewBatch) findBefore(before int64) rules.Find {
	return func(criteria []eventstore.ReadCriterion) (*rules.FoundEvent, error) {
		missing := make(map[lookupBefore]eventstore.ReadCriterion)
		keys := make([]lookupBefore, len(criteria))
		for i, criterion := range criteria {
			keys[i] = lookupBefore{criterion: criterionKey(criterion), before: before}
			if _, known := b.found[keys[i]]; !known {
				missing[keys[i]] = criterion
			}
		}
		if b.wanted != nil {
			maps.Copy(b.wanted.lookups, missing)
		} else if err := b.lookUp(missing); err != nil {
			return nil, err
		}
		var latest *rules.FoundEvent
		for _, key := range keys {
			if found := b.found[key]; found != nil && (latest == nil || found.Position.PreparePosition > latest.Position.PreparePosition) {
				latest = found
			}
		}
		return latest, nil
	}
}

func (b *viewBatch) Get(key string) (*rules.Row, error) {
	if row, ok := b.changed[key]; ok {
		return row, nil
	}
	if _, known := b.stored[key]; !known {
		if b.wanted != nil {
			b.wanted.rows[key] = true
		} else if err := b.load(map[string]bool{key: true}); err != nil {
			return nil, err
		}
	}
	return b.stored[key], nil
}

func (b *viewBatch) Match(fields map[string][]string) ([]rules.Row, error) {
	if b.wanted != nil {
		return nil, nil
	}
	if err := b.flush(); err != nil {
		return nil, err
	}
	statement, args := b.sql.Match(fields)
	return b.read(statement, args...)
}

func (b *viewBatch) Put(row rules.Row) error {
	b.changed[row.Key] = &row
	return nil
}

func (b *viewBatch) Delete(key string) error {
	b.changed[key] = nil
	return nil
}

func (b *viewBatch) flush() error {
	var keys, data, order, deleted []string
	// One order of keys for all keeps the work of the index local.
	for _, key := range slices.Sorted(maps.Keys(b.changed)) {
		if row := b.changed[key]; row == nil {
			deleted = append(deleted, key)
		} else {
			keys, data, order = append(keys, key), append(data, row.Data), append(order, row.Order)
		}
	}
	if len(deleted) > 0 {
		if _, err := b.tx.ExecContext(b.ctx, "DELETE FROM "+b.sql.Table+" WHERE key = ANY($1::TEXT[])", once(pq.Array(deleted))...); err != nil {
			return err
		}
	}
	if len(keys) > 0 {
		_, err := b.tx.ExecContext(b.ctx, "INSERT INTO "+b.sql.Table+` (key, data, ord)
			SELECT key, data::JSON, ord::JSON FROM unnest($1::TEXT[], $2::TEXT[], $3::TEXT[]) AS changed(key, data, ord)
			ON CONFLICT (key) DO UPDATE SET data = excluded.data, ord = excluded.ord`, once(pq.Array(keys), pq.Array(data), pq.Array(order))...)
		if err != nil {
			return err
		}
	}
	maps.Copy(b.stored, b.changed)
	clear(b.changed)
	return nil
}

// undefinedTable is what a read gets if its build is removed while it begins.
const undefinedTable = "42P01"

func (s *viewStorage) Read(ctx context.Context, boundary string, plan views.Plan) (*views.Result, error) {
	schema, err := s.schema(boundary)
	if err != nil {
		return nil, err
	}
	for {
		builds, err := selectBuilds(ctx, s.read, schema, "serving AND boundary = $1 AND view = $2", boundary, plan.View)
		if err != nil || len(builds) == 0 {
			return nil, err
		}
		result, err := s.readBuild(ctx, schema, builds[0], plan)
		if err != nil || result != nil {
			return result, err
		}
	}
}

// readBuild sends everything in one trip to the database, and reads it from one
// snapshot. It returns nil if another build has taken over.
func (s *viewStorage) readBuild(ctx context.Context, schema string, build views.Build, plan views.Plan) (*views.Result, error) {
	conn, err := s.read.Conn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	result := &views.Result{Build: build, Totals: make([][]views.Group, len(plan.Totals))}
	queries := viewSQL(schema, build.ID)
	replaced := false

	batch := &pgx.Batch{}
	batch.Queue("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
	through := &result.Build.Through
	batch.Queue("SELECT through_commit, through_prepare, through_date, failure FROM "+buildTable(schema)+" WHERE id = $1 AND serving", build.ID).QueryRow(func(row pgx.Row) error {
		err := row.Scan(&through.CommitPosition, &through.PreparePosition, &through.Date, &result.Build.Failure)
		if errors.Is(err, pgx.ErrNoRows) {
			replaced, err = true, nil
		}
		return err
	})
	statement, args := queries.Page(plan)
	batch.Queue(statement, args...).Query(func(rows pgx.Rows) error {
		for rows.Next() {
			row := views.StoredRow{At: make([]string, len(plan.Order)+1)}
			into := []any{&row.Data}
			for i := range row.At {
				into = append(into, &row.At[i])
			}
			if err := rows.Scan(into...); err != nil {
				return err
			}
			result.Rows = append(result.Rows, row)
		}
		return rows.Err()
	})
	for i, total := range plan.Totals {
		statement, args := queries.Total(plan.Where, total)
		batch.Queue(statement, args...).Query(func(rows pgx.Rows) error {
			for rows.Next() {
				var group views.Group
				if err := rows.Scan(&group.By, &group.Value, &group.Count); err != nil {
					return err
				}
				result.Totals[i] = append(result.Totals[i], group)
			}
			return rows.Err()
		})
	}
	batch.Queue("COMMIT")

	var readErr error
	err = conn.Raw(func(driverConn any) error {
		readErr = driverConn.(*stdlib.Conn).Conn().SendBatch(ctx, batch).Close()
		if readErr != nil {
			return driver.ErrBadConn // its transaction may still be open
		}
		return nil
	})
	var state interface{ SQLState() string }
	if errors.As(readErr, &state) && state.SQLState() == undefinedTable {
		builds, err := selectBuilds(ctx, s.read, schema, "id = $1", build.ID)
		replaced = err == nil && len(builds) == 0
	}
	switch {
	case replaced:
		return nil, nil
	case readErr != nil:
		return nil, readErr
	}
	return result, err
}
