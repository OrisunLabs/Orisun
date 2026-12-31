package sqlite

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	common "github.com/OrisunLabs/Orisun/admin/slices/common"
	boundarymodel "github.com/OrisunLabs/Orisun/boundary"
	config "github.com/OrisunLabs/Orisun/config"
	"github.com/OrisunLabs/Orisun/internal/groupcommit"
	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/logging"
	eventstore "github.com/OrisunLabs/Orisun/orisun"
	"github.com/OrisunLabs/Orisun/rules"
	"github.com/goccy/go-json"
	"github.com/google/uuid"

	"zombiezen.com/go/sqlite"
	"zombiezen.com/go/sqlite/sqlitex"
)

// validateIdentifier mirrors postgres/migration.go:validateBoundaryName.
// Used for boundary names and admin index names.
func validateIdentifier(name string) error {
	if len(name) == 0 || len(name) > 63 {
		return fmt.Errorf("identifier must be 1-63 characters, got %d", len(name))
	}
	if !isAlpha(name[0]) && name[0] != '_' {
		return fmt.Errorf("identifier must start with a letter or underscore, got %q", name[0])
	}
	for i := 1; i < len(name); i++ {
		c := name[i]
		if !isAlpha(c) && !isDigit(c) && c != '_' {
			return fmt.Errorf("identifier may only contain letters, digits, underscores, invalid char %q at %d", c, i)
		}
	}
	return nil
}

func isAlpha(c byte) bool { return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') }
func isDigit(c byte) bool { return c >= '0' && c <= '9' }

// jsonPathLiteral escapes a JSON object key for use inside a SQLite json_extract
// path argument like `'$."key"'`. Both " (JSON path) and ' (SQL literal) are escaped.
func jsonPathLiteral(key string) string {
	k := strings.ReplaceAll(key, `"`, `""`)
	k = strings.ReplaceAll(k, `'`, `''`)
	return `'$."` + k + `"'`
}

// buildCriteriaSQL ports the PL/pgSQL criteria builder (db_scripts_1.sql:165-180) to SQLite.
// Each inner map ANDs key=value pairs; criteria OR across the outer slice.
// Empty input matches every event except system events.
//
// Values are inlined as escaped SQL literals (PG parity: format('%L') in PL/pgSQL),
// not bound parameters: SQLite's theorem prover only matches partial-index predicates
// against constant terms, so `expr = ?` would make every conditioned index unusable.
// Callers must execute the resulting SQL transiently — literal inlining gives the
// statements unbounded cardinality, which would bloat the per-conn prepared-stmt cache.
func buildCriteriaSQL(criteria []map[string]any) (string, error) {
	return renderCriteriaSQL(criteria, true)
}

// renderCriteriaSQL excludes system events only if hide is set. Callers that
// leave it unset must follow the protocol of CanHideSystemEventsLate.
func renderCriteriaSQL(criteria []map[string]any, hide bool) (string, error) {
	orParts := make([]string, 0, len(criteria))
	for _, c := range criteria {
		keys := make([]string, 0, len(c))
		for k := range c {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		andParts := make([]string, 0, len(keys))
		for _, k := range keys {
			predicate, err := renderCriterionPredicate(k, c[k])
			if err != nil {
				return "", err
			}
			andParts = append(andParts, predicate)
		}
		if len(andParts) > 0 {
			if hide && !eventstore.RequiresEventType(c) {
				andParts = append(andParts, visibleEventSQL)
			}
			orParts = append(orParts, "("+strings.Join(andParts, " AND ")+")")
		}
	}
	if len(orParts) == 0 {
		if !hide {
			return "1", nil
		}
		return visibleEventSQL, nil
	}
	return strings.Join(orParts, " OR "), nil
}

// visibleEventSQL excludes system events, which only a criterion that names their
// type may match.
var visibleEventSQL = "event_type NOT IN ('" + strings.Join(eventstore.SystemEventTypes(), "', '") + "')"

// renderCriterionPredicate owns content-query comparison for reads and CCC.
// Index metadata must never change which events a content query observes.
func renderCriterionPredicate(key string, value any) (string, error) {
	switch value.(type) {
	case []eventstore.TagPredicate, []any:
	default:
		// Scalar entries retain the existing equality representation.
		lit, err := sqlValueLiteral(value)
		if err != nil {
			return "", fmt.Errorf("criteria key %q: %w", key, err)
		}
		return sqliteJSONScalarTextExpr(key) + " = " + lit, nil
	}
	predicates, err := eventstore.DecodeTagPredicates(value)
	if err != nil {
		return "", err
	}
	parts := make([]string, 0, len(predicates))
	for _, predicate := range predicates {
		op, err := eventstore.TagSQLOperator(predicate.Operator)
		if err != nil {
			return "", err
		}
		lit, err := sqlValueLiteral(predicate.Value)
		if err != nil {
			return "", err
		}
		if op == "=" || op == "<>" {
			parts = append(parts, sqliteJSONScalarTextExpr(key)+" "+op+" "+lit)
		} else {
			parts = append(parts, sqliteRangePredicate(key, op, lit))
		}
	}
	return "(" + strings.Join(parts, " AND ") + ")", nil
}

// envelopeColumn is the physical source of one storage-owned criteria key.
// Numeric columns keep JSON number semantics: text equality and range comparison.
type envelopeColumn struct {
	expr    string
	numeric bool
}

// Reads, CCC, and index definitions all address the envelope through these
// keys. Physical columns are invisible to the query contract.
var envelopeColumns = map[string]envelopeColumn{
	"__eventType":       {expr: "event_type"},
	"__dateCreated":     {expr: "date_created"},
	"__writeId":         {expr: eventWriteIDExpr},
	"__commitPosition":  {expr: "transaction_id", numeric: true},
	"__preparePosition": {expr: "global_id", numeric: true},
}

// eventWriteIDExpr is NULL for events saved before write contexts were recorded.
const eventWriteIDExpr = "(transaction_id || ':' || write_id)"

// jsonFieldSource locates a key held in a JSON column. Metadata is one JSON
// value rather than a member of data, so its root stands in for the field.
func jsonFieldSource(key string) (document, path string) {
	if key == "__metadata" {
		return "metadata", "'$'"
	}
	return "data", jsonPathLiteral(key)
}

// sqliteFieldValueExpr renders a key's value with json_extract typing.
func sqliteFieldValueExpr(key string) string {
	if column, ok := envelopeColumns[key]; ok {
		return column.expr
	}
	document, path := jsonFieldSource(key)
	return fmt.Sprintf("json_extract(%s, %s)", document, path)
}

// sqliteJSONScalarTextExpr mirrors PG's `data->>'key'` text rendering: booleans
// become 'true'/'false', everything else is CAST to TEXT. JSON null falls into
// the ELSE branch where json_extract yields SQL NULL — so, like PG's ->>, a
// stored JSON null never matches any criteria value.
func sqliteJSONScalarTextExpr(key string) string {
	if column, ok := envelopeColumns[key]; ok {
		if column.numeric {
			return "CAST(" + column.expr + " AS TEXT)"
		}
		return column.expr
	}
	document, path := jsonFieldSource(key)
	return fmt.Sprintf(
		"CASE json_type(%s, %s) WHEN 'true' THEN 'true' WHEN 'false' THEN 'false' ELSE CAST(%s AS TEXT) END",
		document, path, sqliteFieldValueExpr(key),
	)
}

// sqliteRangePredicate compares strings bytewise and numbers by their exact
// JSON tokens. Any other JSON type, or a NULL column, matches nothing.
func sqliteRangePredicate(key, op, lit string) string {
	if column, ok := envelopeColumns[key]; ok {
		if column.numeric {
			return fmt.Sprintf("(orisun_compare_number(%s, %s) %s 0)", column.expr, lit, op)
		}
		return fmt.Sprintf("(%s COLLATE BINARY %s %s)", column.expr, op, lit)
	}
	document, path := jsonFieldSource(key)
	return fmt.Sprintf(
		"(CASE json_type(%[1]s, %[2]s) WHEN 'text' THEN (%[3]s COLLATE BINARY %[4]s %[5]s) WHEN 'integer' THEN (orisun_compare_number(%[1]s -> %[2]s, %[5]s) %[4]s 0) WHEN 'real' THEN (orisun_compare_number(%[1]s -> %[2]s, %[5]s) %[4]s 0) ELSE 0 END)",
		document, path, sqliteJSONScalarTextExpr(key), op, lit,
	)
}

// criterionFiniteFloat parses a criterion value as a finite float. Inf/NaN are
// rejected: ParseFloat accepts "inf"/"nan" but FormatFloat would render them as
// SQL-invalid tokens like "+Inf".
func criterionFiniteFloat(v any) (float64, bool) {
	var f float64
	switch n := v.(type) {
	case string:
		parsed, err := strconv.ParseFloat(strings.TrimSpace(n), 64)
		if err != nil {
			return 0, false
		}
		f = parsed
	case float64:
		f = n
	case float32:
		f = float64(n)
	case int:
		f = float64(n)
	case int32:
		f = float64(n)
	case int64:
		f = float64(n)
	default:
		return 0, false
	}
	if math.IsInf(f, 0) || math.IsNaN(f) {
		return 0, false
	}
	return f, true
}

// sqlValueLiteral renders a criterion value as an escaped SQL string literal.
// NUL bytes are rejected: SQLite's parser treats NUL as end-of-input, so an
// embedded NUL would truncate the statement instead of matching data.
func sqlValueLiteral(v any) (string, error) {
	var s string
	switch t := v.(type) {
	case string:
		s = t
	case []byte:
		s = string(t)
	default:
		s = fmt.Sprint(t)
	}
	if strings.ContainsRune(s, 0) {
		return "", errors.New("criteria value contains NUL byte")
	}
	return sqlEscapeLiteral(s), nil
}

func sqliteBooleanArg(v any) any {
	switch value := v.(type) {
	case bool:
		if value {
			return int64(1)
		}
		return int64(0)
	case string:
		switch strings.ToLower(strings.TrimSpace(value)) {
		case "true", "1":
			return int64(1)
		case "false", "0":
			return int64(0)
		}
	}
	return v
}

func criteriaAsList(query *eventstore.Query) []map[string]any {
	return eventstore.EncodeQueryCriteria(query)
}
func readCriteriaAsList(criteria []eventstore.ReadCriterion) []map[string]any {
	return eventstore.EncodeReadCriteria(criteria)
}

// ---------------------------------------------------------------------------
// SqliteSaveEvents
// ---------------------------------------------------------------------------

type SqliteSaveEvents struct {
	registry *BoundaryRegistry
	logger   logging.Logger
	notifier *eventstore.CommitNotifier

	gc *groupcommit.Coordinator[preparedSQLiteSave, sqliteSaveResult]

	// Flush accounting, exposed for tests and debug logging.
	gcMultiFlushes  atomic.Int64
	gcSingleFlushes atomic.Int64
	// gcTestFlushHook runs inside a flush's recover scope after the write
	// connection is taken, with the live batch size. Test-only; nil in production.
	gcTestFlushHook func(batchSize int)
}

// eventReadColumns is the projection scanReadEventRow decodes.
const eventReadColumns = "transaction_id, global_id, event_type, data, metadata, date_created, " + eventWriteIDExpr

// These translate a position (?1 commit, ?2 prepare) into a global_id bound that
// the table and every index can seek. A cursor is normally the position of a
// stored event, which is itself the bound. Otherwise, because transaction_id
// never decreases along global_id and is never below it, no event at or before
// commit T lies above global_id T, and the first event at or after T follows the
// last one below T. The row comparison keeps exact semantics for such positions.
const (
	fromPositionAscSQL = `global_id > COALESCE(
 (SELECT global_id - 1 FROM orisun_es_event WHERE global_id = ?2 AND transaction_id = ?1),
 (SELECT global_id FROM orisun_es_event WHERE global_id < ?1 AND transaction_id < ?1 ORDER BY global_id DESC LIMIT 1),
 -1) AND (transaction_id, global_id) >= (?1, ?2)`
	fromPositionDescSQL = `global_id <= COALESCE(
 (SELECT global_id FROM orisun_es_event WHERE global_id = ?2 AND transaction_id = ?1),
 ?1) AND (transaction_id, global_id) <= (?1, ?2)`
)

const insertEventSQL = "INSERT INTO orisun_es_event (global_id, transaction_id, write_id, event_type, date_created, metadata, data) VALUES (?, ?, ?, ?, ?, ?, ?)"

// NewSqliteSaveEvents constructs the saver with the package-default
// group-commit tuning. Use NewSqliteSaveEventsWithConfig to override.
func NewSqliteSaveEvents(pools map[string]*BoundaryPools, logger logging.Logger) *SqliteSaveEvents {
	// Zero config never fails normalization.
	s, _ := NewSqliteSaveEventsWithConfig(pools, logger, config.SqliteGroupCommitConfig{})
	return s
}

func NewSqliteSaveEventsWithConfig(
	pools map[string]*BoundaryPools,
	logger logging.Logger,
	gcCfg config.SqliteGroupCommitConfig,
) (*SqliteSaveEvents, error) {
	return newSqliteSaveEventsWithRegistry(NewBoundaryRegistry(pools, nil), logger, gcCfg)
}

func newSqliteSaveEventsWithRegistry(
	registry *BoundaryRegistry,
	logger logging.Logger,
	gcCfg config.SqliteGroupCommitConfig,
) (*SqliteSaveEvents, error) {
	gcCfg, err := normalizeGroupCommitConfig(gcCfg)
	if err != nil {
		return nil, err
	}
	s := &SqliteSaveEvents{registry: registry, logger: logger}
	s.initGroupCommit(gcCfg)
	return s, nil
}

// Shutdown must finish before the boundary pools are closed.
func (s *SqliteSaveEvents) close() { s.gc.Close() }

func (s *SqliteSaveEvents) SavePrepared(
	ctx context.Context,
	events eventstore.PreparedEventBatch,
	boundary string,
	consistency []eventstore.ConsistencyCheck,
) (transactionID string, globalID int64, err error) {
	if len(events) == 0 {
		return "", 0, statuscode.Errorf(statuscode.InvalidArgument, "events cannot be empty")
	}
	if _, ok := s.registry.eventPool(boundary); !ok {
		return "", 0, statuscode.Errorf(statuscode.InvalidArgument, "unknown boundary: %s", boundary)
	}
	return s.enqueue(ctx, boundary, events, consistency)
}

// saveEventsOnConn inserts at the flush-owned position after CCC validation on an open
// transaction (or savepoint). The caller owns transaction begin/commit/rollback.
func (s *SqliteSaveEvents) saveEventsOnConn(
	conn *sqlite.Conn,
	eventsToInsert []preparedEventRow,
	consistencyJSON string,
	firstID int64,
	active *rules.Set,
) (transactionID string, globalID int64, err error) {

	// Leave room for the next sequence value without overflowing int64.
	if len(eventsToInsert) == 0 || int64(len(eventsToInsert)) > math.MaxInt64-firstID {
		return "", 0, statuscode.Errorf(statuscode.Internal, "event position range exhausted or empty batch")
	}
	lastID := firstID + int64(len(eventsToInsert)) - 1

	if err = insertWriteContext(conn, lastID, consistencyJSON); err != nil {
		return "", 0, err
	}
	if err = insertEventBatch(conn, eventsToInsert, firstID, lastID, active); err != nil {
		if _, _, coded := statuscode.FromError(err); coded {
			return "", 0, err
		}
		return "", 0, statuscode.Errorf(statuscode.Internal, "insert events: %v", err)
	}

	return strconv.FormatInt(lastID, 10), lastID, nil
}

// insertEventBatch binds one cached statement per event. Callers hold an open
// transaction, so the full batch commits atomically. The write row precedes the
// events because write_id references it. Rules run before each insertion, so an
// event is judged against the earlier events of its own save.
func insertEventBatch(conn *sqlite.Conn, events []preparedEventRow, firstID, transactionID int64, active *rules.Set) error {
	stmt, err := conn.Prepare(insertEventSQL)
	if err != nil {
		return err
	}
	defer func() {
		_ = stmt.Reset()
		_ = stmt.ClearBindings()
	}()
	dateCreated := time.Now().UTC().Format(time.RFC3339Nano)
	for i := range events {
		event := &events[i]
		// Keep validation errors at the insertion boundary: CCC rejection must
		// retain precedence, and failed requests must not affect their neighbors.
		if event.err != nil {
			return event.err
		}
		if err := checkRules(conn, active, event); err != nil {
			return err
		}
		stmt.BindInt64(1, firstID+int64(i))
		stmt.BindInt64(2, transactionID)
		stmt.BindInt64(3, transactionID)
		stmt.BindText(4, event.eventType)
		stmt.BindText(5, dateCreated)
		stmt.BindText(6, event.metadata)
		stmt.BindText(7, event.data)
		if _, err := stmt.Step(); err != nil {
			return err
		}
		if err := stmt.Reset(); err != nil {
			return err
		}
	}
	return nil
}

// ---------------------------------------------------------------------------
// SqliteGetEvents
// ---------------------------------------------------------------------------

type SqliteGetEvents struct {
	pools    map[string]*BoundaryPools
	registry *BoundaryRegistry
	logger   logging.Logger
}

func NewSqliteGetEvents(pools map[string]*BoundaryPools, logger logging.Logger) *SqliteGetEvents {
	return newSqliteGetEventsWithRegistry(NewBoundaryRegistry(pools, nil), logger)
}

func newSqliteGetEventsWithRegistry(registry *BoundaryRegistry, logger logging.Logger) *SqliteGetEvents {
	return &SqliteGetEvents{pools: registry.pools, registry: registry, logger: logger}
}

func (s *SqliteGetEvents) GetBatch(ctx context.Context, req *eventstore.GetEventsRequest) (eventstore.ReadEventBatch, error) {
	if req == nil {
		return nil, statuscode.New(statuscode.InvalidArgument, "get events request is required")
	}
	if err := eventstore.ValidateQuery(req.Query); err != nil {
		return nil, err
	}
	pool, ok := s.registry.eventPool(req.Boundary)
	if !ok {
		return nil, statuscode.Errorf(statuscode.InvalidArgument, "unknown boundary: %s", req.Boundary)
	}

	conn, err := pool.Read.Take(ctx)
	if err != nil {
		return nil, statuscode.Errorf(statuscode.Internal, "take read conn: %v", err)
	}
	defer pool.Read.Put(conn)

	criteria := criteriaAsList(req.Query)
	if eventstore.CanHideSystemEventsLate(criteria) {
		batch, err := readEvents(conn, req, criteria, false)
		if err != nil || !slices.ContainsFunc(batch, isSystemEvent) {
			return batch, err
		}
	}
	return readEvents(conn, req, criteria, true)
}

func isSystemEvent(event eventstore.ReadEvent) bool {
	return eventstore.IsSystemEventType(event.EventType)
}

// readEvents runs one read statement. See renderCriteriaSQL for hide.
func readEvents(conn *sqlite.Conn, req *eventstore.GetEventsRequest, criteria []map[string]any, hide bool) (eventstore.ReadEventBatch, error) {
	var (
		whereParts []string
		args       []any
	)

	where, buildErr := renderCriteriaSQL(criteria, hide)
	if buildErr != nil {
		return nil, statuscode.Errorf(statuscode.InvalidArgument, "invalid criteria: %v", buildErr)
	}
	whereParts = append(whereParts, "("+where+")")

	dirSQL, positionSQL := "ASC", fromPositionAscSQL
	if req.Direction == eventstore.Direction_DESC {
		dirSQL, positionSQL = "DESC", fromPositionDescSQL
	}

	if req.FromPosition != nil {
		whereParts = append(whereParts, positionSQL)
		args = append(args, req.FromPosition.CommitPosition, req.FromPosition.PreparePosition)
	}

	whereSQL := strings.Join(whereParts, " AND ")

	count := req.Count
	if count == 0 {
		count = eventstore.DefaultReadBatchSize
	}
	if count > eventstore.MaxReadBatchSize {
		count = eventstore.MaxReadBatchSize
	}

	q := fmt.Sprintf(
		"SELECT "+eventReadColumns+" FROM orisun_es_event WHERE %s ORDER BY global_id %s LIMIT %d",
		whereSQL, dirSQL, count,
	)

	// Transient: criteria literals and LIMIT are inlined, so the SQL text has
	// unbounded cardinality and must not enter the per-conn prepared-stmt cache.
	batch := make(eventstore.ReadEventBatch, 0, count)
	if err := sqlitex.ExecuteTransient(conn, q, &sqlitex.ExecOptions{
		Args: args,
		ResultFunc: func(stmt *sqlite.Stmt) error {
			event, scanErr := scanReadEventRow(stmt)
			if scanErr != nil {
				return scanErr
			}
			batch = append(batch, event)
			return nil
		},
	}); err != nil {
		return nil, statuscode.Errorf(statuscode.Internal, "query events: %v", err)
	}

	return batch, nil
}

// GetLatestByCriteria returns the latest event per criterion plus the max
// observed position, all from ONE read snapshot: the per-criterion lookups run
// inside an explicit deferred read transaction, so under WAL every statement
// sees the same database state. Independent client reads cannot substitute —
// an event committing between them can hide below the observed max position.
func (s *SqliteGetEvents) GetLatestByCriteria(ctx context.Context, query eventstore.LatestByCriteriaQuery) (_ eventstore.LatestByCriteriaBatch, err error) {
	if err := eventstore.ValidateReadCriteria(query.Criteria); err != nil {
		return eventstore.LatestByCriteriaBatch{}, err
	}
	pool, ok := s.registry.eventPool(query.Boundary)
	if !ok {
		return eventstore.LatestByCriteriaBatch{}, statuscode.Errorf(statuscode.InvalidArgument, "unknown boundary: %s", query.Boundary)
	}
	if len(query.Criteria) == 0 {
		return eventstore.LatestByCriteriaBatch{}, statuscode.Errorf(statuscode.InvalidArgument, "at least one criterion is required")
	}

	conn, err := pool.Read.Take(ctx)
	if err != nil {
		return eventstore.LatestByCriteriaBatch{}, statuscode.Errorf(statuscode.Internal, "take read conn: %v", err)
	}
	defer pool.Read.Put(conn)

	if err := sqlitex.ExecuteTransient(conn, "BEGIN DEFERRED", nil); err != nil {
		return eventstore.LatestByCriteriaBatch{}, statuscode.Errorf(statuscode.Internal, "begin read tx: %v", err)
	}
	defer func() {
		if endErr := endReadTransaction(conn); endErr != nil && err == nil {
			err = statuscode.Errorf(statuscode.Internal, "end read tx: %v", endErr)
		}
	}()

	batch := eventstore.LatestByCriteriaBatch{
		Matches:                make([]eventstore.LatestCriterionMatch, len(query.Criteria)),
		ContextCommitPosition:  -1,
		ContextPreparePosition: -1,
	}
	found := false
	for i, criterion := range query.Criteria {
		anded := eventstore.EncodeCriterion(criterion.Tags)
		if len(anded) == 0 {
			return eventstore.LatestByCriteriaBatch{}, statuscode.Errorf(statuscode.InvalidArgument, "criterion has no tags")
		}
		match, err := latestMatch(conn, anded)
		if err != nil {
			return eventstore.LatestByCriteriaBatch{}, err
		}
		batch.Matches[i] = match
		event := match.Event
		if match.Found && (!found || event.CommitPosition > batch.ContextCommitPosition ||
			(event.CommitPosition == batch.ContextCommitPosition &&
				event.PreparePosition > batch.ContextPreparePosition)) {
			batch.ContextCommitPosition = event.CommitPosition
			batch.ContextPreparePosition = event.PreparePosition
			found = true
		}
	}
	return batch, nil
}

func latestMatch(conn *sqlite.Conn, criterion map[string]any) (eventstore.LatestCriterionMatch, error) {
	criteria := []map[string]any{criterion}
	read := func(hide bool) (match eventstore.LatestCriterionMatch, err error) {
		where, err := renderCriteriaSQL(criteria, hide)
		if err != nil {
			return match, statuscode.Errorf(statuscode.InvalidArgument, "invalid criteria: %v", err)
		}
		// Transient: criteria literals are inlined (see buildCriteriaSQL).
		err = sqlitex.ExecuteTransient(conn, "SELECT "+eventReadColumns+" FROM orisun_es_event WHERE "+where+
			" ORDER BY global_id DESC LIMIT 1", &sqlitex.ExecOptions{ResultFunc: func(stmt *sqlite.Stmt) (err error) {
			match.Event, err = scanReadEventRow(stmt)
			match.Found = err == nil
			return err
		}})
		if err != nil {
			return match, statuscode.Errorf(statuscode.Internal, "query latest by criteria: %v", err)
		}
		return match, nil
	}
	if eventstore.CanHideSystemEventsLate(criteria) {
		if match, err := read(false); err != nil || !isSystemEvent(match.Event) {
			return match, err
		}
	}
	return read(true)
}

// endReadTransaction closes the snapshot before conn returns to its pool. The
// caller's context interrupts every statement on conn once it is canceled, so
// the interrupt is removed first: a transaction left open would pin the old
// snapshot for, and reject BEGIN from, whichever request takes conn next.
// The pool installs the next caller's interrupt on Take.
func endReadTransaction(conn *sqlite.Conn) error {
	conn.SetInterrupt(nil)
	if conn.AutocommitEnabled() {
		return nil // SQLite already rolled back after an error.
	}
	return sqlitex.ExecuteTransient(conn, "ROLLBACK", nil)
}

// scanReadEventRow decodes one eventReadColumns row.
func scanReadEventRow(stmt *sqlite.Stmt) (eventstore.ReadEvent, error) {
	created, err := parseSQLiteEventTime(stmt.ColumnText(5))
	if err != nil {
		return eventstore.ReadEvent{}, err
	}
	return eventstore.ReadEvent{
		EventType:       stmt.ColumnText(2),
		Data:            stmt.ColumnText(3),
		Metadata:        stmt.ColumnText(4),
		CommitPosition:  stmt.ColumnInt64(0),
		PreparePosition: stmt.ColumnInt64(1),
		DateCreated:     created,
		WriteId:         stmt.ColumnText(6),
	}, nil
}

func parseSQLiteEventTime(created string) (time.Time, error) {
	t, parseErr := time.Parse(time.RFC3339Nano, created)
	if parseErr != nil {
		if t2, e2 := time.Parse("2006-01-02T15:04:05.000Z", created); e2 == nil {
			return t2, nil
		}
		return time.Time{}, fmt.Errorf("unparseable date_created %q: %w", created, parseErr)
	}
	return t, nil
}

// ---------------------------------------------------------------------------
// SqliteAdminDB
// ---------------------------------------------------------------------------

type SqliteAdminDB struct {
	pools         map[string]*BoundaryPools
	metadataPools map[string]*BoundaryPools
	registry      *BoundaryRegistry
	adminBoundary string
	logger        logging.Logger
}

func NewSqliteAdminDB(pools map[string]*BoundaryPools, adminBoundary string, logger logging.Logger) *SqliteAdminDB {
	registry := NewBoundaryRegistry(pools, nil)
	return &SqliteAdminDB{
		pools:         pools,
		registry:      registry,
		adminBoundary: adminBoundary,
		logger:        logger,
	}
}

func NewSqliteAdminDBWithMetadata(pools map[string]*BoundaryPools, metadataPools map[string]*BoundaryPools, adminBoundary string, logger logging.Logger) *SqliteAdminDB {
	return newSqliteAdminDBWithRegistry(NewBoundaryRegistry(pools, metadataPools), adminBoundary, logger)
}

func newSqliteAdminDBWithRegistry(registry *BoundaryRegistry, adminBoundary string, logger logging.Logger) *SqliteAdminDB {
	return &SqliteAdminDB{
		pools:         registry.pools,
		metadataPools: registry.metadataPools,
		registry:      registry,
		adminBoundary: adminBoundary,
		logger:        logger,
	}
}

func (a *SqliteAdminDB) adminPool() *BoundaryPools {
	if pool, ok := a.registry.metadataPool(a.adminBoundary); ok {
		return pool
	}
	pool, _ := a.registry.eventPool(a.adminBoundary)
	return pool
}

func (a *SqliteAdminDB) metadataPoolForBoundary(boundary string) *BoundaryPools {
	if pool, ok := a.registry.metadataPool(boundary); ok {
		return pool
	}
	pool, _ := a.registry.eventPool(boundary)
	return pool
}

func (a *SqliteAdminDB) poolForProjectorName(projectorName string) *BoundaryPools {
	const eventCountPrefix = "Event_Count_Projection__"
	if boundary, ok := strings.CutPrefix(projectorName, eventCountPrefix); ok {
		if pool := a.metadataPoolForBoundary(boundary); pool != nil {
			return pool
		}
	}
	return a.adminPool()
}

func (a *SqliteAdminDB) GetProjectorLastPosition(ctx context.Context, projectorName string) (*eventstore.Position, error) {
	pool := a.poolForProjectorName(projectorName)
	conn, err := pool.Read.Take(ctx)
	if err != nil {
		return nil, err
	}
	defer pool.Read.Put(conn)

	var commit, prepare int64
	found := false
	err = sqlitex.Execute(conn,
		"SELECT commit_position, prepare_position FROM projector_checkpoint WHERE name = ?",
		&sqlitex.ExecOptions{
			Args: []any{projectorName},
			ResultFunc: func(stmt *sqlite.Stmt) error {
				found = true
				commit = stmt.ColumnInt64(0)
				prepare = stmt.ColumnInt64(1)
				return nil
			},
		})
	if err != nil {
		return nil, err
	}
	if !found {
		pos := eventstore.NotExistsPosition()
		return &pos, nil
	}
	return &eventstore.Position{CommitPosition: commit, PreparePosition: prepare}, nil
}

func (a *SqliteAdminDB) GetEventsCount(ctx context.Context, boundary string) (int, error) {
	eventPool, ok := a.registry.eventPool(boundary)
	if !ok {
		return 0, fmt.Errorf("unknown boundary: %s", boundary)
	}
	cachePool := a.metadataPoolForBoundary(boundary)
	conn, err := cachePool.Read.Take(ctx)
	if err != nil {
		return 0, err
	}

	var count int64
	cacheHit := false
	err = sqlitex.Execute(conn, "SELECT event_count FROM events_count WHERE boundary = ?", &sqlitex.ExecOptions{
		Args: []any{boundary},
		ResultFunc: func(stmt *sqlite.Stmt) error {
			count = stmt.ColumnInt64(0)
			cacheHit = true
			return nil
		},
	})
	if err == nil && cacheHit {
		cachePool.Read.Put(conn)
		return int(count), nil
	}
	cachePool.Read.Put(conn)

	var total int64
	conn, err = eventPool.Read.Take(ctx)
	if err != nil {
		return 0, err
	}
	defer eventPool.Read.Put(conn)
	err = sqlitex.Execute(conn, "SELECT COUNT(*) FROM orisun_es_event WHERE "+visibleEventSQL, &sqlitex.ExecOptions{
		ResultFunc: func(stmt *sqlite.Stmt) error {
			total = stmt.ColumnInt64(0)
			return nil
		},
	})
	if err != nil {
		return 0, err
	}
	return int(total), nil
}

// AdvanceEventCount moves the count and its checkpoint in one transaction; both
// live in the boundary's metadata database. A missing count is seeded from the
// event log up to position, which already includes this event.
func (a *SqliteAdminDB) AdvanceEventCount(ctx context.Context, boundary, projectorName string, position *eventstore.Position) (count int, advanced bool, err error) {
	eventPool, ok := a.registry.eventPool(boundary)
	if !ok {
		return 0, false, fmt.Errorf("unknown boundary: %s", boundary)
	}
	id, err := uuid.NewV7()
	if err != nil {
		return 0, false, err
	}
	// The only write connection is held throughout, so nothing else can change
	// the count between the seed and the transaction.
	pool := a.metadataPoolForBoundary(boundary)
	conn, err := pool.Write.Take(ctx)
	if err != nil {
		return 0, false, err
	}
	defer pool.Write.Put(conn)

	stored, found, err := queryInt64(conn, "SELECT event_count FROM events_count WHERE boundary = ?", boundary)
	if err != nil {
		return 0, false, err
	}
	next := stored + 1
	if !found {
		if next, err = countEventsThrough(ctx, eventPool, position.PreparePosition); err != nil {
			return 0, false, err
		}
	}

	release := sqlitex.Save(conn)
	defer release(&err)
	if err = sqlitex.Execute(conn,
		`INSERT INTO projector_checkpoint (id, name, commit_position, prepare_position)
		 VALUES (?, ?, ?, ?)
		 ON CONFLICT(name) DO UPDATE SET commit_position = excluded.commit_position, prepare_position = excluded.prepare_position
		 WHERE excluded.prepare_position > projector_checkpoint.prepare_position`,
		&sqlitex.ExecOptions{Args: []any{id.String(), projectorName, position.CommitPosition, position.PreparePosition}}); err != nil {
		return 0, false, err
	}
	if conn.Changes() == 0 {
		return int(stored), false, nil
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	if err = sqlitex.Execute(conn,
		`INSERT INTO events_count (boundary, event_count, created_at, updated_at)
		 VALUES (?, ?, ?, ?)
		 ON CONFLICT(boundary) DO UPDATE SET event_count = excluded.event_count, updated_at = excluded.updated_at`,
		&sqlitex.ExecOptions{Args: []any{boundary, next, now, now}}); err != nil {
		return 0, false, err
	}
	return int(next), true, nil
}

func countEventsThrough(ctx context.Context, pool *BoundaryPools, globalID int64) (int64, error) {
	conn, err := pool.Read.Take(ctx)
	if err != nil {
		return 0, err
	}
	defer pool.Read.Put(conn)
	count, _, err := queryInt64(conn, "SELECT COUNT(*) FROM orisun_es_event WHERE global_id <= ? AND "+visibleEventSQL, globalID)
	return count, err
}

func queryInt64(conn *sqlite.Conn, query string, args ...any) (value int64, found bool, err error) {
	err = sqlitex.Execute(conn, query, &sqlitex.ExecOptions{
		Args: args,
		ResultFunc: func(stmt *sqlite.Stmt) error {
			value, found = stmt.ColumnInt64(0), true
			return nil
		},
	})
	return value, found, err
}

// buildSQLiteBoundaryIndexDDL renders the physical SQLite index. SQLite ends
// every entry with the rowid, which is global_id, so a TEXT equality lookup
// on the full criterion shape can read its latest event directly from the index,
// without sorting every historical match.
func buildSQLiteBoundaryIndexDDL(
	name string,
	fields []eventstore.BoundaryIndexField,
	conditions []eventstore.BoundaryIndexCondition,
	combinator string,
) (string, []eventstore.BoundaryIndexField, error) {
	if err := validateIdentifier(name); err != nil {
		return "", nil, fmt.Errorf("invalid index name %s: %w", name, err)
	}
	if len(fields) == 0 {
		return "", nil, fmt.Errorf("at least one field is required")
	}
	if combinator == "" {
		combinator = eventstore.IndexCombinatorAND
	}

	exprs := make([]string, 0, len(fields))
	normalizedFields := make([]eventstore.BoundaryIndexField, len(fields))
	for i, f := range fields {
		valueType := normalizeIndexValueType(f.ValueType)
		normalizedFields[i] = eventstore.BoundaryIndexField{
			JsonKey:   f.JsonKey,
			ValueType: valueType,
		}
		base := sqliteFieldValueExpr(f.JsonKey)
		switch valueType {
		case "numeric":
			exprs = append(exprs, "CAST("+base+" AS REAL)")
		case "boolean":
			exprs = append(exprs, "CAST("+base+" AS INTEGER)")
		case "timestamptz":
			exprs = append(exprs, base) // ISO8601 strings sort lexicographically
		default:
			exprs = append(exprs, sqliteJSONScalarTextExpr(f.JsonKey))
		}
	}

	var whereClause string
	if len(conditions) > 0 {
		validOps := map[string]bool{"=": true, ">": true, "<": true, ">=": true, "<=": true}
		validCombinators := map[string]bool{eventstore.IndexCombinatorAND: true, eventstore.IndexCombinatorOR: true}
		if !validCombinators[combinator] {
			return "", nil, fmt.Errorf("invalid combinator %q: must be AND or OR", combinator)
		}
		typeByKey := make(map[string]string, len(normalizedFields))
		for _, f := range normalizedFields {
			typeByKey[f.JsonKey] = f.ValueType
		}
		predicates := make([]string, len(conditions))
		for i, c := range conditions {
			if !validOps[c.Operator] {
				return "", nil, fmt.Errorf("invalid operator %q", c.Operator)
			}
			predicate, err := buildIndexConditionPredicate(c, typeByKey)
			if err != nil {
				return "", nil, err
			}
			predicates[i] = predicate
		}
		whereClause = " WHERE " + strings.Join(predicates, " "+combinator+" ")
	}

	ddl := fmt.Sprintf("CREATE INDEX IF NOT EXISTS %s ON orisun_es_event (%s)%s",
		quoteIdent(name+"_idx"), strings.Join(exprs, ", "), whereClause)
	return ddl, normalizedFields, nil
}

// CreateBoundaryIndex builds a partial expression index over event keys.
// Index name = "{name}_idx" inside the boundary's database.
func (a *SqliteAdminDB) CreateBoundaryIndex(
	ctx context.Context,
	boundary, name string,
	fields []eventstore.BoundaryIndexField,
	conditions []eventstore.BoundaryIndexCondition,
	combinator string,
) (err error) {
	pool, ok := a.registry.eventPool(boundary)
	if !ok {
		return fmt.Errorf("unknown boundary: %s", boundary)
	}
	ddl, normalizedFields, err := buildSQLiteBoundaryIndexDDL(
		name, fields, conditions, combinator,
	)
	if err != nil {
		return err
	}
	if combinator == "" {
		combinator = eventstore.IndexCombinatorAND
	}

	conn, err := pool.Write.Take(ctx)
	if err != nil {
		return err
	}
	defer pool.Write.Put(conn)

	endFn, err := sqlitex.ImmediateTransaction(conn)
	if err != nil {
		return err
	}
	defer endFn(&err)

	if err = verifyBoundaryIndexDefinition(conn, name, ddl); err != nil {
		return err
	}

	if err = sqlitex.Execute(conn, ddl, nil); err != nil {
		return err
	}

	fieldsJSON, err := json.Marshal(normalizedFields)
	if err != nil {
		return err
	}
	conditionsJSON, err := json.Marshal(conditions)
	if err != nil {
		return err
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	err = sqlitex.Execute(conn,
		`INSERT INTO orisun_boundary_index_metadata (name, fields, conditions, combinator, date_created, date_updated)
		 VALUES (?, ?, ?, ?, ?, ?)
		 ON CONFLICT(name) DO NOTHING`,
		&sqlitex.ExecOptions{
			Args: []any{name, string(fieldsJSON), string(conditionsJSON), combinator, now, now},
		})
	if err != nil {
		return err
	}
	return nil
}

func (a *SqliteAdminDB) DropBoundaryIndex(ctx context.Context, boundary, name string) (err error) {
	pool, ok := a.registry.eventPool(boundary)
	if !ok {
		return fmt.Errorf("unknown boundary: %s", boundary)
	}
	if err := validateIdentifier(name); err != nil {
		return fmt.Errorf("invalid index name %s: %w", name, err)
	}
	conn, err := pool.Write.Take(ctx)
	if err != nil {
		return err
	}
	defer pool.Write.Put(conn)

	endFn, err := sqlitex.ImmediateTransaction(conn)
	if err != nil {
		return err
	}
	defer endFn(&err)

	err = sqlitex.Execute(conn,
		fmt.Sprintf("DROP INDEX IF EXISTS %s", quoteIdent(name+"_idx")), nil)
	if err != nil {
		return err
	}
	err = sqlitex.Execute(conn,
		"DELETE FROM orisun_boundary_index_metadata WHERE name = ?",
		&sqlitex.ExecOptions{Args: []any{name}})
	if err != nil {
		return err
	}
	return nil
}

func (a *SqliteAdminDB) ListBoundaryIndexes(ctx context.Context, boundary string) ([]eventstore.BoundaryIndex, error) {
	pool, ok := a.registry.eventPool(boundary)
	if !ok {
		return nil, statuscode.Errorf(statuscode.InvalidArgument, "unknown boundary: %s", boundary)
	}
	conn, err := pool.Read.Take(ctx)
	if err != nil {
		return nil, err
	}
	defer pool.Read.Put(conn)

	indexes := make([]eventstore.BoundaryIndex, 0)
	err = sqlitex.Execute(conn,
		`SELECT name, fields, conditions, combinator
		 FROM orisun_boundary_index_metadata
		 ORDER BY name`,
		&sqlitex.ExecOptions{
			ResultFunc: func(stmt *sqlite.Stmt) error {
				index, err := sqliteBoundaryIndexFromRow(
					stmt.ColumnText(0),
					stmt.ColumnText(1),
					stmt.ColumnText(2),
					stmt.ColumnText(3),
				)
				if err != nil {
					return err
				}
				indexes = append(indexes, index)
				return nil
			},
		})
	if err != nil {
		return nil, err
	}
	return indexes, nil
}

func (a *SqliteAdminDB) GetBoundaryIndex(ctx context.Context, boundary, name string) (*eventstore.BoundaryIndex, error) {
	pool, ok := a.registry.eventPool(boundary)
	if !ok {
		return nil, statuscode.Errorf(statuscode.InvalidArgument, "unknown boundary: %s", boundary)
	}
	if err := validateIdentifier(name); err != nil {
		return nil, statuscode.Errorf(statuscode.InvalidArgument, "invalid index name %s: %v", name, err)
	}
	conn, err := pool.Read.Take(ctx)
	if err != nil {
		return nil, err
	}
	defer pool.Read.Put(conn)

	var result *eventstore.BoundaryIndex
	err = sqlitex.Execute(conn,
		`SELECT name, fields, conditions, combinator
		 FROM orisun_boundary_index_metadata
		 WHERE name = ?`,
		&sqlitex.ExecOptions{
			Args: []any{name},
			ResultFunc: func(stmt *sqlite.Stmt) error {
				index, err := sqliteBoundaryIndexFromRow(
					stmt.ColumnText(0),
					stmt.ColumnText(1),
					stmt.ColumnText(2),
					stmt.ColumnText(3),
				)
				if err != nil {
					return err
				}
				result = &index
				return nil
			},
		})
	if err != nil {
		return nil, err
	}
	if result == nil {
		return nil, statuscode.Errorf(statuscode.NotFound, "index %q does not exist in boundary %q", name, boundary)
	}
	return result, nil
}

func sqliteBoundaryIndexFromRow(name, fieldsJSON, conditionsJSON, combinator string) (eventstore.BoundaryIndex, error) {
	index := eventstore.BoundaryIndex{
		Name:       name,
		Combinator: combinator,
		State:      eventstore.BoundaryIndexStateReady,
	}
	if err := json.Unmarshal([]byte(fieldsJSON), &index.Fields); err != nil {
		return eventstore.BoundaryIndex{}, fmt.Errorf("decode index %s fields: %w", name, err)
	}
	if err := json.Unmarshal([]byte(conditionsJSON), &index.Conditions); err != nil {
		return eventstore.BoundaryIndex{}, fmt.Errorf("decode index %s conditions: %w", name, err)
	}
	return index, nil
}

// buildIndexConditionPredicate uses only this definition's field types. Other
// indexes cannot change a partial index's meaning or its physical predicate.
func buildIndexConditionPredicate(
	c eventstore.BoundaryIndexCondition,
	typeByKey map[string]string,
) (string, error) {
	valueType := typeByKey[c.Key]
	base := sqliteFieldValueExpr(c.Key)
	switch normalizeIndexValueType(valueType) {
	case "numeric":
		f, ok := criterionFiniteFloat(c.Value)
		if !ok {
			return "", fmt.Errorf("condition on numeric field %q requires a finite numeric value, got %q", c.Key, c.Value)
		}
		return fmt.Sprintf("CAST(%s AS REAL) %s %s",
			base, c.Operator, strconv.FormatFloat(f, 'g', -1, 64)), nil
	case "boolean":
		b, ok := sqliteBooleanArg(c.Value).(int64)
		if !ok {
			return "", fmt.Errorf("condition on boolean field %q requires true/false, got %q", c.Key, c.Value)
		}
		return fmt.Sprintf("CAST(%s AS INTEGER) %s %d", base, c.Operator, b), nil
	default: // "text", "timestamptz"
		lit, err := sqlValueLiteral(c.Value)
		if err != nil {
			return "", fmt.Errorf("condition on field %q: %w", c.Key, err)
		}
		return fmt.Sprintf("%s %s %s", sqliteJSONScalarTextExpr(c.Key), c.Operator, lit), nil
	}
}

func quoteIdent(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

func sqlEscapeLiteral(v string) string {
	return `'` + strings.ReplaceAll(v, `'`, `''`) + `'`
}

// ---------------------------------------------------------------------------
// InitializeSqliteDatabase
// ---------------------------------------------------------------------------

type DatabaseRuntime struct {
	SaveEvents        eventstore.EventsSaver
	GetEvents         eventstore.EventsRetriever
	LockProvider      eventstore.LockProvider
	AdminDB           common.DB
	SignalProvider    func(string) eventstore.EventSignal
	ProvisionBoundary func(context.Context, boundarymodel.Definition) error
	InstallBoundary   func(context.Context, boundarymodel.Definition) error
	DryRunRule        rules.DryRunner
	// Closed is closed once the runtime's context has ended and every file is
	// closed. Only then can another runtime open the same directory.
	Closed <-chan struct{}
}

func InitializeSqliteDatabaseRuntimeWithLockProvider(
	ctx context.Context,
	sqliteCfg config.SqliteConfig,
	adminCfg config.AdminConfig,
	lockProvider eventstore.LockProvider,
	logger logging.Logger,
) (_ *DatabaseRuntime, err error) {
	if !sqliteCfg.InMemory && sqliteCfg.Dir == "" {
		return nil, errors.New("sqlite dir is empty")
	}
	if lockProvider == nil {
		return nil, errors.New("sqlite lock provider is nil")
	}
	unlock := func() {}
	if !sqliteCfg.InMemory {
		if err := os.MkdirAll(sqliteCfg.Dir, 0o755); err != nil {
			return nil, fmt.Errorf("create sqlite dir: %w", err)
		}
		lock, err := lockDirectory(sqliteCfg.Dir)
		if err != nil {
			return nil, err
		}
		unlock = func() { _ = lock.Close() }
	}
	defer func() {
		if err != nil {
			unlock()
		}
	}()

	adminBoundary := adminCfg.Boundary
	if err := validateIdentifier(adminBoundary); err != nil {
		return nil, fmt.Errorf("invalid admin boundary %q: %w", adminBoundary, err)
	}
	bp, err := OpenBoundaryPoolsWithConfig(ctx, sqliteCfg, adminBoundary)
	if err != nil {
		return nil, err
	}
	pools := map[string]*BoundaryPools{adminBoundary: bp}

	mp, err := OpenMetadataPoolsWithConfig(ctx, sqliteCfg, adminBoundary)
	if err != nil {
		closeAll(pools)
		return nil, err
	}
	metadataPools := map[string]*BoundaryPools{adminBoundary: mp}
	registry := NewBoundaryRegistry(pools, metadataPools)
	notifier := eventstore.NewCommitNotifier(sqliteCfg.PublisherWakeDelay)
	saver, err := newSqliteSaveEventsWithRegistry(registry, logger, sqliteCfg.GroupCommit)
	if err != nil {
		closeAll(pools)
		closeAll(metadataPools)
		return nil, fmt.Errorf("init sqlite saver: %w", err)
	}
	saver.notifier = notifier
	getter := newSqliteGetEventsWithRegistry(registry, logger)
	admin := newSqliteAdminDBWithRegistry(registry, adminCfg.Boundary, logger)
	provisioner := NewSqliteBoundaryProvisioner(sqliteCfg, adminCfg, registry, saver)

	closed := make(chan struct{})
	go func() {
		defer close(closed)
		<-ctx.Done()
		// Stop the group-commit workers before the pools close so no flush
		// runs against a closed pool.
		saver.close()
		eventPools, metadataPools := registry.snapshots()
		closeAll(eventPools)
		closeAll(metadataPools)
		unlock()
	}()

	return &DatabaseRuntime{
		SaveEvents: saver, GetEvents: getter, LockProvider: lockProvider,
		AdminDB: admin, SignalProvider: notifier.Signal,
		ProvisionBoundary: provisioner.ProvisionBoundary,
		InstallBoundary:   provisioner.InstallBoundary,
		DryRunRule:        getter.DryRunRule,
		Closed:            closed,
	}, nil
}

func closeAll(pools map[string]*BoundaryPools) {
	for _, p := range pools {
		_ = p.Close()
	}
}
