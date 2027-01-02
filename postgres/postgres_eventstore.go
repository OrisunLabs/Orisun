package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/OrisunLabs/Orisun/internal/groupcommit"

	common "github.com/OrisunLabs/Orisun/admin/slices/common"
	boundarymodel "github.com/OrisunLabs/Orisun/boundary"
	config "github.com/OrisunLabs/Orisun/config"
	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/logging"
	eventstore "github.com/OrisunLabs/Orisun/orisun"
	"github.com/goccy/go-json"
	"github.com/google/uuid"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/lib/pq"
	"github.com/nats-io/nats.go/jetstream"
)

// insertEventRequestsSQL calls the boundary's own write function, installed by
// initialize_boundary_tables with its tables bound as constants.
func insertEventRequestsSQL(schema, boundary string) string {
	return "SELECT * FROM " + pq.QuoteIdentifier(schema) + "." + pq.QuoteIdentifier(boundary+"_orisun_write_events") +
		"($1::jsonb, $2::INT, $3::INT[], $4::INT[], $5::INT[], $6::BIGINT[], $7::BIGINT[], $8::text, $9::jsonb, $10::jsonb, $11::text)"
}

const selectMatchingEvents = `
SELECT * FROM %s.get_matching_events_v5($1::text, $2::text, $3::jsonb, $4::jsonb, $5, $6::INT)
`

const selectLatestByCriteria = `
SELECT * FROM %s.get_latest_by_criteria_v3($1::text, $2::text, $3::jsonb)
`

const invalidIndexCleanupTimeout = 30 * time.Second

type PostgresSaveEvents struct {
	db            *sql.DB
	logger        logging.Logger
	registry      *BoundaryRegistry
	gc            *groupcommit.Coordinator[preparedPostgresSave, postgresSaveResult]
	notifier      *eventstore.CommitNotifier
	testFlushHook func(int)
}

func NewPostgresSaveEvents(
	ctx context.Context,
	db *sql.DB,
	logger logging.Logger,
	boundarySchemaMappings map[string]config.BoundaryToPostgresSchemaMapping) *PostgresSaveEvents {
	return NewPostgresSaveEventsWithRegistry(ctx, db, logger, NewBoundaryRegistry(boundarySchemaMappings))
}

func NewPostgresSaveEventsWithRegistry(ctx context.Context, db *sql.DB, logger logging.Logger, registry *BoundaryRegistry) *PostgresSaveEvents {
	s, _ := newPostgresSaveEventsWithRegistry(ctx, db, logger, registry, config.PostgresGroupCommitConfig{})
	return s
}

func NewPostgresSaveEventsWithConfig(
	ctx context.Context,
	db *sql.DB,
	logger logging.Logger,
	boundarySchemaMappings map[string]config.BoundaryToPostgresSchemaMapping,
	gcCfg config.PostgresGroupCommitConfig,
) (*PostgresSaveEvents, error) {
	return newPostgresSaveEventsWithRegistry(ctx, db, logger, NewBoundaryRegistry(boundarySchemaMappings), gcCfg)
}

func newPostgresSaveEventsWithRegistry(
	ctx context.Context,
	db *sql.DB,
	logger logging.Logger,
	registry *BoundaryRegistry,
	gcCfg config.PostgresGroupCommitConfig,
) (*PostgresSaveEvents, error) {
	gcCfg, err := normalizePostgresGroupCommitConfig(gcCfg)
	if err != nil {
		return nil, err
	}
	s := &PostgresSaveEvents{
		db:       db,
		logger:   logger,
		registry: registry,
	}
	s.initGroupCommit(gcCfg)
	if ctx != nil && ctx.Done() != nil {
		go func() {
			<-ctx.Done()
			s.close()
		}()
	}
	return s, nil
}

func (s *PostgresSaveEvents) Schema(boundary string) (string, error) {
	entry, ok := s.registry.lookup(boundary)
	if !ok {
		return "", errors.New("No schema found for Boundary " + boundary)
	}
	return entry.mapping.Schema, nil
}

type PostgresGetEvents struct {
	db       *sql.DB
	logger   logging.Logger
	registry *BoundaryRegistry
}

func (s *PostgresGetEvents) Schema(boundary string) (string, error) {
	entry, ok := s.registry.lookup(boundary)
	if !ok {
		return "", errors.New("No schema found for Boundary " + boundary)
	}
	return entry.mapping.Schema, nil
}

func NewPostgresGetEvents(db *sql.DB, logger logging.Logger,
	boundarySchemaMappings map[string]config.BoundaryToPostgresSchemaMapping) *PostgresGetEvents {
	return NewPostgresGetEventsWithRegistry(db, logger, NewBoundaryRegistry(boundarySchemaMappings))
}

func NewPostgresGetEventsWithRegistry(db *sql.DB, logger logging.Logger, registry *BoundaryRegistry) *PostgresGetEvents {
	return &PostgresGetEvents{
		db:       db,
		logger:   logger,
		registry: registry,
	}
}

func (s *PostgresSaveEvents) SavePrepared(
	ctx context.Context,
	events eventstore.PreparedEventBatch,
	boundary string,
	consistency []eventstore.ConsistencyCheck,
) (transactionID string, globalID int64, err error) {
	if s.logger.IsDebugEnabled() {
		s.logger.Debugf("Postgres: Saving events from request: %v", events)
	}

	if len(events) == 0 {
		return "", 0, statuscode.Errorf(statuscode.InvalidArgument, "events cannot be empty")
	}

	if _, ok := s.registry.lookup(boundary); !ok {
		return "", 0, statuscode.Errorf(statuscode.InvalidArgument, "no schema found for boundary: %s", boundary)
	}
	return s.enqueue(ctx, boundary, events, consistency)
}

func (s *PostgresGetEvents) GetBatch(ctx context.Context, req *eventstore.GetEventsRequest) (eventstore.ReadEventBatch, error) {
	if req == nil {
		return nil, statuscode.New(statuscode.InvalidArgument, "get events request is required")
	}
	if err := eventstore.ValidateQuery(req.Query); err != nil {
		return nil, err
	}
	if s.logger.IsDebugEnabled() {
		s.logger.Debugf("Getting events from request: %v", req)
	}

	entry, ok := s.registry.lookup(req.Boundary)
	if !ok {
		return nil, statuscode.Errorf(statuscode.InvalidArgument, "no schema found for boundary: %s", req.Boundary)
	}
	schema := entry.mapping.Schema
	count := req.Count
	if count == 0 {
		count = eventstore.DefaultReadBatchSize
	} else if count > eventstore.MaxReadBatchSize {
		count = eventstore.MaxReadBatchSize
	}

	var fromPositionMarshaled *[]byte = nil

	if req.FromPosition != nil {
		fromPosition := map[string]int64{
			"transaction_id": req.FromPosition.CommitPosition,
			"global_id":      req.FromPosition.PreparePosition,
		}
		fromPositionJson, err := json.Marshal(fromPosition)
		if err != nil {
			return nil, statuscode.Errorf(statuscode.Internal, "failed to marshal from position: %v", err)
		}
		fromPositionMarshaled = &fromPositionJson
	}

	var paramsJSON *[]byte = nil
	if req.Query != nil && len(req.Query.Criteria) > 0 {
		criteriaList := getCriteriaAsList(req.Query)
		if len(criteriaList) > 0 {
			globalQuery := map[string]any{
				"criteria": criteriaList,
			}
			paramsBytes, err := json.Marshal(globalQuery)
			if err != nil {
				return nil, statuscode.Errorf(statuscode.Internal, "failed to marshal params: %v", err)
			}
			paramsJSON = &paramsBytes
		}
	}

	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, statuscode.Errorf(statuscode.Internal, "failed to begin transaction: %v", err)
	}
	defer tx.Rollback()

	rows, err := tx.Query(
		entry.selectEvents,
		req.Boundary,
		schema,
		paramsJSON,
		fromPositionMarshaled,
		req.Direction.String(),
		count,
	)
	if err != nil {
		return nil, statuscode.Errorf(statuscode.Internal, "failed to execute query: %v", err)
	}
	defer rows.Close()

	batch := make(eventstore.ReadEventBatch, 0, count)

	for rows.Next() {
		var event eventstore.ReadEvent
		if err := rows.Scan(
			&event.CommitPosition,
			&event.PreparePosition,
			&event.EventType,
			&event.Data,
			&event.Metadata,
			&event.DateCreated,
			&event.WriteId,
		); err != nil {
			return nil, statuscode.Errorf(statuscode.Internal, "failed to scan row: %v", err)
		}
		batch = append(batch, event)
	}

	// Check for errors from iterating over rows
	if err := rows.Err(); err != nil {
		return nil, statuscode.Errorf(statuscode.Internal, "error iterating rows: %v", err)
	}

	return batch, nil
}

// GetLatestByCriteria returns the latest event per criterion plus the latest
// position of the complete OR query. The per-criterion lookups run inside one
// SQL statement (get_latest_by_criteria_v3 builds a UNION ALL of LIMIT-1
// subqueries), so all returned carried state comes from one snapshot.
func (s *PostgresGetEvents) GetLatestByCriteria(ctx context.Context, query eventstore.LatestByCriteriaQuery) (eventstore.LatestByCriteriaBatch, error) {
	if err := eventstore.ValidateReadCriteria(query.Criteria); err != nil {
		return eventstore.LatestByCriteriaBatch{}, err
	}
	entry, ok := s.registry.lookup(query.Boundary)
	if !ok {
		return eventstore.LatestByCriteriaBatch{}, statuscode.Errorf(statuscode.InvalidArgument, "no schema found for boundary: %s", query.Boundary)
	}
	schema := entry.mapping.Schema
	if len(query.Criteria) == 0 {
		return eventstore.LatestByCriteriaBatch{}, statuscode.Errorf(statuscode.InvalidArgument, "at least one criterion is required")
	}

	criteriaList := getReadCriteriaAsList(query.Criteria)
	if len(criteriaList) != len(query.Criteria) {
		return eventstore.LatestByCriteriaBatch{}, statuscode.Errorf(statuscode.InvalidArgument, "every criterion needs at least one tag")
	}
	paramsBytes, err := json.Marshal(map[string]any{"criteria": criteriaList})
	if err != nil {
		return eventstore.LatestByCriteriaBatch{}, statuscode.Errorf(statuscode.Internal, "failed to marshal criteria: %v", err)
	}

	rows, err := s.db.QueryContext(ctx, entry.selectLatest, query.Boundary, schema, paramsBytes)
	if err != nil {
		return eventstore.LatestByCriteriaBatch{}, statuscode.Errorf(statuscode.Internal, "failed to execute query: %v", err)
	}
	defer rows.Close()

	batch := eventstore.LatestByCriteriaBatch{
		Matches:                make([]eventstore.LatestCriterionMatch, len(query.Criteria)),
		ContextCommitPosition:  -1,
		ContextPreparePosition: -1,
	}
	found := false
	for rows.Next() {
		var (
			idx   int
			event eventstore.ReadEvent
		)
		if err := rows.Scan(
			&idx,
			&event.CommitPosition,
			&event.PreparePosition,
			&event.EventType,
			&event.Data,
			&event.Metadata,
			&event.DateCreated,
			&event.WriteId,
		); err != nil {
			return eventstore.LatestByCriteriaBatch{}, statuscode.Errorf(statuscode.Internal, "failed to scan row: %v", err)
		}
		if idx < 0 || idx >= len(batch.Matches) {
			return eventstore.LatestByCriteriaBatch{}, statuscode.Errorf(statuscode.Internal, "latest criterion index out of range: %d", idx)
		}
		batch.Matches[idx] = eventstore.LatestCriterionMatch{Event: event, Found: true}
		if !found || event.CommitPosition > batch.ContextCommitPosition ||
			(event.CommitPosition == batch.ContextCommitPosition && event.PreparePosition > batch.ContextPreparePosition) {
			batch.ContextCommitPosition = event.CommitPosition
			batch.ContextPreparePosition = event.PreparePosition
			found = true
		}
	}
	if err := rows.Err(); err != nil {
		return eventstore.LatestByCriteriaBatch{}, statuscode.Errorf(statuscode.Internal, "error iterating rows: %v", err)
	}
	return batch, nil
}

func getReadCriteriaAsList(criteria []eventstore.ReadCriterion) []map[string]any {
	result := make([]map[string]any, 0, len(criteria))
	for _, criterion := range criteria {
		if len(criterion.Tags) > 0 {
			result = append(result, eventstore.EncodeCriterion(criterion.Tags))
		}
	}
	return result
}
func getCriteriaAsList(query *eventstore.Query) []map[string]any {
	return eventstore.EncodeQueryCriteria(query)
}

type PostgresAdminDB struct {
	db            *sql.DB
	logger        logging.Logger
	adminSchema   string
	adminBoundary string
	registry      *BoundaryRegistry

	// Pre-formatted admin queries (fixed schema/boundary)
	qGetProjectorPos     string
	qAdvanceProjectorPos string
}

func NewPostgresAdminDB(db *sql.DB, logger logging.Logger, schema string, boundary string, boundarySchemaMappings map[string]config.BoundaryToPostgresSchemaMapping) *PostgresAdminDB {
	return NewPostgresAdminDBWithRegistry(db, logger, schema, boundary, NewBoundaryRegistry(boundarySchemaMappings))
}

func NewPostgresAdminDBWithRegistry(db *sql.DB, logger logging.Logger, schema string, boundary string, registry *BoundaryRegistry) *PostgresAdminDB {
	return &PostgresAdminDB{
		db:            db,
		logger:        logger,
		adminSchema:   schema,
		adminBoundary: boundary,
		registry:      registry,

		qGetProjectorPos:     fmt.Sprintf("SELECT COALESCE(commit_position, 0), COALESCE(prepare_position, 0) FROM %s.%s_projector_checkpoint where name = $1", schema, boundary),
		qAdvanceProjectorPos: fmt.Sprintf("INSERT INTO %s.%s_projector_checkpoint AS checkpoint (id, name, commit_position, prepare_position) VALUES ($1, $2, $3, $4) ON CONFLICT (name) DO UPDATE SET commit_position = $3, prepare_position = $4 WHERE checkpoint.prepare_position < $4 RETURNING 1", schema, boundary),
	}
}

func (s *PostgresAdminDB) GetProjectorLastPosition(ctx context.Context, projectorName string) (*eventstore.Position, error) {
	var commitPos, preparePos int64
	err := s.db.QueryRowContext(
		ctx,
		s.qGetProjectorPos,
		projectorName,
	).Scan(&commitPos, &preparePos)
	if err == sql.ErrNoRows {
		pos := eventstore.NotExistsPosition()
		return &pos, nil
	}
	if err != nil {
		return nil, err
	}

	return &eventstore.Position{
		CommitPosition:  commitPos,
		PreparePosition: preparePos,
	}, nil
}

func (s *PostgresAdminDB) GetEventsCount(ctx context.Context, boundary string) (int, error) {
	entry, ok := s.registry.lookup(boundary)
	if !ok {
		return 0, fmt.Errorf("no schema mapping found for boundary: %s", boundary)
	}

	var count int
	err := s.db.QueryRowContext(ctx, entry.getEventCount).Scan(&count)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return count, err
}

const eventCountId = "0195c053-57e7-7a6d-8e17-a2a695f67d2f"

// AdvanceEventCount moves the count and its checkpoint in one statement. The
// projector starts from the first event, so a missing count means none yet.
func (s *PostgresAdminDB) AdvanceEventCount(ctx context.Context, boundary, projectorName string, position *eventstore.Position) (int, bool, error) {
	entry, ok := s.registry.lookup(boundary)
	if !ok {
		return 0, false, fmt.Errorf("no schema mapping found for boundary: %s", boundary)
	}
	id, err := uuid.NewV7()
	if err != nil {
		return 0, false, err
	}
	var count int
	err = s.db.QueryRowContext(ctx, s.advanceEventCountSQL(entry),
		id.String(), projectorName, position.CommitPosition, position.PreparePosition, eventCountId,
	).Scan(&count)
	if errors.Is(err, sql.ErrNoRows) {
		count, err = s.GetEventsCount(ctx, boundary)
		return count, false, err
	}
	return count, err == nil, err
}

func (s *PostgresAdminDB) advanceEventCountSQL(entry postgresBoundary) string {
	return "WITH advanced AS (" + s.qAdvanceProjectorPos + ") " + entry.incrementEventCount
}

func (db *PostgresAdminDB) CreateBoundaryIndex(
	ctx context.Context,
	boundary, name string,
	fields []eventstore.BoundaryIndexField,
	conditions []eventstore.BoundaryIndexCondition,
	combinator string,
) error {
	entry, ok := db.registry.lookup(boundary)
	if !ok {
		return fmt.Errorf("unknown boundary: %s", boundary)
	}
	schema := entry.mapping.Schema

	if err := validateBoundaryName(name); err != nil {
		return fmt.Errorf("invalid index name %s: %w", name, err)
	}
	if combinator == "" {
		combinator = eventstore.IndexCombinatorAND
	}
	expressions, whereClause, err := boundaryIndexExpressions(fields, conditions, combinator)
	if err != nil {
		return err
	}

	if len(boundary+"_"+name+"_idx") > 63 {
		return statuscode.Errorf(statuscode.InvalidArgument, "physical index name exceeds PostgreSQL's 63-byte limit")
	}
	indexName := pq.QuoteIdentifier(boundary + "_" + name + "_idx")
	physicalIndexName := boundary + "_" + name + "_idx"
	tableName := pq.QuoteIdentifier(boundary + "_orisun_es_event")
	schemaName := pq.QuoteIdentifier(schema)
	metadataTable := pq.QuoteIdentifier(boundary + "_orisun_boundary_index_metadata")

	fieldsJSON, err := json.Marshal(fields)
	if err != nil {
		return fmt.Errorf("encode index fields: %w", err)
	}
	conditionsJSON, err := json.Marshal(conditions)
	if err != nil {
		return fmt.Errorf("encode index conditions: %w", err)
	}
	// Check logical ownership first, including types whose physical DDL may fail.
	if _, err := db.checkBoundaryIndexMetadata(ctx, boundary, name, expressions, whereClause); err != nil {
		return err
	}
	// Validate physical ownership before adopting an existing index into metadata.
	if _, err := db.verifyBoundaryIndexDefinition(ctx, schema, boundary, name, expressions, whereClause); err != nil {
		return err
	}
	reserved, err := db.reserveBoundaryIndex(ctx, schema, boundary, name, fieldsJSON, conditionsJSON, combinator, expressions, whereClause)
	if err != nil {
		return err
	}
	// Keep the original stored spelling of equivalent definitions, and use it
	// as a compare-and-set guard against a concurrent drop and replacement.
	fieldsJSON, err = json.Marshal(reserved.Fields)
	if err != nil {
		return err
	}
	conditionsJSON, err = json.Marshal(reserved.Conditions)
	if err != nil {
		return err
	}
	setState := func(state string) error {
		result, err := db.db.ExecContext(ctx, fmt.Sprintf(
			"UPDATE %s.%s SET state = $2, date_updated = NOW() WHERE name = $1 AND fields = $3::jsonb AND conditions = $4::jsonb AND combinator = $5",
			schemaName, metadataTable), name, state, string(fieldsJSON), string(conditionsJSON), reserved.Combinator)
		if err != nil {
			return err
		}
		count, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if count != 1 {
			return statuscode.Errorf(statuscode.FailedPrecondition, "index %q changed during creation", name)
		}
		return nil
	}
	if err := setState(eventstore.BoundaryIndexStateBuilding); err != nil {
		return err
	}

	if dropped, err := db.dropInvalidBoundaryIndex(ctx, schema, physicalIndexName); err != nil {
		return fmt.Errorf("remove invalid index before creation: %w", err)
	} else if dropped {
		db.logger.Warnf("Dropped invalid PostgreSQL index %s.%s before retry", schema, physicalIndexName)
	}

	ddl := fmt.Sprintf(
		"CREATE INDEX CONCURRENTLY IF NOT EXISTS %s ON %s.%s USING btree (%s)%s",
		indexName,
		schemaName,
		tableName,
		expressions,
		whereClause,
	)

	if _, err := db.db.ExecContext(ctx, ddl); err != nil {
		cleanupErr := db.cleanupInvalidBoundaryIndex(ctx, schema, physicalIndexName)
		if cleanupErr != nil {
			return errors.Join(
				fmt.Errorf("create index concurrently: %w", err),
				fmt.Errorf("clean up invalid index: %w", cleanupErr),
			)
		}
		return fmt.Errorf("create index concurrently: %w", err)
	}
	exists, valid, err := db.postgresIndexValidity(ctx, schema, physicalIndexName)
	if err != nil {
		return fmt.Errorf("verify created index: %w", err)
	}
	if !exists || !valid {
		cleanupErr := db.cleanupInvalidBoundaryIndex(ctx, schema, physicalIndexName)
		verificationErr := fmt.Errorf(
			"created index %s.%s is not valid",
			schema,
			physicalIndexName,
		)
		if cleanupErr != nil {
			return errors.Join(
				verificationErr,
				fmt.Errorf("clean up invalid index: %w", cleanupErr),
			)
		}
		return verificationErr
	}
	physicalExists, err := db.verifyBoundaryIndexDefinition(ctx, schema, boundary, name, expressions, whereClause)
	if err != nil {
		return err
	}
	if !physicalExists {
		return fmt.Errorf("index %q disappeared before it could be marked ready", name)
	}

	if err := setState(eventstore.BoundaryIndexStateReady); err != nil {
		return fmt.Errorf("mark index metadata ready: %w", err)
	}
	return nil
}

func (db *PostgresAdminDB) postgresIndexValidity(
	ctx context.Context,
	schema, indexName string,
) (exists, valid bool, err error) {
	const query = `
SELECT i.indisvalid
FROM pg_catalog.pg_index AS i
JOIN pg_catalog.pg_class AS c ON c.oid = i.indexrelid
JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
WHERE n.nspname = $1
  AND c.relname = LEFT($2, 63)
`
	if err := db.db.QueryRowContext(ctx, query, schema, indexName).Scan(&valid); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return false, false, nil
		}
		return false, false, err
	}
	return true, valid, nil
}

func (db *PostgresAdminDB) dropInvalidBoundaryIndex(
	ctx context.Context,
	schema, indexName string,
) (bool, error) {
	exists, valid, err := db.postgresIndexValidity(ctx, schema, indexName)
	if err != nil || !exists || valid {
		return false, err
	}
	ddl := fmt.Sprintf(
		"DROP INDEX CONCURRENTLY IF EXISTS %s.%s",
		pq.QuoteIdentifier(schema),
		pq.QuoteIdentifier(indexName),
	)
	if _, err := db.db.ExecContext(ctx, ddl); err != nil {
		return false, err
	}
	return true, nil
}

func (db *PostgresAdminDB) cleanupInvalidBoundaryIndex(
	parent context.Context,
	schema, indexName string,
) error {
	cleanupCtx, cancel := context.WithTimeout(
		context.WithoutCancel(parent),
		invalidIndexCleanupTimeout,
	)
	defer cancel()
	dropped, err := db.dropInvalidBoundaryIndex(cleanupCtx, schema, indexName)
	if dropped {
		db.logger.Warnf("Dropped invalid PostgreSQL index %s.%s after failed creation", schema, indexName)
	}
	return err
}

func (db *PostgresAdminDB) DropBoundaryIndex(
	ctx context.Context,
	boundary, name string,
) error {
	entry, ok := db.registry.lookup(boundary)
	if !ok {
		return fmt.Errorf("unknown boundary: %s", boundary)
	}
	schema := entry.mapping.Schema

	if err := validateBoundaryName(name); err != nil {
		return fmt.Errorf("invalid index name %s: %w", name, err)
	}

	indexName := pq.QuoteIdentifier(boundary + "_" + name + "_idx")
	schemaName := pq.QuoteIdentifier(schema)
	metadataTable := pq.QuoteIdentifier(boundary + "_orisun_boundary_index_metadata")

	ddl := fmt.Sprintf("DROP INDEX CONCURRENTLY IF EXISTS %s.%s", schemaName, indexName)
	if _, err := db.db.ExecContext(ctx, ddl); err != nil {
		return err
	}
	deleteMetadata := fmt.Sprintf("DELETE FROM %s.%s WHERE name = $1", schemaName, metadataTable)
	_, err := db.db.ExecContext(ctx, deleteMetadata, name)
	return err
}

func (db *PostgresAdminDB) ListBoundaryIndexes(ctx context.Context, boundary string) ([]eventstore.BoundaryIndex, error) {
	entry, ok := db.registry.lookup(boundary)
	if !ok {
		return nil, statuscode.Errorf(statuscode.InvalidArgument, "unknown boundary: %s", boundary)
	}
	table := pq.QuoteIdentifier(boundary + "_orisun_boundary_index_metadata")
	query := fmt.Sprintf(
		"SELECT name, fields, conditions, combinator, state FROM %s.%s ORDER BY name",
		pq.QuoteIdentifier(entry.mapping.Schema),
		table,
	)
	rows, err := db.db.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	indexes := make([]eventstore.BoundaryIndex, 0)
	for rows.Next() {
		index, err := scanPostgresBoundaryIndex(rows)
		if err != nil {
			return nil, err
		}
		indexes = append(indexes, index)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return indexes, nil
}

func (db *PostgresAdminDB) GetBoundaryIndex(ctx context.Context, boundary, name string) (*eventstore.BoundaryIndex, error) {
	entry, ok := db.registry.lookup(boundary)
	if !ok {
		return nil, statuscode.Errorf(statuscode.InvalidArgument, "unknown boundary: %s", boundary)
	}
	if err := validateBoundaryName(name); err != nil {
		return nil, statuscode.Errorf(statuscode.InvalidArgument, "invalid index name %s: %v", name, err)
	}
	query := fmt.Sprintf(
		"SELECT name, fields, conditions, combinator, state FROM %s.%s WHERE name = $1",
		pq.QuoteIdentifier(entry.mapping.Schema),
		pq.QuoteIdentifier(boundary+"_orisun_boundary_index_metadata"),
	)
	index, err := scanPostgresBoundaryIndex(db.db.QueryRowContext(ctx, query, name))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, statuscode.Errorf(statuscode.NotFound, "index %q does not exist in boundary %q", name, boundary)
	}
	if err != nil {
		return nil, err
	}
	return &index, nil
}

type postgresIndexScanner interface {
	Scan(dest ...any) error
}

func scanPostgresBoundaryIndex(row postgresIndexScanner) (eventstore.BoundaryIndex, error) {
	var (
		index          eventstore.BoundaryIndex
		fieldsJSON     []byte
		conditionsJSON []byte
	)
	if err := row.Scan(&index.Name, &fieldsJSON, &conditionsJSON, &index.Combinator, &index.State); err != nil {
		return eventstore.BoundaryIndex{}, err
	}
	if err := json.Unmarshal(fieldsJSON, &index.Fields); err != nil {
		return eventstore.BoundaryIndex{}, fmt.Errorf("decode index %s fields: %w", index.Name, err)
	}
	if err := json.Unmarshal(conditionsJSON, &index.Conditions); err != nil {
		return eventstore.BoundaryIndex{}, fmt.Errorf("decode index %s conditions: %w", index.Name, err)
	}
	if index.State == "" {
		return eventstore.BoundaryIndex{}, fmt.Errorf("index %s has no stored lifecycle state", index.Name)
	}
	return index, nil
}

type DatabaseRuntime struct {
	SaveEvents        eventstore.EventsSaver
	GetEvents         eventstore.EventsRetriever
	LockProvider      eventstore.LockProvider
	AdminDB           common.DB
	SignalProvider    func(string) eventstore.EventSignal
	ProvisionBoundary func(context.Context, boundarymodel.Definition) error
	InstallBoundary   func(context.Context, boundarymodel.Definition) error
}

// connectionString quotes every value. Unquoted, a password with a space or a quote
// would add settings or fail to parse, and the parse error would repeat part of it.
func connectionString(cfg config.PostgresDBConfig) string {
	escape := strings.NewReplacer(`\`, `\\`, `'`, `\'`)
	settings := make([]string, 0, 6)
	for _, setting := range [][2]string{
		{"host", cfg.Host}, {"port", cfg.Port}, {"user", cfg.User},
		{"password", cfg.Password}, {"dbname", cfg.Name}, {"sslmode", cfg.SSLMode},
	} {
		settings = append(settings, setting[0]+"='"+escape.Replace(setting[1])+"'")
	}
	return strings.Join(settings, " ")
}

// InitializePostgresDatabaseRuntime connects to PostgreSQL and prepares the admin
// boundary's storage. The runtime releases its connections when ctx ends; if it
// returns an error, it has already released them.
func InitializePostgresDatabaseRuntime(
	ctx context.Context,
	postgresDBConfig config.PostgresDBConfig,
	adminConfig config.AdminConfig,
	js jetstream.JetStream,
	logger logging.Logger,
) (_ *DatabaseRuntime, err error) {
	connStr := connectionString(postgresDBConfig)

	// The write pool has fewer connections and shorter lifetimes for consistency,
	// the read pool more connections and longer lifetimes, and the admin pool
	// moderate numbers of both.
	pools := make([]*sql.DB, 0, 3)
	closePools := func() {
		for _, pool := range pools {
			_ = pool.Close()
		}
	}
	defer func() {
		if err != nil {
			closePools()
		}
	}()
	openPool := func(name string, maxOpen, maxIdle int, maxIdleTime, maxLifetime time.Duration) (*sql.DB, error) {
		pool, err := sql.Open("pgx", connStr)
		if err != nil {
			return nil, fmt.Errorf("open PostgreSQL %s pool: %w", name, err)
		}
		pools = append(pools, pool)
		pool.SetMaxOpenConns(maxOpen)
		pool.SetMaxIdleConns(maxIdle)
		pool.SetConnMaxIdleTime(maxIdleTime)
		pool.SetConnMaxLifetime(maxLifetime)
		if err := pool.PingContext(ctx); err != nil {
			return nil, fmt.Errorf("connect to PostgreSQL with the %s pool: %w", name, err)
		}
		return pool, nil
	}
	writeDB, err := openPool("write", postgresDBConfig.WriteMaxOpenConns, postgresDBConfig.WriteMaxIdleConns,
		postgresDBConfig.WriteConnMaxIdleTime, postgresDBConfig.WriteConnMaxLifetime)
	if err != nil {
		return nil, err
	}
	readDB, err := openPool("read", postgresDBConfig.ReadMaxOpenConns, postgresDBConfig.ReadMaxIdleConns,
		postgresDBConfig.ReadConnMaxIdleTime, postgresDBConfig.ReadConnMaxLifetime)
	if err != nil {
		return nil, err
	}
	adminDBPool, err := openPool("admin", postgresDBConfig.AdminMaxOpenConns, postgresDBConfig.AdminMaxIdleConns,
		postgresDBConfig.AdminConnMaxIdleTime, postgresDBConfig.AdminConnMaxLifetime)
	if err != nil {
		return nil, err
	}

	logger.Info("Database connections established with separate read/write/admin pools")
	logger.Infof("Write pool: %d max open, %d max idle connections",
		postgresDBConfig.WriteMaxOpenConns, postgresDBConfig.WriteMaxIdleConns)
	logger.Infof("Read pool: %d max open, %d max idle connections",
		postgresDBConfig.ReadMaxOpenConns, postgresDBConfig.ReadMaxIdleConns)
	logger.Infof("AdminConfig pool: %d max open, %d max idle connections",
		postgresDBConfig.AdminMaxOpenConns, postgresDBConfig.AdminMaxIdleConns)

	postgesBoundarySchemaMappings := postgresDBConfig.BootstrapSchemaMapping(adminConfig.Boundary)
	adminSchema := postgesBoundarySchemaMappings[adminConfig.Boundary]
	// First, create all unique schemas
	uniqueSchemas := make(map[string]struct{})
	for _, mapping := range postgesBoundarySchemaMappings {
		uniqueSchemas[mapping.Schema] = struct{}{}
	}
	for schema := range uniqueSchemas {
		if schema != "public" {
			if err := createSchemaIfNotExists(writeDB, schema, ctx); err != nil {
				return nil, fmt.Errorf("create schema %s: %w", schema, err)
			}
		}
	}

	// Initialize tables for each boundary
	for boundary, mapping := range postgesBoundarySchemaMappings {
		// Use write pool for database migrations (schema changes)
		if err = RunDbScripts(writeDB, boundary, mapping.Schema, ctx); err != nil {
			return nil, fmt.Errorf("run database migrations for boundary %s in schema %s: %w", boundary, mapping.Schema, err)
		}

		logger.Infof("Database migrations for boundary %s in schema %s completed successfully", boundary, mapping.Schema)
	}

	// Every boundary-aware component shares this registry so a provisioned
	// boundary becomes readable, writable, publishable, and administrable as
	// one atomic in-memory registration.
	boundaryRegistry := NewBoundaryRegistry(postgesBoundarySchemaMappings)

	lockProvider, err := eventstore.NewJetStreamLockProvider(ctx, js, logger)
	if err != nil {
		return nil, fmt.Errorf("create lock provider: %w", err)
	}

	// Saving starts the group commit worker, so nothing after it may fail.
	// Use write pool for save operations and read pool for get operations
	saveEvents, err := newPostgresSaveEventsWithRegistry(
		ctx,
		writeDB,
		logger,
		boundaryRegistry,
		postgresDBConfig.GroupCommit,
	)
	if err != nil {
		return nil, fmt.Errorf("invalid PostgreSQL group commit configuration: %w", err)
	}
	go func() {
		<-ctx.Done()
		logger.Info("Shutting down database connections")
		closePools()
	}()
	notifier := eventstore.NewCommitNotifier(0)
	saveEvents.notifier = notifier
	getEvents := NewPostgresGetEventsWithRegistry(readDB, logger, boundaryRegistry)
	// Use admin pool for checkpoints, event counts, and index management
	adminDB := NewPostgresAdminDBWithRegistry(
		adminDBPool,
		logger,
		adminSchema.Schema,
		adminConfig.Boundary,
		boundaryRegistry,
	)

	provisioner := NewPostgresBoundaryProvisioner(writeDB, boundaryRegistry)

	return &DatabaseRuntime{
		SaveEvents:        saveEvents,
		GetEvents:         getEvents,
		LockProvider:      lockProvider,
		AdminDB:           adminDB,
		SignalProvider:    notifier.Signal,
		ProvisionBoundary: provisioner.ProvisionBoundary,
		InstallBoundary:   provisioner.InstallBoundary,
	}, nil
}
