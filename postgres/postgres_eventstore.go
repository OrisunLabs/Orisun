package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/OrisunLabs/Orisun/internal/groupcommit"

	common "github.com/OrisunLabs/Orisun/admin/slices/common"
	boundarymodel "github.com/OrisunLabs/Orisun/boundary"
	config "github.com/OrisunLabs/Orisun/config"
	"github.com/OrisunLabs/Orisun/indexing"
	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/logging"
	eventstore "github.com/OrisunLabs/Orisun/orisun"
	"github.com/OrisunLabs/Orisun/rules"
	"github.com/OrisunLabs/Orisun/views"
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
		"($1::jsonb, $2::INT, $3::INT[], $4::INT[], $5::INT[], $6::BIGINT[], $7::BIGINT[], $8::text, $9::jsonb, $10::jsonb, $11::text, " +
		"$12::BIGINT, $13::BIGINT, $14::TEXT)"
}

func beginWriteSQL(schema, boundary string) string {
	return "SELECT * FROM " + pq.QuoteIdentifier(schema) + "." + pq.QuoteIdentifier(boundary+"_orisun_begin_write") + "($1::TEXT, $2::BIGINT, $3::BIGINT)"
}

// savedEventsSQL reads the save that holds position $1 and has commit position
// $2. The events of a save are adjacent.
func savedEventsSQL(schema, boundary string) string {
	table := postgresEventTable(schema, boundary)
	return "SELECT event_type, data::TEXT, COALESCE(metadata::TEXT, '') FROM " + table + " WHERE global_id < $2 AND global_id > COALESCE((SELECT global_id FROM " + table +
		" WHERE global_id < $1 AND transaction_id <> $2 ORDER BY global_id DESC LIMIT 1), -1) ORDER BY global_id"
}

const selectMatchingEvents = `
SELECT * FROM %s.get_matching_events_v5($1::text, $2::text, $3::jsonb, $4::jsonb, $5, $6::INT, $7::BOOLEAN)
`

const selectLatestByCriteria = `
SELECT * FROM %s.get_latest_by_criteria_v3($1::text, $2::text, $3::jsonb, $4::BOOLEAN)
`

type PostgresSaveEvents struct {
	db            *sql.DB
	logger        logging.Logger
	registry      *BoundaryRegistry
	gc            *groupcommit.Coordinator[preparedPostgresSave, postgresSaveResult]
	notifier      *eventstore.CommitNotifier
	testFlushHook func(int)
	now           clock // set before the first save

	rulesMu sync.Mutex
	rules   map[string]activeRules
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

	read := func(hideSystemEvents bool) (eventstore.ReadEventBatch, error) {
		return s.readEvents(ctx, entry.selectEvents, count,
			req.Boundary, schema, paramsJSON, fromPositionMarshaled, req.Direction.String(), count, hideSystemEvents)
	}
	if eventstore.CanHideSystemEventsLate(criteriaList) {
		batch, err := read(false)
		if err != nil || !slices.ContainsFunc(batch, func(event eventstore.ReadEvent) bool {
			return eventstore.IsSystemEventType(event.EventType)
		}) {
			return batch, err
		}
	}
	return read(true)
}

func (s *PostgresGetEvents) readEvents(ctx context.Context, query string, count uint32, args ...any) (eventstore.ReadEventBatch, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, statuscode.Errorf(statuscode.Internal, "failed to begin transaction: %v", err)
	}
	defer tx.Rollback()

	rows, err := tx.Query(query, args...)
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

	read := func(hideSystemEvents bool) (eventstore.LatestByCriteriaBatch, error) {
		return s.readLatest(ctx, entry.selectLatest, len(query.Criteria), query.Boundary, schema, paramsBytes, hideSystemEvents)
	}
	if eventstore.CanHideSystemEventsLate(criteriaList) {
		batch, err := read(false)
		if err != nil || !slices.ContainsFunc(batch.Matches, func(match eventstore.LatestCriterionMatch) bool {
			return eventstore.IsSystemEventType(match.Event.EventType)
		}) {
			return batch, err
		}
	}
	return read(true)
}

// readLatest runs the lookup of every criterion in one statement, and
// therefore one snapshot.
func (s *PostgresGetEvents) readLatest(ctx context.Context, query string, criteria int, args ...any) (eventstore.LatestByCriteriaBatch, error) {
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return eventstore.LatestByCriteriaBatch{}, statuscode.Errorf(statuscode.Internal, "failed to execute query: %v", err)
	}
	defer rows.Close()

	batch := eventstore.LatestByCriteriaBatch{
		Matches:                make([]eventstore.LatestCriterionMatch, criteria),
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

type DatabaseRuntime struct {
	SaveEvents        eventstore.EventsSaver
	GetEvents         eventstore.EventsRetriever
	LockProvider      eventstore.LockProvider
	AdminDB           common.DB
	SignalProvider    func(string) eventstore.EventSignal
	ProvisionBoundary func(context.Context, boundarymodel.Definition) error
	InstallBoundary   func(context.Context, boundarymodel.Definition) error
	DryRunRule        rules.DryRunner
	Indexes           indexing.Physical
	Views             views.Storage
}

// RuntimeOption adjusts a DatabaseRuntime.
type RuntimeOption func(*runtimeOptions)

type runtimeOptions struct {
	now clock
}

// WithClock makes now the source of every stored event's date, which rules read
// as __dateCreated. Positions still define the order of events. Saves call now
// concurrently. A nil now keeps the default, the database's time.
func WithClock(now func() time.Time) RuntimeOption {
	return func(o *runtimeOptions) {
		o.now = now
	}
}

// clock dates the events of one transaction. A nil clock leaves that to the
// database, whose time all nodes share.
type clock func() time.Time

// created is the text of date_created, or nil for the database's time. Readers
// get microseconds, so rules must not see more.
func (c clock) created() *string {
	if c == nil {
		return nil
	}
	created := c().UTC().Truncate(time.Microsecond).Format(time.RFC3339Nano)
	return &created
}

func InitializePostgresDatabaseRuntime(
	ctx context.Context,
	postgresDBConfig config.PostgresDBConfig,
	adminConfig config.AdminConfig,
	js jetstream.JetStream,
	logger logging.Logger,
	opts ...RuntimeOption,
) *DatabaseRuntime {
	options := runtimeOptions{}
	for _, apply := range opts {
		apply(&options)
	}
	// Create database connection string
	connStr := fmt.Sprintf(
		"host=%s port=%s user=%s password=%s dbname=%s sslmode=%s",
		postgresDBConfig.Host,
		postgresDBConfig.Port,
		postgresDBConfig.User,
		postgresDBConfig.Password,
		postgresDBConfig.Name,
		postgresDBConfig.SSLMode,
	)

	// Create write database pool (optimized for write operations)
	writeDB, err := sql.Open("pgx", connStr)
	if err != nil {
		logger.Fatalf("Failed to connect to write database: %v", err)
	}

	// Configure write pool - fewer connections, shorter lifetimes for consistency
	writeDB.SetMaxOpenConns(postgresDBConfig.WriteMaxOpenConns)
	writeDB.SetMaxIdleConns(postgresDBConfig.WriteMaxIdleConns)
	writeDB.SetConnMaxIdleTime(postgresDBConfig.WriteConnMaxIdleTime)
	writeDB.SetConnMaxLifetime(postgresDBConfig.WriteConnMaxLifetime)

	// Create read database pool (optimized for read operations)
	readDB, err := sql.Open("pgx", connStr)
	if err != nil {
		logger.Fatalf("Failed to connect to read database: %v", err)
	}

	// Configure read pool - more connections, longer lifetimes for performance
	readDB.SetMaxOpenConns(postgresDBConfig.ReadMaxOpenConns)
	readDB.SetMaxIdleConns(postgresDBConfig.ReadMaxIdleConns)
	readDB.SetConnMaxIdleTime(postgresDBConfig.ReadConnMaxIdleTime)
	readDB.SetConnMaxLifetime(postgresDBConfig.ReadConnMaxLifetime)

	// Create admin database pool (optimized for admin operations)
	adminDBPool, err := sql.Open("pgx", connStr)
	if err != nil {
		logger.Fatalf("Failed to connect to admin database: %v", err)
	}

	// Configure admin pool - moderate connections, longer lifetimes for admin tasks
	adminDBPool.SetMaxOpenConns(postgresDBConfig.AdminMaxOpenConns)
	adminDBPool.SetMaxIdleConns(postgresDBConfig.AdminMaxIdleConns)
	adminDBPool.SetConnMaxIdleTime(postgresDBConfig.AdminConnMaxIdleTime)
	adminDBPool.SetConnMaxLifetime(postgresDBConfig.AdminConnMaxLifetime)

	// Test all connections
	if err = writeDB.PingContext(ctx); err != nil {
		logger.Fatalf("Failed to ping write database: %v", err)
	}
	if err = readDB.PingContext(ctx); err != nil {
		logger.Fatalf("Failed to ping read database: %v", err)
	}
	if err = adminDBPool.PingContext(ctx); err != nil {
		logger.Fatalf("Failed to ping admin database: %v", err)
	}

	logger.Info("Database connections established with separate read/write/admin pools")
	logger.Infof("Write pool: %d max open, %d max idle connections",
		postgresDBConfig.WriteMaxOpenConns, postgresDBConfig.WriteMaxIdleConns)
	logger.Infof("Read pool: %d max open, %d max idle connections",
		postgresDBConfig.ReadMaxOpenConns, postgresDBConfig.ReadMaxIdleConns)
	logger.Infof("AdminConfig pool: %d max open, %d max idle connections",
		postgresDBConfig.AdminMaxOpenConns, postgresDBConfig.AdminMaxIdleConns)

	go func() {
		<-ctx.Done()
		logger.Info("Shutting down database connections")
		writeDB.Close()
		readDB.Close()
		adminDBPool.Close()
	}()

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
				logger.Fatalf("Failed to create schema %s: %v", schema, err)
			}
		}
	}

	// Initialize tables for each boundary
	for boundary, mapping := range postgesBoundarySchemaMappings {
		// Use write pool for database migrations (schema changes)
		if err = runDbScripts(writeDB, boundary, mapping.Schema, ctx, options.now); err != nil {
			logger.Fatalf("Failed to run database migrations for boundary %s in schema %s: %v", boundary, mapping.Schema, err)
		}

		logger.Infof("Database migrations for boundary %s in schema %s completed successfully", boundary, mapping.Schema)
	}

	// Every boundary-aware component shares this registry so a provisioned
	// boundary becomes readable, writable, publishable, and administrable as
	// one atomic in-memory registration.
	boundaryRegistry := NewBoundaryRegistry(postgesBoundarySchemaMappings)

	// Use write pool for save operations and read pool for get operations
	saveEvents, err := newPostgresSaveEventsWithRegistry(
		ctx,
		writeDB,
		logger,
		boundaryRegistry,
		postgresDBConfig.GroupCommit,
	)
	if err != nil {
		logger.Fatalf("Invalid PostgreSQL group commit configuration: %v", err)
	}
	notifier := eventstore.NewCommitNotifier(0)
	saveEvents.notifier = notifier
	saveEvents.now = options.now
	getEvents := NewPostgresGetEventsWithRegistry(readDB, logger, boundaryRegistry)
	lockProvider, err := eventstore.NewJetStreamLockProvider(ctx, js, logger)
	if err != nil {
		logger.Fatalf("Failed to create lock provider: %v", err)
	}
	// lockProvider := postgres.NewPGLockProvider(db, AppLogger)
	// Use admin pool for checkpoints, event counts, and index management
	adminDB := NewPostgresAdminDBWithRegistry(
		adminDBPool,
		logger,
		adminSchema.Schema,
		adminConfig.Boundary,
		boundaryRegistry,
	)

	provisioner := newPostgresBoundaryProvisioner(boundaryRegistry, func(ctx context.Context, boundary, schema string) error {
		return runDbScripts(writeDB, boundary, schema, ctx, options.now)
	})

	return &DatabaseRuntime{
		SaveEvents:        saveEvents,
		GetEvents:         getEvents,
		LockProvider:      lockProvider,
		AdminDB:           adminDB,
		SignalProvider:    notifier.Signal,
		ProvisionBoundary: provisioner.ProvisionBoundary,
		InstallBoundary:   provisioner.InstallBoundary,
		DryRunRule:        getEvents.DryRunRule,
		Indexes:           physicalIndexes{db: adminDBPool, registry: boundaryRegistry, logger: logger},
		Views:             &viewStorage{write: adminDBPool, read: readDB, registry: boundaryRegistry, events: getEvents, now: options.now},
	}
}
