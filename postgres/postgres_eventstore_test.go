package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	boundarymodel "github.com/OrisunLabs/Orisun/boundary"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	common "github.com/OrisunLabs/Orisun/admin/slices/common"
	config "github.com/OrisunLabs/Orisun/config"
	"github.com/OrisunLabs/Orisun/internal/statuscode"
	logging "github.com/OrisunLabs/Orisun/logging"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/goccy/go-json"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	// PostgreSQL driver
	_ "github.com/lib/pq"
)

type PostgresContainer struct {
	container testcontainers.Container
	host      string
	port      string
}

func requirePosition(t *testing.T, e orisun.ReadEvent, commit, prepare int64) {
	t.Helper()
	require.Equal(t, commit, e.CommitPosition)
	require.Equal(t, prepare, e.PreparePosition)
}

func setupTestContainer(t *testing.T) (*PostgresContainer, error) {
	ctx := context.Background() // Use background context instead of t.Context()
	req := testcontainers.ContainerRequest{
		Image:        "postgres:13",
		ExposedPorts: []string{"5432/tcp"},
		Env: map[string]string{
			"POSTGRES_USER":     "test",
			"POSTGRES_PASSWORD": "test",
			"POSTGRES_DB":       "testdb",
		},
		WaitingFor: wait.ForAll(
			wait.ForLog("database system is ready to accept connections"),
			wait.ForListeningPort("5432/tcp"),
		),
	}

	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: req,
		Started:          true,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to start container: %v", err)
	}

	// Add a small delay to ensure the container is fully ready
	time.Sleep(2 * time.Second)

	host, err := container.Host(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get container host: %v", err)
	}

	port, err := container.MappedPort(ctx, "5432")
	if err != nil {
		return nil, fmt.Errorf("failed to get container port: %v", err)
	}

	return &PostgresContainer{
		container: container,
		host:      host,
		port:      port.Port(),
	}, nil
}

func setupTestDatabase(t *testing.T, container *PostgresContainer) (*sql.DB, error) {
	connStr := fmt.Sprintf(
		"host=%s port=%s user=test password=test dbname=testdb sslmode=disable",
		container.host,
		container.port,
	)

	// Add connection timeout and retry logic
	var db *sql.DB
	var err error

	for retries := range 3 {
		db, err = sql.Open("postgres", connStr)
		if err != nil {
			return nil, fmt.Errorf("failed to connect to database: %v", err)
		}

		// Set connection parameters
		db.SetMaxOpenConns(5)
		db.SetMaxIdleConns(5)
		db.SetConnMaxLifetime(time.Minute * 5)

		// Try to ping with timeout
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err = db.PingContext(ctx)
		cancel()

		if err == nil {
			break
		}

		db.Close()
		time.Sleep(time.Duration(retries+1) * time.Second)
	}

	if err != nil {
		return nil, fmt.Errorf("failed to ping database after retries: %v", err)
	}

	// Run database migrations using the common scripts
	ctx := context.Background()
	if err := RunDbScripts(db, "test_boundary", "public", false, ctx); err != nil {
		return nil, fmt.Errorf("failed to run database migrations: %v", err)
	}

	return db, nil
}

func TestSaveAndGetEvents(t *testing.T) {
	container, err := setupTestContainer(t)
	require.NoError(t, err)
	defer func() {
		if err := container.container.Terminate(context.Background()); err != nil {
			t.Logf("Failed to terminate container: %v", err)
		}
	}()

	db, err := setupTestDatabase(t, container)
	require.NoError(t, err)
	defer db.Close()

	logger, err := logging.ZapLogger("debug")
	require.NoError(t, err)

	mapping := map[string]config.BoundaryToPostgresSchemaMapping{
		"test_boundary": {
			Boundary: "test_boundary",
			Schema:   "public",
		},
	}

	saveEvents := NewPostgresSaveEvents(t.Context(), db, logger, mapping)
	getEvents := NewPostgresGetEvents(db, logger, mapping)

	// Test saving events
	events := []orisun.EventWithMapTags{
		{
			EventType: "TestEvent",
			Data:      "{\"key\": \"value\"}",
			Metadata:  "{\"meta\": \"data\", \"tags\": [{\"key\": \"key\", \"value\": \"value\"}]}",
		},
	}

	// Save events
	tranID, globalID, err := saveEvents.Save(
		t.Context(),
		events,
		"test_boundary", nil,
	)

	assert.NoError(t, err)
	assert.NotEmpty(t, tranID)
	assert.GreaterOrEqual(t, globalID, int64(0))
	assert.Equal(t, "1", tranID)
	assert.Equal(t, int64(0), globalID)

	// Get events
	resp, err := getEvents.GetBatch(
		t.Context(),
		&orisun.GetEventsRequest{
			Boundary:  "test_boundary",
			Direction: orisun.Direction_ASC,
			Count:     10,
		},
	)

	assert.NoError(t, err)
	assert.Len(t, resp, 1)
	assert.Equal(t, "TestEvent", resp[0].EventType)
	requirePosition(t, resp[0], 1, 0)

	// Check that the data contains the expected values
	assert.Contains(t, resp[0].Data, "key")
	assert.Contains(t, resp[0].Data, "value")

	// Check that the metadata contains the expected values
	assert.Contains(t, resp[0].Metadata, "meta")
	assert.Contains(t, resp[0].Metadata, "data")
	assert.Contains(t, resp[0].Metadata, "tags")

	fromBeginning, err := getEvents.GetBatch(
		t.Context(),
		&orisun.GetEventsRequest{
			Boundary:     "test_boundary",
			Direction:    orisun.Direction_ASC,
			Count:        10,
			FromPosition: &orisun.Position{CommitPosition: 0, PreparePosition: 0},
		},
	)
	assert.NoError(t, err)
	require.Len(t, fromBeginning, 1)
	requirePosition(t, fromBeginning[0], 1, 0)
}

func TestRunDbScripts_MaintainsCurrentPostgresStorage(t *testing.T) {
	container, err := setupTestContainer(t)
	require.NoError(t, err)
	defer func() {
		if err := container.container.Terminate(context.Background()); err != nil {
			t.Logf("Failed to terminate container: %v", err)
		}
	}()

	db, err := setupTestDatabase(t, container)
	require.NoError(t, err)
	defer db.Close()

	_, err = db.Exec(`INSERT INTO public.test_boundary_orisun_es_write(write_id,consistency) VALUES(0,'[]')`)
	require.NoError(t, err)

	_, err = db.Exec(`
		INSERT INTO public.test_boundary_orisun_es_event
			(global_id, transaction_id, write_id, date_created, event_type, metadata, data)
		VALUES
			(0, 2, 0, '2026-10-09T00:00:00Z', 'CurrentEvent', '{}', '{"key":"first"}'),
			(1, 2, 0, '2026-10-09T00:00:00Z', 'CurrentEvent', '{}', '{"key":"second"}'),
			(2, 3, 0, '2026-10-09T00:00:00Z', 'CurrentEvent', '{}', '{"key":"third"}')
	`)
	require.NoError(t, err)

	require.NoError(t, RunDbScripts(db, "test_boundary", "public", false, context.Background()))

	rows, err := db.Query(`
		SELECT transaction_id, global_id
		FROM public.test_boundary_orisun_es_event
		ORDER BY global_id ASC
	`)
	require.NoError(t, err)
	defer rows.Close()

	var positions [][2]int64
	for rows.Next() {
		var transactionID, globalID int64
		require.NoError(t, rows.Scan(&transactionID, &globalID))
		positions = append(positions, [2]int64{transactionID, globalID})
	}
	require.NoError(t, rows.Err())
	require.Equal(t, [][2]int64{{2, 0}, {2, 1}, {3, 2}}, positions)

	var duplicateOrderIndexes int
	err = db.QueryRow(`
		SELECT COUNT(*)
		FROM pg_indexes
		WHERE schemaname = 'public'
		  AND tablename = 'test_boundary_orisun_es_event'
		  AND indexname IN ('test_boundary_idx_global_order_covering', 'test_boundary_idx_event_order_visibility_covering', 'test_boundary_idx_event_order')
	`).Scan(&duplicateOrderIndexes)
	require.NoError(t, err)
	require.Zero(t, duplicateOrderIndexes)

	var foreignKeys int
	err = db.QueryRow(`
		SELECT COUNT(*)
		FROM pg_constraint
		WHERE contype = 'f'
		  AND conrelid = 'public.test_boundary_orisun_es_event'::regclass
	`).Scan(&foreignKeys)
	require.NoError(t, err)
	require.Zero(t, foreignKeys)

	var eventTypeIndexDef string
	err = db.QueryRow(`
		SELECT indexdef
		FROM pg_indexes
		WHERE schemaname = 'public'
		  AND tablename = 'test_boundary_orisun_es_event'
		  AND indexname = 'test_boundary_idx_event_type_order'
	`).Scan(&eventTypeIndexDef)
	require.NoError(t, err)
	require.Contains(t, eventTypeIndexDef, "(event_type, global_id DESC)")

	var eventTypeColumnCount int
	err = db.QueryRow(`
		SELECT COUNT(*)
		FROM information_schema.columns
		WHERE table_schema = 'public'
		  AND table_name = 'test_boundary_orisun_es_event'
		  AND column_name = 'event_type'
	`).Scan(&eventTypeColumnCount)
	require.NoError(t, err)
	require.Equal(t, 1, eventTypeColumnCount)

	var rowsMissingEventType int
	err = db.QueryRow(`
		SELECT COUNT(*)
		FROM public.test_boundary_orisun_es_event
		WHERE event_type IS DISTINCT FROM 'CurrentEvent'
	`).Scan(&rowsMissingEventType)
	require.NoError(t, err)
	require.Equal(t, 0, rowsMissingEventType)

	logger, err := logging.ZapLogger("debug")
	require.NoError(t, err)
	mapping := map[string]config.BoundaryToPostgresSchemaMapping{
		"test_boundary": {
			Boundary: "test_boundary",
			Schema:   "public",
		},
	}

	saveEvents := NewPostgresSaveEvents(t.Context(), db, logger, mapping)
	getEvents := NewPostgresGetEvents(db, logger, mapping)

	var largePayload strings.Builder
	for range 256 {
		largePayload.WriteString(uuid.NewString())
	}
	largeEventData, err := json.Marshal(map[string]string{
		"key":     "after-upgrade",
		"content": largePayload.String(),
	})
	require.NoError(t, err)

	transactionID, globalID, err := saveEvents.Save(
		t.Context(),
		[]orisun.EventWithMapTags{
			{
				EventType: "PostUpgradeEvent",
				Data:      string(largeEventData),
				Metadata:  `{}`,
			},
		},
		"test_boundary", nil,
	)
	require.NoError(t, err)
	require.Equal(t, int64(3), globalID)
	require.Equal(t, "4", transactionID)

	resp, err := getEvents.GetBatch(t.Context(), &orisun.GetEventsRequest{
		Boundary:     "test_boundary",
		Direction:    orisun.Direction_ASC,
		Count:        10,
		FromPosition: &orisun.Position{CommitPosition: 0, PreparePosition: 0},
	})
	require.NoError(t, err)
	require.Len(t, resp, 4)
	requirePosition(t, resp[0], 2, 0)
	requirePosition(t, resp[1], 2, 1)
	requirePosition(t, resp[2], 3, 2)
	requirePosition(t, resp[3], 4, 3)
}

func TestInsertsSerializePerBoundaryAndPositionsFollowCommitOrder(t *testing.T) {
	container, err := setupTestContainer(t)
	require.NoError(t, err)
	defer func() {
		if err := container.container.Terminate(context.Background()); err != nil {
			t.Logf("Failed to terminate container: %v", err)
		}
	}()

	db, err := setupTestDatabase(t, container)
	require.NoError(t, err)
	defer db.Close()

	logger, err := logging.ZapLogger("debug")
	require.NoError(t, err)

	mapping := map[string]config.BoundaryToPostgresSchemaMapping{
		"test_boundary": {
			Boundary: "test_boundary",
			Schema:   "public",
		},
	}
	getEvents := NewPostgresGetEvents(db, logger, mapping)

	// The per-boundary position lock makes the old hazard structurally
	// impossible: a younger insert cannot draw positions (let alone commit)
	// while an older insert in the same boundary is still open. This test
	// asserts the serialisation and the resulting commit-ordered positions —
	// the property the publisher and the CCC max-position check rely on.
	ctx := t.Context()
	txOlder, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer txOlder.Rollback()

	olderGid, err := insertEventInTx(ctx, txOlder, "OlderOpenTransaction")
	require.NoError(t, err)

	type youngerResult struct {
		gid int64
		err error
	}
	youngerDone := make(chan youngerResult, 1)
	go func() {
		txYounger, err := db.BeginTx(context.Background(), nil)
		if err != nil {
			youngerDone <- youngerResult{err: err}
			return
		}
		defer txYounger.Rollback()
		gid, err := insertEventInTx(context.Background(), txYounger, "YoungerTransaction")
		if err == nil {
			err = txYounger.Commit()
		}
		youngerDone <- youngerResult{gid: gid, err: err}
	}()

	select {
	case res := <-youngerDone:
		t.Fatalf("younger insert must block on the per-boundary position lock while the older insert is open, got %+v", res)
	case <-time.After(750 * time.Millisecond):
	}

	resp, err := getEvents.GetBatch(ctx, &orisun.GetEventsRequest{
		Boundary:  "test_boundary",
		Direction: orisun.Direction_ASC,
		Count:     10,
	})
	require.NoError(t, err)
	assert.Empty(t, resp, "nothing must be visible while the only insert is still open")

	require.NoError(t, txOlder.Commit())

	var younger youngerResult
	select {
	case younger = <-youngerDone:
	case <-time.After(10 * time.Second):
		t.Fatal("younger insert did not complete after the older transaction committed")
	}
	require.NoError(t, younger.err)
	require.Greater(t, younger.gid, olderGid, "positions must be assigned in commit order")

	require.Eventually(t, func() bool {
		resp, err = getEvents.GetBatch(ctx, &orisun.GetEventsRequest{
			Boundary:  "test_boundary",
			Direction: orisun.Direction_ASC,
			Count:     10,
		})
		return err == nil && len(resp) == 2
	}, 5*time.Second, 50*time.Millisecond)

	require.Equal(t, "OlderOpenTransaction", resp[0].EventType)
	require.Equal(t, olderGid, resp[0].PreparePosition)
	require.Equal(t, "YoungerTransaction", resp[1].EventType)
	require.Equal(t, younger.gid, resp[1].PreparePosition)
}

// Commit order alone makes a forward read stable, so transactions that do not
// write to the boundary must never hold back its committed events.
func TestForwardReadsIgnoreUnrelatedOpenTransactions(t *testing.T) {
	container, err := setupTestContainer(t)
	require.NoError(t, err)
	defer func() { require.NoError(t, container.container.Terminate(context.Background())) }()
	db, err := setupTestDatabase(t, container)
	require.NoError(t, err)
	defer db.Close()
	logger, err := logging.ZapLogger("error")
	require.NoError(t, err)
	mapping := map[string]config.BoundaryToPostgresSchemaMapping{
		"test_boundary": {Boundary: "test_boundary", Schema: "public"},
	}
	saver := NewPostgresSaveEvents(t.Context(), db, logger, mapping)
	defer saver.close()

	unrelated, err := db.BeginTx(t.Context(), nil)
	require.NoError(t, err)
	defer unrelated.Rollback()
	var xid string
	require.NoError(t, unrelated.QueryRow("SELECT pg_current_xact_id()::TEXT").Scan(&xid))

	_, globalID, err := saver.Save(t.Context(), []orisun.EventWithMapTags{
		{EventType: "Committed", Data: `{}`, Metadata: `{}`},
	}, "test_boundary", nil)
	require.NoError(t, err)

	events, err := NewPostgresGetEvents(db, logger, mapping).GetBatch(t.Context(), &orisun.GetEventsRequest{
		Boundary: "test_boundary", Direction: orisun.Direction_ASC, Count: 10,
	})
	require.NoError(t, err)
	require.Len(t, events, 1)
	require.Equal(t, globalID, events[0].PreparePosition)
}

// Reads scan by global_id, but positions compare as (commit, prepare) pairs,
// and a caller may resume from a pair that matches no stored event.
func TestReadsHonorEveryPositionInBothDirections(t *testing.T) {
	container, err := setupTestContainer(t)
	require.NoError(t, err)
	defer func() { require.NoError(t, container.container.Terminate(context.Background())) }()
	db, err := setupTestDatabase(t, container)
	require.NoError(t, err)
	defer db.Close()
	logger, err := logging.ZapLogger("error")
	require.NoError(t, err)
	mapping := map[string]config.BoundaryToPostgresSchemaMapping{
		"test_boundary": {Boundary: "test_boundary", Schema: "public"},
	}
	saver := NewPostgresSaveEvents(t.Context(), db, logger, mapping)
	defer saver.close()
	getter := NewPostgresGetEvents(db, logger, mapping)

	var positions [][2]int64
	for _, size := range []int{1, 3, 1, 4, 2} {
		events := make([]orisun.EventWithMapTags, size)
		for i := range events {
			events[i] = orisun.EventWithMapTags{EventType: "Saved", Data: `{}`, Metadata: `{}`}
		}
		first := int64(len(positions))
		transactionID, globalID, err := saver.Save(t.Context(), events, "test_boundary", nil)
		require.NoError(t, err)
		require.Equal(t, first+int64(size)-1, globalID, "allocation must continue from the log's tail")
		require.Equal(t, strconv.FormatInt(globalID+1, 10), transactionID)
		for i := range events {
			positions = append(positions, [2]int64{globalID + 1, first + int64(i)})
		}
	}

	atOrAfter := func(p [2]int64, commit, prepare int64) bool {
		return p[0] > commit || p[0] == commit && p[1] >= prepare
	}
	bounds := []int64{-1, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, math.MaxInt64}
	for _, commit := range bounds {
		for _, prepare := range bounds {
			for _, direction := range []orisun.Direction{orisun.Direction_ASC, orisun.Direction_DESC} {
				want := [][2]int64{}
				for _, p := range positions {
					if direction == orisun.Direction_ASC && atOrAfter(p, commit, prepare) {
						want = append(want, p)
					}
					if direction == orisun.Direction_DESC && (p == [2]int64{commit, prepare} || !atOrAfter(p, commit, prepare)) {
						want = slices.Insert(want, 0, p)
					}
				}
				events, err := getter.GetBatch(t.Context(), &orisun.GetEventsRequest{
					Boundary: "test_boundary", Direction: direction, Count: 100,
					FromPosition: &orisun.Position{CommitPosition: commit, PreparePosition: prepare},
				})
				require.NoError(t, err)
				got := [][2]int64{}
				for _, event := range events {
					got = append(got, [2]int64{event.CommitPosition, event.PreparePosition})
				}
				require.Equal(t, want, got, "%v from (%d, %d)", direction, commit, prepare)
			}
		}
	}
}

func insertEventInTx(ctx context.Context, tx *sql.Tx, eventType string) (int64, error) {
	eventsJSON := fmt.Sprintf(
		`[{"event_type":%q,"data":{},"metadata":{}}]`,
		eventType,
	)

	var newGlobalID, latestTransactionID, latestGlobalID int64
	args, err := insertEventRequestsArgs("test_boundary", "public",
		[]postgresBatchPayload{{Consistency: json.RawMessage(`[]`), Events: json.RawMessage(eventsJSON)}}, [][]compiledCheck{nil})
	if err != nil {
		return 0, err
	}
	err = tx.QueryRowContext(
		ctx,
		`SELECT new_global_id, latest_transaction_id, latest_global_id
         FROM (`+insertEventRequestsSQL("public", "test_boundary")+`) AS outcome`,
		args...,
	).Scan(&newGlobalID, &latestTransactionID, &latestGlobalID)
	return latestGlobalID, err
}

func TestSave200EventsOneByOne(t *testing.T) {
	container, err := setupTestContainer(t)
	require.NoError(t, err)
	defer func() {
		if err := container.container.Terminate(context.Background()); err != nil {
			t.Logf("Failed to terminate container: %v", err)
		}
	}()

	db, err := setupTestDatabase(t, container)
	require.NoError(t, err)
	defer db.Close()

	logger, err := logging.ZapLogger("debug")
	require.NoError(t, err)

	mapping := map[string]config.BoundaryToPostgresSchemaMapping{
		"test_boundary": {
			Boundary: "test_boundary",
			Schema:   "public",
		},
	}

	saveEvents := NewPostgresSaveEvents(t.Context(), db, logger, mapping)
	getEvents := NewPostgresGetEvents(db, logger, mapping)

	// Save 100 events one by one
	for i := range 200 {

		events := []orisun.EventWithMapTags{
			{
				EventType: "SequentialEvent",
				Data:      fmt.Sprintf("{\"sequence\": %d, \"message\": \"Event number %d\"}", i, i),
				Metadata:  fmt.Sprintf("{\"event_number\": %d, \"timestamp\": \"%s\"}", i, time.Now().Format(time.RFC3339)),
			},
		}

		// Save the event
		tranID, globalID, err := saveEvents.Save(
			t.Context(),
			events,
			"test_boundary", nil,
		)

		require.NoError(t, err, "Failed to save event %d", i)
		assert.NotEmpty(t, tranID, "Transaction ID should not be empty for event %d", i)
		assert.GreaterOrEqual(t, globalID, int64(0), "Global ID should be greater than or equal to 0 for event %d", i)

		_, err = strconv.ParseInt(tranID, 10, 64)
		require.NoError(t, err)
	}

	// Verify all 100 events were saved correctly
	resp, err := getEvents.GetBatch(
		t.Context(),
		&orisun.GetEventsRequest{
			Boundary:  "test_boundary",
			Direction: orisun.Direction_ASC,
			Count:     100,
		},
	)

	require.NoError(t, err)
	assert.Len(t, resp, 100, "Should have exactly 100 events")

	// // Verify the sequence and content of events
	// for i, event := range resp {
	// 	assert.Equal(t, "SequentialEvent", event.EventType, "Event %d should have correct type", i)
	// 	assert.Contains(t, event.Data, fmt.Sprintf("\"sequence\": %d", i), "Event %d should have correct sequence in data", i)
	// 	assert.Contains(t, event.Data, fmt.Sprintf("\"message\": \"Event number %d\"", i), "Event %d should have correct message", i)
	// 	// assert.Equal(t, uint64(i), event.Version, "Event %d should have correct stream version", i)
	// }

	t.Logf("Successfully saved and verified 100 events")
}

func TestOptimisticConcurrency(t *testing.T) {
	container, err := setupTestContainer(t)
	require.NoError(t, err)
	defer func() {
		if err := container.container.Terminate(context.Background()); err != nil {
			t.Logf("Failed to terminate container: %v", err)
		}
	}()

	db, err := setupTestDatabase(t, container)
	require.NoError(t, err)
	defer db.Close()

	logger, err := logging.ZapLogger("debug")
	require.NoError(t, err)

	mapping := map[string]config.BoundaryToPostgresSchemaMapping{
		"test_boundary": {
			Boundary: "test_boundary",
			Schema:   "public",
		},
	}

	saveEvents := NewPostgresSaveEvents(t.Context(), db, logger, mapping)

	// First save succeeds
	events := []orisun.EventWithMapTags{
		{
			EventType: "TestEvent",
			Data:      "{\"key\": \"value\"}",
		},
	}

	position1 := orisun.NotExistsPosition()
	_, _, err = saveEvents.Save(
		t.Context(),
		events,
		"test_boundary", []*orisun.ConsistencyObservation{{Query: &orisun.Query{
			Criteria: []*orisun.Criterion{
				{
					Tags: []*orisun.Tag{
						{Key: "key", Value: "value"},
					},
				},
			},
		}, Position: &position1}},
	)
	require.NoError(t, err)

	// Second save with wrong expected version should fail
	events2 := []orisun.EventWithMapTags{
		{
			EventType: "TestEvent",
			Data:      "{\"key\": \"value\"}",
			Metadata:  "{}",
		},
	}

	position2 := orisun.NotExistsPosition()
	_, _, err = saveEvents.Save(
		t.Context(),
		events2,
		"test_boundary", []*orisun.ConsistencyObservation{{Query: &orisun.Query{
			Criteria: []*orisun.Criterion{
				{
					Tags: []*orisun.Tag{
						{Key: "key", Value: "value"},
					},
				},
			},
		}, Position: &position2}},
	)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "OptimisticConcurrencyException")
}

func TestConcurrentSaveEventsOptimisticConcurrency(t *testing.T) {
	container, err := setupTestContainer(t)
	require.NoError(t, err)
	defer func() {
		if err := container.container.Terminate(context.Background()); err != nil {
			t.Logf("Failed to terminate container: %v", err)
		}
	}()

	db, err := setupTestDatabase(t, container)
	require.NoError(t, err)
	defer db.Close()

	logger, err := logging.ZapLogger("debug")
	require.NoError(t, err)

	mapping := map[string]config.BoundaryToPostgresSchemaMapping{
		"test_boundary": {
			Boundary: "test_boundary",
			Schema:   "public",
		},
	}

	// Create separate database connections for each operation to ensure true concurrency
	db2, err := setupTestDatabase(t, container)
	require.NoError(t, err)
	defer db2.Close()

	saveEvents1 := NewPostgresSaveEvents(t.Context(), db, logger, mapping)
	saveEvents2 := NewPostgresSaveEvents(t.Context(), db2, logger, mapping)

	// Create a shared stream consistency condition (Query) for both operations
	sharedStreamCondition := &orisun.Query{
		Criteria: []*orisun.Criterion{
			{
				Tags: []*orisun.Tag{
					{
						Key:   "test_type",
						Value: "concurrent_save",
					},
				},
			},
		},
	}

	// Pre-generate event IDs to avoid any timing issues

	events1 := []orisun.EventWithMapTags{
		{
			EventType: "ConcurrentTestEvent1",
			Data:      "{\"operation\": \"first\", \"test_type\": \"concurrent_save\"}",
			Metadata:  "{\"test\": \"concurrent_save_1\"}",
		},
	}

	events2 := []orisun.EventWithMapTags{
		{
			EventType: "ConcurrentTestEvent2",
			Data:      "{\"operation\": \"second\", \"test_type\": \"concurrent_save\"}",
			Metadata:  "{\"test\": \"concurrent_save_2\"}",
		},
	}

	// Use WaitGroup and a barrier to ensure both operations start simultaneously
	var wg sync.WaitGroup
	var mu sync.Mutex
	var results []error
	var concurrencyError error

	// Create a barrier to synchronize the start of both operations
	startBarrier := make(chan struct{})

	wg.Add(2)

	// Start first operation
	go func() {
		defer wg.Done()
		// Wait for the start signal
		<-startBarrier
		_, _, err := saveEvents1.Save(
			context.Background(),
			events1,
			"test_boundary", []*orisun.ConsistencyObservation{{Query: sharedStreamCondition, Position: &orisun.Position{CommitPosition: -1, PreparePosition: -1}}},
		)
		t.Logf("Operation 1 result: %v", err)
		mu.Lock()
		results = append(results, err)
		if err != nil && strings.Contains(err.Error(), "OptimisticConcurrencyException") {
			concurrencyError = err
		}
		mu.Unlock()
	}()

	// Start second operation
	go func() {
		defer wg.Done()
		// Wait for the start signal
		<-startBarrier
		_, _, err := saveEvents2.Save(
			context.Background(),
			events2,
			"test_boundary", []*orisun.ConsistencyObservation{{Query: sharedStreamCondition, Position: &orisun.Position{CommitPosition: -1, PreparePosition: -1}}},
		)
		t.Logf("Operation 2 result: %v", err)
		mu.Lock()
		results = append(results, err)
		if err != nil && strings.Contains(err.Error(), "OptimisticConcurrencyException") {
			concurrencyError = err
		}
		mu.Unlock()
	}()

	// Give both goroutines a moment to reach the barrier
	time.Sleep(10 * time.Millisecond)

	// Signal both operations to start simultaneously
	close(startBarrier)

	// Wait for both operations to complete
	wg.Wait()

	// Debug logging
	t.Logf("Operation 1 result: %v", results[0])
	t.Logf("Operation 2 result: %v", results[1])

	// One operation should succeed, one should fail with OptimisticConcurrencyException
	var successCount, failureCount int

	for i, err := range results {
		if err == nil {
			successCount++
			t.Logf("Operation %d: SUCCESS", i+1)
		} else {
			failureCount++
			t.Logf("Operation %d: FAILED with error: %v", i+1, err)
		}
	}

	t.Logf("Final counts - Success: %d, Failure: %d", successCount, failureCount)

	// Assertions
	assert.Equal(t, 1, successCount, "Exactly one save operation should succeed")
	assert.Equal(t, 1, failureCount, "Exactly one save operation should fail")
	assert.NotNil(t, concurrencyError, "There should be a concurrency error")
	if concurrencyError != nil {
		assert.Contains(t, concurrencyError.Error(), "OptimisticConcurrencyException", "The error should be an OptimisticConcurrencyException")
	}
}

func TestGetEventsWithCriteria(t *testing.T) {
	container, err := setupTestContainer(t)
	require.NoError(t, err)
	defer func() {
		if err := container.container.Terminate(context.Background()); err != nil {
			t.Logf("Failed to terminate container: %v", err)
		}
	}()

	db, err := setupTestDatabase(t, container)
	require.NoError(t, err)
	defer db.Close()

	logger, err := logging.ZapLogger("debug")
	require.NoError(t, err)

	mapping := map[string]config.BoundaryToPostgresSchemaMapping{
		"test_boundary": {
			Boundary: "test_boundary",
			Schema:   "public",
		},
	}

	saveEvents := NewPostgresSaveEvents(t.Context(), db, logger, mapping)
	getEvents := NewPostgresGetEvents(db, logger, mapping)

	// Save events with different tags
	events1 := []orisun.EventWithMapTags{
		{
			EventType: "TestEvent",
			Data:      "{\"key\": \"key\", \"value\": \"value1\"}",
			Metadata:  "{\"tags\": [{\"key\": \"key\", \"value\": \"value1\"}]}",
		},
	}

	tranId, _, err := saveEvents.Save(
		t.Context(),
		events1,
		"test_boundary", nil,
	)
	require.NoError(t, err)

	events2 := []orisun.EventWithMapTags{
		{
			EventType: "TestEvent",
			Data:      "{\"key\": \"value2\"}",
			Metadata:  "{}",
		},
	}

	_, err = strconv.ParseInt(tranId, 10, 64)

	if err != nil {
		fmt.Printf("Error converting string to int64: %v\n", err)
		return
	}
	matchingTranID, matchingGlobalID, err := saveEvents.Save(
		t.Context(),
		events2,
		"test_boundary", nil,
	)
	require.NoError(t, err)
	matchingCommit, err := strconv.ParseInt(matchingTranID, 10, 64)
	require.NoError(t, err)

	// Test filtering by tag criteria
	resp, err := getEvents.GetBatch(
		t.Context(),
		&orisun.GetEventsRequest{
			Boundary:  "test_boundary",
			Direction: orisun.Direction_ASC,
			Count:     10,
			Query: &orisun.Query{
				Criteria: []*orisun.Criterion{
					{
						Tags: []*orisun.Tag{
							{Key: "key", Value: "value2"},
						},
					},
				},
			},
		},
	)

	assert.NoError(t, err)
	assert.Len(t, resp, 1, "Expected to find one event with tag key=value2")
	if len(resp) > 0 {
		requirePosition(t, resp[0], matchingCommit, matchingGlobalID)
	}
}

func TestGetEventsByGlobalPosition(t *testing.T) {
	container, err := setupTestContainer(t)
	require.NoError(t, err)
	defer func() {
		if err := container.container.Terminate(context.Background()); err != nil {
			t.Logf("Failed to terminate container: %v", err)
		}
	}()

	db, err := setupTestDatabase(t, container)
	require.NoError(t, err)
	defer db.Close()

	logger, err := logging.ZapLogger("debug")
	require.NoError(t, err)

	mapping := map[string]config.BoundaryToPostgresSchemaMapping{
		"test_boundary": {
			Boundary: "test_boundary",
			Schema:   "public",
		},
	}

	saveEvents := NewPostgresSaveEvents(t.Context(), db, logger, mapping)
	getEvents := NewPostgresGetEvents(db, logger, mapping)
	ctx := t.Context()

	// Save multiple events to get different global positions
	var globalPositions []int64
	var transactionIDs []string
	for i := range 5 {

		events := []orisun.EventWithMapTags{
			{
				EventType: "TestEvent",
				Data:      fmt.Sprintf("{\"index\": %d}", i),
			},
		}

		transactionID, globalPos, err := saveEvents.Save(
			ctx,
			events,
			"test_boundary", nil,
		)
		require.NoError(t, err)
		globalPositions = append(globalPositions, globalPos)
		transactionIDs = append(transactionIDs, transactionID)
		_, err = strconv.ParseInt(transactionID, 10, 64)
		require.NoError(t, err)
	}

	// Get events after the second event's global position
	// Position requires actual transaction_id and global_id from the saved events
	transactionIDInt, _ := strconv.ParseInt(transactionIDs[2], 10, 64)
	resp, err := getEvents.GetBatch(ctx, &orisun.GetEventsRequest{
		Boundary:  "test_boundary",
		Direction: orisun.Direction_ASC,
		Count:     10,
		FromPosition: &orisun.Position{
			CommitPosition:  transactionIDInt,   // actual transaction_id
			PreparePosition: globalPositions[2], // actual global_id
		},
	})

	assert.NoError(t, err)
	assert.GreaterOrEqual(t, len(resp), 3) // Should get at least events 2, 3, and 4

	for i, event := range resp {
		expectedIndex := i + 2
		var data map[string]any
		require.NoError(t, json.Unmarshal([]byte(event.Data), &data))
		assert.Equal(t, float64(expectedIndex), data["index"])
		assert.NotContains(t, data, "__eventType")
	}
}

func TestPagination(t *testing.T) {
	container, err := setupTestContainer(t)
	require.NoError(t, err)
	defer func() {
		if err := container.container.Terminate(context.Background()); err != nil {
			t.Logf("Failed to terminate container: %v", err)
		}
	}()

	db, err := setupTestDatabase(t, container)
	require.NoError(t, err)
	defer db.Close()

	logger, err := logging.ZapLogger("debug")
	require.NoError(t, err)

	mapping := map[string]config.BoundaryToPostgresSchemaMapping{
		"test_boundary": {
			Boundary: "test_boundary",
			Schema:   "public",
		},
	}

	saveEvents := NewPostgresSaveEvents(t.Context(), db, logger, mapping)
	getEvents := NewPostgresGetEvents(db, logger, mapping)
	ctx := t.Context()

	// Save 10 events
	for i := range 10 {

		events := []orisun.EventWithMapTags{
			{
				EventType: "TestEvent",
				Data:      fmt.Sprintf("{\"index\": %d}", i),
			},
		}

		transactionID, _, err := saveEvents.Save(
			ctx,
			events,
			"test_boundary", nil,
		)
		require.NoError(t, err)
		_, err = strconv.ParseInt(transactionID, 10, 64)
		require.NoError(t, err)
	}

	// Get first page (3 events)
	resp1, err := getEvents.GetBatch(ctx, &orisun.GetEventsRequest{
		Boundary:  "test_boundary",
		Direction: orisun.Direction_ASC,
		Count:     3,
	})

	assert.NoError(t, err)
	assert.Len(t, resp1, 3)

	// Get second page (3 events) using composite position of last from page 1
	lastPos := resp1[len(resp1)-1]
	resp2, err := getEvents.GetBatch(ctx, &orisun.GetEventsRequest{
		Boundary:  "test_boundary",
		Direction: orisun.Direction_ASC,
		Count:     3,
		FromPosition: &orisun.Position{
			CommitPosition:  lastPos.CommitPosition,
			PreparePosition: lastPos.PreparePosition,
		},
	})

	assert.NoError(t, err)
	assert.Len(t, resp2, 3)

	// Verify the events are different between pages
	position := func(event orisun.ReadEvent) orisun.Position {
		return orisun.Position{CommitPosition: event.CommitPosition, PreparePosition: event.PreparePosition}
	}
	assert.NotEqual(t, position(resp1[0]), position(resp2[0]))
	assert.NotEqual(t, position(resp1[1]), position(resp2[1]))
	assert.NotEqual(t, position(resp1[2]), position(resp2[2]))
}

func TestDirectionOrdering(t *testing.T) {
	container, err := setupTestContainer(t)
	require.NoError(t, err)
	defer func() {
		if err := container.container.Terminate(context.Background()); err != nil {
			t.Logf("Failed to terminate container: %v", err)
		}
	}()

	db, err := setupTestDatabase(t, container)
	require.NoError(t, err)
	defer db.Close()

	logger, err := logging.ZapLogger("debug")
	require.NoError(t, err)

	mapping := map[string]config.BoundaryToPostgresSchemaMapping{
		"test_boundary": {
			Boundary: "test_boundary",
			Schema:   "public",
		},
	}

	saveEvents := NewPostgresSaveEvents(t.Context(), db, logger, mapping)
	getEvents := NewPostgresGetEvents(db, logger, mapping)
	ctx := t.Context()

	// Save 5 events
	for i := range 5 {

		events := []orisun.EventWithMapTags{
			{
				EventType: "TestEvent",
				Data:      fmt.Sprintf("{\"index\": %d}", i),
			},
		}

		transactionID, _, err := saveEvents.Save(
			ctx,
			events,
			"test_boundary", nil,
		)
		require.NoError(t, err)
		_, err = strconv.ParseInt(transactionID, 10, 64)
		require.NoError(t, err)
	}

	// Get events in ascending order
	respAsc, err := getEvents.GetBatch(ctx, &orisun.GetEventsRequest{
		Boundary:  "test_boundary",
		Direction: orisun.Direction_ASC,
		Count:     10,
	})

	assert.NoError(t, err)
	assert.Len(t, respAsc, 5)

	// Get events in descending order
	respDesc, err := getEvents.GetBatch(ctx, &orisun.GetEventsRequest{
		Boundary:  "test_boundary",
		Direction: orisun.Direction_DESC,
		Count:     10,
	})

	assert.NoError(t, err)
	assert.Len(t, respDesc, 5)

	// Verify the order is reversed
	for i := range 5 {
		assert.Equal(t, respAsc[i].Data, respDesc[4-i].Data)
		assert.Equal(t, respAsc[i].CommitPosition, respDesc[4-i].CommitPosition)
		assert.Equal(t, respAsc[i].PreparePosition, respDesc[4-i].PreparePosition)
	}
}

func TestCreateAndDropBoundaryIndex(t *testing.T) {
	container, err := setupTestContainer(t)
	require.NoError(t, err)
	defer func() {
		if err := container.container.Terminate(context.Background()); err != nil {
			t.Logf("Failed to terminate container: %v", err)
		}
	}()

	db, err := setupTestDatabase(t, container)
	require.NoError(t, err)
	defer db.Close()

	logger, err := logging.ZapLogger("debug")
	require.NoError(t, err)

	mapping := map[string]config.BoundaryToPostgresSchemaMapping{
		"test_boundary": {
			Boundary: "test_boundary",
			Schema:   "public",
		},
	}

	adminDB := NewPostgresAdminDB(db, logger, "public", "test_boundary", mapping)
	ctx := t.Context()

	indexExists := func(indexName string) bool {
		var exists bool
		err := db.QueryRowContext(ctx,
			"SELECT EXISTS(SELECT 1 FROM pg_indexes WHERE schemaname = 'public' AND indexname = $1)",
			indexName,
		).Scan(&exists)
		require.NoError(t, err)
		return exists
	}
	indexValidity := func(indexName string) (bool, bool) {
		var valid bool
		err := db.QueryRowContext(ctx, `
			SELECT i.indisvalid
			FROM pg_catalog.pg_index AS i
			JOIN pg_catalog.pg_class AS c ON c.oid = i.indexrelid
			JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
			WHERE n.nspname = 'public' AND c.relname = $1
		`, indexName).Scan(&valid)
		if errors.Is(err, sql.ErrNoRows) {
			return false, false
		}
		require.NoError(t, err)
		return true, valid
	}

	t.Run("catalog installation upgrades the boundary before registration", func(t *testing.T) {
		// Simulate a boundary created by a version before index metadata was
		// introduced. Catalog replay must run the current initializer before
		// exposing the boundary to SQL adapters.
		_, err := db.ExecContext(
			ctx,
			"DROP TABLE public.test_boundary_orisun_boundary_index_metadata",
		)
		require.NoError(t, err)

		registry := NewBoundaryRegistry(nil)
		provisioner := NewPostgresBoundaryProvisioner(db, registry)
		definition := boundarymodel.Definition{
			Name: "test_boundary",
			Placement: boundarymodel.Placement{
				Backend:   "postgres",
				Namespace: "public",
			},
		}
		require.NoError(t, provisioner.InstallBoundary(ctx, definition))

		entry, found := registry.lookup("test_boundary")
		require.True(t, found)
		require.Equal(t, "public", entry.mapping.Schema)

		upgradedAdminDB := NewPostgresAdminDBWithRegistry(
			db,
			logger,
			"public",
			"test_boundary",
			registry,
		)
		require.NoError(t, upgradedAdminDB.CreateBoundaryIndex(
			ctx,
			"test_boundary",
			"after_upgrade",
			[]common.IndexField{{JsonKey: "user_id", ValueType: "text"}},
			nil,
			"",
		))
		require.NoError(t, upgradedAdminDB.DropBoundaryIndex(ctx, "test_boundary", "after_upgrade"))
	})

	t.Run("single field text index", func(t *testing.T) {
		err := adminDB.CreateBoundaryIndex(ctx, "test_boundary", "user_id", []common.IndexField{
			{JsonKey: "user_id", ValueType: "text"},
		}, nil, "")
		require.NoError(t, err)
		assert.True(t, indexExists("test_boundary_user_id_idx"), "index should exist after creation")

		indexes, err := adminDB.ListBoundaryIndexes(ctx, "test_boundary")
		require.NoError(t, err)
		require.Len(t, indexes, 1)
		assert.Equal(t, "user_id", indexes[0].Name)
		assert.Equal(t, orisun.BoundaryIndexStateReady, indexes[0].State)
		require.Len(t, indexes[0].Fields, 1)
		assert.Equal(t, "user_id", indexes[0].Fields[0].JsonKey)

		index, err := adminDB.GetBoundaryIndex(ctx, "test_boundary", "user_id")
		require.NoError(t, err)
		assert.Equal(t, common.CombinatorAND, index.Combinator)

		err = adminDB.DropBoundaryIndex(ctx, "test_boundary", "user_id")
		require.NoError(t, err)
		assert.False(t, indexExists("test_boundary_user_id_idx"), "index should be gone after drop")
		_, err = adminDB.GetBoundaryIndex(ctx, "test_boundary", "user_id")
		assert.Equal(t, statuscode.NotFound, statuscode.CodeOf(err))
	})

	t.Run("composite index", func(t *testing.T) {
		err := adminDB.CreateBoundaryIndex(ctx, "test_boundary", "cat_prio", []common.IndexField{
			{JsonKey: "category", ValueType: "text"},
			{JsonKey: "priority", ValueType: "text"},
		}, nil, "")
		require.NoError(t, err)
		assert.True(t, indexExists("test_boundary_cat_prio_idx"))

		require.NoError(t, adminDB.DropBoundaryIndex(ctx, "test_boundary", "cat_prio"))
		assert.False(t, indexExists("test_boundary_cat_prio_idx"))
	})

	t.Run("partial index with condition", func(t *testing.T) {
		err := adminDB.CreateBoundaryIndex(ctx, "test_boundary", "placed_amount", []common.IndexField{
			{JsonKey: "amount", ValueType: "numeric"},
		}, []common.IndexCondition{
			{Key: "__eventType", Operator: "=", Value: "OrderPlaced"},
		}, common.CombinatorAND)
		require.NoError(t, err)
		assert.True(t, indexExists("test_boundary_placed_amount_idx"))

		require.NoError(t, adminDB.DropBoundaryIndex(ctx, "test_boundary", "placed_amount"))
		assert.False(t, indexExists("test_boundary_placed_amount_idx"))
	})

	t.Run("failed concurrent build drops invalid index and retries cleanly", func(t *testing.T) {
		_, err = db.ExecContext(ctx, `INSERT INTO public.test_boundary_orisun_es_write(write_id,consistency) VALUES(0,'[]')`)
		require.NoError(t, err)

		_, err := db.ExecContext(ctx, `
			INSERT INTO public.test_boundary_orisun_es_event
				(global_id, transaction_id, write_id, date_created, event_type, metadata, data)
			VALUES (0, 1, 0, '2026-10-09T00:00:00Z', 'Created', '{}', '{"amount":"not-a-number"}')
		`)
		require.NoError(t, err)

		fields := []common.IndexField{{JsonKey: "amount", ValueType: "numeric"}}
		err = adminDB.CreateBoundaryIndex(
			ctx,
			"test_boundary",
			"invalid_amount",
			fields,
			nil,
			"",
		)
		require.Error(t, err)
		exists, valid := indexValidity("test_boundary_invalid_amount_idx")
		assert.False(t, exists, "failed build should not leave a physical index")
		assert.False(t, valid)

		index, err := adminDB.GetBoundaryIndex(ctx, "test_boundary", "invalid_amount")
		require.NoError(t, err)
		assert.Equal(t, orisun.BoundaryIndexStateBuilding, index.State)

		_, err = db.ExecContext(ctx, `
			CREATE INDEX CONCURRENTLY test_boundary_invalid_amount_idx
			ON public.test_boundary_orisun_es_event
			USING btree (((data->>'amount')::numeric), global_id DESC)
		`)
		require.Error(t, err)
		exists, valid = indexValidity("test_boundary_invalid_amount_idx")
		assert.True(t, exists, "direct failed build should leave an invalid index for retry recovery")
		assert.False(t, valid)

		_, err = db.ExecContext(
			ctx,
			"DELETE FROM public.test_boundary_orisun_es_event WHERE global_id = 0",
		)
		require.NoError(t, err)
		require.NoError(t, adminDB.CreateBoundaryIndex(
			ctx,
			"test_boundary",
			"invalid_amount",
			fields,
			nil,
			"",
		))
		exists, valid = indexValidity("test_boundary_invalid_amount_idx")
		assert.True(t, exists)
		assert.True(t, valid)

		index, err = adminDB.GetBoundaryIndex(ctx, "test_boundary", "invalid_amount")
		require.NoError(t, err)
		assert.Equal(t, orisun.BoundaryIndexStateReady, index.State)
		require.NoError(t, adminDB.DropBoundaryIndex(ctx, "test_boundary", "invalid_amount"))
	})

	t.Run("unknown boundary returns error", func(t *testing.T) {
		err := adminDB.CreateBoundaryIndex(ctx, "nonexistent", "idx", []common.IndexField{
			{JsonKey: "id", ValueType: "text"},
		}, nil, "")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "unknown boundary")
	})

	t.Run("no fields returns error", func(t *testing.T) {
		err := adminDB.CreateBoundaryIndex(ctx, "test_boundary", "empty", nil, nil, "")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "at least one field")
	})

	t.Run("invalid operator returns error", func(t *testing.T) {
		err := adminDB.CreateBoundaryIndex(ctx, "test_boundary", "bad_op", []common.IndexField{
			{JsonKey: "id", ValueType: "text"},
		}, []common.IndexCondition{
			{Key: "__eventType", Operator: "LIKE", Value: "Order%"},
		}, "")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "invalid operator")
	})

	t.Run("invalid combinator returns error", func(t *testing.T) {
		err := adminDB.CreateBoundaryIndex(ctx, "test_boundary", "bad_comb", []common.IndexField{
			{JsonKey: "id", ValueType: "text"},
		}, []common.IndexCondition{
			{Key: "__eventType", Operator: "=", Value: "Placed"},
		}, "XOR")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "invalid combinator")
	})

	t.Run("drop unknown boundary returns error", func(t *testing.T) {
		err := adminDB.DropBoundaryIndex(ctx, "nonexistent", "idx")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "unknown boundary")
	})
}

func TestComplexTagQueries(t *testing.T) {
	container, err := setupTestContainer(t)
	require.NoError(t, err)
	defer func() {
		if err := container.container.Terminate(context.Background()); err != nil {
			t.Logf("Failed to terminate container: %v", err)
		}
	}()

	db, err := setupTestDatabase(t, container)
	require.NoError(t, err)
	defer db.Close()

	logger, err := logging.ZapLogger("debug")
	require.NoError(t, err)

	mapping := map[string]config.BoundaryToPostgresSchemaMapping{
		"test_boundary": {
			Boundary: "test_boundary",
			Schema:   "public",
		},
	}

	saveEvents := NewPostgresSaveEvents(t.Context(), db, logger, mapping)
	getEvents := NewPostgresGetEvents(db, logger, mapping)
	ctx := t.Context()

	// Save events with different tag combinations

	// Event 1: category=A, priority=high, region=east
	events1 := []orisun.EventWithMapTags{
		{
			EventType: "TestEvent",
			Data:      "{\"data\": \"event1\", \"category\": \"A\", \"priority\": \"high\", \"region\": \"east\"}",
		},
	}
	transactionID, _, err := saveEvents.Save(
		ctx,
		events1,
		"test_boundary", nil,
	)
	require.NoError(t, err)
	_, err = strconv.ParseInt(transactionID, 10, 64)
	require.NoError(t, err)

	// Event 2: category=A, priority=low, region=west
	events2 := []orisun.EventWithMapTags{
		{
			EventType: "TestEvent",
			Data:      "{\"data\": \"event2\", \"category\": \"A\", \"priority\": \"low\", \"region\": \"west\"}",
		},
	}
	transactionID, _, err = saveEvents.Save(
		ctx,
		events2,
		"test_boundary", nil,
	)
	require.NoError(t, err)
	_, err = strconv.ParseInt(transactionID, 10, 64)
	require.NoError(t, err)

	// Event 3: category=B, priority=high, region=east
	events3 := []orisun.EventWithMapTags{
		{
			EventType: "TestEvent",
			Data:      "{\"data\": \"event3\", \"category\": \"B\", \"priority\": \"high\", \"region\": \"east\"}",
		},
	}
	transactionID, _, err = saveEvents.Save(
		ctx,
		events3,
		"test_boundary", nil,
	)
	require.NoError(t, err)
	_, err = strconv.ParseInt(transactionID, 10, 64)
	require.NoError(t, err)

	// Event 4: category=B, priority=low, region=west
	events4 := []orisun.EventWithMapTags{
		{
			EventType: "TestEvent",
			Data:      "{\"data\": \"event4\", \"category\": \"B\", \"priority\": \"low\", \"region\": \"west\"}",
		},
	}
	_, _, err = saveEvents.Save(
		ctx,
		events4,
		"test_boundary", nil,
	)
	require.NoError(t, err)

	// Test 1: OR query - category A OR category B with priority high
	resp1, err := getEvents.GetBatch(ctx, &orisun.GetEventsRequest{
		Boundary:  "test_boundary",
		Direction: orisun.Direction_ASC,
		Count:     10,
		Query: &orisun.Query{
			Criteria: []*orisun.Criterion{
				{
					Tags: []*orisun.Tag{
						{Key: "category", Value: "A"},
						{Key: "priority", Value: "high"},
					},
				},
				{
					Tags: []*orisun.Tag{
						{Key: "category", Value: "B"},
						{Key: "priority", Value: "high"},
					},
				},
			},
		},
	})

	assert.NoError(t, err)
	assert.Len(t, resp1, 2, "The query should return 0 events as the tags are in metadata, not in data")

	// Test 2: AND query - region east
	resp2, err := getEvents.GetBatch(ctx, &orisun.GetEventsRequest{
		Boundary:  "test_boundary",
		Direction: orisun.Direction_ASC,
		Count:     10,
		Query: &orisun.Query{
			Criteria: []*orisun.Criterion{
				{
					Tags: []*orisun.Tag{
						{Key: "region", Value: "east"},
					},
				},
			},
		},
	})

	assert.NoError(t, err)
	assert.Len(t, resp2, 2, "The query should return 0 events as the tags are in metadata, not in data")

	// Test 3: Complex query - (category A AND region west) OR (category B AND priority high)
	resp3, err := getEvents.GetBatch(ctx, &orisun.GetEventsRequest{
		Boundary:  "test_boundary",
		Direction: orisun.Direction_ASC,
		Count:     10,
		Query: &orisun.Query{
			Criteria: []*orisun.Criterion{
				{
					Tags: []*orisun.Tag{
						{Key: "category", Value: "A"},
						{Key: "region", Value: "west"},
					},
				},
				{
					Tags: []*orisun.Tag{
						{Key: "category", Value: "B"},
						{Key: "priority", Value: "high"},
					},
				},
			},
		},
	})

	assert.NoError(t, err)
	assert.Len(t, resp3, 2, "The query should return 0 events as the tags are in metadata, not in data")
}
