package sqlite

import (
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/stretchr/testify/require"
	"zombiezen.com/go/sqlite"
	"zombiezen.com/go/sqlite/sqlitex"
)

func TestLatestCriteriaPositionMatchesOrderedReads(t *testing.T) {
	saver, pool, cleanup := newGCTestSaver(t)
	defer cleanup()
	events := []orisun.EventWithMapTags{
		mustEvent(t, "Fact", map[string]any{"ref": "first", "context": "a", "value": 42, "nested": map[string]any{"a": 1}}, nil),
		mustEvent(t, "Fact", map[string]any{"reference": "b", "value": true, "quoted'key": "it's"}, nil),
		mustEvent(t, "Other", map[string]any{"value": nil}, nil),
	}
	_, _, err := saver.Save(t.Context(), events, gcBoundary, nil)
	require.NoError(t, err)
	criterion := func(key, value string) orisun.ReadCriterion {
		return gcReadCriterion(orisun.ReadTag{Key: key, Value: value})
	}
	cases := [][]orisun.ReadCriterion{
		{criterion("context", "a"), criterion("reference", "b")},
		{criterion("reference", "b"), criterion("context", "a")},
		{criterion("missing", "x"), criterion("context", "a")},
		{criterion("missing", "x"), criterion("value", "null")},
		{criterion("value", "42"), criterion("value", "true")},
		{criterion("nested", `{"a":1}`), criterion("quoted'key", "it's")},
		{criterion("ref", "first"), criterion("__preparePosition", "2")},
		{criterion("__commitPosition", "3"), criterion("__writeId", "3:3")},
		{criterion("__eventType", "Other"), criterion("context", "a")},
		{criterion("context", "a"), criterion("context", "a")},
		{criterion("reference", "b"), gcReadCriterion(orisun.ReadTag{Key: "reference", Value: "b"}, orisun.ReadTag{Key: "unindexed", Value: "missing"})},
		{gcReadCriterion(orisun.ReadTag{Key: "reference", Value: "b"}, orisun.ReadTag{Key: "unindexed", Value: "missing"}), criterion("reference", "b")},
		{gcReadCriterion(orisun.ReadTag{Key: "reference", Value: "other"}, orisun.ReadTag{Key: "value", Value: "true"}), criterion("reference", "b")},
	}
	getter := NewSqliteGetEvents(map[string]*BoundaryPools{gcBoundary: pool}, saver.logger)
	admin := NewSqliteAdminDB(map[string]*BoundaryPools{gcBoundary: pool}, gcBoundary, saver.logger)
	for _, indexed := range []bool{false, true} {
		if indexed {
			for _, key := range []string{"context", "reference"} {
				require.NoError(t, admin.CreateBoundaryIndex(t.Context(), gcBoundary, key, []orisun.BoundaryIndexField{{JsonKey: key, ValueType: "text"}}, []orisun.BoundaryIndexCondition{{Key: "__eventType", Operator: "=", Value: "Fact"}}, "AND"))
			}
		}
		for _, criteria := range cases {
			query := &orisun.Query{}
			for _, c := range criteria {
				cquery := &orisun.Criterion{}
				for _, tag := range c.Tags {
					cquery.Tags = append(cquery.Tags, &orisun.Tag{Key: tag.Key, Value: tag.Value})
				}
				query.Criteria = append(query.Criteria, cquery)
			}
			rows, err := getter.GetBatch(t.Context(), &orisun.GetEventsRequest{Boundary: gcBoundary, Query: query, Direction: orisun.Direction_DESC, Count: 1})
			require.NoError(t, err)
			expected := orisun.NotExistsPosition()
			if len(rows) > 0 {
				expected = orisun.Position{CommitPosition: rows[0].CommitPosition, PreparePosition: rows[0].PreparePosition}
			}
			conn, err := pool.Write.Take(t.Context())
			require.NoError(t, err)
			tx, gid, err := latestCriteriaPosition(conn, criteria)
			pool.Write.Put(conn)
			require.NoError(t, err)
			require.Equal(t, expected, orisun.Position{CommitPosition: tx, PreparePosition: gid}, "indexed=%v criteria=%v", indexed, criteria)
		}
	}
	// Both OR branches must retain their partial-index access and avoid sorting
	// the event history. Their literals are part of the index predicate.
	criteria := []orisun.ReadCriterion{
		gcReadCriterion(orisun.ReadTag{Key: "__eventType", Value: "Fact"}, orisun.ReadTag{Key: "context", Value: "a"}),
		gcReadCriterion(orisun.ReadTag{Key: "__eventType", Value: "Fact"}, orisun.ReadTag{Key: "reference", Value: "absent"}),
	}
	queries, err := latestCriteriaQueries(criteria)
	require.NoError(t, err)
	conn, err := pool.Write.Take(t.Context())
	require.NoError(t, err)
	defer pool.Write.Put(conn)
	for i, query := range queries {
		var plan []string
		require.NoError(t, sqlitex.ExecuteTransient(conn, "EXPLAIN QUERY PLAN "+query, &sqlitex.ExecOptions{ResultFunc: func(stmt *sqlite.Stmt) error { plan = append(plan, stmt.ColumnText(3)); return nil }}))
		require.Contains(t, strings.Join(plan, "\n"), []string{"context", "reference"}[i]+"_idx")
		require.NotContains(t, strings.Join(plan, "\n"), "TEMP B-TREE")
	}
}

func TestRedundantCriteriaDoNotSuppressValidation(t *testing.T) {
	saver, pool, cleanup := newGCTestSaver(t)
	defer cleanup()
	broad := gcReadCriterion(orisun.ReadTag{Key: "tenant", Value: "a"})
	invalid := gcReadCriterion(orisun.ReadTag{Key: "tenant", Value: "a"}, orisun.ReadTag{Key: "bad", Value: "invalid\x00value"})
	for _, criteria := range [][]orisun.ReadCriterion{{broad, invalid}, {invalid, broad}} {
		req := sequenceRequest(t, "Rejected")
		req.consistency = gcConsistency(orisun.NotExistsPosition(), criteria...)
		_, _, err := saver.SavePrepared(t.Context(), req.inserts, gcBoundary, req.consistency)
		require.Equal(t, statuscode.InvalidArgument, statuscode.CodeOf(err))
	}
	require.EqualValues(t, 1, readSeqNextID(t, pool))
}

func TestPreparedConsistencyChecksPreserveOrderAndSnapshot(t *testing.T) {
	saver, pool, cleanup := newGCTestSaver(t)
	defer cleanup()
	seed := sequenceRequest(t, "Seed")
	saver.runTestFlush(gcBoundary, pool, []*sqliteTestRequest{seed})
	require.NoError(t, (<-seed.result).err)

	conflict := gcConsistency(orisun.NotExistsPosition(), gcReadCriterion(orisun.ReadTag{Key: "__eventType", Value: "Seed"}))[0]
	invalid := orisun.ConsistencyCheck{Position: orisun.NotExistsPosition(), Criteria: []orisun.ReadCriterion{gcReadCriterion(orisun.ReadTag{Key: "bad", Value: "invalid\x00value"})}}
	for _, tc := range []struct {
		checks []orisun.ConsistencyCheck
		code   statuscode.Code
	}{
		{[]orisun.ConsistencyCheck{conflict, invalid}, statuscode.AlreadyExists},
		{[]orisun.ConsistencyCheck{invalid, conflict}, statuscode.InvalidArgument},
	} {
		req := sequenceRequest(t, "Rejected")
		req.preparedChecks = prepareConsistencyChecks(tc.checks)
		saver.runTestFlush(gcBoundary, pool, []*sqliteTestRequest{req})
		require.Equal(t, tc.code, statuscode.CodeOf((<-req.result).err))
	}
	require.EqualValues(t, 2, readSeqNextID(t, pool))

	checks := gcConsistency(orisun.NotExistsPosition(), gcReadCriterion(orisun.ReadTag{Key: "tenant", Value: "original"}))
	prepared := prepareConsistencyChecks(checks)
	before := append([]string(nil), prepared[0].queries...)
	checks[0].Criteria[0].Tags[0].Value = "changed"
	checks[0].Position = orisun.Position{CommitPosition: 99, PreparePosition: 99}
	require.Equal(t, before, prepared[0].queries)
	require.Equal(t, orisun.NotExistsPosition(), prepared[0].position)
}

// Envelope fields moved to columns, but criteria keep JSON-field semantics:
// positions compare as text for equality and as exact numbers for ranges.
func TestEnvelopeCriteriaKeepFieldSemantics(t *testing.T) {
	saver, getter, _, cleanup := setupBenchmarkPools(t)
	defer cleanup()
	ctx := t.Context()
	// Saves accept only metadata objects, but older releases stored any JSON value.
	for i, event := range []orisun.PreparedEvent{
		{EventType: "Alpha", DataJSON: `{"k":"v"}`, MetadataJSON: `{"tier":"gold"}`},
		{EventType: "Beta", DataJSON: `{"k":"v"}`, MetadataJSON: `"plain"`},
		{EventType: "Gamma", DataJSON: `{"k":"v"}`, MetadataJSON: `7`},
	} {
		_, gid, err := saver.SavePrepared(ctx, orisun.PreparedEventBatch{event}, benchBoundary, nil)
		require.NoError(t, err)
		require.EqualValues(t, i+1, gid)
	}
	cases := []struct {
		key, op, value string
		want           []string
	}{
		{"__eventType", "", "Gamma", []string{"c"}},
		{"__eventType", "ne", "Beta", []string{"a", "c"}},
		{"__eventType", "gt", "Alpha", []string{"b", "c"}},
		{"__eventType", "lte", "Beta", []string{"a", "b"}},
		{"__preparePosition", "", "2", []string{"b"}},
		{"__preparePosition", "", "2.0", nil},
		{"__preparePosition", "gt", "1", []string{"b", "c"}},
		{"__preparePosition", "lt", "2.5", []string{"a", "b"}},
		{"__preparePosition", "gt", "not-a-number", nil},
		{"__commitPosition", "gte", "3", []string{"c"}},
		{"__writeId", "", "2:2", []string{"b"}},
		{"__writeId", "gt", "2:2", []string{"c"}},
		{"__metadata", "", `{"tier":"gold"}`, []string{"a"}},
		{"__metadata", "", "plain", []string{"b"}},
		{"__metadata", "", "7", []string{"c"}},
		{"__metadata", "gte", "7", []string{"b", "c"}},
		{"__metadata", "gt", "a", []string{"b"}},
		{"__unknown", "", "x", nil},
		{"__eventType", "", "x' OR '1'='1", nil},
	}
	for _, tc := range cases {
		t.Run(tc.key+" "+tc.op+" "+tc.value, func(t *testing.T) {
			batch, err := getter.GetBatch(ctx, &orisun.GetEventsRequest{Boundary: benchBoundary, Direction: orisun.Direction_ASC, Count: 10, Query: &orisun.Query{Criteria: []*orisun.Criterion{{Tags: []*orisun.Tag{{Key: tc.key, Value: tc.value, Operator: tc.op}}}}}})
			require.NoError(t, err)
			// Fixtures were saved one per write at prepare positions 1, 2, 3.
			labels := map[int64]string{1: "a", 2: "b", 3: "c"}
			var got []string
			for _, event := range batch {
				got = append(got, labels[event.PreparePosition])
			}
			require.Equal(t, tc.want, got)
		})
	}
	first, err := getter.GetBatch(ctx, &orisun.GetEventsRequest{Boundary: benchBoundary, Direction: orisun.Direction_ASC, Count: 1})
	require.NoError(t, err)
	require.Equal(t, `{"k":"v"}`, first[0].Data)
	require.Equal(t, `{"tier":"gold"}`, first[0].Metadata)
	require.Equal(t, "1:1", first[0].WriteId)
}

// Position reads seek the table by rowid, and filtered reads seek an index whose
// entries already end in the rowid. Neither may sort or walk skipped history.
func TestPositionOrderReadsUseIndex(t *testing.T) {
	_, pool, cleanup := newGCTestSaver(t)
	defer cleanup()
	conn, err := pool.Write.Take(t.Context())
	require.NoError(t, err)
	defer pool.Write.Put(conn)
	ddl, _, err := buildSQLiteBoundaryIndexDDL("scope", []orisun.BoundaryIndexField{{JsonKey: "scope", ValueType: "text"}}, nil, "")
	require.NoError(t, err)
	require.NoError(t, sqlitex.ExecuteTransient(conn, ddl, nil))
	criterion := func(key string) string {
		where, err := buildCriteriaSQL([]map[string]any{{key: "x"}})
		require.NoError(t, err)
		return where
	}
	for where, want := range map[string]string{
		"1":                      "SEARCH orisun_es_event USING INTEGER PRIMARY KEY (rowid",
		criterion("scope"):       "USING INDEX scope_idx (<expr>=? AND rowid",
		criterion("__eventType"): "USING INDEX idx_event_type_order (event_type=? AND rowid",
	} {
		for direction, position := range map[string]string{"ASC": fromPositionAscSQL, "DESC": fromPositionDescSQL} {
			query := "SELECT " + eventReadColumns + " FROM orisun_es_event WHERE " + where + " AND " + position + " ORDER BY global_id " + direction + " LIMIT 1"
			plan := ""
			require.NoError(t, sqlitex.ExecuteTransient(conn, "EXPLAIN QUERY PLAN "+query, &sqlitex.ExecOptions{Args: []any{5, 2}, ResultFunc: func(stmt *sqlite.Stmt) error {
				plan += stmt.ColumnText(3) + "\n"
				return nil
			}}))
			require.Contains(t, plan, want, query)
			require.NotContains(t, plan, "TEMP B-TREE", query)
			require.NotContains(t, plan, "SCAN orisun_es_event", query)
		}
	}
}

func TestReadsHonorEveryPositionInBothDirections(t *testing.T) {
	saver, pool, cleanup := newGCTestSaver(t)
	defer cleanup()
	conn, err := pool.Write.Take(t.Context())
	require.NoError(t, err)
	// Older releases numbered commits one above the save's last event.
	require.NoError(t, sqlitex.ExecuteScript(conn, `INSERT INTO orisun_es_event(global_id, transaction_id, event_type, date_created, metadata, data) VALUES
 (0, 1, 'Saved', '2026-10-08T00:00:00Z', '{}', '{}'), (1, 3, 'Saved', '2026-10-08T00:00:00Z', '{}', '{}'), (2, 3, 'Saved', '2026-10-08T00:00:00Z', '{}', '{}')`, nil))
	pool.Write.Put(conn)
	positions := [][2]int64{{1, 0}, {3, 1}, {3, 2}}
	for _, size := range []int{1, 3, 1, 4, 2} {
		batch := make(orisun.PreparedEventBatch, size)
		for i := range batch {
			batch[i] = orisun.PreparedEvent{EventType: "Saved", DataJSON: "{}", MetadataJSON: "{}"}
		}
		_, last, err := saver.SavePrepared(t.Context(), batch, gcBoundary, nil)
		require.NoError(t, err)
		require.EqualValues(t, len(positions)+size-1, last)
		for id := last - int64(size) + 1; id <= last; id++ {
			positions = append(positions, [2]int64{last, id})
		}
	}
	getter := NewSqliteGetEvents(map[string]*BoundaryPools{gcBoundary: pool}, saver.logger)
	after := func(a, b [2]int64) bool { return a[0] > b[0] || a[0] == b[0] && a[1] > b[1] }
	bounds := []int64{math.MinInt64, -1, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, math.MaxInt64}
	for _, commit := range bounds {
		for _, prepare := range bounds {
			from := [2]int64{commit, prepare}
			for _, direction := range []orisun.Direction{orisun.Direction_ASC, orisun.Direction_DESC} {
				for _, query := range []*orisun.Query{nil, {Criteria: []*orisun.Criterion{{Tags: []*orisun.Tag{{Key: "__eventType", Value: "Saved"}}}}}} {
					want := [][2]int64{}
					for _, p := range positions {
						if direction == orisun.Direction_ASC && !after(from, p) {
							want = append(want, p)
						}
						if direction == orisun.Direction_DESC && !after(p, from) {
							want = slices.Insert(want, 0, p)
						}
					}
					events, err := getter.GetBatch(t.Context(), &orisun.GetEventsRequest{Boundary: gcBoundary, Direction: direction, Count: 100, Query: query, FromPosition: &orisun.Position{CommitPosition: commit, PreparePosition: prepare}})
					require.NoError(t, err)
					got := [][2]int64{}
					for _, event := range events {
						got = append(got, [2]int64{event.CommitPosition, event.PreparePosition})
					}
					require.Equal(t, want, got, "%v from %v", direction, from)
				}
			}
		}
	}
}

// Removing event rows by hand must not free positions readers already passed.
func TestAllocationContinuesAfterRemovedEvents(t *testing.T) {
	saver, pool, cleanup := newGCTestSaver(t)
	defer cleanup()
	batch := orisun.PreparedEventBatch{{EventType: "Saved", DataJSON: "{}", MetadataJSON: "{}"}, {EventType: "Saved", DataJSON: "{}", MetadataJSON: "{}"}}
	_, last, err := saver.SavePrepared(t.Context(), batch, gcBoundary, nil)
	require.NoError(t, err)
	require.EqualValues(t, 2, last)
	conn, err := pool.Write.Take(t.Context())
	require.NoError(t, err)
	require.NoError(t, sqlitex.ExecuteTransient(conn, "DELETE FROM orisun_es_event", nil))
	pool.Write.Put(conn)
	_, last, err = saver.SavePrepared(t.Context(), batch, gcBoundary, nil)
	require.NoError(t, err)
	require.EqualValues(t, 4, last)
}
