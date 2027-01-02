package sqlite

import (
	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/orisun"
	"reflect"
	"zombiezen.com/go/sqlite"
	"zombiezen.com/go/sqlite/sqlitex"
)

// The latest position of an OR query is the maximum of its AND criteria's
// latest positions. Separate ordered lookups let every criterion use its own
// (possibly partial) index and stop after one match, without sorting history.
// All lookups run on the writer transaction, including earlier accepted saves.
func latestCriteriaPosition(conn *sqlite.Conn, criteria []orisun.ReadCriterion) (int64, int64, error) {
	queries, err := latestCriteriaQueries(criteria)
	if err != nil {
		return 0, 0, statuscode.Errorf(statuscode.InvalidArgument, "invalid consistency criteria: %v", err)
	}
	return latestPreparedCriteriaPosition(conn, queries)
}

// Execute only inside the writer transaction, including earlier accepted saves.
func latestPreparedCriteriaPosition(conn *sqlite.Conn, queries []latestQuery) (int64, int64, error) {
	latestTx, latestGid := int64(-1), int64(-1)
	for _, query := range queries {
		tx, gid, err := query.run(conn)
		if err != nil {
			return 0, 0, statuscode.Errorf(statuscode.Internal, "ccc check: %v", err)
		}
		if tx > latestTx || (tx == latestTx && gid > latestGid) {
			latestTx, latestGid = tx, gid
		}
	}
	return latestTx, latestGid, nil
}

type criterionLookup struct {
	criterion map[string]any
	query     latestQuery
}

// latestQuery finds the latest event of one criterion.
type latestQuery struct {
	where string // the criterion, without excluding system events
	// hidesSystemEvents means a system event is not a match. Most lookups never
	// meet one, so the exclusion is added only after one is found.
	hidesSystemEvents bool
}

func (q latestQuery) sql(exclude bool) string {
	where := q.where
	if exclude {
		where = "(" + where + ") AND " + visibleEventSQL
	}
	return "SELECT transaction_id, global_id, event_type FROM orisun_es_event WHERE " + where + " ORDER BY global_id DESC LIMIT 1"
}

// run returns -1, -1 if nothing matches.
func (q latestQuery) run(conn *sqlite.Conn) (tx, gid int64, err error) {
	tx, gid = -1, -1
	var system bool
	var prefix [len(orisun.SystemPrefix)]byte
	options := sqlitex.ExecOptions{ResultFunc: func(stmt *sqlite.Stmt) error {
		tx, gid = stmt.ColumnInt64(0), stmt.ColumnInt64(1)
		if q.hidesSystemEvents {
			// Reading only the prefix avoids copying the type.
			system = stmt.ColumnBytes(2, prefix[:]) == len(prefix) && orisun.IsSystemEventType(string(prefix[:]))
		}
		return nil
	}}
	if err = sqlitex.ExecuteTransient(conn, q.sql(false), &options); err == nil && system {
		tx, gid = -1, -1
		err = sqlitex.ExecuteTransient(conn, q.sql(true), &options)
	}
	return tx, gid, err
}

func latestCriteriaQueries(criteria []orisun.ReadCriterion) ([]latestQuery, error) {
	var lookups []criterionLookup
	for _, criterion := range readCriteriaAsList(criteria) {
		// Empty AND objects have always been ignored among nonempty criteria.
		if len(criterion) == 0 {
			continue
		}
		// Render and validate every original criterion before simplification.
		// A redundant clause must not hide an invalid request.
		where, err := renderCriteriaSQL([]map[string]any{criterion}, false)
		if err != nil {
			return nil, err
		}
		lookups = append(lookups, criterionLookup{criterion: criterion, query: latestQuery{where: where, hidesSystemEvents: !orisun.RequiresEventType(criterion)}})
	}
	var queries []latestQuery
	for _, lookup := range minimalCriteria(lookups) {
		queries = append(queries, lookup.query)
	}
	if len(queries) == 0 {
		queries = append(queries, latestQuery{where: "1", hidesSystemEvents: true})
	}
	return queries, nil
}

// Remove redundant AND criteria from a disjunction: A OR (A AND B) is A.
// This also removes duplicate criteria. It avoids proving that a narrower,
// potentially unindexed context has no newer match after its superset was read.
func minimalCriteria(criteria []criterionLookup) []criterionLookup {
	var minimal []criterionLookup
	for _, candidate := range criteria {
		redundant := false
		for _, existing := range minimal {
			if criterionContains(candidate.criterion, existing.criterion) {
				redundant = true
				break
			}
		}
		if redundant {
			continue
		}
		kept := minimal[:0]
		for _, existing := range minimal {
			if !criterionContains(existing.criterion, candidate.criterion) {
				kept = append(kept, existing)
			}
		}
		minimal = append(kept, candidate)
	}
	return minimal
}

func criterionContains(criterion, subset map[string]any) bool {
	if len(subset) > len(criterion) {
		return false
	}
	// Without a type, subset excludes system events that criterion may name.
	if orisun.RequiresEventType(criterion) && !orisun.RequiresEventType(subset) {
		if name, ok := criterion[orisun.EventTypeKey].(string); !ok || orisun.IsSystemEventType(name) {
			return false
		}
	}
	for key, value := range subset {
		if got, ok := criterion[key]; !ok || !reflect.DeepEqual(got, value) {
			return false
		}
	}
	return true
}

// Preparation owns no database state. Preserve check order and defer rendering
// errors until evaluation so an earlier consistency conflict retains precedence.
type preparedConsistencyCheck struct {
	position orisun.Position
	queries  []latestQuery
	err      error
}

func prepareConsistencyChecks(checks []orisun.ConsistencyCheck) []preparedConsistencyCheck {
	if len(checks) == 0 {
		return nil
	}
	prepared := make([]preparedConsistencyCheck, len(checks))
	for i, check := range checks {
		queries, err := latestCriteriaQueries(check.Criteria)
		prepared[i] = preparedConsistencyCheck{position: check.Position, queries: queries, err: err}
	}
	return prepared
}
