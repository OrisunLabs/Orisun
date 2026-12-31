package sqlite

import (
	"context"
	"strings"

	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/OrisunLabs/Orisun/rules"
	"zombiezen.com/go/sqlite"
	"zombiezen.com/go/sqlite/sqlitex"
)

// DryRunRule judges the boundary's history by a proposed $RuleDefined payload
// without saving it. It counts every violation, returns the first limit of
// them, and lists the indexes the rule would lack. One read statement supplies a
// single snapshot of history and never blocks saves on a file-backed boundary.
func (s *SqliteGetEvents) DryRunRule(ctx context.Context, boundary, definition string, limit int) (rules.DryRunResult, error) {
	if limit < 0 {
		return rules.DryRunResult{}, statuscode.New(statuscode.InvalidArgument, "limit cannot be negative")
	}
	rule, err := rules.Parse(definition)
	if err != nil {
		return rules.DryRunResult{}, statuscode.New(statuscode.InvalidArgument, err.Error())
	}
	pool, ok := s.registry.eventPool(boundary)
	if !ok {
		return rules.DryRunResult{}, statuscode.Errorf(statuscode.InvalidArgument, "unknown boundary: %s", boundary)
	}
	run := rules.NewDryRun(rule, limit)
	query, err := dryRunQuery(run)
	if err != nil {
		return rules.DryRunResult{}, statuscode.New(statuscode.InvalidArgument, err.Error())
	}
	conn, err := pool.Read.Take(ctx)
	if err != nil {
		if ctx.Err() != nil {
			err = statuscode.FromContextError(ctx.Err())
		}
		return rules.DryRunResult{}, err
	}
	defer pool.Read.Put(conn)

	values := make([]rules.DryRunValue, len(run.Keys()))
	err = sqlitex.ExecuteTransient(conn, query, &sqlitex.ExecOptions{
		Args: []any{rule.On()},
		ResultFunc: func(stmt *sqlite.Stmt) error {
			for i := range values {
				column := dryRunFixedColumns + i
				values[i] = rules.DryRunValue{Text: stmt.ColumnText(column), Found: !stmt.ColumnIsNull(column)}
			}
			return run.Observe(rules.DryRunEvent{
				Position:  orisun.Position{CommitPosition: stmt.ColumnInt64(0), PreparePosition: stmt.ColumnInt64(1)},
				EventType: stmt.ColumnText(2),
				Data:      stmt.ColumnText(3),
				Values:    values,
			})
		},
	})
	if err != nil {
		if ctx.Err() != nil {
			return rules.DryRunResult{}, statuscode.FromContextError(ctx.Err())
		}
		return rules.DryRunResult{}, statuscode.Errorf(statuscode.Internal, "dry run rule: %v", err)
	}
	result := run.Result()
	if result.MissingIndexes, err = missingRuleIndexes(conn, rule); err != nil {
		return rules.DryRunResult{}, statuscode.Errorf(statuscode.Internal, "advise rule indexes: %v", err)
	}
	return result, nil
}

const dryRunFixedColumns = 4

// dryRunQuery renders fields with the expression that criteria compare, so a
// dry run and a commit cannot disagree about equality.
func dryRunQuery(run *rules.DryRun) (string, error) {
	criteria := make([]map[string]any, 0, len(run.Criteria()))
	for _, criterion := range run.Criteria() {
		criteria = append(criteria, orisun.EncodeCriterion(criterion.Tags))
	}
	where, err := buildCriteriaSQL(criteria)
	if err != nil {
		return "", err
	}
	var query strings.Builder
	query.WriteString("SELECT transaction_id, global_id, event_type, CASE WHEN event_type = ?1 THEN data END")
	for _, key := range run.Keys() {
		query.WriteString(", " + sqliteJSONScalarTextExpr(key))
	}
	query.WriteString(" FROM orisun_es_event WHERE " + where + " ORDER BY global_id")
	return query.String(), nil
}
