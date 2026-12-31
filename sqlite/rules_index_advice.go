package sqlite

import (
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/OrisunLabs/Orisun/rules"
	"zombiezen.com/go/sqlite"
	"zombiezen.com/go/sqlite/sqlitex"
)

// missingRuleIndexes returns the field lists of indexes that would keep the
// rule's commit-time lookups from scanning. It asks SQLite's planner about the
// exact statements the commit path runs, so an index that exists but cannot be
// used, for example because of its value type, still counts as missing.
func missingRuleIndexes(conn *sqlite.Conn, rule *rules.Rule) ([][]orisun.BoundaryIndexField, error) {
	var missing [][]orisun.BoundaryIndexField
	for _, need := range rule.IndexNeeds() {
		queries, err := latestCriteriaQueries([]orisun.ReadCriterion{need.Criterion})
		if err != nil {
			return nil, err
		}
		for _, query := range queries {
			narrowed, err := fieldsNarrowedByIndex(conn, query.sql(false))
			if err != nil {
				return nil, err
			}
			unserved := slices.ContainsFunc(need.Selective, func(key string) bool { return !slices.Contains(narrowed, key) })
			known := slices.ContainsFunc(missing, func(fields []orisun.BoundaryIndexField) bool { return slices.Equal(fields, need.Fields) })
			if unserved && !known {
				missing = append(missing, need.Fields)
			}
		}
	}
	return missing, nil
}

// A plan reads, for example:
// SEARCH orisun_es_event USING INDEX username_idx (<expr>=? AND <expr>=?)
var searchPlan = regexp.MustCompile(`^SEARCH orisun_es_event USING (?:COVERING )?INDEX (\S+) \((.*)\)$`)

// fieldsNarrowedByIndex lists the fields that the index chosen for a query
// matches by equality. It covers user-managed indexes only.
func fieldsNarrowedByIndex(conn *sqlite.Conn, query string) ([]string, error) {
	var indexName string
	var equalities int
	err := sqlitex.ExecuteTransient(conn, "EXPLAIN QUERY PLAN "+query, &sqlitex.ExecOptions{ResultFunc: func(stmt *sqlite.Stmt) error {
		if match := searchPlan.FindStringSubmatch(stmt.ColumnText(3)); match != nil {
			indexName, equalities = match[1], strings.Count(match[2], "=?")
		}
		return nil
	}})
	if err != nil {
		return nil, fmt.Errorf("plan rule lookup: %w", err)
	}
	name, ok := strings.CutSuffix(indexName, "_idx")
	if !ok {
		return nil, nil
	}
	var fields []string
	err = sqlitex.Execute(conn, "SELECT fields, conditions, combinator FROM orisun_boundary_index_metadata WHERE name = ?", &sqlitex.ExecOptions{
		Args: []any{name},
		ResultFunc: func(stmt *sqlite.Stmt) error {
			index, err := sqliteBoundaryIndexFromRow(name, stmt.ColumnText(0), stmt.ColumnText(1), stmt.ColumnText(2))
			if err != nil {
				return err
			}
			for _, field := range index.Fields[:min(equalities, len(index.Fields))] {
				fields = append(fields, field.JsonKey)
			}
			// A partial index holds only events that already satisfy these.
			if len(index.Conditions) == 1 || index.Combinator == orisun.IndexCombinatorAND {
				for _, condition := range index.Conditions {
					if condition.Operator == "=" {
						fields = append(fields, condition.Key)
					}
				}
			}
			return nil
		},
	})
	return fields, err
}
