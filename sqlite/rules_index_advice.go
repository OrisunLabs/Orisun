package sqlite

import (
	"fmt"
	"regexp"
	"strings"

	"github.com/OrisunLabs/Orisun/indexing"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/OrisunLabs/Orisun/rules"
	"zombiezen.com/go/sqlite"
	"zombiezen.com/go/sqlite/sqlitex"
)

// missingIndexes asks SQLite's planner about the exact statements the commit
// path runs, so an index that exists but cannot be used, for example because of
// its value type, still counts as missing.
func missingIndexes(conn *sqlite.Conn, needs []rules.IndexNeed) ([][]orisun.BoundaryIndexField, error) {
	return rules.MissingIndexes(needs, func(criterion orisun.ReadCriterion) ([]string, error) {
		queries, err := latestCriteriaQueries([]orisun.ReadCriterion{criterion})
		if err != nil {
			return nil, err
		}
		return fieldsNarrowedByIndex(conn, queries[0].sql(false))
	})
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
	defined, err := latestMatch(conn, map[string]any{orisun.EventTypeKey: orisun.IndexDefinedEventType, "index": name})
	if err != nil || !defined.Found {
		return nil, err
	}
	definition, err := indexing.ParseDefinition(defined.Event.Data)
	if err != nil {
		return nil, nil
	}
	// The name alone does not prove that the index has the shape of this event.
	stored, _, err := storedIndexDDL(conn, name)
	if err != nil {
		return nil, err
	}
	if ddl, err := physicalIndexDDL(definition); err != nil || ddl != stored {
		return nil, nil
	}
	var fields []string
	for _, field := range definition.Fields[:min(equalities, len(definition.Fields))] {
		fields = append(fields, field.Key)
	}
	// A partial index holds only events that already satisfy these.
	if len(definition.Conditions) == 1 || definition.Combinator == orisun.IndexCombinatorAND {
		for _, condition := range definition.Conditions {
			if condition.Operator == "=" {
				fields = append(fields, condition.Key)
			}
		}
	}
	return fields, nil
}
