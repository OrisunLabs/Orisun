package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"

	"github.com/OrisunLabs/Orisun/internal/statuscode"
	eventstore "github.com/OrisunLabs/Orisun/orisun"
	"github.com/OrisunLabs/Orisun/rules"
	"github.com/lib/pq"
)

// DryRunRule judges the boundary's history by a proposed $RuleDefined payload
// without saving it. It counts every violation, returns the first limit of
// them, and lists the indexes the rule would lack. One read statement supplies a
// single snapshot of history and never blocks saves.
//
// History is judged as stored. JSONB keeps only the last of repeated fields and
// writes 1e2 as 100, so an event that a rule would refuse in its original form
// can pass here.
func (s *PostgresGetEvents) DryRunRule(ctx context.Context, boundary, definition string, limit int) (rules.DryRunResult, error) {
	run, err := rules.NewDryRun(definition, limit)
	if err != nil {
		return rules.DryRunResult{}, err
	}
	entry, ok := s.registry.lookup(boundary)
	if !ok {
		return rules.DryRunResult{}, statuscode.Errorf(statuscode.InvalidArgument, "unknown boundary: %s", boundary)
	}
	result, err := s.dryRun(ctx, entry.mapping.Schema, boundary, run)
	if err != nil {
		if ctx.Err() != nil {
			return rules.DryRunResult{}, statuscode.FromContextError(ctx.Err())
		}
		return rules.DryRunResult{}, statuscode.Errorf(statuscode.Internal, "dry run rule: %v", err)
	}
	return result, nil
}

func (s *PostgresGetEvents) dryRun(ctx context.Context, schema, boundary string, run *rules.DryRun) (rules.DryRunResult, error) {
	query, err := dryRunQuery(postgresEventTable(schema, boundary), run)
	if err != nil {
		return rules.DryRunResult{}, err
	}
	rows, err := s.db.QueryContext(ctx, query, run.Rule().On())
	if err != nil {
		return rules.DryRunResult{}, err
	}
	defer rows.Close()
	var event rules.DryRunEvent
	var data sql.NullString
	fields := make([]sql.NullString, len(run.Keys()))
	event.Values = make([]rules.DryRunValue, len(fields))
	targets := []any{&event.Position.CommitPosition, &event.Position.PreparePosition, &event.EventType, &data}
	for i := range fields {
		targets = append(targets, &fields[i])
	}
	for rows.Next() {
		if err := rows.Scan(targets...); err != nil {
			return rules.DryRunResult{}, err
		}
		event.Data = data.String
		for i, field := range fields {
			event.Values[i] = rules.DryRunValue{Text: field.String, Found: field.Valid}
		}
		if err := run.Observe(event); err != nil {
			return rules.DryRunResult{}, err
		}
	}
	if err := rows.Err(); err != nil {
		return rules.DryRunResult{}, err
	}
	result := run.Result()
	indexes, err := readyIndexes(ctx, s.db, schema, boundary)
	if err != nil {
		return rules.DryRunResult{}, err
	}
	result.MissingIndexes, err = run.Rule().MissingIndexes(func(criterion eventstore.ReadCriterion) ([]string, error) {
		return fieldsNarrowedByIndex(indexes, criterion), nil
	})
	return result, err
}

// dryRunQuery renders fields with the expression that criteria compare, so a
// dry run and a commit cannot disagree about equality.
func dryRunQuery(table string, run *rules.DryRun) (string, error) {
	row := storedRow("")
	where := "TRUE"
	if criteria := run.Criteria(); criteria != nil {
		var alternatives []string
		for _, fields := range eventstore.EncodeReadCriteria(criteria) {
			alternative, err := row.criterionSQL(fields)
			if err != nil {
				return "", err
			}
			alternatives = append(alternatives, alternative)
		}
		where = strings.Join(alternatives, " OR ")
	}
	var query strings.Builder
	query.WriteString("SELECT transaction_id, global_id, event_type, CASE WHEN event_type = $1 THEN data::TEXT END")
	for _, key := range run.Keys() {
		scalar, _, _ := row.field(key)
		query.WriteString(", " + scalar)
	}
	query.WriteString(" FROM " + table + " WHERE " + where + " ORDER BY global_id")
	return query.String(), nil
}

func readyIndexes(ctx context.Context, db *sql.DB, schema, boundary string) ([]eventstore.BoundaryIndex, error) {
	rows, err := db.QueryContext(ctx, "SELECT name, fields, conditions, combinator, state FROM "+
		pq.QuoteIdentifier(schema)+"."+pq.QuoteIdentifier(boundary+"_orisun_boundary_index_metadata")+
		" WHERE state = $1 ORDER BY name", eventstore.BoundaryIndexStateReady)
	if err != nil {
		return nil, fmt.Errorf("read indexes: %w", err)
	}
	defer rows.Close()
	var indexes []eventstore.BoundaryIndex
	for rows.Next() {
		index, err := scanPostgresBoundaryIndex(rows)
		if err != nil {
			return nil, err
		}
		indexes = append(indexes, index)
	}
	return indexes, rows.Err()
}

// fieldsNarrowedByIndex lists the fields that the most useful index matches by
// equality. It reasons from definitions instead of asking the planner, whose
// choice on a small or unanalyzed boundary says nothing about a grown one.
func fieldsNarrowedByIndex(indexes []eventstore.BoundaryIndex, criterion eventstore.ReadCriterion) []string {
	var best []string
	for _, index := range indexes {
		implied, usable := impliedConditions(index, criterion)
		if !usable {
			continue
		}
		narrowed := implied
		for _, field := range index.Fields {
			// Criteria compare text, which an index on a cast value cannot answer.
			if (field.ValueType != "" && field.ValueType != "text") ||
				!slices.ContainsFunc(criterion.Tags, func(tag eventstore.ReadTag) bool { return tag.Key == field.JsonKey }) {
				break
			}
			narrowed = append(narrowed, field.JsonKey)
		}
		if len(narrowed) > len(best) {
			best = narrowed
		}
	}
	return best
}

// impliedConditions reports whether a partial index covers every event that the
// criterion can match, and the fields its conditions already restrict. Only
// equal literals count: an index with any other condition is reported as
// missing even where PostgreSQL could prove that it applies.
func impliedConditions(index eventstore.BoundaryIndex, criterion eventstore.ReadCriterion) (fields []string, usable bool) {
	for _, condition := range index.Conditions {
		if condition.Operator == "=" && slices.Contains(criterion.Tags, eventstore.ReadTag{Key: condition.Key, Value: condition.Value}) {
			fields = append(fields, condition.Key)
		}
	}
	if index.Combinator == eventstore.IndexCombinatorOR && len(index.Conditions) > 1 {
		// Covered, but the index also holds events that match other conditions.
		return nil, len(fields) > 0
	}
	return fields, len(fields) == len(index.Conditions)
}
