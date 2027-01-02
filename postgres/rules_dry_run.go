package postgres

import (
	"context"
	"database/sql"
	"slices"
	"strings"

	"github.com/OrisunLabs/Orisun/indexing"
	"github.com/OrisunLabs/Orisun/internal/statuscode"
	eventstore "github.com/OrisunLabs/Orisun/orisun"
	"github.com/OrisunLabs/Orisun/rules"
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
	entry, ok := s.registry.lookup(boundary)
	if !ok {
		return rules.DryRunResult{}, statuscode.Errorf(statuscode.InvalidArgument, "unknown boundary: %s", boundary)
	}
	active, err := loadActiveRules(ctx, s.db, postgresEventTable(entry.mapping.Schema, boundary))
	if err != nil {
		if ctx.Err() != nil {
			return rules.DryRunResult{}, statuscode.FromContextError(ctx.Err())
		}
		return rules.DryRunResult{}, statuscode.New(statuscode.Internal, err.Error())
	}
	run, err := rules.NewDryRun(active.set, definition, limit)
	if err != nil {
		return rules.DryRunResult{}, err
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
	rows, err := s.db.QueryContext(ctx, query, run.Rule().On(), run.NeedsAllData())
	if err != nil {
		return rules.DryRunResult{}, err
	}
	defer rows.Close()
	var event rules.DryRunEvent
	var data sql.NullString
	fields := make([]sql.NullString, len(run.Keys()))
	event.Values = make([]rules.DryRunValue, len(fields))
	targets := []any{&event.Position.CommitPosition, &event.Position.PreparePosition, &event.EventType, &data, &event.DateCreated}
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
	result.MissingIndexes, err = s.missingIndexes(ctx, boundary, run.Rule().IndexNeeds())
	return result, err
}

func (s *PostgresGetEvents) missingIndexes(ctx context.Context, boundary string, needs []rules.IndexNeed) ([][]eventstore.BoundaryIndexField, error) {
	indexes, err := s.readyIndexes(ctx, boundary)
	if err != nil {
		return nil, err
	}
	return rules.MissingIndexes(needs, func(criterion eventstore.ReadCriterion) ([]string, error) {
		return fieldsNarrowedByIndex(indexes, criterion), nil
	})
}

// dryRunQuery renders fields with the expressions that criteria compare, so a
// dry run and a commit cannot disagree about a match.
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
	query.WriteString("SELECT transaction_id, global_id, event_type, CASE WHEN $2 OR event_type = $1 THEN data::TEXT END, date_created")
	for _, key := range run.Keys() {
		expression, _, document := row.field(key.Field)
		if key.JSON {
			expression = "(" + document + ")::TEXT"
		}
		query.WriteString(", " + expression)
	}
	query.WriteString(" FROM " + table + " WHERE " + where + " ORDER BY global_id")
	return query.String(), nil
}

func (s *PostgresGetEvents) readyIndexes(ctx context.Context, boundary string) ([]eventstore.BoundaryIndex, error) {
	indexes, err := indexing.List(ctx, s, boundary)
	return slices.DeleteFunc(indexes, func(index eventstore.BoundaryIndex) bool {
		return index.State != eventstore.BoundaryIndexStateReady
	}), err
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
