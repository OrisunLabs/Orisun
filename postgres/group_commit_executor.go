package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/goccy/go-json"
)

type postgresBatchPayload struct {
	Consistency json.RawMessage `json:"consistency"`
	Events      json.RawMessage `json:"events"`
}

// insertEventRequestsArgs binds one planned flush to the boundary write function.
// A nil created leaves the time to the database.
func insertEventRequestsArgs(payloads []postgresBatchPayload, plan postgresFlushPlan, active activeRules, created *string) ([]any, error) {
	payloadJSON, err := json.Marshal(payloads)
	if err != nil {
		return nil, fmt.Errorf("marshal group commit payload: %w", err)
	}
	return []any{
		payloadJSON, plan.criterionCount,
		plan.requestCheckOffsets, plan.checkCriterionOffsets, plan.checkCriterionIDs,
		plan.expectedTransactions, plan.expectedGlobals,
		plan.latestQuery, plan.equalityCriteria, plan.criterionShapes, plan.predicateQuery,
		active.latest, active.verified, created,
	}, nil
}

// executeBatch owns database execution only. It returns a complete ordered set
// of outcomes after consuming the SQL result to completion; it never completes
// callers. PostgreSQL owns the writer lock and atomic commit, and CCC matching
// for requests that no rule applies to.
//
// A batch takes one transaction unless it changes rules, or PostgreSQL refuses
// to store the data of a request. No check made beforehand can find every such
// request, because it may depend on the indexes at the time. The refused
// transaction wrote nothing, so halving it finds the request that fails alone.
func (s *PostgresSaveEvents) executeBatch(
	ctx context.Context,
	boundary string,
	requests []preparedPostgresSave,
) ([]postgresSaveResult, error) {
	entry, ok := s.registry.lookup(boundary)
	if !ok {
		return nil, statuscode.Errorf(statuscode.InvalidArgument, "no schema found for boundary: %s", boundary)
	}

	if len(requests) == 0 {
		return nil, nil
	}
	outcomes := make([]postgresSaveResult, 0, len(requests))
	refused := 0 // how many of the next requests were refused as one transaction
	for len(outcomes) < len(requests) {
		remaining := requests[len(outcomes):]
		size := len(remaining)
		if refused > 0 {
			size = (refused + 1) / 2
		}
		// A rule applies to every save after the one that defines it, so later
		// requests must be judged by the rules it leaves behind.
		if change := slices.IndexFunc(remaining[:size], func(r preparedPostgresSave) bool { return r.changesRules }); change >= 0 {
			size = change + 1
		}
		results, err := s.executeWithCurrentRules(ctx, boundary, entry, remaining[:size])
		if refusesData(err) {
			if size > 1 {
				refused = size
				continue
			}
			results = []postgresSaveResult{{err: statuscode.Errorf(statuscode.InvalidArgument, "PostgreSQL cannot store this save: %v", err)}}
			err = nil
		}
		if err != nil {
			if len(outcomes) == 0 {
				return nil, err
			}
			// Earlier transactions committed; only the rest failed.
			for range remaining {
				outcomes = append(outcomes, postgresSaveResult{err: statuscode.Errorf(statuscode.Internal, "group commit flush: %v", err)})
			}
			return outcomes, nil
		}
		outcomes = append(outcomes, results...)
		refused = max(0, refused-size)
	}
	return outcomes, nil
}

// refusesData reports whether PostgreSQL aborted a transaction because of a
// value in it: a data exception (class 22) or a size limit (class 54).
func refusesData(err error) bool {
	var refusal interface{ SQLState() string }
	if !errors.As(err, &refusal) {
		return false
	}
	state := refusal.SQLState()
	return strings.HasPrefix(state, "22") || strings.HasPrefix(state, "54")
}

// executeWithCurrentRules runs one transaction, repeating it for as long as
// another writer changes the rules first. Each repetition means that a rule
// event was committed, and ctx bounds the total.
func (s *PostgresSaveEvents) executeWithCurrentRules(
	ctx context.Context,
	boundary string,
	entry postgresBoundary,
	requests []preparedPostgresSave,
) ([]postgresSaveResult, error) {
	for {
		active := s.activeRules(boundary)
		execute := s.executeRequests
		if slices.ContainsFunc(requests, active.applyTo) {
			execute = s.executeRuledRequests
		}
		outcomes, rulesChanged, err := execute(ctx, boundary, entry, active, requests)
		if err != nil {
			return nil, err
		}
		if !rulesChanged {
			s.verifyRules(boundary, active, requests, outcomes)
			return outcomes, nil
		}
		if err := s.reloadRules(ctx, boundary, entry.mapping.Schema); err != nil {
			return nil, err
		}
	}
}

// executeRequests runs requests that no rule applies to in one statement. It reports rulesChanged, having written
// nothing, when active is not the boundary's current rules.
func (s *PostgresSaveEvents) executeRequests(
	ctx context.Context,
	boundary string,
	entry postgresBoundary,
	active activeRules,
	requests []preparedPostgresSave,
) (outcomes []postgresSaveResult, rulesChanged bool, err error) {
	payloads := make([]postgresBatchPayload, len(requests))
	checks := make([][]compiledCheck, len(requests))
	for i, request := range requests {
		payloads[i] = request.payload
		checks[i] = request.checks
	}
	plan := planPostgresFlush(postgresEventTable(entry.mapping.Schema, boundary), checks)
	if s.logger.IsDebugEnabled() {
		s.logger.Debugf("postgres group commit: boundary=%s requests=%d", boundary, len(requests))
	}
	return s.writeRequests(ctx, s.db, entry, payloads, plan, active, s.now.created())
}

type querier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// writeRequests calls the write function, which is the only way that events are
// stored, and returns an outcome for every request.
func (s *PostgresSaveEvents) writeRequests(
	ctx context.Context,
	db querier,
	entry postgresBoundary,
	requests []postgresBatchPayload,
	plan postgresFlushPlan,
	active activeRules,
	created *string,
) (outcomes []postgresSaveResult, rulesChanged bool, err error) {
	args, err := insertEventRequestsArgs(requests, plan, active, created)
	if err != nil {
		return nil, false, err
	}
	rows, err := db.QueryContext(ctx, entry.insertEventRequests, args...)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()

	seen := make([]bool, len(requests))
	sqlOutcomes := make([]postgresSaveResult, len(requests))
	for rows.Next() {
		var (
			index         int
			newGlobalID   sql.NullInt64
			transactionID sql.NullInt64
			globalID      sql.NullInt64
			errorCode     sql.NullString
			errorMessage  sql.NullString
		)
		if err := rows.Scan(
			&index,
			&newGlobalID,
			&transactionID,
			&globalID,
			&errorCode,
			&errorMessage,
		); err != nil {
			return nil, false, fmt.Errorf("scan group commit result: %w", err)
		}
		if errorCode.String == rulesChangedCode {
			// Consume the result so that the transaction is known to have ended.
			for rows.Next() {
			}
			return nil, true, rows.Err()
		}
		if index < 0 || index >= len(requests) {
			return nil, false, fmt.Errorf("group commit returned request index %d for batch of %d", index, len(requests))
		}
		if seen[index] {
			return nil, false, fmt.Errorf("group commit returned duplicate request index %d", index)
		}
		seen[index] = true

		outcome := postgresSaveResult{}
		if errorMessage.Valid {
			outcome.err = s.mapSaveError(errors.New(errorMessage.String))
		} else if !transactionID.Valid || !globalID.Valid {
			return nil, false, fmt.Errorf(
				"group commit request %d returned neither a position nor an error (SQLSTATE %q)",
				index,
				errorCode.String,
			)
		} else {
			outcome.transactionID = strconv.FormatInt(transactionID.Int64, 10)
			outcome.globalID = globalID.Int64
		}
		sqlOutcomes[index] = outcome
	}
	if err := rows.Err(); err != nil {
		return nil, false, err
	}
	for index, wasSeen := range seen {
		if !wasSeen {
			return nil, false, fmt.Errorf("group commit returned no result for request index %d", index)
		}
	}
	return sqlOutcomes, false, nil
}
