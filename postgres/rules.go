package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"strings"

	"github.com/OrisunLabs/Orisun/internal/statuscode"
	eventstore "github.com/OrisunLabs/Orisun/orisun"
	"github.com/OrisunLabs/Orisun/rules"
)

// activeRules is one node's view of a boundary's rules. Other nodes can change
// them at any time, so the write function compares latest with the log under the
// writer lock and writes nothing when they differ. The zero-knowledge view of a
// boundary, no rules at position -1, is therefore always safe to start from.
type activeRules struct {
	set    *rules.Set
	latest int64 // position of the latest rule event, or -1
	// verified is a position up to which no rule event follows latest. The
	// write function searches for newer ones only when the log extends past it.
	verified int64
}

func (s *PostgresSaveEvents) activeRules(boundary string) activeRules {
	s.rulesMu.Lock()
	defer s.rulesMu.Unlock()
	if active, ok := s.rules[boundary]; ok {
		return active
	}
	return activeRules{latest: -1, verified: -1}
}

// verifyRules extends a view after a flush that used it. The write function
// confirmed the view under the lock before appending these requests, so it holds
// through the last of them unless they changed the rules themselves.
func (s *PostgresSaveEvents) verifyRules(boundary string, used activeRules, requests []preparedPostgresSave, outcomes []postgresSaveResult) {
	verified := used.verified
	for i, outcome := range outcomes {
		if requests[i].changesRules {
			return
		}
		if outcome.err == nil {
			verified = max(verified, outcome.globalID)
		}
	}
	s.rulesMu.Lock()
	defer s.rulesMu.Unlock()
	if current, ok := s.rules[boundary]; ok && (current.latest != used.latest || current.verified >= verified) {
		return
	}
	used.verified = verified
	s.storeRules(boundary, used)
}

// storeRules requires rulesMu.
func (s *PostgresSaveEvents) storeRules(boundary string, active activeRules) {
	if s.rules == nil {
		s.rules = make(map[string]activeRules)
	}
	s.rules[boundary] = active
}

// reloadRules replays the boundary's rule events. A stored rule that cannot be
// read fails the load: continuing would silently drop its protection.
func (s *PostgresSaveEvents) reloadRules(ctx context.Context, boundary, schema string) error {
	rows, err := s.db.QueryContext(ctx, "SELECT event_type, data::TEXT, global_id FROM "+postgresEventTable(schema, boundary)+
		" WHERE event_type IN ($1, $2) ORDER BY global_id", rules.DefinedEventType, rules.RetiredEventType)
	if err != nil {
		return fmt.Errorf("load active rules: %w", err)
	}
	defer rows.Close()
	loaded := activeRules{latest: -1}
	var changes []rules.Change
	for rows.Next() {
		var eventType, data string
		if err := rows.Scan(&eventType, &data, &loaded.latest); err != nil {
			return fmt.Errorf("load active rules: %w", err)
		}
		change, err := rules.ParseChange(eventType, data)
		if err != nil {
			return fmt.Errorf("load active rules: rule event at position %d: %w", loaded.latest, err)
		}
		changes = append(changes, change)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("load active rules: %w", err)
	}
	loaded.set = loaded.set.With(changes...)
	loaded.verified = loaded.latest
	s.rulesMu.Lock()
	defer s.rulesMu.Unlock()
	s.storeRules(boundary, loaded)
	return nil
}

// Rule modes understood by the write function.
const (
	ruleRejectIf     int32 = 0
	ruleRejectUnless int32 = 1
	ruleRejectAlways int32 = 2 // decided while binding, whatever the state
)

// compiledRuleCheck is one rule bound to one event of a request.
type compiledRuleCheck struct {
	event    int32 // 1-based ordinal within the request
	mode     int32
	latest   []compiledCriterion
	outcomes []compiledCriterion
	// violation renders the error once the database reports the latest match.
	violation func(eventstore.Position) error
}

// flushRules carries the rule checks of each request and the view they came from.
type flushRules struct {
	checks   [][]compiledRuleCheck
	latest   int64
	verified int64
}

func compileFlushRules(active activeRules, requests []preparedPostgresSave) (flushRules, error) {
	flush := flushRules{checks: make([][]compiledRuleCheck, len(requests)), latest: active.latest, verified: active.verified}
	for i, request := range requests {
		for j, event := range request.events {
			for _, rule := range active.set.For(event.EventType) {
				check, err := compileRuleCheck(rule, event.DataJSON)
				if err != nil {
					return flushRules{}, err
				}
				check.event = int32(j + 1)
				flush.checks[i] = append(flush.checks[i], check)
			}
		}
	}
	return flush, nil
}

func compileRuleCheck(rule *rules.Rule, data string) (compiledRuleCheck, error) {
	bound, err := rule.Bind(data)
	if statuscode.CodeOf(err) == statuscode.FailedPrecondition {
		// Still evaluated in order: a stale observation or an earlier event of
		// the save may reject it first.
		return compiledRuleCheck{mode: ruleRejectAlways, violation: func(eventstore.Position) error { return err }}, nil
	}
	if err != nil {
		return compiledRuleCheck{}, err
	}
	check := compiledRuleCheck{mode: ruleRejectUnless, violation: bound.Violation}
	if bound.RejectIf() {
		check.mode = ruleRejectIf
	}
	if check.latest, err = compileRuleCriteria(bound.Latest()); err != nil {
		return compiledRuleCheck{}, err
	}
	check.outcomes, err = compileRuleCriteria(bound.Outcomes())
	return check, err
}

func compileRuleCriteria(criteria []eventstore.ReadCriterion) ([]compiledCriterion, error) {
	compiled := make([]compiledCriterion, len(criteria))
	for i, fields := range eventstore.EncodeReadCriteria(criteria) {
		var err error
		if compiled[i], err = compileCriterion(fields); err != nil {
			return nil, err
		}
	}
	return compiled, nil
}

// Codes that the write function returns for outcomes other than a stale
// observation.
const (
	rulesChangedCode  = "ORRCH" // the caller's rules are out of date; nothing was written
	ruleViolationCode = "ORRVI" // the message is check:transaction_id:global_id
)

// ruleViolationError resolves a violation reported by the write function.
func (p postgresFlushPlan) ruleViolationError(message sql.NullString) error {
	parts := strings.Split(message.String, ":")
	if len(parts) != 3 {
		return fmt.Errorf("group commit returned malformed rule violation %q", message.String)
	}
	var numbers [3]int64
	for i, part := range parts {
		number, err := strconv.ParseInt(part, 10, 64)
		if err != nil {
			return fmt.Errorf("group commit returned malformed rule violation %q", message.String)
		}
		numbers[i] = number
	}
	if numbers[0] < 1 || numbers[0] > int64(len(p.ruleViolations)) {
		return fmt.Errorf("group commit returned unknown rule check %d", numbers[0])
	}
	return p.ruleViolations[numbers[0]-1](eventstore.Position{CommitPosition: numbers[1], PreparePosition: numbers[2]})
}
