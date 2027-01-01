package postgres

import (
	"context"
	"fmt"
	"strings"

	eventstore "github.com/OrisunLabs/Orisun/orisun"
	"github.com/OrisunLabs/Orisun/rules"
)

// activeRules is one node's view of a boundary's rules. Other nodes can change
// them at any time, so the write function compares latest with the log under the
// writer lock and writes nothing when they differ. The zero-knowledge view of a
// boundary, no rules at position -1, is therefore always safe to start from.
type activeRules struct {
	set    *rules.Set
	latest int64 // position of the latest definition, or -1
	// verified is a position up to which no definition follows latest. The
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

// reloadRules replaces a view that is out of date.
func (s *PostgresSaveEvents) reloadRules(ctx context.Context, boundary, schema string) error {
	loaded, err := loadActiveRules(ctx, s.db, postgresEventTable(schema, boundary))
	if err != nil {
		return err
	}
	s.rulesMu.Lock()
	defer s.rulesMu.Unlock()
	s.storeRules(boundary, loaded)
	return nil
}

var loadDefinitionsSQL = " WHERE event_type IN ('" + strings.Join(rules.DefinitionEventTypes(), "', '") + "') ORDER BY global_id"

// loadActiveRules replays the boundary's definitions. A stored one that cannot
// be read fails the load: continuing would silently drop its protection.
func loadActiveRules(ctx context.Context, db querier, table string) (activeRules, error) {
	loaded := activeRules{latest: -1}
	rows, err := db.QueryContext(ctx, "SELECT event_type, data::TEXT, transaction_id, global_id FROM "+table+loadDefinitionsSQL)
	if err != nil {
		return loaded, fmt.Errorf("load active rules: %w", err)
	}
	defer rows.Close()
	var changes []rules.Change
	for rows.Next() {
		var eventType, data string
		var commit int64
		if err := rows.Scan(&eventType, &data, &commit, &loaded.latest); err != nil {
			return loaded, fmt.Errorf("load active rules: %w", err)
		}
		change, err := rules.ParseChange(eventType, data)
		if err != nil {
			return loaded, fmt.Errorf("load active rules: definition at position %d: %w", loaded.latest, err)
		}
		changes = append(changes, change.At(eventstore.Position{CommitPosition: commit, PreparePosition: loaded.latest}))
	}
	if err := rows.Err(); err != nil {
		return loaded, fmt.Errorf("load active rules: %w", err)
	}
	loaded.set = loaded.set.With(changes...)
	loaded.verified = loaded.latest
	return loaded, nil
}

// rulesChangedCode is returned when the caller's rules are out of date. Nothing
// was written.
const rulesChangedCode = "ORRCH"
