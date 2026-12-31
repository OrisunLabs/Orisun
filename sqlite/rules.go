package sqlite

import (
	"fmt"

	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/OrisunLabs/Orisun/rules"
	"zombiezen.com/go/sqlite"
	"zombiezen.com/go/sqlite/sqlitex"
)

// loadActiveRules replays the boundary's rule events. A stored rule that cannot
// be read fails the load: continuing would silently drop its protection.
func loadActiveRules(conn *sqlite.Conn) (*rules.Set, error) {
	var changes []rules.Change
	err := sqlitex.Execute(conn, "SELECT event_type, data, global_id FROM orisun_es_event WHERE event_type IN (?1, ?2) ORDER BY global_id", &sqlitex.ExecOptions{
		Args: []any{rules.DefinedEventType, rules.RetiredEventType},
		ResultFunc: func(stmt *sqlite.Stmt) error {
			change, err := rules.ParseChange(stmt.ColumnText(0), stmt.ColumnText(1))
			if err != nil {
				return fmt.Errorf("rule event at position %d: %w", stmt.ColumnInt64(2), err)
			}
			changes = append(changes, change)
			return nil
		},
	})
	if err != nil {
		return nil, fmt.Errorf("load active rules: %w", err)
	}
	return (*rules.Set)(nil).With(changes...), nil
}

// applyRules judges one event against the writer's current state: history,
// earlier accepted requests, and earlier events of this save. It returns the
// data to store, which includes every field that the rules compute.
func applyRules(conn *sqlite.Conn, active *rules.Set, event *preparedEventRow) (string, error) {
	return active.Judge(event.eventType, event.data, func(criteria []orisun.ReadCriterion) (*rules.FoundEvent, error) {
		commit, prepare, err := latestCriteriaPosition(conn, criteria)
		if err != nil || prepare < 0 {
			return nil, err
		}
		found := &rules.FoundEvent{Position: orisun.Position{CommitPosition: commit, PreparePosition: prepare}}
		err = sqlitex.Execute(conn, "SELECT event_type, data FROM orisun_es_event WHERE global_id = ?1", &sqlitex.ExecOptions{
			Args: []any{prepare},
			ResultFunc: func(stmt *sqlite.Stmt) error {
				found.EventType, found.Data = stmt.ColumnText(0), stmt.ColumnText(1)
				return nil
			},
		})
		if err != nil {
			return nil, fmt.Errorf("read the event a rule refers to: %w", err)
		}
		return found, nil
	})
}

// ruleChangeOf parses a rule event before writer ownership. Other events have
// no change.
func ruleChangeOf(eventType, data string) (*rules.Change, error) {
	if !rules.IsRuleEvent(eventType) {
		return nil, nil
	}
	change, err := rules.ParseChange(eventType, data)
	if err != nil {
		return nil, statuscode.New(statuscode.InvalidArgument, err.Error())
	}
	return &change, nil
}

// applyRuleChanges returns the rules in force after an accepted save.
func applyRuleChanges(active *rules.Set, events []preparedEventRow) *rules.Set {
	var changes []rules.Change
	for i := range events {
		if events[i].ruleChange != nil {
			changes = append(changes, *events[i].ruleChange)
		}
	}
	if len(changes) == 0 {
		return active
	}
	return active.With(changes...)
}
