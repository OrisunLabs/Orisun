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

// findForRules answers rule lookups from the writer's current state: history and
// earlier accepted saves of the same group.
func findForRules(conn *sqlite.Conn) rules.Find {
	return func(criteria []orisun.ReadCriterion) (*rules.FoundEvent, error) {
		commit, prepare, err := latestCriteriaPosition(conn, criteria)
		if err != nil || prepare < 0 {
			return nil, err
		}
		found := &rules.FoundEvent{Position: orisun.Position{CommitPosition: commit, PreparePosition: prepare}}
		err = sqlitex.Execute(conn, "SELECT event_type, data, date_created FROM orisun_es_event WHERE global_id = ?1", &sqlitex.ExecOptions{
			Args: []any{prepare},
			ResultFunc: func(stmt *sqlite.Stmt) error {
				found.EventType, found.Data, found.DateCreated = stmt.ColumnText(0), stmt.ColumnText(1), stmt.ColumnText(2)
				return nil
			},
		})
		if err != nil {
			return nil, fmt.Errorf("read the event a rule refers to: %w", err)
		}
		return found, nil
	}
}

// requestsOf fails for an event that could not be prepared.
func requestsOf(events []preparedEventRow) ([]rules.Request, error) {
	requests := make([]rules.Request, len(events))
	for i := range events {
		if events[i].err != nil {
			return nil, events[i].err
		}
		requests[i] = rules.Request{EventType: events[i].eventType, Data: events[i].data}
	}
	return requests, nil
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
