package sqlite

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/OrisunLabs/Orisun/rules"
	"zombiezen.com/go/sqlite"
	"zombiezen.com/go/sqlite/sqlitex"
)

var loadDefinitionsSQL = "SELECT event_type, data, global_id, transaction_id FROM orisun_es_event WHERE event_type IN ('" +
	strings.Join(rules.DefinitionEventTypes(), "', '") + "') ORDER BY global_id"

// loadActiveRules replays the boundary's definitions. A stored one that cannot
// be read fails the load: continuing would silently drop its protection.
func loadActiveRules(conn *sqlite.Conn) (*rules.Set, error) {
	var changes []rules.Change
	err := sqlitex.Execute(conn, loadDefinitionsSQL, &sqlitex.ExecOptions{
		ResultFunc: func(stmt *sqlite.Stmt) error {
			change, err := rules.ParseChange(stmt.ColumnText(0), stmt.ColumnText(1))
			if err != nil {
				return fmt.Errorf("definition at position %d: %w", stmt.ColumnInt64(2), err)
			}
			changes = append(changes, change.At(orisun.Position{CommitPosition: stmt.ColumnInt64(3), PreparePosition: stmt.ColumnInt64(2)}))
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
		queries, err := latestCriteriaQueries(criteria)
		if err != nil {
			return nil, statuscode.Errorf(statuscode.InvalidArgument, "invalid consistency criteria: %v", err)
		}
		return findLatest(conn, queries)
	}
}

// findLatest reads the newest event that any of the queries finds, or nil.
func findLatest(conn *sqlite.Conn, queries []latestQuery) (*rules.FoundEvent, error) {
	commit, prepare, err := latestPreparedCriteriaPosition(conn, queries)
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

// savedEvents returns a function that reads whole saves, given the position of
// any of their events.
func savedEvents(conn *sqlite.Conn) func(orisun.Position) ([]rules.SavedEvent, error) {
	return func(position orisun.Position) (events []rules.SavedEvent, err error) {
		// The commit position is that of the save's last event, and a save's events
		// are adjacent, so this reads one more row than it needs.
		stmt, err := conn.Prepare("SELECT transaction_id, event_type, data, metadata FROM orisun_es_event WHERE global_id <= ?1 ORDER BY global_id DESC")
		if err != nil {
			return nil, err
		}
		defer func() { err = errors.Join(err, stmt.Reset(), stmt.ClearBindings()) }()
		stmt.BindInt64(1, position.CommitPosition)
		for {
			found, err := stmt.Step()
			if err != nil {
				return nil, fmt.Errorf("read an earlier save: %w", err)
			}
			if !found || stmt.ColumnInt64(0) != position.CommitPosition {
				slices.Reverse(events)
				return events, nil
			}
			events = append(events, rules.SavedEvent{EventType: stmt.ColumnText(1), Data: stmt.ColumnText(2), Metadata: stmt.ColumnText(3)})
		}
	}
}

// requestsOf fails for an event that could not be prepared.
func requestsOf(events []preparedEventRow) ([]rules.Request, error) {
	requests := make([]rules.Request, len(events))
	for i := range events {
		if events[i].err != nil {
			return nil, events[i].err
		}
		requests[i] = rules.Request{EventType: events[i].eventType, Data: events[i].data, Change: events[i].ruleChange, NeedsRule: events[i].needsRule}
	}
	return requests, nil
}

// ruleChangeOf parses a new definition before writer ownership. Other events
// have no change.
func ruleChangeOf(eventType, data string) (*rules.Change, error) {
	if !rules.IsDefinition(eventType) {
		return nil, nil
	}
	change, err := rules.ParseNewChange(eventType, data)
	if err != nil {
		return nil, statuscode.New(statuscode.InvalidArgument, err.Error())
	}
	return &change, nil
}
