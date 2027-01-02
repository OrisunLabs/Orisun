package postgres

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"

	eventstore "github.com/OrisunLabs/Orisun/orisun"
	"github.com/OrisunLabs/Orisun/rules"
)

func (a activeRules) applyTo(request preparedPostgresSave) bool {
	for _, event := range request.events {
		if event.NeedsRule || a.set.Applies(event.EventType) {
			return true
		}
	}
	return false
}

// ruledWrite judges requests in Go while its transaction holds the writer lock.
// Every request sees the stored events and the accepted requests before it,
// which stay in memory so that a group needs few round trips.
type ruledWrite struct {
	ctx    context.Context
	saver  *PostgresSaveEvents
	tx     *sql.Tx
	table  string
	entry  postgresBoundary
	active activeRules // including the changes of accepted requests

	created string
	tail    int64 // the last position that is taken, stored or not
	// stored caches the latest stored event for a criterion. Nil means none.
	stored map[string]*rules.FoundEvent

	accepted []postgresBatchPayload // not stored yet
	pending  rules.Pending          // their events
	saves    map[int64][]rules.SavedEvent
	// failure is an error of the database rather than of a request. It ends the
	// whole group.
	failure error
}

// executeRuledRequests runs one transaction for requests of which rules apply to
// at least one, or have to. It reports rulesChanged, having written nothing, when active is
// not the boundary's current rules.
func (s *PostgresSaveEvents) executeRuledRequests(
	ctx context.Context,
	boundary string,
	entry postgresBoundary,
	active activeRules,
	requests []preparedPostgresSave,
) (outcomes []postgresSaveResult, rulesChanged bool, err error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, false, err
	}
	defer func() { _ = tx.Rollback() }()
	w := &ruledWrite{
		ctx: ctx, saver: s, tx: tx, entry: entry, active: active,
		table:  postgresEventTable(entry.mapping.Schema, boundary),
		stored: make(map[string]*rules.FoundEvent),
		saves:  make(map[int64][]rules.SavedEvent),
	}
	if created := s.now.created(); created != nil {
		w.created = *created
	}
	sent := make([][]rules.Request, len(requests))
	for i, request := range requests {
		if sent[i], err = ruleRequests(request.events); err != nil {
			return nil, false, err
		}
	}
	if rulesChanged, err = w.begin(requests, sent); rulesChanged || err != nil {
		return nil, rulesChanged, err
	}
	outcomes = make([]postgresSaveResult, len(requests))
	for i := range requests {
		before := w.active.set
		position, err := w.save(&requests[i], sent[i])
		if w.failure != nil {
			return nil, false, w.failure
		}
		if err != nil {
			outcomes[i].err = s.mapSaveError(err)
			continue
		}
		outcomes[i] = postgresSaveResult{transactionID: strconv.FormatInt(position.CommitPosition, 10), globalID: position.PreparePosition, changedRules: w.active.set != before}
	}
	if err := w.store(); err != nil {
		return nil, false, err
	}
	if err := tx.Commit(); err != nil {
		return nil, false, err
	}
	return outcomes, false, nil
}

func ruleRequests(events eventstore.PreparedEventBatch) ([]rules.Request, error) {
	requests := make([]rules.Request, len(events))
	for i, event := range events {
		requests[i] = rules.Request{EventType: event.EventType, Data: event.DataJSON, NeedsRule: event.NeedsRule}
		if rules.IsDefinition(event.EventType) {
			change, err := rules.ParseChange(event.EventType, event.DataJSON)
			if err != nil {
				return nil, err
			}
			requests[i].Change = &change
		}
	}
	return requests, nil
}

// begin takes the writer lock and reads what the requests are expected to need.
// The first read happens in the same round trip as the lock.
func (w *ruledWrite) begin(requests []preparedPostgresSave, sent [][]rules.Request) (rulesChanged bool, err error) {
	for first := true; ; first = false {
		missing := make(map[string]eventstore.ReadCriterion)
		collect := func(criteria []eventstore.ReadCriterion) (*rules.FoundEvent, error) {
			found, complete := w.latestStored(criteria, missing)
			if !complete {
				return nil, nil
			}
			return found, nil
		}
		for i := range requests {
			if err := w.active.set.Prefetch(sent[i], w.created, collect); err != nil {
				return false, err
			}
			for _, check := range requests[i].checks {
				w.latestStored(check.read, missing)
			}
		}
		if !first && len(missing) == 0 {
			return false, nil
		}
		expected := w.active
		if !first {
			expected.verified = math.MaxInt64 // the lock has kept them current
		}
		if rulesChanged, err := w.read(missing, expected); rulesChanged || err != nil {
			return rulesChanged, err
		}
	}
}

// latestStored answers from what has been read, and adds what has not to missing.
func (w *ruledWrite) latestStored(criteria []eventstore.ReadCriterion, missing map[string]eventstore.ReadCriterion) (latest *rules.FoundEvent, complete bool) {
	complete = true
	for _, criterion := range criteria {
		key := criterionKey(criterion)
		found, known := w.stored[key]
		if !known {
			missing[key], complete = criterion, false
		} else if found != nil && (latest == nil || found.Position.PreparePosition > latest.Position.PreparePosition) {
			latest = found
		}
	}
	return latest, complete
}

func criterionKey(criterion eventstore.ReadCriterion) string {
	var key strings.Builder
	for _, tag := range criterion.Tags {
		for _, part := range []string{tag.Key, tag.Operator, tag.Value} {
			key.WriteString(strconv.Itoa(len(part)))
			key.WriteByte(':')
			key.WriteString(part)
		}
	}
	return key.String()
}

// read looks up the latest stored event for each criterion in one statement.
func (w *ruledWrite) read(criteria map[string]eventstore.ReadCriterion, expected activeRules) (rulesChanged bool, err error) {
	keys := make([]string, 0, len(criteria))
	fields := make([]map[string]any, 0, len(criteria))
	for key, criterion := range criteria {
		keys = append(keys, key)
		fields = append(fields, eventstore.EncodeCriterion(criterion.Tags))
	}
	query, err := latestEventsSQL(w.table, fields, nil)
	if err != nil {
		return false, err
	}
	rows, err := w.tx.QueryContext(w.ctx, w.entry.beginWrite, query, expected.latest, expected.verified)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	for _, key := range keys {
		w.stored[key] = nil
	}
	for rows.Next() {
		var id int
		var commit, position sql.NullInt64
		var eventType, data, created sql.NullString
		if err := rows.Scan(&id, &commit, &position, &eventType, &data, &created); err != nil {
			return false, err
		}
		switch {
		case id < 0:
			return true, nil
		case id == 0:
			// Later reads must not move a time that rules have seen, and a
			// supplied clock overrides the database's.
			w.created = cmp.Or(w.created, created.String)
			if len(w.accepted) == 0 {
				w.tail = position.Int64
			}
		default:
			w.stored[keys[id-1]] = &rules.FoundEvent{
				Position:  eventstore.Position{CommitPosition: commit.Int64, PreparePosition: position.Int64},
				EventType: eventType.String, Data: data.String, DateCreated: created.String,
			}
		}
	}
	return false, rows.Err()
}

// find returns the latest event as if every accepted request were stored.
func (w *ruledWrite) find(criteria []eventstore.ReadCriterion) (*rules.FoundEvent, error) {
	if w.failure != nil {
		return nil, w.failure
	}
	found, certain, err := w.pending.Latest(criteria)
	if err == nil && !certain {
		found, err = nil, w.store()
	}
	if err == nil && found == nil {
		missing := make(map[string]eventstore.ReadCriterion)
		if stored, complete := w.latestStored(criteria, missing); complete {
			return stored, nil
		}
		expected := w.active
		expected.verified = math.MaxInt64
		if _, err = w.read(missing, expected); err == nil {
			found, _ = w.latestStored(criteria, missing)
		}
	}
	w.failure = err
	return found, err
}

// saved returns the events of an earlier save.
func (w *ruledWrite) saved(position eventstore.Position) (events []rules.SavedEvent, err error) {
	if pending, ok := w.saves[position.CommitPosition]; ok {
		return pending, nil
	}
	defer func() { w.failure = cmp.Or(w.failure, err) }()
	rows, err := w.tx.QueryContext(w.ctx, w.entry.savedEvents, position.PreparePosition, position.CommitPosition)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var event rules.SavedEvent
		if err := rows.Scan(&event.EventType, &event.Data, &event.Metadata); err != nil {
			return nil, err
		}
		events = append(events, event)
	}
	return events, rows.Err()
}

// save accepts one request, or explains why not. A repeated request returns the
// position of the original.
func (w *ruledWrite) save(request *preparedPostgresSave, sent []rules.Request) (eventstore.Position, error) {
	original, err := w.active.set.Original(sent, w.find, w.saved)
	if err != nil {
		return eventstore.Position{}, err
	}
	if original != nil {
		return eventstore.Position{CommitPosition: original.CommitPosition, PreparePosition: original.CommitPosition - 1}, nil
	}
	for _, check := range request.checks {
		actual := eventstore.NotExistsPosition()
		found, err := w.find(check.read)
		if err != nil {
			return eventstore.Position{}, err
		}
		if found != nil {
			actual = found.Position
		}
		if actual.CommitPosition != check.transactionID || actual.PreparePosition != check.globalID {
			return eventstore.Position{}, fmt.Errorf("OptimisticConcurrencyException:StreamVersionConflict: Expected (%d, %d), Actual (%d, %d)",
				check.transactionID, check.globalID, actual.CommitPosition, actual.PreparePosition)
		}
	}
	facts, err := w.active.set.Answer(sent, w.created, w.find)
	if err != nil {
		return eventstore.Position{}, err
	}
	first := w.tail + 1
	position, err := w.accept(request, facts)
	if err != nil {
		return eventstore.Position{}, err
	}
	// A rule applies to every save after the one that defines it.
	if changes := rules.Changes(sent, facts, first, position.PreparePosition); len(changes) > 0 {
		w.active.set = w.active.set.With(changes...)
	}
	return position, nil
}

// accept adds a request and its facts to those that store will write, at the
// positions they will get.
func (w *ruledWrite) accept(request *preparedPostgresSave, facts [][]rules.Fact) (eventstore.Position, error) {
	events := make(eventstore.PreparedEventBatch, 0, len(request.events))
	for i, event := range request.events {
		events = append(events, event)
		for _, fact := range facts[i] {
			metadata, err := fact.Metadata(strings.TrimSpace(event.MetadataJSON))
			if err != nil {
				return eventstore.Position{}, err
			}
			events = append(events, eventstore.PreparedEvent{EventType: fact.EventType, DataJSON: fact.Data, MetadataJSON: metadata})
		}
	}
	payload := request.payload
	if len(events) > len(request.events) {
		encoded, err := events.MarshalJSON()
		if err != nil {
			return eventstore.Position{}, err
		}
		payload.Events = encoded
	}
	commit := w.tail + int64(len(events)) + 1
	saved := make([]rules.SavedEvent, len(events))
	for i, event := range events {
		w.tail++
		w.pending.Add(rules.FoundEvent{
			Position:  eventstore.Position{CommitPosition: commit, PreparePosition: w.tail},
			EventType: event.EventType, Data: event.DataJSON, DateCreated: w.created,
		})
		saved[i] = rules.SavedEvent{EventType: event.EventType, Data: event.DataJSON, Metadata: strings.TrimSpace(event.MetadataJSON)}
	}
	w.saves[commit] = saved
	w.accepted = append(w.accepted, payload)
	return eventstore.Position{CommitPosition: commit, PreparePosition: w.tail}, nil
}

// store writes the accepted requests. Lookups then read them like any others.
func (w *ruledWrite) store() error {
	if len(w.accepted) == 0 {
		return nil
	}
	current := w.active
	current.verified = math.MaxInt64
	plan := planPostgresFlush(w.table, make([][]compiledCheck, len(w.accepted)))
	outcomes, _, err := w.saver.writeRequests(w.ctx, w.tx, w.entry, w.accepted, plan, current, &w.created)
	if err != nil {
		return err
	}
	for _, outcome := range outcomes {
		if outcome.err != nil {
			return outcome.err
		}
	}
	if last := outcomes[len(outcomes)-1].globalID; last != w.tail {
		return errors.New("events were stored at " + strconv.FormatInt(last, 10) + " instead of " + strconv.FormatInt(w.tail, 10))
	}
	w.accepted, w.pending = nil, rules.Pending{}
	clear(w.saves)
	clear(w.stored)
	return nil
}
