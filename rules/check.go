package rules

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/goccy/go-json"
)

// FoundEvent is an event returned by a lookup.
type FoundEvent struct {
	Position    orisun.Position
	EventType   string
	Data        string
	DateCreated string // as stored
}

// Find returns the latest event matching any of the criteria, or nil. Criteria
// are never empty. All lookups for one save must observe the log as it was
// before that save.
type Find func(criteria []orisun.ReadCriterion) (*FoundEvent, error)

// Request is an event as a caller sent it. Data must be a valid JSON object.
type Request struct {
	EventType string
	Data      string
}

// Check applies the active rules to a save. It returns a FAILED_PRECONDITION
// error naming the rule that refuses the save. An event that cannot be shown to
// obey a rule breaks it.
//
// Each event sees those before it in the save. The rules for one event all see
// the log as it was before that event.
func (s *Set) Check(requests []Request, dateCreated string, find Find) error {
	save := &pendingSave{dateCreated: dateCreated, find: find}
	for _, request := range requests {
		if active := s.For(request.EventType); len(active) > 0 {
			judged, err := newRecord(request.EventType, dateCreated, request.Data)
			if err != nil {
				return err
			}
			for _, rule := range active {
				if err := rule.check(judged, save.lookup); err != nil {
					return err
				}
			}
		}
		save.events = append(save.events, request)
	}
	return nil
}

// pendingSave is the part of a save that has been judged but not stored.
type pendingSave struct {
	dateCreated string
	find        Find
	events      []Request
	index       eventIndex // of events, filled when a lookup first needs it
}

func (p *pendingSave) latest(criteria []criterion) (*record, error) {
	for i := len(p.index.events); i < len(p.events); i++ {
		parsed, err := newRecord(p.events[i].EventType, p.dateCreated, p.events[i].Data)
		if err != nil {
			return nil, err
		}
		parsed.pending = true
		p.index.add(parsed)
	}
	latest, err := p.index.latest(criteria)
	if latest < 0 {
		return nil, err
	}
	return p.index.events[latest], nil
}

func (p *pendingSave) lookup(rule *Rule, l *lookup, criteria []criterion) (*record, error) {
	event, err := p.latest(criteria)
	if err != nil {
		return nil, rule.violation("", fmt.Sprintf("lookup %q cannot be answered: %v", l.name, err))
	}
	if event != nil {
		return event, nil
	}
	return p.find.record(criteria)
}

// record returns what a lookup found as expressions see it.
func (f Find) record(criteria []criterion) (*record, error) {
	query := make([]orisun.ReadCriterion, len(criteria))
	for i, c := range criteria {
		query[i] = c.query()
	}
	found, err := f(query)
	if err != nil || found == nil {
		return nil, err
	}
	event, err := newRecord(found.EventType, found.DateCreated, found.Data)
	if err == nil {
		event.position = found.Position
	}
	return event, err
}

// finder answers one lookup.
type finder func(rule *Rule, l *lookup, criteria []criterion) (*record, error)

// check judges an event. It returns an error if the rule refuses it.
func (r *Rule) check(request *record, find finder) error {
	groups, err := r.groups(request)
	if err != nil {
		return r.violation("", err.Error())
	}
	for _, item := range groups {
		if err := r.run(scope{request: request, item: item, found: make(map[string]*record, len(r.find))}, find); err != nil {
			return err
		}
	}
	return nil
}

// groups lists what the rule runs for. A nil group is the event itself.
func (r *Rule) groups(request *record) ([]*group, error) {
	if r.each == nil {
		return []*group{nil}, nil
	}
	items, err := request.list(r.each.list)
	if err != nil {
		return nil, err
	}
	var groups []*group
	if r.each.by == "" {
		for _, item := range items {
			groups = append(groups, &group{name: r.each.name, items: []*record{item}})
		}
		return groups, nil
	}
	byKey := make(map[string]*group)
	for i, item := range items {
		raw, err := item.value(r.each.by)
		var text string
		if err == nil && raw == "" {
			err = fmt.Errorf("field %q is missing", r.each.by)
		}
		if err == nil {
			text, err = scalarText(raw)
		}
		if err != nil {
			return nil, fmt.Errorf("%q item %d: %w", r.each.list, i+1, err)
		}
		of := byKey[text]
		if of == nil {
			of = &group{name: r.each.name, by: r.each.by, key: raw}
			byKey[text], groups = of, append(groups, of)
		} else if (of.key[0] == '"') != (raw[0] == '"') {
			// Choosing one would make the result depend on the order of items.
			return nil, fmt.Errorf("%q item %d: field %q is text in some items and not in others", r.each.list, i+1, r.each.by)
		}
		of.items = append(of.items, item)
	}
	for text, of := range byKey {
		if of.key[0] == '"' {
			// One spelling, whichever item came first.
			encoded, err := json.Marshal(text)
			if err != nil {
				return nil, err
			}
			of.key = string(encoded)
		}
	}
	return groups, nil
}

// run judges the event, one of its items, or a group of them.
func (r *Rule) run(s scope, find finder) error {
	for i := range r.find {
		l := &r.find[i]
		s.found[l.name] = nil
		criteria, err := l.bind(s)
		if err != nil {
			return r.violation("", fmt.Sprintf("lookup %q: %v", l.name, err))
		}
		if len(criteria) == 0 {
			continue // it depends on a lookup that found nothing
		}
		if s.found[l.name], err = find(r, l, criteria); err != nil {
			return err
		}
	}
	if r.when != nil {
		applies, err := r.when.holds(s)
		if err != nil {
			return r.violation("", fmt.Sprintf("cannot decide when it applies: %v%s", err, r.evidence(s)))
		}
		if !applies {
			return nil
		}
	}
	for _, requirement := range r.require {
		held, err := requirement.condition.holds(s)
		if err != nil {
			return r.violation(requirement.name, fmt.Sprintf("%q cannot be checked: %v", requirement.name, err))
		}
		if !held {
			return r.violation(requirement.name, fmt.Sprintf("%q does not hold%s", requirement.name, r.evidence(s)))
		}
	}
	return nil
}

// criterion is a pattern with a value for every term.
type criterion struct {
	index  int // of the pattern in its lookup
	terms  pattern
	values []string
}

// bind leaves out patterns that compare with something an earlier lookup did not
// find, because a missing value equals nothing. The event being saved and its
// items must have the fields that a lookup uses.
func (l *lookup) bind(s scope) ([]criterion, error) {
	criteria := make([]criterion, 0, len(l.patterns))
patterns:
	for i, p := range l.patterns {
		values := make([]string, len(p))
		for j, t := range p {
			if t.source == "" {
				values[j] = t.value
				continue
			}
			raw, err := s.read(t.source, t.value)
			if err == nil && raw == "" {
				if _, isLookup := s.found[t.source]; isLookup {
					continue patterns
				}
				err = errors.New("is missing")
			} else if err == nil {
				values[j], err = scalarText(raw)
			}
			if err != nil {
				return nil, fmt.Errorf("%q %w", t.source+"."+t.value, err)
			}
		}
		criteria = append(criteria, criterion{index: i, terms: p, values: values})
	}
	return criteria, nil
}

func (c criterion) query() orisun.ReadCriterion {
	query := orisun.ReadCriterion{Tags: make([]orisun.ReadTag, len(c.terms))}
	for i, t := range c.terms {
		query.Tags[i] = orisun.ReadTag{Key: t.key, Value: c.values[i]}
	}
	return query
}

// matches compares an event that is not stored yet, as a query would once it is.
// It returns an error where backends render a stored value differently and the
// answer depends on it.
func (c criterion) matches(r *record) (bool, error) {
	namesType := false
	var uncertain error
	for i, t := range c.terms {
		if t.key == eventTypeKey {
			if namesType = true; r.eventType != c.values[i] {
				return false, nil
			}
			continue
		}
		raw, ok := r.members[t.key]
		if !ok || raw == "null" {
			return false, nil
		}
		matched, err := false, errors.New("is repeated")
		if raw != "" {
			matched, err = textMatches(raw, c.values[i])
		}
		if err != nil {
			uncertain = fmt.Errorf("field %q of %s in the same save %w", t.key, r.eventType, err)
		} else if !matched {
			return false, nil
		}
	}
	if !namesType && orisun.IsSystemEventType(r.eventType) {
		return false, nil
	}
	return uncertain == nil, uncertain
}

func textMatches(raw, text string) (bool, error) {
	if value, err := scalarText(raw); err == nil {
		return value == text, nil
	}
	switch raw[0] {
	case '"':
		var value string
		err := json.Unmarshal([]byte(raw), &value)
		return value == text, err
	case '{', '[':
		if text == "" || text[0] != raw[0] {
			return false, nil
		}
	default:
		if _, err := strconv.ParseFloat(text, 64); err != nil {
			return false, nil
		}
	}
	return false, errors.New("must be a string, boolean, or plain integer to be compared")
}

// evidence names the events that a decision was based on.
func (r *Rule) evidence(s scope) string {
	var text strings.Builder
	for _, l := range r.find {
		switch found := s.found[l.name]; {
		case found == nil:
			fmt.Fprintf(&text, "; no earlier event matches %q", l.name)
		case found.pending:
			fmt.Fprintf(&text, "; the latest %q event is earlier in this save", l.name)
		default:
			fmt.Fprintf(&text, "; the latest %q event is at position (%d, %d)", l.name, found.position.CommitPosition, found.position.PreparePosition)
		}
	}
	return text.String()
}

func (r *Rule) violation(requirement, reason string) error {
	return violation(r.name, r.on, requirement, reason)
}

// violation is the error for an event that a rule does not allow. It differs
// from a stale CCC observation, which asks the caller to reload and decide again.
func violation(rule, eventType, requirement, reason string) error {
	metadata := map[string]string{"rule": rule, "event_type": eventType}
	if requirement != "" {
		metadata["requirement"] = requirement
	}
	return statuscode.WithReason(statuscode.FailedPrecondition, statuscode.ReasonRuleViolation, metadata,
		fmt.Sprintf("rule %q refuses %s: %s", rule, eventType, reason))
}
