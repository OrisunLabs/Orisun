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
	// Change is set for rule events.
	Change *Change
}

// Fact is an event that a rule records because of a request.
type Fact struct {
	EventType string
	Data      string
	rule      *Rule
}

// Answer applies the active rules to a save. It returns the facts to store
// directly after each request, or a FAILED_PRECONDITION error naming the rule
// that refuses the save. A request that cannot be shown to obey a rule breaks it.
//
// Each request sees the requests before it and their facts. The rules for one
// request all see the log as it was before that request.
func (s *Set) Answer(requests []Request, dateCreated string, find Find) ([][]Fact, error) {
	answers := make([][]Fact, len(requests))
	save := &pendingSave{dateCreated: dateCreated, find: find}
	var changes []Change
	for i, request := range requests {
		if err := s.CheckSender(request.EventType); err != nil {
			return nil, err
		}
		if request.Change != nil {
			changes = append(changes, *request.Change)
			if err := s.With(changes...).checkTypes(); err != nil {
				return nil, err
			}
		}
		if active := s.For(request.EventType); len(active) > 0 {
			judged, err := newRecord(request.EventType, dateCreated, request.Data)
			if err != nil {
				return nil, err
			}
			if err := save.checkIdentity(active, judged); err != nil {
				return nil, err
			}
			if answers[i], err = answer(active, judged, save.lookup); err != nil {
				return nil, err
			}
		}
		save.add(request, answers[i])
	}
	return answers, nil
}

// CheckSender returns an error for a type that only rules may record. Answer
// includes it.
func (s *Set) CheckSender(eventType string) error {
	if s == nil {
		return nil
	}
	if rule, ok := s.recorded[eventType]; ok {
		return violation(rule, eventType, "", "callers cannot save this type, because rules record it")
	}
	return nil
}

// checkTypes keeps requests and facts apart: a type is saved by callers or
// recorded by rules, never both.
func (s *Set) checkTypes() error {
	for _, rule := range s.byName {
		if by, ok := s.recorded[rule.on]; ok {
			return statuscode.Errorf(statuscode.FailedPrecondition, "rule %q cannot answer %s, because rule %q records it", rule.name, rule.on, by)
		}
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

func (p *pendingSave) add(request Request, facts []Fact) {
	p.events = append(p.events, request)
	for _, fact := range facts {
		p.events = append(p.events, Request{EventType: fact.EventType, Data: fact.Data})
	}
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

// run is one execution of a rule: for the request, an item, or a group.
type run struct {
	rule    *Rule
	lookups [][]criterion // aligned with rule.find
	facts   []Fact
}

func answer(active []*Rule, request *record, find finder) ([]Fact, error) {
	var runs []run
	recording := 0
	for _, rule := range active {
		groups, err := rule.groups(request)
		if err != nil {
			return nil, rule.violation("", err.Error())
		}
		for _, item := range groups {
			next, err := rule.run(scope{request: request, item: item, found: make(map[string]*record, len(rule.find))}, find)
			if err != nil {
				return nil, err
			}
			if len(next.facts) > 0 {
				recording++
			}
			runs = append(runs, next)
		}
	}
	if recording == 0 {
		return nil, nil
	}
	if recording > 1 {
		if err := checkConflicts(runs); err != nil {
			return nil, err
		}
	}
	var facts []Fact
	for _, r := range runs {
		facts = append(facts, r.facts...)
	}
	return facts, nil
}

// groups lists what the rule runs for. A nil group is the request itself.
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

func (r *Rule) run(s scope, find finder) (run, error) {
	result := run{rule: r, lookups: make([][]criterion, len(r.find))}
	for i := range r.find {
		l := &r.find[i]
		s.found[l.name] = nil
		criteria, err := l.bind(s)
		if err != nil {
			return run{}, r.violation("", fmt.Sprintf("lookup %q: %v", l.name, err))
		}
		result.lookups[i] = criteria
		if len(criteria) == 0 {
			continue // it depends on a lookup that found nothing
		}
		if s.found[l.name], err = find(r, l, criteria); err != nil {
			return run{}, err
		}
	}
	if r.when != nil {
		applies, err := r.when.holds(s)
		if err != nil {
			return run{}, r.violation("", fmt.Sprintf("cannot decide when it applies: %v%s", err, r.evidence(s)))
		}
		if !applies {
			return result, nil
		}
	}
	for _, requirement := range r.require {
		held, err := requirement.condition.holds(s)
		if err != nil {
			return run{}, r.violation(requirement.name, fmt.Sprintf("%q cannot be checked: %v", requirement.name, err))
		}
		if !held {
			return run{}, r.violation(requirement.name, fmt.Sprintf("%q does not hold%s", requirement.name, r.evidence(s)))
		}
	}
	for _, fact := range r.record {
		var data strings.Builder
		data.WriteByte('{')
		for i, a := range fact.fields {
			value, err := a.value.value(s)
			if err == nil && value == "" {
				err = a.value.missing(s)
			}
			if err != nil {
				return run{}, r.violation("", fmt.Sprintf("cannot record %s: field %q: %v", fact.eventType, a.field, err))
			}
			name, err := json.Marshal(a.field)
			if err != nil {
				return run{}, err
			}
			if i > 0 {
				data.WriteByte(',')
			}
			data.Write(name)
			data.WriteByte(':')
			data.WriteString(value)
		}
		data.WriteByte('}')
		result.facts = append(result.facts, Fact{EventType: fact.eventType, Data: data.String(), rule: r})
	}
	return result, nil
}

// checkConflicts refuses facts whose order would matter. Every run started from
// the same state, so if one lookup matches facts of two runs, each fact ignores
// the other, and the later one would silently win.
func checkConflicts(runs []run) error {
	var facts eventIndex
	var recordedBy []int // the run of each fact
	for i := range runs {
		for _, fact := range runs[i].facts {
			parsed, err := newRecord(fact.EventType, "", fact.Data)
			if err != nil {
				return err
			}
			facts.add(parsed)
			recordedBy = append(recordedBy, i)
		}
	}
	for i := range runs {
		for j, criteria := range runs[i].lookups {
			first, second := -1, -1
			for _, c := range criteria {
				byValue, uncertain := facts.candidates(c)
				for _, candidates := range [][]int{byValue, uncertain} {
					for _, candidate := range candidates {
						matched, err := c.matches(facts.events[candidate])
						if err != nil {
							return runs[i].rule.violation("", fmt.Sprintf("lookup %q: %v", runs[i].rule.find[j].name, err))
						}
						if by := recordedBy[candidate]; matched && first < 0 {
							first = by
						} else if matched && by != first {
							second = by
						}
						if second >= 0 {
							return runs[i].rule.conflict(&runs[i].rule.find[j], runs[min(first, second)].rule, runs[max(first, second)].rule)
						}
					}
				}
			}
		}
	}
	return nil
}

func (r *Rule) conflict(l *lookup, first, second *Rule) error {
	who := fmt.Sprintf("rules %q and %q each record", first.name, second.name)
	if first == second {
		who = fmt.Sprintf("rule %q records, for more than one item,", first.name)
	}
	return r.violation("", fmt.Sprintf("%s an event that lookup %q finds, so the result would depend on their order", who, l.name))
}

// criterion is a pattern with a value for every term.
type criterion struct {
	index  int // of the pattern in its lookup
	terms  pattern
	values []string
}

// bind leaves out patterns that compare with something an earlier lookup did not
// find, because a missing value equals nothing. The request and its items must
// have the fields that a lookup uses.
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

// recordedByKey names the rule that recorded a fact in the fact's metadata.
const recordedByKey = "$recorded_by"

// Metadata returns the metadata to store with the fact: the fields of the
// request's metadata, and the rule that recorded the fact.
func (f Fact) Metadata(request string) (string, error) {
	source, err := json.Marshal(struct {
		Rule string `json:"rule"`
		orisun.Position
	}{f.rule.name, f.rule.position})
	if err != nil {
		return "", err
	}
	metadata := `{"` + recordedByKey + `":` + string(source)
	// Metadata can be any JSON value. Only an object has fields to pass on.
	if body, isObject := strings.CutPrefix(request, "{"); isObject {
		if body = strings.TrimLeft(body, " \t\r\n"); body != "}" {
			return metadata + "," + body, nil
		}
	}
	return metadata + "}", nil
}

// ValidateMetadata refuses metadata in which a caller claims that a rule
// recorded the event. The metadata must be valid JSON.
func ValidateMetadata(metadata string) error {
	metadata = strings.TrimLeft(metadata, " \t\r\n")
	claimed, err := isFact(metadata)
	if err == nil && claimed {
		err = statuscode.Errorf(statuscode.InvalidArgument, "metadata field %q is reserved for events that rules record", recordedByKey)
	}
	return err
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

// violation is the error for a request that a rule does not allow. It differs
// from a stale CCC observation, which asks the caller to reload and decide again.
func violation(rule, eventType, requirement, reason string) error {
	metadata := map[string]string{"rule": rule, "event_type": eventType}
	if requirement != "" {
		metadata["requirement"] = requirement
	}
	return statuscode.WithReason(statuscode.FailedPrecondition, statuscode.ReasonRuleViolation, metadata,
		fmt.Sprintf("rule %q refuses %s: %s", rule, eventType, reason))
}
