package rules

import (
	"errors"
	"fmt"
	"strings"

	"github.com/OrisunLabs/Orisun/internal/eventdata"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/goccy/go-json"
)

// FoundEvent is an event returned by a lookup.
type FoundEvent struct {
	Position  orisun.Position
	EventType string
	Data      string
}

// Find returns the latest event matching any of the criteria, or nil. Criteria
// are never empty. All lookups for one event must observe the same state.
type Find func(criteria []orisun.ReadCriterion) (*FoundEvent, error)

// Judgement is what to store for an event that obeys every rule.
type Judgement struct {
	// Data is the event's data with every computed field.
	Data string
	// Emitted events follow the event in order. Each must pass JudgeEmitted once
	// the events before it are visible to lookups. Their number is always
	// EmitCount of the event's type.
	Emitted []Emitted
}

// Emitted is an event that a rule adds to a save.
type Emitted struct {
	EventType string
	Data      string
	rule      *Rule
}

// EmitCount returns the number of events that the active rules add to an event
// of this type.
func (s *Set) EmitCount(eventType string) int {
	count := 0
	for _, rule := range s.For(eventType) {
		count += len(rule.emit)
	}
	return count
}

// Judge applies the active rules to an event about to be saved, whose data must
// be a valid JSON object. It returns what to store, or a FAILED_PRECONDITION
// error naming the rule that the event breaks. An event that cannot be shown to
// obey a rule breaks it.
func (s *Set) Judge(eventType, data string, find Find) (Judgement, error) {
	return judge(s.For(eventType), eventType, data, "", bindAndFind(find))
}

// JudgeEmitted applies the active rules to an emitted event and returns the data
// to store. An emitted event cannot emit more, so every save ends.
func (s *Set) JudgeEmitted(emitted Emitted, find Find) (string, error) {
	for _, rule := range s.For(emitted.EventType) {
		if len(rule.emit) > 0 {
			return "", emitted.rule.violation(fmt.Sprintf("it emits %s, for which rule %q would emit more events", emitted.EventType, rule.name))
		}
	}
	judgement, err := judge(s.For(emitted.EventType), emitted.EventType, emitted.Data, emitted.rule.name, bindAndFind(find))
	return judgement.Data, err
}

// emittedByKey names the rule that produced an event in the event's metadata.
const emittedByKey = "$emitted_by"

// Metadata returns the metadata to store with the emitted event: the fields of
// the original event's metadata, and the rule that emitted it.
func (e Emitted) Metadata(original string) (string, error) {
	source, err := json.Marshal(struct {
		Rule string `json:"rule"`
		orisun.Position
	}{e.rule.name, e.rule.position})
	if err != nil {
		return "", err
	}
	// Metadata can be any JSON value. Only an object has fields to pass on.
	var members strings.Builder
	if strings.HasPrefix(original, "{") {
		var nameErr error
		err = eventdata.VisitRootMembers(original, func(key, value string) bool {
			if key == emittedByKey {
				return true // a caller's claim about another event
			}
			var name []byte
			if name, nameErr = json.Marshal(key); nameErr == nil {
				members.WriteString("," + string(name) + ":" + value)
			}
			return nameErr == nil
		})
		if err = errors.Join(err, nameErr); err != nil {
			return "", err
		}
	}
	return `{"` + emittedByKey + `":` + string(source) + members.String() + "}", nil
}

func bindAndFind(find Find) findRecord {
	return func(l *lookup, fields map[string]string) (*record, error) {
		criteria := make([]orisun.ReadCriterion, len(l.patterns))
		for i, p := range l.patterns {
			criteria[i] = p.bind(fields)
		}
		found, err := find(criteria)
		if err != nil || found == nil {
			return nil, err
		}
		return newRecord(found.Position, found.EventType, found.Data)
	}
}

// findRecord looks up one lookup, given the text of the fields it refers to.
type findRecord func(l *lookup, fields map[string]string) (*record, error)

// judge lets every rule compute from the fields that were sent, then checks every
// requirement against the completed event, and then emits. The event comes from
// the rule named emittedBy, or from a caller if that is empty.
func judge(active []*Rule, eventType, data, emittedBy string, find findRecord) (Judgement, error) {
	if len(active) == 0 {
		return Judgement{Data: data}, nil
	}
	for _, rule := range active {
		if rule.onlyEmittedBy != "" && rule.onlyEmittedBy != emittedBy {
			return Judgement{}, rule.violation(fmt.Sprintf("only rule %q may emit it, and nothing else may save it", rule.onlyEmittedBy))
		}
	}
	sent, err := newRecord(orisun.Position{}, eventType, data)
	if err != nil {
		return Judgement{}, err
	}
	completed := &record{members: make(map[string]string, len(sent.members))}
	for field, value := range sent.members {
		completed.members[field] = value
	}
	var added strings.Builder
	scopes := make([]scope, len(active))
	for i, rule := range active {
		scopes[i] = scope{event: sent, latest: make(map[string]*record, len(rule.latest))}
		for j := range rule.latest {
			l := &rule.latest[j]
			fields, err := l.referencedFields(sent)
			if err != nil {
				return Judgement{}, rule.violation(err.Error())
			}
			if scopes[i].latest[l.name], err = find(l, fields); err != nil {
				return Judgement{}, err
			}
		}
		for _, c := range rule.compute {
			value, err := c.evaluate(scopes[i])
			if err != nil {
				return Judgement{}, rule.violation(fmt.Sprintf("cannot compute %q: %v", c.field, err))
			}
			existing, exists := completed.members[c.field]
			if exists && !sameValue(existing, value) {
				return Judgement{}, rule.violation(fmt.Sprintf("field %q must be %s", c.field, value))
			}
			if !exists {
				completed.members[c.field] = value
				name, err := json.Marshal(c.field)
				if err != nil {
					return Judgement{}, err
				}
				added.WriteString("," + string(name) + ":" + value)
			}
		}
	}
	for i, rule := range active {
		scopes[i].event = completed
		for j, condition := range rule.require {
			held, err := condition.holds(scopes[i])
			if err != nil {
				return Judgement{}, rule.violation(fmt.Sprintf("requirement %d cannot be checked: %v", j+1, err))
			}
			if !held {
				return Judgement{}, rule.violation(fmt.Sprintf("requirement %d does not hold%s", j+1, rule.evidence(scopes[i])))
			}
		}
	}
	judgement := Judgement{Data: appendMembers(data, added.String())}
	for i, rule := range active {
		for _, e := range rule.emit {
			var members strings.Builder
			for _, field := range e.fields {
				member, err := field.member(scopes[i])
				if err != nil {
					return Judgement{}, rule.violation(fmt.Sprintf("cannot emit %s: field %q: %v", e.eventType, field.field, err))
				}
				members.WriteString(member)
			}
			judgement.Emitted = append(judgement.Emitted, Emitted{EventType: e.eventType, Data: appendMembers("{}", members.String()), rule: rule})
		}
	}
	return judgement, nil
}

// evaluate returns the field's raw JSON value, which cannot be missing.
func (c computation) evaluate(s scope) (string, error) {
	value, err := c.value.value(s)
	if err == nil && value == "" {
		err = c.value.missing(s)
	}
	return value, err
}

// member renders the field for appendMembers.
func (c computation) member(s scope) (string, error) {
	value, err := c.evaluate(s)
	if err != nil {
		return "", err
	}
	name, err := json.Marshal(c.field)
	return "," + string(name) + ":" + value, err
}

// appendMembers adds ",name:value" pairs to the end of a valid JSON object.
func appendMembers(object, members string) string {
	if members == "" {
		return object
	}
	body := strings.TrimRight(object, " \t\r\n")
	body = strings.TrimRight(body[:len(body)-1], " \t\r\n")
	if strings.HasSuffix(body, "{") {
		members = members[1:]
	}
	return body + members + "}"
}

// sameValue compares a field that was both sent and computed. It is stricter
// than equality in queries, because the stored event keeps the sent form: 30
// and "30" match the same queries but only one of them can be added to.
func sameValue(sent, computed string) bool {
	if sent == computed {
		return true
	}
	if sent == "" || sent[0] != '"' || computed[0] != '"' {
		return false
	}
	a, errA := scalarText(sent)
	b, errB := scalarText(computed)
	return errA == nil && errB == nil && a == b
}

// evidence names the events that a broken requirement was judged against.
func (r *Rule) evidence(s scope) string {
	var text strings.Builder
	for _, l := range r.latest {
		if found := s.latest[l.name]; found == nil {
			fmt.Fprintf(&text, "; no earlier event matches %q", l.name)
		} else {
			fmt.Fprintf(&text, "; the latest %q event is at position (%d, %d)", l.name, found.position.CommitPosition, found.position.PreparePosition)
		}
	}
	return text.String()
}

// referencedFields reads the sent fields that the lookup searches by.
func (l *lookup) referencedFields(sent *record) (map[string]string, error) {
	fields := make(map[string]string)
	for _, p := range l.patterns {
		for _, t := range p {
			if !t.fromEvent {
				continue
			}
			raw, err := sent.value(t.value)
			if err != nil {
				return nil, err
			}
			if raw == "" {
				err = errors.New("is missing")
			} else {
				fields[t.value], err = scalarText(raw)
			}
			if err != nil {
				return nil, fmt.Errorf("field %q: %w", t.value, err)
			}
		}
	}
	return fields, nil
}

func (p pattern) bind(fields map[string]string) orisun.ReadCriterion {
	criterion := orisun.ReadCriterion{Tags: make([]orisun.ReadTag, len(p))}
	for i, t := range p {
		value := t.value
		if t.fromEvent {
			value = fields[t.value]
		}
		criterion.Tags[i] = orisun.ReadTag{Key: t.key, Value: value}
	}
	return criterion
}
